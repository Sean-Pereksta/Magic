import assert from 'node:assert/strict';
import test from 'node:test';
import { createSimulation, STEP_MS, TOWERS } from './simulation.mjs';
import { generateWorld } from './worlds.mjs';
import { roofHeight } from './climb-heights.mjs';

// A straight lane across the first room, with a legal build tile between
// two spawn points. All movement goes through the same commands as the UI.
function lane(type, { mapId = 'grand-mill', teammate = false } = {}) {
  const players = [{ id: 'runner', loadout: [type] }];
  if (teammate) players.push({ id: 'builder', loadout: [type] });
  const game = createSimulation({ matchId: 'climb', mapId, players });
  const { x, y } = game.snapshot().players[0];
  const site = { x: x + 1, y };
  assert.ok(game.command(players.at(-1).id, { type: 'build', slot: 0, ...site }).ok);
  for (let t = 0; t < 700; t += STEP_MS) game.step();
  const structure = game.snapshot().structures[0];
  assert.equal(structure.type, type);
  const move = target => game.command('runner', { type: 'move', ...target });
  const frames = ticks => Array.from({ length: ticks }, () => {
    game.step();
    return game.snapshot().players[0];
  });
  return { game, move, frames, site, height: roofHeight(structure), beyond: { x: x + 2, y } };
}

test('holding a direction climbs a wall, lands on the far side and stops at the maze wall', () => {
  const { game, move, frames, site, height } = lane('wall');
  const map = generateWorld('grand-mill', game.snapshot().seed);
  const wallX = map.tiles[site.y].indexOf('#', site.x);
  assert.ok(wallX > site.x + 1);
  assert.equal(move({ x: wallX, y: site.y }).code, 'blocked');
  assert.ok(move({ dx: 1, dy: 0 }).ok);
  const path = frames(90);
  assert.deepEqual([...new Set(path.map(p => p.climbPhase).filter(Boolean))], ['up', 'top', 'down', 'land']);
  for (const phase of ['up', 'down']) {
    const during = path.filter(p => p.climbPhase === phase);
    assert.ok(during.some(p => p.climbHeight > 0 && p.climbHeight < height));
    assert.ok(during.every((p, i) => p.climbProgress >= 0 && p.climbProgress <= 1 &&
      (!i || p.climbProgress > during[i - 1].climbProgress)));
  }
  assert.ok(path.every(p => Math.round(p.x) < wallX));
  assert.equal(Math.round(path.at(-1).x), wallX - 1);
  assert.equal(path.at(-1).climbHeight ?? 0, 0);
  assert.ok(!path.at(-1).climbPhase);
});

test('a tap can route over a generator or stop on its roof, even in co-op', () => {
  const { game, move, frames, site, height, beyond } = lane('generator', { mapId: 'winter', teammate: true });
  assert.ok(move(beyond).ok);
  const across = frames(40);
  assert.ok(across.some(p => p.climbPhase === 'top' && p.climbHeight === height));
  assert.equal(across.at(-1).x, beyond.x);
  assert.equal(across.at(-1).climbHeight ?? 0, 0);
  assert.ok(move(site).ok);
  const climb = frames(30);
  const player = JSON.parse(JSON.stringify(game.snapshot({ filtered: true }).players[0]));
  assert.equal(player.x, site.x);
  assert.equal(player.y, site.y);
  assert.equal(player.climbPhase, 'top');
  assert.equal(player.climbHeight, height);
  assert.ok(climb.slice(-5).every(p => p.vx === 0 && p.vy === 0 && p.climbHeight === height));
  assert.equal(game.command('runner', { type: 'dismantle', ...site }).code, 'not-your-structure');
  assert.ok(game.command('builder', { type: 'dismantle', ...site }).ok);
  const after = frames(60).at(-1);
  assert.equal(game.snapshot().structures.length, 0);
  assert.equal(after.climbHeight ?? 0, 0);
  assert.ok(!after.climbPhase);
});

test('a new destination mid-climb can carry a mouse along connected walls onto a taller roof', () => {
  const id = 'runner', players = [{ id, loadout: ['wall', 'generator'] }];
  const game = createSimulation({ matchId: 'climb', mapId: 'manor', players });
  const { x, y } = game.snapshot().players[0];
  for (const offset of [1, 2, 3]) {
    assert.ok(game.command(id, { type: 'build', slot: offset === 3 ? 1 : 0, x: x - offset, y }).ok);
  }
  for (let t = 0; t < 700; t += STEP_MS) game.step();
  const [wall, , generator] = game.snapshot().structures;
  assert.ok(game.command(id, { type: 'move', dx: -1, dy: 0 }).ok);
  for (let i = 0; i < 6; i++) game.step();
  assert.equal(game.snapshot().players[0].climbPhase, 'up');
  assert.ok(game.command(id, { type: 'move', x: generator.x, y }).ok);
  const path = Array.from({ length: 35 }, () => { game.step(); return game.snapshot().players[0]; });
  assert.ok(path.some(p => Math.round(p.x) === x - 2 && p.climbHeight === roofHeight(wall)));
  assert.ok(path.every(p => p.climbPhase === 'up' || p.climbPhase === 'top'));
  assert.equal(path.at(-1).x, generator.x);
  assert.equal(path.at(-1).climbHeight, roofHeight(generator));
});

test('open gates are walkways and every other finished structure has a roof', () => {
  for (const [type, { hp }] of Object.entries(TOWERS)) {
    const height = roofHeight({ type, hp, maxHp: hp });
    assert.ok(type === 'gate' ? height === 0 : height > 0, type);
  }
  const { move, frames, beyond } = lane('gate', { mapId: 'pantry' });
  assert.ok(move(beyond).ok);
  const path = frames(20);
  assert.ok(path.every(p => !p.climbPhase && !p.climbHeight));
  assert.equal(path.at(-1).x, beyond.x);
});
