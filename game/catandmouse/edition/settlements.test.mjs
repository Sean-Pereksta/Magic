import test from 'node:test';
import assert from 'node:assert/strict';
import { createColony, refundFor, TROOPS } from './settlements.mjs';
import { createSimulation, TOWERS } from './simulation.mjs';
import { generateWorld } from './worlds.mjs';

const step = (sim, count) => { for (let i = 0; i < count; i++) sim.step(); };
const loadout = ['barracks', 'gate', 'generator', 'rabbit', 'flea', 'wall', 'burrow', 'tunnel'];

function fixture() {
  let now = 0;
  const wall = '#'.repeat(32);
  const map = {
    size: 32, tiles: [wall, ...Array(30).fill('#' + '.'.repeat(30) + '#'), wall],
    roomAt: (x, y) => ({ id: x < 18 ? 0 : 1 }),
  };
  const cellAt = (x, y) => Math.round(y) * map.size + Math.round(x);
  const actor = { id: 'mouse', cheese: 20, hp: 62, x: 5, y: 5, lastHitAt: -1, spawn: { x: 15, y: 15 } };
  const team = new Map([[actor.id, actor]]);
  const structures = new Map(), allies = new Map(), enemies = new Map(), events = [];
  const add = (type, x, y, ownerId = actor.id) => {
    const hp = TOWERS[type].hp;
    const item = { id: 'b-' + cellAt(x, y), ownerId, type, x, y, hp, maxHp: hp,
      readyAt: 0, disabledUntil: 0, lastHitAt: -1 };
    structures.set(cellAt(x, y), item);
    return item;
  };
  const colony = createColony({ map, team, structures, allies, enemies, cellAt,
    clearAttack: () => {}, event: (type, source, fields) => events.push({ type, ...fields }),
    remove: b => structures.delete(cellAt(b.x, b.y)), clock: () => now });
  const run = time => { now = time; colony.step(time); };
  const issue = (type, params) => colony.command(actor, { ...params, type });
  return { colony, structures, allies, enemies, events, actor, add, run, issue };
}

test('dismantle pays once, scales with health and cancels when either party takes a hit', () => {
  const { issue, actor, add, run, structures, events } = fixture();
  const gate = add('gate', 6, 5);
  assert.equal(issue('dismantle', gate).ok, true);
  assert.equal(issue('repair', gate).code, 'cooldown');
  gate.hp /= 2;
  gate.lastHitAt = 100;
  run(1500);
  assert.equal(gate.dismantleAt, undefined);
  assert.equal(issue('dismantle', gate).ok, true);
  actor.lastHitAt = 2000;
  run(3500);
  assert.equal(actor.cheese, 20);
  assert.equal(issue('dismantle', gate).ok, true);
  run(5499);
  assert.equal(structures.size, 1);
  run(5500);
  run(10000);
  assert.equal(structures.size, 0);
  assert.equal(actor.cheese, 21);
  assert.equal(events.filter(entry => entry.type === 'salvage').length, 1);
  assert.equal(refundFor({ ...gate, hp: gate.maxHp }), 3);
});

test('repairs enforce cost, ownership, distance and cooldown', () => {
  const { issue, actor, add, run } = fixture();
  const gate = add('gate', 6, 5);
  const other = add('gate', 7, 5, 'neighbor');
  assert.equal(issue('repair', other).code, 'not-your-structure');
  assert.equal(issue('repair', add('gate', 22, 5)).code, 'out-of-reach');
  assert.equal(issue('repair', gate).code, 'full-health');
  gate.hp -= 35;
  assert.equal(issue('repair', gate).ok, true);
  assert.equal(gate.hp, gate.maxHp - 10);
  assert.equal(issue('repair', gate).code, 'cooldown');
  run(1200);
  assert.equal(issue('repair', gate).ok, true);
  assert.equal(gate.hp, gate.maxHp);
  assert.equal(actor.cheese, 18);
});

test('tunnels preserve network order and burrows require a safe landing', () => {
  const { issue, actor, add, structures, enemies } = fixture();
  const start = add('tunnel', 6, 5);
  add('tunnel', 3, 5, 'neighbor');
  assert.equal(issue('use', start).code, 'no-tunnel');
  const end = add('tunnel', 26, 25);
  assert.equal(issue('use', start).ok, true);
  assert.ok(Math.hypot(actor.x - end.x, actor.y - end.y) < 2);
  assert.equal(issue('use', end).ok, true);
  assert.equal(issue('use', start).code, 'cooldown');
  const burrow = add('burrow', 4, 5);
  enemies.set('scout', actor.spawn);
  assert.equal(issue('use', burrow).code, 'blocked');
  enemies.clear();
  assert.equal(issue('use', burrow).ok, true);
  assert.equal(actor.x, 15);
  assert.equal(actor.y, 15);
  assert.equal(structures.size, 3);
});

test('districts need structural diversity, evolve separately and regress after evacuation', () => {
  const { actor, add, structures, run } = fixture();
  for (let x = 1; x <= 8; x++) add('wall', x, 11);
  run(0);
  assert.equal(actor.settlementLevel, 1);
  for (const [offset, type] of ['gate', 'generator', 'repair', 'command', 'medical',
    'depot', 'canopy', 'rabbit', 'barracks', 'watchtower'].entries()) add(type, offset + 1, 10);
  const distant = add('gate', 20, 10);
  run(1000);
  assert.equal(distant.level, 1);
  assert.equal(actor.settlementLevel, 5);
  assert.equal(actor.settlementSize, 18);
  structures.clear();
  run(2000);
  assert.equal(actor.settlementLevel, 0);
});

test('orders only affect allied units owned by the commander and reject bad goals', () => {
  const { actor, allies, issue } = fixture();
  const addTroop = (id, ownerId) => allies.set(id, { id, ownerId, x: 5, y: 5, order: 'defend' });
  addTroop('friend', 'other');
  addTroop('a', actor.id);
  addTroop('b', actor.id);
  assert.equal(issue('order', { ids: ['friend'], order: 'hold' }).code, 'no-troops');
  assert.equal(issue('order', { order: 'attack', x: 0, y: 1 }).code, 'invalid-cell');
  assert.equal(issue('order', { order: 'follow', ids: ['a'] }).ok, true);
  assert.equal(allies.get('a').order, 'follow');
  assert.equal(allies.get('b').order, 'defend');
  for (const order of ['guard', 'defend', 'patrol', 'hold', 'attack', 'retreat', 'home', 'hide']) {
    assert.equal(issue('order', { order, x: 12, y: 15 }).ok, true);
    assert.equal(allies.get('a').order, order);
    assert.equal(allies.get('b').order, order);
    assert.equal(allies.get('friend').order, 'defend');
  }
});

test('a real hunt supports training, distinct recruits, paths, custom orders and relocation', () => {
  const matchId = 'colony', mapId = 'grand-mill';
  const map = generateWorld(mapId, matchId);
  const sim = createSimulation({ matchId, mapId, players: [{ id: 'a', loadout }] });
  const command = action => sim.command('a', action);
  const start = map.playerSpawns[0];
  const food = [...map.cheese].sort((a, b) => Math.hypot(start.x - a.x, start.y - a.y) - Math.hypot(start.x - b.x, start.y - b.y));
  for (const { x, y } of food.slice(0, 2)) {
    assert.equal(command({ type: 'move', x, y }).ok, true);
    step(sim, 65);
  }
  const spot = { x: start.x - 2, y: start.y - 1 };
  assert.equal(command({ ...spot, type: 'build', slot: 0 }).ok, true);
  step(sim, 16);
  assert.equal(command({ ...spot, type: 'train', unit: 'cat' }).ok, false);
  assert.equal(command({ ...spot, type: 'train', unit: 'medic' }).ok, true);
  step(sim, 210);
  const army = sim.snapshot().allies;
  assert.deepEqual(army.map(a => a.type), ['ranger', 'medic']);
  assert.ok(army.every(a => a.hp === TROOPS[a.type].hp));
  assert.equal(sim.snapshot().structures[0].companySize, 2);
  const target = { x: start.x + 2, y: start.y + 2 };
  assert.equal(command({ ...target, type: 'order', order: 'guard' }).ok, true);
  step(sim, 70);
  for (const ally of sim.snapshot().allies) assert.ok(Math.hypot(target.x - ally.x, target.y - ally.y) < 2);
  assert.equal(command({ type: 'order', order: 'follow' }).ok, true);
  step(sim, 60);
  const [first, second] = sim.snapshot().allies;
  assert.ok(Math.hypot(first.x - second.x, first.y - second.y) > .55);
  assert.equal(command({ type: 'order', order: 'hide' }).ok, true);
  assert.equal(command({ ...spot, type: 'dismantle' }).ok, true);
  step(sim, 40);
  assert.equal(sim.snapshot().structures.length, 0);
  assert.equal(sim.snapshot().stats.abandoned, 1);
});

test('classic and ranked matches reject hunt construction and commands', () => {
  for (const ranked of [false, true]) {
    const sim = createSimulation({ matchId: 'classic', ranked, players: [{ id: 'a', loadout }] });
    assert.ok(sim.snapshot().players[0].loadout.every(type => !TOWERS[type].hunt));
    assert.equal(sim.command('a', { type: 'order', order: 'follow' }).ok, false);
  }
});
