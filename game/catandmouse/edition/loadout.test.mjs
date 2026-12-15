import assert from 'node:assert/strict';
import { test } from 'node:test';
import { equipSlot, isCompleteLoadout, normalizeLoadout, STARTER_LOADOUT, TOWERS } from './battlefield.mjs';
import { choices, presets } from './menu.mjs';
import { createSimulation, getPlacementError } from './simulation.mjs';

// Gates connect to walls on the map but cannot replace either solid wall.
const solid = id => ['wall', 'barricade', 'ultra-wall'].includes(id);
const legacy = Object.freeze(['turret', 'generator', 'rocket', 'web', 'laser', 'repair', 'flea', 'shield']);
const gateKit = Object.freeze(['wall', 'gate', ...legacy.slice(0, 6)]);

function checkKit(kit, name) {
  assert.equal(kit.length, 8, name);
  assert.equal(new Set(kit).size, 8, name);
  assert.ok(kit.every(id => Object.hasOwn(TOWERS, id)), name);
  assert.ok(kit.filter(solid).length >= 2, name);
  assert.ok(isCompleteLoadout(kit), name);
}

test('all seven presets and older saved kits offer two solid walls in eight slots', () => {
  assert.equal(Object.keys(presets).length, 7);
  for (const [name, kit] of Object.entries(presets)) checkKit(kit, name);
  const saved = [{ name: 'Old defense', kit: gateKit }, { name: 'Old industry', kit: legacy }];
  const menu = new Map(choices(saved, false));
  for (const { name, kit } of saved) {
    assert.equal(isCompleteLoadout(kit), false);
    assert.ok(menu.has(name), name);
    assert.deepEqual(menu.get(name), normalizeLoadout(kit));
    checkKit(menu.get(name), name);
  }
  assert.ok(menu.get('Old defense').includes('gate'));
  const classic = new Map(choices(saved, true));
  assert.ok(classic.has('Old industry'));
  assert.ok(!classic.has('Old defense'));
});

test('repair uses empty or invalid slots first and leaves the original choices untouched', () => {
  const partial = Object.freeze(['turret', null, 'generator', 'gate', 'rabbit', 'rabbit', 'laser', 'farm']);
  const kit = normalizeLoadout(partial);
  checkKit(kit);
  assert.ok(solid(kit[1]) && solid(kit[5]));
  for (const i of [0, 2, 3, 4, 6, 7]) assert.equal(kit[i], partial[i]);
  const migrated = normalizeLoadout(legacy);
  assert.deepEqual(migrated.slice(0, 2), legacy.slice(0, 2));
  assert.equal(migrated.filter((id, i) => id !== legacy[i]).length, 2);
  assert.deepEqual(normalizeLoadout(migrated), migrated);
});

test('equipping a third wall or swapping slots is allowed, losing the second wall is blocked', () => {
  const kit = Object.freeze(['wall', 'barricade', ...legacy.slice(0, 6)]);
  assert.equal(equipSlot(kit, 0, 'gate'), null);
  assert.equal(equipSlot(kit, 1, 'farm'), null);
  assert.equal(equipSlot(kit, 6, 'unknown'), null);
  assert.equal(equipSlot(kit, 8, 'ultra-wall'), null);
  checkKit(equipSlot(kit, 0, 'ultra-wall'));
  const swap = equipSlot(kit, 0, 'turret');
  assert.deepEqual(swap, ['turret', 'barricade', 'wall', ...legacy.slice(1, 6)]);
  const three = equipSlot(kit, 2, 'ultra-wall');
  assert.equal(three.filter(solid).length, 3);
  const next = equipSlot(three, 0, 'gate');
  checkKit(next);
  assert.equal(next[0], 'gate');
  assert.equal(three[0], 'wall');
});

for (const [mapId, ranked] of [['grand-mill', false], ['flour-mill', false], ['flour-mill', true]]) {
  test(`${ranked ? 'ranked' : mapId} restores old or incomplete kits and lets a starter build both walls`, () => {
    const make = loadout => createSimulation({ matchId: 'wall-pair', mapId, ranked, players: [{ id: 'a', loadout }] });
    for (const input of [legacy, gateKit, ['gate', 'turret'], []]) {
      const kit = make(input).snapshot().players[0].loadout;
      checkKit(kit);
      if (mapId === 'flour-mill') assert.ok(kit.every(id => !TOWERS[id].hunt));
    }
    const game = make();
    const { x, y, loadout, cheese } = game.snapshot().players[0];
    assert.deepEqual(loadout, STARTER_LOADOUT);
    const walls = loadout.filter(solid);
    assert.ok(walls.length >= 2);
    for (const [i, type] of walls.slice(0, 2).entries()) {
      const slot = loadout.indexOf(type);
      const tx = x - 1 - i;
      assert.equal(getPlacementError(game.snapshot(), 'a', type, tx, y), null);
      assert.ok(game.command('a', { type: 'build', slot, x: tx, y }).ok);
    }
    const state = game.snapshot();
    assert.deepEqual(state.structures.map(b => b.type), walls.slice(0, 2));
    assert.equal(state.players[0].cheese, cheese - TOWERS[walls[0]].cost - TOWERS[walls[1]].cost);
  });
}
