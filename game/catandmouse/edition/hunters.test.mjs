import test from 'node:test';
import assert from 'node:assert/strict';
import { createHunt, scheduleHorde, HUNT_RULES } from './hunters.mjs';
import { createSimulation } from './simulation.mjs';

// A controlled arena for exercising perception independently of room layout.
function arena(type = 'cat', surface = '') {
  const size = 32;
  const tiles = Array.from({ length: size }, (_, y) =>
    Array.from({ length: size }, (_, x) => x && y && x < size - 1 && y < size - 1 ? '.' : '#'));
  const map = { size, tiles, surface: () => surface, rooms: [{ id: 1, cx: 18, cy: 16, exits: [] }], roomAt: () => null };
  const mouse = { id:'m', hp:62, x:12, y:6 };
  const hunter = { id:'e', type, hp:100, maxHp:100, x:5, y:6, facing:0, lastHitAt:-5000 };
  const events = [], structures = new Map(), team = new Map([['m', mouse]]), allies = new Map();
  const director = createHunt({ map, difficulty: 'normal', team, structures, allies,
    enemies: new Map([['e', hunter]]), random: () => .5, event: (type, e, data) => events.push({ type, e, data }) });
  function step(tick) {
    director.pulse(tick * 50, tick);
    return director.decide(hunter);
  }
  return { tiles, mouse, hunter, director, events, structures, allies, step };
}

test('cover and sneaking prevent sight, construction triggers investigation, direct pursuit requires sight', () => {
  const { mouse, hunter, tiles, step } = arena();
  tiles[6][9] = '#';
  assert.ok(!step(1).target);
  assert.equal(mouse.detection, 'hidden');
  mouse.noiseUntil = 1800;
  for (let t = 2; t <= 25; t++) step(t);
  assert.equal(hunter.intent, 'investigating');
  assert.equal(mouse.detection, 'suspected');
  tiles[6][9] = '.';
  mouse.sneak = true;
  for (let t = 26; t <= 60; t++) assert.ok(!step(t).target);
  mouse.sneak = false;
  assert.equal(step(65).target, mouse);
  assert.equal(mouse.detection, 'chased');
  tiles[6][9] = '#';
  assert.ok(!step(66).target);
  step(70);
  assert.equal(hunter.intent, 'searching');
  for (let t = 71; t < 350; t++) step(t);
  assert.equal(mouse.detection, 'hidden');
});

test('a tracker reads tracks behind it but cannot recover them from water', () => {
  for (const ground of ['water', 'snow']) {
    const { mouse, hunter, step } = arena('tracker', ground);
    hunter.facing = Math.PI;
    mouse.sneak = true;
    mouse.vx = 1;
    mouse.x = 10;
    step(1);
    assert.equal(mouse.detection, ground === 'water' ? 'hidden' : 'tracked');
    assert.equal(hunter.intent, ground === 'water' ? 'roaming' : 'tracking');
  }
});

test('a decoy can mask a running mouse, and an alarm reports only the bell position', () => {
  const { hunter, mouse, structures, events, step } = arena();
  hunter.facing = Math.PI;
  mouse.running = true;
  mouse.vx = 5;
  const put = (type, x, y) => structures.set(y * 32 + x,
    { id:type, type, x, y, hp:10, disabledUntil:0, readyAt:0 });
  put('alarm', 10, 8);
  put('decoy', 5, 20);
  step(1);
  assert.equal(mouse.noise, 12);
  assert.equal(mouse.detection, 'hidden');
  assert.equal(hunter.intent, 'listening');
  assert.equal(hunter.facing, Math.PI / 2);
  const alarms = events.filter(entry => entry.type === 'alarm');
  assert.equal(alarms.length, 1);
  assert.equal(alarms[0].e.id, 'alarm');
  assert.equal(alarms[0].data.kind, 'cat');
});

test('hiding allied troops stay out of sight until a hunter moves close', () => {
  const { allies, mouse, step } = arena('rat');
  mouse.x = 25;
  const ally = { id:'ally', x:9, y:6, hp:10, order:'hide' };
  allies.set(ally.id, ally);
  assert.ok(!step(1).target);
  ally.x = 7;
  assert.equal(step(5).target, ally);
});

test('report is delayed, interruptible, and expires if the mouse escapes', () => {
  for (const interrupt of [true, false]) {
    const { hunter, mouse, events, director, step } = arena('scout');
    step(1);
    assert.ok(hunter.signalUntil > 2000);
    assert.equal(director.alerted, false);
    mouse.x = 26;
    if (interrupt) hunter.lastHitAt = 100;
    for (let t = 2; t < 60; t++) step(t);
    assert.equal(director.alerted, !interrupt);
    assert.equal(events.some(e => e.type === 'report'), !interrupt);
    for (let t = 60; t < 60 + HUNT_RULES.normal.memory / 50; t++) step(t);
    assert.equal(director.alerted, false);
  }
});

test('alerted raids bring heavy squads and captains from multiple entrances', () => {
  const party = [];
  scheduleHorde(12, 40, 1, 8, (type, delay, lane, role, group) => party.push({type, delay, lane, role, group}), true);
  const squad = party.filter(p => p.group === 1);
  assert.equal(new Set(squad.map(p => p.lane)).size, 1);
  assert.ok(squad.every(p => p.role === 'siege'));
  assert.ok(party.some(p => p.type === 'captain'));
  assert.equal(new Set(party.map(p => p.lane)).size, 8);
});

test('massive maps start with a stronger, mobile boss, bounded squads, and deterministic pursuit', () => {
  const options = { matchId:'scouts', mapId:'grand-mill', players:[{id:'a'}], startingWave:10 };
  const sim = createSimulation(options), repeat = createSimulation(options);
  const original = createSimulation({ ...options, mapId:'flour-mill' }).snapshot();
  const start = sim.snapshot();
  assert.ok(Math.abs(start.enemies[0].maxHp - original.enemies[0].maxHp * 2) <= 1);
  for (let i = 0; i < 1200; i++) { sim.step(); repeat.step(); }
  const end = sim.snapshot();
  assert.deepEqual(end, repeat.snapshot());
  assert.notEqual(end.enemies[0].x, start.enemies[0].x);
  assert.ok(end.enemies.length <= 75);
  assert.ok(end.enemies.some(e => e.type === 'scout'));
  assert.ok(end.nextWaveAt > end.time);
  assert.equal(end.enemies.filter(e => e.type === 'cat').length, 1);
});

test('the Cat commits to a sprint on sight and breaks the support under a rooftop mouse', () => {
  const { step, mouse, structures, hunter, events } = arena();
  assert.equal(step(1).sprinting,false);
  assert.equal(step(15).sprinting,true);
  const building = {id:'perch',type:'turret',x:mouse.x,y:mouse.y,hp:40};
  structures.set(mouse.y*32+mouse.x,building);
  mouse.climbHeight=1.22;
  assert.equal(step(20).target,building);
  assert.equal(hunter.intent,'besieging');
  hunter.hp=35;
  step(25);step(30);
  assert.equal(events.filter(e=>e.type==='enraged').length,1);
});
