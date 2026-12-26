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
  const enemies = new Map([['e', hunter]]);
  const director = createHunt({ map, difficulty: 'normal', team, structures, allies,
    enemies, random: () => .5, event: (type, e, data) => events.push({ type, e, data }) });
  function step(tick) {
    director.pulse(tick * 50, tick);
    return director.decide(hunter);
  }
  return { tiles, mouse, hunter, director, events, structures, allies, enemies, step };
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
  assert.ok(!step(65).target);
  assert.equal(hunter.intent, 'curious');
  assert.equal(step(80).target, mouse);
  assert.equal(mouse.detection, 'chased');
  tiles[6][9] = '#';
  assert.ok(!step(81).target);
  step(85);
  assert.equal(hunter.intent, 'searching');
  for (let t = 86; t < 350; t++) step(t);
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

test('scout calls are interruptible and reach only listeners in acoustic range', () => {
  for (const interrupt of [true, false]) {
    const { hunter, mouse, events, director, step, enemies, tiles } = arena('scout');
    const add = (id, y) => {
      const ally = { ...hunter, id, type:'rat', facing:Math.PI, y };
      enemies.set(id,ally);
      return ally;
    };
    const near = add('near',9), far = add('far',24), blocked = add('blocked',15);
    for(let x=1;x<31;x++) tiles[12][x]='#';
    step(1);
    assert.ok(!hunter.signalUntil);
    step(30);
    assert.ok(hunter.signalUntil > 3500);
    mouse.x = 26;
    if (interrupt) hunter.lastHitAt = 1600;
    for (let t=31;t<=85;t++) {
      step(t);
      for(const e of [near,far,blocked])director.decide(e);
    }
    assert.equal(events.some(e => e.type === 'squeak'), !interrupt);
    assert.equal(near.intent,interrupt?'roaming':'investigating');
    assert.equal(far.intent,'roaming');
    assert.equal(blocked.intent,'roaming');
    assert.equal(director.alerted, false, 'a mouse sighting cannot dispatch a siege');
    step(300); step(305);
    assert.equal(mouse.detection, 'hidden');
  }
});

test('a building is reported only by physical delivery to an unsealed nest',()=>{
  const {director,structures,hunter,mouse,events,step}=arena('runner');
  const nest={x:2,y:20,id:'west',blockedUntil:0};
  director.nests.push(nest);
  mouse.x=27;
  structures.set(6*32+9,{id:'farm',type:'farm',hp:25,x:9,y:6});
  step(1);
  assert.equal(hunter.intent,'reporting');
  assert.equal(director.awareness('farm'),'discovered');
  assert.equal(director.awareness('unseen'),'hidden');
  assert.equal(director.alerted,false);
  hunter.x=2;hunter.y=20;
  nest.blockedUntil=950;
  step(10);
  assert.equal(director.alerted,false);
  step(20);
  assert.equal(director.alerted,true);
  assert.equal(director.awareness('farm'),'reported');
  assert.equal(events.filter(e=>e.type==='report').length,1);
  step(21+HUNT_RULES.normal.memory/50);
  assert.equal(director.alerted,false);
});

test('a fleeting glimpse resets, and only a witness sees a mouse enter cover',()=>{
  const {mouse,hunter,step,tiles,director,enemies}=arena('rat');
  step(1);step(15);
  assert.ok(hunter.suspicion>0);
  tiles[6][9]='#';step(20);tiles[6][9]='.';
  step(25);step(35);
  assert.ok(!hunter.signalUntil);
  step(55);
  assert.ok(hunter.signalUntil);
  mouse.concealed=true;
  const late={type:'rat',hp:12,x:6,y:6,facing:0,id:'late'};
  enemies.set('late',late);
  step(85);director.decide(late);
  assert.equal(hunter.intent,'chasing');
  assert.equal(late.suspicion,0);
});

test('alerted raids bring heavy squads and captains from multiple entrances', () => {
  const party = [];
  scheduleHorde(12, 40, 1, 8, (type, delay, lane, role, group) => party.push({type, delay, lane, role, group}), true);
  const squad = party.filter(p => p.group === 1);
  assert.equal(new Set(squad.map(p => p.lane)).size, 1);
  assert.ok(squad.every(p => p.role === 'siege'));
  assert.ok(party.some(p => p.type === 'captain'));
  assert.ok(new Set(party.map(p => p.lane)).size > 1);
  assert.ok(party.filter(p=>p.group%3===1).every(p=>p.lane===1));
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
  assert.ok(!step(1).target);
  assert.equal(step(15).sprinting,false);
  assert.equal(step(25).sprinting,true);
  const building = {id:'perch',type:'turret',x:mouse.x,y:mouse.y,hp:40};
  structures.set(mouse.y*32+mouse.x,building);
  mouse.climbHeight=1.22;
  assert.equal(step(30).target,building);
  assert.equal(hunter.intent,'besieging');
  hunter.hp=35;
  step(35);step(40);
  assert.equal(events.filter(e=>e.type==='enraged').length,1);
});
