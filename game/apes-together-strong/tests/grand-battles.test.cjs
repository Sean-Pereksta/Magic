const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

function setup() {
  const scope = {ATSUtil: {hash: () => 0}};
  scope.window = scope;
  for (const file of ['sim.js', 'grand-battles.js']) {
    vm.runInNewContext(fs.readFileSync(path.join(__dirname, '..', file), 'utf8'), scope);
  }
  const calls = [];
  const a = {id: 'lead', species: 'gorilla', divisionId: 'reserve', state: 'hold', hp: 100, x: 3200, y: 0};
  const division = {id: 'reserve', commanderId: a.id, memberIds: [a.id]};
  const empty = {any: () => false, rebuild() {}};
  const g = Object.assign(Object.create(scope.ATSGame.prototype), {
    time: 0, king: {x: 0, y: 0}, apes: [a], apesById: new Map([[a.id, a]]),
    _champions: {divisions: {reserve: division}}, hooks: {sound: (...args) => calls.push(args)},
    settlements: [], humans: [], noises: [], rescueFocus: [], world: {sites: new Map()},
    humanGrid: empty, vehicleGrid: empty, focusGrid: empty, noiseGrid: empty,
    performance: {qualityLevel: 0, counters: {simulatedApes: 0}}, blastActive: () => false
  });
  return {g, a, division, calls};
}

test('remote marches keep living actors and elapsed time with fewer expensive updates', () => {
  const {g, a} = setup();
  // The champion module gives distant division members tier one.
  g.actorTier = () => 1;
  a.moving = true;
  let updates = 0, elapsed = 0;
  for (let i = 0; i < 600; i++) {
    g.time = i / 60;
    g.buildRelevance();
    const dt = g.simulateActor(a, 1 / 60, 'ape');
    if (dt) updates++;
    elapsed += dt;
  }
  assert.ok(updates >= 70 && updates <= 81);
  assert.ok(Math.abs(elapsed + a._lodElapsed - 10) < 1e-8);
  assert.equal(g.apesById.get(a.id), a);
  a.moving = false;
  assert.equal(g.companyInterval(a), .25);
  a.palisadeClimb = {};
  assert.equal(g.companyInterval(a), 1 / 15);
});

test('opponents wake near remote units and suspended divisions release their front', () => {
  const {g, a, division} = setup();
  const enemy = {x: a.x + 120, y: 0, hp: 10};
  g.humanGrid = {any: () => true};
  g.buildRelevance();
  assert.equal(g.actorTier(enemy), 1);
  assert.equal(g.actorTier({...enemy, x: 8500}), 2);
  assert.equal(g.companyInterval(a), 1 / 15);
  division.suspended = true;
  g.time = .3;
  g.buildRelevance();
  assert.equal(g.actorTier(enemy), 2);
});

test('two real flanks answer in sequence and a fallen caller stays silent', () => {
  const {g, calls} = setup();
  for (let i = 0; i < 20; i++) {
    const ape = {id: i, hp: 10, state: 'follow', x: i < 10 ? -300 : 500, y: 0};
    g.apes.push(ape);
    g.apesById.set(i, ape);
  }
  g.sound('charge');
  g.time = .8;
  g.buildRelevance();
  assert.deepEqual(calls.map(c => c[0]), ['charge', 'companyAnswer']);
  assert.ok(calls[1][2] < 0);
  g.apesById.get(10).hp = 0;
  g.time = 2;
  g.buildRelevance();
  assert.equal(calls.length, 2);
  g.time = 4;
  g.sound('recall');
  g.time = 6;
  g.buildRelevance();
  assert.ok(calls.at(-1)[2] > 0);
});
