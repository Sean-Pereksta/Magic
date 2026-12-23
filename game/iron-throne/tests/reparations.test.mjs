import test from 'node:test';
import assert from 'node:assert/strict';
import { createGame } from './fixtures/legacy-game.mjs';
import { onlineGame, activateForTest } from './fixtures/online-game.mjs';
import { applyCommand } from '../multiplayer-commands.mjs';
import { splitCampaign, playerView, joinCampaign } from '../multiplayer-state.mjs';
import { kingdom, parseSave } from '../core.mjs';
import { verifyPledges } from '../diplomacy.mjs';
import { knowledgeView } from '../fog.mjs';
import { storyById } from '../stories.mjs';
import { repairOptions, repairPledge, validateRepairs } from '../reparations.mjs';

const creditor = 'ashen', debtor = 'wintermere', id = 'pledge-old';
const options = s => repairOptions(s, creditor, id);
const choose = (s, choice) => repairPledge(s, creditor, id, choice);
const story = s => storyById(s, creditor, debtor, 'pledge:' + id);
const food = (s, house) => kingdom(s, house).resources.food;
function campaign() {
  const s = createGame();
  s.turn = 8;
  s.pledges.push({id, debtor, creditor, status:'pending', created:3, deadline:8, held:0, delivered:false, breached:false,
    intent:{type:'PROMISE', giveAmount:20, giveResource:'food', receiveAmount:0, receiveResource:'gold', duration:5, targetId:''}});
  verifyPledges(s);
  assert.equal(s.pledges[0].status, 'broken');
  s.turn = 18;
  kingdom(s, debtor).resources.food = 20;
  return s;
}

test('the AI can offer only affordable terms, and a stale client cannot force delivery', () => {
  const s = campaign();
  assert.deepEqual(options(s).map(o => o.choice), ['full','split','forgive']);
  const view = knowledgeView(s, creditor);
  assert.equal(food(view, debtor), 0);
  assert.deepEqual(options(view), options(s));
  assert.equal(choose(view, 'full').ok, false);
  assert.deepEqual(options(knowledgeView(s, 'vesper')), []);
  kingdom(s, debtor).resources.food = 12;
  assert.deepEqual(options(s).map(o => o.choice), ['split','forgive']);
  assert.equal(choose(s, 'full').ok, false);
  kingdom(s, debtor).resources.food = 11;
  assert.deepEqual(options(s).map(o => o.choice), ['forgive']);
  assert.equal(choose(s, 'split').ok, false);
  assert.equal(food(s, debtor), 11);
  assert.equal(s.pledges.length, 1);
  kingdom(s, debtor).resources.food = 50;
  Object.assign(kingdom(s, debtor).relations[creditor], {trust:-100, opinion:-100});
  assert.deepEqual(options(s).map(o => o.choice), ['forgive']);
});

test('split payment keeps the original breach, survives a reload and settles only once', () => {
  let s = campaign();
  const start = food(s, creditor);
  assert.ok(choose(s, 'split').ok);
  assert.equal(choose(s, 'full').ok, false);
  assert.equal(food(s, debtor), 8);
  assert.equal(food(s, creditor), start + 12);
  assert.equal(s.pledges[1].repairOf, id);
  assert.equal(s.pledges[1].deadline, 20);
  assert.equal(s.pledges[1].intent.giveAmount, 8);
  assert.match(story(s).text, /12 food paid.*8 due by turn 20/);
  s = parseSave(JSON.stringify(s));
  s.turn = 19;
  verifyPledges(s);
  assert.equal(food(s, debtor), 8);
  s.turn = 20;
  verifyPledges(s);
  verifyPledges(s);
  assert.equal(food(s, debtor), 0);
  assert.equal(food(s, creditor), start + 20);
  assert.equal(s.pledges[0].status, 'broken');
  assert.equal(s.pledges[0].repair.status, 'settled');
  assert.equal(s.pledges[1].status, 'fulfilled');
  assert.match(story(s).text, /broken.*settled.*20 food paid/);
  assert.deepEqual(options(s), []);
  validateRepairs(s);
});

test('full payment and forgiveness both close a debt and leave the broken oath intact', () => {
  for (const choice of ['full', 'forgive']) {
    const s = campaign(), paid = choice === 'full' ? 20 : 0;
    const start = food(s, creditor);
    assert.ok(choose(s, choice).ok);
    assert.equal(food(s, creditor), start + paid);
    assert.equal(food(s, debtor), 20 - paid);
    assert.equal(s.pledges.length, 1);
    assert.equal(s.pledges[0].status, 'broken');
    assert.equal(s.pledges[0].repair.paid, paid);
    assert.equal(s.pledges[0].repair.status, paid ? 'settled' : 'forgiven');
    assert.equal(choose(s, choice).ok, false);
    assert.match(story(s).text, paid ? /settled/ : /forgiven/);
    validateRepairs(s);
  }
});

test('war, embargo, and depleted stores prevent the second payment without creating a second claim', () => {
  for (const block of [
    s => s.wars.push('ashen:wintermere'),
    s => s.treaties.push({type:'embargo', parties:['ashen','vesper'], targetId:debtor, expires:25}),
    s => { kingdom(s, debtor).resources.food = 0; }
  ]) {
    const s = campaign(), blocked = structuredClone(s);
    block(blocked);
    assert.equal(choose(blocked, 'split').ok, false);
    assert.ok(choose(s, 'split').ok);
    const received = food(s, creditor);
    block(s);
    s.turn = 20;
    verifyPledges(s);
    assert.equal(food(s, creditor), received);
    assert.equal(s.pledges[0].repair.status, 'failed');
    assert.equal(s.pledges[0].repair.paid, 12);
    assert.equal(s.pledges[1].status, 'broken');
    assert.deepEqual(repairOptions(s, creditor, s.pledges[1].id), []);
    assert.match(story(s).text, /8 outstanding/);
    validateRepairs(s);
  }
});

test('ineligible actors, human debtors, military promises and operations cannot be collected', () => {
  const s = campaign();
  assert.equal(repairPledge(s, debtor, id, 'full').ok, false);
  assert.equal(repairPledge(s, 'vesper', id, 'full').ok, false);
  s.controllers = {ashen:{kind:'human'}, wintermere:{kind:'human', substitute:true}};
  assert.deepEqual(options(s), []);
  s.controllers.wintermere.kind = 'ai';
  s.pledges[0].operationId = 'operation-1';
  assert.deepEqual(options(s), []);
  delete s.pledges[0].operationId;
  s.pledges[0].intent.type = 'PLEDGE_DEFEND';
  assert.deepEqual(options(s), []);
});

test('bad amounts, forged linked pledges and projected options are rejected on load', () => {
  const s = campaign();
  assert.ok(choose(s, 'split').ok);
  for (const corrupt of [
    ([p]) => { p.repair.paid++; },
    ([p]) => { p.repairOptions = []; },
    ([,p]) => { p.repairOf = 'unknown'; },
    ([,p]) => { p.debtor = 'vesper'; },
    ([,p]) => { p.intent.giveAmount = 18; },
    ([,p]) => { p.intent.giveResource = 'gold'; },
    ps => ps.pop()
  ]) {
    const bad = structuredClone(s);
    corrupt(bad.pledges);
    assert.throws(() => parseSave(JSON.stringify(bad)), /pledge repair/);
  }
});

test('open and linked debts survive the ordinary sixty-pledge history window', () => {
  const s = campaign();
  const backlog = prefix => Array.from({length:61}, (_, i) => ({...s.pledges[0], id:prefix+i, status:'fulfilled', repair:undefined}));
  s.pledges.push(...backlog('first'));
  verifyPledges(s);
  assert.ok(choose(s, 'split').ok);
  s.pledges.push(...backlog('second'));
  verifyPledges(s);
  assert.ok(s.pledges.some(p => p.id === id));
  assert.ok(s.pledges.some(p => p.repairOf === id));
  validateRepairs(s);
  s.turn = 20;
  verifyPledges(s);
  assert.ok(!s.pledges.some(p => p.id === id || p.repairOf === id));
  validateRepairs(s);
});

test('only the active creditor can confirm the offer through a lobby command, once', () => {
  const {state:s, meta} = onlineGame(1);
  activateForTest(s, meta, creditor);
  s.pledges.push({...campaign().pledges[0], created:0, deadline:1});
  kingdom(s, debtor).resources.food = 20;
  const {canonical, world, privateByHouse} = splitCampaign(s);
  const view = playerView(world, privateByHouse[creditor], creditor);
  assert.deepEqual(options(view), options(s));
  assert.deepEqual(options(world), []);
  const restored = joinCampaign(canonical, privateByHouse);
  const command = {id:'repair-test', clientId:'repair-client', sequence:1, uid:'u0', actorHouseId:creditor,
    turn:s.turn, stateVersion:meta.stateVersion, epoch:meta.epoch, activationId:meta.activationId,
    type:'repair', args:{pledge:id, choice:'split', amount:999}};
  assert.equal(applyCommand(restored, meta, {...command, uid:'other'}).ok, false);
  assert.equal(applyCommand(restored, meta, {...command, activationId:0}).ok, false);
  assert.ok(applyCommand(restored, meta, command).ok);
  assert.equal(applyCommand(restored, meta, command).ok, false);
  assert.equal(food(restored, debtor), 8);
  assert.equal(restored.pledges[0].repair.paid, 12);
});
