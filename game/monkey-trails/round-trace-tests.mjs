import test from 'node:test';
import assert from 'node:assert/strict';
import {newSave,advance,beginPendingEncounter,readyBattle,switchMonkey,turn} from './core.mjs';
import {lastRound} from './round-trace.mjs';
import {turnSummary} from './paint-battle.mjs';

function fight(){
  const s=newSave('Trace','capuchin','practice',4);
  advance(s,650,0,650);
  if(s.run.pendingEncounter)beginPendingEncounter(s);
  readyBattle(s);
  s.run.battle.enemyAction={type:'move',id:'strike'};
  return s;
}

test('a replay describes both real hits, independent of live values and save data',()=>{
  const s=fight(),control=fight();
  assert.equal(lastRound(s),null);
  turn(s,'strike');
  const trace=lastRound(s);
  assert.equal(trace.done,true);
  assert.equal(trace.round,1);
  assert.deepEqual(trace.actions.map(x=>x.side),['player','enemy']);
  for(const a of trace.actions){
    assert.equal(a.hit.damage,a.target.hp-a.receiver.hp);
    assert.equal(a.hit.actorId,a.actor.id);
    assert.equal(a.hit.targetId,a.target.id);
  }
  const before=JSON.stringify(s),recap=turnSummary(trace);
  assert.match(recap,/You · Palm Strike −\d+.*Rival · Palm Strike −\d+/);
  assert.equal(turnSummary(lastRound(s)),recap);
  assert.equal(JSON.stringify(s),before);
  assert.equal(lastRound(JSON.parse(before)),null);
  const previous=structuredClone(trace);
  turn(s,'brace');
  turn(control,'strike');turn(control,'brace');
  assert.equal(s.rng,control.rng);
  assert.equal(s.run.monkey.hp,control.run.monkey.hp);
  assert.deepEqual(trace,previous);
  assert.notEqual(trace,lastRound(s));
});

test('guards do not claim a hit, and invalid actions leave the last valid recap',()=>{
  const s=fight();
  turn(s,'brace');
  const trace=lastRound(s);
  assert.equal(trace.actions[0].kind,'guard');
  assert.equal(trace.actions[0].hit,undefined);
  assert.match(turnSummary(trace),/Guard up/);
  assert.throws(()=>turn(s,'not-a-move'));
  assert.equal(lastRound(s),trace);
});

test('switch animation changes the receiver before the enemy acts',()=>{
  const s=fight(),p=structuredClone(newSave('Scout','langur','practice',21).run.monkey);
  p.id='other';s.collection.other=p;s.run.party.push(p.id);
  switchMonkey(s,p.id);
  const [swap,hit]=lastRound(s).actions;
  assert.equal(swap.kind,'switch');
  assert.equal(swap.before[0].species,'capuchin');
  assert.equal(swap.after[0].species,'langur');
  assert.equal(hit.target.id,p.id);
  assert.equal(hit.receiver.hp,p.hp);
});

test('a finishing blow remains playable after the wild opponent leaves combat',()=>{
  const s=fight();
  s.run.battle.enemy.hp=1;s.run.monkey.level=12;
  turn(s,'strike');
  assert.equal(s.run.phase,'befriend');
  const trace=lastRound(s);
  assert.equal(trace.actions.length,1);
  assert.equal(trace.actions[0].hit.damage,1);
  assert.equal(trace.actions[0].after[1].hp,0);
  assert.equal(trace.after[1],null);
  assert.ok(trace.done);
});
