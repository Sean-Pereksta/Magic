import {test} from 'node:test';
import assert from 'node:assert/strict';
import {writtenPlay,matchesCategory} from './transcript.mjs';
import {scoringWeights} from './player-stats.mjs';
import {formatPlay} from './play-formatter.mjs';
import {playsFromSummary,createPlayTracker} from './play-tracker.mjs';

const play=(text,extra={})=>{
  const raw={text,...extra};
  return {...formatPlay(raw),raw,key:'id:1'};
};

test('compact and fantasy calls use only attributed yardage and the chosen scoring rules',()=>{
  const pass=play('Joe Burrow pass deep middle to Chase for 24 yards.');
  assert.equal(writtenPlay(pass,'standard'),pass.text);
  assert.equal(writtenPlay(pass,'compact'),'Joe Burrow → Chase · +24 yd');
  assert.equal(writtenPlay(pass,'fantasy',{weights:scoringWeights('ppr')}),'Chase +3.4 · Joe Burrow +0.96 · Est. pts');
  assert.match(writtenPlay(pass,'fantasy',{weights:scoringWeights('half')}),/Chase \+2.9/);
  const td=play('Chase 12 Yd pass from Joe Burrow (Kicker Kick)',{scoreValue:6});
  assert.equal(writtenPlay(td,'fantasy',{weights:scoringWeights('custom',{passTD:6,rec:0})}),'Chase +7.2 · Joe Burrow +6.48 · Est. pts · TD');
  const run=play('Some Runner left end for -2 yards.');
  assert.equal(writtenPlay(run,'fantasy'),'Some Runner -0.2 · Est. pts');
});

test('written styles retain original outcomes on disputed or complex plays',()=>{
  for(const text of [
    'Some Runner left end for 2 yards. FUMBLES, recovered by Other Player.',
    'Joe Burrow pass short left to Chase for 12 yards. Lateral to Other Player for 4 yards.',
    'Some Runner left end for 12 yards, TOUCHDOWN. Penalty, No Play.',
    'Joe Burrow pass incomplete intended for Chase.'
  ]){
    const entry=play(text);
    for(const style of ['fantasy','compact','broadcast'])assert.equal(writtenPlay(entry,style),entry.text);
  }
  const detailed=play('Some Runner up the middle for 1 yard.',{end:{downDistanceText:'2nd & 9 at DET 30'}});
  assert.match(writtenPlay(detailed,'detailed'),/2nd & 9 at DET 30/);
});

test('event filters handle passing touchdowns, turnovers and overturned scores',()=>{
  const td=play('Chase 12 Yd pass from Joe Burrow (Kicker Kick)',{scoreValue:6});
  for(const category of ['scoring','big','touchdown','pass'])assert.equal(matchesCategory(td,category),true);
  assert.equal(matchesCategory(td,'special-teams'),false);
  assert.equal(matchesCategory(play('Touchdown reversed. No play.',{scoreValue:6}),'scoring'),false);
  assert.equal(matchesCategory(play('Pass INTERCEPTED by D. Back.'),'turnover'),true);
  assert.equal(matchesCategory(play('Kicker 30 yard field goal is GOOD.'),'scoring'),true);
  assert.equal(matchesCategory(play('Kicker 30 yard field goal is NO GOOD.'),'scoring'),false);
});

test('drive grouping survives partial updates from the same drive and silent corrections',()=>{
  const p1={id:'1',text:'First play.'},p2={id:'2',text:'Second play.'},event={id:'10'};
  const summary={drives:{previous:[{id:'a',team:{id:1},plays:[p1]}],current:{start:{clock:{displayValue:'12:23'}},team:{id:2},plays:[p2]}}};
  const batch=playsFromSummary(summary,p2);
  assert.deepEqual(batch.map(p=>p.driveId),['a','id:2']);
  assert.equal(batch[1].driveStart,'12:23');
  const tracker=createPlayTracker();
  tracker.ingest(event,[p2]);
  const {history,announcements}=tracker.ingest(event,batch,{complete:true});
  assert.equal(history.at(-1).raw.driveId,'id:2');
  assert.equal(announcements.length,0);
});
