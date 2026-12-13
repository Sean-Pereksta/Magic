import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Game} from '../game/moba-mania/engine.mjs';
import {OnlineMatch} from '../game/moba-mania/online-match.mjs';
import {sector,signals,closestLane} from '../game/moba-mania/signals.mjs';
import {lanePoint} from '../game/moba-mania/data.mjs';

test('eight compass directions, dead zone and lanes use battle coordinates',()=>{
  assert.equal(sector(2,4),-1);
  for(let i=0;i<8;i++)assert.equal(sector(Math.sin(i*Math.PI/4)*40,-Math.cos(i*Math.PI/4)*40),i);
  for(let i=0;i<3;i++)assert.equal(closestLane(lanePoint(i,.4)),i);
});
test('quick pings preserve movement, stay private and use a shared server cooldown',()=>{
  const match=new OnlineMatch({seed:314,roster:[
    [{hero:'grubnak',playerId:'A'},{hero:'vela',playerId:'B'},{hero:'cadence'}],
    [{hero:'ranger',playerId:'C'},{hero:'solstice'},{hero:'dragon'}]
  ]});
  const h=match.players.get('A');
  const ping=(order,lane)=>match.command('A',{type:'ping',order,lane,quick:true,team:1,text:'fake',x:0,y:0});
  assert.equal(ping('bad',1),false);
  assert.equal(ping('push',4),false);
  assert(match.command('A',{type:'moveTo',x:640,y:1100}));
  const target=match.game.controlFor(h).moveTarget;
  for(const [id] of signals){
    assert(ping(id,0));
    assert.equal(match.game.controlFor(h).moveTarget,target);
    const event=match.snapshot('B').events.at(-1);
    assert.equal(event.signal,id);assert.equal(event.team,0);assert.equal(event.sender,h.id);
    assert.notEqual(event.text,'fake');assert(event.x>0);
    assert.equal(match.snapshot('C').events.find(e=>e.type==='ping'),undefined);
    assert.equal(match.snapshot('B').units.find(u=>u.id===h.id).nextPingAt,undefined);
    assert.equal(ping('regroup',0),false);
    assert.equal(match.command('A',{type:'ping',order:'defend',lane:2}),false);
    match.game.time+=2;
  }
});
test('attack, defense and contest issue tactical orders and local saves retain the cooldown',()=>{
  const g=new Game({seed:7}),boss=g.spawnBeast(1);
  for(const id of ['push','defend','beast']){
    assert(g.command(id,0,g.player,true));
    const plan=g.teamPlans[0];
    assert.equal(plan.type,id);assert.equal(plan.lane,id==='beast'?boss.lane:0);
    if(id==='beast')assert.equal(plan.beastId,boss.id);
    assert(!Game.restore(g.serialize()).command('retreat',0));
    g.time+=2;
  }
});
