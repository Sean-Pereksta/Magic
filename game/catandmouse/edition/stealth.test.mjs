import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createSimulation} from './simulation.mjs';
import {generateWorld} from './worlds.mjs';
import {scheduleHorde,HUNT_RULES} from './hunters.mjs';

function game(mapId='grand-mill',matchId='nests') {
  const sim=createSimulation({mapId,matchId,players:[{id:'pip'}]});
  const send=action=>sim.command('pip',action);
  const advance=n=>{ for(let i=0;i<n;i++)sim.step(); return sim.snapshot(); };
  const player=()=>sim.snapshot().players[0];
  return {sim,send,advance,player};
}

test('first arrivals give three seconds of warning, at a single fixed nest on Normal',()=>{
  const {sim,advance}=game();
  const before=advance(599);
  assert.ok(before.nests.every(n=>n.phase==='dormant'));
  const wave=advance(1);
  const nest=wave.nests.find(n=>n.phase==='stirring');
  assert.ok(nest);
  assert.equal(wave.nests.filter(n=>n.phase!=='dormant').length,1);
  const view=sim.snapshot({filtered:true});
  assert.deepEqual(view.nests,[]);
  const cue=view.events.find(e=>e.type==='wave');
  assert.ok(cue && !('x' in cue) && !('countByEntrance' in cue));
  assert.equal(advance(50).nests.find(n=>n.id===nest.id).phase,'active');
  assert.equal(advance(9).enemies.length,1);
  const first=advance(1);
  const scout=first.enemies.find(e=>e.type==='scout');
  assert.equal(scout.entrance,nest.id);
  assert.ok(Math.hypot(scout.x-nest.x,scout.y-nest.y)<.6);
  assert.equal(first.nests.find(n=>n.id===nest.id).phase,'releasing');
  assert.equal(advance(5).enemies.length,2);
  assert.equal(advance(1).enemies.length,3);
});

test('early nest counts scale by difficulty and later waves fit the shortest interval',()=>{
  for(const rules of Object.values(HUNT_RULES)) {
    const lanes=new Set();
    scheduleHorde(1,14,7,8,(type,delay,lane)=>lanes.add(lane),false,rules.nests);
    assert.equal(lanes.size,rules.nests);
  }
  scheduleHorde(30,48,4,8,(_,delay)=>assert.ok(delay>=3000&&delay<17500),true);
});

test('normal movement controls handle sprint and recovery with no ability commands',()=>{
  const {advance,send,player}=game();
  send({type:'pace',mode:'run'});
  send({type:'move',dx:1,dy:0});
  advance(10);
  assert.ok(player().sprinting && player().stamina<100);
  send({type:'move',dx:0,dy:0});
  advance(20);
  assert.equal(player().stamina,100);
  assert.equal(game('flour-mill').send({type:'pace',mode:'run'}).ok,false);
});

test('real cover hides a stationary mouse automatically and mouse holes cross one solid tile',()=>{
  const {advance,send,player}=game();
  const m=generateWorld('grand-mill','nests');
  const origin=player(), home=m.roomAt(origin.x,origin.y);
  const distance=p=>Math.hypot(p.x-player().x,p.y-player().y);
  const walk=point=>{
    assert.ok(send({type:'move',x:point.x,y:point.y}).ok);
    for(let i=0;i<400&&distance(point)>.01;i++)advance(1);
    assert.ok(distance(point)<.01);
  };
  walk(m.hides.find(p=>m.roomAt(p.x,p.y)===home));
  advance(9);
  assert.ok(player().concealed);
  const hole=m.holes.find(p=>m.roomAt(p.x,p.y)===home) || m.holes.slice().sort((a,b)=>distance(a)-distance(b))[0];
  walk(hole);
  assert.equal(m.tiles[(hole.y+hole.ty)/2][(hole.x+hole.tx)/2],'#');
  send({type:'pace',mode:'sneak'});
  send({type:'move',dx:(hole.tx-hole.x)/2,dy:(hole.ty-hole.y)/2});
  advance(1);
  assert.equal(player().x,hole.tx);
  assert.equal(player().y,hole.ty);
});

test('an ordinary wall at an entrance seals that nest temporarily',()=>{
  const {sim,send,player,advance}=game();
  const state=sim.snapshot(), origin=player();
  const distance=p=>Math.hypot(p.x-origin.x,p.y-origin.y);
  const nest=state.nests.sort((a,b)=>distance(a)-distance(b))[0];
  send({type:'pace',mode:'run'});
  assert.ok(send({type:'move',x:nest.x,y:nest.y}).ok);
  for(let i=0;i<140&&Math.hypot(player().x-nest.x,player().y-nest.y)>1;i++)advance(5);
  assert.ok(send({type:'build',slot:0,x:nest.x+2,y:nest.y}).ok);
  const current=()=>sim.snapshot().nests.find(n=>n.id===nest.id);
  assert.equal(current().phase,'blocked');
  assert.equal(current().blockedUntil-sim.snapshot().time,16000);
  advance(321);
  assert.notEqual(current().phase,'blocked');
});

const summonKit=['wall','turret','generator','rabbit','flea','barracks','shield','barricade'];

test('two mice can recruit independently, but extra nests cannot bypass the shared timer',()=>{
  const players=['pip','kit'].map(id=>({id,loadout:summonKit}));
  const sim=createSimulation({matchId:'nests',mapId:'grand-mill',players});
  for(const p of sim.snapshot().players) {
    assert.equal(p.troopLimit,5);
    for(const dy of [-2,2]) {
      assert.ok(sim.command(p.id,{type:'build',slot:4,x:p.x,y:p.y+dy}).ok);
    }
  }
  for(let i=0;i<16;i++)sim.step();
  const first=sim.snapshot({filtered:true});
  assert.deepEqual(first.allies.map(a=>a.ownerId).sort(),['kit','pip']);
  for(let i=0;i<76;i++)sim.step();
  assert.equal(sim.snapshot().allies.length,2);
  for(let i=0;i<28;i++)sim.step();
  const later=sim.snapshot().allies;
  for(const p of players) {
    const pair=later.filter(a=>a.ownerId===p.id);
    assert.equal(pair.length,2);
    assert.ok(pair[1].spawnedAt-pair[0].spawnedAt>=4000);
  }
});

test('stationary mixed producer spam cannot keep replacing a full army against the Cat',()=>{
  // This exact Normal opening previously killed the Cat with 112 recruits.
  const id='solo-mouse';
  const sim=createSimulation({matchId:'nests',mapId:'grand-mill',players:[{id,loadout:summonKit}]});
  const {x,y,troopLimit}=sim.snapshot().players[0];
  assert.equal(troopLimit,6);
  const spots=[];
  for(let u=-5;u<=5;u++)for(let v=-5;v<=5;v++){
    const d=u*u+v*v;
    if(d && d<36)spots.push({x:x+u,y:y+v,d});
  }
  spots.sort((a,b)=>b.d-a.d);
  const seen=new Map();
  let built=0,peak=0;
  for(let tick=0;tick<4400 && sim.status==='active';tick++){
    if(tick%4===0 && spots.length){
      const slot=built<24 ? 2 : 3+built%3;
      const result=sim.command(id,{type:'build',slot,...spots[0]});
      if(result.ok)built++;
      if(result.ok || result.code!=='not-enough-cheese')spots.shift();
    }
    sim.step();
    if(tick%5===0){
      const {allies}=sim.snapshot();
      peak=Math.max(peak,allies.length);
      for(const a of allies)seen.set(a.id,a.spawnedAt);
    }
  }
  assert.ok(built>35);
  assert.equal(peak,troopLimit);
  assert.ok(seen.size>peak,'fallen troops can still be replaced');
  const times=[...seen.values()];
  for(let i=1;i<times.length;i++)assert.ok(times[i]-times[i-1]>=4000);
  assert.equal(sim.status,'lost');
});
