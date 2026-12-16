import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import vm from 'node:vm';
import * as FFUnits from '../units.js';
import {applyEvolution} from '../evolutions.js';

const require=createRequire(import.meta.url);
const {createCombatAdapter,extractFunction,loadModules}=require('../../../server/faction-forge/simulator.cjs');
const {stateFor}=require('../balance-benchmark.cjs');
const html=readFileSync(new URL('../../crowncouncil.html',import.meta.url),'utf8');
const modules=await loadModules();
const TROOPS=createCombatAdapter({modules,seed:'burrow'}).troops;

// Exercise the same named combat functions extracted by the server, including
// the real multi-tile collision check and the ordinary movement cooldown.
function diveFixture(){
  const context=vm.createContext({TROOPS,FFUnits,MOVE_MS:500,inside:(x,y)=>x>=0&&x<8&&y>=0&&y<16,
    forgeCombatHooks:st=>({event:e=>st.field.syncedFx.push(e)})});
  const names=['unitSize','rectDistance','rectangleFree','canMoveTo','isBacklineUnit','canStepNow','attemptBurrow'];
  vm.runInContext(names.map(name=>extractFunction(html,name)).join('\n'),context);
  const u={id:'u',p:0,type:'burrower',hp:18,x:3,y:10,burrow:true,burrowDist:TROOPS.burrower.burrowDist,burrowCd:2200};
  const prey={id:'med',type:'medic',hp:11,p:1,x:3,y:2};
  const units=[u,prey],field={units,wards:[],syncedFx:[]};
  return {u,prey,units,field,dive:(now=1000)=>context.attemptBurrow(u,units,{field},now)};
}

test('Burrower bypasses a blocking tank, avoids wards and reserves its legal exit',()=>{
  const {u,prey,units,field,dive}=diveFixture();
  units.push({id:'tank',type:'guardian',p:1,x:3,y:9,hp:30},
    {id:'golem',type:'golem',p:1,x:1,y:0,hp:40},
    {id:'fake',type:'miragewarden',illusion:true,p:1,x:4,y:5,hp:4});
  u.targetId='tank';
  field.wards.push({x:3,y:1,hp:3,until:3000});
  assert.equal(dive(),prey);
  assert.deepEqual([u.x,u.y,u.targetId],[4,1,prey.id]);
  assert.equal(prey.ambushedBySide,0);
  assert.ok(prey.ambushedUntil>1000);
  assert.equal(u.nextBurrow,3200);
  assert.ok(u.nextStep>1000);
  prey.y=6;
  assert.equal(dive(3199),null);
  assert.equal(field.syncedFx.length,1);
  assert.equal(dive(3200),prey);
});

test('reveal, control, and attack recovery hold the dive without consuming it',()=>{
  for(const key of ['revealedUntil','bindUntil','statusShockUntil','nextAtk','nextStep']){
    const {u,field,dive,prey}=diveFixture();
    u[key]=1400;
    assert.equal(dive(),null,key);
    assert.deepEqual([u.x,u.y,field.syncedFx.length,u.nextBurrow],[3,10,0,undefined]);
    assert.equal(dive(1400),prey);
  }
  const {units,dive,prey}=diveFixture();
  const hawk={id:'hawk',type:'signalhawk',p:1,x:4,y:2,hp:8};
  units.push(hawk);
  assert.equal(dive(),null);
  hawk.statusShockUntil=2000;
  assert.equal(dive(),prey);
});

test('no clipping through a packed perimeter, no self-teleport, and respect the evolution range',()=>{
  const {u,units,dive,prey}=diveFixture();
  for(let x=2;x<=4;x++)for(let y=1;y<=3;y++)if(x!==3||y!==2){
    units.push({id:x+'-'+y,type:'hellspawn',p:0,x,y,hp:8});
  }
  assert.equal(dive(),null);
  units.splice(2);
  prey.y=0;u.y=11;
  assert.equal(dive(),null);
  u.lvl=2;u.maxhp=18;
  applyEvolution(u,'a');
  assert.equal(dive(),prey);
  assert.deepEqual([u.x,u.y],[3,1]);
  assert.equal(dive(6000),null);
});

test('both replay seats emerge behind a backliner, strike from the exit, and apply one rank-III snare',()=>{
  const team={name:'Diver',faction:'Helions',types:['burrower']};
  const foe={name:'Screen',faction:'Helions',types:['hellspawn','roach']};
  for(const p of [0,1])for(const path of ['a','b']){
    const state=stateFor(p?foe:team,p?team:foe,3);
    state.evolutions['p'+p].burrower=path;
    const replay=createCombatAdapter({seed:'dive',modules}).battle(state);
    const [initial,first]=replay.frames;
    const actor=initial.units.find(v=>v.type==='burrower');
    const target=first.units.find(v=>v.type==='roach');
    const landed=first.units.find(v=>v.id===actor.id);
    const events=first.syncedFx.filter(e=>e.sourceId===actor.id);
    const dive=events.find(e=>e.kind==='burrow');
    const strike=events.find(e=>e.kind==='attack');
    assert.deepEqual([dive.x,dive.y],[actor.x,actor.y]);
    assert.deepEqual([dive.targetX,dive.targetY],[landed.x,landed.y]);
    assert.deepEqual([strike.x,strike.y,strike.at,strike.targetId],[landed.x,landed.y,dive.at,target.id]);
    assert.equal(landed.y,strike.targetY+(p?1:-1));
    assert.ok(target.hp<target.maxhp);
    assert.equal(events.filter(e=>e.kind==='binding').length,1);
    assert.equal(target.bindUntil,dive.at+450);
    assert.ok(first.poison.some(v=>v.p===p&&v.x===landed.x&&v.y===landed.y));
  }
});

test('Hell Spawn share Herald focus and gain bounded rank-III attack and movement haste',()=>{
  const context=vm.createContext({TROOPS,FFUnits,W:8,inside:(x,y)=>x>=0&&x<8&&y>=0&&y<16});
  const names=['unitSize','rectDistance','rectangleFree','canMoveTo','stepToward','pickTarget'];
  vm.runInContext(names.map(name=>extractFunction(html,name)).join('\n'),context);
  const u={type:'hellspawn',id:'runner',p:0,hp:10,x:3,y:10,cd:1000,legendary:true};
  const another={...u,id:'mate',x:4,legendary:false};
  const enemy={id:'victim',type:'medic',p:1,hp:20,x:3,y:2};
  const field={units:[u,another,enemy]};
  assert.equal(FFUnits.attackCooldown(u,1200,{field}),850);
  for(let i=0;i<3;i++)assert.ok(context.stepToward(u,enemy,field.units));
  assert.equal(u.y,6);
  assert.equal(FFUnits.attackCooldown(u,1200,{field}),1000);
  field.units.push({type:'hiveherald',id:'chief',p:0,hp:8,x:4,y:7,heraldFocusId:'focus'},
    {...enemy,id:'focus',x:4,y:5});
  enemy.y=5;
  assert.equal(context.pickTarget(u,field.units,field).id,'focus');
});

test('Apex Venom and Ambush Fang give a single opening follow-up after a leap',()=>{
  for(const path of ['a','b']){
    const state=stateFor({name:'Leap',faction:'Helions',types:['viper']},{name:'Screen',faction:'Helions',types:['roach']},3);
    state.evolutions.p0.viper=path;
    const replay=createCombatAdapter({seed:'test',modules}).battle(state);
    const events=[...new Map(replay.frames.flatMap(f=>f.syncedFx).map(e=>[e.id,e])).values()];
    const moves=events.filter(e=>e.unitType==='viper');
    const leap=moves.find(e=>e.kind==='venom'&&!e.followUp);
    const extras=moves.filter(e=>e.kind==='ambush'||e.kind==='venom'&&e.followUp);
    assert.equal(extras.length,1);
    assert.ok(extras[0].at>=leap.at);
    assert.ok((extras[0].amount||extras[0].targets[0].amount)>0);
  }
});

test('rank-III BloodBurst wounds only surviving enemies hit by its stronger blast',()=>{
  const state=stateFor({name:'Burst',faction:'Helions',types:['blood']},{name:'Screen',faction:'Helions',types:['defiler','defiler']},3);
  state.evolutions.p0.blood='a';
  const replay=createCombatAdapter({seed:'detonate',modules}).battle(state);
  const frame=replay.frames.find(f=>f.syncedFx.some(e=>e.kind==='attack'&&e.unitType==='blood'));
  const blast=frame.syncedFx.find(e=>e.kind==='attack'&&e.unitType==='blood');
  assert.equal(blast.targets.length,2);
  const splash=blast.targets.find(hit=>hit.id!==blast.targetId);
  const damage=replay.frames[0].units.find(u=>u.type==='blood').dmg;
  assert.ok(splash.amount>Math.floor(damage*.6)-TROOPS.defiler.base.armor);
  for(const u of frame.units.filter(u=>u.hp>0&&u.p===1))assert.equal(u.woundUntil,blast.at+2200);
});
