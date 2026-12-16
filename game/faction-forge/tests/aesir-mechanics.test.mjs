import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import * as units from '../units.js';
import {applyEvolution} from '../evolutions.js';
import {loadModules,createCombatAdapter,extractFunction} from '../../../server/faction-forge/simulator.cjs';

// Exercise the actual shared browser functions at deterministic positions.
const html=readFileSync(new URL('../../crowncouncil.html',import.meta.url),'utf8');
const modules=await loadModules();
const catalog=createCombatAdapter({modules,seed:'aesir'}).troops;
function piece(type,p,x,y,extras={}) {
  const {base,...spec}=catalog[type];
  return {...spec,...base,id:type,type,p,x,y,maxhp:base.hp,lvl:1,...extras};
}
function field(...pieces) {
  const state={field:{units:pieces,wards:[],syncedFx:[]}};
  let now=1000;
  const ctx=vm.createContext({
    Date:{now:()=>now},FFUnits:units,TROOPS:catalog,MOVE_MS:500,
    inside:(x,y)=>x>=0&&x<8&&y>=0&&y<16,
    forgeCombatHooks:()=>({event:e=>state.field.syncedFx.push(e),distance:ctx.rectDistance,applyDamage:ctx.applyDamage})
  });
  const functions=['attack','unitSize','rectDistance','nearestPointOnRectToUnit','unitCenter','troopBodyClass',
    'tilesOnLine','applyWardShields','applyDamage','auraDamageReduceFor','healAction','healScale','wardAction',
    'placeWard','wardsShoot','wardsHeal','reduceDamageForTarget','tryKnock','canMoveTo','rectangleFree',
    'canStepNow','blinkIfNeeded','chainLightning','isSupportUnit'];
  vm.runInContext(functions.map(name=>extractFunction(html,name)).join('\n'),ctx);
  return {state,ctx,events:state.field.syncedFx,at:t=>{now=t;},attack:(a,b)=>ctx.attack(a,b,now,state)};
}

test('Rune Binder stops an active dive, freezes actions until expiry and emits one timed cast',()=>{
  const binder=piece('runebinder',0,3,9),diver=piece('viper',1,3,7),other=piece('roach',1,2,8);
  const {state,ctx,events,attack}=field(binder,other,diver);
  assert.equal(units.chooseTacticalTarget(binder,state.field.units,1000),diver);
  attack(binder,diver);
  assert.equal(diver.bindUntil,2200);
  assert.ok(!diver.statusShockUntil);
  assert.equal(units.chooseTacticalTarget(binder,state.field.units,1001),other);
  assert.equal(ctx.canStepNow(diver,2199),false);
  diver.y=8;
  attack(diver,binder);
  assert.equal(binder.hp,binder.maxhp);
  const attacks=events.filter(e=>e.kind==='attack');
  assert.equal(attacks.length,1);
  assert.equal(attacks[0].bindDuration,1200);
  assert.equal(attacks[0].targetId,diver.id);
  assert.equal(ctx.canStepNow(diver,2200),true);
});

test('an intercept redirects both the bind and its visual target, with a single allied Greater Bind bonus',()=>{
  const binder=piece('runebinder',0,3,9,{legendary:true,bindDur:1620});
  const guard=piece('guardian',1,3,7),medic=piece('medic',1,3,6);
  const battle=field(binder,guard,medic);
  battle.attack(binder,medic);
  const cast=battle.events.find(e=>e.kind==='attack');
  assert.equal(cast.targetId,guard.id);assert.equal(cast.targetY,guard.y);
  assert.equal(guard.bindUntil,2620);assert.ok(!medic.bindUntil);
  assert.equal(units.consumeRuneCharge({type:'rifleman',p:0},guard,1020),0);
  assert.equal(units.consumeRuneCharge({type:'storm',p:1},guard,1020),0);
  assert.equal(units.consumeRuneCharge({type:'storm',p:0},guard,1020),1);
  assert.equal(units.consumeRuneCharge({type:'phaser',p:0},guard,1030),0);
});

test('a bound caster cannot heal, build or blink. A successful legendary blink rejects hits for 650ms',()=>{
  const phaser=piece('phaser',0,3,7,{legendary:true,hp:3,bindUntil:2200});
  const medic=piece('medic',0,4,7,{bindUntil:2200}),ward=piece('wardmaker',0,5,7,{bindUntil:2200});
  const {ctx,state,at}=field(phaser,medic,ward);
  assert.equal(ctx.healAction(medic,state,1000),false);
  assert.equal(ctx.wardAction(ward,state,1000),false);
  ctx.blinkIfNeeded(phaser,state.field.units,state);assert.equal(phaser.y,7);
  at(2200);ctx.blinkIfNeeded(phaser,state.field.units,state);assert.equal(phaser.y,10);
  at(2849);assert.equal(ctx.applyDamage(phaser,2,state),0);
  at(2850);assert.equal(ctx.applyDamage(phaser,2,state),2);
});

test('Guardian pushes once per hit and respects occupied landing tiles and Mountain Core',()=>{
  for(const [legendary,blocked,immune,expectedY] of [[false,false,false,6],[true,false,false,5],[true,true,false,6],[true,false,true,7]]) {
    const g=piece('guardian',0,3,8,{legendary}),t=piece('blade',1,3,7,{firstKnockImmune:immune});
    const {attack,events}=field(g,t,...(blocked?[piece('phaser',1,3,5)]:[]));
    attack(g,t);
    assert.equal(t.y,expectedY);assert.ok(!t.firstKnockImmune);
    assert.equal(events.find(e=>e.kind==='shockwave').targetY,7);
  }
  assert.equal(units.rangedReduction({type:'golem',rangedReduce:3}),2);
  assert.equal(units.rangedReduction({type:'golem',rangedReduce:1}),1);
});

test('Chain Storm bounces to a wounded target first, reports its path, and cannot bridge a three-tile gap',()=>{
  const seer=piece('storm',0,3,8,{legendary:true}),first=piece('guardian',1,3,5);
  const near=piece('rifleman',1,4,5),hurt=piece('marksman',1,5,5,{hp:7}),far=piece('vguard',1,1,1);
  const {attack,events}=field(seer,near,far,hurt,first);
  attack(seer,first);
  assert.deepEqual(Array.from(events.find(e=>e.kind==='attack').targets,t=>t.id),[first.id,hurt.id,near.id]);
  assert.equal(far.hp,far.maxhp);
});

test('Tempest Blades cleaves a neighbor on the third strike without bypassing the secondary damage budget',()=>{
  const blade=piece('blade',0,3,8,{legendary:true,lvl:3}),t=piece('vguard',1,3,7),other=piece('rifleman',1,4,7);
  applyEvolution(blade,'a');
  const {attack,at}=field(blade,t,other);
  attack(blade,t);at(4000);attack(blade,t);
  assert.equal(other.hp,other.maxhp);
  at(7000);attack(blade,t);
  assert.ok(other.hp<other.maxhp&&other.hp>=other.maxhp-3);
});

test('support wards emit real placement, healing and turret events at the correct coordinates',()=>{
  const architect=piece('architect',0,3,8),maker=piece('wardmaker',0,4,8,{hp:3}),foe=piece('viper',1,3,6);
  const {ctx,state,events,attack}=field(architect,maker,foe);
  for(const source of [architect,maker]){assert.ok(ctx.wardAction(source,state,1000));attack(source,foe);}
  ctx.wardsHeal(state,1000);ctx.wardsShoot(state,1000);
  assert.equal(events.filter(e=>e.kind==='ward').length,2);
  assert.equal(events.filter(e=>e.kind==='attack').length,0);
  const shot=events.find(e=>e.kind==='ward-shot');
  assert.equal(shot.y,7);assert.equal(shot.targetId,foe.id);
  assert.equal(foe.maxhp-foe.hp,shot.amount);assert.ok(shot.amount>0);
  assert.equal(maker.hp-3,events.find(e=>e.kind==='heal').amount);
});
