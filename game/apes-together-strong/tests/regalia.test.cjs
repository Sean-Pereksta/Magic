'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const path=require('node:path');

function scenario(){
  class Game{
    move(a,x,y,speed){return speed}
    hurt(a,n){return n}
    apeDamage(a,n){return n}
  }
  const env={ATSGame:Game,ATSSettlements:class {},ATSHabitats:{label:(world,x)=>x?'Mountain valley':'Rainforest'}};
  env.window=env;
  vm.createContext(env);
  const load=name=>vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),env);
  load('kingdom');
  // Exercise real supply movement and delivery without unrelated expeditions.
  env.ATSKingdom.prototype.tick=function(s){this.ensure(s);this.tickMissions(s)};
  env.ATSKingdom.prototype.event=()=>{};
  load('regalia');
  const g=new Game();
  const village=(id,x)=>({id,name:id,x,y:0,population:40,wood:300,food:300,
    structures:[{kind:'workShelter',hp:20,x,y:0,staffedBy:id+'0'}]});
  const a=village('forest',0),b=village('hill',900);
  g.settlements=[a,b];g.world={};g.navigation={};g.time=0;g.population=200;g.nextId=1;
  g.settlement=id=>g.settlements.find(s=>s.id===id);
  g.apes=g.settlements.flatMap(s=>[0,1,2].map(i=>({id:s.id+i,x:s.x,y:0,hp:20,state:'settled',
    settlementId:s.id,job:i?'guardian':'workshop',species:'gorilla'})));
  g.apesById=new Map(g.apes.map(v=>[v.id,v]));
  g.settlementMembers=new Map(g.settlements.map(s=>[s.id,g.apes.filter(v=>v.settlementId===s.id)]));
  g.equipment={fitItem(ape,body){ape.outfit={body};return true}};
  const tick=n=>{for(let i=0;i<n;i++){for(const s of g.settlements)g.kingdom.tick(s);g.time++}};
  tick(1);
  return {a,b,g,tick,api:env.ATSRegalia};
}
test('workshops require staff, respect combat and yield only local materials',()=>{
  const {a,b,tick}=scenario();
  b.attack=true;tick(15);
  assert.equal(a.forge.stock.resin,3);assert.equal(a.forge.stock.iron,0);assert.equal(b.forge.stock.iron,0);
  b.attack=false;a.structures[0].dead=true;tick(15);
  assert.equal(a.forge.stock.resin,3);assert.equal(b.forge.stock.iron,4);
});
test('a manual suit charges once across save, preserves other gear and upgrades to Sovereign',()=>{
  const {a,g,tick}=scenario();
  Object.assign(a.forge.stock,{iron:6,resin:6,crystal:3});
  a.forge.order={id:'ironwood',left:1};
  g.population=199;tick(15);assert.equal(a.forge.progress,0);
  g.population=200;tick(7);a.forge=JSON.parse(JSON.stringify(a.forge));tick(7);
  const ape=g.apes.find(v=>v.regalia);
  assert.equal(ape.regalia,'ironwood');assert.equal(ape.outfit.body,'heavyArmor');
  assert.equal(a.wood,254);assert.equal(a.forge.order,null);
  ape.outfit.shield='buckler';ape.trainingLevel=3;
  a.forge.order={id:'sovereign',left:1};tick(30);
  assert.equal(ape.regalia,'sovereign');assert.equal(ape.outfit.shield,'buckler');
  assert.equal(a.wood,246);assert.equal(a.forge.stock.iron,0);assert.equal(a.forge.stock.crystal,0);
  assert.equal(g.apeDamage(ape,100),135);assert.equal(g.hurt(ape,100),62);
  assert.ok(Math.abs(g.move(ape,0,1,100)-116)<1e-8);
});
test('governors request real cargo, account for losses once and respect reserves',()=>{
  const {a,b,g,tick}=scenario();
  a.governorId='forest0';a.forge.policy='ironwood';a.wood=46;
  b.forge.stock.iron=12;tick(1);
  const mission=b.kingdomMissions[0];
  assert.equal(mission.regaliaCargo.amount,6);assert.equal(b.forge.stock.iron,6);assert.equal(a.forge.stock.iron,0);
  const [first,second]=mission.members.map(id=>g.apesById.get(id));
  first.hp=0;second.x=a.x;tick(2);
  assert.equal(a.forge.stock.iron,3);assert.equal(mission.returning,true);
  tick(16);assert.equal(a.wood,46);assert.equal(a.forge.stock.iron,3);
  a.wood=80;tick(14);assert.equal(a.wood,34);assert.equal(a.forge.stock.iron,1);
});
test('a recalled material convoy cannot credit its destination',()=>{
  const {a,b,g,tick,api}=scenario();
  b.forge.stock.iron=8;api.send(g,b,a,'iron',8);
  for(const id of b.kingdomMissions[0].members)g.apesById.get(id).state='follow';
  tick(1);assert.equal(a.forge.stock.iron,0);assert.equal(b.kingdomMissions[0].status,'cancelled');
});
test('governors stock three paid suits and reroute a lost delivery after a save',()=>{
  const {a,g,tick}=scenario();
  a.governorId='forest0';a.forge.policy='ironwood';a.forge.scope='field';
  Object.assign(a.forge.stock,{iron:12,resin:18});
  tick(60);
  assert.equal(a.forge.ready.ironwood,3);assert.equal(a.wood,162);
  const [first,second]=g.apes.slice(4);
  for(const v of [first,second])Object.assign(v,{state:'follow',settlementId:null,x:800});
  tick(1);assert.equal(a.forge.delivery.actor,first.id);
  first.hp=0;a.forge=JSON.parse(JSON.stringify(a.forge));tick(1);
  assert.equal(a.forge.delivery.actor,second.id);assert.equal(second.regalia,undefined);
  tick(8);assert.equal(second.regalia,'ironwood');assert.equal(second.x,800);
  assert.equal(a.forge.ready.ironwood,2);assert.equal(a.wood,162);
});
