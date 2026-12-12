'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs'),vm=require('node:vm');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();c.ATSRenderer=class{};c.ATSKingdomUI={};
 for(const name of ['cities','regalia','realm','trade-routes','village-console']){
  vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),c,{filename:name+'.js'});
 }
 const g=new c.ATSGame('CARAVANS');
 function village(id,x){
  const s={id,name:id,x,y:0,radius:120,population:14,food:180,wood:155,level:3};
  g.settlements.push(s);
  for(let i=0;i<14;i++)g.makeApe(x+i,0,'settled',id);
  g.syncIndexes();g.refreshSettlements();g.colonies.init(s);
  c.ATSRegalia.forge(s);
  return s;
 }
 const a=village('Haven',0),b=village('Shoals',900);
 b.wood=b.food=0;
 return {c,g,a,b,t:c.ATSTrade,village};
}
function advance(g,s,m,x){
 for(const id of m.members){const a=g.apesById.get(id);if(a?.kingdomMission?.id===m.id)a.x=x}
 g.time+=1;g.kingdom.tickMissions(s);
}
test('scheduled runs reserve cargo at departure, honor requests in transit and deliver only with surviving residents after a save',()=>{
 const {g,a,b,t,c,village}=setup(),other=village('Fir',-600);
 const staff=g.settlementMembers.get(a.id);
 a.archDeputyId=staff[0].id;staff[1].job='guardian';staff[2].job='workshop';
 assert.equal(t.connect(g,a,a.id).ok,false);
 assert.equal(t.connect(g,a,b.id,'food').ok,true);
 assert.equal(t.connect(g,a,b.id,'food').ok,true);
 assert.equal(a.tradeRoutes.length,1);
 assert.ok(t.setGoals(g,b,{food:30}).ok);
 c.ATSCities.trade(g,a);
 const route=t.routes(g)[0];
 assert.ok(route.mission);assert.equal(route.carrier.kingdomMission.pack,'food');
 assert.ok(!staff.slice(0,3).some(a=>a.kingdomMission));
 assert.equal(a.food,150);assert.equal(b.food,0);assert.equal(t.needs(g,b).food,0);
 t.connect(g,other,b.id,'food');t.service(g,other);
 assert.equal(other.kingdomMissions.length,0);
 const saved=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const {source,target,carrier,mission}=t.routes(saved)[0];carrier.hp=0;
 advance(saved,source,mission,target.x);
 assert.equal(target.food,20);assert.equal(mission.returning,true);
 assert.equal(t.remove(source,source.tradeRoutes[0]).ok,false);
 advance(saved,source,mission,source.x);
 assert.equal(target.food,20);assert.equal(source.food,150);
 assert.equal(mission.status,'complete');
 assert.equal(t.remove(source,source.tradeRoutes[0]).ok,true);
});
test('the council rotates multiple routes, observes pauses, protects requests and applies the regional trade policy',()=>{
 const {g,c,a,b,t,village}=setup(),other=village('Fir',-650);
 c.ATSRegions={policy:()=> 'trade'};
 other.food=0;
 assert.equal(t.setGoals(g,a,{wood:500000}).ok,false);
 assert.ok(t.setGoals(g,a,{wood:142},5,60).ok);assert.ok(t.setGoals(g,other,{food:150}).ok);
 t.connect(g,a,b.id,'wood');t.connect(g,a,other.id,'food');
 const [first,second]=a.tradeRoutes;
 first.paused=true;t.service(g,a);
 assert.equal(a.food,130);assert.equal(a.wood,155);assert.equal(second.next,67.5);
 first.paused=false;t.service(g,a);assert.equal(a.wood,142);
 assert.equal(a.kingdomMissions.length,2);
 assert.equal(c.ATSVillageConsole.send(g,a,b.id,0,1).ok,false);
 assert.equal(t.send(g,a,second).ok,false);
});
test('a lost village or real patrol sends cargo back to its source, never granting remote credit',()=>{
 for(const ambush of [true,false]){
  const {g,a,b,t}=setup();
  t.connect(g,a,b.id,'wood');t.service(g,a);
  const [{mission:m,route}]=t.routes(g);
  if(ambush){g.makeHuman(480,0,null);g.humanGrid.rebuild(g.humans)}
  else b.population=0;
  advance(g,a,m,450);
  assert.equal(m.returning,true);assert.equal(route.risk,true);
  assert.equal(b.wood,0);assert.equal(a.wood,131);
  advance(g,a,m,0);assert.equal(a.wood,155);assert.equal(b.wood,0);
  advance(g,a,m,0);assert.equal(a.wood,155);
 }
});
test('a dangerous route waits for an escort, a real Champion division travels with the caravan and a new order wins',()=>{
 const {g,a,b,t}=setup();
 g.world.reveal(460,0,640);g.makeHuman(460,0,null);g.humanGrid.rebuild(g.humans);
 const captain=g.makeApe(0,0,'follow');captain.trainingLevel=2;
 g.syncIndexes();assert.ok(g.champions.assign('vanguard',captain.id,[]));
 t.connect(g,a,b.id,'food');t.service(g,a);
 const r=a.tradeRoutes[0];assert.equal(r.risk,true);assert.equal(a.food,180);
 assert.ok(t.send(g,a,r,'vanguard').ok);
 const d=g.champions.divisions.vanguard,m=a.kingdomMissions[0];
 assert.equal(d.escort,m.id);
 captain.x=420;advance(g,a,m,440);
 assert.ok(!m.returning);
 g.champions.configure('vanguard',{stance:'defendKing'});
 advance(g,a,m,450);assert.equal(m.returning,true);
 assert.equal(d.escort,undefined);
});
test('material requests use workshop stock, return excess capacity and survive a carrier recall',()=>{
 const {g,a,b,t}=setup();
 a.forge.stock.crystal=20;
 t.setGoals(g,b,{crystal:12});t.connect(g,a,b.id,'crystal');
 a.forge.share=false;t.service(g,a);assert.equal(a.kingdomMissions.length,0);
 a.forge.share=true;t.service(g,a);
 const m=a.kingdomMissions[0];assert.equal(a.forge.stock.crystal,8);
 assert.equal(t.needs(g,b).crystal,0);
 g.apesById.get(m.members[0]).state='follow';
 b.forge.stock.crystal=115;advance(g,a,m,b.x);
 assert.equal(b.forge.stock.crystal,120);
 assert.equal(m.cargo.crystal,3);
 advance(g,a,m,a.x);assert.equal(a.forge.stock.crystal,11);
 assert.equal(m.status,'complete');
});
test('legacy quick routes remain editable and share an active trip without double spending',()=>{
 const {g,a,b,t}=setup();a.routeTo=b.id;
 t.service(g,a);const first=a.kingdomMissions[0];
 assert.equal(first.cargo.food,40);assert.equal(first.cargo.wood,12);
 t.connect(g,a,b.id,'food',45);t.service(g,a);
 assert.equal(t.routes(g).length,1);assert.equal(t.routes(g)[0].mission,first);
 assert.equal(a.food,140);
 for(const id of first.members)g.apesById.get(id).state='follow';
 g.kingdom.tickMissions(a);assert.equal(first.status,'cancelled');
 assert.equal(b.food,0);assert.equal(a.food,140);
});
test('shared navigation walks real residents to the destination, delivers once, then releases them at home',()=>{
 const {g,c,a,b,t}=setup();
 g.spawnSites=()=>{};g.heliTimer=g.nextDirectorAt=1e5;
 c.ATSHabitats={label:()=> 'Rainforest'};
 t.connect(g,a,b.id,'food');t.service(g,a);
 const {carrier,mission}=t.routes(g)[0];
 let outbound=false,arrived=false;
 for(let i=0;i<1200&&mission.status==='traveling';i++){
  g.update(1/30,{});
  if(!mission.returning&&carrier.x>200&&carrier.x<600)outbound=true;
  if(!arrived&&mission.returning){
   assert.ok(b.food>=40);assert.ok(carrier.x>800);
   arrived=true;
  }
 }
 assert.ok(outbound&&arrived);
 assert.equal(mission.status,'complete');
 for(const id of mission.members)assert.equal(g.apesById.get(id).kingdomMission,undefined);
});
test('local district funds are protected and carriers wait for a distant escort before departing',()=>{
 const {g,a,b,t}=setup();a.districtRequest={cost:{wood:150,food:177}};
 assert.equal(t.needs(g,b).iron,0,'a founding lodge does not request surplus metals');
 const captain=g.makeApe(900,0,'follow');captain.trainingLevel=2;
 g.syncIndexes();g.champions.assign('vanguard',captain.id,[]);
 t.connect(g,a,b.id,'provisions');
 assert.ok(t.send(g,a,a.tradeRoutes[0],'vanguard').ok);
 const {mission,carrier}=t.routes(g)[0];assert.equal(a.food,177);assert.equal(a.wood,150);
 assert.equal(g.kingdom.travelTarget(carrier).speed,0);
 captain.x=20;g.kingdom.tickMissions(a);assert.ok(!mission.waitForEscort);
 assert.ok(g.kingdom.travelTarget(carrier).speed>0);
});
