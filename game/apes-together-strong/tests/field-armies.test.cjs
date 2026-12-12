'use strict';
const assert=require('node:assert/strict'),test=require('node:test'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const {loadEngine}=require('./performance-harness.cjs');
function setup() {
  const c=loadEngine();
  for(const name of ['command-animation','squads','grand-battles','frontier-life','field-armies','field-armies-ui'])
    vm.runInContext(fs.readFileSync(path.resolve(__dirname,'../'+name+'.js'),'utf8'),c,{filename:name+'.js'});
  const g=new c.ATSGame('RULER-FORCE');
  g.world.objects.clear();g.world.sites.clear();g.world._spatial.clear();g.world._streaming=false;
  g.world.terrain=()=>({biome:'forest',water:false});g.world.waterBlocked=()=>false;
  g.world.ensure=()=>{};g.world.stream=()=>{};g.world.reveal(0,0,640);
  const ape=(x=0,y=0,state='follow',home=null)=>{
    const a=g.makeApe(x,y,state,home);
    a.species='gorilla';g.siege.balance(a,true);return a;
  };
  return {c,g,A:c.ATSFieldArmies,ape};
}
function grids(g) {
  g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);g.humanGrid.rebuild(g.humans);g.vehicleGrid.rebuild(g.vehicles);
  g.buildRelevance();g.navigation.beginFrame(g.time);g.performance.beginStep(g);
}
function advance(g,n=90) {
  for(let i=0;i<n;i++) {
    g.time+=1/30;grids(g);g.siege.tick(1/30);
    for(const a of g.apes)if(a.hp>0)g.updateApe(a,1/30);
  }
}
test('same-species forces march independently without stealing unfinished squad selections or routes',()=>{
  const {g,c,A,ape}=setup(),a=ape(0,0),b=ape(10,0),d=ape(0,20);grids(g);
  g.siege.selectUnits([d.id]);g.siege.draft({x:100,y:100},'move');
  const left=A.create(g,{name:'West',count:1}),right=A.create(g,{count:1});
  assert.equal(A.reserve(g).length,1);
  assert.ok(A.order(g,left.id,'move',{x:-360,y:0}));
  assert.ok(A.order(g,right.id,'move',{x:360,y:0}));
  assert.equal(g.siege.unitIds[0],d.id);assert.equal(g.siege.drafts.gorilla.length,1);
  assert.equal(c.ATSCommandAnimation.orderFor(a,g),'movement');
  assert.equal(c.ATSCommandAnimation.orderFor(b,g),'movement');
  assert.equal(g.siege.groupFor(a).orders[0].x,-360);
  assert.equal(g.siege.groupFor(b).orders[0].x,360);
  advance(g,50);
  assert.ok(a.x<-40);assert.ok(b.x>40);
  assert.ok(A.order(g,left.id,'hold'));assert.equal(a.armyOrder,undefined);assert.ok(b.armyOrder);
  assert.ok(A.order(g,left.id,'defend',{x:-260,y:20}));
  assert.equal(g.siege.groupFor(a).orders[0].type,'defend');
  assert.ok(A.order(g,right.id,'attackArea',{x:330,y:0}));
  assert.equal(g.siege.groupFor(b).orders[0].type,'attackArea');
  assert.equal(A.order(g,left.id,'move',{x:99999,y:3333}),false);
  assert.equal(g.siege.groupFor(a).orders[0].type,'defend');
});
test('scoped quick orders, field recall and settlement mobilization keep separate scopes',()=>{
  const {g,A,ape}=setup(),a=ape(0,0),b=ape(25,0),v=ape(35,0,'settled','home');
  grids(g);const f=A.create(g,{count:1});
  assert.ok(A.scope(g,f.id));assert.equal(A.active(g).count,1);
  assert.ok(g.command('nearestTarget',{x:1,y:0},{quick:true}));
  assert.ok(a.nearestOrder);assert.equal(b.nearestOrder,undefined);assert.equal(v.nearestOrder,undefined);
  assert.ok(g.command('recallScope'));assert.ok(a.recallOrder);assert.equal(b.recallOrder,undefined);assert.equal(v.settlementId,'home');
  assert.ok(g.command('nearestHuman',{x:1,y:0},{allField:true}));assert.ok(a.nearestOrder);assert.ok(b.nearestOrder);assert.equal(v.nearestOrder,undefined);
  assert.ok(g.command('recallField'));assert.ok(b.recallOrder);assert.equal(v.settlementId,'home');
  assert.ok(g.command('recallAll'));assert.equal(v.settlementId,null);assert.equal(A.active(g).count,1);
  assert.ok(A.scope(g,null));assert.equal(A.active(g),null);
  assert.ok(g.command('recallScope'));assert.equal(g.lastHordeCommand.count,3);
});
test('split, merge, losses, reassignment and legacy restore preserve exact membership and individual destinations',()=>{
  const {c,g,A,ape}=setup(),all=Array.from({length:12},(_,i)=>ape(30,i*15));grids(g);
  const main=A.create(g,{count:12,name:'North'});
  assert.ok(A.order(g,main.id,'move',{x:200,y:50}));
  const split=A.split(g,main.id,5);
  assert.ok(A.order(g,split.id,'move',{x:-300,y:50}));
  assert.ok(A.scope(g,split.id));assert.equal(A.active(g).count,5);
  all[10].hp=0;all[1].state='settled';all[1].settlementId='home';
  const forces=A.list(g);assert.equal(forces[0].count,6);assert.equal(forces[0].losses,0);
  assert.equal(forces[1].count,4);assert.equal(forces[1].losses,1);
  grids(g);g.siege.tick(.01);
  const data=JSON.parse(JSON.stringify(g.serialize()));
  assert.ok(data.apes.every(a=>!a._fieldArmyId));
  const h=c.ATSGame.fromJSON(data);
  assert.equal(A.active(h).id,split.id);
  assert.equal(A.list(h)[0].target.x,200);assert.equal(A.list(h)[1].target.x,-300);
  assert.ok(A.merge(h,split.id,main.id));
  assert.equal(A.active(h).count,10);assert.equal(A.active(h).losses,1);
  assert.equal(new Set(h.fieldArmies.forces[0].memberIds).size,10);
  assert.ok(A.order(h,main.id,'recall'));assert.equal(h.lastHordeCommand.count,10);
  assert.ok(A.merge(h,main.id,null));assert.equal(A.reserve(h).length,10);assert.equal(A.active(h),null);
  delete data.fieldArmies;assert.equal(A.list(c.ATSGame.fromJSON(data)).length,0);
});
test('village levy preserves guards, council, children and trade assignments, with no teleport or duplicate',()=>{
  const {g,A,ape}=setup();
  const s={id:'home',name:'Home',x:600,y:0,level:3,radius:125,food:150,wood:40,population:20,age:0,birthTimer:0,starveTimer:0};
  g.settlements.push(s);
  const villagers=Array.from({length:20},(_,i)=>ape(600,i*3,'settled',s.id));
  for(const a of villagers)a.job='guardian';
  s.governorId=villagers[0].id;s.archDeputyId=villagers[1].id;
  villagers[2].kingdomMission={id:'trip'};villagers[3].state='young';villagers[4].towerId='tower';
  grids(g);g.colonies.init(s);
  const size=A.candidates(g,s.id).length;
  assert.ok(size>0&&size<=6);
  assert.equal(A.reserve(g).length,0);
  assert.equal(A.create(g,{count:size+1,source:s.id}),null);
  const force=A.create(g,{count:size,source:s.id});
  assert.equal(force.count,size);assert.equal(force.x,600);assert.equal(s.population,20-size);
  for(const a of villagers.slice(0,5))assert.equal(a.settlementId,s.id);
  assert.equal(A.reserve(g).length,0);s.attack=true;assert.equal(A.candidates(g,s.id).length,0);
  ape();assert.ok(A.reinforce(g,force.id,'reserve',1));assert.equal(A.list(g)[0].count,size+1);
});
test('strategic target checks reject hidden and civilian sites, then march and damage the actual district',()=>{
  const {g,c,A,ape}=setup(),a=ape();
  const obj={id:'district',type:'radio',x:100,y:0,solid:true,r:12,hp:30,maxHp:30,siteId:'town',discovered:true};
  g.world.objects.set(obj.id,obj);g.world._indexObject(obj);grids(g);
  const f=A.create(g,{count:1});
  c.ATSHumanFronts={canTarget:()=>false};assert.equal(A.order(g,f.id,'target',obj),false);
  c.ATSHumanFronts.canTarget=()=>true;obj.civilian=true;assert.equal(A.order(g,f.id,'target',obj),false);
  obj.civilian=false;assert.ok(A.order(g,f.id,'target',{objectId:obj.id}));
  assert.equal(g.siege.groupFor(a).orders[0].targetId,obj.id);
  advance(g,145);assert.ok(a.x>20);assert.ok(obj.dead);assert.equal(a.armyOrder,undefined);
  assert.equal(A.order(g,f.id,'target',obj),false);
});
test('remote armies wake nearby opponents, share peaceful scheduling and issue large orders without synchronous searches',()=>{
  const {g,A,ape}=setup();
  for(let i=0;i<1000;i++)ape(3400+i%30,i%20);
  grids(g);const f=A.create(g,{count:1000});assert.equal(f.count,1000);
  const before=g.navigation.stats.searches;
  assert.ok(A.order(g,f.id,'move',{x:350,y:100}));
  assert.equal(g.navigation.stats.searches,before);
  g.time+=.3;g.buildRelevance();const a=g.apes[0];
  assert.equal(g.companyInterval(a),.25);
  assert.equal(g.actorTier({x:3450,y:100,hp:100}),1);assert.equal(g.actorTier({x:8000,y:0,hp:100}),2);
  g.humanGrid.rebuild([{id:'enemy',x:3450,y:0,hp:100}]);g.time+=.3;g.buildRelevance();assert.equal(g.companyInterval(a),1/15);
  assert.equal(A.split(g,f.id,500).count,500);assert.equal(A.list(g)[0].count,500);
});
test('dispatching unassigned apes forms a visible force only when an objective is valid',()=>{
  const {g,c,A,ape}=setup(),a=ape(10,0),b=ape(20,0);grids(g);
  const first=A.create(g,{count:1}),o={id:'gate',x:100,y:20,type:'gate',solid:true,hp:20};
  g.world.objects.set(o.id,o);
  c.ATSHumanFronts={canTarget:()=>false};
  assert.equal(A.order(g,'reserve','target',o),false);
  assert.equal(A.list(g).length,1);assert.equal(A.reserve(g).length,1);
  c.ATSHumanFronts.canTarget=()=>true;
  assert.ok(A.order(g,'reserve','target',o));assert.equal(A.list(g).length,2);
  assert.equal(A.reserve(g).length,0);assert.equal(a._fieldArmyId,first.id);
  assert.equal(a.armyOrder,undefined);assert.equal(g.siege.groupFor(b).orders[0].targetId,o.id);
});
test('short marches and area deployments keep the rear ranks close and share objective scans',()=>{
  const {g,A,ape}=setup(),group=Array.from({length:200},(_,i)=>ape(i%10,i%20));grids(g);
  const f=A.create(g,{count:200,formation:'Column'}),point={x:120,y:0};
  assert.ok(A.order(g,f.id,'move',point));
  for(const a of group)assert.ok(Math.hypot(a.armyOrder.offset.x,a.armyOrder.offset.y)<100);
  assert.ok(A.order(g,f.id,'attackArea',point));
  const o=g.siege.groupFor(group[0]).orders[0];
  const query=g.world.getObjects.bind(g.world);let scans=0;
  g.world.getObjects=(...args)=>{scans++;return query(...args)};
  for(const a of group) {
    assert.ok(Math.hypot(a.armyOrder.post.x,a.armyOrder.post.y)<150);
    a.armyOrder.areaArrived=true;a.x=120;
    g.siege.attackArea(a,o,1/30);
  }
  assert.equal(scans,1);
});
test('an explored, unloaded destination is streamed only on dispatch, then checked once per group',()=>{
  const {g,A,ape}=setup(),a=ape(),b=ape(14,2);grids(g);
  const f=A.create(g,{count:2}),p={x:3200,y:500};
  let ready=false,checks=0;
  g.world.boundsReady=()=>ready;
  assert.equal(A.order(g,f.id,'defend',p),false);
  assert.equal(g.world._corridorRequests.size,0);
  g.world.reveal(p.x,p.y,260);
  assert.ok(A.order(g,f.id,'defend',p));
  assert.equal(g.world._corridorRequests.size,1);
  const order=g.siege.groupFor(a).orders[0];
  assert.equal(order.checkDestination,true);
  g.findOpen=()=>{checks++;return {x:3210,y:522}};
  ready=true;g.time+=1;
  g.siege.followRoute(a,order,.03);g.siege.followRoute(b,order,.03);
  assert.equal(checks,1);
  assert.equal(order.x,3210);assert.equal(order.y,522);
  assert.equal(order.checkDestination,undefined);
});
