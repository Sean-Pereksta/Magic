'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),vm=require('node:vm');
const {loadEngine}=require('./performance-harness.cjs');
function engine(){
 const c=loadEngine();
 for(const name of ['frontier-land','human-cities','motor-pools','city-response','city-defenses'])
  vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),c,{filename:name+'.js'});
 return c;
}
function start(cx=6,cy=0){
 const c=engine(),g=new c.ATSGame('TEAL'),w=g.world,s0=w._sitePlan(cx,cy);
 w.ensure(s0.x,s0.y,s0.city?1550:1150);
 const s=w.sites.get(s0.id);
 const front=s.city?s.gateFronts[0]:s.entrance;
 Object.assign(g.king,{x:front.x+(s.city?0:160),y:front.y+(s.city?-67:38),hp:50000,maxHp:50000});
 g.spawnSites();g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
 g.heliTimer=g.nextDirectorAt=g.nextConvoyAt=1e5;
 return {c,g,w,s,front};
}
const near=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
test('three city sizes have three to four times their original usable block counts with dry gates and clear motor yards',()=>{
 const c=engine();
 for(const [seed,cx,cy,original] of [
  ['TEAL',6,0,76],['TEAL',12,0,124],['TEAL',-24,0,200],
  ['CIVIC',6,0,68],['CIVIC',12,0,140],['CIVIC',18,0,200]
 ]){
  const w=new c.ATSWorld(seed);
  w._generateChunk(cx,cy);
  const s=w.sites.get('site:'+cx+','+cy);
  let n=0;
  for(let u=-s.boroughBlocks;u<s.boroughBlocks;u++)for(let v=-s.northBlocks;v<s.southBlocks;v++){
   const x=(u+.5)*124,y=(v+.5)*124;
   if(c.ATSHumanCities.inFootprint(s,x,y)&&!w.waterBlocked(s.x+x,s.y+y,60))n++;
  }
  assert.ok(n>=3*original&&n<=4*original,seed+' '+s.id+' '+n);
  const objects=s.objects.map(id=>w.objects.get(id));
  assert.equal(new Set(s.objects).size,s.objects.length);
  assert.ok(s.gateFronts.length>0);
  for(const o of objects){
   if(o.cityFortifiedGate||o.cityDefense)assert.ok(w.dryBank(o.x,o.y,54),o.id);
   if(o.cityCurtain)for(const k of [-.45,0,.45])
    assert.ok(w.dryBank(o.x+(o.w>o.h?o.w*k:0),o.y+(o.h>o.w?o.h*k:0),9),o.id);
  }
  assert.equal(s.motorBayIds.length,s.tier+1);
  for(const id of s.motorBayIds){
   const bay=w.objects.get(id);
   assert.equal(w.vehicleBlocked(bay.x,bay.y,bay.r,bay.vehicleType,id),false,id);
  }
 }
});
test('viewing the outermost blocks streams their owner and a legacy city keeps its saved extent',()=>{
 const c=engine(),w=new c.ATSWorld('TEAL'),p=w._sitePlan(-24,0);
 const x=p.x+p.footprintX-112,y=p.y;
 assert.ok(!w.sites.has(p.id));
 for(let i=0;i<60&&!w.sites.has(p.id);i++)w.stream(x,y,770,{maxSteps:24,budgetMs:65});
 const s=w.sites.get(p.id);assert.ok(s);
 assert.ok(w.getSites(x,y,220).includes(s));
 assert.ok(w.getObjects(x,y,180).some(o=>o.siteId===s.id));
 const old={...s,boroughBlocks:9,cityHalfBlocks:7,footprintX:1116,footprintY:868,radius:1414};
 for(const k of ['motorPool','metroVersion','northBlocks','southBlocks'])delete old[k];
 w.sites.set(p.id,old);
 const again=c.ATSWorld.fromJSON(JSON.stringify(w.serialize()));
 assert.equal(again._sitePlan(-24,0).footprintX,1116);
 assert.equal(c.ATSHumanCities.inFootprint(again.sites.get(p.id),1900,0),false);
});
test('motor pool stock, physical losses, power, crew and force limits apply before dispatch',()=>{
 const {c,g,w,s}=start(),motor=c.ATSMotorPools;
 const tick=t=>{g.time=t;c.ATSCityResponse.tick(g);motor.tick(g)};
 tick(1);tick(6);assert.equal(g.vehicles.filter(v=>v.motorDispatch).length,0);
 const [jeep,armored]=s.motorBayIds.map(id=>w.objects.get(id));
 const stock=s.vehicleInventory.jeep;
 jeep.hp=0;jeep.dead=true;jeep.solid=false;tick(9);tick(9.25);
 assert.ok(!s.motorResponse?.sent);
 assert.equal(s.vehicleInventory.jeep,stock-1);
 for(const field of ['fuelDown','depotDown']){
  s[field]=true;tick(g.time+1);assert.ok(!s.motorResponse?.sent);s[field]=false;
 }
 const depot=s.objects.map(id=>w.objects.get(id)).find(o=>o.type==='depot');
 depot.hp=0;tick(13);assert.ok(!s.motorResponse?.sent);depot.hp=depot.maxHp;
 const actual=g.vehicleRoom;g.vehicleRoom=()=>false;tick(14);assert.ok(!s.motorResponse?.sent);g.vehicleRoom=actual;
 const weigh=g.forceWeight;g.forceWeight=()=>g.responseBudget;tick(15);assert.ok(!s.motorResponse?.sent);g.forceWeight=weigh;
 armored.hp=armored.maxHp*.4;
 tick(16);assert.equal(s.motorResponse.sent,1);
 const v=g.vehicles.find(v=>v.motorDispatch);
 assert.ok(armored.hiddenRender&&!armored.solid&&armored.dispatched);
 assert.equal(v.motorDispatch.bay,armored.id);assert.equal(near(v,armored),0);
 assert.ok(Math.abs(v.hp/v.maxHp-.4)<.01);
 assert.ok(g.forceWeight()<=g.responseBudget);
 const saved=JSON.parse(JSON.stringify(g.serialize()));
 const copy=c.ATSGame.fromJSON(saved),base=copy.world.sites.get(s.id);
 assert.equal(base.vehicleInventory.jeep,stock-1);
 assert.ok(copy.world.objects.get(armored.id).hiddenRender);
 const resumed=copy.vehicles.find(a=>a.id===v.id);
 assert.equal(resumed.motorDispatch.bay,armored.id);
 assert.deepEqual(JSON.parse(JSON.stringify(resumed.motorDispatch.path)),JSON.parse(JSON.stringify(v.motorDispatch.path)));
 motor.tick(copy);assert.equal(base.motorResponse.sent,1);
});
test('a live garrison deploys a spaced column, drives the street and dismounts at the alarm district',()=>{
 const {g,w,s}=start();
 const initial=s.strength;
 let empty=true;
 for(let i=0;i<35*24;i++){
  g.update(1/24,{});
  if(g.time<8)empty=empty&&!g.vehicles.some(v=>v.motorDispatch);
 }
 assert.ok(empty);
 const fleet=g.vehicles.filter(v=>v.motorDispatch&&v.siteId===s.id);
 assert.equal(fleet.length,4);
 assert.equal(new Set(fleet.map(v=>v.motorDispatch.bay)).size,4);
 for(const [i,v] of fleet.entries()){
  const m=v.motorDispatch;
  assert.ok(near(v,m.origin)>400,JSON.stringify(m));
  assert.equal(m.phase,'deployed');
  assert.equal(w.vehicleBlocked(v.x,v.y,v.radius,v.kind),false,v.kind);
  if(i>0)assert.ok(m.at-fleet[i-1].motorDispatch.at>1.5);
 }
 assert.equal(fleet.reduce((n,v)=>n+(v.deployedTroops||0),0),8);
 assert.equal(initial-s.strength,s.cityResponse.deployed);
 assert.equal(s.cityResponse.remaining+s.cityResponse.deployed,32);
 assert.ok(g.forceWeight()<=g.responseBudget);
});
test('a military gate opens for outgoing armor, stays open during a crossing and closes without trapping anyone',()=>{
 const {c,g,s,w}=start(-5,-6);
 assert.equal(s.type,'forwardBase');
 const gate=s.gates.map(id=>w.objects.get(id)).find(o=>o.y>s.y);
 assert.ok(gate.solid);
 s.alarm=true;s.alarmUntil=40;
 let opened=false;
 for(let i=0;i<22*24;i++){
  g.update(1/24,{});if(!gate.solid)opened=true;
 }
 assert.ok(opened);assert.equal(s.motorResponse.sent,2);
 assert.equal(gate.gateState,'closed');assert.ok(gate.solid);
 assert.ok(g.vehicles.filter(v=>v.motorDispatch).every(v=>v.y>gate.y+35));
 gate.gateState='open';gate.solid=false;gate.motorUntil=g.time-2;
 const ape=g.makeApe(gate.x,gate.y,'hold');ape.x=gate.x;ape.y=gate.y;
 c.ATSMotorPools.tick(g);assert.equal(gate.solid,false);
 ape.y+=120;
 g.humans=[];
 c.ATSMotorPools.tick(g);
 assert.ok(gate.solid);
 g.siege.openGate(gate);gate.motorUntil=g.time-1;
 c.ATSMotorPools.tick(g);assert.equal(gate.solid,false);
});

test('six dispatched hulls split across adjacent streets, keep clearance through combat and unload',()=>{
 const {g,s}=start(-24,0);g.mobilized=true;
 let closest=Infinity;
 for(let i=0;i<52*24;i++){
  g.update(1/24,{});
  const fleet=g.vehicles.filter(v=>v.hp>0&&v.siteId===s.id&&v.motorDispatch);
  for(const [j,a] of fleet.entries())for(let k=0;k<j;k++){
   const b=fleet[k];closest=Math.min(closest,near(a,b)-a.radius-b.radius);
  }
 }
 const fleet=g.vehicles.filter(v=>v.siteId===s.id&&v.motorDispatch);
 assert.equal(fleet.length,6);assert.ok(closest>=0,'overlapping vehicles at the handoff to combat');
 assert.ok(fleet.some(v=>v.motorDispatch.path.length>3));
 assert.ok(fleet.every(v=>!v.troops),'passengers should unload near the reported gate');
 assert.ok(fleet.some(v=>v.deployedTroops>0));
});

test('sentries at both jambs clear the closing door even when a tower prevents a straight retreat',()=>{
 for(const hz of [24,60]){
  const {c,g,s,w}=start(-5,-6);
  const gate=s.gates.map(id=>w.objects.get(id)).find(o=>o.y>s.y);
  gate.gateState='open';gate.solid=false;gate.motorUntil=-1;
  g.humans=[];
  for(const dx of [-78.5,78.5]){
   const h={id:'human-'+g.humans.length,hp:100,x:gate.x+dx,y:gate.y-16};
   assert.equal(w.actorBlocked(h.x,h.y,10,'human'),false);
   assert.ok(w._touches(gate,h.x,h.y,11));
   g.humans.push(h);
  }
  for(let i=0;i<hz&&!gate.solid;i++){
   g.time+=1/hz;c.ATSMotorPools.tick(g);
   if(gate.solid)break;
   for(const h of g.humans){
    const x=h.x,y=h.y;
    assert.ok(h._motorClear);
    c.ATSMotorPools.yieldLane(g,h,1/hz);
    assert.ok(Math.hypot(h.x-x,h.y-y)<=82/hz+.001);
    assert.equal(w.actorBlocked(h.x,h.y,10,'human'),false);
   }
  }
  assert.ok(gate.solid);
  assert.ok(g.humans.every(h=>!w._touches(gate,h.x,h.y,11)));
 }
});
