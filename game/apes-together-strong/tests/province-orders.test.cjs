'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function engine(){
 const c=loadEngine();
 for(const file of ['city-approach','frontier-land','human-cities','city-response','city-defenses','regions','frontier-war','human-fronts','field-armies']){
  vm.runInContext(fs.readFileSync(require.resolve('../'+file+'.js'),'utf8'),c,{filename:file+'.js'});
 }
 return c;
}
function wheelwater(){
 const c=engine(),g=new c.ATSGame('TEAL'),w=g.world;
 w.ensure(4992,0,2100);
 const s=w.sites.get('site:6,0');s.known=true;
 w.reveal(s.x,s.y,1570);
 const buildings=s.objects.map(id=>w.objects.get(id)).filter(Boolean);
 return {c,g,w,s,A:c.ATSFieldArmies,buildings};
}
function ape(g,x,y,species){
 const a=g.makeApe(x,y,'follow');a.species=species;
 g.siege.balance(a,true);g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);return a;
}
function tick(g,actors,dt=1/30){
 g.time+=dt;g.navigation.beginFrame(g.time);g.performance.beginStep(g);g.siege.tick(dt);
 for(const a of actors){g.siege.updateApe(a,dt);a.attackCD-=dt}
 g.apeGrid.rebuild(g.apes,g.king);
}
test('flank routes never cut across the defended rectangle and use the requested cardinal entrance',()=>{
 const c=engine(),api=c.ATSCityApproach;
 const s={id:'city',city:true,cityHalfBlocks:4,cityCoreBlocks:4,x:0,y:0};
 const g={world:{sites:new Map([[s.id,s]])}};
 for(const [facing,x,y] of [['north',0,-1],['south',0,1],['west',-1,0],['east',1,0]]){
  const o={x:x*478,y:y*478,siteId:s.id,cityFortificationFacing:facing,type:'gate'};
  const a={x:-x*850,y:-y*850},result=api.plan(g,a,o);
  assert.equal(result.side,facing);assert.ok(result.via.length>=3);
  let prev=a;
  for(const p of result.via){assert.equal(api.enters(prev,p,api.bounds(s)),false);prev=p}
  assert.ok((prev.x-o.x)*x+(prev.y-o.y)*y>40);
  assert.equal(api.plan(g,{x:0,y:0},o),null);
  assert.equal(api.plan(g,a,{...o,type:'wall'}),null);
 }
});
test('a real army crosses the river and damages the South Gate, without breaching other walls',()=>{
 const {g,w,s,A,buildings}=wheelwater();
 const gate=w.objects.get(s.gateFronts.find(f=>f.facing==='south').gateId);
 const all=buildings.filter(o=>o.type==='wall').map(o=>[o,o.hp]);
 const a=ape(g,4868,-1348,'gorilla'),f=A.create(g,{count:1});
 assert.ok(A.order(g,f.id,'target',gate));
 const o=g.siege.groupFor(a).orders[0];assert.equal(o.approach.side,'south');
 let crossed=false;
 for(let i=0;i<1210&&gate.hp===gate.maxHp;i++){
  tick(g,[a],.067);crossed||=w.terrain(a.x,a.y).bridge;
 }
 assert.ok(crossed);assert.ok(gate.hp<gate.maxHp);
 for(const [wall,hp] of all)assert.equal(wall.hp,hp);
});
test('the province offers scale and breach as separate orders. Heavy apes remain in reserve',()=>{
 const {c,g,s,A,buildings}=wheelwater();
 const w=buildings.find(o=>o.climbAccess&&o.cityFortificationFacing==='east');
 const chip=buildings.find(o=>o.breachPoint);
 const objectives=c.ATSHumanFronts.objectives(g,s);
 assert.ok(objectives.find(o=>o.id===w.id).climb);
 assert.ok(objectives.some(o=>o.id===chip.id));
 const climbers=['gibbon','capuchin','chimpanzee'].map((species,i)=>ape(g,w.x+70,w.y+36*(i-1),species));
 const heavy=ape(g,w.x+120,w.y,'gorilla');
 assert.equal(A.order(g,'reserve','target',chip),false);
 assert.equal(A.order(g,'reserve','scale',chip),false);
 assert.ok(A.order(g,'reserve','scale',w));
 assert.ok(A.reserve(g).includes(heavy));assert.ok(!heavy.armyOrder);
 assert.ok(A.order(g,'reserve','breach',chip));
 assert.equal(g.siege.groupFor(heavy).orders[0].breach,true);
 const slots=new Set(),stages=new Set();
 for(let i=0;i<270;i++){
  tick(g,climbers);
  for(const a of climbers)if(a.siegeTransition){
   slots.add(a.siegeTransition.crest.y);
   stages.add(c.ATSClimbMotion.handholds(a).stage);
   assert.ok(a.elevation>=0&&a.elevation<=w.walkHeight+.01);
  }
 }
 assert.equal(slots.size,3);assert.deepEqual([...stages],['mount','ascent','summit','traverse','drop','land']);
 for(const a of climbers){
  assert.ok(a.x<w.x-15,'cleared the wall');assert.equal(a.elevation,0);
  assert.equal(a.siegeTransition,undefined);
 }
 assert.equal(w.hp,w.maxHp);
});
test('a save during the ascent resumes on the same rung, then lands exactly once',()=>{
 const {c,g,A,buildings}=wheelwater();
 const w=buildings.find(o=>o.climbAccess&&o.cityFortificationFacing==='south');
 const a=ape(g,w.x,w.y+62,'chimpanzee');
 assert.ok(A.order(g,'reserve','scale',w));
 for(let i=0;i<140&&c.ATSClimbMotion.handholds(a)?.stage!=='ascent';i++)tick(g,[a]);
 const before=c.ATSClimbMotion.handholds(a);
 assert.equal(before?.stage,'ascent');
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const copy=loaded.apesById.get(a.id);
 assert.deepEqual(c.ATSClimbMotion.handholds(copy),before);
 for(let i=0;i<180;i++)tick(loaded,[copy]);
 assert.ok(copy.y<w.y-15);assert.equal(copy.elevation,0);assert.ok(!copy.siegeTransition);
});
test('the ford slows an ape without slowing wooden, stone or highway bridge movement',()=>{
 const c=engine(),g=new c.ATSGame('TEAL');
 const a={species:'gorilla'},t={road:true,bridge:true,biome:'forest'};
 for(const crossingType of ['wood','stone','military'])assert.equal(g.terrainPace(a,{...t,crossingType}),1);
 const ford={...t,crossingType:'ford'},dry=g.terrainPace(a,ford);
 assert.ok(dry<1);g._weather={kind:'rain',until:180};
 assert.ok(g.terrainPace(a,ford)<dry);
});

test('a saved flanking party keeps its own approach past the river, including the next waypoint',()=>{
 const {c,g,w,s,A}=wheelwater();
 const gate=w.objects.get(s.gateFronts.find(f=>f.facing==='south').gateId);
 const a=ape(g,4868,-1348,'gorilla'),f=A.create(g,{count:1});
 const reserve=ape(g,gate.x,gate.y+146,'gorilla');
 assert.ok(A.order(g,f.id,'target',gate));
 assert.ok(!reserve.armyOrder);
 const route=g.siege.groupFor(a).orders[0];
 for(let i=0;i<500&&!(a.armyOrder.approachIndex>1);i++)tick(g,[a],.067);
 assert.ok(a.armyOrder.approachIndex>=2);
 const before=c.ATSCityApproach.current(a,route);
 assert.ok(before);
 const saved=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const copy=saved.apesById.get(a.id),goal=saved.world.objects.get(gate.id);
 const order=saved.siege.groupFor(copy).orders[0];
 assert.equal(copy.armyOrder.approachIndex,a.armyOrder.approachIndex);
 assert.deepEqual({...c.ATSCityApproach.current(copy,order)},{...before});
 for(let i=0;i<940&&goal.hp===goal.maxHp;i++)tick(saved,[copy],.067);
 assert.ok(goal.hp<goal.maxHp);
 assert.ok(!saved.apesById.get(reserve.id).armyOrder);
});

test('a city repair panel becomes a walkable gap but does not remove the next wall',()=>{
 const {g,buildings}=wheelwater();
 const b=buildings.find(o=>o.breachPoint&&o.cityCurtain);
 const other=buildings.find(o=>o.type==='wall'&&o.cityCurtain&&!o.breachPoint);
 assert.ok(b.hp<other.hp);
 const blocked=o=>g.navigation.blocked(o.x,o.y,11,'ape');
 assert.ok(blocked(b));g.damageObject(b,b.hp,g.king);
 assert.ok(b.dead);assert.ok(!blocked(b));assert.ok(blocked(other));
});

test('a patched military lane crosses both rings, takes extra ape damage and opens in sections',()=>{
 const c=engine(),g=new c.ATSGame('TEAL'),w=g.world;
 const p=w._sitePlan(7,-6);assert.equal(p.type,'armoredDepot');
 w.ensure(p.x,p.y,560);
 const site=w.sites.get(p.id);
 const walls=site.objects.map(id=>w.objects.get(id)).filter(o=>o?.repairBraces);
 for(const side of [-1,1]){
  const pair=walls.filter(o=>Math.sign(o.x-site.x)===side);
  assert.equal(pair.map(o=>o.defenseRing||1).sort().join(','),'1,2');
  for(const b of pair){
   assert.ok(!b.climbAccess&&b.breachPoint&&b.solid);
   assert.ok(g.navigation.blocked(b.x,b.y,9,'ape'));
   g.damageObject(b,10,{type:'human'});assert.equal(b.maxHp-b.hp,10);
   g.damageObject(b,10,g.king);assert.equal(b.maxHp-b.hp,28.5);
   g.damageObject(b,b.hp,g.king);
   assert.ok(!g.navigation.blocked(b.x,b.y,9,'ape'));
  }
 }
});

test('when one arm pulls, that palm stays on its rung in both projected wall directions',()=>{
 const c=engine();
 vm.runInContext(fs.readFileSync(require.resolve('../primate-climb.js'),'utf8'),c,{filename:'primate-climb.js'});
 const {wallMotion}=c.ATSClimbMotion,{grip}=c.ATSPrimateClimb;
 for(const mirror of [false,true])for(const height of [49,92,126]){
  const sign=mirror?-1:1,unit=mirror?.415:.59;
  const wall={x:50,y:-30,w:mirror?18:125,h:mirror?125:18};
  const crest={x:wall.x+(mirror?0:37),y:wall.y+(mirror?37:0)};
  const from={x:crest.x+(mirror?27:0),y:crest.y+(mirror?0:27)};
  const to={x:crest.x-(mirror?33:0),y:crest.y-(mirror?0:33)};
  const t={crest,thickness:18,steps:Math.round(height/22),height};
  const held=beat=>{
   const pos=wallMotion(from,to,crest,wall,height,{stage:'ascent',p:beat/t.steps},t.steps);
   const a={...pos,elevation:pos.z,siegeTransition:t};
   const hand=grip(a,mirror,unit,beat,1);
   return {x:(pos.x-pos.y)*.8+sign*unit*hand.x,y:(pos.x+pos.y)*.42-pos.z+unit*hand.y};
  };
  const start=held(0),end=held(.99);
  assert.ok(Math.hypot(start.x-end.x,start.y-end.y)<1e-6);
  assert.ok(held(2).y<start.y-4);
 }
});
