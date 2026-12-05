'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const {loadEngine,setupScenario}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();
 c.ATSRenderer=class{};c.ATSKingdomUI={};
 for(const name of ['cities','regions','regional-forces'])vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),c);
 const g=setupScenario(c,{apes:306,economy:true,villages:3,humans:0});
 const [seat,b,camp]=g.settlements;
 for(const s of g.settlements){
  const a=g.settlementMembers.get(s.id)[0];a.veteran=true;s.governorId=a.id;
  if(s!==seat)s.regionalSeatId=seat.id;
 }
 seat.archGovernorId=seat.governorId;
 seat.facilities.push({id:'hall',kind:'governmentHall',hp:600,maxHp:600,stage:4,x:seat.x+220,y:seat.y+130});
 const chief=g.apesById.get(seat.governorId);
 function raid(n,state='combat'){
  for(let i=0;i<n;i++)Object.assign(g.makeHuman(b.x+60+i,b.y,null),{state,raidTarget:state==='combat'?b.id:null});
  g.syncIndexes();g.humanGrid.rebuild(g.humans);g.performance.beginStep(g);
 }
 return {g,c,seat,b,camp,chief,raid,f:c.ATSRegionalForces};
}
test('a passing patrol stays local, an attack rallies real residents and a large raid draws several villages once',()=>{
 const {g,b,seat,camp,raid,f}=setup();
 raid(9,'patrol');g.colonies.tick(b);
 assert.equal(b._rallySize,0);assert.equal(f.status(g,seat).count,0);
 raid(1);g.time++;g.colonies.tick(b);
 assert.ok(b._rallySize>0);assert.equal(f.status(g,seat).count,0);
 const responder=g.settlementMembers.get(b.id).find(a=>a._villageRally);
 assert.ok(g.tactics.combat(responder,.05,b));assert.equal(responder.activity,'defending '+b.name);
 raid(7);g.time++;g.colonies.tick(b);
 const count=f.status(g,seat).count;
 assert.ok(count>0);
 for(const s of [camp,seat]){
  assert.ok(s.kingdomMissions.some(m=>m.kind==='regional'));
  g.kingdom.tickMissions(s);
  assert.equal(s.kingdomMissions[0].returning,undefined);
 }
 g.time++;g.colonies.tick(b);assert.equal(f.status(g,seat).count,count);
 for(const h of g.humans)h.hp=0;
 g.time+=12;
 for(const s of [seat,camp])g.kingdom.tickMissions(s);
 assert.equal(f.status(g,seat).count,0);
});
test('manual aid works with automation off, respects individual orders and releases survivors when command lapses',()=>{
 const {g,b,seat,camp,raid,f}=setup();
 const [tower,ordered,trainee]=g.settlementMembers.get(camp.id).slice(1,4);
 tower.towerId='watch';ordered.armyOrder={};camp.governorCourse={id:trainee.id};
 seat.autoRegionalDefense=false;raid(10);g.colonies.tick(b);
 assert.equal(f.status(g,seat).count,0);
 assert.equal(f.defend(g,seat,b).ok,true);
 for(const a of [tower,ordered,trainee])assert.equal(a.kingdomMission,undefined);
 const away=g.settlementMembers.get(camp.id).find(a=>a.kingdomMission);
 away.state='follow';away.settlementId=null;
 g.kingdom.tickMissions(camp);
 assert.equal(away.kingdomMission,undefined);assert.equal(away.state,'follow');
 seat.facilities.find(f=>f.kind==='governmentHall').hp=0;
 for(const s of g.settlements)g.kingdom.tickMissions(s);
 assert.equal(f.status(g,seat).count,0);
});
test('the Arch Governor stays appointed, marches on a real route, survives save/load and returns on recall',()=>{
 const {c,g,seat,chief,f}=setup();
 const dest={x:chief.x+600,y:chief.y,name:'Scout point'};
 assert.equal(f.expedition(g,seat,dest).ok,true);
 assert.equal(f.expedition(g,seat,dest).ok,false);
 c.ATSCities.govern(g,seat);assert.equal(seat.governorId,chief.id);
 const x=chief.x;
 for(let i=0;i<4;i++){
  g.time++;g.performance.beginStep(g);g.kingdom.tickMissions(seat);
  assert.equal(chief.kingdomMission.returning,false);
  g.abstractActor(chief,.7,'ape');
 }
 assert.ok(chief.x>x,'the leader physically advances');
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const home=loaded.settlement(seat.id),leader=loaded.apesById.get(chief.id);
 assert.equal(leader.kingdomMission.kind,'regional');
 loaded.kingdom.tickMissions(home);assert.equal(leader.kingdomMission.returning,false);
 assert.equal(f.recall(loaded,home).ok,true);
 assert.equal(leader.kingdomMission.returning,true);
 assert.equal(loaded.kingdom.travelTarget(leader).x,home.x);
 // Follow one returning member outside the perimeter, using the same distant
 // travel path as the campaign. The rest arrive separately.
 leader.x=home.x+home.radius+140;leader.y=home.y;
 const before=leader.x;
 for(let i=0;i<8&&leader.kingdomMission;i++){
  loaded.time++;loaded.performance.beginStep(loaded);loaded.kingdom.tickMissions(home);
  if(leader.kingdomMission)loaded.abstractActor(leader,.7,'ape');
 }
 assert.ok(leader.x<before,'the recalled leader walks back');
 for(const a of loaded.apes)if(a.kingdomMission){const s=loaded.settlement(a.settlementId);a.x=s.x;a.y=s.y}
 for(const s of loaded.settlements)loaded.kingdom.tickMissions(s);
 assert.equal(f.status(loaded,home).count,0);
 assert.equal(leader.kingdomMission,undefined);assert.equal(home.governorId,leader.id);
});
test('loss of the expedition leader ends the mission for all villages',()=>{
 const {g,seat,chief,f}=setup();
 assert.equal(f.expedition(g,seat,g.king).ok,true);
 chief.hp=0;
 for(const s of g.settlements)g.kingdom.tickMissions(s);
 assert.equal(f.status(g,seat).count,0);
});
