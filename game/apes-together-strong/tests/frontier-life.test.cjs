'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const vm=require('node:vm'),fs=require('node:fs');
const {loadEngine,setupScenario}=require('./performance-harness.cjs');
function start(settings) {
  const env=loadEngine();
  for(const name of ['squads','frontier-life']){
    vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),env,{filename:name+'.js'});
  }
  const g=setupScenario(env,settings);
  return {env,g};
}
test('selected squad Bands uses native Move, keeps named groups and existing explicit shapes',()=>{
  const {env,g}=start({apes:14,humans:0});
  const units=g.apes.filter(a=>a.state==='follow').slice(0,12);
  g.siege.selectUnits(units.map(a=>a.id));
  assert.ok(env.ATSSquads.march(g.siege,{x:330,y:40},'Bands'));
  const first=units[0].armyOrder.frontierBand;
  assert.equal(first.members.length,6);
  assert.equal(new Set(units.map(a=>a.armyOrder.frontierBand.leader)).size,2);
  assert.equal(new Set(units.map(a=>JSON.stringify(a.armyOrder.offset))).size,12);
  const actor=units[0],prior={x:actor.x,y:actor.y};
  g.siege.updateApe(actor,.033);
  assert.ok(Math.hypot(actor.x-prior.x,actor.y-prior.y)<=actor.speed*.033*1.5+1);
  assert.ok(env.ATSSquads.march(g.siege,{x:150,y:40},'Line'));
  assert.ok(units.every(a=>!a.armyOrder.frontierBand));
});
test('ordinary followers use distinct stable slots and file onto a curved shared trail',()=>{
  const {env,g}=start({apes:8,humans:0});
  const members=g.apes.filter(a=>a.state==='follow').slice(0,6),nav=g.navigation;
  let crossing=false;
  const save=g.world.crossingAt;
  g.world.crossingAt=()=>crossing?{id:'test-crossing'}:null;
  const king={x:0,y:0,dir:0};
  const goal=a=>env.ATSFrontierLife.bandGoal(nav,king,a);
  const first=members.map(goal);assert.equal(new Set(first.map(JSON.stringify)).size,6);
  nav.time=.2;assert.deepEqual(first,members.map(goal));
  crossing=true;
  for(let i=1;i<=32;i++){
    nav.time=.3+i*.12;king.x=Math.min(i,20)*9;king.y=Math.max(0,i-20)*8;
    members.forEach(goal);
  }
  const file=members.map(goal);
  assert.ok(file.every(p=>Math.abs(p.x-180)<1e-6||Math.abs(p.y)<1e-6));
  assert.ok(file.every(p=>p.x<=180&&p.y<=96));
  assert.ok(Math.hypot(file[0].x-file[5].x,file[0].y-file[5].y)>60);
  crossing=false;
  for(let i=0;i<20;i++){nav.time+=.15;members.forEach(goal)}
  assert.ok(members.map(goal).some(p=>Math.abs(p.x-180)>15&&Math.abs(p.y)>15));
  g.world.crossingAt=save;
});
test('real villagers reach booked seats, leave for alarms, keep a reserve, and resume the same quiet shift on reload',()=>{
  const {g,env}=start({apes:26,humans:0,economy:true,villages:1});
  const s=g.settlements[0],members=g.settlementMembers.get(s.id);
  for(const a of members){Object.assign(a,{state:'settled',job:'guardian',carrying:false,towerId:null,trainingFacilityId:null,garrisonPost:null,workTargetId:null,materialProjectId:null})}
  s.governorId=members[0].id;s.attack=false;s.garrison={threats:0};
  const startTime=g.time;
  const info=env.ATSFrontierLife.overview(g,s);
  assert.ok(info.resting+info.heading>0&&info.resting+info.heading<members.length/2);
  const walker=members.find(a=>g.colonies.activityTarget(a,s).activity==='walking to leisure');
  assert.ok(walker&&walker.id!==s.governorId);
  const seat=g.colonies.activityTarget(walker,s);walker.x=seat.x;walker.y=seat.y;
  g.updateApe(walker,.033);assert.equal(walker._frontierSeated,true);
  g.time=startTime+10;s.attack=true;
  assert.equal(env.ATSFrontierLife.overview(g,s).alarm,true);
  g.colonies.activityTarget(walker,s);assert.equal(walker._frontierSeated,undefined);
  const clock=JSON.parse(JSON.stringify(s.frontierLeisureClock));
  g.time=startTime+100;s.frontierLeisureClock=clock;s.attack=false;
  assert.equal(env.ATSFrontierLife.overview(g,s).secondsLeft,35);
  g.colonies.activityTarget(walker,s);assert.equal(walker._frontierSeated,true);
  walker.trainingFacilityId='academy';g.colonies.activityTarget(walker,s);
  assert.equal(walker._frontierSeated,undefined);
});
