'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const {loadEngine,setupScenario}=require('./performance-harness.cjs');

function setup(){
 const env=loadEngine();
 vm.runInContext(fs.readFileSync(require.resolve('../frontier-governance.js'),'utf8'),env);
 const g=setupScenario(env,{apes:24,humans:0,economy:true}),s=g.settlements[0],people=g.settlementMembers.get(s.id);
 for(const [i,a] of people.entries())Object.assign(a,{job:i<11?'guardian':'forager',carrying:false,towerId:null,trainingFacilityId:null,trainingLevel:2,x:s.x+(i%4)*3,y:s.y});
 s.governorId=people[0].id;s.food=400;s.wood=40;
 return {env,g,s,people,api:env.ATSFrontierGovernance};
}
function elapsed(g,s,api,n=1){g.time+=n;api.tick(g,s);}
function briefing(run,p){
 const {g,s,api}=run;
 elapsed(g,s,api,2.5);
 assert.equal(p.phase,'signal');
 assert.equal(g.apesById.get(s.governorId).frontierGesture.kind,'signal');
 elapsed(g,s,api,1);assert.equal(p.phase,'ack');assert.equal(g.apesById.get(p.captain).frontierGesture.kind,'ack');
 elapsed(g,s,api,1);assert.equal(p.phase,'travel');
}
function arrive(g,p,t){for(const id of p.members)Object.assign(g.apesById.get(id),{x:t.x+2,y:t.y-1});}
test('governor issues an actual order and expedition members move through the normal game update',()=>{
 const run=setup(),{g,s,api,people}=run,candidates=api.options(g,s).candidates;
 const captain=candidates.find(a=>!a.guard).id;
 const result=api.send(g,s,{kind:'recon',targetId:s.frontierSurveyPoints[0].id,count:3,captainId:captain});
 assert.ok(result.ok,result.reason);const p=s.frontierParties[0];
 assert.ok(p.members.includes(captain));assert.equal(people[0].kingdomMission,undefined);
 for(const id of p.members)assert.equal(g.apesById.get(id).kingdomMission.id,p.id);
 const start={x:people[0].x,y:people[0].y};
 assert.equal(g.colonies.activityTarget(people[0],s).activity,'walking to the order post');
 for(let n=0;n<65;n++)g.update(1/60,{});
 assert.ok(Math.hypot(people[0].x-start.x,people[0].y-start.y)>1);
 const captainActor=g.apesById.get(captain),captainStart={x:captainActor.x,y:captainActor.y};
 for(let n=0;n<400;n++)g.update(1/60,{});
 assert.equal(p.phase,'travel');assert.ok(Math.hypot(captainActor.x-captainStart.x,captainActor.y-captainStart.y)>2);
});
test('manual members cannot breach the reserve or leave twice; alarm recalls them from the field',()=>{
 const run=setup(),{g,s,api,people}=run;
 const t=api.options(g,s).targets[0];const guard=people[1],worker=people[15];
 assert.ok(api.setReserve(g,s,11).ok);
 assert.equal(api.send(g,s,{kind:'recon',targetId:t.id,memberIds:[guard.id]}).ok,false);
 assert.equal(api.send(g,s,{kind:'recon',targetId:t.id,memberIds:[worker.id,worker.id]}).ok,false);
 assert.ok(api.send(g,s,{kind:'recon',targetId:t.id,memberIds:[worker.id]}).ok);
 const p=s.frontierParties[0];briefing(run,p);
 worker.x+=900;s.frontierAlarm={until:g.time+30,x:s.x+50,y:s.y};elapsed(g,s,api);
 assert.equal(p.phase,'return');assert.ok(worker.kingdomMission.returning);
 assert.equal(api.options(g,s).candidates.some(x=>x.id===worker.id),false);
 assert.ok(g.kingdom.travelTarget(worker).x<worker.x-100);
 arrive(g,p,s);elapsed(g,s,api);elapsed(g,s,api,2);
 assert.equal(worker.kingdomMission,undefined);assert.match(s.frontierPartyHistory[0].reason,/alarm/);
});
test('chart, survey and camp mature the same map location, with finite forge cargo deposited once',()=>{
 const run=setup(),{g,s,api}=run;
 const t=api.options(g,s).targets[0],record=s.frontierSurveyPoints.find(a=>a.id===t.id);
 for(const kind of ['recon','survey','camp']){
  assert.ok(api.options(g,s).targets.find(d=>d.id===t.id).kinds.includes(kind));
  assert.ok(api.send(g,s,{kind,targetId:t.id,count:2}).ok);
  const p=s.frontierParties[0];briefing(run,p);
  assert.equal(p.earned,undefined);arrive(g,p,record);
  for(let i=0;i<14&&p.phase!=='return';i++)elapsed(g,s,api);
  assert.equal(p.phase,'return');assert.ok(p.earned);
  arrive(g,p,s);elapsed(g,s,api);elapsed(g,s,api,2);
 }
 assert.ok(record.camp);assert.equal(s.forge.stock.resin,2);
 elapsed(g,s,api,50);assert.equal(s.forge.stock.resin,2);
 assert.equal(api.options(g,s).targets.some(x=>x.id===record.id),false);
 const saved=g.serialize(),restored=run.env.ATSGame.fromJSON(saved);
 assert.ok(restored.settlements[0].frontierSurveyPoints[0].camp);
 assert.equal(restored.settlements[0].frontierPartyHistory.length,3);
});
test('depot raid requires a real building and present party; a single surviving carrier deposits only its share',()=>{
 const run=setup(),{g,s,api}=run,site={id:'frontier-fixture',known:true,name:'Test depot',x:s.x+280,y:s.y,objects:['fixture-depot']};
 const depot={id:'fixture-depot',siteId:site.id,type:'depot',hp:200,x:site.x,y:site.y,w:42,h:34};
 g.world.sites.set(site.id,site);g.world.objects.set(depot.id,depot);
 assert.ok(api.send(g,s,{kind:'raid-supplies',targetId:site.id,count:2}).ok);const p=s.frontierParties[0];briefing(run,p);
 elapsed(g,s,api,3);assert.equal(site.frontierDepotLooted,undefined);
 arrive(g,p,depot);
 for(let n=0;n<8&&p.phase!=='return';n++)elapsed(g,s,api);
 assert.ok(site.frontierDepotLooted);assert.ok(p.earned);
 g.apesById.get(p.members[1]).hp=0;arrive(g,p,s);
 elapsed(g,s,api);elapsed(g,s,api,2);
 assert.equal(p.food,5);assert.equal(p.wood,2);assert.equal(s.wood,42);
 assert.equal(api.send(g,s,{kind:'raid-supplies',targetId:site.id,count:2}).ok,false);
});
test('cages release the native captive stock and signals shut down the real site',()=>{
 for(const [kind,type] of [['raid-rescue','cage'],['raid-signal','radio']]){
  const run=setup(),{g,s,api}=run,site={id:'test-installation',known:true,name:'Camp',count:3,tier:2,x:s.x+310,y:s.y,objects:['building']};
  const o={id:'building',type,siteId:site.id,hp:18,maxHp:18,x:site.x,y:site.y,w:44,h:35,count:3,prisoners:3};
  const before=g.stats.freed;g.world.sites.set(site.id,site);g.world.objects.set(o.id,o);
  const disruptions=[];run.env.ATSFrontierWar={disrupt(_,t,key){disruptions.push([t.id,key]);}};
  assert.ok(api.send(g,s,{kind,targetId:site.id,count:2}).ok);const p=s.frontierParties[0];briefing(run,p);
  arrive(g,p,o);for(let i=0;i<9&&p.phase!=='return';i++)elapsed(g,s,api);
  assert.ok(o.dead);assert.ok(p.earned);
  if(type==='cage'){
   assert.equal(o.count,0);assert.equal(site.count,0);assert.equal(g.stats.freed-before,3);
   assert.equal(p.freed,3);
  }else{
   assert.ok(site.radioDown);assert.equal(disruptions.length,1);assert.equal(disruptions[0][1],'signal');
  }
 }
});
test('loading in transit retains the mission and a member physically returns before receiving an assignment',()=>{
 const run=setup(),{g,s,env,api}=run,land=api.options(g,s).targets[0];
 assert.ok(api.send(g,s,{kind:'recon',targetId:land.id,count:3}).ok);
 const p=s.frontierParties[0];briefing(run,p);
 const far={x:s.x+890,y:s.y+100};arrive(g,p,far);
 const restored=env.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=restored.settlement(s.id);
 const copy=home.frontierParties[0];
 assert.equal(copy.id,p.id);assert.equal(copy.captain,p.captain);
 assert.ok(api.recall(restored,home,copy.id).ok);elapsed(restored,home,api);
 const member=restored.apesById.get(copy.captain);
 assert.ok(member.kingdomMission.returning);assert.equal(member.x,far.x+2);
 arrive(restored,copy,home);elapsed(restored,home,api);elapsed(restored,home,api,2);
 assert.equal(home.frontierParties.length,0);assert.equal(home.frontierPartyHistory.length,1);assert.equal(member.kingdomMission,undefined);
});
test('an Arch Governor musters actual residents from chartered villages and returns each group to its own home',()=>{
 const env=loadEngine();
 for(const file of ['regions','frontier-governance'])
  vm.runInContext(fs.readFileSync(require.resolve('../'+file+'.js'),'utf8'),env);
 const g=setupScenario(env,{apes:200,humans:0,economy:true,villages:2}),[seat,donor]=g.settlements,api=env.ATSFrontierGovernance;
 for(const home of [seat,donor]){
  const people=g.settlementMembers.get(home.id);
  for(const [i,a] of people.entries())Object.assign(a,{job:i<20?'guardian':'forager',carrying:false,towerId:null,trainingFacilityId:null,
   trainingLevel:2,x:home.x+(i%5)*3,y:home.y});
  home.governorId=people[0].id;home.food=500;
 }
 seat.facilities.push({kind:'governmentHall',stage:4,hp:500});seat.archGovernorId=seat.governorId;donor.regionSeatId=seat.id;
 const o=api.options(g,seat,{includeAllies:true});assert.ok(o.regionalAvailable);assert.ok(o.guardLimits.some(l=>l.villageId===donor.id));
 assert.ok(api.send(g,seat,{kind:'recon',targetId:o.targets[0].id,count:6,includeAllies:true}).ok);
 const p=seat.frontierParties[0],members=p.members.map(id=>g.apesById.get(id));
 assert.equal(new Set(members.map(a=>a.settlementId)).size,2);
 elapsed(g,seat,api,4);assert.equal(p.phase,'rally');
 const away=members.find(a=>a.settlementId===donor.id);assert.ok(Math.abs(g.kingdom.travelTarget(away).x-seat.x)<seat.radius+50);
 arrive(g,p,p.post);elapsed(g,seat,api);elapsed(g,seat,api);elapsed(g,seat,api);
 assert.equal(p.phase,'travel');
 donor.frontierAlarm={until:g.time+15};elapsed(g,seat,api);
 assert.equal(p.phase,'return');assert.ok(Math.abs(g.kingdom.travelTarget(away).x-donor.x)<30);
 for(const a of members)Object.assign(a,{x:g.settlement(a.settlementId).x,y:g.settlement(a.settlementId).y});
 elapsed(g,seat,api);elapsed(g,seat,api,2);
 assert.ok(members.every(a=>!a.kingdomMission));assert.equal(donor.food,500);
});
