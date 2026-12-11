'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const {loadEngine,setupScenario}=require('./performance-harness.cjs');
function setup(){
 const env=loadEngine();
 for(const name of ['regions','regional-forces','frontier-war'])
  vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),env);
 const g=setupScenario(env,{apes:200,economy:true,villages:2,humans:0});
 const [seat,v]=g.settlements;v.regionSeatId=seat.id;
 for(const s of g.settlements){
  const r=g.settlementMembers.get(s.id);s.governorId=r[0].id;
  r.forEach(a=>Object.assign(a,{job:'guardian',towerId:null,trainingFacilityId:null,carrying:false}));
 }
 seat.archGovernorId=seat.governorId;seat.facilities.push({id:'hall',kind:'governmentHall',hp:200,x:seat.x,y:seat.y+60});
 const p=g.findOpen(v.x+430,v.y,12),city={id:'fixture-city',name:'Wheelwater',frontierBanner:'Blue heron',city:true,tier:5,
  ...p,radius:150,strength:23,guards:12,objects:[],spawned:true,known:true,cleared:false,sleepingHumans:[],
  districts:[{id:'plaza',...p},{id:'gate',...p}],entries:[p]};
 g.world.sites.set(city.id,city);
 for(let i=0;i<12;i++){const h=g.makeHuman(p.x+(i%4)*6,p.y+Math.floor(i/4)*6,city);h.cityPost=p}
 g.syncIndexes();return {env,g,v,seat,city,war:env.ATSFrontierWar};
}
function clock(g,api,t){g.time=t;api.tick(g)}
test('native city banner musters real residents, preserves its roster across saving and branches to the regional seat',()=>{
 const {env,g,city,seat,v,war}=setup();
 const original=g.humans.map(h=>h.id);clock(g,war,0);
 let c=city.frontierCampaign;assert.equal(c.target,v.id);assert.equal(c.phase,'warning');
 war.disrupt(g,city,'signal');clock(g,war,90);assert.equal(c.phase,'warning');
 clock(g,war,180);assert.equal(c.phase,'assembly');assert.equal(c.members.length,6);
 assert.deepEqual(Array.from(g.humans,h=>h.id),Array.from(original));
 assert.equal(new Set(c.members).size,c.members.length);
 assert.ok(c.members.every(id=>g.humansById.get(id).frontierBanner===c.id));
 clock(g,war,210);assert.equal(c.phase,'march');
 // The test moves the real actor IDs onto the fixture's marker; the director
 // otherwise must wait for native navigation to confirm their actual arrival.
 clock(g,war,220);assert.equal(c.phase,'march');
 for(const id of c.members)Object.assign(g.humansById.get(id),c.objective);
 clock(g,war,221);assert.equal(c.phase,'contest');
 const reloaded=env.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const savedCity=reloaded.world.sites.get(city.id),saved=savedCity.frontierCampaign;
 assert.deepEqual(Array.from(saved.members),Array.from(c.members));
 assert.equal(reloaded.humans.filter(h=>h.frontierBanner===saved.id).length,6);
 reloaded.apes.forEach(a=>Object.assign(a,{x:0,y:-600}));reloaded.apeGrid.rebuild(reloaded.apes);
 clock(reloaded,war,247);assert.equal(saved.phase,'return');
 assert.equal(reloaded.settlement(v.id).frontierClaims.length,1);
 for(const id of saved.members)Object.assign(reloaded.humansById.get(id),{x:city.x,y:city.y});
 clock(reloaded,war,248);assert.equal(saved.phase,'interlude');assert.equal(saved.target,seat.id);
 assert.equal(reloaded.humans.filter(h=>h.frontierBanner===saved.id).length,0);
 war.disrupt(reloaded,savedCity,'depot');clock(reloaded,war,248+180);
 assert.equal(saved.members.length,4);
});
test('a confirmed alarm assigns real posts and sends restricted regional aid; idle sightings do not empty gates',()=>{
 const {env,g,v,seat,war}=setup(),api=env.ATSRegionalForces;
 const alarm={x:v.x+40,y:v.y,until:16,weight:3,siteId:'fixture-city'};
 v.frontierAlarm=alarm;
 assert.equal(war.policy(g,v,'reserve').ok,true);
 api.tick(g);let summary=war.summary(g,v);
 assert.ok(summary.defense.gate>0&&summary.defense.reserve>1&&summary.defense.shelter>0);
 assert.equal(summary.defense.aid,0);
 assert.equal(war.reinforce(g,v).ok,true);summary=war.summary(g,v);assert.ok(summary.defense.reinforce>0);
 seat.frontierGuardReserve=98;
 assert.equal(war.requestAid(g,v).ok,true);
 g.time=4;api.tick(g);summary=war.summary(g,v);
 assert.ok(summary.defense.aid>0&&summary.defense.aid<=2);
 assert.ok(g.settlementMembers.get(seat.id).filter(a=>a.kingdomMission?.role==='support').every(a=>a.settlementId===seat.id));
});
test('a claimed flag can be restored only after physical presence and local clearance',()=>{
 const {g,v,war}=setup(),q={siteId:'fixture-city',chapter:0,objective:'crossing',x:1000,y:700};
 v.frontierClaims=[q];assert.equal(war.reclaim(g,v).ok,false);
 Object.assign(g.king,{x:q.x,y:q.y});
 const h=g.humans[0];Object.assign(h,{x:q.x,y:q.y});g.humanGrid.rebuild(g.humans);
 assert.equal(war.reclaim(g,v).ok,false);
 h.hp=0;g.humanGrid.rebuild(g.humans);assert.equal(war.reclaim(g,v).ok,true);assert.equal(war.reclaim(g,v).ok,false);
});
test('normal game updates physically move the banner toward its objective',()=>{
 const {g,city,war}=setup();
 clock(g,war,0);clock(g,war,90);clock(g,war,120);
 const c=city.frontierCampaign,goal=c.objective;assert.equal(c.phase,'march');
 const distance=()=>c.members.reduce((n,id)=>{const h=g.humansById.get(id);return n+Math.hypot(h.x-goal.x,h.y-goal.y)},0)/c.members.length;
 const start=distance();g.king.x=goal.x+1400;g.king.y=goal.y+1000;
 for(let n=0;n<120;n++)g.update(1/30,{x:0,y:0});
 assert.ok(distance()<start-10,'mean distance from the objective decreased by over ten world units');
});
