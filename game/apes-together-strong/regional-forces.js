/* Regional orders keep each resident's home. The mission lives on the actor,
 * so saves, manual recalls and deaths cannot leave a phantom troop on a roster. */
(()=>{
'use strict';
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const duty=a=>a?.kingdomMission?.kind==='regional'?a.kingdomMission:null;
const residents=(g,s)=>g.settlementMembers.get(s.id)||[];
const active=a=>a?.hp>0&&!a.dead;
const free=a=>active(a)&&a.state==='settled'&&!a.kingdomMission&&!a.divisionId&&!a.armyOrder&&
 !a.towerId&&!a.trainingFacilityId&&!a.recoveryRemaining&&!a.expeditionCargo&&!a.carrying&&!a.infiltration;
const members=(g,s)=>window.ATSRegions?.members(g,s)||[];
const destination=(g,id)=>id==='king'?g.king:g.world.sites.get(id);
function targets(g,s){
 const sites=Array.from(g.world.sites.values()).filter(t=>t.known&&!t.cleared).sort((a,b)=>distance(s,a)-distance(s,b));
 return [{id:'king',label:'Escort the King'},...sites.map(t=>({id:String(t.id),label:(t.name||'Outpost')+' · '+Math.round(distance(s,t))+' away'}))];
}
function threats(g,s){
 const r=(s.radius||100)+210;
 // Sightings, idle patrols and the broad map warning alone do not call allies.
 const humans=g.humanGrid.nearest(s.x,s.y,r,32,h=>active(h)&&(h.raidTarget===s.id||h.state==='combat'||h.structureTarget&&h._structureHandledUntil>g.time));
 const vehicles=g.vehicleGrid.nearest(s.x,s.y,r,8,v=>active(v)&&(v.settlementTarget===s.id||v.target?.id===s.id||v.state==='combat'));
 return {front:humans[0]||vehicles[0],weight:humans.length+4*vehicles.length};
}
function candidates(g,s,local){
 const score=a=>(a.job==='guardian'?20:0)+(a.veteran?6:0)+(a.trainingLevel||0)+(a.equipment?2:0);
 const pool=residents(g,s).filter(a=>a.id!==s.governorId&&a.id!==s.archDeputyId&&a.id!==s.leadershipCourse?.id&&free(a)&&!a.champion&&
  !['cook','caretaker','workshop','gardener'].includes(a.job)).sort((a,b)=>score(b)-score(a));
 if(local)return pool.slice(0,Math.ceil(pool.length*.55));
 // Leave at least half of the available standing guard in town.
 const activeAway=residents(g,s).filter(a=>active(a)&&a.kingdomMission&&
  !(duty(a)?.role==='local'&&!duty(a).returning));
 const standing=residents(g,s).filter(a=>active(a)&&(a.job==='guardian'||a.kingdomMission?.oldJob==='guardian')).length;
 const absentGuards=activeAway.filter(a=>a.job==='guardian'||a.kingdomMission?.oldJob==='guardian').length;
 const minimum=Math.max(Math.ceil(standing/2),s.frontierGuardReserve||0);
 let guards=Math.max(0,standing-minimum-absentGuards);
 const cap=window.ATSRegions?.policy?.(g,s)==='defense'?16:10;
 const available=Math.min(cap,Math.floor((pool.length+activeAway.length)/4))-activeAway.length;
 return pool.filter(a=>a.job!=='guardian'||guards-->0).slice(0,Math.max(0,available));
}
function reset(g,a){
 delete a._activityAt;delete a._activityTarget;delete a.garrisonPost;delete a._regionalTarget;
 delete a.workTargetId;delete a.navCohort;g.navigation.resetActor?.(a);
 const home=g.settlement(a.settlementId);if(home)home._jobsAt=home._staffAt=home._garrisonAt=0;
}
function deploy(g,s,a,seat,role,targetId){
 reset(g,a);
 a.kingdomMission={kind:'regional',id:['regional',s.id,seat.id,role,targetId].join('/'),sourceId:s.id,
  capitalId:seat.id,role,targetId,returning:false,oldJob:a.job};
 a.job='regional';a.activity=role==='expedition'?'regional expedition':'answering the alarm';
}
function homeward(g,a){
 const m=duty(a);if(!m||m.returning)return;
 m.returning=true;reset(g,a);a.activity='returning home';
}
function release(g,a){
 const m=duty(a);if(a.job==='regional')a.job=m.oldJob;
 delete a.kingdomMission;delete a.activity;reset(g,a);
}
function send(g,s,id){
 const region=members(g,s),arch=g.apesById.get(s.archGovernorId);
 if(!region.includes(s)||!free(arch)||arch.id!==s.governorId)return {ok:false,reason:'An active region and an available Arch Governor are required.'};
 if(s.regionalExpedition)return {ok:false,reason:'Recall the current expedition first.'};
 const target=id==='king'?g.king:Array.from(g.world.sites.values()).find(t=>String(t.id)===String(id)&&t.known&&!t.cleared);
 if(!target)return {ok:false,reason:'Choose the King or a known uncleared outpost.'};
 if(region.some(t=>threats(g,t).weight||t.frontierAlarm?.until>g.time||t.regionalAlarm?.until>g.time))return {ok:false,reason:'Resolve the regional attack before departing.'};
 const parties=region.map(t=>[t,candidates(g,t,false)]);
 const count=parties.reduce((n,[,list])=>n+list.length,0);
 if(!count)return {ok:false,reason:'No spare escorts. Free more residents first.'};
 const targetId=target===g.king?'king':target.id;
 s.regionalExpedition={targetId,leaderId:arch.id,label:target===g.king?'King escort':target.name||'Outpost',until:g.time+Math.max(240,distance(s,target)/25+180)};
 deploy(g,s,arch,s,'expedition',targetId);
 for(const [home,list] of parties)for(const a of list)deploy(g,home,a,s,'expedition',targetId);
 return {ok:true,reason:'Arch Governor departing with '+count+' escorts.'};
}
function recall(g,s,reason='Expedition recalled.'){
 delete s.regionalExpedition;
 for(const home of g.settlements)for(const a of residents(g,home)){
  const m=duty(a);if(m?.capitalId===s.id&&m.role==='expedition')homeward(g,a);
 }
 return {ok:true,reason};
}
function status(g,s){
 let defending=0,away=0,back=0;
 for(const home of g.settlements)for(const a of residents(g,home)){
  const m=duty(a);if(!m||!active(a))continue;
  if(m.returning){if(home===s||m.capitalId===s.id)back++}
  else if(m.role==='expedition'){if(m.capitalId===s.id)away++}
  else if(m.targetId===s.id||m.capitalId===s.id||home===s)defending++;
 }
 return [s.regionalExpedition&&s.regionalExpedition.label+' · '+away+' deployed',defending&&defending+' answering an attack',back&&back+' returning'].filter(Boolean).join(' · ')||'No active deployments';
}
function tick(g){
 if(g.time<(g._regionalAt||0))return;
 g._regionalAt=g.time+1;g._regionalSites=new Set();
 const alarms=new Map(),regions=new Map(),support=new Map(),allies=new Set(),routes=new Set();
 for(const s of g.settlements)if(s.archGovernorId!=null){
  const region=members(g,s);regions.set(s,region);
  for(const t of region)allies.add(t);
 }
 for(const s of g.settlements){
  if(s.governorId!=null||allies.has(s)||s.attack||s.regionalAlarm){
   const t=threats(g,s),banner=s.frontierAlarm;
   if(banner?.until>g.time){t.front||=banner;t.weight=Math.max(t.weight,banner.weight||1)}
   if(t.front)s.regionalAlarm={x:t.front.x,y:t.front.y,weight:t.weight,until:g.time+6};
   if(s.regionalAlarm?.until>g.time)alarms.set(s,s.regionalAlarm);
   else delete s.regionalAlarm;
  }
 }
 for(const [seat,region] of regions){
  // Split responses across simultaneous attacks. Keep each donor in one
  // marching party, prioritizing explicit aid requests and nearby reserves.
  const marshal=window.ATSRegions?.policy?.(g,seat)==='defense';
  const fronts=region.filter(s=>alarms.has(s)&&(alarms.get(s).weight>=(marshal?3:6)||s.frontierAidRequested>g.time))
   .sort((a,b)=>Number(b.frontierAidRequested>g.time)-Number(a.frontierAidRequested>g.time)||alarms.get(b).weight-alarms.get(a).weight);
  if(!fronts.length)continue;
  const donors=region.filter(s=>!alarms.has(s));
  for(let i=0;donors.length;i++){
   const siege=fronts[i%fronts.length];
   const nearest=donors.reduce((best,s)=>distance(siege,s)<distance(siege,best)?s:best);
   donors.splice(donors.indexOf(nearest),1);
   support.set(nearest,{seat,siege,marshal});
  }
 }
 for(const s of g.settlements){
  const e=s.regionalExpedition;if(!e)continue;
  const region=regions.get(s)||[],arch=g.apesById.get(e.leaderId),target=destination(g,e.targetId);
  if(!active(arch)||duty(arch)?.role!=='expedition'||s.archGovernorId!==e.leaderId||!region.includes(s)||
    !target||target.cleared||region.some(t=>alarms.has(t))||(e.targetId!=='king'&&g.time>=e.until)){
   recall(g,s);g.kingdom.event(s,'regional-return','The expedition has ended. Survivors are returning home.');continue;
  }
  if(target!==g.king&&distance(arch,target)<1000){
   g._regionalSites.add(target);
   g.rescueFocus.push({x:target.x,y:target.y,hp:1,until:g.time+1.5});
  }
 }
 for(const s of g.settlements){
  const aid=support.get(s),local=alarms.has(s)&&(allies.has(s)||active(g.apesById.get(s.governorId)));
  const defend=local?s:aid?.siege,seat=local?s:aid?.seat;
  let posted=0;
  for(const a of residents(g,s)){
   const m=duty(a);if(!m)continue;
   if(!active(a)||a.state!=='settled'||m.sourceId!==s.id||a.armyOrder||a.divisionId){release(g,a);continue}
   if(m.role==='expedition'){
    const capital=g.settlement(m.capitalId);
    if(!capital?.regionalExpedition||!regions.get(capital)?.includes(s))homeward(g,a);
   }else if(!defend||m.targetId!==defend.id||m.capitalId!==seat.id)homeward(g,a);
   else if(!m.returning)posted++;
   if(m.returning&&distance(a,s)<Math.max(80,s.radius*.7)){release(g,a);continue}
   const route=routeKey(m),t=goal(g,m);
   if(t&&!routes.has(route)){
    routes.add(route);
    const leg=g.navigation.strategicTarget(a,t,10,'ape');
    g.world.requestCorridor?.(a,leg,{id:route});
    g.navigation.setCohortRoute(route,a,leg,10,5);
   }
  }
  if(!defend||s._regionalLevyAt>g.time)continue;
  s._regionalLevyAt=g.time+4;
  const limit=local?Math.min(24,2+2*alarms.get(s).weight):Math.min(aid.marshal?16:10,Math.ceil(alarms.get(defend).weight/2));
  const list=candidates(g,s,local).slice(0,Math.max(0,limit-posted));
  for(const [i,a] of list.entries()){
   deploy(g,s,a,seat,local?'local':'support',defend.id);
   if(local&&window.ATSFrontierWar)a.kingdomMission.post=ATSFrontierWar.assignPost(s,posted+i);
  }
  if(!posted&&list.length)g.kingdom.event(s,'regional-defense',list.length+' residents mobilized to defend '+defend.name+'.');
 }
}
function goal(g,m){
 if(m.returning)return g.settlement(m.sourceId);
 if(m.role==='expedition')return destination(g,m.targetId);
 const town=g.settlement(m.targetId);
 return town&&window.ATSFrontierWar?.postGoal(g,town,m)||town?.regionalAlarm||town;
}
function routeKey(m){return m.id+(m.returning?'/home':m.post?'/'+m.post:'')}
// Use the same navigation in ordinary and distant simulation. No teleporting
// returning parties or permanently transferring residents to the defended town.
const K=ATSKingdom.prototype,travel=K.travelTarget;
K.travelTarget=function(a){
 const m=duty(a);if(!m)return travel.call(this,a);
 const g=this.game,t=goal(g,m)||g.settlement(m.sourceId);if(!t)return null;
 a.navCohort=routeKey(m);
 const angle=(a.phase||0),spread=m.role==='expedition'?48:24;
 return {x:t.x+Math.cos(angle)*spread,y:t.y+Math.sin(angle)*spread,speed:a.speed,activity:a.activity};
};
const T=ATSApeTactics.prototype,combat=T.combat;
T.combat=function(a,dt,s){
 const m=duty(a);if(!m)return combat.call(this,a,dt,s);
 if(m.returning)return false;
 const g=this.g;
 if(g.time>=(a._regionalThink||0)&&g.performance.think('ape')){
  a._regionalThink=g.time+.35;
  const h=g.humanGrid.nearest(a.x,a.y,190,1,active)[0],v=g.vehicleGrid.nearest(a.x,a.y,180,1,active)[0];
  let target=h||v,kind=h?'human':'vehicle';
  if(!target&&m.role==='expedition'&&m.targetId!=='king'){
   const objects=g.world.getObjects(a.x,a.y,210).filter(o=>active(o)&&!o.civilian&&o.combatTarget!==false&&
    o.siteId===m.targetId&&['cage','barracks','command','commandHouse','gate','wall','radio','alarm'].includes(o.type));
   target=objects.sort((x,y)=>g.objectDistance(a,x)-g.objectDistance(a,y))[0];kind='object';
  }
  a._regionalTarget=target?{id:target.id,kind}:null;
 }
 const t=this.resolve(a._regionalTarget);
 if((m.post==='reserve'||m.post==='shelter'||m.role==='support')&&t){
  const post=goal(g,m);
  if(post&&distance(post,t)>135)return false;
 }
 if(!active(t)||distance(a,t)>330)return false;
 if(!g.siege.attack(a,t,a._regionalTarget.kind,dt)){
  const p=g.navigation.approachTarget(a,t,28);g.move(a,p.x-a.x,p.y-a.y,a.speed,dt);
 }
 return true;
};
window.ATSRegionalForces={tick,targets,send,recall,status};
})();

