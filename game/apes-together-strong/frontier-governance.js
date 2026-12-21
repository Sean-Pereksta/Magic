/* Governor briefings, expeditions and raids use the village's real resident actors.
   Mission records and pack contents are plain fields in the normal world save. */
(() => {
'use strict';
const rules = {
 'raid-supplies': {label:'Recover depot supplies', object:'depot', work:6},
 'raid-rescue': {label:'Free captives', object:'cage', work:3},
 'raid-signal': {label:'Silence a signal station', object:'radio', work:3},
 recon: {label:'Chart a frontier landmark', work:4},
 survey: {label:'Survey the resource', work:7},
 camp: {label:'Establish a field camp', work:10}
};
const objectives = Object.entries(rules).map(([id,rule]) => ({id,label:rule.label}));
const phaseNames = {rally:'Gathering at the gate',signal:'Governor giving orders',ack:'Captain acknowledging',
 travel:'Traveling',work:'At the objective',return:'Returning home',debrief:'Reporting at the gate'};
const directions = ['North trail','East trail','South trail','West trail'];
const distance = (a,b) => Math.hypot(a.x-b.x,a.y-b.y);
const alive = a => !!a && a.hp>0 && !a.dead;
const free = a => alive(a) && a.state==='settled' && !a.kingdomMission && !a.armyOrder && !a.divisionId &&
 !a.towerId && !a.trainingFacilityId && !a.recoveryRemaining && !a.expeditionCargo && !a.carrying &&
 !a.infiltration && !a.captive && !a.prisonEscort && !a.blastReaction;
const partyDuty = a => a?.kingdomMission?.kind==='frontier-party' ? a.kingdomMission : null;
const alarm = (g,s) => !!s.attack || s.regionalAlarm?.until>g.time || s.frontierAlarm?.until>g.time;
const label = a => window.ATSLineage?.name?.(a)||a.name||a.species+' '+a.id;
const guarded = a => (a.kingdomMission?.oldJob || a.job)==='guardian';
const fail = reason => ({ok:false,reason});
const ok = reason => ({ok:true,reason});
const ordered = p => ['rally','signal','ack'].includes(p.phase);
const atHome = a => !a.kingdomMission || a.kingdomMission.kind==='regional' && a.kingdomMission.role==='local';
const point = p => ({x:p.x,y:p.y});
const owns = (a,p) => partyDuty(a)?.id===p.id;
function reset(g,a) {
 delete a.garrisonPost; delete a._activityTarget; delete a._activityAt; delete a.workTargetId; delete a.navCohort;
 g.navigation.resetActor?.(a);
}
function stages(s) { return s.frontierParties || []; }
function briefing(s) { return stages(s).find(ordered); }
function orderPost(s) { return s.entrances?.[0] || {x:s.x+Math.min(54,(s.radius||90)*.4),y:s.y+14}; }
function routePoint(g,a,target,stop,label,speed=1) {
 a.activity=label;
 if(distance(a,target)<=stop)return {...point(a),speed:0,activity:label};
 return {...point(target),speed:(a.speed||90)*speed,activity:label};
}
function inventory(g,s,override,lead=false) {
 const residents=g.settlementMembers.get(s.id)||[];
 const standing = residents.filter(a=>alive(a)&&a.state==='settled'&&guarded(a));
 const guardsHome=standing.filter(a=>atHome(a)&&!a.armyOrder&&!a.divisionId&&distance(a,s)<(s.radius||100)+120).length;
 const minReserve=Math.ceil(standing.length/2);
 const reserve=Math.max(minReserve,override??s.frontierGuardReserve??0);
 const chief=lead&&g.apesById.get(s.governorId);
 const escort=chief&&guarded(chief)?1:0;
 const spare=Math.max(0,guardsHome-reserve-escort);
 const candidates=residents.filter(a=>free(a)&&a.id!==s.governorId&&a.id!==s.archDeputyId&&a.id!==s.leadershipCourse?.id&&!a.champion&&
  !['cook','caretaker','gardener','workshop'].includes(a.job)&&!(a.job==='builder'&&s.projects?.some(p=>!p.done))&&
  distance(a,s)<(s.radius||100)+120).sort((a,b)=>Number(guarded(a))-Number(guarded(b))||
   (b.trainingLevel||0)-(a.trainingLevel||0)||String(a.id).localeCompare(String(b.id)));
 const limit=Math.min(24,12+Math.floor((s.population||0)/10));
 const available=Math.min(limit,candidates.filter(a=>!guarded(a)).length+Math.min(spare,candidates.filter(guarded).length));
 return {guardsHome,minReserve,reserve,spare,candidates,available};
}
function levy(g,s,includeAllies,override,lead=false) {
 const region=s.archGovernorId!=null&&s.archGovernorId===s.governorId?window.ATSRegions?.members(g,s)||[]:[];
 const local=inventory(g,s,override,lead),lists=[{home:s,x:local,limit:local.available}];
 if(includeAllies)for(const home of region)if(home!==s&&!alarm(g,home)){
  const x=inventory(g,home);
  lists.push({home,x,limit:Math.min(16,x.available,Math.floor(x.candidates.length/4))});
 }
 const candidates=[];
 // Interleave donors so an automatic regional party actually represents more than one village.
 const longest=lists.reduce((v,l)=>Math.max(v,l.x.candidates.length),0);
 for(let i=0;i<longest;i++)for(const l of lists)if(l.limit&&l.x.candidates[i])candidates.push(l.x.candidates[i]);
 return {local,lists,candidates,regionalAvailable:region.length>1,
  available:Math.min(includeAllies?48:24,lists.reduce((n,l)=>n+l.limit,0))};
}
function setReserve(g,s,n) {
 if(!Number.isSafeInteger(n)||n<0||n>1000)return fail('Choose a guard reserve from 0 to 1,000.');
 s.frontierGuardReserve=n;
 return ok('Home guard reserve updated.');
}
function surveyPoints(s) {
 if(!s.frontierSurveyPoints) {
  const seed=window.ATSUtil?.hash?.(s.id)>>>0 || 17;
  const range=Math.max(480,Math.min(950,(s.radius||100)*2.8+250));
  s.frontierSurveyPoints=directions.map((name,i)=>{
   const a=(i-1)*Math.PI/2+((seed%29)-14)*.008;
   return {id:'trail/'+s.id+'/'+i,name,x:Math.round(s.x+Math.cos(a)*range),y:Math.round(s.y+Math.sin(a)*range),
    charted:false,surveyed:false,camp:false};
  });
 }
 return s.frontierSurveyPoints;
}
function siteOptions(g,t) {
 if(!t?.known||t.cleared)return [];
 const structures=(t.objects||[]).map(id=>g.world.objects.get(id)).filter(Boolean);
 const active=structures.filter(o=>alive(o)&&!o.civilian&&o.combatTarget!==false);
 const result=[];
 if(!t.frontierDepotLooted&&!t.depotDown&&(active.some(o=>o.type==='depot')||!structures.length&&t.depotOnline))
  result.push('raid-supplies');
 if(!t.rescued&&(t.count||0)>0&&(active.some(o=>o.type==='cage'&&(!t.prison||g.prisons.unlocked(o)))||!structures.length&&!t.prison))
  result.push('raid-rescue');
 if(!t.radioDown&&(active.some(o=>o.type==='radio'||o.type==='alarm'&&!t.alarmDown)||!structures.length&&t.radioOnline))
  result.push('raid-signal');
 return result;
}
function targets(g,s) {
 const landmarks=surveyPoints(s).map(t=>({id:t.id,label:t.name+(t.surveyed?' · '+t.material:''),
  kinds:t.camp?[]:t.surveyed?['camp']:t.charted?['survey']:['recon']}));
 const sites=[];
 for(const site of g.world.sites.values()){
  if(!site.known||site.cleared)continue;
  const kinds=siteOptions(g,site);
  if(kinds.length)sites.push({id:site.id,label:site.name||site.type,kinds,dist:distance(s,site)});
 }
 sites.sort((a,b)=>a.dist-b.dist);
 return landmarks.concat(sites).filter(t=>t.kinds.length);
}
function options(g,s,settings={}) {
 const pool=levy(g,s,settings.includeAllies,settings.reserve,settings.lead),x=pool.local;
 return {objectives,targets:targets(g,s),available:pool.available,guardsHome:x.guardsHome,minReserve:x.minReserve,reserve:x.reserve,
  regionalAvailable:pool.regionalAvailable,guardLimits:pool.lists.map(l=>({villageId:l.home.id,spare:l.x.spare,maxMembers:l.limit})),
  candidates:pool.candidates.map(a=>({id:a.id,label:label(a)+(settings.includeAllies?' · '+g.settlement(a.settlementId).name:''),
   villageId:a.settlementId,guard:guarded(a)})),
  missions:stages(s).map(p=>({id:p.id,label:p.label,phase:phaseNames[p.phase],alive:p.members.filter(id=>owns(g.apesById.get(id),p)&&alive(g.apesById.get(id))).length,
   total:p.members.length,captain:p.captainName})), history:s.frontierPartyHistory||[]};
}
function send(g,s,order={}) {
 const chief=g.apesById.get(s.governorId);
 if(!alive(chief)||chief.state!=='settled'||chief.armyOrder||chief.divisionId||chief.kingdomMission)return fail('Appoint a governor who is at home.');
 if(alarm(g,s))return fail('The village is defending an alarm.');
 if(stages(s).length>=3||briefing(s))return fail('Wait for the current briefing or an open party slot.');
 if(!Object.hasOwn(rules,order.kind))return fail('Choose a party objective.');
 const dest=targets(g,s).find(t=>String(t.id)===String(order.targetId)&&t.kinds.includes(order.kind));
 if(!dest)return fail('This objective is no longer available at that destination.');
 if(g.settlements.some(home=>stages(home).some(p=>p.targetId===dest.id&&!['return','debrief'].includes(p.phase))))return fail('A party already has this destination.');
 if(order.reserve!=null&&(!Number.isSafeInteger(order.reserve)||order.reserve<0||order.reserve>1000))return fail('Choose a valid guard reserve.');
 const leading=order.lead===true;
 if(leading&&(!free(chief)||chief.settlementId!==s.id||distance(chief,s)>(s.radius||100)+120))
  return fail('Wait for the governor to be free and at home.');
 const x=levy(g,s,order.includeAllies,order.reserve,leading);
 if(leading&&x.local.guardsHome-(guarded(chief)?1:0)<x.local.reserve)
  return fail('The governor is needed for home defense.');
 if(order.includeAllies&&!x.regionalAvailable)return fail('The regional charter is no longer active. Choose local residents.');
 const count=order.memberIds?.length??order.count??Math.min(4,x.available);
 if(!Number.isInteger(count)||count<1||count>x.available)return fail('Choose from 1 to '+x.available+' available residents while keeping the home reserve.');
 const captain=order.captainId==null||order.captainId===''?null:x.candidates.find(a=>String(a.id)===String(order.captainId));
 if(order.captainId!=null&&order.captainId!==''&&!captain)return fail('The selected captain is unavailable.');
 let members;
 if(order.memberIds!=null) {
  if(!Array.isArray(order.memberIds))return fail('Choose available party members.');
  members=order.memberIds.map(id=>x.candidates.find(a=>String(a.id)===String(id)));
  if(members.some(a=>!a)||new Set(members).size!==members.length||captain&&!members.includes(captain))return fail('Select distinct available residents, including the captain.');
 } else {
  const ranked=captain?[captain,...x.candidates.filter(a=>a!==captain)]:x.candidates;
  const allocation=new Map(x.lists.map(l=>[l.home.id,{spare:l.x.spare,limit:l.limit}]));
  members=ranked.filter(a=>{
   const budget=allocation.get(a.settlementId);
   if(!budget||budget.limit<=0||guarded(a)&&budget.spare<=0)return false;
   budget.limit--;if(guarded(a))budget.spare--;return true;
  }).slice(0,count);
 }
 if(members.length!==count)return fail('The selected party would leave too few guards.');
 if(captain&&!members.includes(captain))return fail('The selected captain is needed for home defense.');
 for(const l of x.lists){
  const selected=members.filter(a=>a.settlementId===l.home.id);
  if(selected.length>l.limit||selected.filter(guarded).length>l.x.spare)return fail(l.home.name+' must keep its home reserve.');
 }
 if(leading)members.unshift(chief);
 const maxAway=order.maxAway??Math.min(900,120+Math.round((dest.dist||650)/10));
 const readiness=order.readiness??.25;
 if(!Number.isFinite(maxAway)||maxAway<30||maxAway>3600||!Number.isFinite(readiness)||readiness<0||readiness>1)
  return fail('Choose 30–3,600 seconds away and a readiness between 0 and 1.');
 const packs=new Map();
 for(const l of x.lists){
  const group=members.filter(a=>a.settlementId===l.home.id);if(!group.length)continue;
  const floor=order.delegated?Math.max(l.home.stockpile?.food||0,(l.home.population||0)*Math.max(2,l.home.realmReserve||0),l.home.tradeGoals?.food||0):(l.home.population||0)*.5;
  const rations=Math.min(group.length*Math.ceil(maxAway/90),Math.max(0,Math.floor(l.home.food-floor)));
  if(rations<group.length)return fail(l.home.name+' needs one travel ration per member above its food reserve.');
  group.forEach((a,i)=>packs.set(a.id,Math.floor(rations/group.length)+(i<rations%group.length?1:0)));
 }
 const lead=leading?chief:captain||members[0],id='frontier-party-'+g.nextId++;
 const p={id,kind:order.kind,targetId:dest.id,label:rules[order.kind].label+' · '+dest.label,phase:'rally',since:g.time,
  members:members.map(a=>a.id),captain:lead.id,captainName:label(lead),governor:chief.id,created:g.time,
  led:leading,delegated:!!order.delegated,lieutenant:leading?(captain||members[1]).id:null,
  maxAway,readiness,post:point(orderPost(s)),worked:0,regional:members.some(a=>a.settlementId!==s.id),
  musterLimit:Math.max(45,...members.map(a=>distance(a,s)/25+30))};
 const landmarkTarget=landmark(s,p);
 if(landmarkTarget&&!landmarkTarget.charted)Object.assign(landmarkTarget,g.findOpen(landmarkTarget.x,landmarkTarget.y,12));
 if(order.reserve!=null)s.frontierGuardReserve=order.reserve;
 (s.frontierParties??=[]).push(p);
 members.forEach((a,slot)=>{
  const home=g.settlement(a.settlementId),rations=packs.get(a.id);
  home.food-=rations;home._jobsAt=home._staffAt=home._garrisonAt=0;
  a.kingdomMission={kind:'frontier-party',sourceId:home.id,commandId:s.id,id,slot,oldJob:a.job,rations,leader:leading&&a===chief};
  a.job='party';reset(g,a);
 });
 reset(g,chief);s._jobsAt=s._staffAt=s._garrisonAt=0;
 return {...ok('The governor is walking to the order post.'),id};
}
function change(p,phase,g) {p.phase=phase;p.since=g.time;}
function actorList(g,p) {return p.members.map(id=>g.apesById.get(id)).filter(a=>alive(a)&&owns(a,p));}
function returnOrder(g,p,reason) {
 if(p.phase==='return'||p.phase==='debrief')return;
 p.reason=reason;change(p,'return',g);delete p.waypoint;
 for(const a of actorList(g,p)){a.kingdomMission.returning=true;reset(g,a);}
}
function recall(g,s,id) {
 const p=stages(s).find(m=>m.id===id);
 if(!p)return fail('That party has already returned.');
 returnOrder(g,p,'Recalled by the governor');return ok('The party is returning home.');
}
function release(g,a) {
 const m=partyDuty(a);if(!m)return;
 if(a.job==='party')a.job=m.oldJob||'guardian';
 const home=g.settlement(m.sourceId);if(home)home._jobsAt=home._staffAt=home._garrisonAt=0;
 delete a.kingdomMission;delete a.frontierGesture;reset(g,a);
}
function gesture(g,a,t,kind) {
 if(!alive(a)||!t)return;
 const angle=Math.atan2(t.y-a.y,t.x-a.x);
 a.dir=angle;a.frontierGesture={kind,from:g.time,until:g.time+1.1,angle};a.moving=false;
}
function landmark(s,p){return s.frontierSurveyPoints?.find(t=>t.id===p.targetId);}
function destination(g,s,p){return landmark(s,p)||g.world.sites.get(p.targetId);}
function workObject(g,t,p,a) {
 if(p.objectId!=null)return g.world.objects.get(p.objectId);
 const object=(t.objects||[]).map(id=>g.world.objects.get(id)).filter(o=>alive(o)&&!o.civilian&&o.combatTarget!==false&&
  (o.type===rules[p.kind].object||p.kind==='raid-signal'&&o.type==='alarm')&&
  (p.kind!=='raid-rescue'||!t.prison||g.prisons.unlocked(o))).sort((x,y)=>distance(a,x)-distance(a,y))[0];
 if(object)p.objectId=object.id;
 return object;
}
function goal(g,s,p,a) {
 if(ordered(p)||p.phase==='return'||p.phase==='debrief')return ordered(p)?p.post:g.settlement(a.kingdomMission.sourceId)||s;
 const t=destination(g,s,p);if(!t)return s;
 const o=p.objectId&&g.world.objects.get(p.objectId);
 if(o&&alive(o))return g.navigation.approachTarget(a,o,18);
 return p.waypoint||t;
}
function progress(g,s,p,actors,dt) {
 const lead=actors.find(a=>a.id===p.captain)||actors[0],t=destination(g,s,p);
 if(!t){returnOrder(g,p,'Destination lost');return;}
 if(!actors.some(a=>a.id===p.captain)){p.captain=lead.id;p.captainName=label(lead);}
 if(!landmark(s,p)&&distance(lead,t)<1000){
  g._regionalSites?.add(t);g.rescueFocus?.push({x:lead.x,y:lead.y,hp:1,until:g.time+1.5});
 }
 const o=rules[p.kind].object&&distance(lead,t)<(t.radius||100)+450?workObject(g,t,p,lead):null;
 if(o?.dead||o&&o.hp<=0){returnOrder(g,p,'Objective was cleared before the party finished');return;}
 const target=goal(g,s,p,lead),key=p.id+'/out';
 const leg=g.navigation.strategicTarget(lead,target,10,'ape');
 g.world.requestCorridor?.(lead,leg,{id:key});g.navigation.setCohortRoute(key,lead,leg,10,5);
 if(p.waypoint&&distance(lead,p.waypoint)<65){
  delete p.waypoint;p.departed+=Math.min(p.maxAway*.15,18);p.campVisited=true;return;
 }
 if(p.waypoint)return;
 const here=actors.filter(a=>o?g.objectDistance(a,o)<46:distance(a,t)<70);
 if(!here.length){
  if(p.phase==='work')change(p,'travel',g);
  if(!p.lastPosition||distance(lead,p.lastPosition)>30){p.lastPosition=point(lead);p.progressAt=g.time;}
  else if(g.time-(p.progressAt??g.time)>60)returnOrder(g,p,'Route blocked');
  return;
 }
 if(rules[p.kind].object&&!o){returnOrder(g,p,'The objective is no longer available');return;}
 if(p.phase!=='work')change(p,'work',g);
 p.worked+=Math.min(dt,1.5)*Math.min(2,1+(here.length-1)*.2);
 if(p.worked<rules[p.kind].work)return;
 if(o) {
  if(p.kind==='raid-supplies'){
   if(t.frontierDepotLooted){returnOrder(g,p,'The depot was already emptied');return;}
   t.frontierDepotLooted=true;
   for(const a of here)a.kingdomMission.cargo={food:5,wood:2};
   window.ATSFrontierWar?.disrupt?.(g,t,'depot');
  }else{
   const worker=here[0],oldCount=t.count||0;
   g.animateAttack?.(worker,o,'overhead');
   // Normal damage honors prison locks, finite captives, military capacity and site-clear events.
   g.damageObject(o,Math.max(12,here.length*10),worker);
   if(!o.dead&&o.hp>0)return;
   if(p.kind==='raid-signal')window.ATSFrontierWar?.disrupt?.(g,t,'signal');
   if(p.kind==='raid-rescue')p.freed=Math.max(0,oldCount-(t.count||0));
  }
 }else if(p.kind==='recon'){
  t.charted=true;g.world.reveal(t.x,t.y,300);
 }else if(p.kind==='survey'){
  t.surveyed=true;t.material=window.ATSRegalia?.survey(g.world,t.x,t.y)?.material||'resin';
  for(const a of here)a.kingdomMission.cargo={material:t.material,units:1};
 }else{t.camp=true;g.world.reveal(t.x,t.y,360);}
 p.earned=true;returnOrder(g,p,'Objective complete');
}
function deposit(g,s,a,p){
 const rations=a.kingdomMission.rations||0;
 if(rations){s.food=Math.min(g.colonies.foodCapacity(s),s.food+rations);a.kingdomMission.rations=0;}
 const cargo=a.kingdomMission.cargo;if(!cargo)return;
 delete a.kingdomMission.cargo;
 const food=Math.max(0,Math.min(cargo.food||0,g.colonies.foodCapacity(s)-s.food));
 const wood=Math.max(0,Math.min(cargo.wood||0,g.colonies.woodCapacity(s)-s.wood));
 s.food+=food;s.wood+=wood;p.food=(p.food||0)+food;p.wood=(p.wood||0)+wood;
 if(cargo.material) {
  s.forge??={stock:{iron:0,resin:0,crystal:0},harvest:0,progress:0,order:null,policy:'',scope:'all',status:''};
  s.forge.stock[cargo.material]=(s.forge.stock[cargo.material]||0)+cargo.units;
  p.material=cargo.material;p.units=(p.units||0)+cargo.units;
 }
}
function finish(g,s,p){
 const count=p.returned||0,reward=[p.food&&p.food+' food',p.wood&&p.wood+' timber',p.units&&p.units+' '+p.material,
  p.freed&&p.freed+' freed'].filter(Boolean).join(', ');
 const reason=(p.reason||'Party returned')+' · '+count+'/'+p.members.length+' returned'+(reward?' · '+reward:'');
 if(p.led&&p.earned&&count>0){
  const leader=g.apesById.get(p.governor);
  if(alive(leader))leader.ledVictories=(leader.ledVictories||0)+1;
 }
 const history=s.frontierPartyHistory??=[];history.unshift({label:p.label,reason,time:g.time,captain:p.captainName,led:p.led,delegated:p.delegated});history.length=Math.min(history.length,6);
 s.frontierParties=stages(s).filter(m=>m!==p);s._jobsAt=s._staffAt=s._garrisonAt=0;
}
function tick(g,s) {
 const chief=g.apesById.get(s.governorId),warning=alarm(g,s);
 if(warning&&!s._frontierSignalAlarm&&alive(chief)&&!chief.kingdomMission&&!chief.armyOrder&&!chief.divisionId)
  gesture(g,chief,s.frontierAlarm||s.regionalAlarm||orderPost(s),'signal');
 s._frontierSignalAlarm=!!warning;
 for(const p of stages(s).slice()){
  for(const id of p.members){
   const a=g.apesById.get(id);
   if(a&&owns(a,p)&&(!alive(a)||a.settlementId!==a.kingdomMission.sourceId||a.armyOrder||a.divisionId||a.state!=='settled'))release(g,a);
  }
  const actors=actorList(g,p);
  if(p.phase==='debrief'){if(warning||g.time-p.since>=1.5)finish(g,s,p);continue;}
  if(!actors.length){p.reason??='No party members available';finish(g,s,p);continue;}
  const elapsed=g.time-p.since,dt=Math.max(0,g.time-(p.lastTick??g.time));p.lastTick=g.time;
  const homes=new Map();
  for(const a of actors)if(!homes.has(a.kingdomMission.sourceId))homes.set(a.kingdomMission.sourceId,g.settlement(a.kingdomMission.sourceId));
  if(warning||p.regional&&Array.from(homes.values()).some(home=>home&&alarm(g,home)))returnOrder(g,p,'Home village alarm');
  if(p.regional&&p.phase!=='return'&&Array.from(homes.values()).some(home=>!window.ATSRegions?.members(g,s)?.includes(home)))
   returnOrder(g,p,'Regional charter changed');
  if(ordered(p)&&(!alive(chief)||chief.id!==p.governor||chief.kingdomMission&&!(p.led&&owns(chief,p))||chief.armyOrder||chief.divisionId))returnOrder(g,p,'Governor unavailable');
  if(p.led&&(!alive(chief)||chief.id!==p.governor||!owns(chief,p)))returnOrder(g,p,'Governor unavailable');
  if(p.delegated&&p.led&&chief?.hp<chief?.maxHp*.42)returnOrder(g,p,'Wounded governor');
  if(!ordered(p)&&p.phase!=='return'){
   if(g.time>=(p.nextMeal??Infinity)){
    p.nextMeal=g.time+90;
    if(!actors.some(a=>a.kingdomMission.rations>0))returnOrder(g,p,'Travel rations exhausted');
    else for(const a of actors)a.kingdomMission.rations=Math.max(0,(a.kingdomMission.rations||0)-1);
   }
   if(g.time-p.departed>=p.maxAway)returnOrder(g,p,'Time away reached');
   const readiness=actors.reduce((v,a)=>v+Math.max(0,Math.min(1,a.hp/(a.maxHp||a.hp))),0)/p.members.length;
   if(readiness<=p.readiness)returnOrder(g,p,'Party readiness fell');
  }
  const lead=actors.find(a=>a.id===p.captain)||actors[0];
  if(p.phase==='rally'){
   const joining=p.regional&&actors.find(a=>distance(a,p.post)>95);
   if(joining){
    for(const id of homes.keys()){
     const first=actors.find(a=>a.kingdomMission.sourceId===id&&distance(a,p.post)>95);
     if(!first)continue;
     const key=p.id+'/muster/'+id,leg=g.navigation.strategicTarget(first,p.post,10,'ape');
     g.world.requestCorridor?.(first,leg,{id:key});g.navigation.setCohortRoute(key,first,leg,10,5);
    }
    if(elapsed>p.musterLimit)returnOrder(g,p,'Regional muster route blocked');
   }else if(distance(chief,p.post)<30||elapsed>=2.2){gesture(g,chief,destination(g,s,p)||lead,'signal');change(p,'signal',g);}
  }else if(p.phase==='signal'){
   if(elapsed>=.5){gesture(g,actors.find(a=>a.id===p.lieutenant)||lead,chief,'ack');change(p,'ack',g);}
  }else if(p.phase==='ack'){
   if(elapsed>=.35){
    change(p,'travel',g);p.departed=g.time;p.nextMeal=g.time+90;
    const dest=destination(g,s,p);
    // A nearby camp can resupply a passing party once; never divert it on a long detour.
    const camp=dest&&surveyPoints(s).find(c=>c.camp&&c.id!==p.targetId&&distance(c,dest)<distance(s,dest)&&
      distance(s,c)+distance(c,dest)<distance(s,dest)*1.18);
    if(camp)p.waypoint=point(camp);
    for(const a of actors)reset(g,a);
   }
  }else if(p.phase==='return'){
   for(const [id,home] of homes){
    const dest=home||s,group=actors.filter(a=>a.settlementId===id),first=group[0];
    const route=p.id+'/home/'+id,leg=g.navigation.strategicTarget(first,dest,10,'ape');
    g.world.requestCorridor?.(first,leg,{id:route});g.navigation.setCohortRoute(route,first,leg,10,5);
    for(const a of group)if(distance(a,dest)<Math.max(65,(dest.radius||90)*.65)){
     deposit(g,dest,a,p);release(g,a);p.returned=(p.returned||0)+1;
    }
   }
   if(!actorList(g,p).length){change(p,'debrief',g);if(!warning&&alive(chief)&&!chief.kingdomMission)gesture(g,chief,lead,'ack');}
  }else progress(g,s,p,actors,dt);
 }
}
const K=ATSKingdom.prototype,oldTick=K.tick,oldTravel=K.travelTarget;
K.tick=function(s){const result=oldTick.call(this,s);if(s.governorId!=null||s.frontierParties?.length)tick(this.game,s);return result;};
K.travelTarget=function(a){
 const m=partyDuty(a);if(!m)return oldTravel.call(this,a);
 const g=this.game,s=g.settlement(m.commandId??m.sourceId),p=s&&stages(s).find(item=>item.id===m.id);
 if(!p){release(g,a);return null;}
 a.navCohort=p.id+(p.phase==='return'?'/home/'+m.sourceId:p.phase==='rally'&&p.regional?'/muster/'+m.sourceId:'/out');
 const target=goal(g,s,p,a),angle=m.slot*2.39996323,spread=p.phase==='work'?3:p.led&&m.slot===0?0:Math.min(ordered(p)?56:40,10+Math.sqrt(m.slot)*5);
 return routePoint(g,a,{x:target.x+Math.cos(angle)*spread,y:target.y+Math.sin(angle)*spread},6,phaseNames[p.phase]);
};
const C=ATSSettlements.prototype,oldActivity=C.activityTarget;
C.activityTarget=function(a,s){
 const g=this.game;
 if(a.kingdomMission||a.id!==s.governorId||a.armyOrder||a.divisionId||a.state!=='settled')return oldActivity.call(this,a,s);
 const p=briefing(s);
 if(p){
  if(p.phase==='rally')return routePoint(g,a,p.post,14,'walking to the order post');
  return routePoint(g,a,a,1,'issuing party orders');
 }
 if(alarm(g,s))return oldActivity.call(this,a,s);
 if(stages(s).some(m=>m.phase==='debrief'))return routePoint(g,a,orderPost(s),18,'receiving the returning captain');
 if(a.towerId||a.trainingFacilityId)return oldActivity.call(this,a,s);
 const quarter=Math.floor(g.time/12)%3,zone=quarter===0?'work':quarter===1?'food':'communal';
 return routePoint(g,a,this.zone(s,zone)||s,14,['inspecting the workshop','checking village stores','meeting residents'][quarter],.62);
};
const A=ATSApeTactics.prototype,oldCombat=A.combat;
A.combat=function(a,dt,s){
 const m=partyDuty(a);
 if(m){
  if(m.returning)return false;
  const g=this.g,seat=m.commandId!=null?g.settlement(m.commandId):s,p=seat&&stages(seat).find(r=>r.id===m.id);
  if(p&&ordered(p))return false;
  // Party defenders meet real nearby opponents. The objective is handled by its
  // own action so general target acquisition cannot collect its reward twice.
  if(g.time>=(a._frontierThink||0)&&g.performance.think('ape')){
   a._frontierThink=g.time+.45;
   const h=g.humanGrid.nearest(a.x,a.y,115,1,alive)[0],v=g.vehicleGrid.nearest(a.x,a.y,100,1,alive)[0];
   a._frontierEnemy=h?{id:h.id,kind:'human'}:v?{id:v.id,kind:'vehicle'}:null;
  }
  const t=this.resolve(a._frontierEnemy);if(!alive(t)||distance(a,t)>150)return false;
  if(!g.siege.attack(a,t,a._frontierEnemy.kind,dt)){const pt=g.navigation.approachTarget(a,t,25);g.move(a,pt.x-a.x,pt.y-a.y,a.speed,dt);}
  return true;
 }
 // Ordinary peaceful garrison patrols must yield to the governor's inspection or briefing.
 if(s&&a.id===s.governorId&&!a.kingdomMission&&!a.armyOrder&&!a.divisionId&&!alarm(this.g,s)&&
   (briefing(s)||!a.towerId&&!a.trainingFacilityId))return false;
 return oldCombat.call(this,a,dt,s);
};
if(window.ATSRenderer){
 const R=ATSRenderer.prototype,ground=R.drawSettlementGround;
 R.drawSettlementGround=function(g,view){
  if(ground)ground.call(this,g,view);
  const c=this.ctx,z=this.camera.zoom;
  for(const s of g.settlements)for(const t of s.frontierSurveyPoints||[]){
   if(!t.camp||distance(t,g.king)>view+100)continue;
   const p=this.project(t.x,t.y);if(!this.visible(p,50*z))continue;
   c.save();c.translate(p.x,p.y);c.scale(z,z);c.fillStyle='#342c22';c.fillRect(-15,-2,30,4);
   c.fillStyle='#65835c';c.beginPath();c.moveTo(-21,1);c.lineTo(-3,-24);c.lineTo(19,1);c.closePath();c.fill();
   c.fillStyle='#283e35';c.beginPath();c.moveTo(-9,1);c.lineTo(-3,-13);c.lineTo(4,1);c.fill();
   c.fillStyle='#ab8050';c.fillRect(12,-31,2,31);c.fillStyle='#efbb56';c.beginPath();c.moveTo(14,-30);c.lineTo(29,-25);c.lineTo(14,-21);c.fill();c.restore();
  }
 };
}
window.ATSFrontierGovernance={options,send,recall,setReserve,tick,levy,targets,alarm};
})();
