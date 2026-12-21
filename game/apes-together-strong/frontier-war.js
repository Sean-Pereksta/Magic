/* Human banners travel with the city's existing people. Campaign state lives
   on the saved city and village; individual combat and collisions stay native. */
(() => {
 'use strict';
 const DAY=180, posts=['crossing','festival standard','charter stone'];
 const hold=[25,35,45], windows=[75,90,105];
 const policies={balanced:['gate','reserve','shelter','gate','reserve','gate'],
  shelter:['shelter','gate','reserve','shelter','gate','reserve'],
  reserve:['reserve','gate','shelter','reserve','gate','reserve']};
 const alive=a=>a&&a.hp>0&&!a.dead, dist=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
 const point=a=>({x:a.x,y:a.y}), result=(ok,reason)=>({ok,reason});
 const home=(g,id)=>g.settlement(id), roster=(g,s)=>g.settlementMembers.get(s.id)||[];
 const cityList=g=>{
  if(g._frontierWarCities?.map!==g.world.sites||g._frontierWarCities.size!==g.world.sites.size)
   g._frontierWarCities={map:g.world.sites,size:g.world.sites.size,list:[...g.world.sites.values()].filter(s=>s.city)};
  return g._frontierWarCities.list;
 };
 const cityPost=(city,id)=>city.districts?.find(d=>d.id===id)||city.districts?.[0]||city;
 const communal=(g,s)=>g.colonies.zone?.(s,'communal')||s;
 function objective(g,s,chapter,from){
  const gates=s.entrances||[];
  if(chapter===0&&gates.length)return point(gates.reduce((a,b)=>dist(a,from)<dist(b,from)?a:b));
  if(chapter===2){
   const hall=[...(s.facilities||[]),...(s.structures||[])].find(a=>a.kind==='governmentHall'&&Number.isFinite(a.x)&&!a.dead);
   if(hall)return point(g.findOpen(hall.x,hall.y+48,12));
  }
  return point(chapter?communal(g,s):g.findOpen(s.x+(s.radius||90)*.8,s.y,12));
 }
 function tell(g,s,message){
  g.kingdom.event(s,'frontier-campaign',message,'gold',0);
  g.notify(message,'gold','villageAttack');
 }
 function guard(h,city){return alive(h)&&h.siteId===city.id&&!h.operationId&&!h.raidTarget&&!h.responseAllocated&&!h.prisonGuard&&!h.prisonResponse&&!h.engineerJob&&!h.onWallId}
 function districtDown(g,city,field){
  if(window.ATSHumanFronts&&(field==="signal"||field==="depot"))return !window.ATSHumanFronts.online(g,city,field==="signal"?"radio":field);
  if(city.frontierDisrupted?.[field]||(field==='signal'&&city.radioDown)||(field==='depot'&&city.depotDown))return true;
  const type=field==='signal'?'radio':field==='gate'?'gate':'depot';
  const objects=(city.objects||[]).map(id=>g.world.objects.get(id)).filter(o=>o?.type===type);
  return objects.length>0&&objects.every(o=>o.dead||o.hp<=0);
 }
 function disrupt(g,city,kind){
  if(!city?.city||!['signal','depot'].includes(kind))return false;
  (city.frontierDisrupted||={})[kind]=true;
  const c=city.frontierCampaign;
  if(kind==='signal'&&c?.phase==='warning')c.due=Math.max(c.due,c.started+DAY);
  return true;
 }
 function detach(g,h){
  const q=g.forces.squads.get(h.squadId);
  if(q){
   q.members=q.members.filter(id=>id!==h.id);
   if(q.leaderId===h.id)q.leaderId=q.members[0]||null;
   if(!q.members.length){
    g.forces.squads.delete(q.id);
    const platoon=g.forces.platoons.get(q.platoonId);
    if(platoon){platoon.squads=platoon.squads.filter(id=>id!==q.id);if(!platoon.squads.length)g.forces.platoons.delete(platoon.id)}
   }
  }
  delete h.squadId;delete h.platoonId;delete h.navCohort;
 }
 function start(g,city,s){
  const linked=window.ATSRegions?.capital(g,s);
  const seat=linked!==s&&linked&&window.ATSRegions.members(g,linked).includes(s)?linked.id:null;
  const c=city.frontierCampaign={id:'banner-'+g.nextId++,cityId:city.id,target:s.id,seat,chapter:0,
   chapters:Math.max(1,Math.min(3,(city.tier||3)-2)),phase:'warning',started:g.time,
   due:g.time+(districtDown(g,city,'signal')?DAY:DAY/2),members:[],held:0,losses:[],meter:0,
   banner:city.frontierBanner||city.name+' colors',objective:objective(g,s,0,city)};
  c.plan=window.ATSHumanFronts?.plan(g,city,s,guard);
  const ally=g.world.sites.get(c.plan?.partnerId);
  tell(g,s,city.name+' is raising its '+c.banner+' banner against '+s.name+'.'+(ally?' '+c.plan.label+' with '+ally.name+'.':''));
  return c;
 }
 function musterGroup(g,city,c,limit,plaza){
  // A banner draws real guards, leaving a home watch. Even previously sleeping
  // guards must fit both the active actor and response-weight ceilings.
  const api=window.ATSHumanFronts;
  const pool=g.humans.filter(h=>guard(h,city));
  const sleepers=city.sleepingHumans||[],asleep=sleepers.filter(h=>guard(h,city));
  const reserve=Math.max(0,pool.length+asleep.length-2);
  const count=Math.min(limit,reserve,api?api.provisions(g,city).amount:Infinity);
  if(count<2)return false;
  let room=g.activeHumanCapacity()-g.humans.length-g.vehicles.reduce((n,v)=>n+(v.troops||0),0);
  let weight=g.responseBudget-g.forceWeight();
  const waking=[];
  for(const h of asleep){
   if(pool.length>=count||room<=0)break;
   const cost=g.humanWeight(h.role);if(cost>weight)continue;
   pool.push(h);waking.push(h);room--;weight-=cost;
  }
  const selected=pool.slice(0,count);
  if(selected.length<2||api&&!api.pay(g,city,selected.length))return false;
  for(const h of waking){sleepers.splice(sleepers.indexOf(h),1);g.humans.push(h);g.humansById.set(h.id,h)}
  for(const h of selected){
   c.members.push(h.id);
   detach(g,h);h.operationId=c.id;h.frontierBanner=c.id;h.returningToPost=false;h.reported=true;
   h.searchTime=60;h.state='search';h.lastX=plaza.x;h.lastY=plaza.y;h.targetId=null;
  }
  for(let i=0;i<selected.length;i+=4){
   const squad=g.forces.createSquad(selected.slice(i,i+4),plaza,{order:'Search',siteId:city.id,operationId:c.id});
   squad.leaderId||=squad.members[0];
  }
  return true;
 }
 function muster(g,city,c){
  const api=window.ATSHumanFronts;
  const works=(city.objects||[]).some(id=>{const o=g.world.objects.get(id);return o?.type==='barracks'&&alive(o)});
  const limit=(districtDown(g,city,'depot')?3:6)+(works?2:0)+c.chapter;
  const population=home(g,c.target)?.population||0;
  const extra=api&&works&&api.online(g,city,'generator')&&!districtDown(g,city,'depot')?Math.min(6,Math.floor(population/100)*2):0;
  if(!musterGroup(g,city,c,Math.min(16,limit+extra),cityPost(city,'plaza')))return false;
  c.phase='assembly';c.started=g.time;c.due=g.time+30;
  const partner=g.world.sites.get(c.plan?.partnerId);
  if(partner){
   if(api?.linked(g,city,partner)&&musterGroup(g,partner,c,Math.min(10,3+Math.floor(population/45)),partner)){
    c.plan.sent=true;
   }else c.plan.recalled=true;
  }
  return true;
 }
 function release(g,h,city){
  detach(g,h);delete h.operationId;delete h.frontierBanner;delete h.squadOperationId;h.raidTarget=null;
  h.state='patrol';h.reported=false;h.targetId=null;h.searchTime=0;h.returningToPost=true;
  const post=h.cityPost||cityPost(city,'plaza');
  h.lastX=post.x;h.lastY=post.y;
 }
 function command(g,c,members,destination){
  const leaders=new Map();
  for(const h of members){if(!leaders.has(h.squadId))leaders.set(h.squadId,h)}
  let offset=0;
  for(const [id,leader] of leaders){
   const q=g.forces.squads.get(id);if(!q)continue;
   const goal=g.findOpen(destination.x+(offset++%2?16:-16),destination.y,11);
   const leg=g.navigation.strategicTarget(leader,goal,10,'human');
   g.world.requestCorridor?.(leader,leg,{id:c.id+'/'+id,profile:'human',radius:10});
   g.navigation.setCohortRoute(id,leader,leg,10,4);
   // Contact reports can move the firing target independently of the
   // march. Preserve this leg for the next short advance between shots.
   q.objective=point(leg);
   q._marchLeg=c.phase==='march'?q.objective:null;
   if(!['Fallback','Regroup'].includes(q.order))q.order='Search';
   for(const actorId of q.members){
    const h=g.humansById.get(actorId);
    if(!alive(h)||h.frontierBanner!==c.id)continue;
    h.squadObjective=point(leg);h.squadOrder=q.order;h.navCohort=id;
    if(h.state==='combat'&&h.targetId&&g.time-(h.lastSeenAt||0)<4)continue;
    h.state='search';h.searchTime=60;h.lastX=leg.x;h.lastY=leg.y;
   }
  }
 }
 function returnToPost(g,city,c,members){
  if(!members.length)return;
  const gate=cityPost(city,'gate');
  const returning=[];
  for(const h of members){
   // A blocked return must not tie up a campaign forever. Release the real
   // actor at its current position to resume the usual home patrol behavior.
   if(dist(h,gate)<95||g.time>(c.returnBy||Infinity))release(g,h,city);
   else returning.push(h);
  }
  if(returning.length)command(g,c,returning,gate);
 }
 function supportOrders(g,city,c,ally,group){
  if(!group.length)return;
  const p=c.plan;
  if(!window.ATSHumanFronts?.linked(g,city,ally)&&!p.recalled){
   p.recalled=true;
   const village=home(g,c.target);
   if(village)tell(g,village,'The allied banner has lost contact and turned back.');
  }
  if(p.recalled){returnToPost(g,ally,c,group);return}
  if(c.phase==='assembly'){command(g,c,group,ally);return}
  if(!p.joined){
   if(group.some(h=>dist(h,p.via)<=93))p.arrived??=g.time;
   if(c.phase==='contest'||(p.arrived!=null&&g.time>=p.arrived+(p.route?18:3))||g.time>=c.started+120)p.joined=true;
  }
  command(g,c,group,p.joined?c.objective:p.via);
 }
 function setReturn(g,city,c,s,held,reason){
  if(held)c.held++;
  else{
   c.losses.push(c.chapter);
   const claims=s.frontierClaims||=[];
   if(!claims.some(q=>q.siteId===city.id&&q.chapter===c.chapter))claims.push({siteId:city.id,chapter:c.chapter,objective:posts[c.chapter],...point(c.objective)});
  }
  c.phase='return';c.started=g.time;c.due=null;c.returnBy=g.time+DAY*3;
  if(s.frontierAlarm?.siteId===city.id)delete s.frontierAlarm;
  delete s.frontierAidRequested;
  tell(g,s,reason+' The surviving '+city.name+' banner is returning.');
 }
 function finish(g,city,c,s,reason){
  city.frontierHistory={id:c.id,ended:g.time,reason,held:c.held,chapters:c.chapter+1};
  city.frontierNextWar=g.time+DAY*2;delete city.frontierCampaign;
  if(s?.frontierAlarm?.siteId===city.id)delete s.frontierAlarm;
  if(s){delete s.frontierAidRequested;tell(g,s,reason)}
 }
 function campaignTick(g,city,c){
  const s=home(g,c.target);
  const members=c.members.map(id=>g.humansById.get(id)).filter(h=>alive(h)&&h.frontierBanner===c.id);
  if(!s||!s.population||city.cleared||window.ATSHumanFronts?.online(g,city,'commandHouse')===false||districtDown(g,city,'gate')&&['warning','interlude','assembly'].includes(c.phase)){
   if(!members.length){finish(g,city,c,s,'The campaign has ended.');return}
   c.phase='return';c.endEarly=true;c.returnBy??=g.time+DAY*3;
  }
  if(c.phase==='warning'||c.phase==='interlude'){
   if(c.phase==='warning'&&districtDown(g,city,'signal'))c.due=Math.max(c.due,c.started+DAY);
   if(g.time<c.due)return;
   if(!muster(g,city,c)){
    finish(g,city,c,s,city.name+' cannot assemble another banner.');return;
   }
   return;
  }
  const partner=g.world.sites.get(c.plan?.partnerId);
  const support=partner?members.filter(h=>h.siteId===partner.id):[];
  const main=support.length?members.filter(h=>h.siteId!==partner.id):members;
  if(c.phase==='return'){
   c.returnBy??=g.time+DAY*3;
   returnToPost(g,city,c,main);
   if(partner)returnToPost(g,partner,c,support);
   if(members.some(h=>h.frontierBanner===c.id))return;
   if(c.endEarly||districtDown(g,city,'gate')||c.held>=2||c.chapter+1>=c.chapters){
    finish(g,city,c,s,c.endEarly?'The city has withdrawn.':c.held>c.losses.length?'The kingdom held against '+city.name+'.':c.held===c.losses.length?'The campaign ended with a disputed frontier.':city.name+' claimed the frontier objective.');return;
   }
   if(c.chapter===0&&c.losses.includes(0)&&home(g,c.seat)?.population>0)c.target=c.seat;
   c.chapter++;c.members=[];c.meter=0;c.phase='interlude';c.started=g.time;c.due=g.time+DAY;
   delete c.returnBy;
   c.objective=objective(g,home(g,c.target),c.chapter,city);
   c.plan=window.ATSHumanFronts?.plan(g,city,home(g,c.target),guard);
   tell(g,home(g,c.target),'Next banner objective: '+posts[c.chapter]+' at '+home(g,c.target).name+'.');return;
  }
  if(partner)supportOrders(g,city,c,partner,support);
  if(!main.length&&(!support.length||c.plan?.recalled)){setReturn(g,city,c,s,true,'The banner broke.');return}
  if(c.phase==='assembly'){
   const plaza=cityPost(city,'plaza');command(g,c,main,plaza);
   if(g.time>=c.due&&main.some(h=>dist(h,plaza)<115)){
    c.phase='march';c.started=g.time;c.due=g.time+Math.max(DAY*2,dist(city,s)/13);
    tell(g,s,c.banner+' is marching to the '+posts[c.chapter]+' at '+s.name+'.');
   }else if(g.time>c.due+90)setReturn(g,city,c,s,true,'The muster dispersed.');
   return;
  }
  command(g,c,main,c.objective);
  const nearby=(c.plan?.recalled?main:members).filter(h=>dist(h,c.objective)<430);
  if(nearby.length){
   const first=!(s.frontierAlarm?.until>g.time);
   s.frontierAlarm={siteId:city.id,campaign:c.id,until:g.time+5,...point(c.objective),weight:nearby.length};
   if(first)for(const a of roster(g,s))if(a.state==='young'||a.job==='caretaker'||a.job==='cook'){
    delete a._activityTarget;a._activityAt=0;
   }
  }
  const enemies=nearby.filter(h=>dist(h,c.objective)<=92).length;
  if(c.phase==='march'){
   if(enemies){c.phase='contest';c.started=g.time;c.sampleAt=g.time;c.due=g.time+windows[c.chapter];
    tell(g,s,'The '+posts[c.chapter]+' at '+s.name+' is contested.')}
   else if(g.time>=c.due)setReturn(g,city,c,s,true,'The banner could not reach its objective.');
   return;
  }
  const valid=a=>alive(a)&&!a.captive&&!['young','free'].includes(a.state);
  const nearbyApes=g.apeGrid.nearest(c.objective.x,c.objective.y,92,20,valid);
  const apes=nearbyApes.length+(alive(g.king)&&dist(g.king,c.objective)<92&&!nearbyApes.includes(g.king)?1:0);
  const elapsed=Math.max(0,Math.min(c.due,g.time)-(c.sampleAt??g.time));c.sampleAt=g.time;
  c.meter=Math.max(0,Math.min(hold[c.chapter],c.meter+elapsed*(enemies>apes?1:enemies<apes?-.5:0)));
  if(c.meter>=hold[c.chapter])setReturn(g,city,c,s,false,'The city raised its colors.');
  else if(g.time>=c.due)setReturn(g,city,c,s,true,'Your village held its colors.');
 }
 function tick(g){
  const cities=cityList(g);
  // One campaign at a time across the kingdom. Its actor count is independent
  // of city count. Other towns wait for their regional launch interval.
  const current=cities.find(s=>s.frontierCampaign);g._frontierBannerCity=current||null;
  if(current){campaignTick(g,current,current.frontierCampaign);return}
  if(g.time<(g._frontierWarScan||0))return;
  g._frontierWarScan=g.time+12;
  const targets=g.settlements.filter(s=>s.population>=20&&(s.governorId!=null||s.population>=40));
  if(!targets.length)return;
  let pick=null,best=Infinity;
  for(const city of cities){
   if(!city.known||!city.spawned||city.cleared||g.time<(city.frontierNextWar||0)||districtDown(g,city,'gate'))continue;
   const api=window.ATSHumanFronts;
   if(api&&(!api.online(g,city,'commandHouse')||api.provisions(g,city).amount<2))continue;
   for(const s of targets){const d=dist(city,s);if(d<best&&d<9000){best=d;pick=[city,s]}}
  }
  if(pick){start(g,...pick);g._frontierBannerCity=pick[0]}
 }
 function active(g,s){
  const city=cityList(g).find(t=>t.frontierCampaign?.target===s.id);
  return city&&{city,c:city.frontierCampaign};
 }
 function fieldRoster(g,s){
  const rows=[];
  for(const v of g.settlements)for(const a of roster(g,v)){
   const m=a.kingdomMission;
   if(alive(a)&&m?.kind==='regional'&&m.targetId===s.id&&!m.returning&&['support','local'].includes(m.role))rows.push(a);
  }
  return rows;
 }
 function policy(g,s,key){
  if(!Object.hasOwn(policies,key))return result(false,'Choose a village defense policy.');
  s.frontierPolicy=key;
  const local=fieldRoster(g,s).filter(a=>a.kingdomMission.role==='local');
  local.forEach((a,i)=>{a.kingdomMission.post=policies[key][i%6];delete a._activityTarget;a._activityAt=0});
  return result(true,'Village defense posts updated.');
 }
 function assignPost(s,index){return (policies[s.frontierPolicy]||policies.balanced)[index%6]}
 function reserve(g,s){return fieldRoster(g,s).filter(a=>a.kingdomMission.role==='local'&&a.kingdomMission.post==='reserve')}
 function reinforce(g,s){
  const alarm=s.frontierAlarm?.until>g.time?s.frontierAlarm:s.regionalAlarm;
  const party=reserve(g,s).slice(1,3);
  if(!alarm||!(alarm.until>g.time)||!party.length)return result(false,'A confirmed threat and two plaza guards are required.');
  for(const a of party){a.kingdomMission.post='reinforce';delete a._activityTarget;a._activityAt=0}
  return result(true,party.length+' plaza guards are moving to the objective.');
 }
 function postGoal(g,s,m){
  if(m.role==='support')return communal(g,s);
  if(m.post==='reserve')return s;
  if(m.post==='shelter')return communal(g,s);
  const alarm=s.frontierAlarm?.until>g.time?s.frontierAlarm:s.regionalAlarm;
  if(m.post==='reinforce')return alarm||s;
  return s.entrances?.length?s.entrances.reduce((a,b)=>dist(a,alarm||s)<dist(b,alarm||s)?a:b):alarm||s;
 }
 function requestAid(g,s){
  const alarm=s.frontierAlarm?.until>g.time?s.frontierAlarm:s.regionalAlarm,seat=window.ATSRegions?.capital(g,s);
  if(!(alarm?.until>g.time)||!seat||!window.ATSRegions.members(g,seat).includes(s))return result(false,'Confirmed danger and an active regional charter are required.');
  s.frontierAidRequested=alarm.until+6;
  for(const member of window.ATSRegions.members(g,seat))member._regionalLevyAt=0;
  g._regionalAt=0;
  return result(true,'The Arch Governor has called eligible neighboring reserves.');
 }
 function reclaimable(g,s,q){
  if(!q||active(g,s)?.c.phase==='contest')return false;
  const nearKing=alive(g.king)&&dist(g.king,q)<92;
  const ape=nearKing||g.apeGrid.nearest(q.x,q.y,92,1,a=>alive(a)&&!a.captive&&!['young','free'].includes(a.state)).length;
  return Boolean(ape&&!g.humanGrid.nearest(q.x,q.y,122,1,alive).length);
 }
 function reclaim(g,s){
  const idx=(s.frontierClaims||[]).findIndex(q=>reclaimable(g,s,q));
  if(idx<0)return result(false,'Bring an ape to a claimed marker and clear nearby human forces.');
  const [q]=s.frontierClaims.splice(idx,1);tell(g,s,'Village colors restored at the '+q.objective+'.');
  return result(true,'Reclaimed the '+q.objective+'.');
 }
 function summary(g,s){
  const found=active(g,s),c=found?.c,defense={gate:0,reserve:0,shelter:0,aid:0,reinforce:0};
  for(const a of fieldRoster(g,s)){const m=a.kingdomMission;defense[m.role==='support'?'aid':m.post||'gate']++}
  const claims=s.frontierClaims||[],alarm=s.frontierAlarm?.until>g.time||s.regionalAlarm?.until>g.time,seat=window.ATSRegions?.capital(g,s);
  return {campaign:c?{city:found.city.name,banner:c.banner,phase:c.phase,chapter:c.chapter+1,chapters:c.chapters,
   objective:posts[c.chapter],target:s.name,active:c.members.filter(id=>alive(g.humansById.get(id))).length,
   progress:c.meter/hold[c.chapter],seconds:c.due==null?null:Math.max(0,Math.ceil(c.due-g.time))}:null,
   defense,claims,policy:s.frontierPolicy||'balanced',policies:Object.keys(policies),
   canReinforce:!!alarm&&defense.reserve>=2,canReclaim:claims.some(q=>reclaimable(g,s,q)),
   canAid:!!alarm&&!!seat&&window.ATSRegions.members(g,seat).includes(s)};
 }
 const update=ATSGame.prototype.update;
 ATSGame.prototype.update=function(dt,...args){
  const out=update.call(this,dt,...args);
  if(!this.ended&&this.time>=(this._frontierWarAt||0)){this._frontierWarAt=this.time+1;tick(this)}
  return out;
 };
 window.ATSFrontierWar={tick,summary,policy,assignPost,postGoal,reinforce,requestAid,reclaim,disrupt};
 const activity=ATSSettlements.prototype.activityTarget;
 ATSSettlements.prototype.activityTarget=function(a,s){
  const g=this.game;
  if(s.frontierAlarm?.until>g.time&&!a.kingdomMission&&!a.armyOrder&&!a.divisionId&&!a.towerId&&
    (a.state==='young'||a.job==='caretaker'||a.job==='cook')){
   const safe=communal(g,s),angle=a.phase||0;
   a.activity=a.state==='young'?'sheltering':'guiding villagers to shelter';
   return {x:safe.x+Math.cos(angle)*18,y:safe.y+Math.sin(angle)*18,speed:(a.speed||90)*.9,activity:a.activity};
  }
  return activity.call(this,a,s);
 };
 if(!window.ATSRenderer)return;
 const layer=ATSRenderer.prototype.drawAtmosphere;
 ATSRenderer.prototype.drawAtmosphere=function(ctx,king,view,g){
  const result=layer.call(this,ctx,king,view,g);
  const city=g._frontierBannerCity,c=city?.frontierCampaign;
  const flag=(p,color,label,scale=1)=>{
   const v=this.project(p.x,p.y);if(!this.visible(v,80))return;
   const x=v.x,y=v.y,z=this.camera.zoom*scale;
   const cc=this.ctx;cc.save();cc.translate(x,y);cc.scale(z,z);cc.strokeStyle='#291f20';cc.lineWidth=3;
   if(!label&&window.ATSCityArt?.cloth){
    window.ATSCityArt.cloth(cc,-9,-14,1.1,color,this.reducedMotion?0:this.time*3);
    cc.restore();return;
   }
   if(window.ATSStandards)ATSStandards.pole(cc,0,0,36,28,16,color,'city',this.reducedMotion?0:this.time*5);
   else{
   cc.beginPath();cc.moveTo(0,0);cc.lineTo(0,-37);cc.stroke();cc.fillStyle=color;
   cc.beginPath();cc.moveTo(0,-37);cc.lineTo(22,-34);cc.lineTo(14,-28);cc.lineTo(0,-26);cc.fill();cc.stroke()}
   if(label){cc.font='bold 10px system-ui';cc.textAlign='center';cc.lineWidth=3;cc.strokeText(label,0,-42);cc.fillStyle='#fff2d4';cc.fillText(label,0,-42)}
   cc.restore();
  };
  if(c){
   const leaders=new Set();
   for(const id of c.members){const h=g.humansById.get(id);if(alive(h)&&h.frontierBanner===c.id&&!leaders.has(h.squadId)){leaders.add(h.squadId);flag(h,h.siteId===city.id?'#b3442d':'#845794','',.88)}}
   if(['march','contest'].includes(c.phase))flag(c.objective,'#daa855',posts[c.chapter]);
  }
  for(const s of g.settlements)if(s.frontierClaims?.length&&dist(s,king)<view+(s.radius||100)+200){
   for(const q of s.frontierClaims)flag(q,'#a76d58','Claimed '+q.objective);
  }
  return result;
 };
})();
