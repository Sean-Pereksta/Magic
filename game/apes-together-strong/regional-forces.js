/* A resident keeps their home while serving. Each village sends one ordinary
 * kingdom mission, so distant travel, saves and player recalls use the same
 * actors and reservations as the rest of the game. */
(()=>{
'use strict';
const K=ATSKingdom.prototype,C=ATSSettlements.prototype,T=ATSApeTactics.prototype;
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y),point=a=>({x:a.x,y:a.y});
const fail=reason=>({ok:false,reason}),ok=reason=>({ok:true,reason});
const free=a=>a?.hp>0&&a.state==='settled'&&!a.armyOrder&&!a.divisionId&&!a.towerId&&!a.kingdomMission&&!a.expeditionCargo&&!a.recoveryRemaining&&!a.captive&&!a.scoutMission&&!a.recallOrder;
const score=a=>(a.job==='guardian'?10:0)+(a.trainingLevel||0)+(a.veteran?3:0)+(a.champion?4:0)+a.hp/Math.max(1,a.maxHp||a.hp);
function contacts(g,s){
 const r=(s.radius||90)+120;
 // A warning, a passing patrol or a distant operation alone is insufficient.
 const people=g.humanGrid.nearest(s.x,s.y,r,32,h=>h.hp>0&&(h.raidTarget===s.id||h.state==='combat'||h.structureTarget));
 const vehicles=g.vehicleGrid.nearest(s.x,s.y,r,8,v=>v.hp>0&&(v.settlementTarget===s.id||v.target?.id===s.id||v.state==='combat'));
 return {targets:people.concat(vehicles),strength:people.length+4*vehicles.length};
}
function rally(g,s,threat){
 const leader=g.apesById.get(s.governorId);
 s._rallySize=0;
 if(!leader||leader.hp<=0||!threat.strength)return;
 const people=(g.settlementMembers.get(s.id)||[]).filter(a=>free(a)&&!a.carrying&&!a.trainingFacilityId&&distance(a,s)<s.radius+170);
 const n=Math.min(24,2+threat.strength*2,Math.ceil(people.length*.45));
 const squad=people.sort((a,b)=>Number(b===leader)-Number(a===leader)||score(b)-score(a)).slice(0,n);
 for(const [i,a] of squad.entries()){
  const enemy=threat.targets[i%threat.targets.length];
  a._villageRally={home:s.id,until:g.time+1.6,id:enemy.id,vehicle:!g.humansById.has(enemy.id)};
  delete a._activityTarget;
 }
 s._rallySize=squad.length;
 if(squad.length){
  s.garrison??={};s.garrison.phase='Governor rally · '+squad.length+' responding';
  g.kingdom.event(s,'governor-defense','Governor rallied '+squad.length+' residents to meet the attack.','green',40);
 }
}
const combat=T.combat;
T.combat=function(a,dt,s){
 // Recall owns movement even if a nearby opponent would normally be pursued.
 if(a.kingdomMission?.kind==='regional'&&a.kingdomMission.returning&&!a.armyOrder&&a.state==='settled')return false;
 const r=a._villageRally,g=this.g;
 if(r&&r.home===s?.id&&s.governorId!=null&&r.until>g.time&&free(a)){
  const t=r.vehicle?g.vehicles.find(v=>v.id===r.id):g.humansById.get(r.id);
  if(t?.hp>0&&distance(t,s)<s.radius+150){
   a.activity='defending '+s.name;
   if(!g.siege.attack(a,t,r.vehicle?'vehicle':'human',dt))g.move(a,t.x-a.x,t.y-a.y,a.speed,dt);
   return true;
  }
 }
 return combat.call(this,a,dt,s);
};
function groups(g,seat){
 return g.settlements.flatMap(s=>(s.kingdomMissions||[]).filter(m=>m.kind==='regional'&&m.seatId===seat.id&&m.status==='traveling'));
}
function actors(g,m){
 return m.members.map(id=>g.apesById.get(id)).filter(a=>a?.hp>0&&a.kingdomMission?.id===m.id);
}
function status(g,seat){
 const active=groups(g,seat),count=active.reduce((n,m)=>n+actors(g,m).length,0),returning=!!active.length&&active.every(m=>m.returning);
 return {count,returning,summary:active.length?(returning?'Returning home':(active[0].defense?'Defending ':'Expedition to ')+active[0].label)+' · '+active.map(m=>(g.settlement(m.sourceId)?.name||'Village')+' '+actors(g,m).length).join(' · '):'No regional forces deployed.'};
}
function turnBack(g,m){
 if(m.returning)return;
 m.returning=true;m.returnAt=g.time;delete m.leg;
 for(const a of actors(g,m)){a.kingdomMission.returning=true;delete a._activityTarget;g.navigation.resetActor?.(a)}
}
function recall(g,seat){
 const active=groups(g,seat);
 if(!active.length)return fail('No regional parties are away.');
 for(const m of active)turnBack(g,m);
 seat.regionalStandDown=g.time+60;
 return ok('All parties ordered home. Automatic dispatch pauses for one minute.');
}
function dispatch(g,seat,target,defense){
 if(!seat||ATSRegions.seat(g,seat)!==seat)return fail('An active Arch Governor is required.');
 if(!target||!Number.isFinite(target.x)||!Number.isFinite(target.y))return fail('Choose a destination.');
 if(groups(g,seat).length)return fail('Recall the current parties and wait for them to return.');
 const towns=ATSRegions.members(g,seat),chief=g.apesById.get(seat.governorId);
 if(defense&&(!towns.includes(target)||!contacts(g,target).strength))return fail('Select a regional village under active attack.');
 if(!defense&&(!free(chief)||chief.trainingFacilityId||distance(chief,seat)>seat.radius+150||contacts(g,seat).strength))return fail('The Arch Governor must be home, available and free of attack to lead an expedition.');
 const label=target===g.king?'the King':target.name||target.type||'waypoint';
 const sources=[seat,...towns.filter(s=>s!==seat).sort((a,b)=>distance(a,target)-distance(b,target))];
 let count=0,parties=0;
 for(const s of sources){
  if(parties>=5)break;
  if(defense&&s===target||contacts(g,s).strength)continue;
  const pool=(g.settlementMembers.get(s.id)||[]).filter(a=>free(a)&&a.id!==s.governorId&&a.id!==s.governorCourse?.id&&!a.carrying&&!a.trainingFacilityId&&!a.materialProjectId&&distance(a,s)<s.radius+120);
  // Leave at least three quarters of available residents and half the field guards.
  let guards=Math.floor(pool.filter(a=>a.job==='guardian').length/2);
  const party=pool.sort((a,b)=>score(b)-score(a)).filter(a=>a.job!=='guardian'||guards-- > 0).slice(0,Math.min(10,Math.floor(pool.length/4)));
  if(s===seat&&!defense){
   if(!party.length)return fail('The capital needs at least four free residents for an escort.');
   party.unshift(chief);
  }
  if(!party.length)continue;
  const result=g.kingdom.startMission(s,target,party,'regional');
  if(!result.ok){if(s===seat&&!defense)return result;continue}
  for(const a of party){a.kingdomMission.seatId=seat.id;a.carrying=false;delete a.materialProjectId;delete a.materialTripStarted}
  Object.assign(result.mission,{seatId:seat.id,chiefId:chief.id,defense,label,followKing:target===g.king,goal:point(target),lastContact:g.time});
  parties++;count+=result.count;
 }
 if(!count)return fail('No safe village has a free party and travel slot.');
 const reason=count+' marching '+(defense?'to defend ':'to ')+label+' from '+parties+(parties===1?' village.':' villages.');
 g.kingdom.event(seat,'regional-orders',reason,'green',0);
 return ok(reason);
}
function release(g,s,a){
 delete a.kingdomMission;delete a._activityTarget;delete a._activityAt;
 if(a.navCohort?.startsWith('kingdom:'))delete a.navCohort;
 g.navigation.resetActor?.(a);s._jobsAt=0;
}
function advance(g,s,m){
 const seat=g.settlement(m.seatId),chief=g.apesById.get(m.chiefId);
 for(const a of actors(g,m))if(a.settlementId!==s.id||a.state!=='settled'||a.armyOrder||a.divisionId)release(g,s,a);
 const town=m.defense?g.settlement(m.targetId):null;
 if(!m.returning){
  if(!seat||seat.governorId!==m.chiefId||!chief||chief.hp<=0||ATSRegions.seat(g,s)!==seat||
    (!m.defense&&chief.kingdomMission?.seatId!==seat.id)||contacts(g,s).strength||g.time-m.startedAt>420)turnBack(g,m);
  else if(m.defense){
   if(!town||ATSRegions.seat(g,town)!==seat)turnBack(g,m);
   else{
    const enemy=contacts(g,town).targets[0];
    if(enemy){m.goal=point(enemy);m.lastContact=g.time}
    else if(g.time-m.lastContact>=10)turnBack(g,m);
   }
  }else if(m.followKing)m.goal=point(g.king);
 }
 if(m.returning)for(const a of actors(g,m)){
  // Release stragglers to ordinary home navigation if the shared route stalls.
  if(distance(a,s)<Math.max(75,s.radius)||g.time-m.returnAt>180)release(g,s,a);
 }
 const party=actors(g,m);
 if(!party.length){m.status='complete';s._jobsAt=0;return}
 const leader=party[0];
 let goal=m.returning?s:m.goal,gap=distance(leader,goal);
 if(!m.returning&&!m.defense&&gap<220){
  m.arrivedAt??=g.time;
  g.world.reveal?.(leader.x,leader.y,250);
  if(!m.followKing&&g.time-m.arrivedAt>=60){turnBack(g,m);return}
 }
 // Stream short shared legs. Keep both sides active near a distant expedition
 // when contact is possible, without simulating the whole intervening world.
 if(!m.returning&&!m.defense){
  const hostile=g.humanGrid.nearest(leader.x,leader.y,350,1,h=>h.hp>0)[0]||
   g.vehicleGrid.nearest(leader.x,leader.y,350,1,v=>v.hp>0)[0];
  if(hostile){
   g.rescueFocus.push({...point(leader),hp:1,until:g.time+1.5});
   // Intercept within the objective area, without diverting the march to
   // every passing patrol or following a retreat across the map.
   if(gap<260&&distance(hostile,goal)<230){goal=hostile;gap=distance(leader,goal)}
  }
 }
 const f=Math.min(1,650/Math.max(1,gap));
 if(!m.leg||distance(leader,m.leg)<90||gap<700){
  m.leg={x:leader.x+(goal.x-leader.x)*f,y:leader.y+(goal.y-leader.y)*f};
 }
 g.world.requestCorridor?.(leader,m.leg,{id:'kingdom:'+m.id});
 g.navigation.setCohortRoute?.('kingdom:'+m.id,leader,m.leg,10,5);
}
const travel=K.travelTarget;
K.travelTarget=function(a){
 const order=a.kingdomMission;
 if(order?.kind!=='regional')return travel.call(this,a);
 const s=this.game.settlement(order.sourceId),m=s?.kingdomMissions.find(m=>m.id===order.id);
 if(!m)return null;
 const goal=m.leg||(m.returning?s:m.goal);
 a.navCohort='kingdom:'+m.id;
 a.activity=m.returning?'returning home':(m.defense?'defending ':'expedition to ')+m.label;
 const d=distance(a,goal);
 return {...point(goal),speed:d<25?0:a.speed,activity:a.activity};
};
const tick=C.tick;
C.tick=function(s,...args){
 const result=tick.call(this,s,...args),g=this.game;
 if(!s.population)return result;
 const seat=window.ATSRegions?.seat(g,s);
 if(s.governorId==null&&!seat)return result;
 const threat=contacts(g,s);
 rally(g,s,threat);
 if(seat&&threat.strength>=8&&seat.autoRegionalDefense!==false&&g.time>=(seat.regionalStandDown||0)&&!groups(g,seat).length)
  dispatch(g,seat,s,true);
 return result;
};
const expedition=(g,seat,target)=>dispatch(g,seat,target,false),defend=(g,seat,target)=>dispatch(g,seat,target,true);
function panel(g,seat,change){
 const make=(tag,text='')=>{const e=document.createElement(tag);e.textContent=text;return e};
 const box=make('section'),state=status(g,seat);
 box.className='gov-work gov-order';
 box.append(make('h3','Regional forces'),make('p',state.summary));
 const button=(label,fn)=>{const b=make('button',label);b.type='button';b.onclick=()=>change(fn());box.append(b)};
 const choice=(label,items,action,fn)=>{
  const field=make('label',label),menu=make('select');
  for(const [i,item] of items.entries())menu.add(new Option(item.label,String(i)));
  field.append(menu);box.append(field);button(action,()=>fn(items[menu.selectedIndex]?.target));
 };
 button('Automatic large-raid response · '+(seat.autoRegionalDefense===false?'Off':'On'),()=>{
  seat.autoRegionalDefense=seat.autoRegionalDefense===false;
  return ok('Regional response updated.');
 });
 box.append(make('p','Governors rally local residents on contact. Automatic aid calls nearby villages at eight attackers, counting each vehicle as four. Tower crews stay home.'));
 if(groups(g,seat).length){
  if(!state.returning)button('Recall all regional parties',()=>recall(g,seat));
  return box;
 }
 const towns=ATSRegions.members(g,seat);
 const targets=towns.filter(s=>contacts(g,s).strength).map(s=>({label:s.name,target:s}));
 if(targets.length)choice('Village under attack',targets,'Send regional aid',s=>defend(g,seat,s));
 const cell=g.world.revealCellSize||192;
 const known=[...g.world.sites.values()].filter(s=>s.known||s.cleared||g.world.discovered?.has(Math.floor(s.x/cell)+','+Math.floor(s.y/cell))).sort((a,b)=>distance(a,seat)-distance(b,seat));
 const destinations=[{label:'Join and escort the King',target:g.king},...towns.filter(s=>s!==seat).map(s=>({label:s.name,target:s})),
  ...known.map(s=>({label:(s.name||s.type||'Known site')+' · '+Math.round(distance(s,seat))+' away ('+Math.round(s.x)+', '+Math.round(s.y)+')',target:s}))];
 box.append(make('p','The Arch Governor leads parties from up to five villages. They scout a destination for one minute or escort the King. Parties return on recall, danger at home or after seven minutes.'));
 choice('Expedition destination',destinations,'Lead expedition',target=>expedition(g,seat,target));
 return box;
}
window.ATSRegionalForces={expedition,defend,recall,status,panel,advance};
})();
