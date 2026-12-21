/* Standing orders live on settlements. Caravans and expeditions still use
   real residents, time, risk and cargo from the native mission systems. */
(()=>{
'use strict';
const trade=ATSTrade,parties=ATSFrontierGovernance,keys=Object.keys(trade.goods);
const active=s=>s?.population>0&&s.hp!==0;
const safe=(g,s)=>active(s)&&!parties.alarm(g,s);
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const fail=reason=>({ok:false,reason}),ok=reason=>({ok:true,reason});
const left=(g,s,k)=>Math.max(0,Math.min(trade.cap(g,s,k),s.stockpile?.[k]||0)-trade.read(s,k));
const snapshots=new WeakMap();
function stock(g,s,orders){
 if(!active(s)||g.settlement(s.id)!==s)return fail('Select an inhabited village.');
 const next={};
 for(const k of keys){
  const n=orders?.[k]??0,cap=trade.cap(g,s,k);
  if(!Number.isSafeInteger(n)||n<0||n>cap)return fail('Set '+trade.goods[k].toLowerCase()+' between 0 and '+cap+'.');
  if(n)next[k]=n;
 }
 if(Object.keys(next).length)s.stockpile=next;else delete s.stockpile;
 s._planAt=s._jobsAt=s.nextExpeditionAt=s.nextCouncil=0;
 snapshots.delete(g);
 return ok(s.stockpile?'Stockpile orders saved for '+s.name+'.':'Stockpile released. Usual village reserves still apply.');
}
function gatherPlan(g,s,focus){
 if(!s.stockpile)return;
 const food=left(g,s,'food'),wood=left(g,s,'wood');
 if(!food&&!wood)return;
 const which=food/Math.max(1,s.stockpile.food||0)>=wood/Math.max(1,s.stockpile.wood||0)?'food':'wood';
 return {focus,policy:which==='food'?'forage':'balanced',priority:which,title:'Stockpiling '+trade.goods[which].toLowerCase(),
  reason:'Gather '+(which==='food'?food:wood)+' more. The previous priority resumes once the stores fill.'};
}
function province(g,s){
 const seat=window.ATSRegions?.capital(g,s);
 return seat?ATSRegions.members(g,seat).filter(active):[];
}
function scope(g,s){
 if(!active(s)||s.supplyPaused)return '';
 if(s.supplyScope==='realm')return 'realm';
 if(s.supplyScope==='province'&&window.ATSRegions?.policy(g,s))return 'seat/'+ATSRegions.capital(g,s).id;
 return '';
}
function network(g,s,mode){
 if(!active(s)||g.settlement(s.id)!==s)return fail('Choose an inhabited village.');
 const list=mode==='realm'?g.settlements.filter(active):mode==='province'?province(g,s):[s];
 if(mode==='province'&&!list.includes(s))return fail('Form an active province under Governor first.');
 if(!['realm','province','join','leave','pause','resume'].includes(mode))return fail('Choose a network order.');
 if((mode==='pause'||mode==='resume')&&!s.supplyScope)return fail('Join a network before changing deliveries.');
 for(const t of list){
  if(mode==='leave')delete t.supplyScope;
  else if(mode!=='pause'&&mode!=='resume')t.supplyScope=mode==='join'?'realm':mode;
  t.supplyPaused=mode==='pause';t.nextCouncil=0;delete t.supplyStatus;
 }
 snapshots.delete(g);
 return ok(mode==='leave'?'Village disconnected.':mode==='pause'?'New deliveries paused.':mode==='resume'?'Deliveries resumed.':
  list.length===1?s.name+' joined the supply network.':list.length+' villages linked. Existing trade routes stay in place.');
}
function trip(s){
 return s.supplyRoute&&(s.kingdomMissions||[]).find(m=>m.routeId===s.supplyRoute.id&&m.status==='traveling');
}
function recall(g,s){
 const m=trip(s);if(!m||m.returning)return fail('There is no outbound caravan to recall.');
 const actors=m.members.map(id=>g.apesById.get(id)).filter(a=>a?.hp>0&&a.kingdomMission?.id===m.id);
 trade.turn(g,m,actors,'Recalled');s.supplyRoute.status='Returning with supplies';
 return ok('Carriers recalled to '+s.name+'.');
}
// Index incoming packs once per council round. Only villages that need
// something have a row. Never add permanent routes for every possible pair.
function demand(g){
 const turn=Math.floor(g.time/5),saved=snapshots.get(g);
 if(saved?.turn===turn)return saved.rows;
 const due=new Map(),rows=new Map();
 for(const s of g.settlements)for(const m of s.kingdomMissions||[]){
  if(m.kind!=='supply'||m.status!=='traveling'||m.returning)continue;
  const d=due.get(m.targetId)||{};
  for(const k of ['food','wood'])d[k]=(d[k]||0)+(m.cargo?.[k]||0);
  if(m.regaliaCargo){const k=m.regaliaCargo.material;d[k]=(d[k]||0)+m.regaliaCargo.amount}
  due.set(m.targetId,d);
 }
 for(const t of g.settlements){
  if(!safe(g,t))continue;
  const group=scope(g,t);if(!group)continue;
  const goals=trade.goals(g,t),packs=due.get(t);
  for(const k of keys){
   const need=goals[k]-trade.read(t,k)-(packs?.[k]||0);
   if(need<=0)continue;
   if(!rows.has(group))rows.set(group,[]);
   rows.get(group).push({t,k,need,goal:goals[k],rank:k==='food'&&t.food<t.population?4:left(g,t,k)>0?2:0});
  }
 }
 snapshots.set(g,{turn,rows});return rows;
}
function distribute(g,s){
 const team=scope(g,s);if(!team)return fail('No active network.');
 if(!safe(g,s))return fail('Waiting for the all clear.');
 if(trip(s))return fail('Carriers are on the road.');
 if(s.supplyRoute?.next>g.time)return fail('Carriers rest for '+Math.ceil(s.supplyRoute.next-g.time)+'s.');
 const keep=trade.goals(g,s),held=trade.reserves(g,s),spare={};
 for(const k of keys)spare[k]=trade.read(s,k)-Math.max(keep[k],held[k]);
 const manual=new Set((s.tradeRoutes||[]).map(r=>r.targetId));
 if(s.routeTo!=null)manual.add(s.routeTo);
 let best=-Infinity,pick;
 for(const row of demand(g).get(team)||[]){
  const {t,k,need,goal,rank}=row;
  if(t===s||manual.has(t.id)||need<=0||spare[k]<=0||(!['food','wood'].includes(k)&&s.forge?.share===false))continue;
  if(!safe(g,t)||g.time<s.supplyAvoid?.until&&s.supplyAvoid?.id===t.id)continue;
  const score=rank+need/goal+1/(1+distance(s,t)/1800);
  if(score>best){best=score;pick=row}
 }
 if(!pick)return ok('No unmet request matches local surplus.');
 // send re-checks current stock and incoming cargo. A second donor cannot
 // duplicate a load, even if a manual route departed after the snapshot.
 const r={id:'relief/'+s.id,mode:pick.k,targetId:pick.t.id,network:true,next:0,interval:40};
 const result=trade.send(g,s,r);
 if(result.ok){
  s.supplyRoute=r;const m=trip(s);pick.need-=m.regaliaCargo?.amount||m.cargo[pick.k]||0;
  return ok(pick.t.name+' · '+result.reason);
 }
 if(r.risk)s.supplyAvoid={id:pick.t.id,until:g.time+40};
 return fail(pick.t.name+' · '+result.reason);
}

const modes={manual:'Ask first',cautious:'Cautious raids',bold:'Bold raids'};
const aims={auto:'Best opportunity','raid-rescue':'Free captives','raid-supplies':'Recover supplies','raid-signal':'Silence signals'};
function settings(s){
 const m=s.raidMandate?.governor===s.governorId?s.raidMandate:{};
 return {mode:'manual',aim:'auto',lead:true,allies:false,works:false,limit:12,...m};
}
function empower(g,s,next){
 if(!active(s)||s.governorId==null||!(g.apesById.get(s.governorId)?.hp>0))return fail('Appoint a governor first.');
 const {mode,aim,lead,allies,works,limit}={...settings(s),...next};
 if(!Object.hasOwn(modes,mode)||!Object.hasOwn(aims,aim)||!Number.isInteger(limit)||limit<4||limit>(allies?48:24))
  return fail('Choose a valid authority, objective and party limit.');
 if(allies&&!(s.archGovernorId!=null&&ATSRegions.members(g,s).length>1))return fail('An active Arch Governor can call on chartered villages.');
 s.raidMandate={mode,aim,lead:!!lead,allies:!!allies,works:!!works,limit,governor:s.governorId};
 delete s.raidDecision;s.nextCouncil=0;
 return ok(mode==='manual'?'The governor will wait for your approval.':'Authority granted. The governor will review each target before sending a party.');
}
function recommend(g,s,mandate=settings(s)){
 const chief=g.apesById.get(s.governorId);
 if(!chief||chief.hp<=0||chief.state!=='settled')return fail('Appoint a resident governor first.');
 if(!safe(g,s))return fail('The village is defending an alarm.');
 if(s.frontierParties?.length||chief.kingdomMission||chief.armyOrder||chief.divisionId)return fail('Waiting for the current deployment to return.');
 if(chief.hp<.8*(chief.maxHp||chief.hp)&&mandate.lead)return fail('The governor needs time to recover.');
 if(g.time<(s.nextGovernorRaid||0))return fail('Regrouping for '+Math.ceil(s.nextGovernorRaid-g.time)+'s.');
 if(s.food<Math.max(s.population*2,s.stockpile?.food||0)+5)return fail('Replenish food and travel rations first.');
 const bold=mandate.mode==='bold',allies=mandate.allies&&s.archGovernorId!=null&&ATSRegions.members(g,s).length>1;
 const pool=parties.levy(g,s,allies,undefined,mandate.lead);
 if(mandate.lead&&(pool.local.guardsHome-(chief.job==='guardian'?1:0)<pool.local.reserve))
  return fail('The governor is needed to maintain the home guard.');
 const max=Math.min(mandate.limit,pool.available,allies?48:24);
 if(max<4)return fail('Need four free residents above the guard reserve.');
 const taken=new Set();
 for(const home of g.settlements)for(const p of home.frontierParties||[])if(!['return','debrief'].includes(p.phase))taken.add(p.targetId);
 const low=left(g,s,'food')+left(g,s,'wood')>0||s.wood<50;
 const range=(bold?6000:3000)*(allies?1.4:1);
 let best=null,known=0;
 for(const t of parties.targets(g,s)){
  if(t.dist==null||taken.has(t.id)||t.dist>range)continue;
  const site=g.world.sites.get(t.id);
  if(!site)continue;
  const structures=(site.objects||[]).map(id=>g.world.objects.get(id)).filter(o=>o?.hp>0&&!o.dead);
  const guns=structures.filter(o=>['turret','tower','bunker','watchtower','guardTower','sentry','gun'].includes(o.type)).length;
  const city=!!(site.city||site.humanCity||site.metropolis||site.gateFronts?.length>1||site.type==='city');
  const force=Math.max(0,Math.min(20,Number(site.guards)||0));
  const danger=Math.min(44,4+guns*2+Math.ceil(force*.6)+(site.alarm?6:0)+(city?14:0)+(site.prison?3:0));
  const required=Math.max(4,Math.ceil(danger*(bold?.8:1.25)));
  for(const kind of t.kinds){
   if(mandate.aim!=='auto'&&kind!==mandate.aim)continue;
   known++;if(max<required||!bold&&(city||site.alarm))continue;
   const value=kind==='raid-rescue'?9:kind==='raid-supplies'?(low?10:5):6;
   const score=value-4*t.dist/range-danger/(bold?7:4);
   if(best&&score<=best.score)continue;
   const count=Math.min(max,required+Math.floor(required/3));
   const order={kind,targetId:t.id,includeAllies:allies,count,lead:mandate.lead,delegated:true,
    maxAway:Math.min(780,150+Math.ceil(t.dist/15)),readiness:bold?.4:.62};
   best={score,order,danger,siteName:t.label,distance:Math.round(t.dist),ok:true,
    reason:aims[kind]+' · '+t.label+' · '+count+' raiders'+(order.lead?' and governor':'')};
  }
 }
 return best||fail(known?'Known targets are too well defended for this party.':'Scout a nearby depot, captive camp or signal station.');
}
function dispatch(g,s){
 const plan=recommend(g,s);if(!plan.ok)return plan;
 const r=parties.send(g,s,plan.order);
 if(r.ok){
  s.nextGovernorRaid=g.time+(settings(s).mode==='bold'?150:300);
  s.raidDecision=plan.reason;
  g.kingdom.event(s,'governor-raid',plan.reason+'.','gold',0);
 }
 return r;
}
// Choose an extra public work only when its construction will leave enough
// for the stockpile and every unpaid project already on the board.
function develop(g,s){
 if(g.time<(s.nextPublicWork||0)||s.population<12||!safe(g,s)||s.food<s.population*2||!s.builders)return;
 s.nextPublicWork=g.time+35;
 const queued=(s.projects||[]).filter(p=>!p.done&&p.kind!=='lumber');
 if(queued.length>=3||queued.some(p=>p.commissioned))return;
 const timber=s.wood-queued.reduce((v,p)=>v+(p.paidCost?0:p.timber||0),0)-Math.max(s.essentialWoodReserve||0,s.stockpile?.wood||0);
 if(timber<12)return;
 const buildings=g.colonies.buildings(s);
 const focus=s.governorFocus||'auto',income=g.colonies.production(s,buildings);
 let kind,reason;
 if(income.food<income.consumption*1.15&&buildings.gardens.length<Math.ceil(s.population/8)){
  kind='garden';reason='A garden will cover the food shortfall.';
 }else if((focus==='defense'||s.warning&&g.time-s.warning.time<90)&&!s.lookouts?.length&&s.level>=6){
  kind='lookout';reason='A lookout will cover the approaches.';
 }else if((focus==='supply'||s.supplyScope||s.stockpile)&&s.stores<Math.ceil(s.population/45)){
  kind='storage';reason='More storage for the supply network.';
 }else if((focus==='industry'||left(g,s,'wood'))&&buildings.workshops.length<Math.ceil(s.population/65)){
  kind='workShelter';reason='A workshop will increase timber production.';
 }else if(!buildings.cooking.length&&s.population>=18){
  kind='cooking';reason='A cooking fire will stretch the food stores.';
 }else return;
 if(queued.some(p=>p.kind===kind))return;
 const p=g.colonies.queue(s,kind);
 if(p){p.authorizedBy=s.governorId;s.publicWork=reason;g.kingdom.event(s,'public-work',reason,'green',30)}
}
// Atlas entries are read-only adapters. Party IDs never become field-army scopes.
function forces(g){
 const result=[];
 for(const home of g.settlements)for(const p of home.frontierParties||[]){
  const members=p.members.map(id=>g.apesById.get(id)).filter(a=>a?.hp>0&&a.kingdomMission?.id===p.id);
  const captain=members.find(a=>a.id===p.captain)||members[0];if(!captain)continue;
  const returning=p.phase==='return',site=g.world.sites.get(p.targetId),goal=p.objectId&&g.world.objects.get(p.objectId);
  const target=returning?g.settlement(captain.kingdomMission.sourceId):goal||site||home.frontierSurveyPoints?.find(t=>t.id===p.targetId);
  const order=returning?'Returning home':p.kind.startsWith('raid-')?'Attacking':'Expedition';
  const health=Math.round(members.reduce((total,a)=>total+Math.min(1,a.hp/(a.maxHp||a.hp)),0)*100/members.length);
  result.push({id:p.id,home,party:p,captain,order,target:target&&{x:target.x,y:target.y},
   name:p.captainName||home.name,x:captain.x,y:captain.y,color:'#ffc262',count:members.length,health,
   losses:p.members.length-members.length-(p.returned||0),formation:'Party',blocked:false});
 }
 return result;
}
function tick(g,s){
 if(s.supplyScope&&!s.supplyPaused&&!trip(s)&&!(s.supplyRoute?.next>g.time))s.supplyStatus=distribute(g,s).reason;
 if(!s.raidMandate||s.raidMandate.governor!==s.governorId||s.governorId==null)return;
 const m=settings(s);
 if(m.works)develop(g,s);
 if(m.mode==='manual'||s.frontierParties?.length||g.time<(s.nextGovernorRaid||0)||g.time<(s.nextRaidReview||0))return;
 s.nextRaidReview=g.time+20;
 const result=dispatch(g,s);if(!result.ok)s.raidDecision=result.reason;
}
window.ATSVillageOrders={forces,stock,left,gatherPlan,province,network,scope,trip,distribute,recall,modes,aims,settings,empower,recommend,dispatch,tick};
})();
