/* Discovered human sites in Ruler View. Campaign stores and commitments live
   on saved sites. Reading a map report never generates a chunk or recruits. */
(() => {
'use strict';
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const alive=o=>o&&o.hp>0&&!o.dead;
const point=o=>({x:o.x,y:o.y});
const labels={
 commandHouse:'Command court',radio:'Signal post',depot:'Supply depot',generator:'Power works',barracks:'Garrison',
 alarm:'Alarm post',gate:'Gatehouse',cityTurret:'Guard tower',gateControl:'Gate control',
 prisonControl:'Cell controls',cage:'Captives',wall:'Rampart'
};
const priority=Object.keys(labels);
const typeOf=o=>o.commandCenter?'commandHouse':o.type;
function known(g,s){
 if(!s||s.tutorial)return false;
 const size=g.world.revealCellSize||192;
 return !!(s.known||s.cleared||g.world.discovered?.has(Math.floor(s.x/size)+','+Math.floor(s.y/size)));
}
function sites(g){
 return Array.from(g.world.sites.values()).filter(s=>known(g,s)&&s.name);
}
function visible(g,o,s){
 return o&&o.siteId===s.id&&Object.hasOwn(labels,typeOf(o))&&!o.civilian&&o.combatTarget!==false&&
  o.discovered!==false&&(!g.siege?.known||g.siege.known(o));
}
function usable(g,o,s){
 if(!alive(o)||s.cleared)return false;
 if(o.type==='cage')return o.count>0&&(!s.prison||g.prisons.unlocked(o));
 if(o.type==='gate')return o.solid!==false;
 if(o.type==='gateControl')return !!g.world.objects.get(o.gateId)?.solid;
 return true;
}
function canTarget(g,o){
 const s=g.world.sites.get(o?.siteId);
 return !!(known(g,s)&&g.world.objects.get(o.id)===o&&visible(g,o,s)&&usable(g,o,s));
}
function effect(s,o){
 switch(typeOf(o)){
  case 'commandHouse':return s.city?'Recall both banners and prevent future musters.':'End this base’s support for city banners.';
  case 'radio':return s.city?'Delay the first muster and cut allied support.':'Break coordination with nearby cities.';
  case 'depot':return s.city?'Halt resupply and reduce future banners.':'Stop supplies and allied departures.';
  case 'generator':return s.prison?'Cut power to cell locks.':'Limit the city to district alert and stop resupply.';
  case 'barracks':return s.city?'Stop city reserves and reduce muster strength.':'Reduce local reserves and prevent allied departures.';
  case 'wall':return o.climbAccess?'Send gibbons, capuchins and chimpanzees over the wall, or break it open for the full force.':o.weak||o.breachPoint?'A patched section. Break through here to bypass the gate.':'Concentrate blows on this section to open a passage.';
  case 'gate':return s.city?'Break every gate to cancel the next muster.':'Open a passage through this perimeter.';
  case 'gateControl':return 'Open the linked gate.';
  case 'alarm':return s.city?'Delay local mobilization.':'Silence local alerts.';
  case 'cityTurret':return 'Remove the guard tower from this approach.';
  case 'prisonControl':return 'Release controlled locks. Some also need power cut.';
  case 'cage':return o.count+' captives here. Escort survivors to safety.';
 }
}
function objectives(g,s){
 if(!known(g,s)||s.cleared)return [];
 const rows=[],counts={};
 for(const id of s.objects||[]){
  const o=g.world.objects.get(id);
  if(!visible(g,o,s)||o.type==='wall'&&!o.climbAccess&&!o.breachPoint&&!o.weak&&(!o.cityRampart||o.gateReturn))continue;
  const kind=typeOf(o),ordinal=counts[kind]=(counts[kind]||0)+1;
  const facing=o.cityFortificationFacing||(['wall','gate'].includes(kind)?window.ATSCityApproach?.facing(s,o):null);
  const name=(o.climbAccess?(o.accessKind==='vines'?'Vines':'Scaffolding'):o.breachPoint?'Patched wall':labels[kind])+(facing?' · '+facing:'')+(ordinal>1&&(kind==='wall'||!facing)?' '+ordinal:'');
  const down=!alive(o)||(o.type==='gate'&&!o.solid)||(o.type==='cage'&&!o.count);
  const locked=!down&&!usable(g,o,s);
  rows.push({id,objectId:id,siteId:s.id,...point(o),name,kind,facing,climb:!!o.climbAccess,type:o.type,down,locked,hp:Math.ceil(o.hp),maxHp:o.maxHp,
   effect:locked&&o.type==='cage'?'Release the cell locks first.':effect(s,o)});
 }
 return rows.sort((a,b)=>Number(a.down)-Number(b.down)||priority.indexOf(a.kind)-priority.indexOf(b.kind));
}
// One compact index of the structures that can affect a campaign. Geometry
// survives streaming. Values reference the original mutable objects.
const indexes=new WeakMap();
function buildings(g,s){
 const last=indexes.get(s);
 if(last?.world===g.world&&last.length===s.objects?.length)return last.types;
 const types={};
 for(const id of s.objects||[]){
  const o=g.world.objects.get(id);
  if(o&&Object.hasOwn(labels,typeOf(o)))(types[typeOf(o)]||=[]).push(o);
 }
 indexes.set(s,{world:g.world,length:s.objects?.length,types});
 return types;
}
function online(g,s,type){
 if(s[type+'Down']||s[type+'Online']===false)return false;
 if(type==='radio'&&s.frontierDisrupted?.signal)return false;
 if(type==='depot'&&(s.frontierDepotLooted||s.frontierDisrupted?.depot))return false;
 const all=buildings(g,s)[type];
 return !all||all.some(o=>alive(o)&&!(o.disabledUntil>g.time));
}
function provisions(g,s){
 const max=(s.city?6:4)*Math.max(2,s.tier||2);
 const supplying=online(g,s,'depot')&&online(g,s,'generator');
 const stored=s.bannerStores;
 const amount=stored?Math.min(max,stored.amount+(supplying?Math.max(0,g.time-stored.at)/36:0)):max;
 return {max,supplying,amount:Math.floor(amount),balance:amount};
}
function pay(g,s,n){
 const stock=provisions(g,s);
 if(n>stock.amount)return false;
 s.bannerStores={amount:stock.balance-n,at:g.time};
 return true;
}
function linked(g,city,base){
 return !!(base&&base.spawned&&!base.cleared&&!base.prison&&
   online(g,city,'radio')&&online(g,base,'commandHouse')&&online(g,base,'radio')&&online(g,base,'depot')&&online(g,base,'barracks')&&
   online(g,city,'depot')&&online(g,city,'generator'));
}
function plan(g,city,s,guard){
 const post={label:'City banner'};
 if(s.population<75||!online(g,city,'radio'))return post;
 let best=Infinity,ally;
 for(const base of g.world.sites.values()){
  if(base.city||!known(g,base)||!base.spawned||base.cleared||base.prison||
     !(base.military||base.type==='communications'||base.type==='town'||base.type==='forwardBase'))continue;
  const range=distance(base,city),march=distance(base,s);
  if(range>4800||march>8500||!linked(g,city,base)||provisions(g,base).amount<2)continue;
  // The supporting garrison must be able to send a pair and keep two home.
  if(guard){
   const present=g.humans.filter(h=>guard(h,base)).length;
   if(present+(base.sleepingHumans||[]).filter(h=>guard(h,base)).length<4)continue;
  }
  const cost=range+march-(base.military?900:0);
  if(cost<best){best=cost;ally=base}
 }
 if(!ally)return post;
 post.partnerId=ally.id;
 const road=(window.ATSTrade?.routes(g)||[]).find(({source,target,route,mission})=>
  (source===s||target===s)&&(!route.paused||mission));
 const from=road?(road.source===s?road.target:road.source):ally;
 const approach=(s.entrances||[]).reduce((best,p)=>!best||distance(p,from)<distance(best,from)?p:best,null);
 const d=Math.max(1,distance(s,from)),r=Math.min(d*.5,(s.radius||100)+70);
 post.via=approach?point(approach):{x:s.x+(from.x-s.x)*r/d,y:s.y+(from.y-s.y)*r/d};
 post.route=!!road;
 post.label=road?'Trade road blockade':'Two-banner march';
 return post;
}
function threats(g){
 const result=[];
 for(const s of g.world.sites.values()){
  const c=s.frontierCampaign;if(!c||!known(g,s)||c.phase==='return')continue;
  for(const id of [s.id,c.plan?.partnerId]){
   const site=id&&g.world.sites.get(id);
   if(!site||!known(g,site))continue;
   const group=c.members.map(key=>g.humansById.get(key)).filter(h=>alive(h)&&h.frontierBanner===c.id&&h.siteId===id);
   const pending=c.phase==='warning'||c.phase==='interlude',support=site!==s;
   if(!pending&&!group.length||support&&(c.plan.recalled||pending&&!linked(g,s,site)))continue;
   const target=g.settlement(c.target);
   const goal=support&&!c.plan.joined?c.plan.via:c.objective;
   result.push({...point(group[0]||site),siteId:id,targetId:c.target,phase:c.phase,
    label:(support?c.plan.label:s.frontierBanner||'City banner')+' → '+(target?.name||'village'),
    seconds:c.due==null?null:Math.max(0,Math.ceil(c.due-g.time)),goal,count:group.length});
  }
 }
 // Native regional assaults also appear here. Suppress undiscovered origins.
 const operations=(g.militaryOperations||[]).filter(o=>o.status==='active'&&o.channel==='regional');
 if(operations.length){
  const leaders=new Map(),counts=new Map();
  for(const h of g.humans)if(h.operationId&&alive(h)){
   if(!leaders.has(h.operationId))leaders.set(h.operationId,h);
   counts.set(h.operationId,(counts.get(h.operationId)||0)+1);
  }
  for(const op of operations){
   const target=g.settlement(op.target?.id),lead=leaders.get(op.id);
   const site=g.world.sites.get(lead?.siteId||op.origins?.[0]);
   if(!target||!known(g,site))continue;
   result.push({...point(lead||site),siteId:site.id,targetId:target.id,phase:op.phase,
    label:(op.name||'Raid')+' → '+target.name,seconds:Math.max(0,Math.ceil((op.expiresAt||g.time)-g.time)),
    goal:point(op.phase==='assault'?target:op.staging||target),count:counts.get(op.id)||0});
  }
 }
 return result;
}
function panel(g,s,refresh,context={}){
 const node=(tag,text,cls)=>{
  const el=document.createElement(tag);
  if(text!=null)el.textContent=text;
  if(cls)el.className=cls;
  return el;
 };
 const root=node('section');
 if(!known(g,s)){root.append(node('p','Scout this position to identify its districts.'));return root}
 const summary=node('div',null,'rv-card');
 root.append(summary);
 summary.append(node('h3',s.name));
 if(s.cleared){summary.append(node('p','Liberated. No further campaigns can launch here.'));return root}
 const people=g.humans.filter(h=>h.siteId===s.id&&alive(h)&&!h.operationId).length+
   (s.sleepingHumans||[]).filter(h=>alive(h)&&!h.operationId).length;
 const labels=window.ATSCityResponse?.labels;
 const status=s.city?labels?.[s.cityResponse?.stage||0]||'City':s.role||'Base';
 summary.append(node('p','Tier '+s.tier+' · '+status+' · '+people+' at home'));
 if(s.city||s.military||['town','communications'].includes(s.type)){
  const stock=provisions(g,s);
  summary.append(node('p',stock.amount+' / '+stock.max+' march rations · '+(stock.supplying?'1 per 36s':'supply cut'),'rv-note'));
 }
 if(s.city){
  if(!online(g,s,'commandHouse'))summary.append(node('p','Command court lost. No further banners can muster.'));
  const report=window.ATSCityIntel?.defenseReport?.(g,s);
  if(report)summary.append(node('p',report,'rv-note'));
 }
 for(const t of threats(g).filter(t=>t.siteId===s.id)){
  const warning=node('div',null,'rv-card');
  warning.append(node('h4',t.label),node('p',[t.phase,t.count?t.count+' marching':null,t.seconds!=null?t.seconds+'s left':null].filter(Boolean).join(' · ')));
  const partner=g.world.sites.get(s.frontierCampaign?.plan?.partnerId);
  if(partner)warning.append(node('p',linked(g,s,partner)?'Support from '+partner.name+'. Cut a signal post to split the banners.':'Support from '+partner.name+' has been cut.','rv-note'));
  root.append(warning);
 }
 const all=objectives(g,s),options=all.filter(o=>!o.down),lost=all.length-options.length;
 root.append(node('h4','Scouted objectives'+(lost?' · '+lost+' down':'')));
 root.append(node('p','Explore unfamiliar districts to reveal more targets.','rv-note'));
 for(const o of options){
  const row=node('div',null,'rv-card'),bar=node('div',null,'rv-row');
  const button=node('button',o.locked?'Locked':'Target');
  button.type='button';button.disabled=o.locked||!context.onTarget;
  button.setAttribute('aria-label','Target '+o.name);
  button.onclick=()=>{
   if(!canTarget(g,g.world.objects.get(o.id)))return refresh('That objective is no longer available.');
   context.onTarget(o,s);
  };
  bar.append(node('strong',o.name),node('small',o.hp+' HP','rv-note'),button);
  row.append(bar,node('p',o.effect,'rv-note'));root.append(row);
 }
 return root;
}
// The existing company survey visits an occupied cell once per quarter
// second. Scout from a real actor, never from the destination of an order.
const inArmy=a=>a.hp>0&&a._fieldArmyId&&!a.captive;
function visitCell(g,x,y){
 if(!g.fieldArmies?.forces.length)return;
 const a=g.apeGrid.nearest(x,y,272,1,inArmy)[0];if(!a)return;
 if(g.time>=(a._scoutFrontAt||0)){
  a._scoutFrontAt=g.time+.85;
  g.world.reveal(a.x,a.y,235);
 }
 const active=g._armySites||=new Set();
 for(const s of g.world.getSites(a.x,a.y,420)){
  if(s.cleared||active.has(s))continue;
  active.add(s);
  const devices=buildings(g,s);
  for(const type of ['gateControl','prisonControl','radio','generator','cage','alarm']){
   for(const o of devices[type]||[])if(o.discovered===false&&alive(o)&&
    g.apeGrid.nearest(o.x,o.y,230,4,inArmy).some(ape=>g.siege.clearRay(ape,o,{ignore:o.id}))){
    o.discovered=true;s.known=true;
   }
  }
 }
}
const game=ATSGame.prototype,spawn=game.spawnSites,damage=game.damageObject;
// Settle fractions already earned before a destroyed building stops production.
game.damageObject=function(o,...args){
 if(o?.type==='depot'||o?.type==='generator'){
  const s=this.world.sites.get(o.siteId);
  if(s?.bannerStores&&alive(o))pay(this,s,0);
 }
 return damage.call(this,o,...args);
};
game.spawnSites=function(){
 if(!this._armySites?.size)return spawn.call(this);
 const previous=this._regionalSites;
 this._regionalSites=new Set(previous);
 for(const s of this._armySites)this._regionalSites.add(s);
 try{return spawn.call(this)}
 finally{this._regionalSites=previous}
};
window.ATSHumanFronts={sites,objectives,threats,panel,canTarget,online,provisions,pay,linked,plan,visitCell};
})();
