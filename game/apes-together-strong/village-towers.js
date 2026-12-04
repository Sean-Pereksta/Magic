// Village defenses retain their building ID, garrison and collision footprint.
// Old saves have no towerTier and use the original level-one values.
(()=>{
 'use strict';
 const C=ATSSettlements.prototype;
 const types={
  spearTower:{name:'Spear tower',cost:[[12,5,26],[20,8,40]]},
  spearBattery:{name:'Spear battery',cost:[[22,10,36],[34,16,52]]},
  spearBallista:{name:'Great spear ballista',cost:[[36,16,46],[54,24,64]]}
 };
 const tierOf=t=>t.towerTier===3?3:t.towerTier===2?2:1;
 // Reuse the three immutable sets of combat values across villagers and frames.
 const cache=new WeakMap();
 function stats(tower,base,tier=tierOf(tower)){
  if(!base||tier===1)return base;
  let levels=cache.get(base);if(!levels){levels=[];cache.set(base,levels)}
  if(!levels[tier]){
   const n=tier-1;
   levels[tier]=Object.freeze({...base,range:base.range+150*n,damage:Math.round(base.damage*(1+.35*n)),
    speed:Math.round(base.speed*(1+.12*n)),reload:Math.round(base.reload*(1-.12*n)*100)/100,
    hp:Math.round(base.hp*(1+.4*n)),height:base.height+8*n});
  }
  return levels[tier];
 }
 function nextHealth(t,base,after){
  // Keep the Emberwood masterwork bonus whichever upgrade was ordered first.
  const bonus=t.masterwork?1.3:1;
  return (t.maxHp||base.hp)+Math.round(after.hp*bonus)-Math.round(stats(t,base).hp*bonus);
 }
 const reload=(t,spec)=>Math.round(spec.reload*(t.masterwork?.75:1)*100)/100;
 function list(g,s){
  if(!s||g.settlement(s.id)!==s)return [];
  const nearby=g.colonies.lodgeAt()===s,counts={},jobs=new Map(),repairs=new Set();
  for(const p of s.projects||[])if(!p.done){
   if(p.kind==='towerUpgrade')jobs.set(p.structureId,p);
   if(p.kind==='repairFacility')repairs.add(p.structureId);
  }
  return (s.facilities||[]).filter(t=>Object.hasOwn(types,t.kind)).map(t=>{
   const type=types[t.kind],tier=tierOf(t),base=g.colonies.baseTowerStats(t.kind),spec=stats(t,base),job=jobs.get(t.id);
   const index=counts[t.kind]=(counts[t.kind]||0)+1,repairing=repairs.has(t.id);
   let next=null;
   if(tier<3){
    const [wood,food,work]=type.cost[tier-1],up=stats(t,base,tier+1);
    next={tier:tier+1,wood,food,work,range:up.range,damage:up.damage,reload:reload(t,up),maxHp:nextHealth(t,base,up)};
   }
   const reason=job?'Upgrade already queued.':!next?'Highest tower tier.':!nearby?'Visit the main hut to upgrade.':
    t.hp<=0||t.dead?'Repair this tower first.':(t.stage??4)<4?'Finish construction first.':
    s.wood<next.wood||s.food<next.food?'More village supplies needed.':'';
   return {id:t.id,kind:t.kind,x:t.x,y:t.y,label:type.name+' '+index,tier,range:spec.range,damage:spec.damage,
    reload:reload(t,spec),hp:t.hp,maxHp:t.maxHp||spec.hp,staffed:!!t.staffedBy,queued:!!job,progress:job?.progress||0,
    next,available:!reason,reason,repairing,canRepair:nearby&&!repairing&&t.hp<(t.maxHp||spec.hp)&&s.wood>=4};
  });
 }
 function order(g,s,id,repair){
  const row=list(g,s).find(o=>o.id===id);
  if(!row)return {ok:false,reason:'Select a village tower.'};
  if(repair?!row.canRepair:!row.available)return {ok:false,reason:repair?'Visit the main hut with 4 village timber to repair a damaged tower once.':row.reason};
  const t=s.facilities.find(o=>o.id===id),kind=repair?'repairFacility':'towerUpgrade',c=g.colonies;
  const p=c.queue(s,kind,t);
  if(!p)return {ok:false,reason:'This order is already queued.'};
  const cost=repair?{wood:4,food:0}:{wood:row.next.wood,food:row.next.food};
  s.wood-=cost.wood;s.food-=cost.food;
  Object.assign(p,{towerKind:t.kind,towerTier:repair?row.tier:row.next.tier,paidCost:cost,timber:0,commissioned:true,
   commissionKind:kind,totalWork:repair?18:row.next.work,waiting:true});
  s.commissions.push({id:p.id,projectId:p.id,kind,status:'queued',createdAt:g.time,cost:{...cost},structureId:id});
  c.trimCommissions(s);c.invalidate(s);s._staffAt=0;
  return {ok:true,projectId:p.id,reason:row.label+(repair?' repair':' tier '+row.next.tier)+' queued. Resume play for builders to begin.'};
 }
 const finish=C.complete;
 C.complete=function(s,p){
  if(p.done||p.completedAt!==undefined)return;
  const isUpgrade=p.kind==='towerUpgrade';
  if(!isUpgrade&&!(p.kind==='repairFacility'&&p.towerKind))return finish.call(this,s,p);
  const t=s.facilities.find(o=>o.id===p.structureId&&o.kind===p.towerKind),g=this.game;
  const valid=t&&(!isUpgrade||tierOf(t)+1===p.towerTier);
  if(!valid){
   s.wood+=p.paidCost?.wood||0;s.food+=p.paidCost?.food||0;
  }else if(isUpgrade){
   const base=this.baseTowerStats(t.kind),spec=stats(t,base,p.towerTier),maxHp=nextHealth(t,base,spec);
   // A tower destroyed while work is queued stays down until repaired.
   if(t.hp>0)t.hp=Math.min(maxHp,t.hp+maxHp-(t.maxHp||base.hp));
   Object.assign(t,{towerTier:p.towerTier,maxHp,range:spec.range});
   g.notify?.(s.name+' finished a tier '+p.towerTier+' '+types[t.kind].name.toLowerCase()+'.','green');
  }
  const result=finish.call(this,s,p);
  const record=s.commissions.find(o=>o.projectId===p.id);
  if(record){record.structureId=p.structureId;if(!valid)record.status='refunded'}
  this._defenseRosterAt=s._staffAt=0;
  return result;
 };
 window.ATSVillageTowers={stats,list,upgrade:(g,s,id)=>order(g,s,id,false),repair:(g,s,id)=>order(g,s,id,true)};
})();
