/* Store only IDs and course progress on settlements. Re-evaluate eligibility
   from live settlements so losses suspend bonuses without erasing the charter. */
(()=>{
'use strict';
const minimum=100,kind='governmentHall';
const colors=['#ffd27d','#83e2be','#95c8ff','#e8a4db','#ceeb88','#f99c83','#c5adfe','#9eeaf1'];
// Charters survive a temporary population dip or a damaged Government Hall.
// A mandate augments the village's own orders, which never get overwritten.
const policies={
 balanced:{label:'Steward',detail:'Residents recover 20% faster. Families grow 10% faster.',recovery:1.2,growth:1.1},
 harvest:{label:'Grower',detail:'Harvests produce an extra 25% food.',food:1.25},
 build:{label:'Builder',detail:'Projects and workshop production run an extra 25% faster.',construction:1.25,workshop:1.25},
 defense:{label:'Marshal',detail:'Residents take 12% less damage at home. Allies respond to smaller raids and can send up to 16 defenders each.',defense:.88},
 trade:{label:'Merchant',detail:'Route loads grow by 25% and departure intervals shrink by 25%.'},
 scout:{label:'Pathfinder',detail:'Scouts see 35% farther. Training grounds work 20% faster.',scout:1.35,training:1.2}
};
const fail=reason=>({ok:false,reason}),ok=reason=>({ok:true,reason});
const match=(a,b)=>a!=null&&b!=null&&String(a)===String(b);
const report=(g,s,reason)=>{
 g.kingdom.event(s,'leadership',reason);
 return ok(reason);
};
const hall=(g,s)=>g.colonies.catalog(s).find(item=>item.kind===kind);
const build=(g,s)=>g.colonies.commission(s.id,kind);
const standing=s=>s.facilities?.some(f=>f.kind===kind&&f.hp>0&&!f.dead&&(f.stage??4)===4);
const large=s=>s?.population>=minimum;
const leader=(g,s)=>g.apesById.get(s.governorId);
function candidates(g,s){
 return (g.settlementMembers.get(s.id)||[]).filter(a=>
  a.hp>0&&a.state==='settled'&&!a.kingdomMission&&!a.divisionId&&!a.champion&&!a.general&&!a.veteran&&
  (a.trainingLevel||0)<2&&a.id!==s.governorId);
}
function train(g,s,id){
 if(s.leadershipCourse)return fail('Finish the current course first.');
 const a=candidates(g,s).find(a=>match(a.id,id));
 if(!a)return fail('Select an unqualified adult resident.');
 if(!(s.wood>=150&&s.food>=200))return fail('Leadership training requires 150 timber and 200 food.');
 s.wood-=150;s.food-=200;
 s.leadershipCourse={id:a.id,remaining:90,last:g.time};
 return report(g,s,'Leadership training started. Lessons pause during attacks and while the student is away.');
}
function tick(g,s){
 if(s.archGovernorId!=null&&(s.archGovernorId!==s.governorId||!(leader(g,s)?.hp>0))&&!succeed(g,s))dissolve(g,s);
 if(s.regionSeatId!=null&&!capital(g,s))delete s.regionSeatId;
 if(s.archDeputyId!=null){
  const a=g.apesById.get(s.archDeputyId);
  if(!(a?.hp>0)||a.settlementId!==s.id||s.archGovernorId==null)delete s.archDeputyId;
 }
 const course=s.leadershipCourse;
 if(!course)return;
 const a=g.apesById.get(course.id),elapsed=Math.max(0,g.time-course.last);
 course.last=g.time;
 if(!a||a.hp<=0||a.settlementId!==s.id){
  delete s.leadershipCourse;
  const share=course.remaining/90;
  s.wood=Math.min(g.colonies.woodCapacity(s),s.wood+Math.floor(150*share));
  s.food=Math.min(g.colonies.foodCapacity(s),s.food+Math.floor(200*share));
  report(g,s,'Student lost. Unused tuition returned where storage allowed.');
  return;
 }
 if(s.attack||a.state!=='settled'||a.kingdomMission||a.divisionId)return;
 course.remaining=Math.max(0,course.remaining-elapsed);
 if(course.remaining>0)return;
 delete s.leadershipCourse;
 g.applyTraining(a,Math.max(2,a.trainingLevel||0));
 report(g,s,(window.ATSLineage?.name?.(a)||a.name||'Graduate')+' completed leadership training. You may appoint this resident as governor.');
}
function capital(g,s){
 if(s?.archGovernorId!=null)return s;
 if(s?.regionSeatId==null)return null;
 const seat=g.settlement(s.regionSeatId);
 return seat?.archGovernorId!=null?seat:null;
}
function assigned(g,s){
 if(s?.archGovernorId==null)return [];
 return [s,...g.settlements.filter(t=>t!==s&&t.regionSeatId===s.id)];
}
function ready(g,s){
 return large(s)&&s.archGovernorId!=null&&s.archGovernorId===s.governorId&&leader(g,s)?.hp>0&&standing(s);
}
function members(g,s,towns){
 if(!ready(g,s))return [];
 const active=(towns||assigned(g,s)).filter(large);
 return active.length>=2?active:[];
}
function activeSeat(g,s){
 const seat=capital(g,s);
 if(!seat||!large(s)||!ready(g,seat))return null;
 // A linked town already proves the two-town minimum.
 return seat!==s||g.settlements.some(t=>t.regionSeatId===seat.id&&large(t))?seat:null;
}
const mandate=seat=>Object.hasOwn(policies,seat.regionPolicy)?seat.regionPolicy:'balanced';
function policy(g,s){
 const seat=activeSeat(g,s);
 return seat?mandate(seat):null;
}
function bonus(g,s){
 const p=policy(g,s);
 return p?1.2*(policies[p].workshop||1):1;
}
function setPolicy(g,s,id){
 if(s.archGovernorId==null||!Object.hasOwn(policies,id))return fail('Choose an Arch Governor and a regional role.');
 s.regionPolicy=id;
 return report(g,s,regionName(s)+' now follows the '+policies[id].label+' mandate.');
}
const regionName=s=>typeof s.regionName==='string'&&s.regionName.trim()?s.regionName.slice(0,28):s.name+' Province';
function rename(g,s,value){
 const name=typeof value==='string'?value.trim().replace(/\s+/g,' '):'';
 if(s.archGovernorId==null||!name||name.length>28)return fail('Name the province in 1 to 28 characters.');
 s.regionName=name;
 return report(g,s,'Province renamed to '+name+'.');
}
function overview(g){
 return g.settlements.filter(s=>s.archGovernorId!=null).map((seat,i)=>{
  const towns=assigned(g,seat),active=members(g,seat,towns);
  const status=active.length?'Active':!standing(seat)?'Rebuild the Government Hall':
   !large(seat)?'Seat needs 100 residents':!ready(g,seat)?'Leader unavailable':'Link a second town with 100 residents';
  return {seat,members:towns,active,name:regionName(seat),governor:leader(g,seat),
   color:colors.includes(seat.regionColor)?seat.regionColor:colors[i%colors.length],
   policy:policies[mandate(seat)].label,status};
 });
}
function deputies(g,s){
 return window.ATSCities.eligible(g,s).filter(a=>a.id!==s.governorId&&a.state==='settled'&&
  !a.kingdomMission&&!a.armyOrder&&!a.captive&&!a.recoveryRemaining&&a.id!==s.leadershipCourse?.id);
}
function nominate(g,s,id){
 if(s.archGovernorId==null)return fail('Only an Arch Governor can name a deputy.');
 if(id==null||id===''){
  delete s.archDeputyId;
  return report(g,s,'The province will dissolve on loss of the Arch Governor.');
 }
 const a=deputies(g,s).find(a=>match(a.id,id));
 if(!a)return fail('Choose a qualified resident at home.');
 s.archDeputyId=a.id;
 return report(g,s,'Deputy appointed. They inherit office if available when the Arch Governor falls.');
}
function succeed(g,s){
 // Manual dismissal or replacement always takes precedence over succession.
 if(s.archDeputyId==null||s.archGovernorId!==s.governorId||leader(g,s)?.hp>0)return false;
 const a=deputies(g,s).find(a=>a.id===s.archDeputyId);
 if(!a||a.outfit?.body!=='heavyArmor'&&!g.equipment.fitItem(a,'heavyArmor'))return false;
 if(s.regionalExpedition)window.ATSRegionalForces?.recall(g,s);
 s.archGovernorId=s.governorId=a.id;
 delete s.archDeputyId;
 s._jobsAt=s._staffAt=0;
 g.kingdom.event(s,'succession','The deputy has taken office as Arch Governor of '+regionName(s)+'.');
 return true;
}
function choices(g,s){
 return g.settlements.filter(t=>t!==s&&large(t)&&!capital(g,t));
}
function promote(g,s,id){
 if(capital(g,s))return fail('This village already belongs to a region.');
 if(!large(s)||!standing(s))return fail('Complete a Government Hall in a village with at least 100 residents.');
 const a=leader(g,s);
 if(!a||a.hp<=0||a.settlementId!==s.id||a.kingdomMission||a.divisionId)return fail('Appoint a resident governor who is available at home.');
 const other=choices(g,s).find(t=>match(t.id,id));
 if(!other)return fail('Choose another independent village with at least 100 residents.');
 if(a.outfit?.body!=='heavyArmor'&&!g.equipment.fitItem(a,'heavyArmor'))return fail('The governor could not receive heavy armor.');
 const provinces=overview(g),used=new Set(provinces.map(p=>p.color));
 s.regionColor=colors.find(color=>!used.has(color))||colors[provinces.length%colors.length];
 s.archGovernorId=a.id;
 other.regionSeatId=s.id;
 return report(g,s,'Arch Governor promoted. '+other.name+' joined the region.');
}
function attach(g,s,id){
 if(!ready(g,s))return fail('Restore the regional seat first.');
 const other=choices(g,s).find(t=>match(t.id,id));
 if(!other)return fail('Choose an independent village with at least 100 residents.');
 other.regionSeatId=s.id;
 return report(g,s,other.name+' joined the region.');
}
function detach(g,s,id){
 const other=assigned(g,s).find(t=>t!==s&&match(t.id,id));
 if(!other)return fail('Choose a linked village.');
 delete other.regionSeatId;
 return report(g,s,other.name+' left the region.');
}
function transfer(g,s,id,targetId){
 const town=assigned(g,s).find(t=>t!==s&&match(t.id,id));
 const target=g.settlements.find(t=>t!==s&&match(t.id,targetId));
 if(!town||!large(town)||!target||!ready(g,target))return fail('Choose a linked town of 100 residents and another working seat.');
 town.regionSeatId=target.id;
 return report(g,target,town.name+' now belongs to '+regionName(target)+'.');
}
function dissolve(g,s){
 if(s.archGovernorId==null)return fail('No region is seated here.');
 if(s.regionalExpedition)window.ATSRegionalForces?.recall(g,s);
 for(const t of assigned(g,s))delete t.regionSeatId;
 delete s.archGovernorId;
 delete s.archDeputyId;
 delete s.regionName;
 delete s.regionPolicy;
 delete s.regionColor;
 return report(g,s,'Regional command ended. Villages retain their local orders.');
}
const base=ATSKingdom.prototype.modifiers;
ATSKingdom.prototype.modifiers=function(s){
 const m=base.call(this,s),p=policies[policy(this.game,s)];
 if(!p)return m;
 return {...m,food:m.food*1.2*(p.food||1),construction:m.construction*1.2*(p.construction||1),
  workshop:1.2*(p.workshop||1),defense:m.defense*(p.defense||1),training:m.training*(p.training||1),
  scout:m.scout*(p.scout||1),growth:m.growth*(p.growth||1),recovery:m.recovery*(p.recovery||1)};
};
window.ATSRegions={hall,build,candidates,train,tick,capital,assigned,members,bonus,choices,promote,attach,detach,dissolve,
 policies,policy,setPolicy,mandate,ready,standing,overview,rename,deputies,nominate,succeed,transfer};
})();
