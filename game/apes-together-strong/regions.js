/* Store only IDs and course progress on settlements. Re-evaluate eligibility
   from live settlements so losses suspend bonuses without erasing the charter. */
(()=>{
'use strict';
const minimum=100,kind='governmentHall';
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
 if(s.archGovernorId!=null&&(s.archGovernorId!==s.governorId||!(leader(g,s)?.hp>0)))dissolve(g,s);
 if(s.regionSeatId!=null&&!capital(g,s))delete s.regionSeatId;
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
function members(g,s){
 if(!ready(g,s))return [];
 const active=assigned(g,s).filter(large);
 return active.length>=2?active:[];
}
function bonus(g,s){
 const seat=capital(g,s);
 if(!seat||!large(s)||!ready(g,seat))return 1;
 // A linked town already proves the two-town minimum.
 return seat!==s||g.settlements.some(t=>t.regionSeatId===seat.id&&large(t))?1.2:1;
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
function dissolve(g,s){
 if(s.archGovernorId==null)return fail('No region is seated here.');
 for(const t of assigned(g,s))delete t.regionSeatId;
 delete s.archGovernorId;
 return report(g,s,'Regional command ended. Villages retain their local orders.');
}
const base=ATSKingdom.prototype.modifiers;
ATSKingdom.prototype.modifiers=function(s){
 const m=base.call(this,s),factor=bonus(this.game,s);
 return factor===1?m:{...m,food:m.food*factor,construction:m.construction*factor,workshop:factor};
};
window.ATSRegions={hall,build,candidates,train,tick,capital,assigned,members,bonus,choices,promote,attach,detach,dissolve};
})();
