// One resident per town studies alongside normal work. The settlement owns the
// paid course so saving, changing governors and loading cannot charge twice.
(()=>{
'use strict';
const FOOD=120, WOOD=80, DURATION=90;
const name=a=>window.ATSLineage?.name(a)||a.name||a.species||String(a.id);
const qualified=a=>a.trainingLevel>=2||a.champion||a.general||a.veteran;
const home=(s,a)=>a.state==='settled'&&!a.kingdomMission&&!a.divisionId&&!(a.recoveryRemaining>0)&&
 Math.hypot(a.x-s.x,a.y-s.y)<=s.radius+40;
const candidates=(g,s)=>(g.settlementMembers.get(s.id)||[]).filter(a=>
 a.hp>0&&a.settlementId===s.id&&a.id!==s.governorId&&!qualified(a)&&home(s,a));
function start(g,s,id){
 if(s.governorCourse)return {ok:false,reason:'One resident can study at a time.'};
 const a=candidates(g,s).find(p=>String(p.id)===String(id));
 if(!a)return {ok:false,reason:'Choose an unqualified adult who is home and free of company orders.'};
 if(s.attack)return {ok:false,reason:'Wait until the attack ends.'};
 if(!(s.food>=FOOD&&s.wood>=WOOD))return {ok:false,reason:'Save '+FOOD+' food and '+WOOD+' timber for tuition.'};
 s.food-=FOOD;s.wood-=WOOD;
 s.governorCourse={id:a.id,progress:0};
 g.kingdom.event(s,'course',name(a)+' began governor training.','green',0);
 return {ok:true};
}
function cancel(g,s,reason='Training cancelled.'){
 const course=s.governorCourse;
 if(!course)return {ok:false,reason:'No active course.'};
 delete s.governorCourse;
 const remaining=Math.max(0,Math.min(1,(DURATION-course.progress)/DURATION));
 const food=Math.max(0,Math.min(Math.floor(FOOD*remaining),Math.floor(g.colonies.foodCapacity(s)-s.food)));
 const wood=Math.max(0,Math.min(Math.floor(WOOD*remaining),Math.floor(g.colonies.woodCapacity(s)-s.wood)));
 s.food+=food;s.wood+=wood;
 g.kingdom.event(s,'course',reason+' Returned '+food+' food and '+wood+' timber.','gold',0);
 return {ok:true};
}
function advance(g,s){
 const course=s.governorCourse;
 if(!course)return;
 const a=g.apesById.get(course.id);
 if(!a||a.hp<=0||a.settlementId!==s.id)return cancel(g,s,'The trainee is no longer a resident.');
 if(qualified(a))return cancel(g,s,name(a)+' qualified through other experience.');
 if(s.attack||!home(s,a))return;
 course.progress+=g.kingdom.modifiers(s).training||1;
 if(course.progress<DURATION)return;
 delete s.governorCourse;
 g.applyTraining(a,2);
 a.trainingProgress=0;
 g.kingdom.event(s,'course',name(a)+' reached level 2. Choose Appoint in the Governor panel to give them office.','gold',0);
}
const K=ATSKingdom.prototype,tick=K.tick;
K.tick=function(s){
 const result=tick.call(this,s);
 advance(this.game,s);
 return result;
};
// Keep automated supply and gathering missions from repeatedly delaying study.
for(const method of ['available','expeditionWorkers']){
 const original=K[method];
 K[method]=function(s){
  const people=original.call(this,s);
  return s.governorCourse?people.filter(a=>a.id!==s.governorCourse.id):people;
 };
}
function panel(g,s,change,el,button){
 const box=el('details','gov-work gov-order'),course=s.governorCourse;
 box.open=!!course;
 box.append(el('summary','','Train a governor candidate'));
 if(course){
  const a=g.apesById.get(course.id),bar=el('progress');
  bar.max=DURATION;bar.value=course.progress;bar.setAttribute('aria-label','Governor training');
  const status=s.attack?'Paused during attack':!a||!home(s,a)?'Waiting for the resident to return':'Studying';
  box.append(el('strong','',(a?name(a):'Trainee')+' · '+status),bar,
   el('small','',Math.floor(course.progress*100/DURATION)+'% complete. Resume play to advance. Cancelling returns unused tuition up to storage capacity.'),
   button('Cancel training',()=>change(cancel(g,s))));
  return box;
 }
 box.append(el('p','','Spend '+FOOD+' food and '+WOOD+' timber to train one adult to level 2. At normal speed this takes '+DURATION+' seconds of village life. Appoint the graduate when you are ready.'));
 const people=candidates(g,s);
 if(!people.length){
  box.append(el('small','','No unqualified adults are currently home and free of company orders.'));
  return box;
 }
 const label=el('label','','Resident to train'),menu=el('select');
 for(const a of people)menu.add(new Option(name(a)+' · '+a.species+' · Level '+(a.trainingLevel||0)+' · '+a.id,a.id));
 label.append(menu);
 const enroll=button('Pay tuition and start training',()=>change(start(g,s,menu.value)));
 enroll.disabled=!!s.attack||s.food<FOOD||s.wood<WOOD;
 box.append(label,enroll);
 if(enroll.disabled)box.append(el('small','',s.attack?'Wait until the village is safe.':
  'Still needed · '+Math.max(0,FOOD-Math.floor(s.food))+' food and '+Math.max(0,WOOD-Math.floor(s.wood))+' timber.'));
 return box;
}
window.ATSGovernorTraining={start,cancel,advance,candidates,panel};
})();
