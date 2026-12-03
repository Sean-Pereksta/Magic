/* Extend native settlement development, resident jobs, supply missions and saves. */
(()=>{
'use strict';
const K=ATSKingdom.prototype,R=ATSRenderer.prototype;
Object.assign(ATSKingdomFocus,{
 orchard:{label:'Fruit terraces',description:'Grow 55% more food. Extra workers tend the harvest.',food:1.55,ratios:{forager:.45,builder:.14,lumber:.08,gardener:.17,cook:.05,hauler:.04,caretaker:.03}},
 academy:{label:'Elders’ academy',description:'Double training speed and 15% faster recovery.',training:2,recovery:1.15},
 guild:{label:'Builders’ guild',description:'50% faster construction with extra builders and woodcutters.',construction:1.5,ratios:{forager:.29,builder:.34,lumber:.17,gardener:.05,cook:.03,hauler:.04,caretaker:.02}}
});
const wonders={
 tree:['Ancestor tree','growth',1.2,'20% faster family growth'],
 hall:['Council hall','construction',1.2,'20% faster construction'],
 idol:['Silverback statue','training',1.25,'25% faster training']
};
const eligible=(g,s)=>(g.settlementMembers.get(s.id)||[]).filter(a=>a.hp>0&&a.state!=='young'&&!a.kingdomMission&&!a.divisionId&&
 (a.champion||a.general||a.veteran||a.trainingLevel>=2));
const active=(g,key)=>g.settlements.some(s=>s.population>0&&s.monument===key);
function build(g,s,key){
 if(!Object.hasOwn(wonders,key)||s.monument||active(g,key)||s.population<40||s.wood<120||s.food<80+s.population*1.5)return false;
 s.wood-=120;s.food-=80;s.monument=key;
 g.kingdom.event(s,'monument',wonders[key][0]+' dedicated. Every inhabited village benefits.');
 return true;
}
const mods=K.modifiers,available=K.available,tick=K.tick;
K.modifiers=function(s){
 const m={...mods.call(this,s)};
 for(const [key,[,field,factor]] of Object.entries(wonders))if(active(this.game,key))m[field]*=factor;
 if(s.governorId!=null)m.construction*=1.1;
 return m;
};
K.available=function(s){return available.call(this,s).filter(a=>a.id!==s.governorId)};
function govern(g,s){
 if(s.governorId==null)return;
 if(!eligible(g,s).some(a=>a.id===s.governorId)){
  s.governorId=null;s.policy=s.preGovernorPolicy||'balanced';s.expeditionSettings.priority=s.preGovernorPriority||'balanced';s._jobsAt=0;
  g.kingdom.event(s,'vacancy','The governor’s seat is vacant.');return;
 }
 const policy=s.attack?'fortify':s.food<2*s.population?'forage':s.housing<=s.population+2?'balanced':s.population>=18?'fortify':'balanced';
 if(s.policy!==policy){s.policy=policy;s._jobsAt=0}
 const priority=policy==='forage'?'food':s.wood<30?'wood':'balanced';
 if(s.expeditionSettings.priority!==priority)s.expeditionSettings.priority=priority;
 // Keep one spare family home in the ordinary construction queue.
 if(!s.attack&&s.projects&&s.housing<=s.population+4&&s.wood>=30&&s.food>2*s.population&&
    !s.projects.some(p=>!p.done&&['hut','longhouse','canopyHut'].includes(p.kind)))g.colonies.queue(s,'hut');
}
function trade(g,s){
 if(!s.routeTo)return;
 const dest=g.settlement(s.routeTo);
 if(!dest||!dest.population||dest===s){s.routeTo=null;s.routeStatus='Destination lost';return}
 if(s.kingdomMissions.some(m=>m.kind==='supply'&&m.status==='traveling')){s.routeStatus='Carriers traveling';return}
 if(s.attack||dest.attack){s.routeStatus='Waiting for safety';return}
 if(g.time<(s.nextTrade||0)){s.routeStatus='Next crossing in '+Math.ceil(s.nextTrade-g.time)+'s';return}
 if(s.food<2*s.population+10||g.kingdom.available(s).length<5){s.routeStatus='Waiting for five available adults and a food surplus';return}
 if(dest.food>=g.colonies.foodCapacity(dest)*.9){s.routeStatus='Destination stores full';return}
 const result=g.kingdom.sendSupplies(s.id,dest.id);
 s.routeStatus=result.ok?'Carriers dispatched':result.reason;
 s.nextTrade=g.time+(result.ok?90:15);
}
K.tick=function(s){
 const result=tick.call(this,s),g=this.game;
 if(g.time>=(s.nextCouncil||0)){
  s.nextCouncil=g.time+5;govern(g,s);if(s.population)trade(g,s);
 }
 return result;
};
const mount=ATSKingdomUI.mountRow;
ATSKingdomUI.mountRow=function(g,s,row,opts={}){
 mount(g,s,row,opts);
 const make=(p,t,label,cls)=>{const e=document.createElement(t);e.textContent=label||'';if(cls)e.className=cls;p.append(e);return e};
 const box=make(row,'section','','kingdom-controls'),d=g.colonies.development(s);
 make(box,'strong',d.name+' '+d.roman+' · Village council');
 const note=t=>make(box,'p',t,'kingdom-detail');
 const change=()=>opts.onChange?.();
 function select(label,items,current,fn){
  const wrap=make(box,'label',label+' '),menu=make(wrap,'select');
  for(const [id,title] of items){const o=make(menu,'option',title);o.value=id;o.selected=String(current??'')===String(id)}
  menu.onchange=()=>{fn(menu.value);change()};
 }
 const people=eligible(g,s);
 select('Governor',[['','Manual rule'],...people.map(a=>[a.id,window.ATSLineage?.name?.(a)||a.name||a.species+' '+a.id])],s.governorId,id=>{
  const leader=people.find(a=>String(a.id)===id);
  if(s.governorId==null){s.preGovernorPolicy=s.policy;s.preGovernorPriority=s.expeditionSettings.priority}
  s.governorId=leader?.id??null;
  if(!leader){s.policy=s.preGovernorPolicy||'balanced';s.expeditionSettings.priority=s.preGovernorPriority||'balanced'}
  govern(g,s);s._jobsAt=0;
 });
 note('Choose a resident veteran, general, champion or level 2 trainee. Governors plan spare housing, adjust work and gathering priorities, stay home on supply runs and speed construction by 10%.');
 select('Regular deliveries',[['','Off'],...g.settlements.filter(t=>t!==s&&t.population).map(t=>[t.id,t.name])],s.routeTo,id=>{
  s.routeTo=g.settlements.find(t=>String(t.id)===id)?.id??null;s.routeStatus=s.routeTo?'Preparing route':'';s.nextTrade=0;
 });
 note((s.routeStatus?s.routeStatus+' · ':'')+'Carriers take surplus food and timber at most once every 90 seconds. Choose a return route at the other village for two-way trade.');
 make(box,'strong','Great monuments');
 if(s.monument&&wonders[s.monument])note(wonders[s.monument][0]+' · '+wonders[s.monument][3]+' throughout the kingdom.');
 else{
  note('One permanent monument per village. Requires 40 residents, 120 timber and 80 food above a reserve of 1.5 per resident. Each blessing applies once across the kingdom.');
  for(const [key,[title,,,effect]] of Object.entries(wonders)){
   const b=make(make(box,'div','','kingdom-actions'),'button',(active(g,key)?'Dedicated elsewhere · ':'Build ')+title+' · '+effect,'button');
   b.type='button';b.disabled=active(g,key)||s.population<40||s.wood<120||s.food<80+s.population*1.5;
   b.onclick=()=>{if(!build(g,s,key))opts.feedback?.('Check monument requirements.');change()};
  }
 }
};
const oval=(c,x,y,w,h,color)=>{c.fillStyle=color;c.beginPath();c.ellipse(x,y,w,h,0,0,Math.PI*2);c.fill()};
const ape=R.drawApe;
// Keep the same painted actor and equipment through every leisure pose.
function leisure(a){
 if(a.hp<=0||!a.settlementId||a.kingdomMission||a.attackTimer>0||a.hitTimer>0||a.blastReaction)return '';
 if(a.activity==='playing')return 'play';
 if(a.moving)return '';
 if(['rest','resting','sleeping'].includes(a.activity))return 'sleep';
 if(['social','socializing','groom','grooming'].includes(a.activity))return 'talk';
 return '';
}
R.drawApe=function(c,a,...args){
 const pose=args[0]?'':leisure(a),t=this.reducedMotion?0:(this.time||0)+(a.phase||0),small=a.state==='young';
 if(pose){
  c.save();
  if(pose==='sleep'){

   const f=this.reducedMotion?.5:(t*.36)%1;
   c.fillStyle='#e2f1da';c.font='bold 11px system-ui';c.globalAlpha*=Math.sin(Math.PI*f);
   c.fillText('z',10+f*7,-(small?26:38)-f*15);
   c.restore();c.save();c.rotate(-.15);c.scale(1.03,.64+.027*Math.sin(t*2.2));
  }else if(pose==='talk'){
   const y=small?-37:-58;
   if(t%4<2.6){
    oval(c,11,y,11,6,'#f5e9bd');oval(c,5,y+5,2,2,'#f5e9bd');
    for(let i=0;i<3;i++)oval(c,6+i*5,y-Math.sin(t*7-i),1.1,1.1,'#405746');
   }
   c.rotate(.048*Math.sin(t*4));c.scale(1,1+.035*Math.sin(t*6));
  }else{
   const f=1-Math.abs((t*1.1)%2-1),h=4*f*(1-f),hop=Math.max(0,Math.sin(t*6.91))*5;
   oval(c,0,2,10,3,'#17241855');
   const x=-12+24*f,y=-14-24*h;
   window.ATSPainted?.draw(c,16,x,y+4,11,10);
   c.translate(0,-hop);c.rotate(.085*Math.sin(t*6.91));
  }
 }
 const result=ape.call(this,c,a,...args);
 if(pose)c.restore();
 if(a.hp>0&&((a.kingdomMission?.kind==='supply'&&!a.kingdomMission.returning)||['gardener','forager','cook'].includes(a.job)&&a.moving)){
  c.save();c.translate(9,-8+Math.sin((this.time||0)*9)*1.3);
  if(!a.carrying&&!a._carryingWood)window.ATSPainted?.draw(c,19,0,4,19,19);
  c.restore();
 }
 return result;
};
window.ATSCities={build,eligible,trade,govern,leisure};
})();

