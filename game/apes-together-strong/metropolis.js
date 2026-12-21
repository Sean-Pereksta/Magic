/* Architecture follows the highest population milestone ever reached.
   Keep the five military development tiers independent from city technology. */
(()=>{
'use strict';
const K=ATSKingdom.prototype,S=ATSSettlements.prototype,R=ATSRenderer.prototype;
const stages=[
 {name:'Woodland village',population:0,bonus:'Residential growth unlocks permanent architecture upgrades.'},
 {name:'Bronze township',population:60,bonus:'10% more storage and 10% faster building.'},
 {name:'Iron city',population:140,bonus:'20% more storage, 20% faster building and 10% more food production.'},
 {name:'Solar capital',population:300,bonus:'30% more storage, 30% faster building and 20% more food production.'}
];
function level(s){
 const n=s?.population||0;
 return Math.max(Math.min(3,Math.max(0,s?.cityTech|0)),n>=300?3:n>=140?2:n>=60?1:0);
}
function info(s){
 const tier=level(s),stage=stages[tier];
 return {...stage,tier,population:s.population||0,next:stages[tier+1]||null};
}
const tick=K.tick,mods=K.modifiers;
K.tick=function(s){
 const t=level(s);
 if(t>(s.cityTech||0)){
  s.cityTech=t;
  this.event(s,'architecture'+t,s.name+' is now a '+stages[t].name+'. '+stages[t].bonus);
 }
 return tick.call(this,s);
};
K.modifiers=function(s){
 const m=mods.call(this,s),t=level(s);
 return {...m,construction:m.construction*(1+t*.1),food:m.food*(1+Math.max(0,t-1)*.1)};
};
for(const key of ['woodCapacity','foodCapacity']){
 const original=S[key];
 S[key]=function(s){return Math.round(original.call(this,s)*(1+level(s)*.1))};
}
window.ATSMetropolis={info,stages};
const paint=(c,i,x,y,w,h)=>window.ATSPainted?.draw(c,i,x,y,w,h);
function existing(c,key,x,y,w,h){
 const a=window.ATSVisualAssets,f=a?.manifest?.settlements?.village?.[key],im=f&&a.get(f.atlas);
 if(!im)return false;
 const [, ,sw,sh]=f.rect,k=Math.min(w/sw,h/sh);
 c.drawImage(im,...f.rect,x-f.anchor[0]*k,y-f.anchor[1]*k,sw*k,sh*k);
 return true;
}
const ground=R.drawSettlementGround,lodge=R.drawSettlement,hut=R.drawHut,prop=R.drawSettlementProp,project=R.drawConstruction;
R.drawSettlementGround=function(g,view){
 const owners=this.cityOwners??=new WeakMap();
 for(const s of g.settlements||[]){
  if(Math.hypot(s.x-g.king.x,s.y-g.king.y)>view+(s.radius||300)+180)continue;
  for(const list of [s.huts,s.structures,s.facilities,s.projects])if(list)for(const o of list)owners.set(o,s);
 }
 return ground.call(this,g,view);
};
function condition(r,c,o,w,h){
 if(!o)return;
 r.drawArtworkDamage?.(c,o,w*.65,h*.6);
 if(o.maxHp&&o.hp>0&&o.hp<o.maxHp)r.health(c,o.hp/o.maxHp,-h*.89,38,'#c4c894');
}
R.drawSettlement=function(c,s){
 if(s.lodge?.hp===0)return this.drawRubble(c,s.lodge);
 const t=level(s),old=s.expansionLevel>=2?2:s.expansionLevel>=1||s.level>=3?1:0;
 const w=t?152+t*14:[102,148,175][old],h=w;
 const main=t?'centre':['hut','lodge','warLodge'][old];
 const core=window.ATSProvinceArt?.home(c,main,0,6,w,h,t,Math.floor(s.x+s.y),this);
 if(!core&&!(t&&paint(c,(t-1)*5,0,16,w,h))&&!existing(c,['hut','lodge','warLodge'][old],0,6,w,h))return lodge.call(this,c,s);
 condition(this,c,s.lodge,w,h);
 if(s.population){
  const f=this.reducedMotion?1:1+.045*Math.sin(this.time*8);
  const fx=core?w*.35:0;
  paint(c,23,fx,25,31,34*f);
  if(core&&this.detailLevel<2&&!this.reducedMotion){
   const time=this.time;
   c.save();
   for(let i=0;i<4;i++){
    const age=(time*.38+i*.25)%1;
    c.globalAlpha=.23*(1-age);
    c.fillStyle=i%2?'#d6d3c4':'#ede1c5';
    c.beginPath();c.ellipse(fx+age*9+Math.sin(time*2+i)*3,7-age*36,2+age*5,4+age*7,0,0,Math.PI*2);c.fill();
   }
   c.restore();
  }
  if(this.detailLevel<3)this.glow(c,fx,13,22,'238,157,67',.15);
  if(s.food>0)paint(c,16,-w*.34,17,Math.min(36,15+Math.sqrt(s.food)),28);
  if(s.routeTo||s.kingdomMissions?.some(m=>m.kind==='supply'&&m.status==='traveling'))paint(c,24,-w*.55,17,62,55);
  const monument={tree:20,hall:21,idol:22}[s.monument];
  if(monument!=null)paint(c,monument,w*.52,28,85,104);
  if(s.projects?.some(p=>!p.done&&/Expansion$/.test(p.kind)))paint(c,17,w*.23,25,35,28);
 }
 if(s.attack){
  c.save();c.font='700 10px system-ui';c.textAlign='center';c.fillStyle='#eda282';
  c.fillText(s.name||'Ape village',0,-h-3);c.fillText('UNDER ATTACK',0,-h-17);c.restore();
 }
 if(s.maxDefense>0)this.health(c,(s.defense||0)/s.maxDefense,30,55,'#9db899');
};
R.drawHut=function(c,o){
 const t=level(this.cityOwners?.get(o)),w=o.kind==='canopyHut'?116:o.kind==='longhouse'?101:80;
 const variant=Math.abs(Math.round(o.x*13+o.y*23));
 if(!t||o.hp<=0||o.stage<4||!(window.ATSProvinceArt?.home(c,o.kind||'hut',0,6,w,w,t,variant,this)||paint(c,(t-1)*5+1,0,10,w,w)))return hut.call(this,c,o);
 condition(this,c,o,w,w);
};
R.drawSettlementProp=function(c,o){
 const s=this.cityOwners?.get(o),t=level(s),kind=o.kind||o.type;
 if(o.stage<4)return this.drawConstruction(c,o);
 if(o.hp<=0)return this.drawRubble(c,o);
 if(kind==='wood'||kind==='lumber'){
  const stock=s?.wood??30;
  const w=Math.min(69,42+Math.sqrt(stock));
  if(stock>0&&!window.ATSProvinceArt?.home(c,kind,0,5,w,52,t,0,this))paint(c,15,0,12,w,52);
  return;
 }
 if(kind==='food'){
  if((!s||s.food>0)&&!window.ATSProvinceArt?.home(c,kind,0,5,75,71,t,Math.floor(o.x+o.y),this))paint(c,16,0,12,65,55);
  return;
 }
 // A commissioned tower keeps its actual upgrade tier as the city grows.
 if(this.villageTowerFrame?.(o))return prop.call(this,c,o);
 const col={workShelter:2,workshop:2,storage:3,lookout:4,spearTower:4}[kind];
 if(!t||!col||!(window.ATSProvinceArt?.home(c,kind,0,6,95,col===4?145:97,t,Math.floor(o.x+o.y),this)||paint(c,(t-1)*5+col,0,12,95,col===4?145:97))){
  prop.call(this,c,o);
 }else{
  condition(this,c,o,95,col===4?145:97);
  const job=this._equipmentGame?.equipment?.queue?.find(j=>j.workshopId===o.id);
  if(job&&job.duration)this.health(c,Math.min(1,job.progress/job.duration),-99,55,'#e4bd74');
  if(this.time-(o.lastShot??-10)<.2)this.glow(c,6,-88,18,'229,205,119',.2);
 }
 if(kind==='storage'&&s){
  if(s.food>0)paint(c,16,-24,17,36,27);
  if(s.wood>0)paint(c,15,20,18,32,24);
 }
 if(col===2)paint(c,t>=2?18:17,26,15,29,24);
 if((kind==='garden'||kind==='orchard')&&s?.food>0)paint(c,19,20,15,23,20);
};
R.drawConstruction=function(c,p){
 if(p.kind==='lumber'||p.kind==='wood'){paint(c,15,0,8,46,35);return}
 const result=project.call(this,c,p);
 if(['upgradeBarrier','towerUpgrade','repairBarrier','repairFacility'].includes(p.kind))return result;
 if(p.stage<4&&!p.done)paint(c,p.stage>=2?17:15,-22,10,27,23);
 return result;
};
})();
