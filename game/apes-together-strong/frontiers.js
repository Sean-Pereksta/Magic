/* Regional specialties overlay existing roles. Preserve roster budgets, duty
   orders and difficulty. An actor keeps their origin when crossing a border. */
(()=>{
'use strict';
const zones={};
function define(habitat,id,name,behavior,field,factor,perk){
 zones[habitat]=Object.freeze({habitat,id,name,behavior,field,factor,perk});
}
define('Rainforest','canopy','Canopy ranger','Moves quickly through forest and recovers under tree cover after leaving combat.','growth',1.16,'16% faster family growth');
define('Bamboo groves','bamboo','Bamboo runner','Sprints in short bursts when pursuing or searching. Slows between bursts.','construction',1.25,'25% faster construction');
define('Flooded marsh','reed','Reed wader','Moves rapidly through marshes even in storms. Slower on dry land.','recovery',1.25,'25% faster recovery');
define('Snow country','frost','Frost sentinel','Recovers gradually on snow after six seconds without taking damage.','defense',.86,'14% less damage to nearby residents');
define('Mountain valley','slate','Slate guard','Moves slowly but resists damage while standing still.','training',1.22,'22% faster training');
define('Lost city','ash','Ash engineer','Restores nearby damaged human structures, including walls. Cannot rebuild ruins.','scout',1.3,'30% wider village scouting');
define('Orchard meadows','orchard','Harvest runner','Shares provisions with one nearby wounded ally every ten seconds. Travels faster on farmland.','food',1.25,'25% more food');
const at=(w,x,y)=>zones[ATSHabitats.label(w,x,y)]||zones.Rainforest;
function enroll(g,h,site){
 if(h.frontierHome==='Bamboo groves'&&h.frontier==='canopy')h.frontier='bamboo';
 if(h.frontier!==undefined)return;
 const x=site?.x??h.homeX??h.x,y=site?.y??h.homeY??h.y;
 // Retain regular troops alongside local specialists. The first resident
 // represents the district even in a very small outpost.
 const first=site&&!site.localRecruit;
 if(first)site.localRecruit=h.id;
 if(!first&&ATSUtil.hash(g.seed+'|district|'+h.id)%100>=46){h.frontier=null;return}
 const z=at(g.world,x,y);
 h.frontier=z.id;h.frontierName=z.name;h.frontierHome=z.habitat;
 h.frontierReady=g.time+2+(ATSUtil.hash(h.id)%30)/10;
}
const P=ATSGame.prototype,F=ATSForces.prototype;
const make=P.makeHuman;
P.makeHuman=function(x,y,site,...rest){
 const h=make.call(this,x,y,site,...rest);enroll(this,h,site);return h;
};
const restore=ATSGame.fromJSON;
ATSGame.fromJSON=function(...args){
 const g=restore.apply(this,args);
 for(const h of g.humans)enroll(g,h,g.world.sites.get(h.siteId));
 for(const site of g.world.sites.values())for(const h of site.sleepingHumans||[])enroll(g,h,site);
 return g;
};
const pace=P.terrainPace;
P.terrainPace=function(a,t){
 const base=pace?.call(this,a,t)??1;
 if(!a.frontier)return base;
 if(a.frontierHome==='Bamboo groves'){
  if(!['combat','search','investigate'].includes(a.state))return base;
  return base*((this.time+(a.phase||0))%6<1.7?1.55:.91);
 }
 switch(a.frontier){
  case 'canopy':return base*(t.biome==='forest'?1.18:1);
  case 'reed':return t.biome==='wetland'&&!t.road?1.4:base*.92;
  case 'slate':return base*.84;
  case 'orchard':return base*(t.biome==='farmland'?1.18:1);
  default:return base;
 }
};
const armor=F.armor;
F.armor=function(h,damage,source){
 const d=armor.call(this,h,damage,source);
 return h.frontier==='slate'&&!h.moving?d*.8:d;
};
function pulse(g,h){
 if(!h.frontier||h.hp<=0||h._simTier===2||g.time<(h.frontierReady||0))return;
 h.frontierReady=g.time+2;
 let target,amount,cooldown=4;
 if(h.frontier==='frost'||h.frontierHome==='Rainforest'){
  if(h.hp>=h.maxHp||g.time-(h.lastHit??-100)<6)return;
  if(h.frontier==='frost'){
   if(at(g.world,h.x,h.y).id!=='frost')return;
   amount=5;
  }else{
   if(h.state==='combat'||!g.world.getObjects(h.x,h.y,68).some(o=>o.type==='tree'&&!o.dead&&Math.hypot(o.x-h.x,o.y-h.y)<68))return;
   amount=4;
  }
  target=h;
 }else if(h.frontier==='orchard'){
  let lowest=1;
  for(const ally of g.humanGrid.near(h.x,h.y,82)){
   if(ally===h||ally.hp<=0||ally.hp/ally.maxHp>=lowest||Math.hypot(ally.x-h.x,ally.y-h.y)>82)continue;
   if(!g.world.lineClear(h.x,h.y,ally.x,ally.y))continue;
   lowest=ally.hp/ally.maxHp;target=ally;
  }
  amount=10;cooldown=10;
 }else if(h.frontier==='ash'){
  target=g.world.getObjects(h.x,h.y,94).find(o=>!o.dead&&o.hp>0&&o.hp<o.maxHp&&
   (o.faction==='human'||h.siteId&&o.siteId===h.siteId)&&
   ['wall','gate','barracks','tower','generator','humanBarricade','heavyBarricade','fieldBarricade'].includes(o.type)&&
   Math.hypot(o.x-h.x,o.y-h.y)<=94);
  amount=15;cooldown=9;
 }
 if(!target)return;
 const delta=Math.min(amount,target.maxHp-target.hp);
 target.hp+=delta;h.frontierReady=g.time+cooldown;
 g.effect('text',target.x,target.y,{text:(h.frontier==='ash'?'Repair +':'+')+Math.ceil(delta),color:'#bfe6aa',life:.9});
}
const simulate=P.simulateActor;
P.simulateActor=function(a,dt,kind){
 const elapsed=simulate.call(this,a,dt,kind);
 if(kind==='human'&&elapsed&&a.frontier&&!this.blastActive(a)&&!a.siegeTransition)pulse(this,a);
 return elapsed;
};
const K=ATSKingdom.prototype,mods=K.modifiers;
K.modifiers=function(s){
 const m={...mods.call(this,s)};
 if(!s._habitat||s._habitatX!==s.x||s._habitatY!==s.y){
  s._habitat=at(this.game.world,s.x,s.y).habitat;s._habitatX=s.x;s._habitatY=s.y;
 }
 const z=zones[s._habitat];m[z.field]*=z.factor;return m;
};
window.ATSFrontiers={at,zones,enroll,pulse};
if(!window.ATSChampionsUI)return;
const U=ATSChampionsUI.prototype,update=U.update;
U.update=function(...args){
 const result=update.apply(this,args),g=this.getGame();
 if(!g||!this.root?.isConnected)return result;
 if(!this.frontierGuide?.isConnected){
  const guide=this.frontierGuide=document.createElement('details');
  guide.className='champion-roster';guide.style.cssText='padding:12px;margin:10px 0;background:#102823;color:#d8e7cf;border-radius:10px';
  guide.append(document.createElement('summary'));
  for(const z of Object.values(zones)){
   const row=document.createElement('p'),title=document.createElement('strong');
   title.textContent=z.habitat+' • '+z.perk;title.style.color='#eec987';
   const portrait=document.createElement('img'),idx=window.ATSPainted?.names.indexOf(z.id);
   portrait.width=66;portrait.height=66;portrait.style.cssText='float:left;margin:0 12px 4px 0';
   const src=window.ATSPainted?.icon(25+5*idx);if(src)portrait.src=src;
   row.style.cssText='min-height:74px;line-height:1.45;clear:both';
   const action=window.ATSFrontierActions?.descriptions?.[z.id]||'';
   const name=document.createElement('strong');name.textContent=z.name;name.style.color='#fff4d1';
   row.append(portrait,title,document.createElement('br'),name,' · '+action,document.createElement('br'),z.behavior);guide.append(row);
  }
  this.root.before(guide);
 }
 const z=at(g.world,g.king.x,g.king.y),label='Regional guide • '+z.habitat+' • '+z.name;
 if(this.frontierGuide.firstChild.textContent!==label)this.frontierGuide.firstChild.textContent=label;
 return result;
};
})();
