/* Build the city around the original lodge. Districts use actual completed
   buildings and residents. Their streets sit beneath the usual depth pass. */
(()=>{
'use strict';
const districts={
 homes:{name:'Canopy quarter',angle:3.9,stone:1,kinds:['hut','longhouse','canopyHut','nursery']},
 terraces:{name:'Fruit terraces',angle:1.1,stone:3,kinds:['garden','orchard']},
 market:{name:'Market square',angle:.34,stone:2,kinds:['storage','cooking']},
 forge:{name:'Foundry row',angle:2.65,stone:0,kinds:['workShelter','workshop']},
 muster:{name:'Parade ground',angle:5.36,stone:1,kinds:['training','rallyGrove']}
};
const districtOf=new Map();
for(const [key,d] of Object.entries(districts))for(const kind of d.kinds)districtOf.set(kind,key);

// Visit precisely the original ring slots, starting nearest the quarter and
// alternating sides. The survey still owns clearing, lane gaps and retries.
function plotAngle(s,kind,search,slots,seed){
 const district=Number.isFinite(search.bearing)?{angle:search.bearing}:districts[districtOf.get(kind)];
 if(!district)return;
 const first=seed%997/997*Math.PI*2,step=Math.PI*2/slots;
 const center=Math.round((district.angle-first)/step);
 const offset=search.slot%2?(search.slot+1)/2:-search.slot/2;
 return first+((center+offset)%slots+slots)%slots*step;
}
const tier=s=>window.ATSMetropolis.info(s).tier;
const complete=o=>o.hp>0&&!o.dead&&(o.stage??4)>=4;
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const tile=24,span=10;
function plan(s){
 const groups=new Map(),seen=new Set(),quarters=new Map();
 for(const list of [s.huts,s.structures,s.facilities]){
  for(const o of list||[]){
   if(!complete(o)||seen.has(o.id))continue;
   if(o.districtId){
    if(!quarters.has(o.districtId))quarters.set(o.districtId,[]);
    quarters.get(o.districtId).push(o);
    seen.add(o.id);
    continue;
   }
   const key=districtOf.get(o.kind||'hut');
   if(!key)continue;
   seen.add(o.id);
   if(!groups.has(key))groups.set(key,[]);
   groups.get(key).push(o);
  }
 }
 const blocks=new Map();
 function pave(x,y,stone,priority){
  const i=Math.round((x-s.x)/tile),j=Math.round((y-s.y)/tile);
  const bx=Math.floor(i/span),by=Math.floor(j/span),id=bx+','+by;
  if(!blocks.has(id))blocks.set(id,{bx,by,cells:new Map()});
  const cells=blocks.get(id).cells,k=(i-bx*span)*span+j-by*span;
  if((cells.get(k)?.priority??-1)<priority)cells.set(k,{i,j,stone,priority});
 }
 function courtyard(o,r,stone){
  for(let u=-r;u<=r;u++)for(let v=-r;v<=r;v++){
   if(Math.abs(u)+Math.abs(v)>r*2-1&&r>1)continue;
   const rim=Math.max(Math.abs(u),Math.abs(v))===r;
   pave(o.x+u*tile,o.y+v*tile,rim?0:stone,2);
  }
 }
 function street(a,b,wide){
  const n=Math.max(1,Math.ceil(distance(a,b)/(tile*.45)));
  for(let i=0;i<=n;i++){
   const x=a.x+(b.x-a.x)*i/n,y=a.y+(b.y-a.y)*i/n;
   pave(x,y,1,1);
   if(wide)for(const [dx,dy] of [[tile,0],[-tile,0],[0,tile],[0,-tile]])pave(x+dx,y+dy,0,0);
  }
 }
 const level=tier(s);
 courtyard(s,level+1,2);
 for(const [key,buildings] of groups){
  buildings.sort((a,b)=>distance(s,a)-distance(s,b));
  const hub=buildings[0];
  street(s,hub,level>=2);
  for(const o of buildings){
   if(o!==hub)street(hub,o,false);
   courtyard(o,o===hub&&level>=2?2:1,districts[key].stone);
  }
 }
 // Connect each new quarter once to the lodge. Extend a local avenue
 // through its buildings instead of crisscrossing the older quarters.
 for(const buildings of quarters.values()){
  buildings.sort((a,b)=>distance(s,a)-distance(s,b));
  let last=s;
  for(const o of buildings){
   street(last,o,last===s&&level>=2);
   courtyard(o,o.districtHub?2:1,o.districtStone??2);
   last=o;
  }
 }
 for(const gate of s.barriers||[])if(gate.gate&&complete(gate))street(s,gate,level>=2);
 return {level,groups,blocks};
}
// A short-lived layout check catches destruction, repairs and legacy saves.
// Keep baked paving when only population, jobs or stocks have changed.
const layouts=new WeakMap();
function layout(s,time){
 let old=layouts.get(s);
 if(old&&time>=old.time&&time<old.time+3)return old;
 const signature=[tier(s)];
 for(const list of [s.huts,s.structures,s.facilities,s.barriers]){
  for(const o of list||[])if(complete(o)&&(o.gate||o.districtId||districtOf.has(o.kind)||!o.kind))signature.push(o.id,o.x,o.y);
 }
 const key=signature.join('|');
 if(!old||old.key!==key){
  old={...plan(s),key};
  layouts.set(s,old);
 }
 old.time=time;
 return old;
}

const S=ATSSettlements.prototype,R=ATSRenderer.prototype;
const activity=S.activityTarget;
S.activityTarget=function(a,s){
 const target=activity.call(this,a,s);
 if(!target||s.attack||a.kingdomMission||a.divisionId||a.carrying||!s.cityTech)return target;
 // Spread trainees across the parade ground within the training radius.
 if(target.activity==='training'){
  const yard=this.structure(s,a.trainingFacilityId);
  const slot=yard?.trainingResidents?.indexOf(a.id)??-1;
  if(slot<0)return target;
  const x=yard.x+54,y=yard.y+(slot-1)*26;
  return this.game.world.blocked?.(x,y,15)?target:{...target,x,y};
 }
 // Only free-time visits use the square.
 if(!['social','groom'].includes(target.activity))return target;
 const market=layout(s,this.game.time).groups.get('market')?.[0];
 if(!market)return target;
 const angle=(a.phase||0)+this.game.time*.015;
 const x=market.x+Math.cos(angle)*49,y=market.y+Math.sin(angle)*49;
 if(this.game.world.blocked?.(x,y,15)||this.game.world.waterBlocked?.(x,y,15))return target;
 return {...target,x,y};
};

// Bake small isometric blocks lazily. Reuse these at every zoom and bound
// both the per-frame raster work and the number of retained images.
function bake(world,s,block,paving){
 const canvas=document.createElement('canvas');
 canvas.width=392;canvas.height=208;
 const c=canvas.getContext('2d');
 c.translate(196,3);
 c.transform(.8,.42,-.8,.42,0,0);
 for(const {i,j,stone} of block.cells.values()){
  const x=s.x+i*tile,y=s.y+j*tile;
  if(world.waterBlocked?.(x,y,tile*.72))continue;
  const u=4+512*(stone%2)+((i%4+4)%4)*126;
  const v=4+512*Math.floor(stone/2)+((j%4+4)%4)*126;
  c.drawImage(paving,u,v,126,126,(i-block.bx*span)*tile,(j-block.by*span)*tile,tile+.4,tile+.4);
 }
 return canvas;
}
const ground=R.drawSettlementGround;
R.drawSettlementGround=function(g,view){
 ground.call(this,g,view);
 const paving=window.ATSVisualAssets?.get('paving');
 if(!paving)return;
 const cache=this.capitalBlocks??=new Map(),z=this.camera.zoom,c=this.ctx;
 let budget=2;
 c.save();c.globalAlpha*=.87;
 for(const s of g.settlements||[]){
  if(distance(g.king,s)>view+(s.radius||300)+180||!tier(s)&&!s.districts?.length)continue;
  for(const block of layout(s,g.time).blocks.values()){
   const x=s.x+(block.bx*span-.5)*tile,y=s.y+(block.by*span-.5)*tile;
   const p=this.project(x,y);
   if(p.x+196*z<0||p.x-196*z>this.w||p.y+205*z<0||p.y-3*z>this.h)continue;
   let canvas=cache.get(block);
   if(!canvas){
    if(!budget)continue;
    budget--;canvas=bake(g.world,s,block,paving);
    if(cache.size>=64)cache.delete(cache.keys().next().value);
   }else cache.delete(block);
   cache.set(block,canvas);
   c.drawImage(canvas,p.x-196*z,p.y-3*z,392*z,208*z);
  }
 }
 c.restore();
};
function village(c,key,x,y,w){
 if(window.ATSProvinceArt?.home(c,key,x,y,w))return true;
 const assets=window.ATSVisualAssets,f=assets?.manifest?.settlements?.village?.[key],im=f&&assets.get(f.atlas);
 if(!im)return false;
 const k=w/f.rect[2];
 c.drawImage(im,...f.rect,x-f.anchor[0]*k,y-f.anchor[1]*k,w,f.rect[3]*k);
 return true;
}
const hut=R.drawHut;
R.drawHut=function(c,o){
 const s=this.cityOwners?.get(o);
 if(!s||!tier(s)||!complete(o))return hut.call(this,c,o);
 if(o===s.huts[0]&&(!o.kind||o.kind==='hut')&&village(c,'hut',0,4,82)){
  this.drawArtworkDamage?.(c,o,55,48);
  if(o.hp<o.maxHp)this.health(c,o.hp/o.maxHp,-70,38,'#c4c894');
  return;
 }
 if(o.kind==='canopyHut')village(c,'canopyHut',-43,-6,76);
 hut.call(this,c,o);
};
const prop=R.drawSettlementProp;
R.drawSettlementProp=function(c,o){
 const s=this.cityOwners?.get(o),key=districtOf.get(o.kind);
 if(!s||!key||!complete(o)||!tier(s))return prop.call(this,c,o);
 const district=layout(s,this.time),hub=district.groups.get(key)?.[0]===o;
 const paint=window.ATSPainted?.draw;
 if(hub&&district.level>=2){
  if(key==='market')village(c,'workShelter',-46,0,63);
  if(key==='terraces')village(c,'garden',-38,-8,66);
  if(key==='muster')village(c,'rallyGrove',-39,-7,67);
  if(key==='forge')village(c,'workShelter',-42,-7,66);
 }
 prop.call(this,c,o);
 if(!hub||!s.population||!paint)return;
 if(key==='market'){
  if(s.food>0)paint(c,16,-42,22,40,32);
  if(s.routeTo||s.kingdomMissions?.some(m=>m.kind==='supply'&&m.status==='traveling'))paint(c,24,48,23,45,40);
 }
 if(key==='terraces'&&s.food>0)paint(c,19,-37,18,38,32);
 if(key==='forge'&&!s.attack&&o.staffedBy!=null){
  const f=this.reducedMotion?1:1+.06*Math.sin(this.time*7);
  paint(c,23,-34,14,24,31*f);
  if(this.detailLevel<2)this.glow(c,-34,-2,24,'248,146,57',.19);
 }
};
// The council reports the real location of each district's central building.
const mount=window.ATSKingdomUI?.mountRow;
if(mount)window.ATSKingdomUI.mountRow=function(g,s,row,options){
 mount.call(this,g,s,row,options);
 if(!tier(s))return;
 const box=row.lastElementChild;
 if(!box)return;
 const details=document.createElement('details'),title=document.createElement('summary');
 title.textContent='City districts';details.append(title);
 const note=document.createElement('p');
 note.textContent='The old quarter surrounds the founding lodge. New buildings favor their own quarter wherever terrain permits.';
 details.append(note);
 for(const [key,sites] of layout(s,g.time).groups){
  const o=sites[0],dx=o.x-s.x,dy=o.y-s.y;
  const direction=['south','southwest','west','northwest','north','northeast','east','southeast'];
  const bearing=(Math.round(Math.atan2(dy,dx)*4/Math.PI)+7+8)%8;
  const line=document.createElement('p');
  line.textContent=districts[key].name+' · '+sites.length+' '+(sites.length===1?'building':'buildings')+' · '+Math.round(distance(o,s))+' paces '+direction[bearing]+' of the lodge';
  details.append(line);
 }
 box.append(details);
};
window.ATSCapital={plotAngle,plan};
})();
