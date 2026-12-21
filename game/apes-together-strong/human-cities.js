/* Human cities occupy dry, streamed parcels. All district positions are world
   coordinates. Buildings use ordinary site IDs, collision, damage and saves. */
(()=>{
'use strict';
const W=ATSWorld.prototype,C=768,step=124;
const names=['Bellhaven','Alderwick','Port Mercer','Crownford','Dunwall Reach','Calder','New Larch','Harrowgate','Eastbridge','Redhaven','Westmere','Highvale'];
const directions=[{name:'south',dx:0,dy:1},{name:'east',dx:1,dy:0},{name:'north',dx:0,dy:-1},{name:'west',dx:-1,dy:0}];
const wardNames={
 delta:["Shipwrights' Row",'Saltmarket','Canal Quarter'],caldera:['Kiln Quarter','Foundry Row','Glassmarket'],
 karst:['Lantern Market','Quarry Row',"Bellmakers' Ward"],viaduct:['Station Quarter','Orchard Market','Freight Yards'],
 common:["Tradesmen's Row",'Market Heights','Coachworks']
};
// The river is south of the grid origin, so build further into the
// uplands on the north side. There is always a strip between adjacent
// parcels, even between two capitals in consecutive river valleys.
const plans={3:[10,7,5],4:[15,9,6],5:[18,11,7]};
const maxReach=18*step;
function expandCity(w,s,cx,cy){
 const core=s.cityHalfBlocks||s.tier,blocks=core+2,turn=Math.floor(w._hashAt(cx,cy,6641)*4);
 const wings=[turn,(turn+2)%4,(turn+1)%4].slice(0,s.tier-2);
 s.cityFortressVersion=1;s.cityCoreBlocks=core;s.cityHalfBlocks=blocks;s.wardFacings=wings;
 // Side districts grow along the dry ridge between rivers. The centre,
 // gate plots, district anchors and saved building identifiers stay fixed.
 const [width,north,south]=plans[s.tier];
 s.boroughBlocks=width;s.northBlocks=north;s.southBlocks=south;
 s.footprintX=width*step;s.footprintY=north*step;
 s.radius=Math.ceil(Math.hypot(width,north)*step);
 s.metroVersion=1;
 const labels=wardNames[s.frontierKey]||wardNames.common;
 for(const [index,side] of wings.entries()){
  const d=directions[side],x=s.x+d.dx*(core+1)*step,y=s.y+d.dy*(core+1)*step;
  let anchor=null;
  for(const offset of [0,1,-1])for(const inset of [0,1,2]){
   const ax=x+(d.dy*offset-d.dx*inset)*step,ay=y+(d.dx*offset-d.dy*inset)*step;
   if(!anchor&&w.dryBank(ax,ay,22))anchor={x:ax,y:ay};
  }
  if(anchor)s.districts.push({id:'ward-'+d.name,name:labels[index],outerWard:true,art:[6,10,5][index],...anchor});
 }
 s.entries=directions.map((d,i)=>{
  const depth=(wings.includes(i)?blocks:core)*step;
  for(let inset=0;inset<=depth;inset+=step)for(const shift of [0,step,-step]){
   const x=s.x+d.dx*(depth-inset)+d.dy*shift,y=s.y+d.dy*(depth-inset)+d.dx*shift;
   if(w.dryBank(x,y,22))return {x,y};
  }
  return {x:s.x,y:s.y};
 });
 s.entrance=s.entries[0];s.approach=[s.entrance,{x:s.x,y:s.y}];
}
function inCore(s,dx,dy){
 if(!s.cityFortressVersion)return Math.max(Math.abs(dx),Math.abs(dy))<=(s.cityHalfBlocks?s.cityHalfBlocks*step:C/2);
 const core=s.cityCoreBlocks*step;
 if(Math.abs(dx)<=core&&Math.abs(dy)<=core)return true;
 const width=Math.max(2,s.cityCoreBlocks-2)*step;
 return s.wardFacings.some(i=>{
  const d=directions[i],forward=dx*d.dx+dy*d.dy;
  return forward>core&&forward<=s.cityHalfBlocks*step&&Math.abs(dx*d.dy+dy*d.dx)<=width;
 });
}
function inFootprint(s,dx,dy){
 if(s.metroVersion&&s.cityFortressVersion){
  const across=Math.abs(dx),depth=(dy<0?s.northBlocks:s.southBlocks)*step;
  return across<=s.footprintX&&Math.abs(dy)<=depth&&
   across+Math.abs(dy)<=s.footprintX+depth-(s.tier===3?1:2)*step+.01;
 }
 if(inCore(s,dx,dy))return true;
 if(!s.cityFortressVersion||!s.boroughBlocks||!s.cityCoreBlocks)return false;
 const depth=s.cityCoreBlocks-(Math.abs(dx)>(s.boroughBlocks-1)*step?1:0);
 return Math.abs(dx)<=s.boroughBlocks*step&&Math.abs(dy)<=depth*step;
}
const eligible=(w,cx,cy)=>cx%6===0&&cy%3===0&&(cx===6&&cy===0||Math.hypot(cx+.5,cy+.5)>4.6&&w._hashAt(cx,cy,18803)<.63);
const overlaps=(p,x,y,rx,ry=rx)=>p&&Math.abs(p.x-x)<(p.footprintX||p.radius)+rx+16&&Math.abs(p.y-y)<(p.footprintY||p.radius)+ry+16;
function candidate(w,cx,cy){
 if(!eligible(w,cx,cy))return null;
 const key=cx+','+cy,id='site:'+key,prior=w.sites.get(id);
 if(prior)return prior.city?prior:null;
 // An explored empty parcel stays empty, even after eviction.
 if(w.chunks.has(key)||w._coldChunks.has(key))return null;
 const x=(cx+.5)*C,y=(cy+.5)*C;
 const tier=Math.hypot(x,y)>12000?5:Math.hypot(x,y)>7400?4:3;
 const old=w._sitePlanCache.get(key);if(old?.city)return old;
 // Do not overwrite a previously explored compound.
 const [width,north,south]=plans[tier];
 for(let i=-3;i<=3;i++)for(let j=-2;j<=2;j++){
  const existing=w.sites.get('site:'+(cx+i)+','+(cy+j));
  if(existing&&!existing.city&&overlaps(existing,x,y,width*step,(existing.y<y?north:south)*step))return null;
 }
 const reach=(tier+2)*step;
 const district=w.districtAt(x,y),entry=(dx,dy)=>({x:x+dx,y:y+dy});
 const entries=[entry(0,-reach),entry(reach,0),entry(0,reach),entry(-reach,0)];
 const districts=['Civic square','Market quarter','Rail yards','Garrison'].map((name,i)=>({name,...entry(i===1||i===2?124:-124,i<2?-124:124)}));
 const name='City of '+names[Math.floor(w._hashAt(cx,cy,1877)*names.length)];
 const city={id,x,y,name,type:'town',city:true,role:'human city',tier,count:12*tier,guards:3+3*tier,radius:470,layout:0,
  region:district.name,district:district.id,entries,districts,entrance:entries[2],approach:[entries[2],{x,y}],
  ...window.ATSFrontierLand?.plan(w,x,y,tier)};
 expandCity(w,city,cx,cy);
 if(window.ATSMotorPools)city.motorPool=ATSMotorPools.plan(w,city);
 w._sitePlanCache.set(key,city);return city;
}
// Only visit candidate grid cells. Looking up a distant district never
// generates it, nor does a query scan the entire explored world.
function nearby(w,l,t,r,b,visit,loaded=false){
 const left=Math.ceil(((l-maxReach)/C-.5)/6)*6,top=Math.ceil(((t-7*step)/C-.5)/3)*3;
 for(let i=left;i<=(r+maxReach)/C-.5;i+=6)for(let j=top;j<=(b+11*step)/C-.5;j+=3){
  const s=loaded?w.sites.get('site:'+i+','+j):candidate(w,i,j);
  if(!s?.city)continue;
  const ex=s.footprintX||s.radius;
  if(s.x-ex>r||s.x+ex<l||s.y-(s.northBlocks*step||s.footprintY||s.radius)>b||
      s.y+(s.southBlocks*step||s.footprintY||s.radius)<t)continue;
  visit(s,i,j);
 }
}
W._cityPlans=function(l,t,r,b,visit,loaded=false){nearby(this,l,t,r,b,visit,loaded)};
const oldPlan=W._sitePlan;
W._sitePlan=function(cx,cy){
 const city=candidate(this,cx,cy);if(city)return city;
 const p=oldPlan.call(this,cx,cy);
 if(!p||this.sites.has(p.id))return p;
 // Reserve the city block before adjacent compounds are generated, so chunk
 // load order cannot change which plot wins a boundary conflict.
 const u=(p.footprintX||p.radius)+24,v=(p.footprintY||p.radius)+24;
 let taken=false;
 nearby(this,p.x-u,p.y-v,p.x+u,p.y+v,()=>{taken=true});
 return taken?null:p;
};
function nearest(w,x,y){
 let best=null,d=Infinity;
 const ix=Math.round((x/C-.5)/6),iy=Math.round((y/C-.5)/3);
 for(let i=ix-3;i<=ix+3;i++)for(let j=iy-5;j<=iy+5;j++){
  const s=candidate(w,i*6,j*3);if(!s||s.cleared)continue;
  const r=Math.hypot(s.x-x,s.y-y);if(r<d){best=s;d=r}
 }
 return best;
}
const build=W._buildSite;
W._buildSite=function(chunk,plan){
 if(!plan.city||this.sites.has(plan.id))return build.call(this,chunk,plan);
 const s={...plan,objects:[],spawned:false,rescued:false,cleared:false,strength:plan.guards*3+plan.tier*5,alarm:false,lastRaid:0,known:false,
  radioOnline:true,depotOnline:true,barracksOnline:true,lightAngle:0};
 chunk.sites.push(s.id);
 if(chunk._pendingSites)chunk._pendingSites.push(s);else this.sites.set(s.id,s);
 const plots=[];
 const blocks=s.cityHalfBlocks||3;
 for(let i=-blocks;i<blocks;i++)for(let j=-blocks;j<blocks;j++){
  const dx=(i+.5)*step,dy=(j+.5)*step,x=s.x+dx,y=s.y+dy,r=this._roadInfo(x,y);
  if(!inCore(s,dx,dy)||r.dx<59||r.dy<59||!this.dryBank(x,y,54)||this.crossingAt(x,y,65))continue;
  plots.push({x,y,dx,dy});
 }
 const put=(type,index,dx,dy,extra={},districtId,plot)=>{
  if(!plots.length)return;
  const district=s.districts.find(d=>d.id&&d.id===districtId);
  if(district){dx=district.x-s.x;dy=district.y-s.y}
  let nearest=plot?plots.indexOf(plot):0,best=Infinity;
  if(nearest<0)return;
  for(let i=0;!plot&&i<plots.length;i++){
   const p=plots[i],distance=(p.dx-dx)**2+(p.dy-dy)**2;
   if(distance<best){nearest=i;best=distance;if(!distance)break}
  }
  const {x,y}=plots.splice(nearest,1)[0],id=s.id+':block:'+s.objects.length;
  if(s.frontierKey){
   const home=district||s.districts.reduce((a,b)=>(b.x-x)**2+(b.y-y)**2<(a.x-x)**2+(a.y-y)**2?b:a);
   extra.frontierDistrict=home.id;
   if(type==='house'){extra.civilian=true;extra.combatTarget=false}
   if(districtId&&index!==null)extra.frontierBannerKey=s.frontierKey;
  }
  // Leave a full tank-width carriageway on both street axes.
  const size=s.motorPool?58:68;
  this._object(chunk,{id,x,y,type,siteId:s.id,cityArt:index,faction:'human',w:size,h:Math.min(size,64),r:34,collision:'rect',height:60,hp:260,...extra});
  s.objects.push(id);
  return id;
 };
 if(s.cityFortressVersion){
  s.turretIds=[];s.gateFronts=[];
  const order=[0,2,1,3];
  for(const side of order){
   if(s.gateFronts.length>=s.tier-2)break;
   const d=directions[side],depth=(s.wardFacings.includes(side)?s.cityHalfBlocks:s.cityCoreBlocks)*step;
   const pos=(along,across)=>({x:s.x+d.dx*along+d.dy*across,y:s.y+d.dy*along+d.dx*across});
   let front=null;
   for(const inset of [0,1,2,3])for(const shift of [0,1,-1,2,-2]){
    if(front)continue;
    const along=depth-(inset+.5)*step,across=shift*step;
    const lane=pos(along,across),left=pos(along,across-step/2),right=pos(along,across+step/2);
    const a=plots.find(p=>p.x===left.x&&p.y===left.y),b=plots.find(p=>p.x===right.x&&p.y===right.y);
    if(a&&b&&along>step&&this.dryBank(lane.x,lane.y,70)&&
       this.dryBank(lane.x+62*d.dx,lane.y+62*d.dy,36))front={along,across,lane,a,b};
   }
   if(!front)continue;
   const {lane,a,b,along,across}=front;
   const common={cityFortificationFacing:d.name,frontierBannerKey:s.frontierKey||null,combatTarget:true,destructible:true};
   const gate=put('gate',11,a.dx,a.dy,{...common,cityFortifiedGate:true,w:66,h:54,r:32,height:70,hp:330,climbable:false},'gate',a);
   const turret=put('cityTurret',null,b.dx,b.dy,{...common,cityDefense:true,w:51,h:51,r:26,height:59,hp:220+s.tier*15},'gate',b);
   s.turretIds.push(turret);s.gateFronts.push({...lane,facing:d.name,gateId:gate,turretId:turret});
   s.entries[side]=lane;
   if(s.gateFronts.length===1){
    s.entrance=lane;s.approach=[lane,{x:s.x,y:lane.y},{x:s.x,y:s.y}];
    const gateDistrict=s.districts.find(p=>p.id==='gate');if(gateDistrict)Object.assign(gateDistrict,lane);
   }
   for(const [normal,tangent] of [[along,across+1.5*step],[along,across-1.5*step]]){
    const want=pos(normal,tangent),p=plots.find(p=>p.x===want.x&&p.y===want.y);if(!p)continue;
    put('wall',null,p.dx,p.dy,{...common,cityRampart:true,wallTier:3,climbable:false,height:49,hp:285,w:d.dx?30:82,h:d.dx?82:30,r:27},'gate',p);
   }
  }
 }
 put('house',0,-62,-62,{height:105,hp:520,civilian:true,combatTarget:false},'plaza');
 put('barracks',4,-210,220,{hp:280+45*s.tier},'gate');
 put('radio',9,-310,65,{height:104,radioRange:2100,hp:180+35*s.tier},'signal');
 put('depot',5,210,210,{hp:220+50*s.tier},'depot');
 put('generator',7,310,310,{hp:250+45*s.tier},'works');
 put('alarm',8,-310,310,{alarmRange:1500,lightRange:155,active:false,height:86});
 for(const [dx,dy] of [[-185,65],[65,185],[-185,-185]])put('cage',null,dx,dy,{w:64,h:51,r:29,height:45,hp:115,count:s.count/3,prisoners:s.count/3});
 if(s.frontierKey){
  if(!s.gateFronts?.length)put('gate',11,-210,210,{w:72,h:43,r:30,height:64,hp:270,climbable:false},'gate');
  if(s.frontierSize==='capital')put('house',0,-310,-310,{height:135,hp:680,civilian:true,combatTarget:false},'landmark');
 }
 // The command court occupies a reserved dry block. Losing it ends the
 // city's field campaigns. Civilian buildings retain their original protection.
 const court=put('commandHouse',0,-310,-185,{height:128,hp:270+s.tier*85,commandCenter:true,combatTarget:true},'plaza');
 if(court)s.commandCourtId=court;
 put('house',6,-310,-185);
 put('house',11,310,62);
 put('house',14,185,-185);
 put('house',12,62,-62,{w:44,h:44,height:32,civilian:true,combatTarget:false});
 put('house',13,310,-310,{height:42,civilian:true,combatTarget:false});
 put('house',10,185,310);
 put('house',15,-62,310,{height:65});
 const wards=s.districts.filter(d=>d.outerWard);
 for(const ward of wards)
  put('house',ward.art,ward.x-s.x,ward.y-s.y,{height:75,civilian:true,combatTarget:false},ward.id);
 let i=0;
 while(plots.length){
  const p=plots[0],outer=s.cityFortressVersion&&Math.max(Math.abs(p.dx),Math.abs(p.dy))>s.cityCoreBlocks*step;
  const art=outer?[2,3,5,6,10,11,14]:[1,2,3,1,10,2,3];
  const id=art[(i++ + s.tier)%art.length];
  put('house',id,p.dx,p.dy,{height:id===1?110:65,civilian:true,combatTarget:false},null,p);
 }
 if(s.boroughBlocks){
  s.boroughStart=s.objects.length;
  // Append new plots after every existing centre plot. No household can
  // occupy the service lane of an inset east or west gate.
  for(let u=-s.boroughBlocks;u<s.boroughBlocks;u++)for(let v=-(s.northBlocks||blocks);v<(s.southBlocks||blocks);v++){
   const dx=(u+.5)*step,dy=(v+.5)*step;
   if(inCore(s,dx,dy)||!inFootprint(s,dx,dy)||window.ATSMotorPools?.zone(s.motorPool,dx,dy))continue;
   const x=s.x+dx,y=s.y+dy,r=this._roadInfo(x,y);
   if(r.dx<59||r.dy<59||!this.dryBank(x,y,51)||this.crossingAt(x,y,85))continue;
   if(s.gateFronts.some(f=>['east','west'].includes(f.facing)?
    (f.x-s.x)*dx>0&&Math.abs(f.y-y)<step:(f.y-s.y)*dy>0&&Math.abs(f.x-x)<step))continue;
   // Keep regular maintenance courts just inside the curtain. A climber
   // needs a clear landing and a path back into the street grid.
   const lateral=u===-s.boroughBlocks||u===s.boroughBlocks-1;
   const end=v===-s.northBlocks||v===s.southBlocks-1;
   if(lateral&&Math.abs(v)%3===1||end&&Math.abs(u)%3===1)continue;
   const k=this._hashAt(x,y,63171),works=dx>0&&dy>0;
   const strip=Math.abs(v)%4===1&&Math.abs(u)%3===1;
   const art=works?k<.51?5:10:strip?k<.4?14:k<.66?6:12:k<.21?1:k<.43?2:k<.67?3:k<.82?6:11;
   const landmark=!works&&art===1&&k<.128;
   const p={x,y,dx,dy};plots.push(p);
   const garage=window.ATSMotorPools?.garage(s.motorPool,dx,dy);
   put('house',garage?5:art,dx,dy,{repairBay:garage||undefined,borough:works?'industry':'residential',highRise:landmark,
    height:landmark?162:art===1?113:works?60:80,hp:landmark?435:265,civilian:true,combatTarget:false},null,p);
  }
  buildRamparts(this,chunk,s);
  window.ATSMotorPools?.add(this,chunk,s);
 }
};
function buildRamparts(w,chunk,s){
 const walls=[];
 const width=s.boroughBlocks,depth=s.cityHalfBlocks;
 // Walk the outer block boundaries only. Streets leading to a gate, river
 // crossings, district centres and the regional highways remain accessible.
 for(let u=-width;u<width;u++)for(let v=-(s.northBlocks||depth);v<(s.southBlocks||depth);v++){
  const dx=(u+.5)*step,dy=(v+.5)*step;
  if(!inFootprint(s,dx,dy))continue;
  for(const d of directions){
   if(inFootprint(s,dx+d.dx*step,dy+d.dy*step))continue;
   const x=s.x+dx+d.dx*step/2,y=s.y+dy+d.dy*step/2,tangent=q=>(q.x-x)*d.dy+(q.y-y)*d.dx;
   if(s.gateFronts.some(f=>f.facing===d.name&&Math.abs(tangent(f))<step+1))continue;
   if([...s.districts,...s.entries].some(q=>Math.abs(tangent(q))<88&&Math.abs((q.x-x)*d.dx+(q.y-y)*d.dy)<35))continue;
   const free=[-58,0,58].every(offset=>{
    const px=x+d.dy*offset,py=y+d.dx*offset,r=w._roadInfo(px,py);
    return r.dx>31&&r.dy>31&&w.dryBank(px,py,12)&&!w.crossingAt(px,py,46);
   });
   if(!free)continue;
   const id=s.id+':perimeter:'+walls.length,h=49+(s.tier-3)*7;
   const wall=w._object(chunk,{id,type:'wall',x,y,siteId:s.id,cityCurtain:true,cityFortificationFacing:d.name,
    wallTier:s.tier>3?3:2,collision:'rect',w:d.dx?18:step+1,h:d.dy?18:step+1,r:23,visualHeight:h,height:h,
    hp:465+60*s.tier,faction:'human',climbable:false,destructible:true,combatTarget:true});
   walls.push(wall);s.objects.push(id);
  }
 }
 // A recessed gate sits half a block inside the curtain. Return the wall
 // around both shoulders of the opening. The low parapet protects the
 // turret's foundation without cutting its line of fire. The road behind
 // the gate and the original district entry remain clear.
 for(const f of s.gateFronts){
  const d=directions.find(q=>q.name===f.facing);
  const carrier=(u,v)=>({x:f.x+d.dx*u+d.dy*v,y:f.y+d.dy*u+d.dx*v});
  const limit=(d.dx?width:(s.wardFacings.includes(directions.indexOf(d))?depth:s.cityCoreBlocks))*step;
  const inset=limit-Math.abs((f.x-s.x)*d.dx+(f.y-s.y)*d.dy);
  const lead=Math.max(36,Math.min(step/2,inset-12));
  const sill=(along,tangent,half,span,height)=>{
   const {x,y}=carrier(along,tangent),bw=d.dx?half:span,bh=d.dx?span:half;
   const near=(p,range)=>Math.abs(p.x-x)<bw/2+range&&Math.abs(p.y-y)<bh/2+range;
   if([...s.districts,...s.entries].some(p=>near(p,18))||!w.dryBank(x,y,Math.max(bw,bh)/2)||w.crossingAt(x,y,35))return;
   if(Math.abs(x-s.x)-bw/2<15&&Math.abs(y-s.y)-bh/2<=375||
      Math.abs(y-s.y)-bh/2<15&&Math.abs(x-s.x)-bw/2<=375)return;
   const id=s.id+':gate-shoulder:'+f.facing+':'+s.objects.length;
   w._object(chunk,{id,type:'wall',cityRampart:true,gateReturn:true,x,y,siteId:s.id,
    wallTier:3,cityFortificationFacing:f.facing,collision:'rect',w:bw,h:bh,r:20,
    faction:'human',height,visualHeight:height,hp:300+s.tier*32,climbable:false,
    combatTarget:true,destructible:true});
   s.objects.push(id);
  };
  sill(lead,47,17,154,29);
  sill(lead,-110,17,30,45);
  for(const t of [-step,step])sill(lead*.5,t,lead+13,18,44);
  // At a river or inset service court the entry ramp may be longer.
  // Stop the returns before they touch a reserved trade or rescue plot.
  if(inset>lead+8&&inset<=step+62){
   for(const t of [-step,step])sill((lead+inset)*.5,t,inset-lead+4,16,41);
  }
 }
 // A maintenance climb on each side. Pick a real clear landing on both
 // sides of the curtain. Scaffolding and patched masonry carry gameplay.
 const reserved=chunk._pendingObjects||s.objects.map(id=>w.objects.get(id)).filter(Boolean);
 s.walkways=[];s.climbRoutes=[];
 for(const d of directions){
  const section=walls.filter(o=>o.cityFortificationFacing===d.name);
  if(!section.length)continue;
  const clear=(o,side)=>{
   const x=o.x+d.dx*side*26,y=o.y+d.dy*side*26;
   return w.dryBank(x,y,9)&&reserved.every(b=>b===o||!b.solid||b.dead||!w._touches(b,x,y,10));
  };
  const access=section.find(o=>clear(o,1)&&clear(o,-1));
  if(access){
   Object.assign(access,{walkable:true,walkHeight:access.height,climbable:true,climbAccess:true,accessKind:d.dx>0||d.dy<0?'scaffolding':'vines'});
   s.walkways.push(access.id);s.climbRoutes.push([access.id]);
  }
  const weak=section.slice().reverse().find(o=>o!==access);
  if(weak)Object.assign(weak,{breachPoint:true,patched:true,maxHp:245,hp:245});
 }
}
const terrain=W.terrain;
function parcel(w,x,y){
 const cx=Math.round((x/C-.5)/6)*6,cy=Math.round(((y+2*step)/C-.5)/3)*3;
 const dx=x-(cx+.5)*C,dy=y-(cy+.5)*C;
 if(Math.abs(dx)>maxReach||dy < -11*step||dy>7*step)return null;
 const city=candidate(w,cx,cy);
 return city&&inFootprint(city,dx,dy)?city:null;
}
W.terrain=function(x,y){
 const t=terrain.call(this,x,y);
 if(t.water)return t;
 const city=parcel(this,x,y);
 if(!city?.city)return t;
 const dx=x-city.x,dy=y-city.y,road=Math.abs(dx-Math.round(dx/step)*step)<21||Math.abs(dy-Math.round(dy/step)*step)<21;
 return {...t,biome:'ruins',compound:true,road:t.road||road};
};
// Capital wards can extend past the usual half-chunk collision margin. Use
// the full query area sharing this cached readiness result, so moving within
// that area cannot reuse a ready result from just outside a ward.
W._unloadedWards=function(x0,y0,x1,y1,pad){
 const left=x0*C+pad,right=(x1+1)*C-pad,top=y0*C+pad,bottom=(y1+1)*C-pad;
 const firstX=Math.ceil(((left-maxReach)/C-.5)/6)*6,lastX=(right+maxReach)/C-.5;
 const firstY=Math.ceil(((top-maxReach)/C-.5)/3)*3,lastY=(bottom+maxReach)/C-.5;
 let pending=null;
 for(let cx=firstX;cx<=lastX;cx+=6)for(let cy=firstY;cy<=lastY;cy+=3){
  if((cx>=x0&&cx<=x1&&cy>=y0&&cy<=y1)||this.chunks.has(cx+','+cy))continue;
  const city=candidate(this,cx,cy);
  if(!city?.cityFortressVersion||!city.boroughBlocks&&city.tier<5)continue;
  (pending||=[]).push(city);
 }
 return pending;
};
W._clearOfWards=function(cities,minX,minY,maxX,maxY){
 for(const city of cities){
  const dx=Math.max(minX,Math.min(city.x,maxX))-city.x,dy=Math.max(minY,Math.min(city.y,maxY))-city.y;
  if(inFootprint(city,dx,dy))return false;
 }
 return true;
};
window.ATSHumanCities={nearest,parcel,inFootprint};
if(!window.ATSRenderer)return;
const R=ATSRenderer.prototype,ground=R.drawGroundChunk,object=R.drawObject;
R.drawGroundChunk=function(c,w,bx,by,size,tiles,decoration){
 ground.call(this,c,w,bx,by,size,tiles,decoration);
 const span=size*tiles,cx=(bx+.5)*span,cy=(by+.5)*span,A=window.ATSVisualAssets;
 const frames=A?.manifest?.environment?.frames,im=A?.get('materials-atlas'),paving=A?.get('paving');
 if(!im||!frames?.stone||!frames.road)return;
 for(let i=Math.ceil(((cx-span/2-maxReach)/C-.5)/6)*6;i<=(cx+span/2+maxReach)/C-.5;i+=6)
 for(let j=Math.ceil(((cy-span/2-7*step)/C-.5)/3)*3;j<=(cy+span/2+11*step)/C-.5;j+=3){
  if(i%6||j%3)continue;
  const city=candidate(w,i,j);if(!city)continue;
  const blocks=city.boroughBlocks||city.cityHalfBlocks||3,reach=blocks*step;
  if(Math.abs(cx-city.x)>reach+span/2||Math.abs(cy-city.y)>reach+span/2)continue;
  c.save();c.transform(.8,.42,-.8,.42,0,0);c.beginPath();c.rect(-span/2-.6,-span/2-.6,span+1.2,span+1.2);c.clip();
  c.translate(city.x-cx,city.y-cy);
  const ornaments=[];
  const loX=Math.max(-blocks,Math.floor((cx-span/2-city.x)/step)-1),hiX=Math.min(blocks,Math.ceil((cx+span/2-city.x)/step)+1);
  const loY=Math.max(-blocks,Math.floor((cy-span/2-city.y)/step)-1),hiY=Math.min(blocks,Math.ceil((cy+span/2-city.y)/step)+1);
  for(let u=loX;u<hiX;u++)for(let v=loY;v<hiY;v++){
   const x=u*step,y=v*step;
   if(!inFootprint(city,x+step/2,y+step/2))continue;
   if(Math.abs(city.x+x+62-cx)>span/2+124||Math.abs(city.y+y+62-cy)>span/2+124)continue;
   // Each road leads through a landscaped median. Keep the original
   // regional highway clear even where its curve cuts across a city block.
   const a=x+62,b=y+62,wx=city.x+a,wy=city.y+b,r=w._roadInfo(wx,wy);
   if(!w.dryBank(wx,wy,50)||w.crossingAt(wx,wy,70))continue;
   const n=w._hashAt(i*6+u,j*6+v,4572),free=r.dx<59||r.dy<59;
   // Bake street materials into the normal ground cache. Reflect alternating
   // blocks so matching stone edges meet at chunk boundaries.
   if(paving){
    c.save();c.translate(a,b);c.scale(u%2?-1:1,v%2?-1:1);
    c.drawImage(paving,4,4,504,504,-62.5,-62.5,125,125);
    c.globalAlpha*=.13+.45*n;
    c.drawImage(paving,516,516,504,504,-62.5,-62.5,125,125);
    c.restore();
   }else c.drawImage(im,...frames.road.rect,x,y,step+1,step+1);
   const ox=free&&r.dx<59?(wx>r.x?24:-24):0,oy=free&&r.dy<59?(wy>r.y?24:-24):0;
   const width=ox?42:86,height=oy?42:86;
   const left=a+ox-width/2,top=b+oy-height/2;
   if(paving){
    // Pale flagstone walks surround the warmer brick market courtyards.
    c.drawImage(paving,516,4,504,504,left,top,width,height);
    if(!free&&u>=0&&v<0)c.drawImage(paving,4,516,504,504,left+8,top+8,width-16,height-16);
    c.fillStyle='rgba(28,31,26,.22)';c.fillRect(left,top,width,height);
   }else c.drawImage(im,...frames.stone.rect,left,top,width,height);
   // Painted market walks narrow at the intersections and widen around
   // the plaza. Bake trim, crossing stones and district color into the cache.
   if(decoration>1){
    window.ATSBattlefield?.street(c,x,y,step,n);
    const t=window.ATSFrontierLand?.themes?.[city.frontierKey];
    c.fillStyle='#ead2a76b';
    for(let q=2;q<18;q+=4){
     c.fillRect(x+q,y+17,2,8);c.fillRect(x+17,y+q,8,2);
     c.fillRect(x+step-q-2,y+17,2,8);c.fillRect(x+17,y+step-q-2,8,2);
    }
    if(u===0||v===0||u===-1||v===-1){
     c.fillStyle=t?t.tint+'99':'#ca976688';
     c.fillRect(x+23,y+21,78,3);c.fillRect(x+21,y+23,3,78);
     c.fillStyle='#e9daab80';
     for(let k=0;k<4;k++){
      c.fillRect(x+25+k*22,y+21,3,3);c.fillRect(x+21,y+25+k*22,3,3);
     }
    }
   }
   if(window.ATSMotorPools?.zone(city.motorPool,a,b))continue;
   if(free){
    c.drawImage(im,...frames.meadow.rect,a+ox-width/2+4,b+oy-height/2+4,width-8,height-8);
    ornaments.push([a+ox,b+oy,n<.5?'planter':n<.67?13:n<.83?12:14,n<.5?45:65]);
    ornaments.push([a+ox+(width>60?31:0),b+oy+(height>60?31:0),65,25]);
   }
   for(const [du,dv] of [[-1,-1],[1,1]]){
    const px=a+du*42,py=b+dv*42;
    if(!free){
     const pick=w._hashAt(wx+du,wy+dv,9247);
     if(pick>.94)ornaments.push([px-du*43,py+dv*12,'taxi',30]);
     else if(pick>.67)ornaments.push([px,py,'boulevard',16]);
     else if(pick>.35)ornaments.push([px,py,'planter',23]);
     else ornaments.push([px,py,n>.7?65:64,21]);
    }
    if(u===-blocks||u===blocks-1||v===-blocks||v===blocks-1){
     const ex=u===-blocks?x:u===blocks-1?x+step:px,ey=v===-blocks?y:v===blocks-1?y+step:py;
     const road=w._roadInfo(city.x+ex,city.y+ey);
     if(Math.min(road.dx,road.dy)>40)ornaments.push([ex,ey,n>.55?64:65,42]);
    }
   }
  }
  if(city.motorPool)window.ATSMotorPools?.apron(c,city);
  for(const [x,y,id,size] of ornaments){
   c.save();c.translate(x,y);c.transform(.625,-.625,1/.84,1/.84,0,0);
   if(typeof id==='string')window.ATSProvinceArt?.draw(c,id,0,0,size,size*(id==='taxi'?.72:id==='boulevard'?1.7:1.05),.88);
   else (id<16?window.ATSCityArt:window.ATSPainted)?.draw(c,id,0,size*.19,size,size);
   c.restore();
  }
  c.restore();
 }
};
R.drawObject=function(c,o){
 if(o.dead)return object.call(this,c,o);
 if(!Number.isInteger(o.cityArt)){
  const result=object.call(this,c,o);
  if((o.commandCenter||o.repairBay)&&o.siteId&&this.camera.zoom>.48){
   const site=this._structureWorld?.sites.get(o.siteId);
   const cloth=window.ATSCityArt?.cloth;
   if(cloth&&site&&!site.cleared){
    const color=site.alarm?'#c54332':'#884130';
    cloth(c,-(o.w||80)*.62,-12,o.commandCenter?1.2:.78,color,this.reducedMotion?0:this.time*3);
   }
  }
  return result;
 }
 const tall=[0,1,8,9].includes(o.cityArt),w=tall?153:139,h=tall?184:128;
 c.save();
 const k=this._urbanKing;
 if(k){const dx=o.x-k.x,dy=o.y-k.y;if(Math.abs((dx-dy)*.8)<w*.55&&(dx+dy)>0&&(dx+dy)*.42<h)c.globalAlpha*=.43}
 const art=window.ATSCityArt;
 const theme=window.ATSFrontierLand?.themes?.[o.frontierBannerKey];
 const done=window.ATSBattlefield?.facade(this,c,o,o.type,w,h)||
  o.commandCenter&&art?.court?.(c,theme)||art?.draw(c,o.cityArt,0,32,w,h);
 if(done&&o.commandCenter){
  const site=this._structureWorld?.sites.get(o.siteId),wave=this.reducedMotion?0:this.time*3;
  if(!site?.cleared){
   art.cloth(c,-57,-62,.95,'#a23825',wave);
   if(site?.frontierCampaign)art.cloth(c,50,-62,.95,theme?.tint||'#a23825',wave+1);
  }
 }else if(done&&o.frontierBannerKey)window.ATSFrontierLand?.drawBanner(c,o.frontierBannerKey,w*.24,11,.85,this);
 if(done&&this.detailLevel<3&&!this.reducedMotion&&this.camera.zoom>.6){
  if(o.type==='generator'&&!(o.disabledUntil>this.time)){
   art.steam(c,-11,-90,this.time);art.steam(c,3,-85,this.time+1.3);
  }else if(o.type==='radio'&&!(o.disabledUntil>this.time)){
   const pulse=.55+.4*Math.sin(this.time*4);
   this.glow(c,-8,-111,10,'255,99,62',pulse);
  }
 }
 c.restore();
 if(!done)return object.call(this,c,o);
 if(o.hp>0&&o.hp<o.maxHp)this.health(c,o.hp/o.maxHp,-h+28,30,'#e39771');
};
const draw=R.draw;
R.draw=function(g,...args){this._urbanKing=g.king;return draw.call(this,g,...args)};
})();

