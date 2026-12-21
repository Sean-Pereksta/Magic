/* Rotate the explored surface and map orders with the same invertible projection. Read only explored cells. Never ask the world to stream
   anything on behalf of a pan, pinch or inspection of a remote province. */
(() => {
'use strict';
const TAU = Math.PI * 2;
const angled=-1.26;
function rotate(x,y,r){
 const cs=Math.cos(r),sn=Math.sin(r);return {x:cs*x-sn*y,y:sn*x+cs*y};
}
const clamp = (x, a, b) => Math.max(a, Math.min(b, x));
const distance = (a,b) => Math.hypot(a.x-b.x, a.y-b.y);
const center = (a,b) => ({x:(a.x+b.x)/2, y:(a.y+b.y)/2});
const valid = p => p && Number.isFinite(p.x) && Number.isFinite(p.y);
const colors = {town:'#ffd68a', host:'#9ae7c1', site:'#fe9483', king:'#fff0b5', convoy:'#85ddeb', danger:'#ff866e'};
function line(c, points, color, width=1, fill=false) {
 c.beginPath();
 for(let i=0;i<points.length;i+=2) c.lineTo(points[i],points[i+1]);
 if(fill){c.fillStyle=color;c.fill()}
 else {c.lineWidth=width;c.strokeStyle=color;c.stroke()}
}
function disc(c,x,y,r,fill,stroke,w=1){
 c.beginPath();c.arc(x,y,r,0,TAU);
 if(fill){c.fillStyle=fill;c.fill()}
 if(stroke){c.strokeStyle=stroke;c.lineWidth=w;c.stroke()}
}
function emblem(c,kind,color,selected){
 c.lineJoin='round';c.lineCap='round';
 const ink='#0b2020';
 disc(c,0,1,selected?17:14,'#0007');
 disc(c,0,0,selected?16:13,selected?color:ink,color,1.5);
 if(selected)disc(c,0,0,19,null,color,1);
 const gold=selected?ink:color, cut=selected?color:ink;
 if(kind==='town'){
  line(c,[-9,1,0,-7,9,1,5,1,5,6,-5,6,-5,1],gold,1,true);
  line(c,[-1,6,-1,2,1,2,1,6],cut,1,true);
  line(c,[-9,0,0,-8,9,0],gold,1.5);
 }else if(kind==='king'){
  line(c,[-8,-5,-4,0,0,-7,4,0,8,-5,6,4,-6,4],gold,1,true);
  line(c,[-5,6,5,6],gold,1.7);
 }else if(kind==='host'){
  line(c,[-5,8,-5,-8],gold,1.8);
  line(c,[-4,-7,7,-7,4,-3,7,1,-4,1],gold,1,true);
 }else if(kind==='site'){
  line(c,[-7,6,-7,-6,-4,-6,-4,-3,-1,-3,-1,-6,1,-6,1,-3,4,-3,4,-6,7,-6,7,6],gold,1,true);
  line(c,[-2,6,-2,1,0,-1,2,1,2,6],cut,1,true);
 }else if(kind==='convoy'){
  line(c,[-8,-5,-6,-5,-4,3,5,3,7,-3,-5,-3],gold,1.8);
  disc(c,-3,6,1.5,gold);disc(c,4,6,1.5,gold);
 }else{
  line(c,[0,-8,8,6,-8,6],gold,1,true);
  line(c,[0,-3,0,1],cut,2);disc(c,0,4,1,cut);
 }
}
function plaque(c,name,x,y,w,h,selected,enemy){
 const half=w/2,v=h/2,d=v*.7;
 c.beginPath();c.moveTo(x-half,y);c.lineTo(x-half+d,y-v);c.lineTo(x+half-d,y-v);
 c.lineTo(x+half,y);c.lineTo(x+half-d,y+v);c.lineTo(x-half+d,y+v);c.closePath();
 const grad=c.createLinearGradient(0,y-v,0,y+v);
 grad.addColorStop(0,selected?'#65401d':'#423322');grad.addColorStop(.55,'#221912');grad.addColorStop(1,'#140e0b');
 c.lineWidth=4;c.strokeStyle='#201508be';c.stroke();c.fillStyle=grad;c.fill();
 c.lineWidth=selected?2:1.3;c.strokeStyle=selected?'#ffe4a0':enemy?'#e19867':'#e5ae50';c.stroke();
 c.fillStyle='#fff1d3';c.textBaseline='middle';c.fillText(name,x,y+.5,w-d*2-9);
}
function hitBox(b,p){return b&&p.x>=b.x&&p.x<=b.x+b.w&&p.y>=b.y&&p.y<=b.y+b.h}
class Atlas {
 constructor(canvas,select,onPan){
  this.land=new ATSRulerLandscape();this.units=new ATSRulerMiniatures();
  this.labels=true;this.onPan=onPan;this.offsets=new Map();
  this.canvas=canvas;this.select=select;
  this.pointers=new Map();this.pins=[];this.frame=0;
  this.camera={x:0,y:0,z:.1};this.bearing=angled;
  const pos=e=>{const b=canvas.getBoundingClientRect();return{x:e.clientX-b.left,y:e.clientY-b.top}};
  canvas.addEventListener('pointerdown',e=>{
   if(e.button!==0)return;
   canvas.setPointerCapture(e.pointerId);
   const p=pos(e);this.pointers.set(e.pointerId,p);
   this.tap=this.pointers.size===1?p:null;
  });
  canvas.addEventListener('pointermove',e=>{
   const prev=this.pointers.get(e.pointerId);if(!prev)return;
   const p=pos(e);if(this.tap&&distance(p,this.tap)>7)this.tap=null;
   this.pointers.set(e.pointerId,p);
   const other=[...this.pointers.values()].find(q=>q!==p);
   if(other){
    const a=center(prev,other),b=center(p,other);
    this.zoom(distance(p,other)/Math.max(1,distance(prev,other)),a,b);
   }else this.pan(prev.x-p.x,prev.y-p.y);
  });
  const end=e=>{
   if(!this.pointers.delete(e.pointerId))return;
   const p=pos(e),tap=this.tap;this.tap=null;
   if(e.type!=='pointerup'||!tap||distance(p,tap)>7)return;
   let hit=this.pins.find(q=>hitBox(q.tag,p)),best=hit?0:27;
   for(const pin of this.pins){
    const d=distance(pin,p);
    if(d<=best){best=d;hit=pin}
   }
   if(!hit)hit=[...this.pins].reverse().find(q=>hitBox(q.bounds,p));
   // Allow taps on bodies near the edge of a formation as well as the standard.
   if(!hit)hit=this.pins.find(pin=>pin.kind==='host'&&Math.abs(p.x-pin.x)<40&&Math.abs(p.y-pin.y)<16);
   this.select(hit,this.worldPoint(p));
  };
  for(const name of ['pointerup','pointercancel','lostpointercapture'])canvas.addEventListener(name,end);
  canvas.addEventListener('wheel',e=>{e.preventDefault();this.zoom(e.deltaY>0?.8:1.25,pos(e))},{passive:false});
  canvas.addEventListener('keydown',e=>{
   const dir={ArrowUp:[0,-1],ArrowDown:[0,1],ArrowLeft:[-1,0],ArrowRight:[1,0]}[e.key];
   if(dir)this.pan(dir[0]*45,dir[1]*45);
   else if(['+','=','-'].includes(e.key))this.zoom(e.key==='-'?.8:1.25);
   else if(e.key==='Enter')this.select(null,{x:this.camera.x,y:this.camera.y});
   else return;
   e.preventDefault();
  });
 }
 set(data,reset=false){
  this.data=data;this.syncLand();this.resize(reset);
 }
 release(){
  cancelAnimationFrame(this.frame);this.frame=0;this.pointers.clear();this.tap=null;
  this.owner=this.source=this.data=this.cache=null;this.cells=[];this.pins=[];
  this.units.reset();this.land.reset?.();this.labels=true;this.offsets.clear();
 }
 syncLand(){
  const w=this.data.game.world;
  if(this.owner!==w||this.source!==w.discovered||this.version!==w.terrainVersion||w.discovered.size<this.cells.length){
   this.owner=w;this.source=w.discovered;this.version=w.terrainVersion;
   this.cell=w.revealCellSize||192;this.cells=[];this.count=0;this.cache=null;
  }
  if(this.count===w.discovered.size)return;
  const start=this.count;let i=0;
  for(const id of w.discovered){
   if(i++<start)continue;
   const [x,y]=id.split(',').map(Number);
   if(Number.isFinite(x)&&Number.isFinite(y))this.cells.push({x,y,seed:ATSUtil.hash(id)});
  }
  this.count=w.discovered.size;
 }
 animate(data){
  this.data=data;
  if(this.count!==data.game.world.discovered.size||this.version!==this.owner.terrainVersion)this.syncLand();
  if(!this.frame&&this.w&&this.h)this.draw();
 }
 resize(reset=false){
  if(!this.data)return;
  const r=this.canvas.getBoundingClientRect();
  if(!r.width||!r.height)return;
  this.w=r.width;this.h=r.height;this.dpr=Math.min(devicePixelRatio||1,2);
  const w=Math.round(this.w*this.dpr),h=Math.round(this.h*this.dpr);
  if(this.canvas.width!==w||this.canvas.height!==h){this.canvas.width=w;this.canvas.height=h}
  if(reset)this.fit();else this.redraw();
 }
 fit(){
  const {game,towns,sites,hosts}=this.data;
  let x1=game.king.x-440,x2=game.king.x+440,y1=game.king.y-440,y2=game.king.y+440;
  for(const p of [...towns,...sites,...hosts]){
   if(!valid(p))continue;
   x1=Math.min(x1,p.x);x2=Math.max(x2,p.x);y1=Math.min(y1,p.y);y2=Math.max(y2,p.y);
  }
  for(const p of this.cells){
   x1=Math.min(x1,p.x*this.cell);x2=Math.max(x2,(p.x+1)*this.cell);
   y1=Math.min(y1,p.y*this.cell);y2=Math.max(y2,(p.y+1)*this.cell);
  }
  const cs=Math.abs(Math.cos(this.bearing)),sn=Math.abs(Math.sin(this.bearing)),w=x2-x1,h=y2-y1;
  const z=Math.max(.0001,Math.min(.38,(this.w-78)/(cs*w+sn*h),(this.h-84)/(cs*h+sn*w)));
  this.minZoom=z*.6;this.camera={x:(x1+x2)/2,y:(y1+y2)/2,z};
  this.redraw();
 }
 // Start close enough to distinguish a marching force from its objective.
 // Fit remains the exact, uncropped overview of all explored cells.
 frameProvince(){
  const {towns,hosts,game}=this.data;
  const army=hosts.find(a=>a.target&&['Attacking','Securing area'].includes(a.order));
  const focus=army||towns[0]||game.king;
  const group=[focus];
  if(army){
   group.push(army.target);
   for(const a of hosts)if(a.target&&distance(a.target,army.target)<1&&distance(a,army)<2400)group.push(a,...(a.approach||[]));
  }
  for(const t of towns)if(distance(t,focus)<2250)group.push(t);
  if(!army&&distance(game.king,focus)<2400)group.push(game.king);
  const local=group.map(p=>rotate(p.x,p.y,this.bearing)),xs=local.map(p=>p.x),ys=local.map(p=>p.y);
  const x=Math.min(...xs),y=Math.min(...ys),w=Math.max(...xs)-x,h=Math.max(...ys)-y;
  const small=this.w<610;
  const z=clamp(Math.min(this.w/(w+(small?730:1230)),this.h/(h+1070)),this.camera.z,.52);
  const centre=rotate(x+w/2,y+h/2+(this.h>550?37/z:0),-this.bearing);
  this.camera={...centre,z};
  this.redraw();
 }
 locate(p){
  if(!valid(p))return;
  this.camera.x=p.x;this.camera.y=p.y;this.camera.z=Math.max(this.camera.z,Math.min(this.w,this.h)/2100);
  this.redraw();
 }
 toggleNorth(){
  this.bearing=this.bearing?0:angled;
  this.offsets.clear();this.units.reset();this.cache=null;this.redraw();
  return !this.bearing;
 }
 point(p){
  const {x,y,z}=this.camera,v=rotate(p.x-x,p.y-y,this.bearing);
  return {x:v.x*z+this.w/2,y:v.y*z+this.h/2};
 }
 worldPoint(p){
  const {x,y,z}=this.camera,v=rotate(p.x-this.w/2,p.y-this.h/2,-this.bearing);
  return {x:v.x/z+x,y:v.y/z+y};
 }
 pan(dx,dy){
  this.onPan?.();
  const v=rotate(dx,dy,-this.bearing);
  this.camera.x+=v.x/this.camera.z;this.camera.y+=v.y/this.camera.z;this.redraw();
 }
 zoom(factor,from={x:this.w/2,y:this.h/2},to=from){
  const before=this.worldPoint(from);
  this.camera.z=clamp(this.camera.z*factor,this.minZoom||.0001,1.25);
  const after=this.worldPoint(to);this.camera.x+=before.x-after.x;this.camera.y+=before.y-after.y;this.redraw();
 }
 redraw(){
  if(!this.frame)this.frame=requestAnimationFrame(()=>{this.frame=0;if(this.data&&this.canvas.isConnected&&this.canvas.clientWidth)this.draw()});
 }
 paintGround(c){
  // An uncharted margin contains only a low-contrast paper texture.
  // The discovery stencil below is the sole source of real geography.
  const origin=this.point({x:0,y:0});
  c.fillStyle='#1b3032';c.fillRect(0,0,this.w,this.h);
  window.ATSProvinceArt?.texture(c,'jungle',origin.x,origin.y,this.w,this.h,920,.13);
  const mist=c.createLinearGradient(0,0,0,this.h);
  mist.addColorStop(0,'#91aca34c');mist.addColorStop(.53,'#081a2326');mist.addColorStop(1,'#10202598');
  c.fillStyle=mist;c.fillRect(0,0,this.w,this.h);
  // Roads, waterways and discovery cells use the same north-up sampling
  // grid as the simulation. Trees and buildings remain upright at any bearing.
  const a=this.bearing,cs=Math.abs(Math.cos(a)),sn=Math.abs(Math.sin(a));
  const north=Object.create(this);
  north.w=cs*this.w+sn*this.h;north.h=cs*this.h+sn*this.w;north.bearing=0;
  this.land.bearing=a;
  c.save();c.translate(this.w/2,this.h/2);c.rotate(a);c.translate(-north.w/2,-north.h/2);
  this.land.terrain(c,north);c.restore();
  const shade=c.createRadialGradient(this.w/2,this.h/2,0,this.w/2,this.h/2,Math.hypot(this.w,this.h)/2);
  shade.addColorStop(0,'#04141b00');shade.addColorStop(1,'#04141b45');c.fillStyle=shade;c.fillRect(0,0,this.w,this.h);
 }
 // Only the terrain is cached. A margin lets the camera follow a marching
 // army or pan short distances without re-painting every discovered grove.
 terrain(c){
  const {x,y,z}=this.camera,ratio=this.dpr,assets=window.ATSVisualAssets?.status;
  const pad=Math.ceil(Math.min(112,Math.max(this.w,this.h)*.15));
  const pw=Math.ceil((this.w+2*pad)*ratio),ph=Math.ceil((this.h+2*pad)*ratio);
  const now=performance.now(),towns=this.data.towns.filter(s=>s.population).map(s=>s.id).sort().join('/');
  let entry=this.cache;
  let shift=entry&&rotate((entry.x-x)*z,(entry.y-y)*z,this.bearing);
  if(!entry||entry.towns!==towns||entry.z!==z||entry.ratio!==ratio||entry.layer.width!==pw||entry.layer.height!==ph||
    Math.abs(shift.x)>=pad-1||Math.abs(shift.y)>=pad-1||entry.assets!==assets||
    (entry.count!==this.count&&(!this.data.live||now-entry.painted>=600))){
   const layer=entry?.layer||document.createElement('canvas');
   if(layer.width!==pw||layer.height!==ph){layer.width=pw;layer.height=ph}
   const view=Object.create(this);
   view.w=this.w+2*pad;view.h=this.h+2*pad;view.canvas=layer;
   const paint=layer.getContext('2d');paint.save();paint.setTransform(ratio,0,0,ratio,0,0);
   view.paintGround(paint);paint.restore();shift={x:0,y:0};
   entry=this.cache={x,y,z,ratio,assets,towns,layer,count:this.count,painted:now};
  }
  c.save();c.setTransform(1,0,0,1,0,0);
  c.drawImage(entry.layer,Math.round((shift.x-pad)*ratio),Math.round((shift.y-pad)*ratio));c.restore();
 }
 // Round the turns along the actual remaining approach. Only the spacing
 // between overlapping lanes and the arrow's dock on the painted gate are
 // screen-space decorations. A pan never makes a pathfinding request.
 flankPath(c,a,b,color){
  const raid=this.data.raid,selected=raid&&distance(raid.at,b)<1;
  const pin=selected&&this.pins.find(t=>t.p===raid.site&&t.door);
  const start=this.point(a),goal=this.point(b);
  const lane=this.data.hosts.filter(f=>f.target&&distance(f.target,b)<1);
  const offset=clamp((lane.indexOf(a)-(lane.length-1)/2)*(this.w<610?15:22),-22,22);
  const path=[start,...a.approach.filter(valid).map(p=>this.point(p))];
  const end=pin?.door&&distance(pin,goal)<pin.bounds.w*.75?pin.door:goal;
  // At province scale a painted city may be larger than its physical
  // footprint. Keep the visible road on the near side of that silhouette.
  if(pin&&end===pin.door){
   const rx=pin.bounds.w*.539+19+Math.abs(offset),ry=pin.bounds.h*.497+19+Math.abs(offset);
   for(const p of path.slice(1)){
    const dx=p.x-pin.x,dy=p.y-(pin.y-pin.bounds.h*.102);
    const k=Math.hypot(dx/rx,dy/ry);
    if(k>0&&k<1){p.x=pin.x+dx/k;p.y=pin.y-pin.bounds.h*.102+dy/k}
   }
  }
  path.push({...end});
  const pts=path.filter((p,i)=>i===0||i===path.length-1||distance(p,path[i-1])>10);
  if(pts.length<2||pts.length===2&&distance(start,end)<12)return;
  const len=pts.length-1;
  if(offset)for(let i=1;i<=len;i++){
   const prev=path[path.indexOf(pts[i])-1],next=pts[Math.min(len,i+1)];
   const angle=Math.atan2(next.y-prev.y,next.x-prev.x);
   pts[i].x-=Math.sin(angle)*offset;pts[i].y+=Math.cos(angle)*offset;
  }
  const trail=new Path2D();
  trail.moveTo(start.x,start.y);
  let length=0;
  const cut=(b,p,d)=>{const k=d/Math.max(1,distance(b,p));return {x:b.x+(p.x-b.x)*k,y:b.y+(p.y-b.y)*k}};
  for(let i=1;i<=len;i++){
   const p=pts[i],prev=pts[i-1],next=pts[i+1];length+=distance(p,prev);
   if(!next){trail.lineTo(p.x,p.y);continue}
   const d=Math.min(43,distance(prev,p)*.34,distance(next,p)*.34);
   const before=cut(p,prev,d),after=cut(p,next,d);
   trail.lineTo(before.x,before.y);trail.quadraticCurveTo(p.x,p.y,after.x,after.y);
  }
  const weight=this.w<640?3.7:5.6,tip=pts[len],last=pts[len-1];
  c.save();c.lineCap='round';c.setLineDash([.45,weight*2.27]);
  c.lineDashOffset=window.ATS?.renderer?.reducedMotion?0:-this.data.game.time*13;
  for(const [ink,w] of [['#632f0899',weight+2.1],[color,weight],['#ffe590',weight*.43]]){
   c.lineWidth=w;c.strokeStyle=ink;c.stroke(trail);
  }
  if(length>34){
   c.translate(tip.x,tip.y);c.rotate(Math.atan2(tip.y-last.y,tip.x-last.x));
   const u=this.w<610?9:14;
   c.setLineDash([]);c.beginPath();c.moveTo(2,0);c.lineTo(-1.56*u,-.85*u);
   c.lineTo(-u,0);c.lineTo(-1.56*u,.85*u);c.closePath();
   c.lineWidth=2;c.strokeStyle='#4c2f16c9';c.stroke();c.fillStyle=color;c.fill();
  }
  c.restore();
 }
 path(c,a,b,color,dash,army=false){
  if(!valid(a)||!valid(b))return;
  if(army&&a.approach)return this.flankPath(c,a,b,color);
  const p=this.point(a),q=this.point(b);
  if(army&&this.data.raid?.bands>1&&distance(b,this.data.raid.at)<1){
   // Separate arrowheads without moving the actual order or its hit area.
   const arrivals=this.data.hosts.filter(f=>f.target&&distance(f.target,b)<1);
   const lane=arrivals.indexOf(a)-(arrivals.length-1)/2;
   const theta=Math.atan2(q.y-p.y,q.x-p.x);
   const offset=clamp(lane*24,-20,20);
   q.x-=Math.sin(theta)*offset;q.y+=Math.cos(theta)*offset;
  }
  const length=distance(p,q);
  if(length<12||Math.max(p.x,q.x)<-100||Math.min(p.x,q.x)>this.w+100||
     Math.max(p.y,q.y)<-100||Math.min(p.y,q.y)>this.h+100)return;
  const angle=Math.atan2(q.y-p.y,q.x-p.x),bend=clamp((p.y-q.y)*.19,-38,38);
  const trail=new Path2D();
  trail.moveTo(0,0);trail.bezierCurveTo(length*.31,bend,length*.72,-bend,length,0);
  const weight=army?(this.w<640?3.7:5.6):2.7;
  c.save();c.translate(p.x,p.y);c.rotate(angle);
  c.lineCap='round';c.setLineDash(army?[.45,weight*2.3]:dash);
  c.lineDashOffset=window.ATS?.renderer?.reducedMotion?0:-this.data.game.time*13;
  c.lineWidth=weight+2.1;c.strokeStyle=army?'#632f0899':'#071911ad';c.stroke(trail);
  c.strokeStyle=color;c.lineWidth=weight;c.stroke(trail);
  if(army){
   c.lineWidth=weight*.43;c.strokeStyle='#ffe590';c.stroke(trail);
  }
  if(length>44){
   c.translate(length,0);c.rotate(Math.atan2(bend,length*.28));
   const u=army?clamp(length*.065,8,16):6;
   c.setLineDash([]);c.beginPath();c.moveTo(2,0);c.lineTo(-1.56*u,-.85*u);
   c.lineTo(-u,0);c.lineTo(-1.56*u,.85*u);c.closePath();
   c.lineWidth=2;c.strokeStyle='#4c2f16c9';c.stroke();c.fillStyle=color;c.fill();
  }
  c.restore();
 }
 draw(){
  const c=this.canvas.getContext('2d');
  c.setTransform(this.dpr,0,0,this.dpr,0,0);this.terrain(c);
  const {game,towns,sites,hosts,provinces,routes,threats,tab,id,goal}=this.data;
  const add=(kind,p,label,target,selected=false,color=colors[kind])=>{
   if(!valid(p))return;
   const q=this.point(p);
   const pad=kind==='site'&&p.city?370:kind==='town'?160:55;
   if(q.x < -pad||q.x>this.w+pad||q.y < -pad||q.y>this.h+pad)return;
   this.pins.push({...q,kind,p,label,target,selected,color,compact:this.w<610,bearing:this.bearing});
  };
  this.pins=[];
  const paint=new Map();
  for(const province of provinces)for(const s of province.members){
   if(province.active.includes(s))paint.set(s.id,province.color);
   if(tab==='provinces'&&s!==province.seat)this.path(c,province.seat,s,province.color,[2,6]);
  }
  for(const s of towns){
   const p=this.point(s),color=paint.get(s.id)||colors.town;
   if(tab==='provinces')disc(c,p.x,p.y,Math.max(22,(s.radius||180)*this.camera.z),color+'1c',color+'77');
   if(s.attack)disc(c,p.x,p.y,22,null,colors.danger,2);
  }
  for(const {source,target,route,carrier} of routes){
   this.path(c,source,target,route.risk?'#ffba74':colors.convoy,[6,5]);
   if(carrier)add('convoy',carrier,route.status,source);
  }
  for(const t of threats){
   this.path(c,t,t.goal||game.settlement(t.targetId),colors.danger,[7,4]);
   add('danger',t,t.label,t);
  }
  for(const s of sites)add('site',s,s.name||s.type||'Outpost',s,tab==='threats'&&s.id===id,s.cleared?'#90ac97':colors.site);
  add('king',game.king,'King',game.king);
  for(const s of towns)add('town',s,s.name,s,tab!=='hosts'&&tab!=='threats'&&s.id===id,paint.get(s.id));
  for(const a of hosts)add('host',a,a.name+' · '+a.count,a,tab==='hosts'&&a.id===id,a.color);
  if(goal&&valid(goal)){
   const p=this.point(goal);disc(c,p.x,p.y,22,null,'#fff6c4',1.5);
  }
  const priority={site:1,town:2,king:3,convoy:4,danger:5,host:6};
  this.pins.sort((a,b)=>priority[a.kind]-priority[b.kind]||Number(a.selected)-Number(b.selected));
  // Move adjacent markers just enough to pick each one. Keep a leader
  // line back to their true location, used for every order.
  const occupied=[],offsets=new Map();
  for(const pin of this.pins){
   const {x,y}=pin;
   for(let n=0;n<24&&occupied.some(q=>distance(q,pin)<35);n++){
    const radius=37+Math.floor(n/8)*32,angle=n*Math.PI/4;
    pin.x=clamp(x+radius*Math.cos(angle),15,this.w-15);pin.y=clamp(y+radius*Math.sin(angle),15,this.h-15);
   }
   // Ease collision displacement only. The world position and camera
   // always remain exact when the force marches, turns, or gets an order.
   if(pin.kind!=='site'&&pin.kind!=='town'){
    const key=pin.kind+':'+(pin.p.id??pin.p.siteId+'>'+pin.p.targetId);
    const prev=this.offsets.get(key);
    if(prev&&prev.z===this.camera.z&&this.data.live){
     const weight=1-Math.exp(-15*Math.max(0,game.time-prev.time));
     pin.x=x+prev.dx+(pin.x-x-prev.dx)*weight;
     pin.y=y+prev.dy+(pin.y-y-prev.dy)*weight;
    }
    offsets.set(key,{dx:pin.x-x,dy:pin.y-y,z:this.camera.z,time:game.time});
   }
   if(Math.hypot(x-pin.x,y-pin.y)>4)line(c,[x,y,pin.x,pin.y],'#e6ddacac',1.5);
   occupied.push(pin);
  }
  this.offsets=offsets;
  const landmarks=this.pins.filter(p=>p.kind==='town'||p.kind==='site');
  for(const p of landmarks){
   const radius=(p.p.city?262:p.kind==='town'?96:38)*clamp(Math.sqrt(this.camera.z/.4),.33,1.52);
   if(this.data.raid?.site===p.p)p.gate=this.point(this.data.raid.at);
   let density=1;
   for(const other of landmarks){
    if(p===other)continue;
    const separation=distance(p,other);
    if(separation<radius+22)density=Math.min(density,clamp((separation-16)/radius,.38,1));
   }
   p.density=density;
  }
  for(const isLand of [true,false]){
   for(const p of this.pins){
    if((p.kind==='site'||p.kind==='town')!==isLand)continue;
    c.save();
    const painted=(isLand?this.land:this.units).draw(c,p,game,this.camera.z);
    c.restore();
    if(!painted){c.save();c.translate(p.x,p.y);emblem(c,p.kind,p.color,p.selected);c.restore()}
   }
   if(isLand)for(const a of hosts){
    if(a.target)this.path(c,a,a.target,'#ffb521',[4,8],true);
   }
  }
  const labels=[],compact=this.w<580||this.camera.z<.14;
  const raid=this.data.raid;
  if(raid?.site&&this.labels){
   const p=this.point(raid.at);
   const tag=this.pins.find(t=>t.kind==='site'&&t.p.id===raid.site.id);
   if(tag){
    // Anchor a gate label above the target and leave the tips of every
    // incoming arrow clear. Dispatch still receives the real objective.
    const dock=tag.door&&distance(tag,p)<tag.bounds.w*.75&&raid.title.endsWith(' Gate')?tag.door:p;
    tag.label=raid.title;tag.caption={x:dock.x,y:dock.y-46};tag.raid=true;
   }
  }
  const rank=p=>Number(p.selected)*10+(p.kind==='town'||p.p.city?5:p.kind==='host'?4:p.kind==='site'?1:2);
  for(const p of [...this.pins].sort((a,b)=>rank(b)-rank(a))){
   if(!p.label||!this.labels)continue;
   if(p.kind==='site'&&!p.selected&&tab!=='threats'&&!p.p.city&&(compact||this.data.brief))continue;
   if(this.data.brief&&(p.kind==='king'||p.kind==='host'&&!p.selected))continue;
   const name=String(p.label).length>32?String(p.label).slice(0,30)+'…':String(p.label);
   const big=!compact&&(p.kind==='town'||p.p.city||p.selected),h=big?30:23;
   c.font='600 '+(big?17:12)+'px "Segoe UI",sans-serif';c.textAlign='center';
   const w=Math.min(this.w*.75,big?290:210,c.measureText(name).width+27),x=clamp(p.caption?.x??p.x,w/2+3,this.w-w/2-3);
   const gap=Math.max(h+4,p.gap||0);
   if(p.x<0||p.x>this.w||p.y<0||p.y>this.h)continue;
   const slots=p.caption?[p.caption.y-p.y,p.caption.y-p.y-35,p.caption.y-p.y+93]:[gap,p.bounds?p.bounds.y-p.y-12:-gap-4,gap+h+3];
   for(const offset of slots){
    const y=p.y+offset;
    if(y<16||y>this.h-16||x+w/2>this.w-59&&y<228||x-w/2<55&&y<155||
       labels.some(b=>Math.abs(b.y-y)<(b.h+h)/2+3&&Math.abs(b.x-x)<(b.w+w)/2+4)||
       occupied.some(q=>q!==p&&Math.abs(q.y-y)<25&&Math.abs(q.x-x)<w/2+14))continue;
    plaque(c,name,x,y,w,h,p.selected,p.kind==='site'&&!p.p.cleared);
    p.tag={x:x-w/2,y:y-h/2,w,h};labels.push({x,y,w,h});break;
   }
  }
  const n=Math.pow(2,Math.round(Math.log2(60/this.camera.z))),w=n*this.camera.z;
  c.save();c.translate(this.w-22-w,this.h-18);c.shadowColor='#071308';c.shadowBlur=3;
  line(c,[0,-4,0,0,w,0,w,-4],'#ede5c8',1.6);
  c.fillStyle='#fff0cf';c.font='600 11px system-ui';c.textAlign='center';c.textBaseline='bottom';c.fillText(n+' paces',w/2,-5);
  c.restore();
 }
}
window.ATSRulerAtlas=Atlas;
})();
