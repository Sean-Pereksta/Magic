/* North-up atlas. Read only explored cells. Never ask the world to stream
   anything on behalf of a pan, pinch or inspection of a remote province. */
(() => {
'use strict';
const TAU = Math.PI * 2;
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
class Atlas {
 constructor(canvas,select,onPan){
  this.land=new ATSRulerLandscape();this.units=new ATSRulerMiniatures();
  this.labels=true;this.onPan=onPan;this.offsets=new Map();
  this.canvas=canvas;this.select=select;
  this.pointers=new Map();this.pins=[];this.frame=0;
  this.camera={x:0,y:0,z:.1};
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
   let hit=null,best=27;
   for(const pin of this.pins){
    const d=distance(pin,p);
    if(d<=best){best=d;hit=pin}
   }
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
  this.owner=this.source=this.data=this.cache=this.paper=null;this.cells=[];this.pins=[];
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
  const z=Math.max(.0001,Math.min(.38,(this.w-78)/(x2-x1),(this.h-84)/(y2-y1)));
  this.minZoom=z*.6;this.camera={x:(x1+x2)/2,y:(y1+y2)/2,z};
  this.redraw();
 }
 locate(p){
  if(!valid(p))return;
  this.camera.x=p.x;this.camera.y=p.y;this.camera.z=Math.max(this.camera.z,Math.min(this.w,this.h)/2100);
  this.redraw();
 }
 point(p){
  const {x,y,z}=this.camera;
  return {x:(p.x-x)*z+this.w/2,y:(p.y-y)*z+this.h/2};
 }
 worldPoint(p){
  const {x,y,z}=this.camera;
  return {x:(p.x-this.w/2)/z+x,y:(p.y-this.h/2)/z+y};
 }
 pan(dx,dy){this.onPan?.();this.camera.x+=dx/this.camera.z;this.camera.y+=dy/this.camera.z;this.redraw()}
 zoom(factor,from={x:this.w/2,y:this.h/2},to=from){
  const before=this.worldPoint(from);
  this.camera.z=clamp(this.camera.z*factor,this.minZoom||.0001,1.25);
  const after=this.worldPoint(to);this.camera.x+=before.x-after.x;this.camera.y+=before.y-after.y;this.redraw();
 }
 redraw(){
  if(!this.frame)this.frame=requestAnimationFrame(()=>{this.frame=0;if(this.data&&this.canvas.isConnected&&this.canvas.clientWidth)this.draw()});
 }
 paintGround(c){
  const step=this.cell*this.camera.z;
  const origin=this.point({x:0,y:0});
  c.fillStyle='#0b2025';c.fillRect(0,0,this.w,this.h);
  // Etched folio border in the uncharted margins. It is decorative and
  // contains no sampled information about undiscovered tiles.
  if(!this.paper||this.paper.width!==this.canvas.width||this.paper.height!==this.canvas.height){
   const paper=this.paper=document.createElement('canvas');
   paper.width=this.canvas.width;paper.height=this.canvas.height;
   const brush=paper.getContext('2d');
   brush.scale(this.dpr,this.dpr);
   for(const flip of [false,true]){
    brush.save();
    if(flip){brush.translate(this.w,this.h);brush.rotate(Math.PI)}
    brush.scale(Math.max(1,this.w/720),Math.max(1,this.h/610));
    for(let i=0;i<26;i++){
     const a=i*7;
     brush.beginPath();brush.moveTo(-1,232-a);
     brush.bezierCurveTo(42,206-a,102-a*.2,246-a,148-a*.4,147-a*.5);
     brush.bezierCurveTo(213-a*.6,18-a*.45,325-a,145-a*.66,407-a,-1);
     brush.strokeStyle=i%5===0?'#90ac8f24':'#90ac8f11';brush.lineWidth=.8;brush.stroke();
    }
    brush.restore();
   }
  }
  c.drawImage(this.paper,0,0,this.w,this.h);
  const grid=clamp(step*4,60,170);
  for(let x=origin.x%grid;x<this.w;x+=grid)line(c,[x,0,x,this.h],'#c1dac311');
  for(let y=origin.y%grid;y<this.h;y+=grid)line(c,[0,y,this.w,y],'#c1dac311');
  this.land.terrain(c,this);
  const shade=c.createRadialGradient(this.w/2,this.h/2,0,this.w/2,this.h/2,Math.hypot(this.w,this.h)/2);
  shade.addColorStop(0,'#04141b00');shade.addColorStop(1,'#04141b45');c.fillStyle=shade;c.fillRect(0,0,this.w,this.h);
 }
 // Only the terrain is cached. A margin lets the camera follow a marching
 // army or pan short distances without re-painting every discovered grove.
 terrain(c){
  const {x,y,z}=this.camera,ratio=this.dpr,assets=window.ATSVisualAssets?.status;
  const pad=Math.ceil(Math.min(112,Math.max(this.w,this.h)*.15));
  const pw=Math.ceil((this.w+2*pad)*ratio),ph=Math.ceil((this.h+2*pad)*ratio);
  const now=performance.now();
  let entry=this.cache;
  if(!entry||entry.z!==z||entry.ratio!==ratio||entry.layer.width!==pw||entry.layer.height!==ph||
    Math.abs((x-entry.x)*z)>=pad-1||Math.abs((y-entry.y)*z)>=pad-1||entry.assets!==assets||
    (entry.count!==this.count&&(!this.data.live||now-entry.painted>=600))){
   const layer=entry?.layer||document.createElement('canvas');
   if(layer.width!==pw||layer.height!==ph){layer.width=pw;layer.height=ph}
   const view=Object.create(this);
   view.w=this.w+2*pad;view.h=this.h+2*pad;view.canvas=layer;
   const paint=layer.getContext('2d');paint.save();paint.setTransform(ratio,0,0,ratio,0,0);
   view.paintGround(paint);paint.restore();this.paper=view.paper;
   entry=this.cache={x,y,z,ratio,assets,layer,count:this.count,painted:now};
  }
  c.save();c.setTransform(1,0,0,1,0,0);
  c.drawImage(entry.layer,Math.round(((entry.x-x)*z-pad)*ratio),Math.round(((entry.y-y)*z-pad)*ratio));c.restore();
 }
 path(c,a,b,color,dash){
  if(!valid(a)||!valid(b))return;
  const p=this.point(a),q=this.point(b),angle=Math.atan2(q.y-p.y,q.x-p.x);
  line(c,[p.x,p.y,q.x,q.y],'#061b22a8',4);
  c.setLineDash(dash);c.lineDashOffset=window.ATS?.renderer?.reducedMotion?0:-this.data.game.time*12;line(c,[p.x,p.y,q.x,q.y],color,1.7);c.setLineDash([]);c.lineDashOffset=0;
  if(distance(p,q)>52){
   const m=center(p,q);c.save();c.translate(m.x,m.y);c.rotate(angle);
   line(c,[-4,-5,4,0,-4,5],color,2);c.restore();
  }
 }
 draw(){
  const c=this.canvas.getContext('2d');
  c.setTransform(this.dpr,0,0,this.dpr,0,0);this.terrain(c);
  const {game,towns,sites,hosts,provinces,routes,threats,tab,id,goal}=this.data;
  const add=(kind,p,label,target,selected=false,color=colors[kind])=>{
   if(!valid(p))return;
   const q=this.point(p);
   if(q.x<-24||q.x>this.w+24||q.y<-24||q.y>this.h+24)return;
   this.pins.push({...q,kind,p,label,target,selected,color});
  };
  this.pins=[];
  const paint=new Map();
  for(const province of provinces)for(const s of province.members){
   if(province.active.includes(s))paint.set(s.id,province.color);
   if(tab==='provinces'&&s!==province.seat)this.path(c,province.seat,s,province.color,[2,6]);
  }
  for(const s of towns){
   const p=this.point(s),color=paint.get(s.id)||colors.town;
   disc(c,p.x,p.y,Math.max(22,(s.radius||180)*this.camera.z),color+'1c',color+'77');
   if(s.attack)disc(c,p.x,p.y,22,null,colors.danger,2);
  }
  for(const {source,target,route,carrier} of routes){
   this.path(c,source,target,route.risk?'#ffba74':colors.convoy,[6,5]);
   if(carrier)add('convoy',carrier,route.status,source);
  }
  for(const a of hosts){
   if(a.target)this.path(c,a,a.target,a.color,[3,4]);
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
  for(const p of this.pins){
   c.save();
   const artist=p.kind==='site'||p.kind==='town'?this.land:this.units;
   const painted=artist.draw(c,p,game,this.camera.z);
   c.restore();
   if(!painted){c.save();c.translate(p.x,p.y);emblem(c,p.kind,p.color,p.selected);c.restore()}

  }
  const labels=[];const compact=this.w<580||this.camera.z<.14;
  for(const p of [...this.pins].reverse()){
   if(!p.label||!this.labels)continue;
   if(compact&&p.kind==='site'&&!p.selected&&tab!=='threats'&&!p.p.city)continue;
   const name=String(p.label).length>32?String(p.label).slice(0,30)+'…':String(p.label);
   c.font='600 11px system-ui';c.textAlign='center';
   const w=Math.min(168,c.measureText(name).width+14),x=clamp(p.x,w/2+3,this.w-w/2-3);
   const before=labels.length;
   const gap=p.kind==='host'||p.kind==='town'||p.kind==='site'?33:29;
   for(const offset of [gap,-gap-4]){
    const y=p.y+offset;
    if(y<11||y>this.h-11||x+w/2>this.w-59&&y<162||x-w/2<55&&y<155||x-w/2<92&&y>this.h-45||labels.some(b=>Math.abs(b.y-y)<21&&Math.abs(b.x-x)<(b.w+w)/2+4)
     ||occupied.some(q=>Math.abs(q.y-y)<24&&Math.abs(q.x-x)<w/2+14))continue;
    c.fillStyle=p.selected?'#07251cf7':'#061514df';c.beginPath();c.roundRect(x-w/2,y-10,w,20,5);c.fill();
    if(p.selected){c.strokeStyle=p.color;c.lineWidth=1;c.stroke()}
    c.fillStyle=p.color;c.fillText(name,x,y+3.5,w-10);labels.push({x,y,w});break;
   }
   if(before===labels.length&&p.kind==='host'){
    const tx=clamp(p.x+20,18,this.w-18),ty=clamp(p.y-14,12,this.h-12);
    const width=c.measureText(String(p.p.count)).width+10;
    c.fillStyle='#081a1bf5';c.beginPath();c.roundRect(tx-width/2,ty-9,width,18,5);c.fill();
    c.fillStyle=p.color;c.fillText(String(p.p.count),tx,ty+3);labels.push({x:tx,y:ty,w:width});
   }
  }
  c.save();c.translate(24,27);c.fillStyle='#ded3a6';c.font='bold 10px Georgia';c.textAlign='center';c.fillText('N',0,-9);
  line(c,[-5,7,0,-6,5,7,0,4],'#ded3a6',1,true);c.restore();
  const n=Math.pow(2,Math.round(Math.log2(60/this.camera.z))),w=n*this.camera.z;
  line(c,[14,this.h-16,14,this.h-12,14+w,this.h-12,14+w,this.h-16],'#ccccac',1.5);
  c.fillStyle='#dad8b9';c.font='10px system-ui';c.textAlign='left';c.fillText(n+' paces',14,this.h-20);
 }
}
window.ATSRulerAtlas=Atlas;
})();
