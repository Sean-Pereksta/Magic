/* North-up atlas. Read only explored cells. Never ask the world to stream
   anything on behalf of a pan, pinch or inspection of a remote province. */
(() => {
'use strict';
const TAU = Math.PI * 2;
const clamp = (x, a, b) => Math.max(a, Math.min(b, x));
const distance = (a,b) => Math.hypot(a.x-b.x, a.y-b.y);
const center = (a,b) => ({x:(a.x+b.x)/2, y:(a.y+b.y)/2});
const valid = p => p && Number.isFinite(p.x) && Number.isFinite(p.y);
const forest = ['#26483f','#25463d','#284d41','#23463f','#274b3e'];
const palettes = {wetland:'#265050', rocky:'#535e56', ruins:'#575644', farmland:'#565e3e'};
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
function terrainStamp(c,kind,x,y,k){
 c.save();c.translate(x,y);c.scale(k,k);
 if(kind==='forest'){
  line(c,[0,1,0,6],'#132c28',1.6);
  line(c,[-5,3,-3,0,-4,0,0,-7,4,0,3,0,5,3],'#142e29',1,true);
  line(c,[-4,0,0,-7,-1,0,-4,2], '#658365',1,true);
 }else if(kind==='rocky'){
  line(c,[-8,4,-1,-6,2,-2,4,-4,9,4],'#293e39',1,true);
  line(c,[-7,3,-1,-6,0,0,-2,-2],'#a4ac95',1,true);
 }else if(kind==='water'||kind==='wetland'){
  line(c,[-5,0,-2,-1,2,0,5,-1],'#74a4a3',.8);
 }else if(kind==='farmland'){
  for(let i=-3;i<=3;i+=3)line(c,[i-2,3,i+2,-3],'#898555',1);
 }
 c.restore();
}
class Atlas {
 constructor(canvas,select){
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
   let hit=null,best=22;
   for(const pin of this.pins){
    const d=distance(pin,p);
    if(d<=best){best=d;hit=pin}
   }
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
  const w=data.game.world;
  if(this.owner!==w||this.version!==w.terrainVersion||this.count!==w.discovered.size){
   this.owner=w;this.count=w.discovered.size;this.version=w.terrainVersion;
   this.cell=w.revealCellSize||192;
   this.cells=[];
   for(const id of w.discovered){
    const [x,y]=id.split(',').map(Number);
    if(Number.isFinite(x)&&Number.isFinite(y))this.cells.push({x,y,seed:ATSUtil.hash(id)});
   }
  }
  this.data=data;this.resize(reset);
 }
 resize(reset=false){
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
 pan(dx,dy){this.camera.x+=dx/this.camera.z;this.camera.y+=dy/this.camera.z;this.redraw()}
 zoom(factor,from={x:this.w/2,y:this.h/2},to=from){
  const before=this.worldPoint(from);
  this.camera.z=clamp(this.camera.z*factor,this.minZoom||.0001,1.25);
  const after=this.worldPoint(to);this.camera.x+=before.x-after.x;this.camera.y+=before.y-after.y;this.redraw();
 }
 redraw(){
  if(!this.frame)this.frame=requestAnimationFrame(()=>{this.frame=0;if(this.canvas.isConnected&&this.canvas.clientWidth)this.draw()});
 }
 terrain(c){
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
  // Bound detail when zoomed out. Cache terrain samples, not a bitmap the
  // size of the entire kingdom. A close view samples 64-pace terrain tiles.
  const detail=step>18?3:1;
  for(const cell of this.cells){
   const x=origin.x+cell.x*step,y=origin.y+cell.y*step;
   if(x+step<0||y+step<0||x>this.w||y>this.h)continue;
   const d=step/detail;
   if(!cell[detail]){
    const samples=[];
    for(let i=0;i<detail*detail;i++){
     const t=this.owner.terrain((cell.x+(i%detail+.5)/detail)*this.cell,(cell.y+(Math.floor(i/detail)+.5)/detail)*this.cell);
     samples.push(t.water?'water':t.road?'road':t.biome);
    }
    cell[detail]=samples;
   }
   cell[detail].forEach((kind,i)=>{
    const px=x+(i%detail)*d,py=y+Math.floor(i/detail)*d;
    const seed=(cell.seed+i*32771)>>>0;
    c.fillStyle=kind==='water'?'#215064':kind==='road'?'#756949':palettes[kind]||forest[seed%5];
    c.fillRect(px,py,d+.75,d+.75);
    if(d<5)return;
    const stamps=Math.min(8,Math.ceil(d/16));
    for(let j=0;j<stamps;j++){
     const u=((seed>>(j*3))&15)/20+.12,v=((seed>>(j*3+5))&15)/20+.12;
     terrainStamp(c,kind,px+u*d,py+v*d,clamp(d/20,.35,1.25));
    }
   });
  }
  const shade=c.createRadialGradient(this.w/2,this.h/2,0,this.w/2,this.h/2,Math.hypot(this.w,this.h)/2);
  shade.addColorStop(0,'#04141b00');shade.addColorStop(1,'#04141b66');c.fillStyle=shade;c.fillRect(0,0,this.w,this.h);
 }
 path(c,a,b,color,dash){
  if(!valid(a)||!valid(b))return;
  const p=this.point(a),q=this.point(b),angle=Math.atan2(q.y-p.y,q.x-p.x);
  line(c,[p.x,p.y,q.x,q.y],'#061b22a8',4);
  c.setLineDash(dash);line(c,[p.x,p.y,q.x,q.y],color,2);c.setLineDash([]);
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
  this.pins.sort((a,b)=>Number(a.selected)-Number(b.selected));
  // Move adjacent markers just enough to pick each one. Keep a leader
  // line back to their true location, used for every order.
  const occupied=[];
  for(const pin of this.pins){
   const {x,y}=pin;
   for(let n=0;n<24&&occupied.some(q=>distance(q,pin)<33);n++){
    const radius=34+Math.floor(n/8)*32,angle=n*Math.PI/4;
    pin.x=clamp(x+radius*Math.cos(angle),15,this.w-15);pin.y=clamp(y+radius*Math.sin(angle),15,this.h-15);
   }
   if(pin.x!==x||pin.y!==y)line(c,[x,y,pin.x,pin.y],'#e6ddacac',1.5);
   occupied.push(pin);
  }
  for(const p of this.pins){
   c.save();c.translate(p.x,p.y);emblem(c,p.kind,p.color,p.selected);c.restore();
  }
  const labels=[];
  for(const p of [...this.pins].reverse()){
   if(!p.label)continue;
   const name=String(p.label).slice(0,32);
   c.font='600 11px system-ui';c.textAlign='center';
   const w=Math.min(168,c.measureText(name).width+14),x=clamp(p.x,w/2+3,this.w-w/2-3);
   for(const offset of [29,-29]){
    const y=p.y+offset;
    if(y<11||y>this.h-11||x+w/2>this.w-59&&y<162||labels.some(b=>Math.abs(b.y-y)<21&&Math.abs(b.x-x)<(b.w+w)/2+4)
     ||occupied.some(q=>Math.abs(q.y-y)<24&&Math.abs(q.x-x)<w/2+14))continue;
    c.fillStyle='#07181bea';c.beginPath();c.roundRect(x-w/2,y-10,w,20,5);c.fill();
    c.fillStyle=p.color;c.fillText(name,x,y+3.5,w-10);labels.push({x,y,w});break;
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
