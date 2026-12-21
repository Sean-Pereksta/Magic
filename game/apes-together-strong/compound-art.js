/* Static ground belongs to the physical site. Rebuild a village's apron
   when a plot, path or completed building changes. Small touches such as
   the wheels, deck boards and lamp pools are baked, never repainted per tick. */
(()=>{
'use strict';
const art=window.ATSProvinceArt,clamp=(n,a,b)=>Math.max(a,Math.min(b,n));
const iso=(x,y)=>[(x-y)*.8,(x+y)*.42];
const slabs=new Set(['garage','depot','house','barracks','prisonControl','commandHouse','tent','radio','generator','cage','vehicle','tower','alarm','fuel','fuelDepot']);
function trace(c,points){
 c.beginPath();c.moveTo(...points[0]);for(let i=1;i<points.length;i++)c.lineTo(...points[i]);
}
function stroke(c,pts,color,width){
 trace(c,pts);c.strokeStyle=color;c.lineWidth=width;c.stroke();
}
function rect(c,x,y,w,h,col){c.fillStyle=col;c.fillRect(x,y,w,h)}
function smear(c,x,y,w,h,tone){
 c.save();c.translate(x,y);c.scale(w,h);
 const g=c.createRadialGradient(0,0,.08,0,0,1);
 g.addColorStop(0,tone+'bd');g.addColorStop(.66,tone+'58');g.addColorStop(1,tone+'00');
 rect(c,-1,-1,2,2,g);c.restore();
}
function stipple(c,rand,x,y,w,h,n){
 for(let i=0;i<n;i++){
  const a=x+rand()*w,b=y+rand()*h,k=rand()*2.25+1;
  rect(c,a,b,k,k*.76,rand()<.45?'#2f261956':'#ffe3a840');
 }
}
function tread(c,x1,y1,x2,y2,w,rand){
 const n=Math.hypot(x2-x1,y2-y1);if(n<8)return;
 c.save();c.translate(x1,y1);c.rotate(Math.atan2(y2-y1,x2-x1));
 rect(c,0,-w*.54,n,w*1.08,'#3d261580');
 for(let x=0;x<n-2;x+=5.8){
  const width=w+rand()*3,dx=Math.min(n-x,5.25),v=rand();
  rect(c,x,-width/2,dx,width,v>.5?'#aa7142':v>.23?'#90603a':'#ba8453');
  rect(c,x,-width/2,.96,width,'#e8b66e');
  rect(c,x,-width/2,dx,1.55,'#ffe5a54a');
  for(const s of [-1,1])rect(c,x+dx*.43,s*w*.32,1.45,1.42,'#402817');
 }
 c.restore();
}
function path(c,pts,w,earth,rand,mode){
 if(pts.length<2)return;
 c.lineCap='round';c.lineJoin='round';
 for(const [mul,ink] of [[1.65,'#76573424'],[1.3,'#896c3c35'],[1.08,'#b18c545c']])stroke(c,pts,ink,w*mul);
 c.save();c.globalAlpha*=mode==='village'?.82:.55;stroke(c,pts,earth||'#bb8856',w);c.restore();
 stroke(c,pts,mode==='village'?'#f1c37e42':'#725b4847',w*.69);
 for(let i=1;i<pts.length;i++){
  const [x,y]=pts[i-1],[dx,dy]=pts[i],d=Math.hypot(dx-x,dy-y);
  if(d<3)continue;
  c.save();c.translate(x,y);c.rotate(Math.atan2(dy-y,dx-x));
  if(mode==='truck')for(const s of [-1,1]){
   const py=s*w*.26;
   rect(c,0,py-3,d,6,'#45362d55');rect(c,0,py+3,d,1.8,'#efd6a658');
   for(let t=0;t<d;t+=8)rect(c,t,py-2,2,4,'#33281a4a');
  }
  stipple(c,rand,0,-w*.6,d,w*1.2,Math.floor(d*.22));c.restore();
 }
}
function paintVillage(c,s,plots,rand,earth){
 const paths=s.paths||[],connected=new Set();
 for(const route of paths){
  const points=(route.points||[route.from,route.to]).filter(p=>p&&Number.isFinite(p.x)&&Number.isFinite(p.y)).map(p=>[p.x-s.x,p.y-s.y]);
  if(points.length<2)continue;
  path(c,points,clamp((route.width||13)*1.46,14,29),earth,rand,'village');
  connected.add(points.at(-1).join());
 }
 for(const o of plots){
  const x=o.x-s.x,y=o.y-s.y,kind=o.kind||o.type;
  if(kind==='barrier'||kind==='lodge'||!x&&!y)continue;
  if(!connected.has([x,y].join())&&Math.hypot(x,y)<240){
   path(c,[[0,0],[x*.56+y*.06,y*.54-x*.08],[x,y]],14,earth,rand,'village');
  }
  const yard=/work|training|Hall|canopy|longhouse|storage/.test(kind)?51:36;
  smear(c,x,y,yard*1.37,yard*1.21,'#aa7842');smear(c,x+5,y+4,yard,yard*.86,'#443418');
  if(!/orchard|garden|wood|lumber|battery|tower|lookout/i.test(kind)){
   // A narrow raised timber apron in front of the steps.
   tread(c,x+12,y+12,x+26,y+26,yard*.54,rand);
  }
 }
 const R=s.expansionLevel>=2?83:s.level>=3?69:53;
 smear(c,0,0,R*1.38,R*1.36,'#9c6839');
 c.save();c.beginPath();c.arc(0,0,R,0,Math.PI*2);c.clip();
 if(earth){c.globalAlpha*=.48;rect(c,-R,-R,2*R,2*R,earth)}c.restore();
 for(let i=0;i<40;i++){
  const a=Math.PI*i/20;if(Math.cos(4*a)<-.66)continue;
  const x=Math.cos(a)*R,y=Math.sin(a)*R;
  c.save();c.translate(x,y);c.rotate(a);
  rect(c,-4,-R*.085,6,R*.155,'#332617');
  rect(c,-4,-R*.085,5,R*.14,rand()>.5?'#cfb185':'#ac875c');c.restore();
 }
 tread(c,R*.18,R*.18,R*.96,R*.96,26,rand);
}
function paintYard(c,s,plots,rand,earth){
 const ex=s.extentX||s.radius*.86,ey=s.extentY||s.radius*.86;
 const paved=window.ATSVisualAssets?.get('paving');
 const base=s.military,quiet=s.type==='hunter'||s.type==='logging';
 const color=quiet?'#80532b':base?'#756452':'#8d724c';
 const expand=base?8:-10;
 for(let i=4;i>=0;i--){
  c.save();c.beginPath();const x=ex+expand+i*6,y=ey+expand+i*6;
  c.roundRect(-x,-y,x*2,y*2,base?14+i*3:Math.min(x,y)*.55+i*5);
  c.clip();
  c.globalAlpha*=i?.115:quiet?.38:.63;
  rect(c,-x,-y,x*2,y*2,color);
  c.globalAlpha*=.77;
  if(earth)rect(c,-x,-y,x*2,y*2,earth);
  if(!i&&base&&paved){
   c.globalAlpha=.5;
   for(let u=-x;u<x;u+=183)for(let v=-y;v<y;v+=183)c.drawImage(paved,516,516,504,504,u,v,184,184);
  }
  c.restore();
 }
 c.save();
 stipple(c,rand,-ex,-ey,ex*2,ey*2,Math.round((ex+ey)*.97));
 const main=base?40:0;
 const gate=plots.find(o=>o.type==='gate'&&o.y>s.y),rear=plots.find(o=>o.type==='gate'&&o.y<s.y);
 const y1=rear?rear.y-s.y-42:-ey-10,y2=gate?gate.y-s.y+56:ey+16;
 const a=rear?rear.x-s.x:s.serviceEntrance?s.serviceEntrance.x-s.x:0,b=gate?gate.x-s.x:0;
 const road=[[a,y1],[a,-ey*.72],[main,-ey*.49],[main,ey*.36],[b,ey*.67],[b,y2]];
 const width=base?63:quiet?27:42;
 path(c,road,width,earth,rand,quiet?'trail':'truck');
 if(base){
  for(const sign of [-1,1]){
   const edge=road.map(([x,y])=>[x+sign*width*.5,y]);
   stroke(c,edge,'#35322e82',3);stroke(c,edge,'#f5da907d',1.8);
  }
  // Staging lines stay clear of the usable gate opening.
  for(const o of plots.filter(o=>o.type==='gate')){
   const y=o.y-s.y,x=o.x-s.x;
   for(const side of [-1,1]){
    rect(c,x-34,y+side*27,68,2.68,'#f9d698c0');
    for(let i=0;i<9;i++)rect(c,x-32+i*7.6,y+side*23,5,2,'#e4a42ca8');
   }
  }
 }
 for(const o of plots){
  const x=o.x-s.x,y=o.y-s.y;
  if(o.type==='wall'){
   const w=o.w||38,h=o.h||17;
   rect(c,x-w/2-2,y-h/2-2,w+4,h+4,'#201a1443');continue;
  }
  if(!slabs.has(o.type))continue;
  const w=(o.w||2*o.r||39)+15,h=(o.h||2*o.r||38)+15;
  const gateX=base?main:0;
  if(Math.abs(x-gateX)>44)path(c,[[gateX,y*.91],[x,y]],o.type==='vehicle'||o.repairBay?29:17,earth,rand,o.type==='vehicle'?'truck':'foot');
  smear(c,x+5,y+5,w*.89,h*.86,'#473b28');
  if(o.tent||quiet&&!o.timberStock)continue;
  rect(c,x-w/2-2,y-h/2-2,w+5,h+5,'#3b342c98');
  if(paved)c.drawImage(paved,516,4,504,504,x-w/2,y-h/2,w,h);
  else rect(c,x-w/2,y-h/2,w,h,'#858072');
  rect(c,x-w/2,y-h/2,w,h,'#554f4489');
  for(const sign of [-1,1]){
   rect(c,x+sign*(w/2-1),y-h/2,1.5,h,'#f1d6a47a');
   rect(c,x-w/2,y+sign*(h/2-1),w,1.5,'#ffd5946b');
  }
  if(o.type==='vehicle'||o.repairBay||o.type==='cage'){
   for(let l=0;l<w-5;l+=8){
    rect(c,x-w/2+l,y+h/2,7.9,3.3,l%16?'#32302d':'#d3a448');
   }
  }
 }
 c.restore();
}
// Project paths onto a small occupancy mask when the terrain stamp is baked.
// Only clear the doorstep and the travelled lanes. The unfenced parts of a
// grove should continue to react to bodies moving between the houses.
function pathsMask(s,plots){
 const mask=new Set(),step=14;
 function stamp(x,y,radius){
  const u=(x-s.x)/step,v=(y-s.y)/step,R=radius/step;
  for(let i=Math.ceil(u-R);i<=u+R;i++)for(let j=Math.ceil(v-R);j<=v+R;j++)
   if((u-i)**2+(v-j)**2<=R*R)mask.add(i*65536+j);
 }
 stamp(s.x,s.y,s.level>=3?82:65);
 for(const o of plots)stamp(o.x,o.y,/(longhouse|Hall|canopy|tower)/i.test(o.kind)?58:43);
 for(const path of s.paths||[]){
  const pts=path.points||[path.from,path.to];
  for(let i=1;i<pts.length;i++){
   const a=pts[i-1],b=pts[i];if(!a||!b)continue;
   const dx=b.x-a.x,dy=b.y-a.y,steps=Math.min(512,Math.ceil(Math.hypot(dx,dy)/step));
   for(let j=0;j<steps;j++)stamp(a.x+dx*j/steps,a.y+dy*j/steps,clamp((path.width||13)+9,19,34));
  }
 }
 return (x,y)=>mask.has(Math.round((x-s.x)/step)*65536+Math.round((y-s.y)/step));
}
function revision(s){
 let n=Math.imul(s.level||0,31)+(s.expansionLevel||0);
 function include(p){
  if(!p)return;
  n=(Math.imul(n,16777619)^Math.imul(p.x|0,613)^(p.y|0))|0;
 }
 for(const list of [s.huts,s.structures,s.facilities])if(list)for(const o of list)include(o);
 for(const path of s.paths||[]){
  n=Math.imul(n,31)+(path.width||13);
  if(path.points)for(const p of path.points)include(p);
  else{include(path.from);include(path.to)}
 }
 return n;
}
function build(s,plots,village){
 const rx=village?Math.max(150,...plots.map(o=>Math.abs(o.x-s.x)+75)):s.extentX||s.radius||200;
 const ry=village?Math.max(150,...plots.map(o=>Math.abs(o.y-s.y)+75)):s.extentY||s.radius||200;
 const margin=village?16:s.military?135:74;
 const w=Math.ceil((rx+ry+2*margin)*1.6),h=Math.ceil((rx+ry+2*margin)*.84);
 const k=Math.min(1.46,1750/w);
 const canvas=document.createElement('canvas');canvas.width=Math.ceil(w*k);canvas.height=Math.ceil(h*k);
 const c=canvas.getContext('2d');c.scale(k,k);c.translate(w/2,h/2);c.transform(.8,.42,-.8,.42,0,0);
 const tile=art.sprite('earth',256),earth=tile&&c.createPattern(tile,'repeat');
 let n=Math.imul(s.x|0,1139)^(s.y|0)^23327;
 const rand=()=>((n=Math.imul(n,1664525)+1013904223>>>0)/4294967296);
 if(village)paintVillage(c,s,plots,rand,earth);else paintYard(c,s,plots,rand,earth);
 return {canvas,w,h,rx,ry,mask:village?pathsMask(s,plots):null,pixels:canvas.width*canvas.height};
}
function ground(r,g,view){
 if(!g.world?.getSites||!art?.source('river'))return;
 const c=r.ctx,z=r.camera.zoom,cache=r._sitePads??=new Map();
 if(r._padWorld!==g.world){cache.clear();r._padWorld=g.world;r._padPixels=0}
 const frame=r._padFrame=(r._padFrame||0)+1;
 const budget=r.quality==='low'?8000000:16000000;
 const sites=g.world.getSites(g.king.x,g.king.y,view+180);
 r._clearYards=[];r._villageMasks=[];
 function draw(s,village){
  if(s.city||!s.id||!village&&!s.objects?.length)return;
  const p=r.project(s.x,s.y);
  if(!r.visible(p,((s.radius||280)*1.4+180)*z))return;
  if(!village)r._clearYards.push(s);
  let current=cache.get(s);
  const key=village?revision(s):s.objects.length;
  if(!current||current.key!==key){
   if(current){r._padPixels-=current.pixels;cache.delete(s)}
   const plots=village?[...new Map([...(s.huts||[]),...(s.structures||[]),...(s.facilities||[])].filter(o=>o.id&&Number.isFinite(o.x)&&Number.isFinite(o.y)&&o.kind!=='barrier').map(o=>[o.id,o])).values()]:s.objects.map(id=>g.world.objects.get(id)).filter(Boolean);
   current=build(s,plots,village);current.key=key;
   r._padPixels+=current.pixels;
  }else cache.delete(s);
  current.frame=frame;cache.set(s,current);
  if(current.mask)r._villageMasks.push(current.mask);
  // Keep visible sites together, evicting the least recently displayed pads.
  while(cache.size>1&&(r._padPixels>budget||cache.size>24)){
   const oldest=cache.keys().next().value,entry=cache.get(oldest);
   if(entry.frame>=frame-1)break;
   r._padPixels-=entry.pixels;cache.delete(oldest);
  }
  c.drawImage(current.canvas,p.x-current.w*z/2,p.y-current.h*z/2,current.w*z,current.h*z);
 }
 for(const s of sites)draw(s,false);
 for(const s of g.settlements||[])if(Math.hypot(s.x-g.king.x,s.y-g.king.y)<view+(s.radius||180))draw(s,true);
}
function cleared(r,x,y){
 for(const mask of r._villageMasks||[])if(mask(x,y))return true;
 for(const s of r._clearYards||[]){
  if(s.military?Math.abs(x-s.x)<s.extentX+6&&Math.abs(y-s.y)<s.extentY+6:
   (x-s.x)**2+(y-s.y)**2<(s.radius*.94)**2)return true;
 }
 return false;
}
window.ATSCompoundArt={ground,cleared};
})();
