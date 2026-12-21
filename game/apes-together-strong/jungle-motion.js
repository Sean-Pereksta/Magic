/* Moving understory. Only visible world cells and rendered actors participate.
   The springs and steps belong to the renderer, never to navigation or a save. */
(()=>{
'use strict';
const art=window.ATSProvinceArt,span=78,turn=Math.PI*2;
const limit=(x,l,h)=>Math.max(l,Math.min(x,h));
function hash(x,y,offset){
 let v=Math.imul(x,2654435769)^Math.imul(y,1597334677)^Math.imul(offset,2246822519);
 v=Math.imul(v^v>>>13,0x7feb352d);
 return ((v^v>>>16)>>>0)/4294967296;
}
// Pair local cell coordinates without allocating a string per foot sample.
const keyOf=(x,y)=>Math.abs(x)<0x1000000&&Math.abs(y)<0x1000000?
 (y+0x1000000)*0x2000000+x:x+','+y;
// Ground textures contain only low cover. A bush is a depth-sorted actor
// even along a verge, under a canopy or on a reclaimed city block.
function leaf(x,y,name,w,h,source,seeds){
 return {x,y,name,w,h,source,phase:seeds*turn,bend:0,spread:0,speed:0,pressed:0,target:0};
}
function species(h,b){
 if(h==='Snow country')return 'snowberry';
 if(h==='Orchard meadows'||h==='Orchard Viaduct')return b<.74?'poppy':'ginger';
 if(h==='Flooded marsh'||h==='Tidemill Delta')return b<.79?'rushes':'thicket';
 if(h==='Bamboo groves')return b<.52?'cane':b<.78?'bamboo':'ginger';
 if(h==='Mountain valley'||h==='Emberglass Caldera')return b<.75?'poppy':'thicket';
 if(h==='Lost city'||h==='Lantern Karst')return b<.72?'thicket':'ginger';
 return b<.4?'thicket':b<.86?'ginger':'bamboo';
}
function verge(world,i,j){
 const x=(i+.5)*span,y=(j+.5)*span,land=world._roadInfo?.(x,y);
 const water=world._riverInfo?.(x,y),distance=water?water.distance-water.width:Infinity;
 const bridge=distance<320&&world.crossingAt?.(x,y,285);
 if(!bridge&&distance>175&&(!land||Math.min(land.dx,land.dy)>104))return null;
 const list=[];
 for(let n=0;n<3;n++){
  const a=hash(i,j,50+n),b=hash(i,j,60+n),c=hash(i,j,70+n);
  const wx=(i+(n+a)/3)*span,wy=(j+(n+b)/3)*span;
  const add=(x,y,source,w)=>{
   if(Math.floor(x/span)!==i||Math.floor(y/span)!==j||world.dryBank&&!world.dryBank(x,y,w*.24))return;
   const t=world.terrain(x,y);if(t.water||t.road||t.compound||t.bridge)return;
   const h=window.ATSHabitats?.label(world,x,y,t);
   list.push(leaf(x,y,species(h,b),w,w*(.52+.23*a),source,c));
  };
  if(bridge&&bridge.type!=='ford'){
   const bank=wy<bridge.y?-1:1,run=bridge.column%2?106:148;
   const apron=bridge.type==='wood'?59:bridge.type==='stone'?84:104;
   const l=(wy-(bank<0?bridge.minY:bridge.maxY))*bank-apron;
   if(l>=-34&&l<=run){
    const k=limit(l/run,0,1),ease=k*k*(3-2*k);
    const mid=bridge.column%2?bridge.x+13*Math.sin(k*Math.PI)*ease:
      bridge.x+(world._roadInfo(bridge.x,wy).x-bridge.x)*ease;
    const half=bridge.width/2*(1-ease)+(bridge.column%2?12:23)*ease;
    for(const side of [-1,1])add(mid+side*(half+7+10*a),wy,'ramp',16+20*c);
   }
  }
  if(distance<180&&water){
   const r=world._riverInfo(wx,water.centerY),bank=y<water.centerY?-1:1;
   const v=r.centerY+bank*(r.width+96+b*19);
   if(!world.crossingAt?.(wx,v,36))add(wx,v,'bank',23+28*a);
  }
  if(land&&c>.24){
   for(const side of [-1,1]){
    const offset=side*(32+6*a),width=14+10*b;
    if(land.dx<99){
     const u=world._roadInfo(x,wy).x+offset;
     if(!world.crossingAt?.(u,wy,253))add(u,wy,'road',width);
    }
    if(land.dy<99){
     const v=world._roadInfo(wx,y).y+offset;
     if(!world.crossingAt?.(wx,v,253))add(wx,v,'road',width);
    }
   }
  }
 }
 return list.length?list:null;
}
function cluster(world,i,j){
 const base=patch(world,i,j),extra=verge(world,i,j);
 if(!extra)return base?[base]:null;
 if(base)extra.push(base);
 return extra;
}
function around(world,o){
 if(o.type==='berry')return leaf(o.x,o.y,'bramble',59,51,'berry',hash(o.x,o.y,116));
 const b=hash(o.x,o.y,102);if(b<.24)return null;
 const x=o.x+(b>.62?1:-1)*(11+o.r*.71)+8,y=o.y-(b>.62?1:-1)*(11+o.r*.71)+8;
 if(world.dryBank&&!world.dryBank(x,y,11))return null;
 const t=world.terrain(x,y);if(t.water||t.road||t.compound)return null;
 const n=hash(o.x,o.y,103),w=23+23*n;
 return leaf(x,y,species(window.ATSHabitats?.label(world,x,y,t),hash(o.x,o.y,104)),w,w*.72,'roots',b);
}
function regrowth(world,s,i){
 const t=i*2.4,r=Math.min(360,s.radius||180)*Math.sqrt(hash(s.x,s.y,i));
 const x=s.x+r*Math.cos(t),y=s.y+r*Math.sin(t),seed=hash(s.x,s.y,i+101);
 if(world.dryBank&&!world.dryBank(x,y,16))return null;
 const tile=world.terrain(x,y);if(tile.water||tile.bridge)return null;
 const name=species(window.ATSHabitats?.label(world,x,y,tile),seed);
 return leaf(x,y,name,1,1,'regrowth',seed);
}
function patch(world,i,j){
 const a=hash(i,j,0),b=hash(i,j,1),n=hash(i,j,2);
 if(n<.36)return null;
 const x=(i+.16+a*.68)*span,y=(j+.16+b*.68)*span;
 const t=world.terrain(x,y);
 if(t.water||t.compound||t.road||world._roadInfo?.(x,y).road)return null;
 const water=world._riverInfo?.(x,y);
 if(water&&water.distance<water.width+101)return null;
 if(water&&water.distance<water.width+280&&world.crossingAt?.(x,y,150))return null;
 const habitat=window.ATSHabitats?.label(world,x,y,t),snow=habitat==='Snow country';
 const stone=n<.45||t.biome==='rocky'&&n<.7;
 const name=stone?(snow?'glacierRock':habitat==='Mountain valley'||b>.61?'slate':'crag'):species(habitat,b);
 const w=stone?24+35*a:27+45*a,h=stone?w*(.32+b*.21):w*(.54+b*.28+(name==='rushes'?.14:0));
 const p=leaf(x,y,name,w,h,'wild',hash(i,j,3));p.stone=stone;
 return p;
}
// The visibility grid is in projected coordinates. It only affects the
// intervening crown, never the placement or collision of the trunk.
function occupants(st,r,entries,count){
 const scale=Math.max(26,r.camera.zoom*56),cols=Math.ceil(r.w/scale)+10,rows=Math.ceil(r.h/scale)+10;
 if(!st.seats||st.seats.length<cols*rows)st.seats=new Uint16Array(cols*rows);
 else st.seats.fill(0);
 st.scale=scale;st.cols=cols;st.climbers??=[];st.climbers.length=0;
 for(let i=0;i<count;i++){
  const e=entries[i];if(e.type!=='ape'&&e.type!=='king')continue;
  if(e.a.siegeTransition||e.a.palisadeClimb||e.a.climbingWallId||e.a.onWallId){
   const up=(e.a.elevation||e.a.wallClimbHeight||0)*r.camera.zoom;
   st.climbers.push({x:e.p.x,y:e.p.y,depth:e.depth,top:e.p.y-up-42*r.camera.zoom});
  }
  const x=Math.floor(e.p.x/scale)+5,y=Math.floor(e.p.y/scale)+5;
  if(x>=0&&x<cols&&y>=0&&y<rows)st.seats[y*cols+x]++;
 }
}
function shade(r,o,width,height){
 const s=r._floorLife;if(!s?.seats)return 1;
 const p=r.project(o.x,o.y),z=r.camera.zoom;
 // During a climb both the feet and the raised hands matter. A single
 // overlapping crown can otherwise hide the entire hand-over-hand motion.
 for(const a of s.climbers||[]){
  if(p.y<a.depth||Math.abs(p.x-a.x)>z*(width*.49+22)||p.y<a.top||p.y-height*z>a.y)continue;
  s.crowns.set(o,{value:.047,frame:s.frame});return .047;
 }
 if(r.reducedMotion)return 1;
 const left=Math.floor((p.x-width*z*.37)/s.scale)+5;
 const right=Math.floor((p.x+width*z*.37)/s.scale)+5;
 const top=Math.floor((p.y-height*z*.78)/s.scale)+5;
 const bottom=Math.floor((p.y-12*z)/s.scale)+5;
 let n=0;
 for(let y=top;y<=bottom;y++)for(let x=left;x<=right;x++)n+=s.seats[y*s.cols+x]||0;
 const goal=n===0?1:Math.max(.18,.83-.148*n);
 let a=s.crowns.get(o);
 if(!a||s.frame-a.frame>1){a={value:goal};s.crowns.set(o,a)}
 a.frame=s.frame;
 a.value+=(goal-a.value)*s.ease;return a.value;
}
// Footprints are projected from world positions, so panning never drags
// a wake or print along with an actor. Recycle a fixed number of entries.
const tracks=new Map();
function traceStamp(kind){
 if(tracks.has(kind))return tracks.get(kind);
 const cv=document.createElement('canvas');cv.width=56;cv.height=34;
 const c=cv.getContext('2d');
 if(kind==='water'){
  c.lineWidth=1.7;c.strokeStyle='#beeee0bd';
  c.beginPath();c.ellipse(28,17,24,11,0,.2,2.35);c.stroke();
  c.beginPath();c.ellipse(28,17,22,11,0,3.27,6.23);c.stroke();
 }else if(kind==='leaf'){
  c.fillStyle='#ede074cc';c.beginPath();c.ellipse(28,17,16,7,-.47,0,turn);c.fill();
  c.strokeStyle='#295e36';c.lineWidth=2;c.beginPath();c.moveTo(11,25);c.lineTo(41,10);c.stroke();
 }else if(kind==='dust'){
  const g=c.createRadialGradient(28,18,1,28,18,16);
  g.addColorStop(0,'#edd29b7e');g.addColorStop(1,'#edd29b00');c.fillStyle=g;c.fillRect(0,0,56,34);
 }else{
  const snow=kind==='snow';
  for(let i=0;i<2;i++){
   c.fillStyle=i?snow?'#384d697a':'#27311270':snow?'#f2fbffd5':'#c8b17e55';
   const x=26,y=i?17:19;
   c.beginPath();c.ellipse(x,y,12,8,.08,0,turn);c.fill();
   for(let j=0;j<4;j++){
    c.beginPath();c.ellipse(x-10+6*j,y-7-Math.sin(j)*2,2.7,3.1,0,0,turn);c.fill();
   }
  }
 }
 tracks.set(kind,cv);return cv;
}
function mark(st,r,a,pose,dx,dy){
 const kind=pose.sea>.15?'water':pose.snow?'snow':pose.brush>.07?'leaf':pose.road?'dust':pose.marsh?'mud':null;
 if(!kind||pose.deck||st.left<=0)return;
 st.left--;
 const cap=r.busyScene?108:158,k=st.next++%cap;
 const m=st.marks[k]??={};
 const dir=(pose.side=!pose.side)?1:-1,d=Math.hypot(dx,dy)||1;
 m.x=pose.x+dir*dy/d*8;m.y=pose.y-dir*dx/d*8;
 m.when=r.time;m.kind=kind;m.life=kind==='snow'?3.7:kind==='mud'?1.7:kind==='water'?.84:kind==='leaf'?.58:.42;
 m.seed=pose.sample;m.side=dir;m.scale=a.species==='gorilla'||a.id==='king'?1.3:a.species==='capuchin'?.68:1;
}
function traces(st,r){
 const c=r.ctx,z=r.camera.zoom;c.save();
 for(const m of st.marks){
  const u=(r.time-m.when)/m.life;if(u<0||u>=1)continue;
  const p=r.project(m.x,m.y);
  if(!r.visible(p,32))continue;
  let x=p.x,y=p.y,w=16,h=10,a=(1-u*u);
  if(m.kind==='water'){w=30+54*u;h=w*.37;a*=.64}
  else if(m.kind==='leaf'){x+=m.side*u*26*z;y-=Math.sin(u*Math.PI)*25*z;w=9;h=12;a*=.83}
  else if(m.kind==='dust'){w=26+u*42;h=.48*w;y-=u*18*z;a*=.55}
  w*=z*m.scale;h*=z*m.scale;
  c.globalAlpha=a;c.drawImage(traceStamp(m.kind),x-w/2,y-h/2,w,h);
 }
 c.restore();
}
// A patch throws a small flock into the air once, when a body physically
// presses it. The flock occupies a single bounded slot, local to this world.
// Its path follows a ground bearing and a separate climb into the canopy.
const feathers=new Map();
function birdPose(frame,blue){
 const id=frame+(blue?16:0);if(feathers.has(id))return feathers.get(id);
 const tile=document.createElement('canvas');tile.width=136;tile.height=112;
 const c=tile.getContext('2d');c.scale(3,3);c.translate(24,18);
 const beat=turn*frame/12,lift=Math.sin(beat),retreat=Math.cos(beat);
 const plumage=blue?'#1276a3':'#af2916',light=blue?'#55d7d4':'#ff7240';
 function fill(col,...p){
  c.fillStyle=col;c.beginPath();c.moveTo(...p[0]);
  for(let i=1;i<p.length;i++)c.lineTo(...p[i]);
  c.closePath();c.fill();
 }
 function oval(x,y,w,h,turn,ink){
  c.fillStyle=ink;c.beginPath();c.ellipse(x,y,w,h,turn,0,Math.PI*2);c.fill();
 }
 function wing(far){
  const sign=far?-1:1;
  // The leading edge rises before the longer outer flight feathers flex.
  const a=sign*2.45+lift*6,b=sign*3.1+lift*11-retreat*2.25;
  const x=(far?3:1.7)+retreat*2.15,y=(far?-4:-7)+retreat*2.7;
  fill('#092a35',[2,0],[x+1,a],[y-4,b],[y-2,b*.51],[-4,1]);
  for(let i=0;i<5;i++){
   const u=y-4+i*.86,v=b*(1-i*.083);
   fill(i%2?'#07629a':'#104875',[x,a*.9],[u,v],[u+1.3,v*.82],[-4,0]);
  }
  fill(blue?'#72d0bc':'#ffca36',[1,0],[x+.6,a],[y*.56,b*.73],[-4,.2]);
  fill(plumage,[2.3,.1],[x+.3,a*.72],[-1,a*.72],[-4,1]);
  fill(light,[2.3,.2],[x+.3,a*.67],[x-.9,a*.5],[-1,.2]);
 }
 wing(true);
 fill('#133951',[-1,-1],[-16,1.7],[-11,2.5],[-16,4],[-1,2]);
 fill(plumage,[-2,-1],[-17,3],[-4,1.7]);
 oval(-.75,.4,5.7,2.4,-.21,'#342a20');
 oval(-.51,.2,5,2.18,-.21,blue?'#ffc24a':'#b42d12');
 oval(1,-.77,4.4,1.86,-.17,plumage);
 oval(4,-1.34,2.54,2.42,-.19,light);
 oval(4.87,-1.4,1.57,1.44,0,'#fff2c5');
 oval(5.38,-1.82,.47,.5,0,'#17242c');
 fill('#182628',[6,-2.55],[8,-1.86],[8.1,.8],[6.7,-.3],[5.6,-.49]);
 wing(false);
 feathers.set(id,tile);return tile;
}
function flush(r,st,p,light){
 if(!p.walked||p.pressed<.31||p.spread>.23||p.name==='snowberry'||p.name==='cane'&&p.phase>4||
    (p.lastFlush??-100)+36>r.time||(st.flock?.start??-100)+6.2>r.time)return;
 p.lastFlush=r.time;
 st.flock={start:r.time,x:p.x,y:p.y,side:p.target>0?1:-1,seed:p.phase,
   count:light?2:p.phase>3.5?4:3};
}
function canopy(r,c){
 const f=r._floorLife?.flock;
 if(!f||r.reducedMotion||r.detailLevel>=2||r.quality==='low'||r.camera.zoom<.71)return;
 const age=r.time-f.start;
 if(age<0||age>3.1)return;
 const z=r.camera.zoom,o=r.project(f.x,f.y);
 c.save();
 for(let i=0;i<f.count;i++){
  const t=age-.102*i;if(t<0||t>=2.7)continue;
  const seed=f.seed+i*2.3,v=(141+34*Math.sin(seed))*(i===2?-f.side:f.side);
  const speed=4.85+.64*Math.sin(seed),start=1.09+i*.103;
  const release=start*speed+i*.19,glide=limit((t-start)/.31,0,1);
  const a=Math.min(t,start)*speed+i*.19;
  const wing=a*(1-glide)+(Math.ceil(release)+.043)*glide;
  const x=o.x+z*(v*t*(.49+.26*t)+8*Math.sin(seed+t*5));
  const y=o.y-z*(17+97*t+34*(1-Math.exp(-4*t))+22*t*Math.cos(seed)+Math.cos(a*turn)*1.45);
  const size=z*(.87+.082*i);
  if(x<-48||x>r.w+48||y<-48||y>r.h+48)continue;
  c.globalAlpha=.97*limit(t*7.6,0,1)*limit((2.7-t)*2.3,0,1);
  c.save();c.translate(x,y);c.scale(Math.sign(v)*size,size);
  c.rotate(-.68*Math.exp(-t*1.48)-.13+.1*Math.cos(t*4+seed));
  c.drawImage(birdPose(Math.floor(wing*12)%12,i%2!==0),-24,-18,45.33,37.33);c.restore();
 }
 c.restore();
}
function clear(r,w){
 r._floorLife={world:w,cache:new Map(),cells:new Map(),active:[],roots:new WeakMap(),sites:new WeakMap(),poses:new WeakMap(),crowns:new WeakMap(),marks:[],next:0,frame:0,pressed:0,steppers:0,wading:0};
 return r._floorLife;
}
function prepare(r,g,focus,radius,entries,add,dt){
 const world=g.world;
 if(!world?.terrain||!art?.source('groves'))return;
 const state=r._floorLife?.world===world?r._floorLife:clear(r,world);
 const {cache,poses}=state,z=r.camera.zoom,step=limit(dt,0,.06),id=++state.frame;
 state.pressed=state.steppers=state.wading=0;
 const count=entries.length,low=r.detailLevel>=3||z<.6;
 occupants(state,r,entries,count);
 state.left=low||r.reducedMotion?0:r.busyScene?5:11;
 state.ease=1-Math.exp(-step*8);
 const reach=Math.min(radius,Math.ceil((r.w/3.2+r.h/1.68)/z)+span);
 const center=r.camera,v=radius*radius;
 const {active,cells,roots,sites}=state;
 cells.clear();active.length=0;
 function register(p,special=false){
  if(!p||p.frame===id)return;
  if(!special&&window.ATSCompoundArt?.cleared(r,p.x,p.y))return;
  const d=(p.x-focus.x)**2+(p.y-focus.y)**2;
  if(d>v)return;
  const pos=r.project(p.x,p.y);
  if(!r.visible(pos,p.w*z+8))return;
  if(p.frame!==id-1){p.spread=p.speed=p.bend=0}
  p.frame=id;p.pressed=p.target=0;p.walked=false;
  // Push onto a small per-cell list. A berry, a root fern and an
  // ordinary wild patch can all move in the very same step.
  const key=keyOf(Math.floor(p.x/span),Math.floor(p.y/span));
  p.peer=cells.get(key);cells.set(key,p);
  active.push(p);
  if(p.source==='berry')return; // use the existing harvestable's draw call
  add('understory',p,pos,d>v*.64?Math.sqrt(d):0);
  entries.at(-1).depth+=(p.stone?-17:5)*z;
 }
 for(let x=Math.floor((center.x-reach)/span);x<=(center.x+reach)/span;x++)
 for(let y=Math.floor((center.y-reach)/span);y<=(center.y+reach)/span;y++){
  const key=keyOf(x,y);
  if(!cache.has(key)){
   if(cache.size>=2304)cache.delete(cache.keys().next().value);
   cache.set(key,cluster(world,x,y));
  }
  const list=cache.get(key);
  if(list)for(const p of list)register(p);
 }
 for(let i=0;i<count;i++){
  const e=entries[i],o=e.a;
  if(e.type!=='object'||o.dead||o.type!=='berry'&&(o.type!=='tree'||low))continue;
  if(!roots.has(o))roots.set(o,around(world,o));
  register(roots.get(o),o.type==='berry');
 }
 if(world.sites&&window.ATSHabitats?.growth)for(const site of world.sites.values()){
  if(!site.cleared&&!site.liberated||Math.abs(site.x-focus.x)>radius+400||Math.abs(site.y-focus.y)>radius+400)continue;
  const k=ATSHabitats.growth(site,g.time);
  if(k<=0)continue;
  let list=sites.get(site);
  if(!list){list=[];sites.set(site,list)}
  for(let i=0;i<Math.ceil(96*k);i++){
   if(i===list.length)list.push(regrowth(world,site,i));
   const p=list[i];if(!p)continue;
   p.w=(18+29*k)*(.67+.07*p.phase);p.h=p.w*(i%7===0?1.2:.69);
   register(p,true);
  }
 }
 for(let i=0;i<count;i++){
  const e=entries[i],a=e.a;
  if((e.type!=='ape'&&e.type!=='king'&&e.type!=='human')||a.hp<=0||a.palisadeClimb||a.wallClimb||a.onWallId||
   a.climbingVehicleId&&a.climbUntil>r.time||a.blastReaction||a.siegeTransition||a.elevation>0)continue;
  // Follow the same interpolated feet as the low-frequency movement renderer.
  const u=(e.p.x-r.w*.5)/(.8*z),v=(e.p.y-r.h*.53)/(.42*z);
  const x=center.x+(u+v)*.5,y=center.y+(v-u)*.5;
  let pose=poses.get(a);if(!pose){
   const sample=hash(x|0,y|0,8);
   pose={steps:sample*27,sample};poses.set(a,pose);
  }
  const last=pose.frame===id-1;
  let lift=0;
  pose.frame=id;pose.sea=0;pose.brush=0;pose.deck=false;
  const tile=keyOf(Math.floor(x/36),Math.floor(y/36));
  if(tile!==pose.tile){
   pose.tile=tile;
   const t=world.terrain(x,y);
   pose.snow=t.biome!=='wetland'&&window.ATSHabitats?.label(world,x,y,t)==='Snow country';
   pose.marsh=t.biome==='wetland';
   pose.road=!!t.road;
  }
  const river=world._riverInfo?.(x,y);
  if(river&&river.distance<river.width+69){
   const b=world.crossingAt(x,y,110);
   const deck=b&&b.type!=='ford'&&Math.abs(x-b.x)<=b.width/2;
   pose.deck=!!deck;
   if(!deck){
    pose.sea=limit((river.width+69-river.distance)/65,.025,1);state.wading++;
   }
  }
  const ix=Math.floor(x/span),iy=Math.floor(y/span);
  const dx=last?x-pose.x:0,dy=last?y-pose.y:0;
  const vx=(dx-dy)*.8,vy=(dx+dy)*.42;
  const groundStep=last&&a.moving&&Math.abs(dx)+Math.abs(dy)>.08&&dx*dx+dy*dy<50*50;
  const feet=(e.type==='king'?17:a.species==='capuchin'?9:a.species==='orangutan'||a.species==='gorilla'?15:12)*(a.bodyScale||1);
  for(let u=-1;u<=1;u++)for(let v=-1;v<=1;v++){
   for(let p=cells.get(keyOf(ix+u,iy+v));p;p=p.peer){
    const sx=(x-p.x-y+p.y)*.8,sy=(x-p.x+y-p.y)*.42;
    const rx=p.w*.43+(p.stone?9:feet),ry=p.w*.15+(p.stone?7:feet*.69);
    if(Math.abs(sx)>rx+Math.abs(vx)||Math.abs(sy)>ry+Math.abs(vy))continue;
    let px=sx/rx,py=sy/ry;
    if(groundStep&&!p.stone){
     // Sweep the stride so thin stems still respond at low frame rates.
     const a=vx/rx,b=vy/ry;
     const t=limit((a*px+b*py)/(a*a+b*b||1),0,1);
     px-=a*t;py-=b*t;
    }
    const dist=px*px+py*py;
    if(dist>=1)continue;
    const pressure=(1-dist)**2*(1+dist*2);
    if(p.stone){lift=Math.max(lift,p.h*.56*pressure);continue}
    pose.brush=Math.max(pose.brush,pressure);
    p.walked||=groundStep;
    if(p.pressed<pressure){
     p.pressed=pressure;
     const sweep=groundStep?limit(vx*.16,-.55,.55):0;
     p.target=limit(-px*1.2+sweep,-1,1)*pressure;
    }
   }
  }
  if(last&&a.moving&&step>0&&!r.reducedMotion&&!low){
   const dx=x-pose.x,dy=y-pose.y,d=Math.hypot(dx,dy);
   if(d>.05&&d<42){
    pose.steps+=d;
    const stepLength=a.species==='gorilla'?34:a.species==='capuchin'?21:28;
    if(pose.steps>=stepLength){
     pose.steps%=stepLength;mark(state,r,a,pose,dx,dy);
    }
   }
  }
  pose.x=x;pose.y=y;
  if(lift>.5)state.steppers++;
  const rise=lift-(last?pose.lift:lift);
  pose.lift=lift;
  pose.pitch=r.reducedMotion?0:limit(rise*.009,-.065,.065);
  e.terrainPose=pose;
 }
 if(!r.reducedMotion&&!low&&state.marks.length)traces(state,r);
 for(const p of active){
  if(p.stone)continue;
  if(p.pressed>.1)state.pressed++;
  if(r.reducedMotion){p.bend=p.spread=p.speed=0;continue}
  if(p.source==='wild'&&!low&&r.quality!=='low'&&step>0&&r.detailLevel<2)flush(r,state,p,r.busyScene);
  p.speed=(p.speed+(p.target-p.bend)*step*252)*Math.exp(-11*step);
  p.bend=limit(p.bend+p.speed*step,-1,1);
  p.spread+=(p.pressed-p.spread)*(1-Math.exp(-step*(p.pressed>p.spread?23:6)));
 }
}
function berry(r,c,o){
 const s=r._floorLife,p=s?.roots.get(o);
 if(!p||p.frame!==s.frame)return false;
 const f=window.ATSVisualAssets?.manifest.environment?.frames?.bramble;
 const src=f&&ATSVisualAssets.get(f.atlas);if(!src)return false;
 const [u,v,w,h]=f.rect;
 if(!s.berries||s.berries.source!==src){
  const cv=document.createElement('canvas');cv.width=144;cv.height=124;
  cv.getContext('2d').drawImage(src,u,v,w,h,0,0,144,124);
  s.berries={source:src,cv};
 }
 draw(r,c,p,s.berries.cv,f.anchor[1]/h);
 return true;
}
function draw(r,c,p,source=null,anchor=.87){
 const {w,h,name,stone,spread}=p;
 const image=source||art.sprite(name,w*r.camera.zoom*r.dpr);
 if(!image)return;
 c.save();c.globalAlpha*=stone?.93:.99;
 const breeze=r.reducedMotion||stone?0:Math.sin(r.time*1.42+p.x*.009+p.y*.005+p.phase*.38)*.034;
 if(stone||spread<.016&&Math.abs(p.bend)<.018){
  if(breeze)c.transform(1,0,breeze,1,0,0);
  c.drawImage(image,-w*.5,-h*anchor,w,h);
 }else{
  // Each half pivots at the root. Leaves have independent drag and recover
  // after the final pair of knuckles has gone through the same clump.
  for(const side of [-1,1]){
   const half=image.width*.5;
   c.save();c.translate(side*w*.055*spread,0);
   c.transform(1,0,breeze-side*spread*.41-p.bend*.61,1-spread*.46,0,0);
   c.drawImage(image,side<0?0:half,0,half,image.height,side<0?-w/2:0,-h*anchor,w*.5,h);
   c.restore();
  }
 }
 c.restore();
}
function before(c,e){
 const t=e.terrainPose;if(!t)return;
 if(t.lift)c.translate(0,-t.lift);
 if(t.pitch)c.transform(1,0,t.pitch,1,0,0);
}
function after(r,c,e){
 const t=e.terrainPose;if(!t?.sea)return;
 const a=e.a,d=t.sea,moving=a.moving&&!r.reducedMotion;
 c.save();c.translate(0,-d*2.7);
 c.beginPath();c.ellipse(0,0,19+d*10,3+d*5,0,0,turn);c.fillStyle='#288379b3';c.fill();
 c.lineWidth=1.15;c.strokeStyle='#ddfff5a6';
 for(let i=0;i<3;i++){
  const p=moving?(r.time*1.44+i/3+(a.phase||0))%1:.14+i*.29;
  c.globalAlpha=(1-p)*(.4+d*.6);
  c.beginPath();c.ellipse(0,0,14+24*p,4+9*p,0,i+.15,i+2.9);c.stroke();
  if(!moving)continue;
  for(let j=0;j<4;j++){
   const x=Math.sin(j*9+i)*26*(.5+p);
   c.fillStyle='#ecfffe';c.fillRect(x,3-11*Math.sin(p*Math.PI)*Math.abs(Math.cos(j*11+i)),1.4,1.9);
  }
 }
 c.restore();
}
window.ATSUnderstory={prepare,draw,berry,before,after,shade,canopy};
})();
