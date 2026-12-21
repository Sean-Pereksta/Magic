/* Ruler View uses the same eight headings, painted outfits and 12-frame
   strides as the field. Representatives come from the live roster. Only
   contacts and bearings are stored here, never orders or simulation state. */
(() => {
'use strict';
const TAU=2*Math.PI, rows=[2,1,0,1,2,3,4,3];
const body={gorilla:1.06,chimpanzee:.98,orangutan:1.08,gibbon:.91,mandrill:.94,capuchin:.84};
const clamp=(n,a,b)=>Math.max(a,Math.min(b,n));
const delta=a=>Math.atan2(Math.sin(a),Math.cos(a));
function ellipse(c,x,y,rx,ry,color){
 c.beginPath();c.ellipse(x,y,rx,ry,0,0,TAU);c.fillStyle=color;c.fill();
}
function polygon(c,pts,color,edge,width=1){
 c.beginPath();c.moveTo(pts[0],pts[1]);
 for(let i=2;i<pts.length;i+=2)c.lineTo(pts[i],pts[i+1]);
 c.closePath();c.fillStyle=color;c.fill();
 if(edge){c.strokeStyle=edge;c.lineWidth=width;c.stroke()}
}
function standard(c,pin,x,y,phase){
 const ink='#131c1e',color=pin.color,wave=Math.sin(phase)*1.1;
 c.save();c.translate(x,y);c.lineJoin='round';
 if(pin.kind==='king'){
  polygon(c,[-8,-8,-4,-5,0,-10,4,-5,8,-8,6,-1,-6,-1],'#ffe282',ink,1.6);
  c.fillStyle='#985129';c.fillRect(-4,-4,8,1);c.restore();return;
 }
 if(pin.kind==='convoy'){
  polygon(c,[-6,-8,6,-8,6,1,-6,1],'#b27a3c',ink,1.5);
  c.fillStyle=color;c.fillRect(-1,-8,2,9);c.fillRect(-6,-6,12,1);c.restore();return;
 }
 if(window.ATSStandards){ATSStandards.pole(c,0,8,22,17,10,color,1,phase);c.restore();return}
 c.fillStyle=ink;c.fillRect(-1.5,-11,3,19);c.fillStyle='#ffdc97';c.fillRect(-.6,-11,1.2,18);
 polygon(c,[0,-10,6,-10+wave,14,-10-wave,11,-6,14,-2-wave,6,-2+wave,0,-2],color,ink,1.5);
 polygon(c,[6,-10+wave,14,-10-wave,11,-6,14,-2-wave,6,-2+wave],'#12273336');
 polygon(c,[4,-8,6,-6,4,-4,2,-6],ink);ellipse(c,0,-11,1.6,1.6,'#fff0b0');c.restore();
}
// Use the mobile armor sheets directly. Opening the atlas must never start a
// full-resolution outfit decode, or evict artwork from the field renderer.
function sheet(a,kind,g){
 if(kind==='danger'){
  const heavy=['heavy','juggernaut','rotary','shield','breacher'].includes(a?.role);
  return 'march-human'+(heavy||a?.kind==='machine'?2:a?.kind==='sniper'?3:a?.kind==='pistol'?0:1);
 }
 const opts={king:kind==='king',tribeId:a.tribeId||g.tribe?.id};
 const name=ATSOutfitArt.marchFor(a,opts);
 if(ATSVisualAssets.images?.['characters-'+name])return name;
 return ATSVisualAssets.compactFor(name)||ATSOutfitArt.marchBase(a,opts);
}
function members(pin,g,limit){
 const p=pin.p;
 if(pin.kind==='king')return [g.king];
 if(pin.kind==='danger'){
  // No soldiers during a warning or interlude. Leave the alert pin visible.
  const n=Math.min(limit,p.count||0),out=[];
  const ids=g.world.sites.get(p.siteId)?.frontierCampaign?.members;
  for(let i=0;ids&&i<Math.min(ids.length,24)&&out.length<n;i++){
   const h=g.humansById.get(ids[i]);if(h?.hp>0&&h.siteId===p.siteId)out.push(h);
  }
  while(out.length<n)out.push(null);
  return out;
 }
 if(pin.kind==='convoy'){
  const id=p.kingdomMission?.id,trip=pin.target?.kingdomMissions?.find(m=>m.id===id);
  if(!trip)return [p];
  return trip.members.slice(0,3).map(key=>g.apesById.get(key)).filter(a=>a?.hp>0&&a.kingdomMission?.id===id);
 }
 const ids=g.fieldArmies?.forces.find(f=>f.id===p.id)?.memberIds;
 if(!ids?.length)return [];
 const n=Math.min(ids.length,limit),out=[];
 for(let i=0;i<n;i++){
  const a=g.apesById.get(ids[Math.floor(i*ids.length/n)]);
  if(a?.hp>0)out.push(a);
 }
 return out;
}
// A representative block changes shape with the selected formation.
// Squash depth for readable ranks, without changing the group's map anchor.
function arrange(list,formation,angle,size){
 const n=list.length,s=Math.sin(angle),c=Math.cos(angle),positions=[];
 const width=formation==='Column'?Math.min(2,n):formation==='Line'?Math.min(5,n):Math.ceil(Math.sqrt(n));
 const depth=Math.ceil(n/width),gap=Math.min(size*.78,(size*2.48)/Math.max(width-1,depth-1,1));
 let minX=Infinity,maxX=-Infinity,minY=Infinity,maxY=-Infinity;
 for(let i=0;i<n;i++){
  const row=Math.floor(i/width),inRow=Math.min(width,n-row*width);
  let x=(depth-1)/2-row,y=i%width-(inRow-1)/2;
  if(formation==='Bands')x-=Math.abs(y)*.4;
  if(formation==='Loose'){x+=Math.sin(4*i)*.23;y+=Math.cos(5*i)*.24}
  const u=(c*x-s*y)*gap,v=(s*x+c*y)*gap*.65;
  minX=Math.min(minX,u);maxX=Math.max(maxX,u);minY=Math.min(minY,v);maxY=Math.max(maxY,v);
  positions.push({x:u,y:v,a:list[i],i});
 }
 for(const p of positions){p.x-=(minX+maxX)/2;p.y-=(minY+maxY)/2}
 return positions.sort((a,b)=>a.y-b.y||a.x-b.x);
}
class Miniatures {
 constructor(){this.tracks=new Map();this.frames=new Map()}
 reset(){this.tracks.clear();this.frames.clear()}
 // Bearings here are north-up screen bearings. An isometric conversion would
 // turn the troops away from their path. Apply hysteresis at octant edges.
 track(pin,time){
  const p=pin.p,key=pin.kind+':'+(p.id??(p.siteId+'>'+p.targetId));
  let m=this.tracks.get(key);
  if(!m||time<m.time||time-m.time>1){
   if(this.tracks.size>=192)this.tracks.delete(this.tracks.keys().next().value);
   const target=p.target||p.goal;
   const angle=Number.isFinite(target?.x)&&Number.isFinite(target?.y)?Math.atan2(target.y-p.y,target.x-p.x):p.dir??Math.PI/4;
   m={x:p.x,y:p.y,time,angle,sector:Math.round(angle*8/TAU),last:-Infinity,phase:0};
   this.tracks.set(key,m);
  }
  const dt=time-m.time,dx=p.x-m.x,dy=p.y-m.y,dist=Math.hypot(dx,dy);
  if(dt>0&&dist>Math.max(.12,dt*3)){
   const a=Math.atan2(dy,dx);
   m.angle+=delta(a-m.angle)*(1-Math.exp(-10*dt));
   if(Math.abs(delta(m.angle-m.sector*TAU/8))>.49)m.sector=Math.round(m.angle*8/TAU);
   m.phase=(m.phase+Math.min(.24,dist/76))%1;
   m.x=p.x;m.y=p.y;m.last=time;
  }
  m.time=time;
  return m;
 }
 // Downsample once with a light upper rim so dark fur stays legible against
 // forest. The bounded 48-pixel cache is shared by every visible formation.
 frame(name,row,col){
  const key=name+':'+row+':'+col;
  let canvas=this.frames.get(key);
  if(canvas)return canvas;
  const f=ATSCharacterArt.frameRect(name,row,col),image=ATSVisualAssets.get('characters-'+name);
  if(!f||!image)return null;
  canvas=document.createElement('canvas');canvas.width=canvas.height=48;
  const c=canvas.getContext('2d');
  c.imageSmoothingQuality='high';c.shadowColor='#ffe5abce';c.shadowOffsetY=-1.4;
  c.drawImage(image,f.x,f.y,f.w,f.h,24-48*f.anchorX/f.w,43-48*(f.floor??f.anchorY)/f.h,48,48);
  c.shadowColor='transparent';c.globalCompositeOperation='source-atop';c.fillStyle='#ffead416';c.fillRect(0,0,48,48);
  if(this.frames.size>=384)this.frames.delete(this.frames.keys().next().value);
  this.frames.set(key,canvas);return canvas;
 }
 draw(c,pin,g,zoom){
  if(!window.ATSVisualAssets?.manifest?.march||!window.ATSCharacterArt||!window.ATSOutfitArt)return false;
  const {p,kind,selected,color}=pin;
  if(!['king','host','convoy','danger'].includes(kind))return false;
  const king=kind==='king',small=zoom<.09,close=zoom>.28;
  const list=members(pin,g,Math.min(close?9:small?4:6,Math.ceil(Math.sqrt(p.count||9))));
  if(!list.length)return false;
  // The portrait belongs to a surviving roster member. At close zoom
  // the original directional marches and their equipment take over.
  if(kind==='host'&&zoom<.61&&window.ATSProvinceArt){
   const member=list[0],radius=pin.compact?17:24;
   if(ATSProvinceArt.portrait(c,member.species,pin.x,pin.y,radius,selected)){
    pin.gap=radius+19;return true;
   }
  }
  const movement=this.track(pin,g.time),m={...movement,angle:movement.angle+(pin.bearing||0)};
  const dir=(Math.round(m.angle*8/TAU)%8+8)%8;
  const motion=!window.ATS?.renderer?.reducedMotion,marching=motion&&g.time-m.last<.18;
  const size=(17+clamp(zoom*21,0,10))*(king?1.4:kind==='convoy'?.82:1);
  const slots=arrange(list,p.formation,m.angle,size);
  const rx=Math.max(size*.54,...slots.map(o=>Math.abs(o.x)+size*.42));
  const ry=Math.max(size*.36,...slots.map(o=>Math.abs(o.y)+size*.22));
  c.save();c.translate(pin.x,pin.y);c.imageSmoothingEnabled=true;
  ellipse(c,0,5,rx+3,ry+3,selected?'#06181997':'#0618194a');
  if(selected){
   c.lineWidth=2;c.strokeStyle=color;c.stroke();
   ellipse(c,0,5,rx+6,ry+6,'#fff7ca17');c.lineWidth=1;c.stroke();
  }
  standard(c,pin,king?0:-rx*.68,slots[0].y-size*.53,motion?g.time*5:0);
  let painted=false;
  for(const {a,x,y,i} of slots){
   const col=marching?1+Math.floor(((m.phase+i*.37)%1)*12):0;
   const sprite=this.frame(sheet(a,kind,g),rows[dir],col);
   if(!sprite)continue;
   const w=size*(king?1:body[a?.species]||1),foot=y+w*.35;
   ellipse(c,x,foot,w*.36,w*.1,'#020b0ba0');
   c.save();c.translate(x,foot);if(dir>2&&dir<6)c.scale(-1,1);
   c.drawImage(sprite,-w/2,-w*43/48,w,w);c.restore();painted=true;
  }
  c.restore();return painted;
 }
}
window.ATSRulerMiniatures=Miniatures;
})();
