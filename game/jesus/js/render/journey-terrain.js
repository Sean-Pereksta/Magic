import { atlas } from '../assets/painted.js';
import { VIEW } from '../config.js';
import { PALETTES } from './landmarks.js';
import { band, glow, line, oval, wrap } from './paint.js';

// Source rectangles include irregular edges. The last number measures the
// walkable surface in atlas coordinates, independently of leaves, foam, etc.
const ledges = {
  countryside: [  2,330,416,175,405], sea:       [426,339,399,166,394],
  desert:      [834,355,416,150,380], jordan:    [  2,572,416,165,589],
  city:        [424,569,402,149,585], catacombs: [832,572,415,144,588],
  mountains:   [  2,781,416,161,808], cedar:     [422,778,405,173,803],
  ruins:       [833,766,418,184,807], garden:    [  3,998,416,198,1038],
  storm:       [424,1012,404,170,1034], gates:   [831,1012,419,156,1030],
};
const crafts = {
  boat:[37,7,375,278,219],log:[433,165,389,104,194],cart:[860,151,377,130,172],
};
const arch=[626,960,312,243], trestle=[941,959,311,256], vine=[48,924,203,326];
const spire=[8,942,299,304], tree=[315,941,311,305], pillar=[720,940,130,310];
const splash=[952,674,292,203], wave=[324,726,294,69], pool=[24,657,267,242];

function sprite(c,image,r,x,y,w,h) {
  c.drawImage(image,r[0],r[1],r[2],r[3],x,y,w,h);
}

// The existing illustrated R2 tiles still handle slopes, walls, ordinary
// ground, mechanisms, and every breakable bridge. This is the cached pass.
export function drawPlatform(c,p,id) {
  const image=atlas('terrain-1'),r=ledges[id];
  if(!image||!r||!p.oneWay||p.kind!=='platform'||p.visualKind==='bridge'||p.artFrame)return false;
  const n=Math.max(1,Math.round(p.w/235)),width=p.w/n;
  const scale=Math.min(.49,Math.max(.23,width/r[2]));
  const top=p.y-(r[4]-r[1])*scale;
  for(let i=0;i<n;i++){
    const left=p.x+i*width;
    // Adjacent modules share a few pixels of rock, never a false gap.
    const overlap=i?5:0,tail=i===n-1?0:5;
    sprite(c,image,r,left-overlap,top,width+overlap+tail,r[3]*scale);
  }
  return true;
}

// Solid banks reuse the opaque painted tile bodies. Inset each crop to a
// continuous section of rock and alternate the ends, allowing the foreground
// to meet the ledge on either side of a gap without repeating a hard seam.
function bankCap(c,image,r,p,cell) {
  const n=Math.max(1,Math.round(p.w/176)),width=p.w/n;
  const scale=Math.min(.46,Math.max(.26,width/r[2]));
  const top=p.y-(r[4]-r[1])*scale;
  if(top>cell.y+cell.h||top+r[3]*scale<cell.y)return;
  const start=Math.max(0,Math.floor((cell.x-p.x)/width));
  c.save();c.beginPath();c.rect(p.x,top,p.w,p.h+p.y-top);c.clip();
  for(let i=start;i<n&&p.x+i*width<cell.x+cell.w;i++){
    c.save();c.translate(p.x+(i+i%2)*width,top);
    if(i%2)c.scale(-1,1);
    c.drawImage(image,r[0]+33,r[1],r[2]-66,r[3],0,0,width+1,r[3]*scale);
    c.restore();
  }
  c.restore();
}

// Footings form a translucent, non-colliding rear layer. Leave openings
// beneath precision platforms unobstructed so the lower route stays legible.
export function drawSupports(c,world,view) {
  const id=world.chapter,waterfront=['sea','jordan','countryside'].includes(id);
  const base=waterfront?trestle:['garden','cedar'].includes(id)?tree:
    ['city','ruins','catacombs'].includes(id)?arch:id==='gates'?pillar:spire;
  const image=atlas(base===trestle||base===arch?'terrain-2':'terrain-3');
  if(!image)return;
  for(const p of world.platforms||[]){
    if(!p.oneWay||p.dead||p.open||p.temporary||p.vehicle||p.kind!=='platform'||
        p.visualKind==='bridge'||p.branch==='upper'||p.landingSeal||p.w<100||
        p.x>view.x+view.w+16||p.x+p.w<view.x-16||p.y>view.y+view.h)continue;
    const bottom=p.supportBottom||Math.max(820,p.y+300);
    if(bottom<view.y)continue;
    const n=Math.max(1,Math.round(p.w/260)),span=p.w/n;
    const w=base===pillar?Math.min(90,span*.6):span-6;
    const y=p.y+(base===spire?-4:14);
    c.save();c.globalAlpha=p.secret?.18:p.exploration?.24:.46;
    for(let i=0;i<n;i++){
      const x=p.x+i*span+(span-w)/2;
      sprite(c,image,base,x,y,w,bottom-y);
    }
    c.restore();
  }
}

export function dressSurface(c,p,id,cell) {
  if(!id||p.vehicle||['slope','wall','gate','ceiling'].includes(p.kind))return;
  const [,,dark,,lit]=PALETTES[id],{x,y,w}=p;
  c.save();
  if(!p.oneWay){
    const image=atlas('terrain-1');
    if(image&&p.kind==='ground'&&w>=80&&p.h>50)bankCap(c,image,ledges[id],p,cell);
    const depth=Math.min(245,p.h);
    c.fillStyle=band(c,0,y+6,0,y+depth,dark+'00',dark+'38',dark+'5c');
    c.fillRect(x,y+6,w,depth-6);
  }
  // Follow the hit plane through the cached tile boundaries. A short bright
  // tick at each end shows exactly which part of a ledge can be landed on.
  if(p.oneWay){
    line(c,dark+'b8',3,x,y+1,x+w,y+1);
    line(c,lit+'bd',1.7,x,y,x+w,y);
    for(const u of [x,x+w])line(c,lit,3,u,y+4,u,y,u+(u===x?10:-10),y);
  }else{
    for(let i=Math.max(0,Math.floor((cell.x-x-40)/43));i*43<w-5&&x+i*43<cell.x+cell.w+8;i++){
      const u=x+i*43+4,v=Math.min(u+18+Math.sin(i*1.29)*11,x+w-1);
      line(c,lit+'c6',1.65,u,y-2,v,y-2);
    }
  }
  c.restore();
}

function cartTrack(c,p,point,h) {
  const x=p.baseX-p.range,r=p.baseX+p.range+p.w,y=point.y+h;
  const image=atlas('terrain-2');
  c.save();c.globalAlpha*=.42;
  if(image){
    const count=Math.ceil((r-x)/244),w=(r-x)/count;
    for(let i=0;i<count;i++)sprite(c,image,trestle,x+i*w,y-25,w,230);
  }
  line(c,'#412725',6,x,y+2,r,y+2);
  line(c,'#dfbe81',1,x,y,r,y);
  c.restore();
}

export function drawVehicle(c,p,point,t) {
  const image=atlas('terrain-1'),r=crafts[p.vehicle]||crafts.cart,w=p.w;
  const boat=p.vehicle==='boat',cart=p.vehicle==='cart';
  const scale=cart?Math.min(.63,w/354):boat?.56:.39;
  const top=(r[1]-r[4])*scale,h=r[3]*scale;
  if(cart&&p.range&&Number.isFinite(p.baseX))cartTrack(c,p,point,101*scale);
  c.save();c.translate(point.x,point.y);
  c.globalAlpha*=p.hidden?.15:p.retracting?.4:1;
  if(image){
    if(boat){
      // The sail sits behind the player. Its pale top never masks the deck.
      const split=r[4]-5;
      c.save();c.globalAlpha*=.72;
      c.drawImage(image,r[0],r[1],r[2],split-r[1],0,top,w,-top-5*scale);
      c.restore();
      c.drawImage(image,r[0],split,r[2],r[1]+r[3]-split,0,-5*scale,w,(r[1]+r[3]-split)*scale);
    }else sprite(c,image,r,0,top,w,h);
    if(cart){
      // Rotate just the painted spokes, leaving hubs and rims registered
      // to the curved edges of the carriage, even on short platforms.
      for(const hub of [956,1141]){
        c.save();c.scale(w/r[2],scale);c.translate(hub-r[0],231-r[4]);
        c.rotate(point.x/(43*scale));c.beginPath();c.arc(0,0,34,0,Math.PI*2);c.clip();
        c.drawImage(image,hub-35,196,70,70,-35,-35,70,70);
        c.restore();
      }
    }
  }else{
    c.fillStyle='#794527';c.fillRect(0,0,w,24);
  }
  if(!cart){
    const wake=atlas('terrain-3');
    if(wake){
      c.save();c.globalAlpha*=.74;
      sprite(c,wake,wave,0,23+Math.sin(t*3)*2,w,18);
      c.restore();
    }
  }
  line(c,'#422930',5,0,1,w,1);
  line(c,p.warning?'#ff9c43':'#ffe6a0',p.warning?4:2,0,0,w,0);
  c.restore();
}

export function drawVine(c,v,time) {
  const x=v.x+v.w*.5,y=v.y,image=atlas('terrain-2');
  const width=Math.max(34,Math.min(62,v.w+14));
  c.save();
  const n=Math.max(1,Math.round(v.h/86)),h=v.h/n;
  if(image){
    for(let i=0;i<n;i++){
      const u=x-width/2+Math.sin(time*2+i*.7)*2;
      sprite(c,image,vine,u,y+i*h,width,h+(i===n-1?0:14));
    }
  }else line(c,'#679343',7,x,y,x,y+v.h);
  glow(c,x,y+v.h,18,'#fded8d');oval(c,'#ffeca2',x,y+v.h,4);
  c.restore();
}

// Mirror the edge texels at the seam to keep caustics continuous. Restrict
// work to the visible slice of the channel, even on very long water routes.
function waterBand(c,image,r,left,right,u,y,w,h){
  for(let i=Math.floor((left-u)/w);i*w+u<right;i++){
    const mirror=i%2!==0;
    c.save();c.translate(i*w+u+(mirror?w:0),y);
    if(mirror)c.scale(-1,1);
    sprite(c,image,r,0,0,w+.35,h);c.restore();
  }
}

export function drawPool(c,p,view,t,player){
  const x=Math.max(p.x,view.x-32),right=Math.min(p.x+p.w,view.x+view.w+32);
  const m=player.miracles||{}, parted=m.parting&&p.x<player.x+800&&p.x+p.w>player.x-800;
  const y=p.y+(parted?Math.min(78,p.h-8):0),bottom=Math.min(view.y+view.h+12,p.y+p.h);
  if(right<=x||y>=bottom)return;
  c.save();c.beginPath();c.rect(x,y,right-x,bottom-y);c.clip();
  const image=atlas('terrain-3');
  c.fillStyle=band(c,0,y,0,y+290,'#68ecf665','#116697bb','#0b335ddc');
  c.fillRect(x,y,right-x,bottom-y);
  if(image){
    c.save();c.globalAlpha=.61;
    waterBand(c,image,pool,x,right,p.x+Math.sin(t*.75)*9,y,335,Math.min(358,Math.max(180,p.y+p.h-y)));
    c.globalAlpha=.85;
    waterBand(c,image,wave,x,right,p.x+wrap(t*(p.current||32)*.45,362),y-8+Math.sin(t*3)*2,181,21);
    c.restore();
  }
  if(m.waterStride||m.seaMiracle||(player.powers?.waterWalk&&(player.waterRun||0)<1.5))line(c,'#fff397',4,x,y+1,right,y+1);
  if(p.current)for(let j=Math.floor(x/141)-1;j*141<right;j++){
    const a=j*141+wrap(t*p.current*.52,141),dir=Math.sign(p.current);
    line(c,'#e1fcffb8',2,a-8*dir,y+29,a,y+34,a-8*dir,y+39);
  }
  c.restore();
  // At high tide, a short overfall at the mill's sluice marks the raised
  // channel boundary. The white water ends at the actual bank elevation.
  if(image&&p.tideRange&&y<VIEW.floorY){
    const height=VIEW.floorY-y;
    for(const u of [p.x,p.x+p.w]){
      if(u<x-42||u>right+42)continue;
      c.save();c.globalAlpha=Math.min(.94,height/32);
      c.drawImage(image,687,632,191,268,u-14,y,28,height);
      sprite(c,image,splash,u-32,VIEW.floorY-19+Math.sin(t*9)*3,64,22);
      c.restore();
    }
  }
  if(parted)for(const u of [p.x,p.x+p.w]){
    if(image)sprite(c,image,[704,635,159,248],u-9,p.y,18,y-p.y);
    else line(c,'#51d1ef',6,u,p.y,u,y);
  }
}
export function drawUpdraft(c,e,view,t) {
  const top=Math.max(e.y,view.y-40),bottom=Math.min(e.y+e.h,view.y+view.h+40);
  if(top>=bottom)return;
  c.save();c.globalAlpha=.58;
  for(let u=e.x+32;u<e.x+e.w;u+=116){
    if(u<view.x-10||u>view.x+view.w+10)continue;
    const y=bottom-wrap(t*110+u*3,bottom-top);
    line(c,'#c9f3ff',2,u-9,y+9,u,y,u+9,y+9);
    line(c,'#c9f3ff',2,u,y,u,y+32);
  }
  c.restore();
}

// The same snout position in every frame advertises the leading edge of
// the pursuit volume. Paws follow the individual ground contact in the art.
const pursuit = [[7,48,306,165],[319,50,296,182],[630,44,294,180],[940,44,302,195]];
export function drawPursuer(c,e,t){
  if(!e.active)return;
  const image=atlas('terrain-2'),x=e.x+e.w,y=e.floorY??468;
  c.save();
  c.fillStyle=band(c,x-e.w-90,0,x,0,'#68183200','#82203b81','#ff533349');
  c.fillRect(x-e.w-90,e.y,e.w+90,e.h);
  c.setLineDash([11,7]);line(c,'#ffbe83cf',2,x,e.y,x,e.y+e.h);c.setLineDash([]);
  if(image){
    const i=Math.floor(wrap(t*12,4)),r=pursuit[i];
    const width=r[2]*.97,h=r[3]*.97;
    sprite(c,image,r,x-width+5,y-h+5-(i===0?16:0),width,h);
  }
  for(let i=0;i<20;i++){
    const u=wrap(t*183+i*27,240),v=wrap(37*i+t*36,180);
    oval(c,i%2?'#c54e41':'#ffdb75',x-u,y-v,2+i%4,1.2,-.3);
  }
  c.restore();
}

export function drawWaterfall(c,e,view,t,q){
  if(e.active===false)return;
  const x=e.x,w=e.w,top=Math.max(e.y,view.y-80),base=Math.min(e.y+e.h,view.y+view.h+10);
  if(top>=base)return;
  const image=atlas('terrain-3');
  c.save();c.beginPath();c.rect(x,top,w,base-top+8);c.clip();
  if(image){
    c.save();c.globalAlpha=.74;
    c.drawImage(image,703,632,159,253,x,e.y,w,e.h);
    if(base>=e.y+e.h)sprite(c,image,splash,x,base-40+Math.cos(t*6)*4,w,44);
    c.restore();
  }else{
    c.fillStyle=band(c,x,0,x+w,0,'#d4ffffb8','#44b4dd9d','#2778af8f','#c4f8ffb4');c.fillRect(x,top,w,base-top);
  }
  for(let i=0;i<Math.floor(w*.22*q);i++){
    const u=x+wrap(i*43.2,w),v=top+wrap(t*(280+i%8*33)+114*i,base-top);
    line(c,'#ddffff8d',1+i%3,u,v,u,v+16+3*(i%9));
  }
  for(let i=0;i<3;i++){
    const v=top+wrap(t*81+i*(base-top)/3,base-top);
    line(c,'#ffffff',2,x+w/2-10,v,x+w/2,v+10,x+w/2+10,v);
  }
  c.restore();
}

export function drawWaterDrop(c,x,y){
  const image=atlas('terrain-3');
  if(!image)return false;
  glow(c,x,y,30,'#58e6ff99');
  c.drawImage(image,998,947,198,294,x-16,y-23,32,46);
  return true;
}

export function drawSpring(c,x,y,t) {
  const image=atlas('terrain-2');
  c.save();glow(c,x,y-18,56,'#96fff8a0');
  if(image)c.drawImage(image,313,942,306,278,x-45,y-55,90,64);
  for(let i=-2;i<=2;i++){
    const step=wrap(t*.72+i*.2,1);
    oval(c,'#eaffff',x+13*i,y-11-46*step,2*(1-step)+.5);
  }
  c.restore();
}

export function drawSealArt(c,s,time){
  const image=atlas('terrain-3');
  if(!image)return false;
  const x=s.x+s.w/2,y=s.y+s.h,on=s.activated,lever=s.kind==='switch';
  const w=lever?44:s.w,h=lever?38:on?12:17;
  const r=lever?(on?[973,352,242,213]:[663,352,245,214]):
    (on?[336,408,274,146]:[20,408,276,145]);
  c.save();
  sprite(c,image,r,x-w/2,y-h+4,w,h);
  if(!lever){
    const color=on?'#79ff9f':'#ffda75';
    glow(c,x,y-h*.5,16+3*Math.sin(time*4),color+'8c');
    line(c,color,2,s.x,y+1,s.x+s.w,y+1);
    for(const u of [s.x,s.x+s.w])line(c,color,2,u,y+1,u,y-7);
  }
  c.restore();
  return true;
}

const iron=[83,11,174,294],rock=[375,11,194,292],rune=[691,12,187,292],ivory=[997,12,196,293];
export function drawGateArt(c,gate,y,height,time,progress){
  const image=atlas('terrain-3');
  if(!image)return false;
  const {x,w,appearance}=gate;
  const crumble=['boulder','rubble','cave'].includes(appearance);
  const r=crumble?rock:['fortress','iron'].includes(appearance)?iron:appearance==='seal'?rune:ivory;
  const top=gate.frameTop??gate.y,bottom=gate.frameBottom??gate.y+gate.h;
  const ease=progress*progress*(3-2*progress),lift=crumble?0:ease*(bottom-top+40);
  const span=Math.min(165,w*1.9);
  c.save();
  // The stationary sides let players see exactly when the passage is free.
  c.save();c.globalAlpha*=1-ease*.68;
  for(const u of [x-14,x+w]){
    for(let v=top+Math.floor((y-top)/96)*96;v<y+height;v+=96)
      c.drawImage(image,741,1007,82,155,u,v,14,Math.min(97,y+height-v));
  }
  c.restore();
  c.beginPath();c.rect(x,top,w,bottom-top);c.clip();
  if(gate.opening)c.translate(Math.sin(time*47)*(1-progress)*2,0);
  for(let i=Math.max(0,Math.floor((y+lift-top-180)/span));top+i*span<Math.min(bottom,y+height+lift);i++){
    const v=top+i*span-lift;
    if(crumble){
      const phase=Math.min(1,Math.max(0,(progress-(i%4)*.045)/.8));
      c.globalAlpha=1-phase;
      sprite(c,image,r,x+(i%2?-1:1)*phase*w,v+phase*phase*174,w,span+1);
    }else{
      sprite(c,image,r,x,v,w,Math.min(span+1,bottom-lift-v));
    }
  }
  c.restore();
  return true;
}
