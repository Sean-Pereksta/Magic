import { MIRACLES } from '../powers/miracles.js';
import { clamp } from '../common.js';
import { band, line, oval, polygon, glow, star, TAU, wrap } from './paint.js';

const GOLD='#ffdc78', ICE='#a6f4ff', PALE='#fffae1';
const INK = {
  seraphim:ICE,sprint:GOLD,waterStride:'#52e5ff',angels:'#afaeff',magnet:'#ff8da6',stillness:'#97e4ce',
  pillar:'#ffeda1',footsteps:'#ff986a',breeze:'#b7ffb3',heavenBread:'#ffbd54',star:'#ffeb94',
  radiance:'#ffdc5c',lightPath:'#a3ffdb',thunder:'#bca7ff',livingWater:'#7abaff',mantle:'#e694ff',
  seaMiracle:ICE,chariot:'#ff9653',ascent:'#ffe479',parting:'#64dcfd',creation:'#ffe289',intervention:PALE,
};
function glyph(c,id,ink) {
  c.lineCap='round';c.lineJoin='round';c.strokeStyle=ink;c.lineWidth=2;
  switch(id) {
    case 'seraphim':case 'ascent':
      for(const side of [-1,1])for(let j=0;j<4;j++)oval(c,j%2?ink:PALE,side*(7-j),-3+j*3,10-j*1.5,1.8,-side*.78);
      if(id==='ascent')star(c,0,-8,6,GOLD);
      break;
    case 'sprint':
      polygon(c,ink,-3,-10,5,-8,4,0,12,4,12,8,-4,8,-4,2);
      line(c,PALE,2,-12,-6,-7,-6);line(c,PALE,2,-14,-1,-7,-1);line(c,PALE,2,-10,5,-7,5);break;
    case 'waterStride':case 'seaMiracle':case 'parting':
      for(let j=0;j<2;j++){
        const y=j*5+3;
        if(id==='parting'){line(c,ink,2,-11,y,-7,y-2,-4,y);line(c,ink,2,11,y,7,y-2,4,y);}
        else line(c,ink,2,-12,y,-7,y-2,0,y+1,7,y-2,12,y);
      }
      if(id==='seaMiracle'){
        c.beginPath();c.moveTo(-12,3);c.quadraticCurveTo(2,-18,10,-4);c.quadraticCurveTo(5,-7,4,3);c.fillStyle=PALE;c.fill();
      }else star(c,0,-6,6,PALE);
      break;
    case 'angels':
      polygon(c,ink,-10,-8,0,-11,10,-8,8,4,0,12,-8,4);
      polygon(c,'#485193',0,-8,7,-6,5,3,0,8);star(c,0,-1,6,PALE);break;
    case 'magnet':
      c.lineWidth=5;c.beginPath();c.moveTo(-8,-9);c.lineTo(-8,1);c.arc(0,1,8,Math.PI,0,true);c.lineTo(8,-9);c.stroke();
      line(c,PALE,5,-8,-10,-8,-7);line(c,PALE,5,8,-10,8,-7);break;
    case 'stillness':case 'chariot':
      c.beginPath();c.arc(0,0,10,0,TAU);c.stroke();
      if(id==='stillness')line(c,PALE,2.6,0,-7,0,0,5,3);
      else for(let j=0;j<6;j++){c.rotate(TAU/6);line(c,ink,1.9,0,0,0,10,3,14);}
      break;
    case 'footsteps':case 'livingWater':
      c.fillStyle=ink;c.beginPath();c.moveTo(0,-13);c.bezierCurveTo(3,-6,9,-2,9,4);
      c.bezierCurveTo(9,14,-9,14,-9,4);c.quadraticCurveTo(-9,0,0,-13);c.fill();
      if(id==='footsteps')polygon(c,PALE,0,-2,4,7,0,10,-5,6);else oval(c,PALE,-4,3,1.4,3.6,.36);break;
    case 'pillar':
      for(const i of [-1,0,1])line(c,ink,3,6*i,9,6*i,-5);
      line(c,PALE,2,-10,-5,0,-12,10,-5);break;
    case 'breeze':
      for(const j of [-1,0,1]){
        const y=j*6,x=j===0?10:5;
        c.beginPath();c.moveTo(-11,y);c.quadraticCurveTo(x+6,y+2,x,y-4);c.stroke();
      }break;
    case 'heavenBread':
      oval(c,ink,0,0,13,8,-.35);
      for(let i=-1;i<2;i++)line(c,PALE,2,5*i-2,-5-1.5*i,5*i+1,0-1.5*i);break;
    case 'lightPath':case 'creation':
      line(c,ink,3,-11,8,-4,8,-4,2,3,2,3,-4,10,-4);star(c,-5,-6,6,PALE);break;
    case 'thunder':polygon(c,PALE,1,-13,-10,2,-2,2,-4,13,11,-3,3,-3,7,-13);break;
    case 'mantle':polygon(c,ink,-12,10,-7,-8,0,-13,7,-8,12,10,1,5,-3,8);oval(c,'#453059',0,-5,4,5);break;
    case 'intervention':line(c,GOLD,6,-9,-3,9,-3);line(c,PALE,6,0,-10,0,11);break;
    default:
      if(id==='radiance')for(let j=0;j<8;j++){c.rotate(TAU/8);line(c,ink,2,9,0,13,0);}
      else{c.save();c.rotate(Math.PI/4);star(c,0,0,11,ink);c.restore();}
      star(c,0,0,id==='radiance'?8:14,PALE);
  }
}
export function drawEmblem(c,id,x,y,radius,time=0) {
  const rare=MIRACLES[id]?.rare,ink=INK[id]||GOLD;
  c.save();c.translate(x,y);c.scale(radius/20,radius/20);
  glow(c,0,0,rare?43:34,ink+'b0');
  if(rare){
    c.save();c.rotate(time*.7);
    for(let j=0;j<8;j++){c.rotate(TAU/8);polygon(c,GOLD,19,-4,27,0,19,4);}
    c.restore();
  }
  oval(c,'#241734',0,1,21);oval(c,band(c,0,-20,0,20,PALE,rare?GOLD:ink,'#975c36'),0,0,20);
  oval(c,band(c,0,-18,0,18,'#354260','#0c1934','#202c43'),0,0,17.5);
  c.strokeStyle='#ffffff50';c.lineWidth=1;c.beginPath();c.arc(0,0,15,3.45,5.47);c.stroke();
  glyph(c,id,ink);c.restore();
}
export function drawGift(c,p,t) {
  if(!Object.hasOwn(MIRACLES,p.type))return false;
  const x=p.x+(p.w||28)/2,y=p.y+(p.h||28)/2+(p.grounded?0:Math.sin(t*3+p.x)*3);
  drawEmblem(c,p.type,x,y,MIRACLES[p.type].rare?22:19,t);return true;
}
export function drawHints(c,world,p,view,t) {
  const m=p.miracles||{},lantern=p.powers?.lantern;
  if(!lantern&&!m.star&&!m.parting)return;
  let closest=null,min=Infinity;
  function beacon(e) {
    const x=e.x+e.w/2,y=e.y-15,dist=Math.hypot(x-p.x,y-p.y);
    if(dist>(m.star?1300:610))return;
    if(x<view.x||x>view.x+view.w||y<view.y||y>view.y+view.h){
      if(dist<min){min=dist;closest={x,y};}return;
    }
    glow(c,x,y,32,'#ffdc789e');star(c,x,y,8+2*Math.sin(t*3),PALE);
  }
  for(const e of world.pickups||[])if(!e.collected&&e.secret)beacon(e);
  for(const e of world.platforms||[]){
    if(!e.secret||e.dead||e.hidden||e.x>view.x+view.w||e.x+e.w<view.x)continue;
    if(!m.star&&Math.abs(p.x-e.x)>610)continue;
    line(c,GOLD,2,e.x,e.y,e.x+e.w,e.y);
    star(c,e.x+e.w/2,e.y,5+Math.sin(3*t),PALE);
  }
  if(lantern)for(const e of world.switches||[])if(!e.activated)beacon(e);
  if(closest){
    const angle=Math.atan2(closest.y-p.y,closest.x-p.x);
    c.save();c.translate(p.x+p.w/2,p.y+p.h/2);c.rotate(angle);
    polygon(c,GOLD,44,-7,58,0,44,7,48,0);c.restore();
  }
}
export function drawMiracles(c,world,view,t,q) {
  c.save();
  for(const e of world.lightBridges||[]){
    if(e.x>view.x+view.w||e.x+e.w<view.x)continue;
    const wave=e.kind==='seaMiracle',water=wave||e.kind==='parting',ink=water?ICE:e.kind==='creation'?GOLD:'#fffbbc';
    const x=e.x,y=e.y,w=e.w;
    c.globalAlpha=clamp(e.life*6,.36,1);
    c.fillStyle=band(c,0,y,0,y+(wave?64:21),ink,water?'#45d7feaf':'#ffca537a',ink+'00');
    if(wave){
      c.beginPath();c.moveTo(x,y);c.lineTo(x+w,y);c.quadraticCurveTo(x+w,y+100,x-96,y+64);c.closePath();c.fill();
      for(let i=0;i<18*q;i++)oval(c,PALE+'b9',x+wrap(i*31-t*117,w),y+2*Math.sin(t*4+i),8,3);
    }else c.fillRect(x,y,w,21);
    line(c,PALE,3,x,y,x+w,y);
    for(let j=0;j<w/30*q;j++)star(c,x+wrap(j*49+t*28,w),y+2,3+2*Math.sin(t*3+j),PALE);
  }
  for(const f of world.embers||[]){
    if(f.x<view.x-32||f.x>view.x+view.w+32)continue;
    c.globalAlpha=Math.min(1,f.life*2);glow(c,f.x,f.y-9,28,'#ff5204ec');
    for(let j=0;j<3;j++){
      const x=f.x+(j-1)*10;
      polygon(c,j===1?PALE:GOLD,x-8,f.y-1,x+4,f.y-21-Math.cos(x+t*13)*9,x+9,f.y-2);
    }
  }
  if(world.bolt){
    const {x,y,life}=world.bolt;c.globalAlpha=clamp(life*6,0,1);
    for(const d of [8,3])line(c,d===3?PALE:'#70cfffaa',d,x-56,view.y-20,x+8,y-134,x-10,y-116,x+9,y-87,x-12,y-51,x,y);
    glow(c,x,y,64,'#9cfbff');
  }
  c.restore();
}

// Articulated feather fans open on the upstroke and trail on the glide.
function wings(c,t,glide) {
  for(const side of [-1,1]){
    c.save();c.scale(side,1);c.rotate(glide?Math.sin(4*t)*.13:Math.sin(11*t)*.39);
    for(let j=0;j<8;j++){
      c.save();c.rotate(.105*j);
      const len=54-j*3;
      c.fillStyle=j%2?'#fff1c6':'#fffdf0';
      c.strokeStyle='#b98d53';c.lineWidth=.9;
      c.beginPath();c.moveTo(3,6);c.quadraticCurveTo(6,-21,len,-34);
      c.quadraticCurveTo(len-3,-21,3,6);c.fill();c.stroke();c.restore();
    }
    c.restore();
  }
}
export function drawPlayerLight(c,p,pos,t,q,chapter) {
  const m=p.miracles||{},x=pos.x+p.w/2,y=pos.y+p.h*.44;
  const bright=m.radiance||m.chariot||p.pillarTimer;
  c.save();c.translate(x,y);
  if(p.pillarTimer>0){
    c.fillStyle=band(c,-26,0,26,0,'#ffcf3100','#fffbeaba','#ffcf3100');
    c.fillRect(-26,-13,52,215);
  }
  if(bright||chapter==='garden'||chapter==='catacombs'||p.powers?.lantern)
    glow(c,0,0,bright?110:90,bright?'#fff48df0':'#ffc14a91');
  if((m.seraphim||m.ascent)&&!p.onGround)wings(c,t,p.state==='glide');
  if((m.sprint||m.chariot||m.breeze)&&Math.abs(p.vx)>84){
    for(let j=0;j<6*q;j++){
      const end=-p.facing*(17+wrap(j*19+t*136,60));
      line(c,m.breeze?ICE:GOLD,2,end,5*j,end+p.facing*14,5*j);
    }
  }
  for(let j=0;j<(m.angels||0);j++){
    const a=t*2+j*TAU/(m.angels||1),u=Math.cos(a)*37,v=Math.sin(a)*35;
    glow(c,u,v,15,'#ffe379');oval(c,PALE,u,v,5);star(c,u,v,9,GOLD);
  }
  if(m.stillness||m.magnet){
    c.strokeStyle=m.stillness?'#b7fcfbcc':'#ffb5d4bb';c.lineWidth=2;
    c.setLineDash([5,12]);c.lineDashOffset=-t*21;c.beginPath();c.arc(0,0,43,0,TAU);c.stroke();
  }
  if(p.swimming){
    for(let i=0;i<4;i++){
      c.strokeStyle=ICE;c.lineWidth=1;c.beginPath();c.arc(-p.facing*(11+i*5),19-wrap(i*11+t*27,42),2+i%2,0,TAU);c.stroke();
    }
  }
  if(m.mantle||m.intervention||p.powers?.finalGrace){
    c.strokeStyle=GOLD;c.lineWidth=2;c.beginPath();c.ellipse(0,-38,13,3,0,0,TAU);c.stroke();
  }
  c.restore();
}
