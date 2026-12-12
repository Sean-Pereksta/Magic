import { PALETTES } from './landmarks.js';
import { band, glow, line, oval, polygon, TAU, wrap } from './paint.js';

const dock=new Set(['sea','jordan','countryside']);
const temple=new Set(['catacombs','ruins','city','gates']);

// Supports are a rear pass, clipped by the actual opaque floor and banks.
// Transparent faces never replace the silhouettes of solid collision blocks.
export function drawSupports(c,world,view) {
  const id=world.chapter,[,,dark,mid,lit]=PALETTES[id];
  c.save();
  for(const p of world.platforms||[]){
    if(!p.oneWay||p.dead||p.open||p.temporary||p.vehicle||p.visualKind==='supported'||p.kind!=='platform'||
      p.x>view.x+view.w+16||p.x+p.w<view.x-16||p.y>view.y+view.h)continue;
    const bottom=Math.max(806,p.y+220),x=p.x+10,y=p.y+18,w=p.w-20;
    if(bottom<view.y||w<16)continue;
    c.save();c.globalAlpha=p.secret?.2:.52;
    const shade=band(c,0,y,0,bottom,dark,dark+'9e',dark+'00');
    if(dock.has(id)){
      const n=Math.ceil(w/154);
      for(let j=0;j<=n;j++){
        const u=x+w*j/n;
        c.fillStyle=shade;c.fillRect(u-7,y,14,bottom-y);
        line(c,mid,3,u-4,y,u-4,y+Math.min(bottom-y,225));
        for(let k=0;k<3;k++)line(c,lit,2,u-11,y+21+k*4,u+11,y+20+k*4);
        if(j<n)line(c,shade,8,u,y+88,u+w/n,y+9,u+w/n,y+88,u,y+9);
      }
    }else if(temple.has(id)){
      const n=Math.ceil(w/162),r=w/(2*n);
      c.strokeStyle=shade;c.lineWidth=19;
      for(let j=0;j<n;j++){
        const u=x+r*2*j;
        c.beginPath();c.moveTo(u,bottom);c.lineTo(u,y+r);
        c.arc(u+r,y+r,r,Math.PI,TAU);c.lineTo(u+2*r,bottom);c.stroke();
        if(id==='gates')line(c,lit,3,u-3,y,u-3,y+75);
      }
    }else if(id==='cedar'||id==='garden'){
      const u=x+w*.56;
      polygon(c,shade,u-26,bottom,u-10,y+90,x,y,u,y+46,x+w,y,u+18,y+85,u+38,bottom);
      for(let j=0;j<9;j++)oval(c,mid,u-16+Math.sin(j)*21,y+52+j*11,12,4,j);
    }else{
      polygon(c,shade,x,y,x+w,y,x+w*.68,y+97,x+w*.86,bottom,x-8,bottom,x+w*.25,y+121);
      polygon(c,mid+'ae',x,y,x+w*.39,y,x+w*.23,y+86,x+w*.28,y+133);
      polygon(c,dark+'89',x+w*.5,y,x+w,y,x+w*.52,y+120);
    }
    c.restore();
  }
  c.restore();
}
export function dressSurface(c,p,id,cell) {
  if(!id||p.vehicle||p.kind==='slope'||p.kind==='wall'||p.kind==='gate'||p.kind==='ceiling')return;
  const [,,dark,mid,lit]=PALETTES[id],x=p.x,y=p.y,w=p.w;
  c.save();
  const deep=p.oneWay?11:Math.min(245,p.h);
  c.fillStyle=band(c,0,y+6,0,y+deep,dark+'00',dark+'38',dark+'5c');
  c.fillRect(x+4,y+6,w-8,deep-6);
  if(['catacombs','garden','cedar','gates','sea','jordan'].includes(id)){
    c.fillStyle=band(c,0,y-5,0,y+deep,lit+'4c',id==='gates'?'#fff7d999':mid+'4b',dark+'4d');
    c.fillRect(x+2,y-5,w-4,deep);
  }
  // Spaced rim lights follow the hit plane, even across cached cell boundaries.
  for(let i=Math.max(0,Math.floor((cell.x-x-40)/43));i*43<w-5&&x+i*43<cell.x+cell.w+8;i++){
    const u=x+i*43+4,v=Math.min(u+18+Math.sin(i*1.29)*11,x+w-1);
    line(c,lit+'c6',1.65,u,y-2,v,y-2);
    if(id==='gates'){
      line(c,lit,2,u,y+6,v,y+6);
      polygon(c,'#ffe486',u,y+12,u+3,y+17,u,y+22,u-3,y+17);
    }
    if(id==='cedar'||id==='garden'||id==='jordan'){
      const l=22+15*Math.sin(i*7+x);
      line(c,dark,2.1,u,y+6,u-2,y+l);
      for(let j=0;j<l/6;j++)oval(c,j%3?mid:lit+'ae',u+Math.sin(j*4)*3,y+5+j*5,5,2.5,j%2?-1:1);
    }
  }
  c.restore();
}

function wheel(c,x,y,r,angle){
  c.save();c.translate(x,y);c.rotate(angle);
  oval(c,'#39261d',0,0,r);oval(c,'#ae6531',0,0,r-3);oval(c,'#493334',0,0,r-7);
  for(let i=0;i<8;i++){
    c.rotate(TAU/8);line(c,'#edb155',3,0,0,0,r-6);
  }
  oval(c,'#58291d',0,0,7);oval(c,'#ffc668',0,0,4);c.restore();
}
export function drawVehicle(c,p,point,t){
  const w=p.w,boat=p.vehicle==='boat',log=p.vehicle==='log';
  if(p.vehicle==='cart'&&p.range&&Number.isFinite(p.baseX)){
    c.save();c.globalAlpha=.48;
    const x=p.baseX-p.range,r=p.baseX+p.range+w,y=point.y+46;
    const timber=band(c,0,y,0,y+270,'#473124','#261f1c00');
    for(let u=x+12;u<r;u+=128){
      line(c,timber,10,u,y,u,y+270);
      line(c,timber,6,u,y+45,Math.min(u+52,r),y);
    }
    line(c,'#423231',6,x,y+2,r,y+2);line(c,'#dfbe81',1,x,y,r,y);c.restore();
  }
  c.save();c.translate(point.x,point.y);c.globalAlpha=p.hidden?.15:p.retracting?.4:1;
  const wood=band(c,0,-7,0,33,'#fff0a4','#c98541','#6f3320','#341e21');
  if(log){
    c.fillStyle=wood;c.fillRect(6,-4,w-12,32);
    for(let j=0;j<5;j++)line(c,'#482a1c99',2,12,5+j*5,w*.6,2+j*5,w-10,j*5);
    for(const x of [8,w-8]){
      oval(c,'#40251f',x,12,8,16);oval(c,'#fbd57c',x,12,6,13);oval(c,'#8e4825',x,12,3,9);oval(c,'#fbc663',x,12,1,6);
    }
    for(const u of [.17,.8])for(let j=0;j<3;j++)line(c,'#fed797',3,w*u+j*4,-4,w*u+j*4-1,27);
  }else{
    if(boat){
      const u=w*.24;
      // Desaturated sail and mast behind the bright deck.
      c.save();c.globalAlpha*=.72;
      line(c,'#4c3229',6,u,2,u,-111);line(c,'#d6a15c',2,u-2,-4,u-2,-110);
      line(c,'#64402e',1,5,-4,u,-108,w-7,-5);
      polygon(c,band(c,u,-65,w*.67,-65,'#e0b677','#fff1c6','#af5a34'),u+6,-98,w*.69,-36,w*.56,-33,u+6,-26);
      polygon(c,'#c55c31',u+10,-95,w*.68,-38,w*.56,-41,u+9,-83);
      polygon(c,'#cc4d2e',u,-111,u-19,-109,u-39,-111+Math.sin(t*4)*5,u-23,-97,u,-99);
      c.restore();
      polygon(c,wood,0,-6,w,-6,w-25,34,24,34);
      for(let j=0;j<3;j++)line(c,'#ffcf6d83',1,11+j*5,8+8*j,w-11-j*5,8+8*j);
      for(let j=0;j<7;j++)oval(c,'#c7fbff9a',wrap(t*50+33*j,w-15)+7,36+Math.sin(j+t)*4,12,2);
    }else{
      c.fillStyle=wood;c.fillRect(3,-4,w-6,33);
      line(c,'#3b211b',4,4,8,w-4,8);line(c,'#3b211b',3,4,18,w-4,18);
      for(const u of [.22,.78])wheel(c,u*w,28,19,point.x/19);
    }
    c.fillStyle='#402522';c.fillRect(0,-7,w,13);c.fillStyle=wood;c.fillRect(1,-5,w-2,8);
    for(let i=9;i<w;i+=20)line(c,'#572d1b',1.4,i,-5,i+3,4);
    for(const u of [12,w-12])oval(c,'#ffe492',u,0,3);
  }
  if(p.warning)line(c,'#ffda85',3,0,-7,w,-7);
  c.restore();
}
export function drawVine(c,v,time) {
  const x=v.x+v.w*.5,y=v.y;
  c.save();c.translate(x,y);
  for(let i=-1;i<=1;i++){
    c.strokeStyle=i===0?'#cbdd6b':'#2d542c';c.lineWidth=i===0?4:7;c.beginPath();c.moveTo(0,0);
    for(let j=0;j<=v.h;j+=9)c.lineTo(i*3+Math.sin(time+j*.04)*3,j);
    c.stroke();
  }
  for(let j=0;j<v.h;j+=18){
    const s=j%36?1:-1,u=s*8+Math.sin(time+j*.04)*3;
    oval(c,'#24442c',u,j,10,5,-s*.6);oval(c,'#9ac84d',u,j-2,9,4,-s*.6);
    line(c,'#ffed9b',1,u-4*s,j+1,u+8*s,j-6);
  }
  for(let i=-2;i<=2;i++)oval(c,'#739a42',i*9,1,15,6,i*.42);
  glow(c,0,v.h,18,'#fded8d');oval(c,'#ffeca2',0,v.h,4);
  c.restore();
}
export function drawPool(c,p,view,t,player){
  const x=Math.max(p.x,view.x-32),right=Math.min(p.x+p.w,view.x+view.w+32);
  const m=player.miracles||{}, parted=m.parting&&p.x<player.x+800&&p.x+p.w>player.x-800;
  const y=p.y+(parted?Math.min(78,p.h-8):0),bottom=Math.min(view.y+view.h+12,p.y+p.h);
  if(right<=x||y>bottom)return;
  c.save();c.beginPath();c.rect(x,y,right-x,bottom-y);c.clip();
  c.fillStyle=band(c,0,y,0,y+220,'#68ecf6c1','#116697bb','#0b335ddc');c.fillRect(x,y,right-x,bottom-y);
  for(let i=Math.floor((x-50)/56);i*56<right;i++){
    const u=i*56;
    const h=Math.sin(t*3+i)*3;
    oval(c,'#a0f9fbbd',u+7,y+h,42,6);
    line(c,'#eaffff',2,u,y+3,u+14,y+5+h,u+34,y+2-h,u+56,y+3);
    for(let j=0;j<3;j++){
      const v=y+17+wrap(i*41+j*57,125);
      line(c,'#b4f4ff63',2,u+Math.sin(t+i)*12,v,u+19,v);
    }
  }
  if(m.waterStride||m.seaMiracle||(player.powers?.waterWalk&&(player.waterRun||0)<1.5))line(c,'#fff397',4,x,y+1,right,y+1);
  if(p.current)for(let j=Math.floor(x/141)-1;j*141<right;j++){
    const a=j*141+wrap(t*p.current*.52,141),dir=Math.sign(p.current);
    line(c,'#e1fcffb8',2,a-8*dir,y+29,a,y+34,a-8*dir,y+39);
  }
  c.restore();
  if(parted)for(const u of [p.x,p.x+p.w]){
    c.fillStyle=band(c,0,p.y,0,y,'#efffff','#51d1ef','#1d81aa');c.fillRect(u-5,p.y,10,y-p.y);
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

// The beast's leading jaw and the wall of dust are pinned to the damage
// volume, independent of the animated stride or the player's camera.
export function drawPursuer(c,e,t) {
  if(!e.active)return;
  const x=e.x+e.w,y=e.floorY??468;
  c.save();c.translate(x,y);
  const fur='#201837',shade='#100f24',rim='#c54e41',lit='#ffdb75';
  const top=e.y-y,bottom=e.y+e.h-y;
  c.fillStyle=band(c,-e.w-40,0,0,0,'#68183200','#82203b81','#ff533349');
  c.fillRect(-e.w-40,top,e.w+40,bottom-top);
  c.setLineDash([11,7]);line(c,'#ffbe83cf',2,0,top,0,bottom);c.setLineDash([]);
  const hoof=Math.sin(t*11),lift=Math.cos(t*11)*6;
  for(const side of [-1,1]){
    const x0=-95+side*54;
    const ink=side<0?shade:fur;
    for(const j of [-1,1]){
      const u=x0+(j*24)*hoof,z=Math.min(0,12*j*hoof);
      polygon(c,ink,x0-31,-81,x0+15,-82,u-7,-32,u+15,z-8,u+20,z,u-19,z,u-32,-47);
      line(c,rim,2,u-5,-29,u+15,z-8);
    }
  }
  c.translate(0,lift);
  oval(c,shade,-142,-94,84,45,.13);
  for(let i=0;i<22;i++){
    const y0=-173+i*5;
    polygon(c,i%3?fur:shade,-99,y0+39,-198+Math.sin(i*3+t*2)*22,y0-3,-118,y0-8,-90,y0-18);
    if(i%4===0)line(c,rim,2,-168,y0,-126,y0-6);
  }
  oval(c,fur,-72,-131,65,70);
  polygon(c,shade,-106,-176,-147,-219,-76,-190,-59,-211,-46,-173);
  polygon(c,band(c,-90,-192,-12,-75,'#743346',fur,shade),-102,-174,-46,-193,-21,-161,-17,-137,0,-125,-6,-111,-58,-113,-8,-96,-16,-79,-70,-88,-124,-108);
  polygon(c,rim,-34,-156,-20,-132,0,-125,-25,-123);
  polygon(c,lit,-57,-149,-26,-147,-40,-139);
  glow(c,-39,-144,23,'#ff8b1399');
  line(c,rim,3,-78,-180,-47,-193,-21,-161);
  for(let i=0;i<4;i++){
    const x0=-15-i*10;
    polygon(c,lit,x0-6,-113,x0,-113,x0-1,-103-(i%2)*5);
  }
  for(let i=0;i<23;i++){
    const u=wrap(t*183+i*27,240),v=-wrap(37*i+t*36,180);
    oval(c,i%2?rim:lit,-u,v,2+i%4,1.2,-.3);
  }
  c.restore();
}

export function drawWaterfall(c,e,view,t,q){
  if(e.active===false)return;
  const x=e.x,w=e.w,top=Math.max(e.y,view.y-80),base=Math.min(e.y+e.h,view.y+view.h+10);
  if(top>=base)return;
  c.save();c.beginPath();c.rect(x,top,w,base-top+8);c.clip();
  c.fillStyle=band(c,x,0,x+w,0,'#d4ffffb8','#44b4dd9d','#2778af8f','#c4f8ffb4');
  c.fillRect(x,top,w,base-top);
  for(let i=0;i<Math.floor(w*.42*q);i++){
    const u=x+wrap(i*43.2,w),v=top+wrap(t*(280+i%8*33)+114*i,base-top);
    line(c,'#ddffff8d',1+i%3,u,v,u,v+16+3*(i%9));
  }
  for(let j=0;j<w/13;j++)oval(c,'#e8ffffd4',x+j*13,base-7+Math.sin(t*9+j)*3,11,9);
  for(let i=0;i<3;i++){
    const v=top+wrap(t*81+i*(base-top)/3,base-top);
    line(c,'#ffffff',2,x+w/2-10,v,x+w/2,v+10,x+w/2+10,v);
  }
  c.restore();
}

export function drawSpring(c,x,y,t) {
  c.save();
  glow(c,x,y-18,56,'#96fff8a0');
  oval(c,'#123d51',x,y-3,42,8);oval(c,'#27a8b6',x,y-5,39,5);
  for(let i=-2;i<=2;i++){
    const r=16+13*Math.cos(i),u=x+i*14;
    c.beginPath();c.moveTo(x,y-8);
    c.quadraticCurveTo((u+x)/2,y-5-r,u,y-6);
    c.strokeStyle='#bafff8';c.lineWidth=1.7;c.stroke();
    const step=wrap(t*.72+i*.2,1);
    oval(c,'#e8fff9',u,y-11-r*step,2*(1-step)+.5);
  }
  c.restore();
}
