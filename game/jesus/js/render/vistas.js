import { clamp, seededRandom } from '../common.js';
import { PALETTES, grove, village, paintLandmark } from './landmarks.js';
import { polygon, line, oval, band, glow, star, TAU, wrap } from './paint.js';

// Parallax stack: painted sky, luminous atmosphere, far artwork, approaching
// destination, near artwork and terrain, playable world, and close silhouettes.
// All coordinates below are in view space except the terrain and player pass.
const WATER = new Set(['sea','jordan','catacombs']);
const WOODS = new Set(['cedar','garden','countryside']);
const NIGHT = new Set(['garden','catacombs','storm']);
const W = 1472, H = 500;

function canvas(width,height,paint) {
  const plate=document.createElement('canvas');
  plate.width=width;plate.height=height;
  paint(plate.getContext('2d'));
  return plate;
}
function cloud(c,x,y,r,p,rng) {
  for(let j=0;j<19;j++){
    const dx=(rng()-.5)*r*2,dy=-rng()*(r-Math.abs(dx))*.33;
    oval(c,p[4]+'62',x+dx,y+dy,r*(.13+rng()*.4),r*(.03+rng()*.12));
    oval(c,p[4]+'52',x+dx-2,y+dy-3,r*.2,r*.045);
  }
}
function paintMiddle(c,id) {
  const p=PALETTES[id], [,,dark,mid,lit,air]=p,rng=seededRandom(98713);
  const water=WATER.has(id);
  if(id==='catacombs'){
    c.fillStyle=band(c,0,0,0,140,dark,dark+'00');c.fillRect(0,0,W,140);
    for(let i=0;i<57;i++){
      const x=rng()*W,r=9+rng()*45;
      polygon(c,dark+'bd',x-r,0,x+r,0,x+r*.3,21+rng()*115);
    }
  }
  for(let k=0;k<2;k++){
    const points=[], y=water?311:306+k*53;
    for(let i=0;i<=80;i++){
      const u=i/80;
      points.push(W*u,y+Math.sin(u*TAU*3+k)*21+Math.sin(u*TAU*8)*10+(i===80||i===0?0:rng()*13));
    }
    points.push(W,H,0,H);
    polygon(c,band(c,0,y-40,0,H,k?dark:mid,dark),...points);
    if(id==='countryside'){
      for(let i=0;i<107;i++){
        const x=i*W/106;
        polygon(c,i%3?lit+'66':mid,x,317,x+8,319,x+69,H,x+32,H);
        for(let j=0;j<8;j++)oval(c,dark+'70',x+9*j,330+j*16,3+rng()*7,3);
      }
      for(let i=0;i<25;i++)grove(c,p,60+rng()*(W-130),y+rng()*75,10+rng()*14,rng);
      village(c,p,425+k*450,y+28,.92,rng);
    }
    if(id==='city'||id==='garden'||id==='ruins'){
      for(let i=0;i<6;i++)village(c,p,140+i*224,y+60,1.1+rng()*.55,rng);
      for(let i=0;i<15;i++){
        const x=i*96+14;
        if(id==='garden'){
          grove(c,p,x,y+52,22+rng()*30,rng);
          if(k===1){
            const lamp=y-20-rng()*44;
            glow(c,x,lamp,27,'#ffcb7392');oval(c,'#ffe795',x,lamp,2,4);
          }
          continue;
        }
        if(k===0||id==='ruins'&&i%4===1)continue;
        c.strokeStyle=mid;c.lineWidth=16;c.beginPath();c.moveTo(x,y+110);c.lineTo(x,y-3);
        c.arc(x+48,y-3,48,Math.PI,TAU);c.lineTo(x+96,y+110);c.stroke();
        c.fillStyle=lit+'88';c.fillRect(x-7,y-68,96,3);c.fillStyle=mid;c.fillRect(x-7,y-63,96,10);
        if(id==='ruins'||id==='garden')grove(c,p,x+12,y+47,10+rng()*31,rng);
      }
    }
    if(id==='jordan'||id==='cedar'||id==='mountains'){
      const cedar=id==='cedar';
      for(let i=0;i<(cedar?38:20);i++) {
        const x=rng()*(W-104)+52;
        grove(c,p,x,y+rng()*81,cedar?24+rng()*48:12+rng()*26,rng,id!=='jordan');
      }
    }
    if(id==='mountains'||id==='storm'||id==='desert'){
      for(let j=0;j<10;j++){
        const x=100+rng()*(W-200),r=rng()*150+24,y0=y+64-r;
        if(id==='desert'){
          const color=band(c,x-90,y,x+80,y,mid,dark,mid);
          polygon(c,color,x-78,y+106,x-39,y0+32,x-38,y0+14,x+32,y0,x+49,y0+102,x+81,y+104);
          for(let j=0;j<7;j++)line(c,lit+'5c',1+rng()*4,x-38,y0+17+j*10,x+29,y0+4+j*10);
          continue;
        }
        polygon(c,mid,x-80,y+95,x-25,y0+23,x+7,y0,x+50,y+5,x+80,y+95);
        polygon(c,dark,x-8,y0+31,x+7,y0,x+50,y+5,x+80,y+95,x-13,y+95,x+4,y0+80);
        polygon(c,lit+'cf',x-33,y0+51,x-24,y0+20,x+7,y0,x+25,y0+61,x-3,y0+25,x-10,y0+44,x-22,y0+35);
      }
    }
  }
  if(id==='gates'){
    c.clearRect(0,0,W,H);c.fillStyle=band(c,0,293,0,H,lit+'00',lit,mid);
    c.fillRect(0,293,W,H-293);
    for(let i=0;i<21;i++)cloud(c,rng()*W,310+rng()*114,60+rng()*143,p,rng);
  }
  if(water){
    c.fillStyle=band(c,0,305,0,H,id==='catacombs'?air:lit,mid,dark);c.fillRect(0,305,W,H-305);
    for(let i=0;i<750;i++){
      const y=rng()*193;
      c.fillStyle=i%2?dark+'48':lit+'6c';
      c.fillRect(rng()*W,306+y,4+rng()*(16+y*.27),.5+y*.008);
    }
    if(id==='sea')for(let i=0;i<4;i++){
      const x=183+i*339,y=313+rng()*48;
      line(c,dark,3,x,y,x,y-67);
      polygon(c,lit,x+3,y-62,x+3,y-14,x+38,y-20);
      polygon(c,mid,x-3,y-46,x-3,y-12,x-28,y-16);
      polygon(c,dark,x-35,y-10,x+40,y-10,x+24,y,x-20,y);
      line(c,lit,2,x-39,y+2,x+38,y+2);
    }
  }
  if(id==='catacombs')for(let i=0;i<7;i++){
    const x=120+i*220;
    c.fillStyle=band(c,x-15,0,x+15,0,dark,mid,dark);
    c.fillRect(x-15,0,30,363);
    for(let j=0;j<3;j++)c.fillRect(x-26,332+j*8,52,6);
    glow(c,x,260,73,'#ff862d98');oval(c,lit,x,260,4,10);
  }
  c.fillStyle=band(c,0,374,0,H,dark+'00',dark);c.fillRect(0,374,W,H-374);
  // Grain applied to the painted silhouettes only; never read cross-origin pixels.
  c.globalCompositeOperation='source-atop';
  for(let i=0;i<1450;i++){
    c.fillStyle=i%2?lit+'27':dark+'2e';c.fillRect(rng()*W,170+rng()*305,1+rng()*6,1+rng()*3);
  }
}
export function drawPortrait(c,id,w,h) {
  const p=PALETTES[id];if(!p)return;
  c.save();c.fillStyle=band(c,0,0,0,h,p[0],p[1],p[3]);c.fillRect(0,0,w,h);
  const rng=seededRandom(1456);
  if(id!=='catacombs'){
    glow(c,.28*w,.25*h,h*.52,p[4]+'a6');oval(c,p[4],.28*w,.25*h,h*.115);
    for(let i=0;i<5;i++)cloud(c,rng()*w,(.2+rng()*.49)*h,w*.16,p,rng);
  }
  const s=Math.min(w/385,h/289);
  // Avoid compositing landmark highlights into the background itself.
  const plate=canvas(520,360,g=>paintLandmark(g,id));
  c.drawImage(plate,w/2-s*260,h*.85-s*315,520*s,360*s);
  for(let i=0;i<4;i++) {
    const x=i%2?w:0;
    if(WOODS.has(id))grove(c,p,x+(i%2?-1:1)*w*(.06+i*.035),h,h*(.13+rng()*.11),rng,id==='cedar');
    else polygon(c,p[i%2+2],x,h,x,h*(.66+rng()*.25),.5*w,h);
  }
  c.fillStyle=band(c,0,.75*h,0,h,p[2]+'00',p[2]+'bb');c.fillRect(0,.75*h,w,.25*h);
  c.restore();
}

export function destination(view,world,menu=false) {
  const t=world.bossArena?1:menu?.4:clamp(view.x/Math.max(1,world.width-view.w),0,1);
  const size=Math.min(view.h,view.w*1.22)*(.57+.39*t);
  return {x:view.w*(.79-.18*t),y:view.h*.59-clamp(view.y*.07,-38,40),size,t};
}
export class Vista {
  constructor(id) {
    this.id=id;this.palette=PALETTES[id];
    this.landmark=canvas(520,360,c=>paintLandmark(c,id));
    this.mid=canvas(W,H,c=>paintMiddle(c,id));
  }
  draw(c,view,world,time,quality,menu,layer) {
    const id=this.id, p=this.palette, [sky,horizon,dark,,lit,air,near]=p;
    const {w,h}=view, night=NIGHT.has(id),watery=WATER.has(id);
    c.save();
    c.fillStyle=band(c,0,0,0,h,sky,horizon,dark);c.fillRect(0,0,w,h);
    layer('sky',night?.16:.68);
    c.fillStyle=band(c,0,0,0,.8*h,sky+(night?'bc':'40'),horizon+'61',horizon+'ce');c.fillRect(0,0,w,.8*h);
    if(night){
      for(let i=0;i<Math.floor(56*quality);i++){
        const x=wrap(437*i-view.x*.021,w),y=wrap(167*i,h*.45);
        c.globalAlpha=.36+.28*Math.sin(i+time*.8);star(c,x,y,1+i%3,lit);
      }
      c.globalAlpha=1;
    }
    if(id!=='catacombs'){
      const x=(menu?.81:.27)*w+.034*w*Math.sin(view.x*.00009),y=h*.235;
      glow(c,x,y,h*.43,lit+'dc');
      oval(c,lit,x,y,h*(id==='garden'?.075:.048));
      if(id!=='storm')this.birds(c,view,time,quality);
    }
    layer('far',night?.27:.68);
    layer('near',near);
    const d=destination(view,world,menu),s=d.size/520;
    c.globalAlpha=.82+.16*d.t;
    c.drawImage(this.landmark,d.x-s*260,d.y-s*315,520*s,360*s);
    c.globalAlpha=1;
    if(id==='jordan'||id==='ruins'){
      c.save();c.translate(d.x,d.y);c.scale(s,s);
      if(id==='jordan')for(let j=0;j<4;j++)for(let k=0;k<8;k++) {
        c.fillStyle=lit+'ce';c.fillRect(-120+j*72+k*3,-78+wrap(17*k+time*63,91),1.5,9);
      }
      c.translate(id==='jordan'?78:0,id==='jordan'?-32:-82);c.rotate(time*.24);
      c.strokeStyle=dark;c.lineWidth=6;c.beginPath();c.arc(0,0,43,0,TAU);c.stroke();
      for(let j=0;j<12;j++){c.rotate(TAU/12);line(c,dark,5,0,0,0,41);line(c,lit,2,2,2,2,40);line(c,dark,7,0,41,0,49);}
      oval(c,lit,0,0,7);c.restore();
    }
    const scale=Math.max(.65,h/540),y0=h*.587-clamp(view.y*.22,-96,78)-305*scale;
    c.globalAlpha=watery?.94:id==='gates'?.92:id==='cedar'?.53:id==='garden'?.61:.31;
    const span=W*scale;
    for(let i=Math.floor(view.x*.54/span);i*span-view.x*.54<w;i++){
      const flip=i%2!==0;
      c.save();c.translate(i*span-view.x*.54+(flip?span:0),y0);c.scale(flip?-1:1,1);
      c.drawImage(this.mid,0,0,span+.6,H*scale);c.restore();
    }
    c.globalAlpha=1;
    const bottom=y0+H*scale;
    if(bottom<h+130){
      c.fillStyle=band(c,0,bottom-130,0,bottom-1,dark+'00',dark);
      c.fillRect(0,bottom-130,w,Math.max(130,h-bottom+130));
    }
    if(watery)for(let j=0;j<36*quality;j++){
      const x=wrap(197*j-view.x*.54+Math.sin(j+time)*11,w),y=(309+j*13%139)*scale+y0;
      c.fillStyle=lit+'93';c.fillRect(x,y,8+7*Math.sin(j*2+time*2.3),1.5);
    }
    // Haze and directional shafts recede behind all collision surfaces.
    c.fillStyle=band(c,0,h*.15,0,h,horizon+'00',horizon+'55',dark+'99');c.fillRect(0,0,w,h);
    if(quality>.46)for(let j=0;j<5;j++){
      const x=wrap(j*173-view.x*.05+Math.sin(j+time*.29)*12,w+300)-150;
      const light=band(c,0,0,0,h*.84,air+'05',lit+'20',air+'00');
      polygon(c,light,x,0,x+10+j*3,0,x-40,h*.92,x-120-28*j,h*.92);
    }
    c.restore();
  }
  birds(c,view,time,q) {
    if(q<.48||this.id==='cedar')return;
    const t=wrap(time*18+view.x*.078,view.w+550);
    c.save();c.globalAlpha=.48;c.lineWidth=1.6;c.strokeStyle=this.palette[2];
    for(let i=0;i<5;i++){
      const x=view.w+210-t+i*22,y=view.h*.19+i*7+Math.sin(time+i)*7,f=Math.sin(time*4+i*3)*6;
      c.beginPath();c.moveTo(x-10,y+f);c.quadraticCurveTo(x-5,y-3,x,y+2);c.quadraticCurveTo(x+5,y-3,x+10,y+f);c.stroke();
    }
    c.restore();
  }
  weather(c,view,world,time,q,menu) {
    const id=this.id, [,,dark,,lit,air]=this.palette;
    const section=world.chunkPlan?.[world.streaming?.playerChunk];
    const event=section?.eventId;
    const gust=section?.event==='gust',bloom=section?.event==='bloom';
    const veil=section?.event==='veil'||id==='garden'&&section?.signature;
    const rain=(id==='sea'||id==='countryside')&&(gust||section?.signature);
    const {x,y,w,h}=view;
    c.save();
    if(event)drawEventWeather(c,event,view,time,q);
    if(veil||rain){c.fillStyle=rain?'#162a4642':'#130d293c';c.fillRect(0,0,w,h);}
    if((id==='storm'||rain)&&q>.5){
      const pulse=Math.pow(Math.max(0,Math.sin(time*.73)),32);
      c.fillStyle=band(c,0,0,0,h*.7,'#b7ddff48','#b7ddff00');c.globalAlpha=pulse;c.fillRect(0,0,w,h);c.globalAlpha=1;
    }
    if(q>.45&&(rain||gust||bloom||section?.event==='barrage'||id==='cedar'||id==='garden'||id==='gates')){
      for(let j=0;j<Math.floor((rain?122:31)*q);j++){
        const u=wrap(209*j-x*.73-time*(gust?175:rain?116:21),w),v=wrap(173*j-y*.63+time*(rain?568:gust?89:17),h);
        c.globalAlpha=.5;
        if(rain)line(c,'#c6edff',1,u,v,u-3,v+14);
        else if(id==='gates'||bloom)star(c,u,v,2+Math.sin(j+time),lit);
        else oval(c,j%2?lit:air,u,v,3.5,1.6,j+time);
      }
      c.globalAlpha=1;
    }
    // Framing stays at the very edge of the view so no ledge can be obscured.
    c.fillStyle=band(c,0,0,0,h,dark+'3c',dark+'00',dark+'00',dark+'00',dark+'61');c.fillRect(0,0,w,h);
    if((WOODS.has(id)||id==='jordan')&&q>.5){
      c.globalAlpha=.45;
      for(let j=0;j<28;j++){
        const u=wrap(j*167-x*1.17,w+120)-60,r=(menu?44:17)+j%7*2;
        for(let k=-1;k<=1;k++)oval(c,dark,u+k*r*.29,h+4,5,r,k*.41+.23*Math.sin(time+j));
      }
    }
    c.restore();
  }
}

export function drawOverlook(c,w,h,t,actor) {
  const x=w*.73,feet=h*.816,size=Math.min(h*.32,w*.31);
  c.save();c.translate(x,feet);
  const dark='#183c38',mid='#526840',lit='#ffc463';
  c.fillStyle=band(c,0,0,0,h*.2,mid,dark,'#192a32');
  c.beginPath();c.moveTo(-w*.76,h*.27);c.quadraticCurveTo(-w*.2,-30,0,0);
  c.lineTo(w*.12,-4);c.lineTo(w*.33,-.073*h);c.lineTo(w*.33,h*.28);c.fill();
  for(let j=0;j<46;j++){
    const u=(j-14)*w*.012;
    if(Math.abs(u)<size*.16)continue;
    const y=12+Math.max(0,-u-w*.085)*.29-Math.max(0,u-w*.11)*.18;
    const len=8+Math.abs(Math.cos(j*2.1))*29, tip=u+Math.sin(t+j*.11)*6;
    line(c,j%2?dark:mid,2,u,y,tip,y-len);
    oval(c,j%3?mid:lit,tip,y-len,2.7,8,Math.sin(t+j*.11)*.18);
  }
  glow(c,0,-size*.58,size*.86,'#ffda8596');
  oval(c,'#102525b0',0,0,size*.31,size*.036);
  actor({x:-size*.2,y:-size,w:size*.4,h:size,facing:-1});
  c.restore();
}

// Decorative cues are chosen by the same event id that instantiates the room.
// Keep them behind the playable layer, apart from light particles and haze.
function drawEventWeather(c,id,view,t,q) {
  const {x,y,w,h}=view;
  const sand=id==='sandstorm',snow=id==='avalanche',flood=id==='flood'||id==='waterfall';
  const holy=id==='treasure'||id==='blessing'||id==='ascent';
  const rubble=id==='cityFall'||id==='templeFall';
  c.save();
  if(sand||snow||flood||id==='pursuit'){
    const tint=sand?'#ee963f':snow?'#cadfff':flood?'#7bc9ff':'#aa2339';
    c.fillStyle=band(c,0,0,w,0,tint+'55',tint+'11',tint+'00');c.fillRect(0,0,w,h);
  }
  if(q>.45){
    for(let i=0;i<Math.round((snow||sand?100:35)*q);i++){
      const depth=.17+.14*(i%6);
      const a=wrap(i*123-x*depth+t*(sand?620:42)*depth,w),b=wrap(i*323-y*depth+t*(snow?140:rubble?243:holy?-72:sand?43:-82)*depth,h);
      if(sand)line(c,'#ffd88999',depth*2,a,b,a+36*depth,b-2);
      else if(snow)oval(c,'#f2ffffcd',a,b,3.4*depth);
      else if(flood)oval(c,'#c1faffae',a,b,2.1*depth);
      else if(holy)star(c,a,b,depth*(4+2*Math.sin(t+i)),i%2?'#ffe884b0':'#ffffffa0');
      else if(rubble)polygon(c,'#6b4d3666',a-2,b+6,a-3,b,a+4,b-4,a+2,b+3);
    }
  }
  c.restore();
}
