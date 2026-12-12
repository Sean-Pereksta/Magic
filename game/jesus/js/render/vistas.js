import { clamp } from '../common.js';
import { PALETTES, paintHorizon, bank } from './landmarks.js';
import { polygon, line, oval, band, glow, star, wrap } from './paint.js';

const WATER = new Set(['sea','jordan','catacombs']);
const NIGHT = new Set(['garden','catacombs','storm']);

// Near artwork is cropped to keep the horizon visible. Reused biome
// backgrounds are omitted if they don't depict the current environment.
const RIDGE_TOP = {countryside:.56, desert:.56, city:.55, mountains:.57, ruins:.54, storm:.56};
const MOTE_COLORS = {
  cedar:'#f7ffc3', countryside:'#ffe39b', garden:'#ffc978', ruins:'#ffd48c',
  desert:'#ffb770', gates:'#fff9bc', mountains:'#ecf5ff', catacombs:'#ffb163',
};

export function drawPortrait(c,id,w,h) {
  const p=PALETTES[id];
  if(!p)return;
  c.save();
  if(!paintHorizon(c,id,w,h,w*.5,h*.47)){
    c.fillStyle=band(c,0,0,0,h,p[0],p[1],p[3]);
    c.fillRect(0,0,w,h);
  }
  c.fillStyle=band(c,0,.68*h,0,h,p[2]+'00',p[2]+'bb');
  c.fillRect(0,.68*h,w,h*.32);
  c.restore();
}

export function destination(view,world,menu=false) {
  const t=world.bossArena?1:menu?.4:clamp(view.x/Math.max(1,world.width-view.w),0,1);
  // Keep one destination in sight. Its approach follows level progress,
  // including during backtracking and loading a saved checkpoint.
  const zoom=1.01+.24*t;
  return {
    x:view.w*((menu?.76:.82-.17*t)-.028*Math.sin(view.x*.00051)),
    y:view.h*.36-clamp(view.y*.068,-38,47),
    size:view.h*zoom,t
  };
}

// Glints and drifting sparks stay anchored to the painted light sources
// as the camera approaches. Coordinates are local to the panorama.
const LIGHTS = {
  sea:       [.72,.30,.066,'#ffdd81'],
  jordan:    [.63,.65,.09,'#c9ffff'],
  catacombs: [.76,.48,.088,'#ffac47'],
  mountains: [.70,.24,.075,'#ffe7ac'],
  cedar:     [.718,.44,.058,'#ffbf55'],
  ruins:     [.736,.32,.079,'#ffe096'],
  garden:    [.74,.132,.108,'#e5ceff'],
  storm:     [.75,.198,.092,'#b0ccff'],
  gates:     [.722,.47,.146,'#fff5b6'],
};

function atmosphere(c,id,plate,view,t,q){
  const {left,upper,width,height}=plate;
  const lamp=LIGHTS[id];
  if(lamp) {
    const [u,v,r,color]=lamp;
    const pulse=id==='storm'?Math.pow(Math.max(0,Math.sin(t*.73)),32):.6+.22*Math.sin(t*2.6)+.18*Math.sin(t*5.1);
    c.globalAlpha=.29+.42*pulse;
    glow(c,left+width*u,upper+height*v,width*r,color+'ca');
    c.globalAlpha=1;
  }
  if(q<.48)return;
  if(WATER.has(id)){
    const low=id==='catacombs'?.86:.78;
    for(let i=0;i<45*q;i++){
      const x=left+width*wrap(i*.382+Math.sin(i+t)*.008,1);
      const y=upper+height*(low+.13*wrap(i*.725,1));
      c.globalAlpha=.5*Math.pow(Math.max(0,Math.cos(t*2.6+i*4.1)),3);
      oval(c,'#ffffd5',x,y,2+i%6,.75);
    }
  }
  const color=MOTE_COLORS[id];
  if(color)for(let i=0;i<29*q;i++) {
    const drift=1+(i%4)*.28;
    const x=wrap(i*387-(view.x*.21+t*9)*drift,view.w+48)-24;
    const y=wrap(i*643-view.y*.18+(id==='mountains'?19:-6)*t*drift,view.h+48)-24;
    const pulse=(1+Math.sin(t*drift*1.7+i))*.5;
    c.globalAlpha=.72*pulse;
    if((id==='garden'||id==='cedar')&&i%2===0)glow(c,x,y,6,color);
    oval(c,color,x,y,.55+pulse);
  }
  c.globalAlpha=1;
}

export class Vista {
  constructor(id) {
    this.id=id;
    this.palette=PALETTES[id];
  }
  draw(c,view,world,time,quality,menu,layer) {
    const id=this.id,[sky,horizon,dark,,,air,opacity]=this.palette;
    const {w,h}=view;
    const d=destination(view,world,menu);
    c.save();
    const plate=paintHorizon(c,id,w,h,d.x,d.y,d.size/h);
    if(plate) {
      atmosphere(c,id,plate,view,time,quality);
      if(!NIGHT.has(id))this.birds(c,view,time,quality);
      if(RIDGE_TOP[id]&&quality>.46){
        c.save();
        c.translate(0,h*RIDGE_TOP[id]-clamp(view.y*.13,-49,60));
        layer('near',opacity);
        c.restore();
      }
    } else {
      // The original painted parallax layers can also cover a failed fetch.
      c.fillStyle=band(c,0,0,0,h,sky,horizon,dark);
      c.fillRect(0,0,w,h);
      layer('sky',1);
      layer('far',.84);
      layer('near',.91);
    }
    // Independent scenery track behind the playfield. Its bases stay below
    // screen even during a high jump, so it never reads as a platform.
    if(quality>.46&&!menu) {
      const dist=view.x*.48,span=565;
      const base=clamp(-view.y*.08,-28,48);
      c.globalAlpha=.67;
      for(let i=Math.floor((dist-265)/span);i*span-dist<w+265;i++){
        const size=345+100*Math.sin(i*2.3);
        bank(c,id,i*span-dist,h-size*.33+base,size,i%2!==0);
      }
      c.globalAlpha=1;
    }
    // The playfield stays higher contrast than the illuminated distance.
    const haze=NIGHT.has(id)?air+'26':horizon+'36';
    c.fillStyle=band(c,0,h*.04,0,h,horizon+'00',haze,haze,dark+'96');
    c.fillRect(0,0,w,h);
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
    if(q>.5&&!menu){
      c.globalAlpha=.72;
      const scroll=x*1.14;
      for(let j=Math.floor((scroll-125)/715);j*715-scroll<w+125;j++){
        bank(c,id,j*715-scroll,h-25,230,j%2===0);
      }
    }
    c.restore();
  }
}

export function drawOverlook(c,w,h,t,actor) {
  const x=w*.73,feet=h*.816,size=Math.min(h*.32,w*.31);
  c.save();
  // A wall of Galilee fieldstone on the same plane as the runner.
  c.fillStyle=band(c,0,h*.785,0,h,'#3e392500','#393f32a1','#192a32');
  c.fillRect(0,h*.785,w,h*.215);
  bank(c,'countryside',x-.25*w,feet-.089*h,w*.38,true);
  bank(c,'countryside',x+.12*w,feet-.267*h,w*.46,true);
  glow(c,x,feet-size*.58,size*.86,'#ffda8570');
  oval(c,'#10252587',x,feet-size*.02,size*.27,size*.03);
  actor({x:x-size*.2,y:feet-size,w:size*.4,h:size,facing:-1});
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
