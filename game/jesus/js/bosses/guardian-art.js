import { atlas } from "../assets/painted.js";
import { GUARDIAN_FRAMES, STRIKE_FRAMES, guardianPose } from "./guardian-frames.js";
import { oval, line, star } from "../render/paint.js";
import { clamp } from "../common.js";
import { signatureShapes } from "./signatures.js";

const TAU=Math.PI*2;
function path(c,points) {
  c.beginPath();
  for (let i=0;i<points.length;i+=2) {
    if(i===0) c.moveTo(points[i],points[i+1]);
    else c.lineTo(points[i],points[i+1]);
  }
}
function shape(c,points,fill,line) {
  path(c,points); c.closePath(); c.fillStyle=fill; c.fill();
  if(line){ c.strokeStyle=line; c.stroke(); }
}
function ring(c,x,y,r,color,width=2) {
  c.beginPath(); c.arc(x,y,r,0,TAU); c.lineWidth=width; c.strokeStyle=color; c.stroke();
}
function shard(c,x,y,r,fill) {
  shape(c,[x-r,y,x,y-r*1.8,x+r,y,x,y+r*1.8],fill,"#241f34");
  shape(c,[x-r*.61,y,x,y-r*1.43,x+r*.24,y],"#fffbe4");
}
function flare(c,x,y,r,color) {
  const light=c.createRadialGradient(x,y,0,x,y,r);
  light.addColorStop(0,color+"9e");light.addColorStop(.58,color+"38");light.addColorStop(1,color+"00");
  c.fillStyle=light;c.fillRect(x-r,y-r,r*2,r*2);
}
const ink={
  thorn:"#baeb65",root:"#6edc7f",wave:"#6cedff",water:"#65eaff",
  seal:"#e698ff",iron:"#ff9661",bolt:"#bbe3ff",rock:"#ffc979",fire:"#ff9752",shadow:"#8360d6",
};

function paint(c,image,bounds,x,y,w,h) {
  const [left,top,right,bottom]=bounds;
  c.drawImage(image,left,top,right-left,bottom-top,x,y,w,h);
}

// Tall spell lanes share the same bounds as their collision volumes. The
// border keeps the safe gaps legible even through translucent magic.
function spellLane(c,image,kind,w,h,time) {
  const edge=ink[kind];
  const wash=c.createLinearGradient(0,0,w,0);
  wash.addColorStop(0,edge+"b0");
  wash.addColorStop(.5,kind==="shadow"?"#2111379c":"#360e545a");
  wash.addColorStop(1,edge+"b0");
  c.fillStyle=wash;
  c.fillRect(0,0,w,h);
  c.save();
  if(kind==="bolt") {
    const n=Math.max(1,Math.round(h/(w*2.1)));
    for(let i=0;i<n;i++){
      c.save();
      c.translate(i%2?w:0,h*i/n);
      c.scale(i%2?-1:1,1);
      paint(c,image,STRIKE_FRAMES.bolt,0,0,w,h/n+1);
      c.restore();
    }
  } else if(kind==="seal") {
    const n=Math.max(1,Math.ceil(h/(w*1.38)));
    const size=Math.min(w,h/n);
    for(let i=0;i<n;i++){
      c.save();
      c.translate(w/2,(i+.5)*h/n);
      c.rotate(time*(i%2?1:-1));
      paint(c,image,STRIKE_FRAMES.seal,-size/2,-size/2,size,size);
      c.restore();
    }
  } else {
    // Shadow pools rise from below and fold down from the sky, leaving
    // the middle clear enough to track the hero and the moving platforms.
    const n=Math.max(1,Math.ceil(w/215));
    c.globalAlpha=.7;
    for(let i=0;i<n;i++){
      const height=h*(.31+.055*Math.sin(time*5+i));
      paint(c,image,STRIKE_FRAMES.shadow,i*w/n,h-height,w/n,height);
      c.save();c.translate(w,0);c.rotate(Math.PI);
      paint(c,image,STRIKE_FRAMES.shadow,i*w/n,-height*.8,w/n,height*.8);
      c.restore();
    }
  }
  c.restore();
  line(c,edge,2,0,0,0,h);
  line(c,edge,2,w,0,w,h);
}

function drawStrike(c,p,time) {
  const {kind,w,h}=p, image=atlas("guardians-hazards");
  c.save();
  c.translate(p.x,p.y);
  if(!image || !STRIKE_FRAMES[kind]){
    // Keep every damaging region visible if the optional sheet is offline.
    c.fillStyle=(ink[kind]||"#ffc173")+"82";
    c.fillRect(0,0,w,h);
    c.strokeStyle="#ffefab";
    c.strokeRect(0,0,w,h);
  } else if(kind==="bolt" || kind==="shadow" || kind==="seal" && h>w){
    spellLane(c,image,kind,w,h,time);
  } else if(kind==="water") {
    const n=Math.ceil(w/(3*h));
    for(let i=0;i<n;i++){
      c.save();c.translate((i+i%2)*w/n,0);c.scale(i%2?-1:1,1);
      paint(c,image,STRIKE_FRAMES.water,0,0,w/n+1,h);
      c.restore();
    }
    line(c,"#ccefff",2,0,1,w,1);
  } else {
    c.translate(w/2,h/2);
    if(kind==="wave" && p.vx<0)c.scale(-1,1);
    if(kind==="rock" || kind==="seal")c.rotate(time*(p.vx<0?-5:5));
    paint(c,image,STRIKE_FRAMES[kind],-w/2,-h/2,w,h);
    if(kind==="fire" || kind==="thorn" || kind==="root"){
      const color=ink[kind];
      for(let i=0;i<5;i++){
        const u=(time*1.3+i*.2)%1;
        star(c,Math.sin(i*4+u*2)*w*.43,(.5-u)*h,Math.sin(u*Math.PI)*3,color);
      }
    }
  }
  c.restore();
}

function drawBeacon(c,p,t) {
  if(!p || p.hidden || !p.solid)return;
  const x=p.x+p.w/2, top=p.motion==="pivot"?(p.pivotY??p.baseY??p.y):p.y;
  const lift=top-36+Math.sin(t*3)*3;
  c.save();
  flare(c,x,lift,52,"#ffcf58");
  const image=atlas("guardians-hazards");
  if(image)paint(c,image,STRIKE_FRAMES.beacon,x-14,lift-21,28,42);
  else shard(c,x,lift,9,"#ffbc50");
  line(c,"#fff6b8",3,x-8,top-10,x,top-4,x+8,top-10);
  c.restore();
}

// Jordan's rafts and Galilee's boats ride the same swell as their physical
// decks. A low-contrast trough is scenery behind the walkable pier. The
// saturated attack crests render in front and keep their measured hit edges.
function drawHarbor(c,arena,time,view) {
  const sea=atlas("terrain-3"), pier=atlas("terrain-2");
  if(!sea || !pier)return;
  const {width,floorY,movers}=arena;
  const bottom=floorY+295;
  const tide=12*Math.sin(time*.81);
  c.save();
  c.beginPath();
  let end=0, level=floorY-48;
  c.moveTo(end,level);
  for(const p of movers) {
    const y=p.y+(p.vehicle==="boat"?29:23);
    // Leave room for the swell even when a pair of rafts converge.
    const span=(p.x-end)*.47, curl=Math.min(18,span*.51);
    c.bezierCurveTo(end+span,level+curl,p.x-span,y+curl,p.x,y+3);
    end=p.x+p.w;
    level=y+3;
    c.quadraticCurveTo(p.x+p.w/2,y-8,end,level);
  }
  c.quadraticCurveTo(width-60,floorY-32,width,floorY-49);
  c.lineTo(width,bottom);
  c.lineTo(0,bottom);
  c.closePath();
  c.clip();
  c.fillStyle="#325b71";
  c.fillRect(0,floorY-145,width,440);
  c.globalAlpha=.77;
  const tile=width/4;
  for(let i=-1;i<=4;i++){
    const odd=Math.abs(i%2);
    c.save();
    c.translate((i+odd)*tile+tide,0);
    if(odd)c.scale(-1,1);
    paint(c,sea,[24,657,291,899],0,floorY-143,tile+1,325);
    c.restore();
  }
  c.globalAlpha=1;
  const depth=c.createLinearGradient(0,floorY-116,0,floorY+134);
  depth.addColorStop(0,"#d0fff527");
  depth.addColorStop(.56,"#103752b5");
  depth.addColorStop(1,"#102338");
  c.fillStyle=depth;
  c.fillRect(0,floorY-145,width,440);
  for(const p of movers){
    const y=p.y+(p.vehicle==="boat"?29:23);
    paint(c,sea,[324,726,618,795],p.x-4,y-9,p.w+8,19);
  }
  c.restore();
  const span=width/9;
  for(let i=0;i<9;i++){
    const x=i*span;
    if(x+span<view.x || x>view.x+view.w)continue;
    paint(c,pier,[951,993,1241,1214],x-2,floorY-1,span+4,122);
  }
  line(c,"#603626",5,0,floorY+2,width,floorY+2);
  line(c,"#ffcf87",2,0,floorY,width,floorY);
}

export function drawGuardianArena(ctx,game,time,view) {
  const {boss,arena}=game.bossController || {};
  if(!boss?.definition?.spec || !arena)return;
  const c=ctx, t=game.settings?.reducedMotion ? 0 : time;
  c.save();
  const image=atlas("guardians-hazards");
  const deck=boss.definition.spec.deck;
  if(deck==="boat" || deck==="log")drawHarbor(c,arena,t,view);
  for(const x of arena.updrafts) {
    if(image)paint(c,image,STRIKE_FRAMES.wind,x-64,165,128,300);
    for(let i=0;i<5;i++) {
      const y=445-(i*60+t*130)%298;
      line(c,"#dcfffc",2,x-9,y,x,y-8,x+9,y);
    }
  }
  if(!boss.charged && boss.state!=="DEFEATED")drawBeacon(c,arena.movers[boss.beacon],t);
  if(boss.currentAttack?.beats && (boss.state==="TELL"||boss.state==="ATTACK")) {
    // Keep later beats visible while the earlier pattern resolves.
    const tell=boss.state==="TELL";
    for(const s of signatureShapes(boss.currentAttack)) {
      if(!tell && s.at<=boss.currentAttack.elapsed) continue;
      const top=Math.max(view.y+12,s.y),bottom=Math.min(view.y+view.h-12,s.y+s.h);
      if(bottom<top || s.x>view.x+view.w || s.x+s.w<view.x)continue;
      const wait=(tell?boss.stateTime:-boss.currentAttack.elapsed)+s.at;
      const fraction=clamp(1-wait/boss.currentAttack.tellDuration,0,1);
      c.strokeStyle="#ffde9a";c.lineWidth=1.5;
      if(!tell){ c.setLineDash([5,6]);c.strokeRect(s.x,top,s.w,bottom-top);c.setLineDash([]); }
      c.fillStyle="#341929db";c.fillRect(s.x,bottom-7,s.w,7);
      c.fillStyle=ink[s.kind];c.fillRect(s.x+1,bottom-6,(s.w-2)*fraction,5);
    }
  }
  for(const p of game.world.bossHazards)if(p.type==="sigil" && p.active)drawStrike(c,p,t);
  c.restore();
}

// Fixed scale and foot registration keep the attack and crouch silhouettes
// distinct. Motion is tied to the state machine, including reduced motion.
export function drawGuardianBody(c,b,time,point,region) {
  const art=GUARDIAN_FRAMES[b.definition?.chapter ?? region];
  if(!art)return false;
  const image=atlas(art.sheet);
  if(!image)return false;
  const pose=guardianPose(b), frame=art.poses[pose];
  const scale=b.h*1.05/(art.poses[0][3]-art.poses[0][1]);
  const w=(frame[2]-frame[0])*scale, h=(frame[3]-frame[1])*scale;
  const defeated=b.state==="DEFEATED";
  const fade=defeated?clamp(b.stateTime/1.5,0,1):1;
  c.save();
  c.translate(point.x+b.w/2,point.y+b.h);
  c.scale(b.facing===1?-1:1,1);
  if(b.onGround && !defeated)oval(c,"#1613236e",0,0,b.w*.57,6);
  c.globalAlpha=fade;
  if(time) {
    const stride=Math.abs(b.vx)>10 && b.onGround && b.state==="IDLE";
    const rise=stride?Math.abs(Math.sin(time*12))*3:b.onGround?0:Math.sin(time*3)*2;
    const recoil=clamp(b.flash/.2,0,1);
    c.translate(recoil*5,-rise);
    if(stride)c.rotate(Math.sin(time*12)*.037);
    if(pose===1)c.rotate(.07*clamp(1-b.stateTime/b.currentAttack.tellDuration,0,1));
    if(pose===2)c.translate(-3*Math.sin(Math.PI*clamp(b.animTime/.24,0,1)),0);
  }
  if(b.charged || pose===1 || b.state==="VULNERABLE")
    flare(c,0,-b.h/2,b.h*.9,pose===1 && !b.charged?(b.definition.spec?.color || "#ffba68"):"#ffd960");
  paint(c,image,frame,-w*(pose===2 ? .54 : .5),-h,w,h);
  c.restore();
  return true;
}

// Keep the countdown and vulnerability cues above the painted figure.
// The three crystals track the current stage of the encounter.
export function drawGuardianAura(c,b,time,point) {
  const spec=b.definition?.spec;
  if(!spec)return;
  c.save();
  const focus=b.state==="VULNERABLE", falling=b.state==="DEFEATED";
  const color=b.flash>0?"#ffffff":focus?"#ffdd74":spec.color;
  const x=point.x+b.w/2, y=point.y+b.h/2;
  const r=b.h*.61+(focus?4:0);
  c.translate(x,y);
  if(falling) {
    const u=clamp(1-b.stateTime/1.5,0,1);
    c.globalAlpha=1-u;
    flare(c,0,0,80+u*110,color);
    for(let i=0;i<15;i++) {
      c.rotate(TAU/15);
      shard(c,0,-r-u*100,4,color);
    }
    c.restore();return;
  }
  c.lineWidth=1.8;
  if(b.flash>0)flare(c,0,0,r*1.3,color);
  if(b.state==="TELL") {
    const progress=1-b.stateTime/b.currentAttack.tellDuration;
    ring(c,0,0,r+8,"#29172f99",4);
    c.strokeStyle="#ffbb72";c.lineWidth=3;c.beginPath();
    c.arc(0,0,r+8,-Math.PI/2,-Math.PI/2+TAU*progress);c.stroke();
  }
  if(focus) {
    // Point to the open body without covering it in an opaque hit flash.
    const top=-r-45+(time?3*Math.sin(time*6):0);
    line(c,"#583927",6,-10,top,0,top+9,10,top);
    line(c,"#fff3ab",3,-10,top,0,top+9,10,top);
  }
  for(let i=0;i<3;i++)shard(c,(i-1)*14,-r-20+Math.abs(i-1)*2,4,i<=b.phase.index?color:"#3a364f");
  c.restore();
}

export function drawGuardianCurtain(c,game,time,view) {
  const boss=game.bossController?.boss;
  if(!boss?.definition?.spec)return;
  const {w,h}=view;
  const opening=boss.age<2, closing=boss.state==="DEFEATED", transition=boss.transition>0;
  c.save();
  if((opening || closing || transition) && !game.settings?.reducedMotion) {
    const weight=clamp(opening?(2-boss.age)*1.6:closing?(1.5-boss.stateTime)*2:Math.sin(Math.PI*boss.transition/1.3),0,1);
    const strip=Math.min(h*.056,30)*weight;
    c.fillStyle="#111925db";c.fillRect(0,0,w,strip);c.fillRect(0,h-strip,w,strip);
    c.fillStyle=boss.definition.spec.color;c.fillRect(0,strip,w,weight);c.fillRect(0,h-strip,w,weight);
    if(transition) {
      c.globalAlpha*=weight;c.textAlign="center";c.font="bold 21px Georgia,serif";c.strokeStyle="#1c2136";
      c.lineWidth=4;c.strokeText(boss.phase.name,w/2,h*.34);c.fillText(boss.phase.name,w/2,h*.34);
    }
  }
  // Portrait screens may not see the guardian's windup. Show the same
  // countdown at the edge, changing to gold for the attack window.
  if(!closing && (boss.x>view.x+w || boss.x+boss.w<view.x)) {
    const right=boss.x>view.x+w;
    const color=boss.state==="TELL"?"#ffa671":boss.state==="VULNERABLE"?"#ffdc6d":boss.definition.spec.color;
    c.translate(right?w-28:28,clamp(boss.y+boss.h/2-view.y,h*.32,h*.66));c.scale(right?1:-1,1);
    c.fillStyle="#212137cb";c.beginPath();c.arc(0,0,18,0,TAU);c.fill();
    shape(c,[-7,-9,10,0,-7,9,-2,0],color);
    if(boss.state==="TELL") {
      c.strokeStyle=color;c.lineWidth=3;c.beginPath();c.arc(0,0,18,-Math.PI/2,-Math.PI/2+TAU*(1-boss.stateTime/boss.currentAttack.tellDuration));c.stroke();
    }
  }
  c.restore();
}
