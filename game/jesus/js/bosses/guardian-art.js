import { oval, band, line, star } from "../render/paint.js";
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

// Region hazards have transparent interior fill and strong physical edges.
// The same x/y/w/h values are swept against the runner by the projectile pool.
function drawStrike(c,p,time) {
  const {kind,w,h}=p, color=ink[kind];
  c.save();c.translate(p.x,p.y);
  const wash=c.createLinearGradient(0,0,w,h);
  wash.addColorStop(0,color+"af");wash.addColorStop(1,"#401c53a8");
  c.fillStyle=wash;c.fillRect(0,0,w,h);
  c.lineWidth=2;c.strokeStyle=color;c.strokeRect(0,0,w,h);
  switch(kind) {
    case "thorn":
    case "root":
    case "fire":
      for(let i=0;i<w-16;i+=17) {
        const t=(1+Math.sin(i+time*17))*.5;
        shape(c,[i,h,i+6,h*.54,i+11+t*3,h*.14*t,i+15,h*.66,i+18,h],
          kind==="fire"?"#f65b3a":"#32492b",color);
        shape(c,[i+4,h,i+9,h*.44,i+13,h],color);
      }
      break;
    case "wave":
    case "water": {
      c.beginPath();c.moveTo(0,3);
      for (let i=0;i<w;i+=5) c.lineTo(i,5+3*Math.sin(i*.07+time*9));
      c.lineWidth=4;c.strokeStyle="#eefff8";c.stroke();
      for(let i=0;i<w-15;i+=26) {
        c.fillStyle="#f0fff8c0";
        c.fillRect(i+2,14+(Math.sin(time*7+i)+1)*5,13,2);
      }
      if(kind==="wave") {
        if(p.vx<0){ c.translate(w,0); c.scale(-1,1); }
        c.beginPath();c.moveTo(1,h);c.bezierCurveTo(25,h-12,w*.5,-7,w-1,8);
        c.quadraticCurveTo(w-24,12,w-2,h);c.closePath();
        c.fillStyle="#238fc8";c.strokeStyle="#e3fff3";c.lineWidth=3;c.fill();c.stroke();
      }
      break;
    }
    case "rock":
      c.translate(w*.5,h*.5);c.rotate(time*6);
      shape(c,[-w*.5,-h*.23,-w*.17,-h*.5,w*.34,-h*.39,w*.5,h*.17,w*.09,h*.5,-w*.45,h*.25],"#684b40",color);
      shape(c,[-w*.4,-h*.2,-w*.13,-h*.44,w*.25,-h*.34,-w*.18,0],"#c48a5f");
      break;
    case "bolt": {
      c.beginPath();c.moveTo(w*.5,0);
      for (let i=0;i<=h;i+=32)c.lineTo(w*(.5+Math.sin(time*23+i)*.26),i);
      c.strokeStyle="#5678d9";c.lineWidth=14;c.stroke();
      c.strokeStyle="#ffffff";c.lineWidth=4;c.stroke();break;
    }
    case "seal":
    case "shadow":
      for(let y=20;y<h;y+=64)for(let x=w*.5%80 || 28;x<w;x+=137) {
        ring(c,x,y,14+Math.sin(y+time*6)*2,color,1.4);
        shard(c,x,y,6,color);
      }
      break;
    case "iron":
      for(let i=2;i<w-11;i+=15)shape(c,[i,0,i+10,0,i+10,h-23,i+5,h,i,h-23],"#38334a",color);
      break;
  }
  c.restore();
}

function drawBeacon(c,p,t) {
  if(!p || p.hidden || !p.solid) return;
  const x=p.x+p.w/2, y=(p.pivotY??p.baseY??p.y), top=p.motion==="pivot"?y:p.y;
  const lift=top-34+Math.sin(t*3)*3;
  c.save(); c.lineWidth=2;
  const ray=c.createLinearGradient(0,top-110,0,top);
  ray.addColorStop(0,"#fff6aa00");ray.addColorStop(1,"#ffdd6788");
  shape(c,[x-28,top-110,x+28,top-110,x+12,top,x-12,top],ray);
  flare(c,x,lift,55,"#ffcf58");
  ring(c,x,lift,15+Math.cos(t*3)*2,"#fff3b4");
  shard(c,x,lift,7,"#ffbc50");
  c.strokeStyle="#fff6b8";c.lineWidth=3;
  path(c,[x-10,top-14,x,top-6,x+10,top-14]);c.stroke();c.restore();
}

export function drawGuardianArena(ctx,game,time,view) {
  const {boss,arena}=game.bossController || {};
  if(!boss?.definition?.spec || !arena)return;
  const c=ctx, t=game.settings?.reducedMotion ? 0 : time;
  c.save();
  for(const x of arena.updrafts) {
    const wind=c.createLinearGradient(0,165,0,465);
    wind.addColorStop(0,"#9dedff00");wind.addColorStop(1,"#9dedff58");
    c.fillStyle=wind;c.fillRect(x-58,165,116,300);
    c.strokeStyle="#c5faffbb";c.lineWidth=2.3;
    for(let i=0;i<8;i++) {
      const y=445-(i*39+t*130)%298;
      path(c,[x-13,y,x,y-12,x+13,y]);c.stroke();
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

// The guardian's outline, crest and orbit change with the state machine.
// The three chapter stages fill three petals above the body.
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
  if(b.flash>0 || focus)flare(c,0,0,r*1.5,color);
  if(b.state==="TELL") {
    const progress=1-b.stateTime/b.currentAttack.tellDuration;
    ring(c,0,0,r+8,"#29172fa6",5);
    c.strokeStyle="#ffbb72";c.lineWidth=4;c.beginPath();
    c.arc(0,0,r+8,-Math.PI/2,-Math.PI/2+TAU*progress);c.stroke();
  }
  for (const side of [-1,1]) {
    c.save(); c.scale(side,1);
    c.strokeStyle=color;c.lineWidth=2;
    c.beginPath();c.arc(0,0,r,-.94,.94);c.stroke();
    for(let k=0;k<3;k++) {
      const y=(k-1)*r*.43, x=Math.sqrt(r*r-y*y);
      switch(spec.deck) {
        case "cart":case "bough":
          shape(c,[x-3,y,x+24,y-20,x+15,y-2,x,y+4],"#365442",color);break;
        case "boat":case "log":
          c.beginPath();c.moveTo(x,y+7);c.quadraticCurveTo(x+27,y-1,x+14,y-19);
          c.quadraticCurveTo(x+12,y-5,x,y-3);c.fillStyle="#216d99";c.fill();c.stroke();break;
        case "dune":case "crag":
          shape(c,[x-1,y-5,x+12,y-13,x+20,y-3,x+8,y+5],"#513342",color);break;
        case "lift":case "wheel":
          shape(c,[x,y-6,x+15,y-6,x+15,y+6,x,y+6],"#463844",color);break;
        case "mist":case "seal":
          ring(c,x+8,y,6,color);break;
        case "cloud":case "dawn":
          shape(c,[x-2,y+7,x+25,y-18,x+18,y-1,x+4,y+5],"#fff8d4",color);break;
      }
    }
    c.restore();
  }
  for(let i=-1;i<2;i++)shard(c,i*14,-r-17+Math.abs(i)*4,5,i<=b.phase.index-1?color:"#3a364f");
  if(focus){
    c.lineWidth=4;c.strokeStyle="#fff3ab";
    path(c,[-10,-r-43,0,-r-34,10,-r-43]);c.stroke();
  }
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


// Authored silhouettes are anchored at the same contact plane as the inherited
// arena collider. Idle motion, commitment and the opening are separate poses.
function leviathan(c,t,pose) {
  const {attack,cast,weak,fade}=pose;
  const swing=Math.sin(t*3.4), throat=attack*9-cast*6;
  const headY=-30+swing*3+weak*22+fade*28;
  const headX=9+throat, chin=attack*8+cast*4;
  oval(c,"#14374f77",0,46,56,7);
  for(let i=0;i<3;i++) {
    const u=(t*.9+i*.34)%1;
    c.globalAlpha=(1-u)*.84;
    c.strokeStyle="#b8f3ff";c.lineWidth=1.6;
    c.beginPath();c.ellipse(0,42,23+u*46,4+u*9,0,0,TAU);c.stroke();
  }
  c.globalAlpha=1-fade;
  // The lifted tail and crest sit behind the neck.
  c.save();c.translate(-43,32);c.rotate(swing*.23-.2);
  shape(c,[6,1,-21,-5,-29,-32,-6,-18,3,-38,15,-19],"#28798b","#142838");
  line(c,"#64e3db",2,1,0,-20,-18);line(c,"#7bd8ec",2,2,-2,4,-24);
  c.restore();
  c.lineCap="round";
  const out=band(c,-36,-38,29,38,"#43e0d4","#195579","#112444");
  const skin=band(c,-5,-46,7,38,"#bef8db","#47b9b4","#1c6985");
  const ribbons=[["#122337",39,0],[out,34,0],[skin,23,1],["#e6e59e",9,5]];
  for(const [paint,width,offset] of ribbons){
    c.beginPath();
    c.moveTo(-42,31+offset);
    c.bezierCurveTo(-14,51+offset,45,37+offset,19,16+offset);
    c.bezierCurveTo(-8,-1+offset,-36+swing*5,headY+6+offset,headX,headY+offset);
    c.lineWidth=width;c.strokeStyle=paint;c.stroke();
  }
  c.lineCap="butt";c.lineWidth=1.5;
  for(let j=0;j<6;j++){
    const y=j*5+headY+12, x=-25+j*3+swing*2;
    shape(c,[x,y,x-10,y-6,x-6,y+5],"#488dae","#a2f4df");
    line(c,"#246e81",1.5,x+5,y+3,x+12,y+1,x+16,y-1);
    line(c,"#defff5",1,x+6,y+4,x+11,y+3);
  }
  c.save();c.translate(headX,headY);c.rotate(swing*.06+weak*.27-cast*.16);
  // A fan of swept-back fins flares on the windup.
  for(let i=0;i<3;i++){
    c.save();c.rotate(-.32*i+cast*.11);
    shape(c,[-8,5,-38-cast*6,-27,-18,-21,-4,-11],"#23607d","#132b40");
    line(c,"#95f3f2",2,-14,0,-32,-22);
    c.restore();
  }
  shape(c,[-6,-11,-18,-31,2,-17,10,-29,15,-14],"#edcd7d","#503b35");
  shape(c,[-16,2,4,5,31,2,26,13+chin,6,16+chin,-11,12],"#2f3445","#152b44");
  shape(c,[-9,10,25,10+chin,32,6+chin,22,17+chin,1,19+chin,-11,15],"#f5d987","#1b3548");
  shape(c,[-20,1,-13,-15,5,-20,17,-11,34,-9,35,1,27,6,9,4,-8,8],skin,"#172d3e");
  shape(c,[-8,-10,5,-18,16,-10,29,-8,14,-6],"#8eedce");
  for(const x of [11,23])shape(c,[x,4,x+3,11+chin*.3,x+6,4],"#fffadd");
  oval(c,"#123146",29,-4,2.7,1.5);
  shape(c,[-7,-12,13,-9,5,-3,-2,-5],"#fff193","#152e46");
  oval(c,"#102c44",6,-8,1.7,3.7);
  line(c,"#eaf8ce",1.8,-7,-14,11,-11);
  if(cast || attack)flare(c,28,7,18+chin,"#a7f7ff");
  c.restore();
}

function colossus(c,t,{cast,attack,weak,fade}) {
  const ice="#c4f9ff", seam="#102739", rise=weak*9+fade*22;
  const rock=band(c,-40,-32,36,41,"#dbeaf4","#7593ac","#26384e");
  function stone(x,y,s) {
    c.save();c.translate(x,y);c.scale(s,s);
    c.lineWidth=1.8;
    shape(c,[-15,-2,-8,-14,8,-15,16,-8,12,10,3,15,-12,9],rock,seam);
    shape(c,[-15,-2,-8,-14,8,-15,5,-11,-6,-9],"#c6dae4");
    shape(c,[5,-10,15,-8,11,10,3,13,-4,4],"#364d65");
    line(c,"#80cbe8",1.4,-12,-1,-4,4,3,-3,4,4);c.restore();
  }
  oval(c,"#10243766",0,46,56,7);
  for (const side of [-1,1]){
    const step=side*Math.sin(t*6.1)*3;
    stone(side*15,32+step,1.08);
    stone(side*16,41+step*.56,.78);
  }
  c.translate(0,rise+Math.sin(t*2)*2);
  shape(c,[-34,-18,-20,-32,16,-36,32,-16,22,20,0,32,-23,21],rock,seam);
  for(let i=-2;i<=2;i++){
    const x=i*13;
    shape(c,[x-14,-20,x-6,-51+Math.abs(i)*7,x+13,-16],"#486782",seam);
    shape(c,[x-10,-29,x-6,-51+Math.abs(i)*7,x+4,-34,x-2,-37],ice);
  }
  for(const side of [-1,1]) {
    c.save();c.scale(side,1);
    stone(31,-17,1.17);
    const fistHeight=18+side*Math.sin(t*3)*4-cast*33+attack*14+weak*4;
    stone(41,fistHeight*.45,.81);
    stone(40+attack*9,fistHeight,1.22);
    for(let j=0;j<3;j++)stone(32+7*j+attack*9,fistHeight+9,.34);
    c.restore();
  }
  stone(2,-29,1.12);
  shape(c,[-10,-31,17,-33,8,-23,-4,-26],"#132438");
  line(c,ice,3,-6,-29,3,-28);line(c,ice,3,8,-28,13,-30);
  shape(c,[-18,-6,2,-13,22,-6,5,22],"#1e354e","#c0dfef");
  shard(c,3,2,8,"#5bdfff");
  star(c,1,-1,4+cast*4,ice);
  flare(c,3,1,17+attack*13,"#72ecff");
}

function centurion(c,t,{cast,attack,weak,fade}){
  const gold="#ffd786", trim="#432c30", iron="#263746";
  const brass=band(c,-26,-29,32,13,"#ffe9a2","#ad6b32","#ffe4a4","#725136");
  oval(c,"#30233177",0,43,50,7);
  c.lineWidth=2;
  const stride=Math.sin(t*6)*(4+attack*8);
  for(const side of [-1,1]){
    c.save();c.translate(side*(13+stride),0);
    shape(c,[-8,12,8,14,8,36,15,41,13,46,-10,46],iron,trim);
    shape(c,[-9,19,7,19,6,34,-8,31],brass,gold);
    c.restore();
  }
  c.translate(0,weak*9+fade*22);
  shape(c,[-9,-26,-34,-22,-45-stride,21,-26,14,-24,28,-2,21],"#9f2b33",trim);
  shape(c,[-23,-16,-11,-27,17,-24,26,-12,17,21,-17,24],iron,trim);
  for(let i=0;i<4;i++)shape(c,[-19,-16+i*8,20,-18+i*8,19,-10+i*8,0,-5+i*8,-19,-10+i*8],brass,trim);
  c.save();c.translate(2,-30);c.rotate(weak*.3-cast*.12);
  shape(c,[-24,7,-39,-7,-31,-24,-10,-35,10,-30,8,-20,-14,-18],"#9e2e36",trim);
  for(let i=0;i<6;i++)line(c,"#ff845f",1.8,-32+i*7,-16-i*2,-23+i*5,-10-i*2);
  shape(c,[-17,-2,-9,-18,7,-19,17,-8,17,10,9,16,-13,13],iron,trim);
  shape(c,[-18,10,-18,-8,-10,-18,7,-20,20,-7,18,0,-6,-3,-11,10],brass,trim);
  line(c,gold,3,-15,-5,20,-6);line(c,gold,2,11,-4,11,6);
  oval(c,"#ffed98",4,1,3,1.5);c.restore();
  c.translate(22+attack*9,-1-cast*5);
  shape(c,[-20,-19,-1,-27,21,-18,20,15,0,30,-18,16],"#9d3237",trim);
  shape(c,[-15,-15,0,-21,16,-15,16,11,0,24,-15,12],"#762736",gold);
  ring(c,0,0,10,gold,2);shard(c,0,0,6,brass);
}

function heraldry(c,b,t,pose) {
  const deck=b.definition.spec.deck, color=b.definition.spec.color;
  for(const side of [-1,1]) {
    c.save();c.scale(side,1);
    c.translate(13,0);
    const sweep=pose.cast*14+pose.attack*9+Math.sin(t*3)*5;
    c.lineWidth=2;
    if (deck==="bough" || deck==="cart"){
      c.strokeStyle="#492e25";c.lineWidth=7;
      path(c,[0,1,23,-31,26,-56,42,-73]);c.stroke();
      line(c,color,2,2,1,24,-31,27,-56,43,-73);
      for(let i=0;i<4;i++){
        const y=-24-i*10;
        line(c,"#533729",4,24,y,45+i*3,y-17);
        oval(c,deck==="bough"?"#6d9d46":"#a0ab3d",47+i*3,y-18,12,5,-.56);
        line(c,color,1,41+i*3,y-15,53+i*3,y-22);
      }
    } else if (deck==="dawn" || deck==="cloud") {
      for(let i=0;i<7;i++){
        const y=-66+sweep+i*15;
        shape(c,[0,1,18,-23,85-i*5,y,64-i*6,y+14,20,22],
          i%2?"#626b9b":"#a1b6d9",color);
      }
    } else if(deck==="mist" || deck==="log") {
      for(let i=0;i<4;i++){
        const y=-32+i*18;
        c.beginPath();c.moveTo(4,y);c.bezierCurveTo(28,y-16,62,y+sweep,78,y-26);
        c.quadraticCurveTo(52,y+16,8,y+11);c.fillStyle=color+"80";c.fill();
      }
    } else if(deck==="seal" || deck==="wheel") {
      for(let i=0;i<4;i++){
        const phi=-1.15+i*.77+Math.sin(t)*.15;
        const x=Math.cos(phi)*63-12,y=Math.sin(phi)*63;
        c.save();c.translate(x,y);c.rotate(phi);
        shape(c,[-10,-15,10,-15,10,15,-10,15],"#302a47",color);
        shard(c,0,0,5,color);c.restore();
      }
    }
    c.restore();
  }
}

export function drawGuardianBody(c,b,time,point) {
  const spec=b.definition?.spec;
  if(!spec)return false;
  const pose={
    cast:b.state==="TELL"?clamp(1-b.stateTime/b.currentAttack.tellDuration,0,1):0,
    attack:b.state==="ATTACK"?Math.sin(Math.PI*clamp(b.currentAttack.elapsed/b.currentAttack.activeDuration,0,1)):0,
    weak:b.state==="VULNERABLE"?1:0,
    fade:b.state==="DEFEATED"?clamp(1-b.stateTime/1.5,0,1):0,
  };
  const body={boat:leviathan,crag:colossus,lift:centurion}[spec.deck];
  c.save();c.translate(point.x+b.w/2,point.y+b.h/2);c.scale(b.facing||1,1);
  c.lineJoin="round";c.globalAlpha=1-pose.fade;
  if(body)body(c,time,pose);
  else heraldry(c,b,time,pose);
  c.restore();
  return Boolean(body);
}
