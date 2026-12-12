import { trialBody } from "../world/trial-hazards.js";
import { atlas } from "../assets/painted.js";

const TAU = Math.PI * 2;

function dot(ctx, x, y, radius, fill) {
  ctx.beginPath(); ctx.arc(x,y,radius,0,TAU); ctx.fillStyle=fill; ctx.fill();
}
function facet(ctx, fill, ...xy) {
  ctx.beginPath(); ctx.moveTo(xy[0],xy[1]);
  for(let i=2;i<xy.length;i+=2)ctx.lineTo(xy[i],xy[i+1]);
  ctx.closePath(); ctx.fillStyle=fill; ctx.fill();
}

// A recessed brass track marks the entire danger lane even during recovery.
// The amber fuse fills before contact starts. Path beads show clearance, and
// the three rain targets extinguish individually as each stone lands.
function warningTrack(ctx,h) {
  const floor=h.y+h.h, bright="#ffe29b";
  ctx.fillStyle="#38232b"; ctx.fillRect(h.x,floor-5,h.w,6);
  ctx.fillStyle=h.active?"#ff6542":h.warning?"#c47326":"#907457";
  ctx.fillRect(h.x+1,floor-4,h.w-2,3);
  if(h.warning){
    const width=h.w*h.charge;
    ctx.fillStyle=bright; ctx.fillRect(h.reverse?h.x+h.w-width:h.x,floor-4,width,3);
  }
  for(const x of [h.x+4,h.x+h.w-4]){
    facet(ctx,"#372432",x-5,floor,x,floor-12,x+5,floor);
    dot(ctx,x,floor-5,2,h.active?"#ff7252":h.warning?bright:"#bc996d");
  }
  if(!h.warning&&!h.active)return;
  if(h.type==="emberRain"){
    for(let i=0;i<3;i++){
      if(h.active&&i<Math.floor(h.progress*3))continue;
      const b=trialBody(h,i/3), x=b.x+b.w/2;
      for(let j=0;j<4;j++)dot(ctx,x,b.y+30+j*30,2,"#ffe29bbe");
      facet(ctx,bright,x-6,floor-16,x+6,floor-16,x,floor-7);
      for(let j=0;j<=i;j++)dot(ctx,x+6*(j-i/2),b.y+12,2.5,bright);
    }
  } else if(h.warning){
    const first=trialBody(h,0);
    if(h.type==="skyRibbon"||h.type==="riftPulse"||h.type==="thornBloom"){
      const b=trialBody(h,.5);
      ctx.fillStyle="#ffbd4933";ctx.fillRect(b.x,b.y,b.w,b.h);
      ctx.strokeStyle=bright;ctx.lineWidth=1.5;ctx.setLineDash([5,5]);
      ctx.strokeRect(b.x,b.y,b.w,b.h);ctx.setLineDash([]);
    } else {
      const steps=h.type==="stoneWheel"?9:15;
      for(let i=0;i<=steps;i++){
        const b=trialBody(h,i/steps*(h.type==="stoneWheel"?.5:1));
        dot(ctx,b.x+b.w/2,b.y+b.h/2,2.4,bright);
      }
      const x=first.x+first.w/2,y=first.y+first.h/2,d=h.reverse?-1:1;
      facet(ctx,"#b45122",x-d*8,y-10,x+d*12,y,x-d*8,y+10);
      facet(ctx,bright,x-d*5,y-6,x+d*7,y,x-d*5,y+6);
    }
  }
}

// Trail sprites carry the hot core's center and diameter. Anchor these to
// the circular collision volume and let only the faint trail extend outside.
const frames = {
  tideRoll:   [10,321,295,263],
  sunDisc:    [328,304,289,286],
  thornBloom: [626,379,310,141],
  skyRibbon:  [943,382,306,139],
  emberRain:  [87,622,139,288,156,848,98],
  riftPulse:  [398,611,146,299],
  stoneWheel: [638,625,286,285],
  sandArc:    [967,614,256,291,1047,830,128],
};

export function drawTrialHazard(ctx,h,time) {
  ctx.save();
  warningTrack(ctx,h);
  if(!h.active||!h.body){ctx.restore();return;}
  const {x,y,w,h:height,round}=h.body, type=h.type;
  const image=atlas('terrain-2'),r=frames[type],d=h.reverse?-1:1;
  ctx.translate(x+w/2,y+height/2);
  if(!image){
    // A failed atlas request must leave the active danger area readable.
    if(round)dot(ctx,0,0,w/2,"#f85637");
    else{ctx.fillStyle="#f85637";ctx.fillRect(-w/2,-height/2,w,height);}
  }else if(type==="emberRain"||type==="sandArc"){
    if(type==="sandArc")ctx.rotate(Math.atan2(520*(2*h.progress-1),d*(h.w-w))-Math.PI/2);
    const scale=w/r[6];
    ctx.drawImage(image,r[0],r[1],r[2],r[3],
      (r[0]-r[4])*scale,(r[1]-r[5])*scale,r[2]*scale,r[3]*scale);
  }else{
    if(type==="stoneWheel")ctx.rotate((x-h.x)/(w/2));
    else if(type==="sunDisc")ctx.rotate(time*5*d);
    else if(type==="tideRoll")ctx.scale(d,1);
    else if(type==="skyRibbon"||type==="riftPulse"){
      // Keep the contact envelope legible between curls of painted light.
      const blue=type==="skyRibbon";
      ctx.fillStyle=blue?"#0449ab83":"#67097894";
      ctx.fillRect(-w/2,-height/2,w,height);
      ctx.strokeStyle=blue?"#b2efff":"#f9baff";ctx.lineWidth=1.3;
      ctx.strokeRect(-w/2,-height/2,w,height);
      ctx.globalAlpha=.9+.1*Math.sin(time*8);
    }
    ctx.drawImage(image,r[0],r[1],r[2],r[3],-w/2,-height/2,w,height);
  }
  ctx.restore();
}
