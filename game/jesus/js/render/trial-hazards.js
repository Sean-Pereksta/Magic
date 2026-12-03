import { trialBody } from "../world/trial-hazards.js";

const TAU = Math.PI * 2;
const colors = {
  tideRoll: ["#11608b", "#43d5db", "#e7fffb"],
  sunDisc: ["#a64622", "#ffae29", "#fff7b2"],
  thornBloom: ["#562344", "#b33e60", "#ffc68c"],
  skyRibbon: ["#453c9b", "#82c4ff", "#f2ffff"],
  emberRain: ["#9f271a", "#ff7631", "#fff4a1"],
  riftPulse: ["#632287", "#e657e4", "#ffe9fa"],
  stoneWheel: ["#423538", "#a37d5f", "#ffda8d"],
  sandArc: ["#985731", "#edba65", "#fff5cf"],
};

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

function wheel(ctx,type,r,angle,dark,mid,light) {
  ctx.rotate(angle);
  dot(ctx,0,0,r,"#362235");dot(ctx,0,0,r-2,dark);
  const spokes=type==="stoneWheel"?8:12;
  for(let i=0;i<spokes;i++){
    ctx.rotate(TAU/spokes);
    if(type==="stoneWheel"){
      facet(ctx,mid,-7,-r+4,7,-r+4,4,-9,-4,-9);
      facet(ctx,light,-7,-r+4,6,-r+4,-4,-r+7);
    }else facet(ctx,mid,-3,-7,0,-r,4,-9);
  }
  dot(ctx,0,0,r*.47,mid);dot(ctx,0,0,r*.31,type==="stoneWheel"?dark:light);
  dot(ctx,-2,-2,2,light);
}

export function drawTrialHazard(ctx,h,time) {
  ctx.save();
  warningTrack(ctx,h);
  if(!h.active||!h.body){ctx.restore();return;}
  const {x,y,w,h:height}=h.body,[dark,mid,light]=colors[h.type];
  const d=h.reverse?-1:1;
  ctx.translate(x,y);
  if(h.type==="stoneWheel"||h.type==="sunDisc"){
    ctx.translate(w/2,height/2);
    const spin=h.type==="stoneWheel"?(h.body.x-h.x)/(w/2):time*5*d;
    wheel(ctx,h.type,w/2,spin,dark,mid,light);
  }else if(h.type==="thornBloom"){
    const count=Math.max(2,Math.ceil(w/17)),step=w/count;
    ctx.fillStyle=dark;ctx.fillRect(0,height*.68,w,height*.32);
    for(let i=0;i<count;i++){
      const a=i*step,tip=a+step*.67,top=i%2?0:height*.12;
      facet(ctx,dark,a,height,tip,top,a+step,height);
      facet(ctx,mid,a+2,height,tip,top,a+step*.6,height*.83);
      facet(ctx,light,a+step*.43,height*.45,tip,top,tip,height*.36);
    }
  }else if(h.type==="tideRoll"){
    if(d<0){ctx.translate(w,0);ctx.scale(-1,1);}
    ctx.scale(w/44,height/44);
    ctx.beginPath();ctx.moveTo(0,44);ctx.bezierCurveTo(16,32,6,-10,39,4);
    ctx.quadraticCurveTo(22,20,44,44);ctx.closePath();ctx.fillStyle=dark;ctx.fill();
    facet(ctx,mid,2,42,16,17,23,10,21,24,40,42);
    for(let i=0;i<8;i++)dot(ctx,14+i*3,5+(i-5)**2*.53,3,light);
    for(let i=0;i<6;i++)dot(ctx,6+i*6,39+Math.sin(time*12+i)*2,2,light);
  }else if(h.type==="skyRibbon"||h.type==="riftPulse"){
    if(h.type==="riftPulse"){ctx.translate(0,height);ctx.rotate(-Math.PI/2);}
    const length=h.type==="riftPulse"?height:w,thickness=h.type==="riftPulse"?w:height;
    ctx.fillStyle=dark;ctx.fillRect(0,0,length,thickness);
    ctx.fillStyle=mid;ctx.fillRect(1,2,length-2,thickness-4);
    for(let i=0;i<16;i++){
      const u=length*i/16,v=length*(i+1)/16;
      const a=thickness*(.5+.2*Math.sin(time*13+i)),b=thickness*(.5+.2*Math.sin(time*13+i+1));
      facet(ctx,light,u,a-2,v,b-2,v,b+2,u,a+2);
    }
  }else{
    ctx.translate(w/2,height/2);
    if(h.type==="sandArc")ctx.rotate(Math.atan2(520*(2*h.progress-1),d*(h.w-w))-Math.PI/2);
    for(let i=-1;i<=1;i++){
      const tip=-22-6*Math.cos(time*17+i);
      facet(ctx,mid,i*7-5,0,i*12,tip,i*7+6,0);
      dot(ctx,i*12,tip-6,1.7,light);
    }
    dot(ctx,0,0,w/2,dark);dot(ctx,0,1,w*.39,mid);dot(ctx,-2,3,w*.23,light);
  }
  ctx.restore();
}
