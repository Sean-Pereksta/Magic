/* Barricades use the same rectangle as movement, the same top as climbing,
   and the same access flags as the siege orders. Cache the masonry only. */
(() => {
 'use strict';
 const art=window.ATSProvinceArt,cache=new Map();
 const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));
 const hash=o=>Math.abs((o.x|0)*17+(o.y|0)*29);
 const pt=(u,v,z=0)=>[(u-v)*.8,(u+v)*.42-z];
 function poly(c,points,ink){
  c.fillStyle=ink;c.beginPath();c.moveTo(...points[0]);for(let i=1;i<points.length;i++)c.lineTo(...points[i]);
  c.closePath();c.fill();
 }
 function line(c,x,y,x2,y2,ink,w=1){
  c.strokeStyle=ink;c.lineWidth=w;c.beginPath();c.moveTo(x,y);c.lineTo(x2,y2);c.stroke();
 }
 function rect(c,x,y,w,h,ink){c.fillStyle=ink;c.fillRect(x,y,w,h)}
 function circle(c,x,y,r,ink){c.beginPath();c.arc(x,y,r,0,Math.PI*2);c.fillStyle=ink;c.fill()}
 function lid(c,x,y,z,w,d,h,a,b,t){
  const end=x+w,endY=y+d,top=z+h;
  poly(c,[pt(x,endY,z),pt(end,endY,z),pt(end,endY,top),pt(x,endY,top)],a);
  poly(c,[pt(end,endY,z),pt(end,y,z),pt(end,y,top),pt(end,endY,top)],b);
  poly(c,[pt(x,y,top),pt(end,y,top),pt(end,endY,top),pt(x,endY,top)],t);
 }
 function beam(c,x,y,z,w,d,h,metal){
  const colors=metal?['#6a6459','#373735','#ceba90']:['#aa9270','#665441','#e2d1aa'];
  lid(c,x,y,z,w,d,h,...colors);
 }
 function face(c,start,end,height,material,len,shade,accent,weak,badge){
  const tile=art.sprite(material,251);
  const [x,y]=start;
  c.save();c.transform((end[0]-x)/len,(end[1]-y)/len,0,1,x,y);
  rect(c,0,-height,len+.4,height,'#817363');
  const n=Math.ceil(len/83),piece=len/n;
  const cut=material==='cement'?tile.width*.326:tile.width;
  for(let j=0;j<n;j++){
   const dx=j*piece;
   c.drawImage(tile,0,1,cut,tile.height-2,dx,-height,piece+.36,height);
   rect(c,dx,-height,1.4,height,'#241c18ad');
   rect(c,dx+1.4,-height,.76,height,'#fae2b77f');
   if(piece>=39&&material!=='logs'){
    rect(c,dx+piece*.25,-height*.789,piece*.51,6,'#756046');
    rect(c,dx+piece*.25,-height*.79,piece*.51,4.42,'#231d19');
    rect(c,dx+piece*.27,-height*.698,piece*.46,.91,'#ecd49688');
    for(let i=0;i<3;i++)rect(c,dx+piece*(.36+i*.12),-height*.798,.96,4,'#867755');
   }
  }
  const shadow=c.createLinearGradient(0,-height,0,0);
  shadow.addColorStop(0,'#1d1916a5');shadow.addColorStop(.235,'#16191204');shadow.addColorStop(.69,'#46332311');shadow.addColorStop(1,'#182313ad');
  rect(c,0,-height,len,height,shadow);
  if(shade)rect(c,0,-height,len,height,shade);
  if(weak){
   const cx=len*.5;
   poly(c,[[cx-12,-height*.78],[cx+11,-height*.66],[cx+9,-height*.22],[cx-4,-height*.08],[cx-13,-height*.42]],'#291b14cc');
   for(let j=0;j<4;j++){
    const y=-height*.69+j*(height*.16);
    line(c,cx-14,y,cx+13,y+(j%2?3:-1),'#382315',6);
    line(c,cx-13,y-.4,cx+13,y+(j%2?3:-1),'#b27034',4.1);
    line(c,cx-13,y-2.2,cx+13,y+(j%2?1:-3),'#ffcd7c',.99);
    for(const q of [-10,10])circle(c,cx+q,y+.27,1.18,'#39231a');
   }
   line(c,cx-15,-9,cx+14,-height*.84,'#392417',5);
   line(c,cx-15,-9,cx+14,-height*.84,'#de9342',3.6);
  }else if(badge){
   const k=clamp(Math.min(len*.63,height*.52),11,26);
   c.save();c.translate(len*.48,-height+.8);
   poly(c,[[-k*.46,0],[k*.46,0],[k*.46,k*1.28],[.55,k*1.6],[-k*.46,k*1.31]],'#5a1810');
   poly(c,[[-k*.41,0],[k*.385,0],[k*.39,k*1.19],[0,k*1.47],[-k*.416,k*1.222]],accent);
   rect(c,-k*.46,0,k*.92,1.5,'#dfa657');
   for(const s of [-1,1])line(c,0,k*.79,k*.261*s,k*.536,'#f6daa2',k*.096);
   poly(c,[[0,k*.99],[2,k*.874],[0,k*.755],[-2,k*.874]],'#ffdfa3');
   c.restore();
  }
  c.restore();
 }
 function access(c,o,w,d,h,lane){
  // The ladder rails and lianas are different visual signals for physical
  // approach types. Leave the centre of the parapet clear for a mantle.
  const x=-d*.37,y=d*.21,wood=o.accessKind==='scaffolding';
  if(wood){
   // Cast onto the concrete, including the two hooks over the rim.
   for(const s of [-1,1]){
    line(c,x+9*s+2,y+4.5*s,x+8*s+2,y-h+4*s,'#20170e85',4.6);
    line(c,x+8*s-1,y-h+4*s-3,x+8*s+4,y-h+4*s-6,'#342523',4.2);
    line(c,x+8*s-1,y-h+4*s-4,x+8*s+4,y-h+4*s-7,'#deb473',2.1);
    line(c,x+9*s,y+4.5*s,x+8*s,-h-5+y+4*s,'#271c12',4.1);
    line(c,x+9*s-.4,y+4.5*s,x+8*s-.4,-h-5+y+4*s,'#bd7e3a',2.46);
    line(c,x+9*s-.9,y+4*s,x+8*s-.9,-h-5+y+4*s,'#f7c579',.91);
   }
   for(let j=3;j<h+3;j+=7){
    const r=8.9-j/h;
    line(c,x-r,y-j-4.2,x+r,y-j+4.2,'#322317',3.7);
    line(c,x-r,y-j-4.7,x+r,y-j+3.7,'#c68035',2.4);
    line(c,x-r,y-j-5.4,x+r,y-j+3,'#f8ca80',.91);
    for(const s of [-1,1])circle(c,x+s*r,y-j+4.12*s-.21,.75,'#2c251c');
   }
  }else{
   // Uneven runners threaded over the cap. One heavy root on each side
   // gives an actual route to the summit between the hanging leaves.
   const seed=hash(o)+lane*59;
   for(let j=0;j<4;j++){
    const tx=x+[-8.7,-3.1,3.6,8.4][j],ty=y-h-3+(tx-x)*.5;
    const thick=j===0||j===3,phase=Math.sin(seed+1.27*j)*3.37;
    const tip=thick?y+(tx-x)*.46:ty+h*(.56+.23*Math.sin(seed+j));
    const path=(dx,dy)=>{
     c.beginPath();c.moveTo(tx+3+dx,ty-3+dy);
     c.quadraticCurveTo(tx-2.7+dx,ty-2+dy,tx+dx,ty+6+dy);
     c.bezierCurveTo(tx+phase*2+dx,ty+.31*h+dy,tx-phase+dx,tip-12+dy,tx+dx,tip+dy);
    };
    path(1.7,1.4);c.strokeStyle='#18210dd4';c.lineWidth=thick?4.1:2.5;c.stroke();
    path(0,0);c.strokeStyle=thick?'#463311':'#203b15';c.lineWidth=thick?3.5:2.4;c.stroke();
    path(-.51,-.43);c.strokeStyle=thick?'#b38243':'#81a038';c.lineWidth=thick?1.34:.84;c.stroke();
    for(let i=0;ty+i*6.4<tip;i++){
     const t=ty+i*6.4,dir=(i+j)%2?1:-1;
     const l=3.2+2.8*Math.sin(1.96*i+phase),u=tx+phase*Math.sin((t-ty)*.134)*.52;
     const v=t+Math.sin(i*1.21+j)*2,edge=u+dir*(l+2.4);
     c.beginPath();c.moveTo(u,v);c.quadraticCurveTo(edge,v-3,edge,v+l);
     c.quadraticCurveTo(u,v+l+1,u,v);c.fillStyle=i%3===1?'#243e16':dir<0?'#497123':'#6c8624';c.fill();
     line(c,u,v,edge-dir,v+l-1,i%3?'#c2be47':'#819630',.65);
    }
   }
  }
 }
 // Project texture and bevels in the same wall coordinates as the handholds.
 // These details are baked into the existing masonry cache.
 function walkway(c,o,w,d,h,style){
  if(w<8||d<=6)return;
  const wood=style==='logs',u=w/2,v=d/2,seed=(hash(o)%3)+1;
  c.save();c.transform(.8,.42,-.8,.42,...pt(-u,-v,h+.65));
  const material=art.sprite(style,192),top=c.createLinearGradient(0,1,0,d);
  if(material){
   c.save();c.globalAlpha=wood?.79:.56;
   c.drawImage(material,0,material.height*.48,material.width,material.height*.23,0,1,w,d-2);
   c.restore();
  }
  top.addColorStop(0,'#0f1610df');top.addColorStop(.36,'#24190518');
  top.addColorStop(.79,'#f9dfa632');top.addColorStop(1,'#302010cf');
  rect(c,0,1,w,d-2,top);
  for(let i=0;i<w*.84;i++){
   const x=(i*12.471+seed*7.935)%w,y=2+(i*i*.321+i*.724+seed*.95)%(d-4);
   rect(c,x,y,1+(i%3)*.27,i%4===0?1.2:.57,i%3===0?'#fce3a86a':'#27201558');
  }
  if(!wood&&w>33&&d>14){
   // Set a grated drain into the far edge. Keep the central path clear.
   rect(c,.1,4,w,1.7,'#312f2cae');rect(c,.2,5.65,w,.6,'#fae5ba86');
   for(let i=1.2;i<w-1;i+=4)rect(c,i,4,.62,1.6,'#c5b18a9c');
   for(let i=14;i<w-5;i+=28){
    rect(c,i-2.5,d-8,4.5,2.8,'#35352eb3');
    rect(c,i-2.1,d-7.5,3.5,1.8,'#c3b0888c');
    circle(c,i-.5,d-6.6,.62,'#221f18');
   }
  }
  c.restore();
  const a=pt(-u,v,h-.7),b=pt(u,v,h-.7);
  line(c,...a,...b,wood?'#cc8956':'#d7b67c',1.22);
  line(c,...pt(-u,v,h-4.6),...pt(u,v,h-4.6),'#231e1a',1.7);
 }
 function masonry(c,o,w,d,h,style){
  const u=w/2,v=d/2,wood=style==='logs';
  const a=pt(-u,v),b=pt(u,v),e=pt(u,-v);
  const accent=o.cityCurtain||o.cityRampart?'#ae3521':'#982c1d';
  poly(c,[pt(-u,-v),pt(u,-v),pt(u+h*.42,-v),pt(u+h*.51,v+4),pt(-u+h*.24,v+5),pt(-u,v)],'#0e130f42');
  face(c,a,b,h,style,w,'#331c0f17',accent,o.breachPoint,!o.breachPoint&&!o.climbAccess&&hash(o)%5===0);
  face(c,b,e,h,style,d,'#0c131b61',accent,false,false);
  beam(c,-u-.27,-v-.19,h-5,w+.55,d+.38,5,!wood);
  lid(c,-u,-v+2,h,w,d-4,.6,'#9c8466','#473e34',wood?'#67432c':'#766d5e');
  walkway(c,o,w,d,h,style);
  const n=Math.max(1,Math.round(w/14));
  for(let i=0;i<n;i++){
   const x=-u+i*w/n;
   line(c,...pt(x,-v+2,h+.6),...pt(x,v-2,h+.6),'#473f3680',.84);
   if(!wood&&i%2===0)line(c,...pt(x+1,-v+2,h+.6),...pt(x+1,v-2,h+.6),'#ddd3ae88',.66);
  }
  beam(c,-u-.34,-v-.35,h,w+.66,4,3.19,!wood);
  if(!wood){
   line(c,...pt(-u,-v+3.75,h+3.4),...pt(u,-v+3.75,h+3.4),'#fee3a9b0',.84);
   for(let x=-u+3;x<u-2;x+=16){
    line(c,...pt(x,-v,h+3.5),...pt(x,-v+4,h+3.5),'#3a3023af',.99);
   }
  }
  const lanes=o.climbAccess?(window.ATSClimbMotion?.handholdLanes?.(o)||[0]):[];
  // Split the curb at every designated entry. Do not leave a cap through
  // an arriving climber just because the panel pitch misses that centre.
  let spans=[[-u,u]];
  for(const lane of lanes){
   const lo=lane-12,hi=lane+12;
   spans=spans.flatMap(([a,b])=>b<=lo||a>=hi?[[a,b]]:[[a,lo],[hi,b]].filter(([x,y])=>y-x>1.5));
  }
  for(const [x0,x1] of spans){
   const pieces=Math.max(1,Math.round((x1-x0)/21)),len=(x1-x0)/pieces;
   for(let i=0;i<pieces;i++){
    const x=x0+i*len;
    beam(c,x-.35,v-4,h,len+.68,4,4.12,!wood);
    if(!wood&&len>4){
     const run=len*.72;
     beam(c,x+1.34,v-4.56,h+3.89,run,4.91,2.76,false);
     line(c,...pt(x+.4,v+.01,h+1.24),...pt(x+len-.6,v+.01,h+1.24),'#322a20',1.16);
     line(c,...pt(x+1.44,v+.42,h+6.68),...pt(x+run+.86,v+.42,h+6.68),'#ffe3ae',.87);
     for(const at of [x+2.64,x+run-.2]){
      const [px,py]=pt(at,v-1.85,h+6.82);
      circle(c,px,py,.92,'#453c31');circle(c,px-.17,py-.41,.46,'#fae4b5');
     }
    }
   }
  }
  if(!wood&&w>=32){
   const pieces=Math.max(1,Math.round(w/68));
   for(let i=0;i<pieces;i++){
    const x=-u+i*w/pieces;
    beam(c,x,v-1,0,5,4,h+2,false);
    beam(c,x-1,v-2,0,8,7,6.5,true);
    beam(c,x-.61,v-1,h-4,6.2,5.9,8,true);
    line(c,...pt(x+.46,v+3.15,6),...pt(x+.46,v+3.15,h-4),'#e9cc9582',.72);
    line(c,...pt(x+4.33,v+3.15,6),...pt(x+4.33,v+3.15,h-4),'#57392696',.96);
    for(const z of [4.6,h*.33,h*.68,h-1.52]){
     const [u,j]=pt(x+2.37,v+3.22,z);
     circle(c,u,j,1.17,'#43392e');circle(c,u-.22,j-.39,.65,'#cdb180');
    }
    if(hash(o)%3===0){
     const [px,py]=pt(x+3,v+5,h-7);
     rect(c,px-1.7,py-1.5,3.4,3.5,'#271c12');rect(c,px-1.3,py-.87,2.6,1.66,'#ffca68');
    }
   }
  }
  if(o.climbAccess){
   for(const lane of lanes){
    c.save();c.translate(.8*lane,.42*lane);access(c,o,w,d,h,lane);c.restore();
   }
  }
 }
 function wall(r,c,o){
  if(!o||o.dead||o.hp<=0||!art?.source('bulwark')||o.team==='ape'||o.faction==='ape'||o.settlementWall||o.settlementId)return false;
  if(!o.climbAccess&&!o.defenseRing&&o.barricade&&!o.timberStack&&!o.cityCurtain&&art.source('sentries')){
   const span=Math.max(o.w||62,o.h||18);
   c.save();if(o.w>o.h)c.scale(-1,1);
   art.draw(c,'barrier',0,0,span*1.09,span*.727,.722);
   c.restore();r.drawArtworkDamage?.(c,o,span,span*.63);return true;
  }
  const w=Math.max(o.w||40,o.h||16),d=Math.min(o.w||40,o.h||16),height=clamp(o.walkHeight||o.visualHeight||o.height||37,18,141);
  const style=o.timberStack||!o.cityCurtain&&o.wallTier===1?'logs':o.defenseRing===2?'armorPlate':'cement';
  const key=[w,d,height,style,hash(o)%3,hash(o)%5===0,o.accessKind,o.breachPoint,o.cityCurtain].join('/');
  let im=cache.get(key);
  if(!im){
   const x=Math.ceil((w+d)*.42+14),y=Math.ceil(height+(w+d)*.21+16),h=Math.ceil(y+(w+d+height*.7)*.22+9);
   const buf=document.createElement('canvas');buf.width=(2*x+Math.ceil(height*.52))*2;buf.height=h*2;
   const ctx=buf.getContext('2d');ctx.scale(2,2);ctx.translate(x,y);
   masonry(ctx,o,w,d,height,style);im={buf,x,y};
   if(cache.size>=116)cache.delete(cache.keys().next().value);
   cache.set(key,im);
  }
  c.save();if(o.h>o.w)c.scale(-1,1);
  c.drawImage(im.buf,-im.x,-im.y,im.buf.width/2,im.buf.height/2);
  c.restore();
  if(o.cityCurtain&&!o.breachPoint&&!o.climbAccess&&hash(o)%5===0){
   const phase=r.reducedMotion?0:r.time*5.12+(o.x+o.y)*.013;
   window.ATSStandards?.pole(c,0,-height,33,37,20,'#a5311c','city',phase);
  }
  if(o.hp<o.maxHp)r.drawArtworkDamage?.(c,o,(w+d)*.76,height);
  return true;
 }
 // Steel service stairs, oriented from the paved foot to the real wall node.
 // The stair, its landing and both railings share the wall's projection.
 const stairTiles=new Map();
 function stairs(r,c,o){
  const panel=r.lastWorld?.objects?.get(o.wallId);
  if(o.dead||panel?.dead||!window.ATSClimbMotion?.stairFlight)return;
  const f=ATSClimbMotion.stairFlight(o,panel);
  const {height:H,length:L,run:R,count:N,rise,tread,ux,uy}=f;
  if(!Number.isFinite(R)||R<6)return;
  const key=[ux,uy,H,R,L,N].join('/');
  let tile=stairTiles.get(key);
  if(!tile){
   const scale=2.6,bounds=Math.ceil(L+44),top=Math.ceil(H+.48*L+34);
   const buf=document.createElement('canvas');
   buf.width=2*bounds*scale;buf.height=(top+38)*scale;
   const a=buf.getContext('2d');a.scale(scale,scale);a.translate(bounds,top);
   const w=11.2,near=ux>=uy?1:-1;
   // s follows the flight. v points toward its visible stringer.
   const p=(s,v,z=0)=>pt(ux*s-uy*v*near,uy*s+ux*v*near,z);
   const span=(s,v,z,t,b,h,shade,size)=>line(a,...p(s,v,z),...p(t,b,h),shade,size);
   const deck=(s,t,z,width,ink)=>poly(a,[p(s,-width,z),p(t,-width,z),p(t,width,z),p(s,width,z)],ink);
   const end=(s,z,h,width,ink)=>poly(a,[p(s,-width,z),p(s,width,z),p(s,width,h),p(s,-width,h)],ink);
   const side=(s,z,t,h,v,d,ink)=>poly(a,[p(s,v,z),p(t,v,h),p(t,v,h-d),p(s,v,z-d)],ink);
   const bolt=(s,v,z)=>{
    const [x,y]=p(s,v,z);circle(a,x,y,.89,'#332c23');circle(a,x-.1,y-.26,.48,'#eca');
   };
   function bar(s,v,z,t,b,h,weight,brass=false){
    span(s,v,z,t,b,h,'#25211e',weight+1.1);
    span(s,v,z+.21,t,b,h+.21,brass?'#b88039':'#736554',weight);
    span(s,v,z+weight*.44,t,b,h+weight*.44,brass?'#ffda7d':'#dad1b4',weight*.37);
   }
   // Ground shadow, stone setting blocks and bolted plinths.
   poly(a,[p(-6,-w-1),p(R,-w-2),p(R+4,w+6),p(1,w+4)],'#14150951');
   deck(-4,R,.1,w*.9,'#1e1c1791');
   for(let i=1;i<=N;i++)span((i-1)*tread,-w,0,(i-1)*tread,w,0,'#080c0924',1.6);
   function shoe(s,v){
    const x=s*ux-v*uy*near,y=s*uy+v*ux*near;
    beam(a,x-3.7,y-3.7,0,7.4,7.4,2.9,false);
    beam(a,x-2.8,y-2.8,2.9,5.6,5.6,1.3,true);
   }
   const support=R-2,mid=R*.55;
   for(const v of [-w+1.4,w-1.4]){
    shoe(support,v);shoe(mid,v);
    bar(support,v,4,support,v,H-3,3.1);
    bar(mid,v,4,mid,v,H*.54,2.55);
    bar(mid,v,5,support,v,H-6,1.42);
    bar(mid,v,H*.52,support,v,6,1.38);
    bar(support,v,H*.59,L-2,v,H-2,1.44);
   }
   function rails(v){
    const n=H>58?4:3;
    for(let j=0;j<=n;j++){
     const s=R*j/n,z=H*j/n;
     bar(s,v,z-1,s,v,z+12.5,1.35);
     span(s,v,z+.2,s,v,z+3.2,'#40382d',2.9);
     bolt(s,v,z+2.2);
    }
    bar(0,v,5.8,R,v,H+5.8,.87);
    bar(0,v,12.8,R,v,H+12.8,1.52,true);
    bar(R,v,H+12.8,L-5,v,H+12.8,1.52,true);
    bar(L-5,v,H-1,L-5,v,H+12.8,1.4);
   }
   rails(-w);
   // Each flat tread has a shaded riser, grated top and a lit nosing.
   const front=ux+uy<0;
   for(let j=0;j<N;j++){
    const i=front?N-1-j:j,s=i*tread,t=s+tread,z=i*rise;
    if(front)end(s,z,z+rise,w,'#514537');
    side(s,z+rise,t,z+rise,w,rise+1,'#463c2f');
    deck(s,t+.28,z+rise,w,i%2?'#a09378':'#b0a185');
    for(let k=1;k<=2;k++)span(s+tread*k/3,-w+.3,z+rise,t-tread*(3-k)/3,w-.3,z+rise,'#4b4539ba',.48);
    if(front)span(s,-w,z+rise-1.4,s,w,z+rise-1.4,'#261f1a',1.06);
    span(s,-w-.3,z+rise,s,w+.25,z+rise,i===0||i===N-1?'#ffd16b':'#dfcda5',1.02);
    span(s,w-3,z+rise,s,w,z+rise,'#d99a30',1.13);
   }
   side(R,H,L,H,w,4.8,'#665845');deck(R,L,H,w,'#a99875');
   for(let i=R+1;i<L;i+=1.9)span(i,-w,H,i,w,H,'#5f503d',.6);
   bar(R,w,H-1,L,w,H-1,1.88);
   // Deep steel channel and bolts on the visible flank.
   side(0,rise,R,H+1,w,5.1,'#39332c');
   span(0,w,rise-.74,R,w,H,'#c4aa76',1.1);
   span(1,w,.8,R,w,H-3.9,'#88755a',.71);
   for(let j=0;j<N;j+=2)bolt((j+.55)*tread,w,(j+.55)*rise+1.3);
   rails(w);
   if(front){
    end(-4,0,1.7,w+2,'#5c4830');deck(-4,.1,1.7,w+2,'#b29c77');
    span(-4,-w-2,1.68,-4,w+2,1.68,'#e5bc74',1.2);
   }
   tile={buf,bounds,top,scale};
   if(stairTiles.size>=20)stairTiles.delete(stairTiles.keys().next().value);
   stairTiles.set(key,tile);
  }
  c.drawImage(tile.buf,-tile.bounds,-tile.top,tile.buf.width/tile.scale,tile.buf.height/tile.scale);
 }
 // Measure the neighbouring live wall panels along the gate axis. Split
 // the two joins so a breached shoulder never grows its missing wall back.
 const gateJoins=new WeakMap();
 function jambs(r,o,vertical){
  const world=r.lastWorld,along=vertical?'y':'x',normal=vertical?'x':'y';
  let fit=gateJoins.get(o);
  if(fit&&fit.world===world&&fit.revision===world?.chunkRevision)return fit;
  const width=vertical?o.h:o.w,limit=(width||120)*.5+(o.cityFortifiedGate?104:54);
  const panels=[null,null],dist=[limit,limit];
  for(const wall of world?.getObjects?.(o.x,o.y,limit+115)||[]){
   if(wall.type!=='wall'||wall.siteId!==o.siteId||wall.barricade||wall.team==='ape')continue;
   const w=vertical?wall.h:wall.w,d=vertical?wall.w:wall.h;
   if(w<d||Math.abs(wall[normal]-o[normal])>Math.min(14,d*.45))continue;
   const diff=wall[along]-o[along],edge=Math.abs(diff)-w*.5,i=diff>0?1:0;
   if(edge>12&&edge<dist[i]){panels[i]=wall;dist[i]=edge}
  }
  const panel=panels[0]||panels[1];
  const high=panel?.walkHeight||panel?.visualHeight||panel?.height||(o.cityFortifiedGate?49:54);
  const depth=panel?(vertical?panel.w:panel.h):clamp(Math.min(o.w||24,o.h||24),16,30);
  fit={world,panels,dist,depth,high,revision:world?.chunkRevision};
  gateJoins.set(o,fit);return fit;
 }
 // The door, its returns, and the adjacent curtain share the same ground
 // plane. Keep painted fixtures upright on the piers, including side gates.
 function pier(c,x,pw,d,top,sign,artwork){
  const v=d/2,outer=x+pw,mid=x+pw/2;
  beam(c,x-1,-v-1,0,pw+2,d+3,5,true);
  beam(c,x-.75,-v-.7,5,pw+1.5,d+2.2,2,false);
  face(c,pt(x,v,7),pt(outer,v,7),top-7,'cement',pw,'#6e421327','#962316',false,false);
  face(c,pt(outer,v,7),pt(outer,-v,7),top-7,'cement',d,'#15141575','#962316',false,false);
  for(const n of [2,v*1.6]){
   const y=n-v;
   lid(c,outer-.25,y,6,1.8,3.7,top-15,'#766554','#5a4c3d','#b8a482');
   for(const z of [9,top*.48,top-11]){
    const [x1,y1]=pt(outer+1.66,y+1.2,z);
    circle(c,x1,y1,.95,'#30271b');circle(c,x1-.27,y1-.44,.44,'#d4b78b');
   }
  }
  line(c,...pt(x,v+1.6,5.8),...pt(outer,v+1.6,5.8),'#34291e',.94);
  beam(c,x-1,-v-1,top-9,pw+2,d+2.6,4,true);
  beam(c,x-1.6,-v-1.5,top-3.8,pw+3.2,d+3.2,4,false);
  for(const u of [x+.4,outer-4.6]){
   beam(c,u,v-1,6,4.2,3.54,top-15,false);
   line(c,...pt(u+.62,v+2.57,7),...pt(u+.62,v+2.57,top-10),'#ffe6a980',.66);
   line(c,...pt(u+3.64,v+2.57,7),...pt(u+3.64,v+2.57,top-10),'#564630a9',.86);
   beam(c,u-.7,v-1,3,5.6,5,9,true);
   beam(c,u-.4,v-1,top-14,5,4.2,6,true);
   for(const z of [8,top-12]){
    const [px,py]=pt(u+2,v+3.2,z);
    circle(c,px,py,.87,'#291f18');circle(c,px-.15,py-.22,.43,'#ffdc8f');
   }
  }
  // Inset the embroidered standard and metal threshold plate flush with
  // the concrete face. Project the edges along the same course as the wall.
  c.save();c.transform(.8,.42,0,1,...pt(mid,v+2));
  const sw=Math.min(16,pw*.59);
  rect(c,-sw/2-1.1,9.8-top,sw+2.4,sw*1.84,'#241d1696');
  c.drawImage(artwork,120,221,48,135,-sw/2,9-top,sw,sw*1.81);
  // Base vents and the inspection lip under each standard.
  rect(c,-sw/2,-13,sw,4.6,'#302820');rect(c,-sw/2,-8.35,sw,.7,'#e3c994');
  for(let k=1;k<sw;k+=1.7)rect(c,k-sw/2,-12.85,.74,4.31,'#857053');
  const start=sign<0?pw/2-6.4:-pw/2;
  rect(c,start,-10,6.4,9.6,'#2f2926');
  for(let i=0;i<2;i++)poly(c,[[start,-5+i*4],[start+6.4,-10+i*4],[start+6.4,-7.6+i*4],[start,-2.6+i*4]],'#e1a637');
  c.restore();
 }
 function gate(r,c,o){
  if(o.dead||o.hp<=0||o.team==='ape'||o.faction==='ape'||o.settlementId||!art?.source('garrison')||!art?.source('bulwark'))return false;
  const open=o.forcedOpen||o.gateState==='open'||o.solid===false;
  const vertical=o.cityFortifiedGate?['east','west'].includes(o.cityFortificationFacing):o.h>o.w;
  const {panels,dist,high,depth}=jambs(r,o,vertical);
  const full=(vertical?o.h:o.w)||98,city=o.cityFortifiedGate;
  const gap=panels.every(Boolean)?dist[0]+dist[1]:full;
  const half=city?32:clamp(Math.min(gap,full)*.339,23,60);
  const pw=clamp((gap-half*2)*.5+1,20,29);
  const span=2*(half+pw),u=span/2,thick=clamp(depth+6,24,38),v=thick/2;
  const top=clamp(high+12,50,79),clear=top-11;
  const q=open?r.reducedMotion||o.openedAt==null?1:clamp((r.time-o.openedAt)*2,0,1):0;
  const artwork=art.sprite('gatehouse',511);
  const offset=panels.every(Boolean)&&!city?clamp((dist[1]-dist[0])*.5,-10,10):0;
  c.save();if(vertical)c.scale(-1,1);c.translate(...pt(offset,0));
  poly(c,[pt(-u,-v),pt(u+5,-v),pt(u+top*.4,v),pt(u,v+6),pt(-u,v+5)],open?'#130e0b37':'#100f0d62');
  // A recessed drive with drainage channels connects both kerbs and the
  // roadway. The sliding halves uncover the same width in either orientation.
  c.save();c.transform(.8,.42,-.8,.42,...pt(0,0));
  const length=city?50:v+12;
  rect(c,-half,-v,half*2,v+length,'#4e44365e');
  for(const side of [-1,1]){
   const x=(half-3)*side;
   rect(c,x-1.5,-v,3,v+length,'#352e25b8');rect(c,x+1,-v,.8,v+length,'#d7bd90');
   for(let y=-v;y<length;y+=4)rect(c,x-1.3,y,2.4,1.35,'#a99e82');
   rect(c,x-side*6,v+1,1.6,length-v-2,'#eebc57b5');
  }
  rect(c,-half,v-6,2*half,4,'#261f1c');rect(c,-half,v-4.4,2*half,1.1,'#ae9d7d');
  c.restore();
  // Fill only actual joins. Destroyed panels stay open.
  for(const side of [-1,1]){
   const i=side<0?0:1,wall=panels[i];
   if(!wall||wall.dead||wall.hp<=0)continue;
   const end=dist[i]+offset*-side+3,run=end-u+2;if(run<1)continue;
   const x=side<0?-end:u-2;
   const z=wall.walkHeight||wall.visualHeight||wall.height||high;
   const d=vertical?wall.w:wall.h;
   face(c,pt(x,d/2),pt(x+run,d/2),z,'cement',run,'#412d1e2b','#982b22',false,false);
   beam(c,x,-d/2,z-5,run,d,5,true);
   c.save();c.translate(...pt(x+run/2,0));
   walkway(c,wall,run,d,z,'cement');c.restore();
   for(const y of [-d/2,d/2-4])beam(c,x,y,z+1,run,4,4,true);
  }
  pier(c,-u,pw,thick,top,-1,artwork);
  if(q<1){
   c.save();c.transform(.8,.42,0,1,...pt(-half,v-5,clear));
   c.beginPath();c.rect(0,0,half*2,clear);c.clip();
   const door=art.sprite('blastDoor',256);
   for(const side of [-1,1]){
    const x=(side<0?0:half)+side*half*q;
    c.drawImage(door,side<0?0:door.width/2,0,door.width/2,door.height,x,0,half+.42,clear);
    rect(c,x,0,half,5.8,'#160d08aa');
    rect(c,x,clear*.34,half,2.8,'#2c241c');
    rect(c,x,clear*.35,half,.66,'#b09569');
    rect(c,x+(side<0?half-2:0),0,2.1,clear,'#171716');
    rect(c,x+(side<0?half-5:4),clear*.54,1.7,6,'#be9961');
   }
   c.restore();
  }
  pier(c,half,pw,thick,top,1,artwork);
  beam(c,-half-2,-v+1,clear,half*2+4,thick-2,4,true);
  face(c,pt(-half,v-1,clear+3),pt(half,v-1,clear+3),top-clear-3,'armorPlate',half*2,'#20180e66','#902918',false,false);
  beam(c,-u-1,-v,top-3,span+2,thick,3,true);
  walkway(c,o,span,thick,top,'cement');
  beam(c,-u,-v,top,span,3.7,3,true);
  for(const x of [-half+8,half-8]){
   const [a,b]=pt(x,v,top-6.85);
   rect(c,a-3.7,b-2.6,7.4,5.2,'#281e15');
   for(const i of [-1,1])circle(c,a+i*1.58,b,1.13,q?'#abffac':'#ffbd4c');
   if(r.camera.zoom>.62&&r.detailLevel<3)r.glow?.(c,a,b,9,q?'111,248,174':'255,110,35',.58);
   const [fx,fy]=pt(x,-v+5,top+1.1);
   c.drawImage(artwork,196,102,52,66,fx-5.6,fy-17.2,11.4,14.3);
   c.drawImage(artwork,216,168,12,19,fx-1.2,fy-3,2.6,4);
  }
  const front=v-2;
  beam(c,-u,front-2,top,span,4,2.9,false);
  for(let x=-u+5;x<u-1;x+=15){
   line(c,...pt(x,front-2,top+3),...pt(x,front+2,top+3),'#584939',.76);
   line(c,...pt(x,front+2,top+2.9),...pt(x,front+2,top),'#4a3d2e',.69);
   const [px,py]=pt(x-2.6,front-.4,top+3);circle(c,px,py,.64,'#68584b');
  }
  const bars=Math.ceil(span/14);
  for(let i=0;i<=bars;i++){
   const x=-u+span*i/bars;
   line(c,...pt(x,front,top+2.2),...pt(x,front,top+9.2),'#42352a',1.6);
   line(c,...pt(x-.3,front,top+2.2),...pt(x-.3,front,top+9),'#e6bf79',.68);
  }
  for(const height of [top+5.5,top+9.1]){
   line(c,...pt(-u,front,height),...pt(u,front,height),'#302820',1.42);
   line(c,...pt(-u,front,height+.7),...pt(u,front,height+.7),'#d8ac66',.74);
  }
  for(const sign of [-1,1]){
   // Sandbag emplacement at each lift motor, seated on the rail.
   const [sx,sy]=pt(sign*(half-5),front,top+2.1);
   c.save();c.translate(sx,sy);c.transform(-.24,-.084,0,.24,0,0);
   c.beginPath();c.moveTo(-42,0);c.lineTo(-40,-29);c.lineTo(-28,-44);
   c.lineTo(27,-46);c.lineTo(40,-28);c.lineTo(41,-6);c.closePath();c.clip();
   c.drawImage(artwork,389,157,91,48,-46,-46,93,48);c.restore();
  }
  const [bx,by]=pt(half+pw*.44,-1,top+2);
  c.save();c.translate(bx,by);
  c.beginPath();c.moveTo(-18,-35);c.lineTo(18,-35);c.lineTo(18,-3);c.lineTo(-2,2.6);c.lineTo(-18,-2.6);c.closePath();c.clip();
  c.drawImage(artwork,26,37,167,173,-17.5,-34,35,37);c.restore();
  const [post,base]=pt(-half-pw*.56,0,top+1.7);
  c.save();c.translate(post,base);if(vertical)c.scale(-1,1);
  window.ATSStandards?.pole(c,0,0,35,38,19,'#a42c19','city',
    r.reducedMotion?0:r.time*5+(o.x+o.y)*.021);
  c.restore();c.restore();
  if(o.hp<o.maxHp)r.drawArtworkDamage?.(c,o,span*.82,top*1.25);
  return true;
 }
 function turret(c,o,lit){
  if(!art?.source('bulwark'))return false;
  lid(c,-26,-26,0,52,52,8,'#655744','#473d34','#b59978');
  face(c,pt(-22,22,6),pt(22,22,6),22,'armorPlate',44,null,'#982d16',false,false);
  face(c,pt(22,22,6),pt(22,-22,6),22,'armorPlate',44,'#12223366','#982d16',false,false);
  beam(c,-24,-24,27,48,48,5,true);
  walkway(c,o,48,48,32,'armorPlate');
  for(const u of [-21,21])for(const v of [-21,21]){
   const [x,y]=pt(u,v,33);
   circle(c,x,y,1.62,'#292621');circle(c,x-.16,y-.63,1.02,'#c5a982');
  }
  for(const x of [-20,16]){
   beam(c,x,20,3,4,4,24,false);
   beam(c,x-1,20,1,6,5,6,true);
  }
  for(let i=0;i<7;i++){
   const [x,y]=pt(-18+i*5.79,22,10);
   line(c,x,y,x+2.2,y-3,i%2?'#f3b92f':'#302c21',4);
  }
  return true;
 }
 window.ATSFortArt={wall,gate,turret,stairs,cache};
})();
