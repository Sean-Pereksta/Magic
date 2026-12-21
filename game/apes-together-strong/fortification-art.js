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
 function gate(r,c,o){
  if(o.dead||o.hp<=0||o.team==='ape'||o.faction==='ape'||o.settlementId||!art?.source('garrison'))return false;
  const open=o.forcedOpen||o.gateState==='open'||o.solid===false;
  const vertical=o.cityFortifiedGate?['east','west'].includes(o.cityFortificationFacing):o.h>o.w;
  const w=clamp(Math.max(o.w||93,o.h||18)*1.33,o.cityFortifiedGate?134:98,192);
  const h=o.cityFortifiedGate?126:clamp(Math.max(w*.695,(o.height||62)*1.29),84,156);
  const q=open?r.reducedMotion||o.openedAt==null?1:clamp((r.time-o.openedAt)*2,0,1):0;
  c.save();if(!vertical)c.scale(-1,1);
  c.save();c.transform(w,-w*.21,0,h,0,0);c.translate(-.502,-.824);
  poly(c,[[.019,.909],[.593,1.02],[1.22,.753],[.754,.691]],'#14211247');
  if(q<1){
   c.save();c.transform(.46,-.061,0,.419,.296,.533);
   c.beginPath();c.rect(0,0,1,1);c.clip();
   const door=art.sprite('blastDoor',256);
   for(let j=0;j<2;j++){
    const dx=j===1?.5+.51*q:-.51*q;
    c.drawImage(door,j*door.width*.5,0,door.width*.5,door.height,dx,0,.504,1);
    rect(c,dx,.34,.5,.038,'#3c3022');
    rect(c,dx,.343,.5,.008,'#d0a877');
    rect(c,dx+(j===1?0:.468),0,.032,1,'#1e1512');
   }
   c.restore();
  }
  c.drawImage(art.sprite('gatehouse',w*r.camera.zoom),0,0,1,1);c.restore();c.restore();
  // The tower roof is the far corner of the sheared gate artwork.
  const post=w*(vertical?-.286:.286),base=-h*.682+w*.286*.21;
  circle(c,post,base,2.45,'#35261b');
  window.ATSStandards?.pole(c,post,base,h*.374,w*.326,h*.187,'#a42c19','city',
    r.reducedMotion?0:r.time*5+(o.x+o.y)*.021);
  if(r.camera.zoom>.62&&r.detailLevel<3){
   const sign=vertical?1:-1;
   for(const [x,y] of [[-.058,-.354],[.247,-.381]]){
    const u=x*w*sign,v=y*h-x*w*.21;
    r.glow?.(c,u,v,8,q?'111,248,174':'255,102,35',.46);
    circle(c,u,v,1.49,q?'#9dfab7':'#ffe6a8');
   }
  }
  if(o.hp<o.maxHp)r.drawArtworkDamage?.(c,o,w*.82,h*.91);
  return true;
 }
 function turret(c,o,lit){
  if(!art?.source('bulwark'))return false;
  lid(c,-26,-26,0,52,52,8,'#655744','#473d34','#b59978');
  face(c,pt(-22,22,6),pt(22,22,6),22,'armorPlate',44,null,'#982d16',false,false);
  face(c,pt(22,22,6),pt(22,-22,6),22,'armorPlate',44,'#12223366','#982d16',false,false);
  beam(c,-24,-24,27,48,48,5,false);
  for(let i=0;i<7;i++){
   const [x,y]=pt(-18+i*5.79,22,10);
   line(c,x,y,x+2.2,y-3,i%2?'#f3b92f':'#302c21',4);
  }
  return true;
 }
 window.ATSFortArt={wall,gate,turret,cache};
})();
