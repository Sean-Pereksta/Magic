/* The bridge has three planes. Reproject the paving onto the playable deck
   and the two elevations onto vertical planes, so piers never lean as river
   width changes. The player sees the near parapet in front of their feet. */
(()=>{
'use strict';
const art=window.ATSProvinceArt;
const plans={
 military:{id:'causeway',size:1672,rear:[86,612],front:[287,717],run:[1320,-529],rail:41,foot:314,trim:.062,depth:62,deck:.8},
 stone:{id:'spans',size:1254,rear:[59,365],front:[242,440],run:[940,-293],rail:75,foot:276,trim:.005,depth:57,deck:.46},
 wood:{id:'spans',size:1254,rear:[66,957],front:[227,1033],run:[954,-299],rail:99,foot:242,trim:.015,depth:49,deck:.43}
};
const polygon=(c,...pts)=>{
 c.beginPath();for(const p of pts)c.lineTo(...p);c.closePath();
};
// One feathered surface per material. Stopping the texture abruptly at
// the river created a rectangular seam, especially at minor crossings.
const surfaces=new WeakMap();
function pavement(source,ink,fadeAt){
 if(!source)return;
 let list=surfaces.get(source);
 if(!list){list=new Map();surfaces.set(source,list)}
 const key=ink+fadeAt;if(list.has(key))return list.get(key);
 const tile=document.createElement('canvas');tile.width=tile.height=256;
 const c=tile.getContext('2d');
 c.fillStyle=ink;c.fillRect(0,0,256,256);c.globalAlpha=.54;c.drawImage(source,0,0,256,256);
 c.globalAlpha=1;c.globalCompositeOperation='destination-in';
 const ramp=c.createLinearGradient(0,0,0,256);ramp.addColorStop(fadeAt,'#000');ramp.addColorStop(1,'#0000');
 c.fillStyle=ramp;c.fillRect(0,0,256,256);list.set(key,tile);return tile;
}
// A splayed approach ties both abutments to the sampled road axis.
// Feather the gravel shoulder into the ground over the final few paces.
function ramps(c,b,cx,cy,world,apron){
 const wood=b.type==='wood',army=b.type==='military',long=b.column%2===0;
 const steps=22,d=b.width*.5;
 const earth=art.sprite('earth',256),asphalt=art.sprite('asphalt',256);
 for(const bank of [-1,1]){
  const y0=bank<0?b.minY-apron:b.maxY+apron;
  // At a port, take a minor crossing all the way to the first grid
  // intersection. The regular trunk road already follows a through lane.
  const city=!long&&world&&window.ATSHumanCities?.parcel(world,b.x,y0+bank*130);
  const run=long?154:city?Math.min(248,Math.ceil(((y0-city.y)*bank+112)/124)*124-(y0-city.y)*bank):142;
  const lane=city?city.x+Math.round((b.x-city.x)/124)*124:b.x;
  const rows=[];
  for(let i=0;i<=steps;i++){
   const k=i/steps,e=k*k*(3-2*k),y=y0+bank*(k*run-2);
   const mid=long&&world?world._roadInfo(b.x,y).x:lane+(city?4:13)*Math.sin(k*Math.PI);
   rows.push({x:(mid-b.x)*e,y:k*run-2,r:d+((long?23:city?21:11)-d)*e});
  }
  c.save();c.translate((b.x-cx-y0+cy)*.8,(b.x-cx+y0-cy)*.42);
  c.transform(.8,.42,-.8*bank,.42*bank,0,0);
  const edge=(side,pad=0)=>rows.map(({x,y,r},i)=>[x+side*(r+pad*(.65+.34*Math.sin(i*3.63+side))),y]);
  const ribbon=pad=>polygon(c,...edge(-1,pad),...edge(1,pad).reverse());
  const fade=(a,z,t=1)=>{
   const band=c.createLinearGradient(0,0,0,run);
   band.addColorStop(0,a);band.addColorStop(t,z);
   return band;
  };
  ribbon(24);c.fillStyle=fade('#62512cc4','#76643500');c.fill();
  ribbon(12);c.fillStyle=fade('#b29b67cd','#a6965b00');c.fill();
  c.save();ribbon(0);c.clip();
  const material=pavement((long||city)&&asphalt?asphalt:earth,wood&&!long?'#856749':'#625b50',city?.77:long?.59:.43);
  if(material)c.drawImage(material,-d-72,-3,d*2+144,run+4);
  else{c.fillStyle=fade('#786346','#78634600');c.fillRect(-d-72,-3,d*2+144,run+4)}
  c.fillStyle=fade(army?'#46403f9a':wood?'#866636cf':'#837666bf','#28252500');
  c.fillRect(-d-72,-3,d*2+144,run+4);
  if(wood){
   // Weathered sleepers are partially buried beneath the bank gravel.
   for(let i=0;i<5;i++){
    const top=3+i*6.4;
    c.globalAlpha=1-i*.16;
    c.fillStyle=i%2?'#89613c':'#a98357';c.fillRect(-d+2,top,2*d-4,5);
    c.fillStyle='#433222';c.fillRect(-d+1,top+5,2*d-2,1.5);
    c.fillStyle='#dfb879be';c.fillRect(-d+2,top,2*d-4,1);
    c.fillStyle='#47321c';for(const side of [-1,1])c.fillRect(side*(d-9)-1,top+2,2,2);
   }
   c.globalAlpha=1;
  }
  const line=(side,t0,t1,ink,end,width,frac=false)=>{
   c.beginPath();
   for(const {x,y,r} of rows){
    const a=Math.min(1,Math.max(0,y/run)),ramp=a*a*(3-2*a);
    const inset=t0+(t1-t0)*ramp;
    c.lineTo(x+side*(frac?r*inset:r-inset),y);
   }
   c.strokeStyle=fade(ink,end);c.lineWidth=width;c.stroke();
  };
  for(const j of [-1,1]){
   line(j,2,1,wood?'#392506':'#a79879',long?'#7867538a':'#a9783900',4);
   line(j,8,3.4,army?'#f6edd7':'#15100b90',long?'#f4dfab96':'#a9783900',2);
   line(j,.53,.54,'#15160f50','#27211d00',4,true);
   if(army){
    line(j,.032,.025,'#ecc175','#e9c47c18',2.55,true);
    c.setLineDash([13,12]);
    line(j,.5,.07,'#ffefd5da','#f2c57700',2.5,true);c.setLineDash([]);
   }
  }
  if(long){
   c.setLineDash([14,14]);
   line(0,0,0,'#e9c47c00','#e9c47cad',2.25);c.setLineDash([]);
  }
  c.restore();
  c.fillStyle='#372c20b5';c.fillRect(-d,-1.5,d*2,3);
  c.fillStyle='#cdb790ba';c.fillRect(-d,2,d*2,2);
  c.restore();
  for(const side of [-1,1])for(let n=0;n<12;n++){
   const i=(n*7+bank+1)%rows.length,p=rows[i],m=Math.sin(n*3.31+bank)*.5+.5;
   const x=b.x+p.x+side*(p.r+5+12*m),y=y0+bank*p.y;
   const u=(x-cx-y+cy)*.8,v=(x-cx+y-cy)*.42;
   const size=(14+29*m)*(1-i/rows.length*.62);
   if(!window.ATSUnderstory||n%3===0)art.draw(c,n%3?'thicket':'crag',u,v,size,size*.58);
  }
 }
}
function paint(c,b,cx,cy,layer='all',world){
 const plan=plans[b.type],sheet=plan&&art?.source(plan.id);
 if(!sheet)return false;
 const {size,rear:A,front:D,run,trim,rail,foot,depth}=plan;
 const dx=run[0]*(1-trim*2),dy=run[1]*(1-trim*2),du=D[0]-A[0],dv=D[1]-A[1];
 const factor=sheet.naturalWidth/size;
 const sx=A[0]+run[0]*trim,sy=A[1]+run[1]*trim;
 const apron=b.type==='wood'?59:b.type==='stone'?84:104;
 if(layer==='all')ramps(c,b,cx,cy,world,apron);
 const width=b.maxX-b.minX,length=b.maxY-b.minY+apron*2;
 const u=.8*width,v=.42*width,x=.8*length,y=-.42*length;
 const x0=(b.minX-cx-b.maxY-apron+cy)*.8,y0=(b.minX-cx+b.maxY+apron-cy)*.42;
 const show=(a,b,c1,d,e,f)=>{
  c.save();c.transform(a,b,c1,d,e,f);c.translate(-sx,-sy);
  c.drawImage(sheet,0,0,sheet.width/factor,sheet.height/factor);c.restore();
 };
 const elevation=(ax,ay,near)=>{
  const k=depth/foot,scale=x/dx,slope=(y-dy*k)/dx;
  const cap=rail*k,h=near?(layer==='rail'?2:depth+5):1;
  c.save();
  const bury=near&&layer==='all',lip=bury?Math.min(h,12):h;
  polygon(c,[ax,ay-cap],[ax+x,ay+y-cap],[ax+x,ay+y+lip],
    [ax+x*.84,ay+y*.84+h],[ax+x*.16,ay+y*.16+h],[ax,ay+lip]);c.clip();
  show(scale,slope,0,k,ax-(near?du*scale:0),ay-(near?du*slope+dv*k:0));
  c.restore();
 };
 c.save();c.translate(x0,y0);
 if(layer==='all'){
  polygon(c,[4,1],[x-3,y+4],[x+u-4,y+v+3],[x*.72+u+19,y*.72+v+21],[x*.26+u+15,y*.26+v+17],[u+1,v+4]);
  c.fillStyle='#091a1e8a';c.fill();
  elevation(0,0,false);
  c.save();
  polygon(c,[-.75,-.3],[x,y-.8],[x+u+.6,y+v],[u,v+.8]);c.clip();
  c.fillStyle='#6b6252';c.fillRect(-1,y-1,x+u+2,v-y+2);
  const det=(dx*dv-dy*du)*plan.deck;
  show((x*dv*plan.deck-u*dy)/det,(y*dv*plan.deck-v*dy)/det,
    (u*dx-x*du*plan.deck)/det,(v*dx-y*du*plan.deck)/det,0,0);
  c.restore();
 }
 elevation(u,v,true);
 if(layer==='all')for(const t of [0,1]){
  // Battered banks cover the ends of the vertical faces.
  for(let k=-2;k<4;k++){
   const at=t+(t?-1:1)*k*.031,sz=31+12*Math.cos(4.4*k+t);
   if(!window.ATSUnderstory||k!==2)art.draw(c,k===2?'thicket':'crag',u+x*at+4,v+y*at+12+Math.max(0,k)*9,sz,sz*.72);
  }
 }
 c.restore();return true;
}
function foreground(r,c,world,entries){
 if(!world.crossingAt)return;
 const seen=new Set();
 for(const e of entries){
  if(!['ape','king','human','vehicle'].includes(e.type))continue;
  const a=e.a;
  // A cheap district bound keeps the crossing cache off the hot path on land.
  if(Math.abs(a.y-1320-Math.round((a.y-1320)/2304)*2304)>430)continue;
  const b=world.crossingAt(a.x,a.y,100);
  if(!b||seen.has(b)||!plans[b.type]||a.x<b.maxX-46||a.x>b.maxX+3)continue;
  seen.add(b);
  const p=r.project(b.x,b.y),z=r.camera.zoom;
  c.save();c.translate(p.x,p.y);c.scale(z,z);paint(c,b,b.x,b.y,'rail');c.restore();
 }
}
// A separate plan-view thumbnail uses the same road surface and piers.
function miniature(c,b,w,h,north){
 const plan=plans[b.type],im=plan&&art?.source(plan.id);
 if(!im||h<15)return false;
 const factor=im.naturalWidth/plan.size;
 const [x,y]=plan.rear,[u,v]=plan.front,[dx,dy]=plan.run;
 const a=Math.atan2(dy,dx),len=Math.hypot(dx,dy);
 const depth=-(u-x)*Math.sin(a)+(v-y)*Math.cos(a);
 c.save();c.translate(0,h/2);c.rotate(Math.PI/2);
 if(north)c.scale(-1,1);
 const size=depth*.91+plan.rail+plan.foot*.54;
 c.scale(h/len,w*1.85/size);c.rotate(-a);
 c.translate(-(x+u+dx)/2,-(y+v+dy)/2);
 c.save();c.translate(x,y);c.rotate(a);c.beginPath();
 c.rect(0,-plan.rail,len+depth*.67,depth+plan.rail+plan.foot*.83);c.clip();
 c.rotate(-a);c.translate(-x,-y);
 c.drawImage(im,0,0,im.width/factor,im.height/factor);c.restore();
 c.restore();return true;
}
window.ATSBridgeArt={paint,foreground,miniature};
})();
