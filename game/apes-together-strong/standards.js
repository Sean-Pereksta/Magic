/* Shared cloth animation for carried standards and planted colours.
   The pole and grommets stay rigid. A travelling wave in the warp threads
   shortens the projected cloth and changes the light on its folds. */
(()=>{
 'use strict';
 const sheets=new Map(),frames=new Map(),period=32,turn=Math.PI*2;
 const sw=112,sh=72,pad=20;
 const tile=(w,h)=>{
  const a=document.createElement('canvas');a.width=w;a.height=h;
  return a;
 };
 function dye(key,color,mark){
  if(sheets.has(key))return sheets.get(key);
  const im=tile(sw,sh),c=im.getContext('2d');
  function hem(i){
   c.beginPath();c.moveTo(i,i);c.lineTo(sw-i*1.65,i);
   c.lineTo(sw-16-i*1.14,sh*.49);c.lineTo(sw-i*1.65,sh-i);c.lineTo(i,sh-i);c.closePath();
  }
  hem(0);c.fillStyle='#2e1a0e';c.fill();c.clip();
  hem(1.6);c.fillStyle='#dbab54';c.fill();
  hem(4.1);c.fillStyle=color;c.fill();
  for(let y=3;y<sh;y+=2){c.fillStyle=y%3?'#250d1014':'#fee5ab18';c.fillRect(0,y,sw,1)}
  hem(7.2);c.lineWidth=1.1;c.strokeStyle='#ffe09bb5';c.stroke();
  c.fillStyle='#1c0c138a';c.fillRect(0,0,9,sh);
  c.fillStyle='#ffdf9dba';c.fillRect(7,0,1.6,sh);
  c.save();c.translate(48,36);c.fillStyle='#fff0bf';
  if(typeof mark==='function')mark(c);
  else if(mark==='troop'){
   const badge=window.ATSProvinceArt?.sprite('badge',62);
   c.beginPath();c.arc(0,0,25,0,turn);c.fillStyle='#301c11b0';c.fill();
   if(badge)c.drawImage(badge,-24,-24,48,48);
  }else if(mark==='city'){
   for(const x of [-16,-3,10])c.fillRect(x,-17,7,9);
   c.fillRect(-16,-10,33,9);c.fillRect(-13,-1,27,17);
   c.fillStyle=color;c.beginPath();c.arc(0,8,5,Math.PI,turn);c.lineTo(5,18);c.lineTo(-5,18);c.fill();
  }else if(mark==='delta'||mark==='caldera'){
   c.beginPath();c.arc(0,0,mark==='delta'?19:14,0,turn);c.fill();
   c.strokeStyle=color;c.lineWidth=4;
   if(mark==='delta')for(let i=-1;i<=1;i++){
    c.beginPath();c.moveTo(-21,i*9-5);c.quadraticCurveTo(-5,i*9+4,19,i*9-7);c.stroke();
   }
  }else if(mark==='karst'||mark==='viaduct'){
   c.beginPath();
   if(mark==='viaduct'){c.arc(0,4,13,0,turn);c.ellipse(8,-14,11,5,-.65,0,turn)}
   else{c.moveTo(-22,-5);c.lineTo(0,-17);c.lineTo(22,-5);c.lineTo(14,13);c.lineTo(0,20);c.lineTo(-14,12);c.closePath()}
   c.fill();
  }else if(typeof mark==='number'){
   for(let i=0;i<mark;i++){
    const u=16*(i-(mark-1)*.5);
    c.beginPath();c.moveTo(u,-13);c.lineTo(u+6,0);c.lineTo(u,13);c.lineTo(u-6,0);c.fill();
   }
  }else{
   c.font='bold 42px Georgia';c.textAlign='center';c.textBaseline='middle';c.fillText(mark||'✦',0,1);
  }
  c.restore();
  if(sheets.size>=28)sheets.delete(sheets.keys().next().value);
  sheets.set(key,im);return im;
 }
 function wave(sheet,t){
  const im=tile(sw,sh+2*pad),c=im.getContext('2d'),light=c.createLinearGradient(0,0,sw,0);
  let x=0;
  // Bend is zero at the hoist. The secondary wave catches the free tips
  // half a beat behind the main fold. Integrate foreshortening along x.
  for(let j=0;j<sw;j+=2){
   const u=j/sw,f=8.1*u-t,q=14.6*u-2*t;
   const z=Math.sin(f)+.29*Math.sin(q-.3),fall=u*(6.8+3*Math.sin(t));
   const y=pad+fall+(1.7+9.8*u)*Math.sin(f)*Math.min(1,u*4)+3.15*u*u*Math.cos(q);
   const step=2*(1-.152*z*z);
   const h=sh*(1-.053*u*Math.sin(f+1.3));
   c.drawImage(sheet,j,0,2,sh,x,y,step+.58,h);
   if(j%4===0){
    const shine=Math.cos(f-.6)+.34*Math.cos(q),k=x/sw;
    light.addColorStop(k,shine>0?'rgba(255,243,184,'+(.31*shine)+')':'rgba(15,7,10,'+(-.47*shine)+')');
   }
   x+=step;
  }
  c.globalCompositeOperation='source-atop';c.fillStyle=light;c.fillRect(0,0,im.width,im.height);
  return im;
 }
 function fly(c,x,y,w,h,color,mark,phase,key=mark){
  const n=(Math.floor(phase*period/turn)%period+period)%period;
  const base=color+'|'+key,id=base+'|'+n;
  let im=frames.get(id);
  if(!im){
   im=wave(dye(base,color,mark),n*turn/period);
   while(frames.size>=320)frames.delete(frames.keys().next().value);
   frames.set(id,im);
  }
  c.drawImage(im,x,y-pad*h/sh,w,h*(sh+pad*2)/sh);
 }
 function pole(c,x,y,h,w,height,color,mark,phase,key=mark){
  c.save();c.translate(x,y);
  const d=Math.max(.9,Math.min(2.25,h*.029)),g=c.createLinearGradient(-d,0,d,0);
  for(const [t,ink] of [[0,'#1b130f'],[.32,'#ffd98b'],[.49,'#ae7034'],[1,'#362216']])g.addColorStop(t,ink);
  c.fillStyle=g;c.fillRect(-d,-h,d*2,h+1);
  c.beginPath();c.moveTo(0,-h-d*3.6);c.lineTo(d*1.7,-h);c.lineTo(0,-h+d*1.5);c.lineTo(-d*1.7,-h);c.closePath();c.fill();
  fly(c,0,-h+2*d,w,height,color,mark,phase,key);
  for(const y of [-h+3*d,-h+height]){
   c.fillStyle='#3b2118';c.fillRect(-d*1.4,y-d*.7,d*3.6,d*1.7);
   c.fillStyle='#ffc767';c.fillRect(-d*1.25,y-d*.46,d*3.5,d*.72);
  }
  c.restore();
 }
 function standard(r,c,image,actor,color){
  c.drawImage(image,0,0,19,210,0,0,9.5,105);
  c.drawImage(image,19,150,12,60,9.5,75,6,30);
  const wind=r.campaignWeather?.kind,rate=wind==='storm'||wind==='wind'?8.2:5.35;
  const t=r.reducedMotion?0:r.time*rate+(actor.phase||0);
  fly(c,8,9,59,35,color,'troop',t);
 }
 window.ATSStandards={pole,fly,standard,size:()=>frames.size};
})();
