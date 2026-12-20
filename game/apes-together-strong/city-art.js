/* Bottom-centred city sprites share a single decoded texture. */
(()=>{
 const xs=[0,313,626,940,1254],ys=[0,317,609,938,1254];
 const frames=Array.from({length:16},(_,i)=>{
  const col=i%4,row=i>>2,x=xs[col],y=ys[row];
  return [x,y,xs[col+1]-x,ys[row+1]-y-[0,5,6,9,1,8,2,3,1,1,17,22,15,17,14,10][i]];
 });
 function draw(c,i,x,y,w,h){
  const im=window.ATSVisualAssets?.get('urban'),f=frames[i];if(!im||!f)return false;
  const k=Math.min(w/f[2],h/f[3]),a=f[2]*k,b=f[3]*k;
  c.drawImage(im,...f,x-a/2,y-b,a,b);return true;
 }
 window.ATSCityArt={draw,frames};
})();

/* Borough landmarks use the same painted stone, trim and lamps as their
   streets. Cache composite architecture once and animate only cloth and steam. */
(() => {
 'use strict';
 const art=window.ATSCityArt;
 const courts=new Map();
 function cloth(c,x,y,k,color,phase){
  if(window.ATSStandards)return window.ATSStandards.pole(c,x,y,57*k,38*k,22*k,color,'city',phase*1.8);
  const bend=Math.sin(phase)*2;
  c.save();c.translate(x,y);c.scale(k,k);
  c.fillStyle='#382c25';c.fillRect(-2,-56,4,57);
  c.fillStyle='#ca9150';c.fillRect(-1.4,-57,1.6,56);
  c.beginPath();c.arc(0,-57,2.8,0,Math.PI*2);c.fillStyle='#efcb83';c.fill();
  c.beginPath();c.moveTo(1,-53);c.bezierCurveTo(12,-57,19,-47+bend,33,-51+bend);
  c.lineTo(26,-39+bend);c.lineTo(32,-28+bend);c.bezierCurveTo(21,-25+bend,13,-36,1,-31);
  c.closePath();c.fillStyle=color;c.fill();c.strokeStyle='#392724';c.lineWidth=2.5;c.stroke();
  c.strokeStyle='#f1c979';c.lineWidth=1;c.stroke();
  c.fillStyle='#461d263d';c.fillRect(3,-52,6,19);
  c.translate(13,-42+bend*.3);c.rotate(.1);c.fillStyle='#f8dfab';
  c.fillRect(-4,-4,8,9);c.fillRect(-4,-6,2,3);c.fillRect(2,-6,2,3);
  c.fillStyle=color;c.fillRect(-1,1,2,4);
  c.restore();
 }
 function court(c,theme){
  const key=theme?.id||'common';
  let sprite=courts.get(key);
  if(!sprite){
   const texture=window.ATSVisualAssets?.get('urban');
   if(!texture)return false;
   sprite=document.createElement('canvas');sprite.width=380;sprite.height=384;
   const p=sprite.getContext('2d');p.scale(2,2);p.translate(95,150);
   p.fillStyle='rgba(18,27,23,.34)';p.beginPath();p.ellipse(0,-4,81,38,0,0,Math.PI*2);p.fill();
   for(const side of [-1,1]){
    p.save();p.scale(side,1);
    // Two raised corner pavilions flank the gold clock.
    p.drawImage(texture,942,943,95,223,33,-108,51,119);
    p.restore();
   }
   art.draw(p,0,0,18,150,158);
   art.draw(p,15,0,39,103,88);
   for(const side of [-1,1]){
    p.save();p.translate(45*side,-49);p.transform(side,-.32,0,1,0,0);
    p.beginPath();p.moveTo(-6,0);p.lineTo(6,0);p.lineTo(6,26);p.lineTo(0,33);p.lineTo(-6,26);p.closePath();
    p.fillStyle=theme?.tint||'#a34f32';p.fill();p.strokeStyle='#e1b76b';p.lineWidth=1.3;p.stroke();
    p.translate(0,15);p.rotate(Math.PI/4);p.fillStyle='#ffda8b';p.fillRect(-2.5,-2.5,5,5);p.restore();
   }
   courts.set(key,sprite);
  }
  c.drawImage(sprite,-95,-150,190,192);return true;
 }
 function steam(c,x,y,time){
  const f=window.ATSVisualAssets?.manifest?.environment?.frames?.smoke;
  const image=f&&window.ATSVisualAssets.get(f.atlas);
  if(!image)return;
  c.save();
  const alpha=c.globalAlpha;
  for(let i=0;i<3;i++){
   const u=(time*.38+i/3)%1,size=21+u*40;
   c.globalAlpha=alpha*(1-u)*.55;
   c.drawImage(image,...f.rect,x-size*.5+u*16,y-size*.7-u*30,size,size);
  }
  c.restore();
 }
 art.court=court;art.cloth=cloth;art.steam=steam;
})();
