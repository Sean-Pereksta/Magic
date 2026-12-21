/* Lighting in the local coordinate system of the dressed body. The frame,
   face, joints and hand-held items still use the same painted atlas. */
(()=>{
'use strict';
const ink=new Map();
function tile(w){
 const cv=document.createElement('canvas');cv.width=cv.height=w;return cv;
}
const pad=5;
function make(p,im,f,n){
 const w=n+2*pad,stamp=tile(w),mask=tile(w);
 const c=stamp.getContext('2d'),m=mask.getContext('2d');
 const id=p.atlas;
 const royal=p.king,metal=id.includes('armor-'),fire=id.includes('orangutan')||id.includes('emberwood');
 // Build a soft dark key line on the shady side, a fine warm rim on the
 // upper contour. A rear view has the same illumination as a front view.
 m.drawImage(im,f.x,f.y,f.w,f.h,pad,pad,n,n);
 m.globalCompositeOperation='source-in';
 m.fillStyle='#100e0c';m.fillRect(0,0,w,w);
 const edge=royal?1.47:1.04;
 c.globalAlpha=.24;
 for(let i=0;i<4;i++){
  const angle=i*Math.PI/2;
  c.drawImage(mask,Math.cos(angle)*edge,Math.sin(angle)*edge+.4);
 }
 const shine=m.createLinearGradient(0,0,0,w);
 shine.addColorStop(0,royal?'#fff2a2':metal?'#ffe8a5':'#ffcf76');
 shine.addColorStop(.46,metal?'#ffcf83cc':fire?'#ffbd69ba':'#e3a259c0');
 shine.addColorStop(1,'#d98d3200');
 m.fillStyle=shine;m.fillRect(0,0,w,w);
 c.globalAlpha=royal?.56:.36;
 c.drawImage(mask,p.mirror?.42:-.42,-.79);
 // Cut the painted body out of the ink. Keep the source silhouette,
 // jewelry, face and equipment visible inside its own contour.
 c.globalCompositeOperation='destination-out';c.globalAlpha=1;
 c.drawImage(im,f.x,f.y,f.w,f.h,pad,pad,n,n);
 // Over the actual fur only, light the shoulders and cool the underside.
 // Silver, sun-gold, bronze, leather and shadow sets have distinct bounces.
 m.globalCompositeOperation='copy';m.drawImage(im,f.x,f.y,f.w,f.h,pad,pad,n,n);
 m.globalCompositeOperation='source-in';
 const light=m.createLinearGradient(p.mirror?w:0,0,p.mirror?w*.65:w*.35,w);
 const bright=/glacier|basalt|tier3|age2/.test(id)?'#ccedff':
  /power|sovereign|suncrest|command/.test(id)?'#ffcb49':/shadow/.test(id)?'#b6d6da':
  /reedrunner|ironwood/.test(id)?'#e4ea83':fire?'#ff962b':'#ffcc77';
 light.addColorStop(0,bright+(metal?'62':'43'));
 light.addColorStop(.33,bright+(metal?'26':'1b'));
 light.addColorStop(.57,'#bb551000');light.addColorStop(1,'#07182045');
 m.fillStyle=light;m.fillRect(0,0,w,w);
 c.globalCompositeOperation='source-over';c.drawImage(mask,0,0);
 return stamp;
}
function finish(r,c,p,g,image,hero=false){
 if(!image||!g||!p.atlas||p.state==='death')return;
 const f=g.f;if(f.floor==null)return;
 const focus=p.king||hero||p.state==='climb';
 // Walking troops already have a fine in-frame contour. In a crowd
 // overlapping transparent canvases cost more than the full body layer.
 if(!focus&&(r.busyScene||r.detailLevel>=2||r.camera.zoom<.86||
    (p.stride&&r.camera.zoom<1.25)))return;
 const n=p.king?112:r.quality==='low'?60:88;
 const key=p.atlas+'/'+p.row+'/'+p.column+'/'+Number(p.mirror)+'/'+n;
 let cv=ink.get(key);
 if(!cv){
  // The PNG shadow-filter fallback re-rasterized a whole sheet for each
  // uncached pose. Always draw the dressed body at its original resolution
  // and amortize only the optional rim pass.
  if(r._edgeBudget<=0&&!p.king)return;
  if(r._edgeBudget>0)r._edgeBudget--;
  cv=make(p,image,f,n);
  const limit=r.quality==='low'?280:640;
  while(ink.size>=limit)ink.delete(ink.keys().next().value);
  ink.set(key,cv);
 }
 const dx=pad*g.width/n,dy=pad*g.height/n;
 c.save();c.globalAlpha*=.82;
 c.drawImage(cv,g.x-dx,g.y-dy,g.width+2*dx,g.height+2*dy);c.restore();
}
let softShadow;
function shadow(c,g){
 // Both broad occlusion and pressure marks sit underneath the measured
 // sole/knuckle at the current stride, including on compact armor sheets.
 if(!g.contacts.length)return;
 const k=g.unit,dist=(g.f.anchorY-g.f.floor)*k;
 const x=g.shadowX,y=-dist-.034*g.height,w=Math.max(g.width*.245,g.shadowWidth+.022*g.width);
 const h=Math.max(4,g.height*.102);
 if(!softShadow){
  softShadow=tile(64);
  const brush=softShadow.getContext('2d'),soft=brush.createRadialGradient(32,32,1,32,32,32);
  soft.addColorStop(0,'#080f11b8');soft.addColorStop(.59,'#07110f83');soft.addColorStop(1,'#06101200');
  brush.fillStyle=soft;brush.fillRect(0,0,64,64);
 }
 c.drawImage(softShadow,x-w,y-h,2*w,2*h);
 for(const foot of g.contacts){
  const fw=foot.width*.83+2.3,fh=Math.max(2.3,g.width*.044);
  c.drawImage(softShadow,foot.x-fw,foot.y-.15-fh,fw*2,fh*2);
 }
}
// A champion's small insignia is personal. All royal regalia, including
// the crown, shoulders and mantle, is already part of the painted body.
function honors(c,a,p,slot,g){
 if(p.king||!a.champion||p.human||a.hp<=0||g?.f.top==null||
    !(p.stride||['idle','injured','prepare'].includes(p.state)))return;
 const art=window.ATSProvinceArt;
 if(!art?.source('honors'))return;
 const row=Math.min(4,p.row),step=p.stride?.push||0;
 const x=slot*([-.175,-.072,.086,.113,-.149][row]+step*.009);
 const y=g.y+g.f.top*g.unit+slot*(p.rear?.286:.267);
 const size=slot*(a.species==='gibbon'||a.species==='capuchin'?.099:.116);
 c.save();c.translate(x,y);c.rotate(-.07*step);
 if(!a.champion.prisonChampion){
  art.draw(c,'ribbon',0,0,size*1.38,size*1.26,.35);
 }
 art.draw(c,'badge',0,0,size,size,.54);
 c.restore();
}
window.ATSPrimateLight={finish,shadow,honors,size:()=>ink.size};
})();
