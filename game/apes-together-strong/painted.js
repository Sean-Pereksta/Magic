/* Shared, trimmed painted frames. All positions use the centre of the footprint. */
(()=>{
 const names=['canopy','reed','frost','slate','ash','orchard','bamboo'],icons=new Map();
 function frame(i){
   const a=window.ATSVisualAssets,im=a?.get('ascendant'),r=a?.manifest?.ascendant?.frames[i];
   return im&&r?{im,r}:null;
 }
 function draw(c,i,x,y,w,h){
   const f=frame(i);if(!f)return false;
   const [u,v,a,b]=f.r,k=Math.min(w/a,h/b);
   c.drawImage(f.im,u,v,a,b,x-a*k/2,y-b*k,a*k,b*k);return true;
 }
 function icon(i){
   if(icons.has(i))return icons.get(i);
   const canvas=document.createElement('canvas');canvas.width=canvas.height=112;
   if(!draw(canvas.getContext('2d'),i,56,110,110,108))return '';
   const url=canvas.toDataURL();icons.set(i,url);return url;
 }
 function actor(c,a,p,time,reduced,fall){
   const row=names.indexOf(a.frontier);if(row<0)return false;
   const col=[2,1,0,1,2,3,4,3][p.direction],f=frame(25+5*row+col);if(!f)return false;
   const [x,y,w,h]=f.r,H=row===3?64:55,W=w*H/h;
   c.save();
   if(fall!=null){c.rotate(fall*1.54);c.scale(1,1-.23*Math.abs(fall))}
   const gait=!reduced&&fall==null&&a.moving?Math.sin(time*10+(a.phase||0)):0;
   if(!reduced&&p.state==='fire')c.translate(-3*(1-p.phase),0);
   if(!gait)c.drawImage(f.im,x,y,w,h,-W/2,-H,W,H);
   else{
     // Plant alternate feet while the shoulders rise and fall. Keep the
     // hip seam fixed and use the same directional painting through hits.
     const hip=Math.floor(h*.72),upper=hip*H/h,dy=-Math.abs(gait)*1.45;
     c.drawImage(f.im,x,y,w,hip,-W/2,-H+dy,W,upper+.35);
     for(let j=0;j<2;j++){
       const left=j?Math.floor(w/2):0,sw=j?w-left:Math.floor(w/2),stride=gait*(j?1:-1);
       c.save();c.translate(-W/2+left*W/w,-H+upper+dy);
       c.transform(1,0,stride*(col===2?.24:.09),1,0,0);
       c.drawImage(f.im,x+left,y+hip,sw,h-hip,0,0,sw*W/w,H-upper-dy-Math.max(0,stride)*3);c.restore();
     }
   }
   c.restore();return true;
 }
 window.ATSPainted={draw,icon,actor,names};
})();
