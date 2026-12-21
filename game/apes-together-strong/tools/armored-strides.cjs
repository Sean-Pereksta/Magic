/* Fitted armor retains the entire shoulder cap and each overlapping
 * fauld. Position the four branches under those plates, sampling the sole
 * from the specific suit's resting pose. Dimensions in 112-unit art space. */
'use strict';
const {link}=require('./stride-poses.cjs');
const species={ironback:'gorilla',shadowhand:'chimpanzee',emberwood:'orangutan'};
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));
const band=(x,y,w,along)=>[x+along*w,y];
function trace(source,n,row){
 // A fixed arch stops the search drifting to the far arm in profile.
 // Only contiguous pixels within the arch can contribute to the foot.
 const bottom=[];
 for(let x=0;x<n;x++){
  let y=n-1;
  while(y>42&&source[(row*n+y)*n+x]<105)y--;
  bottom.push(Math.round((y+1)*112/n));
 }
 return (guess,depth,r,lo,hi)=>{
  let seed=0,best=Infinity;
  const px=x=>(x+.5)*112/n;
  for(let i=0;i<n;i++){
   const x=px(i),y=bottom[i];
   if(x<lo||x>hi||y<depth-11)continue;
   const d=(x-guess)**2+.9*(y-depth)**2;
   if(d<best){seed=i;best=d}
  }
  if(best===Infinity)return [guess,depth,r];
  let a=seed,b=seed,peak=bottom[seed];
  while(px(a-1)>=lo&&bottom[a-1]>=peak-7){a--;peak=Math.max(peak,bottom[a])}
  while(px(b+1)<=hi&&bottom[b+1]>=peak-7){b++;peak=Math.max(peak,bottom[b])}
  while(a<b&&bottom[a]<peak-5)a++;
  while(b>a&&bottom[b]<peak-5)b--;
  const middle=clamp((px(a)+px(b))*.5,guess-4,guess+4);
  return [Math.round(middle),peak,clamp(Math.round((b-a+1)*56/n+1),r-1.6,r+1)];
 };
}
function limb(hip,knee,sole,r,lo,hi,back=0){
 const [ax,ay]=hip,[bx,by]=knee,[x,y,w]=sole;
 const h=y-(r>8?9:7),u=x+(bx-x)*.17+back;
 const d=r*.68;
 const shape=[
  [ax,ay-d],[ax-r*.73,ay-d*.72],band(ax,ay,r,-1),
  band(bx,by,r*1.06,-1),band(u,h,w+.7,-1),band(x,y-4,w+.4,-1),
  band(x,y,w-.4,-1),band(x,y+1,w*.63,-1),band(x,y+1,w*.63,1),
  band(x,y,w-.4,1),band(x,y-4,w+.4,1),band(u,h,w+.7,1),band(bx,by,r*1.1,1),band(ax,ay,r,1),
  [ax+r*.73,ay-d*.72]
 ];
 const polygon=shape.map(([i,j])=>[clamp(i,lo,hi),j].map(Math.round).join(' ')).join(' ');
 return link([ax,ay,bx,by,u,h,x,y,w*2],polygon);
}
function rig(name,alpha,n){
 const [,animal,kit]=name.split('-'),kind=species[animal]||animal;
 const royal=!!species[animal],big=kind==='gorilla'||kind==='orangutan';
 const long=kind==='gibbon',little=kind==='capuchin',orange=kind==='orangutan';
 const fancy=['sovereign','ironwood','glacier'].includes(kit);
 const cape=kit==='sovereign',broad=royal||big;
 const r=little?6.5:long?7.4:broad?10.4:8.8;
 const front=little?(fancy?38:44):long?32:big?28:33;
 const ankle=little?6:long?7:broad?8:7;
 const wrist=little?5.6:long?6.6:broad?8.3:7.6;
 const hand=fancy&&!little?3:0;
 const chest=little?70:royal||cape?74:broad?71:66;
 const top=little?59:long?45:48;
 const left=little?41:35;
 const frontMask=[8,3,105,3,103,top-5,90,top+2,78,top+3,72,chest-9,66,chest-3,
       56,chest+(cape?9:4),46,chest-3,41,chest-9,36,top+3,22,top+2,10,top-6].join(' ');
 const hip=little?65:long?59:55;
 const fore=little?62:long?48:49;
 const mid=little?78:long?66:68;
 const heart=long?60:little?70:66;
 const cap=little?76:long?73:70;
 const armY=little?82:long?70:71;
 const legY=little?81:74;
 // Line up the centre of each opening between the lower hanging plates.
 const f=Array.from({length:5},(_,row)=>trace(alpha,n,row));
 const root=little?38:long?34:31;
 const backX=little?34:long?29:25;
 const width=long?7:little?6.5:broad?9.6:8;
 const farX=little?85:long?88:broad?88:86;
 const nearX=animal==='shadowhand'?44:little?60:long?61:orange?51:52;
 const footX=little?33:long?34:kind==='mandrill'?26:31;
 const knuckleX=little||long?80:orange?77:kind==='gorilla'?79:74;
 const aft=little?31:long?24:24;
 const kneeX=animal==='shadowhand'?38:little?48:long?44:49;
 const mantle=little?73:(fancy||royal?79:70);
 const rearMask=[8,5,107,5,103,fore,89,fore+4,76,fore+6,74,mantle-6,67,mantle-4,
      56,mantle+(cape?6:1),45,mantle-4,39,mantle-7,36,fore+6,24,fore+4,9,fore].join(' ');
 const toeA=little?44:42,toeB=little?69:72;
 const p=[
  [frontMask,
   limb([left,top],[front-1,armY],f[0](front,99,wrist,11,47),r,8,little?53:46),
   limb([112-left,top],[113-front,armY],f[0](112-front,99,wrist,64,102),r,little?59:66,104)],
  [[7,4,105,4,103,fore,90,fore+3,77,fore+1,70,heart-4,62,heart+1,53,heart+2,
     44,heart+1,38,hip+1,26,hip+4,17,hip,11,hip-9].join(' '),
   limb([little?52:long?47:45,fore],[little?51:long?47:48,mid],f[1](nearX,99,wrist,39,73),r+.8,32,73),
   limb([little?73:long?68:78,fore+2],[farX-5,mid],f[1](farX,97,wrist,74,103),r*.9,63,105),
   limb([root,hip],[backX+1,legY],f[1](backX,long?90:94,ankle,10,39),width,10,41,-1)],
  [[4,3,107,3,107,fore-3,88,fore+2,80,fore+3,74,heart-8,65,heart,53,heart+3,
     46,heart+1,41,hip+5,26,hip+7,17,hip+4,10,hip-2].join(' '),
   limb([little?63:long?54:63,fore],[little?65:long?58:68,mid],
     f[2](knuckleX+hand,99,wrist,61,99),r+.45,little?51:long?42:47,104),
   null,
   limb([root+2,hip],[footX+4,legY],f[2](footX,97,ankle,10,46),width+1,8,49,-2)],
  [[5,5,107,5,104,fore-2,90,fore+4,79,fore+5,74,heart-5,65,heart,58,cap-3,40,cap,
    30,cap+(cape?9:0),23,cap-3,18,hip+7,11,hip].join(' '),
   limb([little?76:long?65:76,fore+1],[long?76:79,armY],
     f[3](long?94:88,98,wrist,74,105),r,60,110),
   null,
   limb([little?49:long?48:47,hip+2],[kneeX+3,legY],f[3](kneeX,99,ankle,36,65),width+1,31,68,-2),
   long?null:limb([root,hip+1],[aft,legY],f[3](aft,long?92:95,ankle,6,35),width*.94,7,37,-1)],
  [rearMask,
   null,null,
   limb([46,hip+6],[44,legY+2],f[4](toeA,99,ankle,33,54),width+1,32,56),
   limb([66,hip+6],[69,legY+2],f[4](toeB,99,ankle,59,81),width+1,56,82)]
 ];
 return {kind,parts:p};
}
module.exports=rig;
