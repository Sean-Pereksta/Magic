/* Individual coats. Reuse a painted pose among animals with the same
   markings. No per-actor textures, random draws or save-format changes. */
(()=>{
 'use strict';
 const ramps={
  // Seven luminance stops per coat, from the contact shadows to sunlit hair.
  gorilla:[
   '07070e 13131a 25212b 3e3c47 66626e a69c94 ffe8c4',
   '120c0c 291816 4e2d22 7e4c32 b18158 d3b389 fff2cd',
   '080b0e 192029 3a474d 68757c 96a6ae d0d5cc fff9dc',
   '100f14 312c2b 6b5b50 b49d86 d6c5a9 f6e6cf fffdec'],
  chimpanzee:[
   '0a0808 191313 261e1b 463229 725141 b58e6a ffeabb',
   '140e0a 342016 684025 a3663c d19054 eabe84 fff1b8',
   '080a0f 181b21 30363e 544f4f 99897a cdb49a fff4df',
   '100f0a 34281a 786047 b59668 e2bc87 f7dba9 fffbe6'],
  orangutan:[
   '0a0506 210d0b 482018 792d15 a04c20 d3853d ffdec0',
   '180c05 481c06 8b3809 cd670c eea22f ffcc6c fff4c0',
   '120708 360e0b 73190c af2912 e7571b ff9e4e ffe3a8',
   '170e0b 442219 824732 c27d53 e2ae7e f5d1a3 fff8d9'],
  gibbon:[
   '070708 141214 201d20 30292a 443731 725b47 d6b78b',
   '0f0906 23160e 482713 6a3c1a a2622b d99143 f7d089',
   '090b0d 14181b 232931 384148 676e71 989a96 e1d9bf',
   '100e0b 281c16 5f4835 9a7854 c7ab80 e5d4b0 fff4d4'],
  mandrill:[
   '090907 14150f 252717 424326 67663d aba057 f3dd97',
   '110a05 331609 652d0f a25118 d5851e f6bb47 fff1a8',
   '080a0d 171a20 2c343b 4a5860 79858a a7b0b0 f0e5cf',
   '0e0c0b 332119 664632 a68357 d6b678 f3daa2 fffadd'],
  capuchin:[
   '080609 141216 211b1b 332726 524236 9c7956 fae4b7',
   '130b06 39180b 722c0d a85521 d38944 f5c57e fff4c4',
   '0b0a0b 212427 43454a 6a6c6d a3a097 d3c4ac fff5d8',
   '0e0b07 342515 725632 b98f51 e7c582 f8dfaa fffeeb']
 };
 const curves={},stops=[0,32,64,105,155,205,255];
 function table(ramp){
  const rgb=ramp.split(' ').map(s=>parseInt(s,16)),lut=new Uint8Array(768);
  for(let x=0,i=1;x<256;x++){
   if(x>stops[i])i++;
   const t=(x-stops[i-1])/(stops[i]-stops[i-1]);
   for(let k=0;k<3;k++){
    const u=16-k*8;
    lut[x*3+k]=Math.round(((rgb[i-1]>>u)&255)*(1-t)+((rgb[i]>>u)&255)*t);
   }
  }
  return lut;
 }
 for(const [kind,list] of Object.entries(ramps))curves[kind]=list.map(table);
 const profiles=new WeakMap(),tiles=new Map(),scratch=new Map();
 const pixelBudget=11*1024*1024;
 let pixels=0,hits=0,misses=0;
 function profile(a){
  if(!a||a.id==='king'||!Object.hasOwn(curves,a.species)||!Number.isInteger(a.coatVariant))return null;
  const subject=a._strideActor||a;
  let v=profiles.get(subject);
  if(!v||v.fur!==a.fur||v.variant!==a.coatVariant||v.kind!==a.species||v.id!==a.id){
   const n=ATSUtil.hash(String(a.id||'')),fur=Number.isFinite(a.fur)?a.fur:(n%217)/217;
   const style=(a.coatVariant+Math.floor(5*fur))%5;
   // Build is independent of pigmentation, absolute body size and equipment.
   const girth=(n%101-50)*.00215,stature=((n>>>12)%97-48)*.00088;
   v={id:a.id,kind:a.species,variant:a.coatVariant,fur:a.fur,style,
      width:1+girth,height:1+stature-.31*girth};
   profiles.set(subject,v);
  }
  return v;
 }
 function canvas(w,h){
  if(typeof OffscreenCanvas==='function')return new OffscreenCanvas(w,h);
  const cv=document.createElement('canvas');cv.width=w;cv.height=h;return cv;
 }
 // Model coordinates for the brow and muzzle, measured on the 112-unit
 // turnaround. The same offsets apply to compact and full equipment.
 const faces={
  gorilla:   [[60,36,27,34],[77,35,24,32],[88,33,23,30]],
  chimpanzee:[[60,34,30,32],[70,31,26,30],[83,34,24,27]],
  orangutan: [[59,39,37,42],[74,35,32,41],[84,34,26,36]],
  gibbon:    [[57,30,31,28],[70,28,26,25],[81,28,23,25]],
  mandrill:  [[57,38,35,46],[77,38,30,43],[83,38,28,44]],
  capuchin:  [[56,50,33,31],[72,44,25,24],[81,42,24,23]]
 };
 const helms={
  gorilla:   [[57,15],[70,15],[80,15],[79,15],[57,15]],
  chimpanzee:[[57,15],[67,16],[74,22],[75,15],[57,15]],
  orangutan: [[57,15],[70,16],[78,15],[72,15],[57,15]],
  gibbon:    [[57,15],[65,15],[70,15],[66,15],[57,15]],
  mandrill:  [[57,15],[70,15],[79,15],[77,15],[57,15]],
  capuchin:  [[57,34],[70,31],[76,29],[71,27],[57,29]]
 };
 const offset={gorilla:0,chimpanzee:6,orangutan:12,gibbon:18,mandrill:24,capuchin:30};
 function details(c,size,f,kind,style,row,col,gear,atlas,pixels){
  if(!gear&&row>2||col>23||gear&&!/-(tier2|tier3)(-compact)?$/.test(atlas))return;
  const im=window.ATSProvinceArt?.source('lineages');if(!im||!faces[kind])return;
  const s=f.scale||1,phase=col&&col<=12?Math.sin((col-1)*Math.PI/6):0;
  const x=f.anchorX*112/f.w+1.15*phase,y=f.anchorY*112/f.h+1.6*phase*phase;
  function place(id,cx,cy,w,h){
   const k=size/112;
   c.drawImage(im,id%6*96,Math.floor(id/6)*96,96,96,(x+(cx-56-w*.5)*s)*k,
      (y+(cy-100-h*.5)*s)*k,w*s*k,h*s*k);
  }
  c.save();c.globalCompositeOperation='source-atop';
  if(!gear){
   const [u,v,w,h]=faces[kind][row];
   // Keep relaxed traveling expressions. An open-jawed roar is used
   // only at contact and during the outstretched rally/throw sequence.
   const roar=kind==='chimpanzee'&&col>=15&&col<=20;
   const older=kind==='chimpanzee'?!roar:style===3||style===4;
   const dark=style===1||style===3;
   if(kind!=='chimpanzee'||roar||!dark){
    const variant=kind==='gibbon'||kind==='capuchin'?!dark:older;
    c.globalAlpha=.96;
    place(offset[kind]+(variant?3:0)+row,u,v,w,h);
   }
  }else{
   // The first appearance keeps the plain issue helmet. Other soldiers
   // display a small feather fan, horned brow, brush or gilded comb.
   const core=kind==='capuchin';
   if(!core||row!==4){
    const [u,v]=helms[kind][row],side=row!==0&&row!==4;
    const crest=style-1,id=36+crest*3+(side?1:row===4?2:0);
    const w=(side?[21,17,22,17]:[16,28,17,23])[crest];
    const h=[16,14,14,14][crest];
    // Anchor the socket itself to the painted helmet in THIS pose. A
    // borrowed idle height makes a plume hover as the wearer takes a step.
    // Side views have the base near the right edge of the artwork.
    const k=size/112,scale=s*k;
    const aim=(x+(u-56)*s)*k,top=(y+(v-100)*s)*k;
    const radius=Math.max(2,Math.round(6*scale));
    const left=Math.max(1,Math.round(aim)-radius);
    const right=Math.min(size-2,Math.round(aim)+radius);
    const low=Math.max(0,Math.floor(top-(core?8:12)*scale));
    const high=Math.min(size-2,Math.ceil(top+19*scale));
    let score=Infinity,socket=0,ridge=0;
    for(let i=left;i<=right;i++){
     for(let j=low;j<=high;j++){
      const a=(j*size+i)*4+3;
      if(pixels[a]<142||pixels[a+4]+pixels[a-4]<185||pixels[a+size*4]<140)continue;
      const d=j+Math.abs(i-aim)*.68;
      if(d<score){score=d;socket=i+.5;ridge=j+.5}
      break;
     }
    }
    if(score<Infinity){
     const dx=w*scale,dy=h*scale,origin=side?[.79,.70,.80,.80][crest]:.5;
     const seat=ridge+Math.max(1,[3,5,3,4][crest]*scale);
     c.globalCompositeOperation='source-over';c.globalAlpha=1;
     c.drawImage(im,id%6*96,Math.floor(id/6)*96,96,96,socket-dx*origin,seat-dy*.94,dx,dy);
    }
   }
  }
  c.restore();
 }
 function tint(image,f,kind,style,row,col,gear,atlas,size){
  const w=size,h=size,key=w*1024+h;
  let c=scratch.get(key);
  if(!c){
   c=canvas(w,h).getContext('2d',{willReadFrequently:true});
   if(scratch.size>=6)scratch.delete(scratch.keys().next().value);
   scratch.set(key,c);
  }
  c.globalCompositeOperation='copy';c.drawImage(image,f.x,f.y,f.w,f.h,0,0,w,h);
  const pixels=colorize(c,w,h,kind,style,row,gear,atlas);
  details(c,w,f,kind,style,row,col,gear,atlas,pixels);
  if(c.canvas.transferToImageBitmap)return c.canvas.transferToImageBitmap();
  const result=canvas(w,h);result.getContext('2d').drawImage(c.canvas,0,0);return result;
 }
 function colorize(c,w,h,kind,style,row,gear,atlas){
  const block=c.getImageData(0,0,w,h),data=block.data,lut=curves[kind][style-1];
  const front=row<3,cap=kind==='capuchin',man=kind==='mandrill',pale=kind==='gibbon',
    ginger=kind==='orangutan',px=112/w,py=112/h;
  // Preserve the muzzle and the mandrill's brilliant nose and rump. Feather
  // the hood into the dorsal guard hairs, leaving darker forearms and feet.
  const headX=[56,72,85][row]||0,headY=cap?48:man?40:pale?35:37;
  const open=/-tier1(-compact)?$/.test(atlas),sleeveless=pale&&(open||/-tier2(-compact)?$/.test(atlas));
  const strength=[0,-.25,.065,-.125,.16][style];
  for(let y=0,i=0;y<h;y++){
   const v=y*py,dy=(v-headY)/(cap?14:16),skin=Math.max(0,Math.min(1,(94-v)*.12));
   const mane=Math.max(0,Math.min(1,(67-v)*.03));
   for(let x=0;x<w;x++,i+=4){
    if(!data[i+3])continue;
    const r=data[i],g=data[i+1],b=data[i+2],u=x*px;
    const lum=(77*r+150*g+29*b)>>8;
    if(man&&(b>r*.90||b>g*1.25||r>g*2.25))continue;
    let a=skin;
    const dx=(u-headX)/(cap?12:13),rho=front?dx*dx+dy*dy:5;
    if(gear){
     // Restrict changes to the open face, bare forelimbs and exposed tails.
     // The gorilla cuirass has a dark fur collar, gibbons have bare arms.
     if(cap&&v<34&&r>g&&g>b&&lum<122)a=.8;
     else if(sleeveless){
      // Smoothly isolate light fur, preserving leaf green and brass. Hard
      // RGB cuts leave conspicuous specks along the seams of a leather vest.
      const warm=Math.min(1,(r-g+6)/15,(g-b+2)/22,(58-r+g)/21);
      const area=Math.min(1,(v-35)/11,(84-v)/13,(lum-75)/76);
      a=.81*Math.max(0,warm)*Math.max(0,area);
     }
     else if(open&&kind==='gorilla'&&v<67&&v>17&&r-g<29&&b>g*.74&&lum<157)a=.88;
     else if(open&&ginger&&v<72&&r>g*1.67&&g>1.29*b&&Math.abs(u-55)>22)a=.68;
     else a=0;
    }else{
     if(cap&&lum>140)a*=.36;
     // Guard hairs fade into the flanks. A lighter bib or a dark hood
     // follows the local fur grain rather than a hard painted edge.
     if(style===4)a*=.52+.48*mane;
     if(style===3&&v>62)a*=.85;
    }
    let shade=0;
    if(rho<1.95){
     a*=Math.min(1,.04+Math.max(0,rho-.55)*.8);
     if(!man&&lum>27&&lum<208){
      const middle=Math.max(0,1-rho/(gear?.67:1.72));
      shade=middle*strength*Math.min(lum*1.45,217-lum);
     }
    }
    if(!a&&!shade)continue;
    const j=lum*3;
    a*=pale?.98:ginger?.93:.90;
    data[i]=r+(lut[j]-r)*a+shade;data[i+1]=g+(lut[j+1]-g)*a+shade;data[i+2]=b+(lut[j+2]-b)*a+shade;
   }
  }
  c.putImageData(block,0,0);return data;
 }
 function tile(p,image,f,row=p.row,col=p.column){
  const look=p.coat;
  if(!look?.style||!p.atlas.startsWith('march-')||p.human||p.king)return null;
  const gear=p.atlas!=='march-'+look.kind;
  // A compact fallback has a different ID and dimensions from a fully
  // decoded outfit. Never retain a reference to the parent image.
  // At field scale these are 37-58 physical pixels across. Keep enough
  // of the working set for every heading and coat, including both feet.
  const size=p.fieldCoat?Math.min(64,f.w):f.w;
  const id=p.atlas+'|'+row+'|'+col+'|'+look.style+'|'+size;
  let bit=tiles.get(id);
  if(bit){
   hits++;tiles.delete(id);tiles.set(id,bit);return bit;
  }
  bit=tint(image,f,look.kind,look.style,row,col,gear,p.atlas,size);
  const n=size*size;
  while(tiles.size&&(pixels+n>pixelBudget||tiles.size>=2780)){
   const first=tiles.keys().next().value,old=tiles.get(first);
   pixels-=old.width*old.height;tiles.delete(first);old.close?.();
  }
  pixels+=n;misses++;tiles.set(id,bit);return bit;
 }
 window.ATSCoats={profile,tile,stats:()=>({count:tiles.size,pixels,pixelBudget,hits,misses})};
})();
