/* A north-up miniature of the explored world. The surface is sampled from
   deterministic terrain only. No object queries or chunk loads during a pan. */
(()=>{
'use strict';
const clamp=(x,min,max)=>Math.min(max,Math.max(min,x));
const land={
 forest:[60,106,68],farmland:[143,137,70],rocky:[90,105,92],
 wetland:[44,99,90],ruins:[119,111,84]
};
const trees=['oak','conifer','fig','ancient','oak','conifer'];
const posts={
 communications:'radio',research:'control',experimental:'control',transport:'garage',
 logging:'tent',hunter:'tent',checkpoint:'guardhouse',prison:'prison',detention:'prison',
 armoredDepot:'depot',forwardBase:'barracks',regionalCommand:'command',town:'lodge'
};
function tile(size){
 const canvas=document.createElement('canvas');
 canvas.width=canvas.height=size;
 return canvas;
}
function stroke(c,path,color,width){
 c.strokeStyle=color;c.lineWidth=width;c.stroke(path);
}
function ellipse(c,x,y,rx,ry,color){
 c.beginPath();c.ellipse(x,y,rx,ry,0,0,Math.PI*2);c.fillStyle=color;c.fill();
}
function art(name){
 const assets=window.ATSVisualAssets,manifest=assets?.manifest;
 const frame=manifest?.settlements?.frames[name]||manifest?.environment?.frames[name];
 const im=frame&&assets.get(frame.atlas);
 return im?{im,rect:frame.rect}:null;
}
class Landscape {
 constructor(){this.reset()}
 reset(){
  this.sprites=new Map();this.pattern=null;this.raster=null;
 }
 // Reduce the original 512-pixel paintings once so the smallest canopies
 // and rooflines keep their shapes on both standard and high DPI screens.
 sprite(name){
  if(this.sprites.has(name))return this.sprites.get(name);
  const source=art(name);if(!source)return null;
  const canvas=tile(64),c=canvas.getContext('2d');
  c.imageSmoothingQuality='high';
  c.drawImage(source.im,...source.rect,0,0,64,64);
  this.sprites.set(name,canvas);return canvas;
 }
 ground(c,atlas,visible,x0,y0,step){
  const cols=Math.ceil(atlas.w/step)+5,rows=Math.ceil(atlas.h/step)+5;
  const left=Math.floor(-x0/step)-2,top=Math.floor(-y0/step)-2;
  // The pixels are terrain samples, not screen pixels. Bilinear scaling
  // blends the biomes without ever painting beyond the discovery stencil.
  const raster=this.raster??=tile(1);
  if(raster.width!==cols)raster.width=cols;
  if(raster.height!==rows)raster.height=rows;
  const brush=raster.getContext('2d'),image=brush.createImageData(cols,rows),pixels=image.data;
  for(const p of visible){
   const i=4*((p.y-top)*cols+(p.x-left)),tone=land[p.biome]||land.forest;
   const light=((p.seed>>>8)&31)-16;
   pixels[i]=tone[0]+light;pixels[i+1]=tone[1]+light;pixels[i+2]=tone[2]+light*.74;pixels[i+3]=255;
  }
  brush.putImageData(image,0,0);
  c.fillStyle='#183831';c.fillRect(0,0,atlas.w,atlas.h);
  c.imageSmoothingEnabled=true;
  c.drawImage(raster,x0+left*step,y0+top*step,cols*step,rows*step);
  if(!this.pattern){
   const source=art('meadow');
   if(source){
    const im=tile(192);
    im.getContext('2d').drawImage(source.im,...source.rect,0,0,192,192);
    this.pattern=c.createPattern(im,'repeat');
   }
  }
  if(this.pattern){
   const u=clamp(step*5,80,256);
   c.save();c.translate(x0%u,y0%u);c.scale(u/192,u/192);
   c.globalAlpha=.26;c.fillStyle=this.pattern;
   c.fillRect(-192,-192,atlas.w*192/u+384,atlas.h*192/u+384);c.restore();
  }
 }
 relief(c,visible,x0,y0,step){
  if(step<5)return;
  for(const p of visible){
   const x=x0+p.x*step,y=y0+p.y*step,b=p.biome;
   let seed=p.seed;
   const rand=()=>((seed=Math.imul(seed,1664525)+1013904223>>>0)/4294967296);
   if(b==='farmland'&&step>=12&&p.seed%3){
    c.save();c.translate(x+step*.5,y+step*.5);c.rotate((p.seed%5-2)*.075);
    c.fillStyle=p.seed%2?'#d8af5a38':'#69783777';
    c.fillRect(-step*.45,-step*.43,.9*step,.86*step);
    c.fillStyle='#463c203e';
    for(let i=0;i<6;i++)c.fillRect(-step*.38,step*(i*.136-.36),step*.76,step*.042);
    c.restore();
   }
   // Larger scales add fine detail without changing the position of the
   // first grove. Sparse cells break up forest into glades and ridges.
   const density=b==='forest'?1:b==='wetland'?.62:b==='rocky'?.75:.19;
   const budget=clamp(step*step/315,.075,38)*density*(.25+(seed&255)/164);
   const n=Math.floor(budget+rand());
   for(let i=0;i<n;i++){
    const u=rand(),v=rand(),size=clamp(step*.64,7,32)*(.66+rand()*.65);
    const name=b==='rocky'&&rand()<.76?'mossRock':b==='ruins'&&rand()<.72?'rubble':
      b==='wetland'&&rand()<.6?'fern':trees[Math.floor(rand()*trees.length)];
    const im=this.sprite(name);
    if(!im)continue;
    const px=x+u*step,py=y+v*step;
    c.drawImage(im,px-size*.5,py-size*.62,size,size);
   }
  }
 }
 // Follow the simulation's curved roads, river channels and crossings.
 network(c,atlas,x0,y0,z){
  const world=atlas.owner;
  if(!world._roadInfo||!world._riverInfo||z<.006)return;
  const x1=-x0/z,x2=(atlas.w-x0)/z,y1=-y0/z,y2=(atlas.h-y0)/z;
  const roads=new Path2D(),span=Math.max(100,16/z);
  for(let x=560+Math.ceil((x1-660)/1536)*1536;x<=x2+100;x+=1536){
   const path=new Path2D();
   for(let y=y1-span;y<=y2+span;y+=span)path.lineTo(x0+world._roadInfo(x,y).x*z,y0+y*z);
   roads.addPath(path);
  }
  for(let y=120+Math.ceil((y1-220)/1536)*1536;y<=y2+100;y+=1536){
   const path=new Path2D();
   for(let x=x1-span;x<=x2+span;x+=span)path.lineTo(x0+x*z,y0+world._roadInfo(x,y).y*z);
   roads.addPath(path);
  }
  c.lineJoin='round';
  const width=clamp(33*z,1.4,22);
  stroke(c,roads,'#342c1fa8',width+2);
  stroke(c,roads,'#9a8055',width);
  stroke(c,roads,'#e7c5906b',width*.48);
  if(width>6)stroke(c,roads,'#977a51',width*.25);
  for(let row=Math.ceil((y1-1550)/2304);row*2304+1090<y2;row++){
   const axis=row*2304+1320,river=new Path2D(),lower=[],glints=new Path2D(),shore=new Path2D();
   const stride=Math.max(48,10/z);
   for(let i=Math.floor(x1/stride)-1;i<=Math.ceil(x2/stride)+1;i++){
    const x=i*stride,info=world._riverInfo(x,axis);
    const px=x0+x*z,py=y0+info.centerY*z,r=Math.max(1.2,info.width*z);
    river.lineTo(px,py-r);shore.lineTo(px,py-r*.86);lower.push(px,py+r);
    const wave=py+Math.sin(i*3.73)*r*.62;
    glints.moveTo(px,wave);glints.lineTo(px+stride*z*.53,wave+Math.sin(i)*r*.09);
   }
   for(let i=lower.length-2;i>=0;i-=2)river.lineTo(lower[i],lower[i+1]);
   river.closePath();
   stroke(c,river,'#193629bf',clamp(33*z,3,16));
   stroke(c,river,'#9caa72',clamp(14*z,1.2,10));
   c.fillStyle='#27657b';c.fill(river);
   stroke(c,river,'#52a69b',clamp(10*z,.8,8));
   stroke(c,shore,'#b8debb91',clamp(4*z,.5,2));
   stroke(c,glints,'#92d9dc8a',clamp(3*z,.6,1.5));
   if(z<.027||!world.crossing)continue;
   for(let j=Math.ceil((x1-740)/768);560+j*768<=x2+180;j++){
    const crossing=world.crossing(row,j),x=x0+crossing.x*z,y=y0+crossing.minY*z;
    const w=clamp(crossing.width*z*.67,3,36),h=(crossing.maxY-crossing.minY)*z;
    if(crossing.type==='ford'){
     c.fillStyle='#afdbbc34';c.fillRect(x-w/2,y,w,h);
     for(let k=1;k<=5;k++)ellipse(c,x+(k%2-.5)*w*.35,y+h*k/6,w*.16,w*.067,'#c0c2a8');
     continue;
    }
    c.fillStyle='#2f2a26';c.fillRect(x-w/2-1,y-1,w+2,h+2);
    c.fillStyle=crossing.type==='stone'?'#b1ad94':'#b78d59';c.fillRect(x-w/2,y,w,h);
    c.fillStyle='#453123a6';
    if(w>4)for(let v=1;v<h;v+=Math.max(2,h/12))c.fillRect(x-w/2,y+v,w,.8);
    c.fillStyle='#e2cd92';c.fillRect(x-w/2,y,1,h);c.fillRect(x+w/2-1,y,1,h);
   }
  }
 }
 terrain(c,atlas){
  const z=atlas.camera.z,step=atlas.cell*z,origin=atlas.point({x:0,y:0});
  const {x:x0,y:y0}=origin,visible=[],mask=new Path2D();
  const coarse=step<3;
  for(const p of atlas.cells){
   const px=p.x*step+x0,py=p.y*step+y0;
   if(px+step<0||py+step<0||px>atlas.w||py>atlas.h)continue;
   p.biome??=atlas.owner.terrain((p.x+.5)*atlas.cell,(p.y+.5)*atlas.cell).biome||'forest';
   if(coarse){
    const rgb=land[p.biome]||land.forest;
    c.fillStyle='rgb('+rgb.join(',')+')';c.fillRect(px,py,step,step);continue;
   }
   visible.push(p);
  }
  if(!visible.length)return;
  // Merge adjacent cells so clipping the vegetation stays inexpensive.
  visible.sort((a,b)=>a.y-b.y||a.x-b.x);
  for(let i=0;i<visible.length;i++){
   const {x,y}=visible[i];
   while(i+1<visible.length&&visible[i+1].y===y&&visible[i+1].x===visible[i].x+1)i++;
   mask.rect(x0+x*step,y0+y*step,(visible[i].x-x+1)*step,step);
  }
  c.save();c.clip(mask);
  this.ground(c,atlas,visible,x0,y0,step);
  this.relief(c,visible,x0,y0,step);
  this.network(c,atlas,x0,y0,z);
  c.restore();
 }
 draw(c,pin,game,zoom){
  const {x,y,color,p,selected}=pin,town=pin.kind==='town';
  if(!town&&pin.kind!=='site')return false;
  const tier=town?window.ATSMetropolis?.info(p)?.tier||0:0;
  const city=!town&&p.city,large=town?p.population>=100||tier>=2:!!city;
  const size=clamp(19+Math.sqrt(zoom)*49,24,51)*(large?1.05:town?.9:.77);
  const key=town?(large?'warLodge':p.population>=40?'lodge':'hut'):
   p.cleared?'rubble':posts[p.type]||(p.military?'command':'guardhouse');
  const central=this.sprite(key);
  if(!central)return false;
  c.save();c.translate(x,y);
  const r=size*.53;
  ellipse(c,0,r*.28,r*1.14,r*.70,'#0c181be0');
  ellipse(c,0,r*.25,r*1.08,r*.62,color+'4d');
  c.lineWidth=selected?2.5:1.2;c.strokeStyle=color;c.stroke();
  if(selected){
   ellipse(c,0,0,r+5,r+5,color+'21');
   c.strokeStyle='#ffe6a0';c.lineWidth=1.5;c.stroke();
  }
  const piece=(name,dx,dy,w)=>{
   const im=this.sprite(name);
   if(im)c.drawImage(im,(dx-w/2)*size,(dy-w)*size,w*size,w*size);
  };
  if(city&&!p.cleared&&window.ATSCityArt?.draw(c,1,-size*.28,size*.23,size*.62,size*.82)){
   ATSCityArt.draw(c,2,size*.27,size*.28,size*.58,size*.65);
   ATSCityArt.draw(c,0,0,size*.35,size*.97,size*.98);
  }else if(tier&&window.ATSPainted?.draw(c,(tier-1)*5+4,-size*.34,size*.15,size*.43,size*.68)){
   ATSPainted.draw(c,(tier-1)*5+1,size*.33,size*.26,size*.54,size*.59);
   ATSPainted.draw(c,(tier-1)*5,0,size*.38,size*.91,size*.97);
  }else{
   if(!p.cleared&&(large||town||p.tier>=3)){
    piece(town?'lookout':'watchtower',-.31,.17,.54);
    piece(town?'hut':'depot',.34,.3,.52);
   }
   c.drawImage(central,-size*.48,-size*.54,size*.96,size*.96);
  }
  if(!p.cleared){
   const u=r*.62,v=-r*.42;
   c.fillStyle='#221f18';c.fillRect(u-1,v-10,2,14);
   c.fillStyle='#fae1a2';c.fillRect(u-1,v-10,1,14);
   c.beginPath();c.moveTo(u,v-10);c.lineTo(u+10,v-8);c.lineTo(u+7,v-5);
   c.lineTo(u+9,v-2);c.lineTo(u,v-3);c.closePath();c.fillStyle=color;c.fill();
   c.strokeStyle='#142420';c.lineWidth=.9;c.stroke();
  }
  c.restore();return true;
 }
}
window.ATSRulerLandscape=Landscape;
})();
