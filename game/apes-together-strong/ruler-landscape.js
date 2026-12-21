/* An upright miniature of the explored world. The surface is sampled from
   deterministic terrain only. No object queries or chunk loads during a pan. */
(()=>{
'use strict';
const clamp=(x,min,max)=>Math.min(max,Math.max(min,x));
const land={
 forest:[60,106,68],farmland:[143,137,70],rocky:[90,105,92],
 wetland:[44,99,90],ruins:[119,111,84]
};
const artSet=window.ATSProvinceArt;
function jitter(x,y,s=0){
 let v=Math.imul(x,73856093)^Math.imul(y,19349663)^Math.imul(s,83492791);
 v=Math.imul(v^v>>>16,0x7feb352d);v=Math.imul(v^v>>>15,0x846ca68b);
 return ((v^v>>>16)>>>0)/4294967296;
}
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
  this.sprites=new Map();this.raster=null;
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
  // A common anchored tree line ties the cells together. Preserve the
  // distribution of rocky, marshy and open districts under the canopy.
  // The texture's tree line always grows upward, even with a rotated map.
  const cs=Math.cos(this.bearing),sn=Math.sin(this.bearing);
  const dx=x0-atlas.w/2,dy=y0-atlas.h/2;
  c.save();c.translate(atlas.w/2,atlas.h/2);c.rotate(-this.bearing);
  const side=Math.max(atlas.w,atlas.h)*1.42;
  c.translate(-side/2,-side/2);
  artSet?.texture(c,'jungle',dx*cs-dy*sn+side/2,dx*sn+dy*cs+side/2,side,side,clamp(step*10,470,1150),.9);
  c.restore();
  c.globalAlpha=.13;c.drawImage(raster,x0+left*step,y0+top*step,cols*step,rows*step);
  c.globalAlpha=1;
 }
 scenery(c,name,x,y,w,h,anchor){
  if(!artSet)return false;
  c.save();c.translate(x,y);c.rotate(-this.bearing);
  const drawn=artSet.draw(c,name,0,0,w,h,anchor);c.restore();return drawn;
 }
 relief(c,atlas,visible,x0,y0,step){
  if(step<5)return;
  const scale=clamp(step,10,165),world=atlas.owner,plants=[];
  const cs=Math.cos(this.bearing),sn=Math.sin(this.bearing);
  // Sample in world space. Sort from back to front in camera space, even
  // when the user switches bearings. A road never sprouts from a trunk.
  const plant=(name,x,y,w,h,base=.89)=>{
   plants.push({name,x,y,w,h,base,depth:x*sn+y*cs});
  };
  for(const p of visible){
   const x=x0+(p.x+.5)*step,y=y0+(p.y+.56)*step,b=p.biome;
   const n=jitter(p.x,p.y,12),m=jitter(p.x,p.y,3);
   if(b==='farmland'&&step>=22&&n>.47){
    c.save();c.translate(x,y);c.rotate((m-.45)*.5);
    c.fillStyle='#a2a23b29';c.fillRect(-step*.45,-step*.32,.9*step,.64*step);
    c.fillStyle='#45380e1e';
    for(let i=0;i<7;i++)c.fillRect(-step*.42,step*(i*.09-.29),step*.84,step*.035);
    c.restore();
   }
   const road=world._roadInfo?.((p.x+.5)*atlas.cell,(p.y+.56)*atlas.cell);
   if(((b==='rocky'&&n>.76)||(b!=='wetland'&&n>.952))&&(!road||Math.min(road.dx,road.dy)>135)){
    const size=scale*(1.6+2.2*m);
    plant('ridge',x,y,size,size*(.51+n*.18),.78);
    continue;
   }
   if((b==='ruins'||b==='rocky')&&n>.76){
    const im=this.sprite(b==='rocky'?'mossRock':'rubble');
    if(im)c.drawImage(im,x-scale*.26,y-scale*.23,scale*.53,scale*.45);
   }
   const number=step<22?1:b==='forest'||b==='wetland'?3:2;
   for(let i=0;i<number;i++){
    const density=jitter(p.x,p.y,i*5+19);
    if(density<(b==='forest'?.25:b==='wetland'?.23:.61))continue;
    const u=jitter(p.x,p.y,i*5+21),v=jitter(p.x,p.y,i*5+22);
    const px=p.x+u,py=p.y+v,wx=px*atlas.cell,wy=py*atlas.cell;
    const channel=world._riverInfo?.(wx,wy);
    // At low zoom the map river is at least four screen pixels across.
    // Leave the whole clump on its own bank at any camera bearing.
    const z=atlas.camera.z;
    const room=channel?(channel.distance*z-Math.max(2,channel.width*z*2.15)-Math.min(z*10,6)):Infinity;
    const k=jitter(p.x,p.y,i*5+20),q=jitter(p.x,p.y,i*5+23);
    let w=Math.min(scale*(.35+.76*k),room*1.87);
    const path=world._roadInfo?.(wx,wy);
    if(path){
     const clearance=Math.min(path.dx,path.dy)*atlas.camera.z;
     w=Math.min(w,Math.max(0,clearance-13*atlas.camera.z)*1.67);
    }
    if(w<8)continue;
    const name=q<.26?'grove':q<.5?'flowering':q<.65?'bamboo':q<.78||b==='wetland'?'coconuts':
      q<.9?'palm':q<.97?'banyan':'canopy';
    plant(name,x0+px*step,y0+py*step,w,w*(.7+.23*jitter(p.x,p.y,46+i)));
   }
  }
  plants.sort((a,b)=>a.depth-b.depth);
  for(const t of plants){
   c.save();c.translate(t.x,t.y);c.rotate(-this.bearing);
   ellipse(c,t.w*.04,-t.h*.076,t.w*.37,t.h*.14,'#081a1255');
   artSet?.draw(c,t.name,0,0,t.w,t.h,t.base);
   c.restore();
  }
 }
 // Small trails join a village to the real road on its own bank. All
 // samples use the native terrain functions and the same exploration clip.
 trails(c,atlas,x0,y0,z){
  const world=atlas.owner;if(z<.055||!world._roadInfo)return;
  for(const s of atlas.data.towns){
   if(!s.population)continue;
   const road=world._roadInfo(s.x,s.y),px=x0+s.x*z,py=y0+s.y*z;
   if(px<-900*z||px>atlas.w+900*z||py<-900*z||py>atlas.h+900*z)continue;
   const seed=jitter(s.x,s.y,74),dir=seed>.5?1:-1;
   for(const horizontal of [road.dx<=road.dy,road.dx>road.dy]){
    const dx=horizontal?road.x-s.x:0,dy=horizontal?0:road.y-s.y,len=Math.hypot(dx,dy);
    if(len<68)break;
    const path=new Path2D();let clear=true;
    for(let i=0;i<=24;i++){
     const t=i/24,bend=Math.sin(t*Math.PI)*dir*Math.min(len*.25,94)*(1+.4*Math.sin(t*8+seed*7));
     const x=s.x+dx*t+(horizontal?0:bend),y=s.y+dy*t+(horizontal?bend:0),at=world._riverInfo(x,y);
     if(at.distance<at.width*2.2+8){clear=false;break}
     path.lineTo(x0+x*z,y0+y*z);
    }
    if(!clear)continue;
    const w=clamp(16*z,1.4,11);
    c.save();c.lineJoin='round';c.lineCap='round';
    stroke(c,path,'#14280c7a',w*2.6);stroke(c,path,'#7f6035ce',w*1.45);
    stroke(c,path,'#c59d64d6',w);c.setLineDash([w*.65,w*1.45]);stroke(c,path,'#fff4ba77',w*.3);
    c.restore();break;
   }
  }
 }
 // Blend the cut edge of surveyed land with an anchored layer of mist.
 // The padding is synthetic, so it cannot reveal nearby geography.
 mist(c,atlas,visible,x0,y0,step){
  if(step<5||!atlas.source?.has)return;
  if(!this.cloud||!this.fog){
   const cv=this.cloud=tile(160),b=cv.getContext('2d');
   const puff=(x,y,r,tint)=>{
    const grad=b.createRadialGradient(x,y,0,x,y,r);
    grad.addColorStop(0,tint);grad.addColorStop(1,tint.slice(0,7)+'00');
    b.fillStyle=grad;b.fillRect(x-r,y-r,r*2,r*2);
   };
   puff(80,80,80,'#1b3433ff');puff(80,80,70,'#1b3433ff');puff(80,80,60,'#1c3432ff');
   this.fog=tile(160);this.fog.getContext('2d').drawImage(cv,0,0);
   b.clearRect(0,0,160,160);
   for(let n=0;n<66;n++){
    const t=jitter(n,37)*Math.PI*2,r=Math.sqrt(jitter(n,0,43))*48;
    puff(80+r*Math.cos(t),80+r*Math.sin(t),9+jitter(n,11)*21,n%3?'#c1d2ca46':'#fff6da5d');
   }
  }
  const sides=[[1,0],[0,1],[-1,0],[0,-1]],wisps=[];
  c.save();
  for(const cell of visible)for(const [u,v] of sides){
   if(atlas.source.has((cell.x+u)+','+(cell.y+v)))continue;
   const count=Math.max(3,Math.ceil(step/36)),smooth=clamp(step*1.15,21,136);
   const px=x0+(cell.x+.5+u*.5)*step,py=y0+(cell.y+.5+v*.5)*step;
   c.globalAlpha=.99;
   for(let i=0;i<count;i++){
    const offset=((i+.5)/count-.5)*step;
    const size=smooth*(1+.48*jitter(cell.x,cell.y,39+i));
    c.drawImage(this.fog,px+offset*v-size*.5,py+offset*u-size*.5,size,size);
   }
   const wisp=jitter(cell.x,cell.y,73+u+v*2);
   const density=clamp(step/52,.12,.74);
   if(wisp>1-density){
    const f=jitter(cell.x,cell.y,128);
    const size=clamp(step,38,105)*(.62+1.19*f);
    const along=(jitter(cell.x,cell.y,216)-.5)*step;
    const drift=(jitter(cell.x,cell.y,23)-.32)*size*.34;
    wisps.push([px+u*drift+v*along,py+v*drift+u*along,size,.16+f*f*.69]);
   }
  }
  // Tint the whole edge first. At distant zoom, neighbouring cells
  // should share a bank of mist instead of clipping each other's clouds.
  for(const [x,y,size,alpha] of wisps){
   c.globalAlpha=alpha;
   c.drawImage(this.cloud,x-size*.5,y-size*.45,size,size*.9);
  }
  c.restore();
 }
 // Follow the simulation's curved roads, river channels and crossings.
 network(c,atlas,x0,y0,z){
  const world=atlas.owner;
  if(!world._roadInfo||!world._riverInfo||z<.006)return;
  const x1=-x0/z,x2=(atlas.w-x0)/z,y1=-y0/z,y2=(atlas.h-y0)/z;
  this.trails(c,atlas,x0,y0,z);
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
  const width=clamp(18*z,1.2,15);
  stroke(c,roads,'#1c220f55',width+3);
  stroke(c,roads,'#82552fcf',width*1.22);
  stroke(c,roads,'#c4a06ace',width*.87);
  stroke(c,roads,'#ecd09854',width*.51);
  if(width>=2){
   c.save();c.setLineDash([.7*width,1.45*width,1.5*width,.45*width]);
   stroke(c,roads,'#efd49b4a',width*.29);c.restore();
  }
  // Keep the path visible through the groves. Irregular stone and grass
  // shoulders follow the road spline without lining up rows of trees.
  if(z>.075){
   for(let k=0;k<2;k++){
    const u=k?y1:x1,v=k?y2:x2,t=k?x1:y1,end=k?x2:y2,base=k?120:560;
    for(let a=base+Math.ceil((u-base-75)/1536)*1536;a<v+75;a+=1536){
     for(let i=Math.floor(t/30);i<end/30+1;i++){
      const n=jitter(a,i,26),b=i*30+n*26,r=world._roadInfo(k?b:a,k?a:b);
      const offset=(i%2?1:-1)*(14+n*17),s=clamp(32*z*(.44+n),2,28);
      const x=x0+(k?b:r.x+offset)*z,y=y0+(k?r.y+offset:b)*z;
      const shore=world._riverInfo((x-x0)/z,(y-y0)/z);
      if(shore.distance<shore.width*2.25+20)continue;
      this.scenery(c,n>.89?'crag':'thicket',x,y,s*1.18,s*.72,.67);
     }
    }
   }
  }
  for(let row=Math.ceil((y1-1670)/2304);row*2304+1000<y2;row++){
   const axis=row*2304+1320,river=new Path2D(),deep=new Path2D(),lower=[],glints=new Path2D(),stones=[];
   const stride=Math.max(14,7/z);
   for(let i=Math.floor(x1/stride)-1;i<=Math.ceil(x2/stride)+1;i++){
    const x=i*stride,info=world._riverInfo(x,axis),n=jitter(i,row,9);
    const px=x0+x*z,py=y0+info.centerY*z,r=Math.max(2,info.width*z*2.15)+n*Math.min(z*10,6);
    river.lineTo(px,py-r);deep.lineTo(px,py-r*.7);lower.push({px,py,r});
    const wave=py+Math.sin(i*3.73)*r*.62;
    glints.moveTo(px,wave);glints.lineTo(px+stride*z*(.28+n),wave+Math.sin(i)*r*.09);
    if(n>.52&&z>.05)stones.push({x:px,y:py+(i%2?1:-1)*r,w:(.34+n)*clamp(z*49,5,32)});
   }
   for(let i=lower.length-1;i>=0;i--){
    const {px,py,r}=lower[i];river.lineTo(px,py+r);deep.lineTo(px,py+r*.73);
   }
   river.closePath();deep.closePath();
   stroke(c,river,'#15281599',clamp(48*z,4,35));
   stroke(c,river,'#bfa879',clamp(15*z,1.2,12));
   c.fillStyle='#3eac9c';c.fill(river);
   c.save();c.clip(river);
   c.fillStyle='#268578';c.fill(deep);
   artSet?.texture(c,'current',x0,y0,atlas.w,atlas.h,clamp(536*z,120,430),.54,.64);
   c.restore();
   stroke(c,river,'#d7eed0ba',clamp(4*z,.75,2.5));
   stroke(c,glints,'#d8fff098',clamp(3*z,.5,1.5));
   for(const {x,y,w} of stones){
    ellipse(c,x,y+w*.08,w*.49,w*.17,'#ddf7d75c');
    this.scenery(c,'crag',x,y,w*1.2,w*.73,.67);
   }
   if(z<.027||!world.crossing)continue;
   for(let j=Math.ceil((x1-810)/768);560+j*768<=x2+230;j++){
    const crossing=world.crossing(row,j),x=x0+crossing.x*z,y=y0+crossing.y*z;
    const r=world._riverInfo(crossing.x,axis);
    const w=clamp(crossing.width*z*.39,3,46),h=Math.max(8,(r.width*4.65+27)*z);
    if(z>.095&&jitter(row,j,5)>.55){
     const fx=crossing.x+356,at=world._riverInfo(fx,axis),size=clamp(385*z,52,270);
     const shore=this.bearing?1:-1;
     this.scenery(c,'falls',x0+fx*z,y0+(at.centerY+shore*at.width*1.55)*z,size*1.21,size,.93);
    }
    c.save();c.translate(x,y-h/2);
    if(crossing.type==='ford'){
     c.fillStyle='#abdcb622';c.fillRect(-w/2,0,w,h);
     for(let k=1;k<10;k++)ellipse(c,(k%2-.5)*w*.47,h*k/10,w*.26,w*.105,k%3?'#cdc49b':'#706951');
    }else{
     if(window.ATSBridgeArt?.miniature(c,crossing,w,h,this.bearing===0)){c.restore();continue}
     const timber=crossing.type==='wood';
     c.fillStyle='#1127229c';c.fillRect(-w*.12,3,w,h);
     c.fillStyle='#332d25';c.fillRect(-w/2-1,-1,w+2,h+3);
     c.fillStyle=timber?'#ab7843':'#938675';c.fillRect(-w/2,0,w,h);
     c.fillStyle=timber?'#432e20a6':'#d4cabb80';
     if(w>4)for(let v=1;v<h;v+=Math.max(3,h/13))c.fillRect(-w/2,v,w,.8);
     for(const side of [-1,1]){
      c.fillStyle='#e8d3ac';c.fillRect(side*w/2-1,0,1.9,h);
      for(let k=0;k<=3;k++){
       const u=side*w*.5,v=h*k/3;
       c.fillStyle='#594732';c.fillRect(u-1.5,v-1,4,4);
       c.fillStyle='#f9d394';c.fillRect(u-2,v-2,3,3);
      }
     }
    }
    c.restore();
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
  this.relief(c,atlas,visible,x0,y0,step);
  this.network(c,atlas,x0,y0,z);
  c.restore();
  this.mist(c,atlas,visible,x0,y0,step);
 }
 draw(c,pin,game,zoom){
  const {x,y,color,p,selected}=pin,town=pin.kind==='town';
  if(!town&&pin.kind!=='site')return false;
  const tier=town?window.ATSMetropolis?.info(p)?.tier||0:0;
  const city=!town&&p.city,large=town?p.population>=100||tier>=2:!!city;
  const compact=pin.compact,scale=clamp(Math.sqrt(zoom/.4),.33,1.52);
  const width=(city?546+Math.max(0,(p.tier||3)-3)*60:large?230:town?163:p.military?104:85)*scale*(compact?.78:1)*(pin.density||1);
  const height=width*(city?.73:town?.82:.78);
  if(!p.cleared&&artSet?.sprite(town?'village':city?'city':'fort',width)){
   const key=town?(large?'capital':'village'):city?'city':'fort';
   c.save();c.translate(x,y);
   const shade=c.createRadialGradient(0,0,0,0,0,width*.54);
   shade.addColorStop(0,'#15210dd4');shade.addColorStop(.62,'#17201080');shade.addColorStop(1,'#06131200');
   c.save();c.scale(1.1,.49);c.fillStyle=shade;c.fillRect(-width*.55,-width*.55,width*1.1,width*1.1);c.restore();
   if(selected||p.attack){
    ellipse(c,0,0,width*.52,height*.36,'#ffcf6b22');
    c.strokeStyle=p.attack?'#ff7854':'#ffdb70';c.lineWidth=2.5;c.stroke();
   }
   const mirror=pin.gate&&pin.gate.x>x;
   c.save();if(mirror)c.scale(-1,1);
   artSet.draw(c,key,0,0,width,height,city?.61:.75);c.restore();
   if(city&&pin.gate)pin.door={x:x+(mirror?1:-1)*width*.312,y:y+height*.119};
   pin.bounds={x:x-width*.47,y:y-height*(city?.59:.7),w:width*.94,h:height*.93};
   pin.gap=height*(city?.35:.22)+12;
   if(town&&p.population>=25&&!window.ATS?.renderer?.reducedMotion){
    const t=game.time*.27+(p.x%45);
    for(let i=0;i<5;i++){
     const u=(t+i/5)%1;
     c.globalAlpha=(1-u)*.35;
     ellipse(c,width*(.2+u*.06+.014*Math.cos(11*u)),height*(-.42-u*.37),width*(.01+.022*u),height*(.035+.026*u),'#fff6dc');
    }
   }
   c.restore();return true;
  }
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
