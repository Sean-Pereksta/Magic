/* Bake the three founding Kings from their transparent painted turnarounds.
 * Run with Node, sharp and @napi-rs/canvas, then measure-contacts.cjs.
 * All joint and grip coordinates below use the same 112-unit model as the
 * original action sheets. Cropping is confined to this offline step. */
'use strict';
const fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const {createCanvas,loadImage}=require('@napi-rs/canvas'),sharp=require('sharp');
const {leg,add,length,turn,strip,bone}=require('./march-rig.cjs');
const regalia=process.argv.includes('--regalia');
const root=path.resolve(__dirname,'../assets'),unit=112,cell=regalia?144:140,ss=3;
const file=path.join(root,'visual/march/manifest.json');
const manifest=JSON.parse(fs.readFileSync(file,'utf8'));
const names=['ironback','shadowhand','emberwood'];
// Inclusive pixel extents of each source painting, ordered by camera angle.
const founderBounds=[
 [[23,24,283,314],[327,26,593,315],[637,29,895,311],[945,31,1210,311],[1267,25,1518,312]],
 [[35,357,282,637],[337,356,597,636],[645,360,889,634],[946,357,1206,633],[1270,357,1512,632]],
 [[17,676,288,988],[319,677,602,986],[629,678,896,986],[930,678,1211,984],[1263,677,1520,988]]
];
// Masks overlap under the fur and the mantle. The far hip is hidden by the
// chest in the front views. Reuse the same King's rear legs there.
const founderParts=[
 {back:'12 50 16 10 95 9 100 50 82 48 71 59 65 70 57 72 46 69 35 57 28 47',
  arm:leg('16 44 31 37 40 43 43 68 42 77 45 88 55 101 18 105 10 66',[34,46],[30,63],[33,87],[35,99]),
  farArm:leg('70 43 84 37 100 46 100 103 57 103 68 88 69 82 69 65',[78,46],[83,63],[79,87],[76,99])},
 {back:'25 45 29 22 51 8 97 8 99 38 93 46 81 53 74 54 64 62 51 65 41 62 35 56 32 48',
  arm:leg('37 44 48 37 55 38 58 44 58 57 59 65 61 75 66 86 70 104 40 104 41 82 36 76 34 65 35 56',[49,45],[45,65],[52,87],[55,99]),
  farArm:leg('76 49 87 42 100 55 99 101 73 101 75 85 70 69 70 54',[82,49],[86,66],[85,84],[84,97]),
  hind:leg('13 46 22 39 29 37 34 42 34 56 30 64 30 75 38 81 38 94 9 93 10 53',[27,45],[26,63],[24,79],[26,89])},
 {back:'27 40 33 16 97 8 98 57 83 54 74 51 70 57 55 64 41 67 31 60 28 56',
  arm:leg('53 43 62 37 71 38 77 48 79 56 87 66 99 94 97 106 69 105 70 86 60 78 56 69 55 51',[67,45],[66,64],[80,86],[83,99]),
  hind:leg('12 45 31 36 40 41 44 50 45 67 36 79 35 86 50 93 50 105 10 101',[33,47],[33,66],[26,88],[31,98])},
 {back:'17 57 35 13 93 8 92 47 83 47 72 56 65 60 58 66 38 71 23 65',
  arm:leg('63 40 74 34 84 40 88 57 98 70 99 102 75 99 74 82 68 71 67 60',[76,44],[78,64],[86,83],[87,94]),
  hind:leg('30 45 48 38 59 53 62 67 54 84 69 94 67 104 30 105 34 83 34 66',[46,51],[50,70],[45,89],[50,99]),
  farHind:leg('19 41 33 43 35 71 33 86 37 96 7 94 12 55',[31,51],[27,67],[23,83],[25,91])},
 {back:'19 49 19 10 94 8 94 50 82 45 76 60 69 68 56 73 40 68 34 59 30 48',
  arm:leg('17 43 31 39 35 45 35 52 32 69 31 77 31 90 29 93 21 93 15 89 13 55',[29,46],[26,65],[26,82],[27,90]),
  farArm:leg('77 40 96 44 99 87 92 92 85 92 82 89 81 81 78 68 77 59',[83,46],[85,65],[85,82],[85,90]),
  hind:leg('36 49 45 43 55 52 56 72 51 81 53 103 26 104 32 89 34 73 37 65',[47,52],[45,72],[41,90],[41,99]),
  farHind:leg('56 52 66 42 76 48 76 60 77 73 81 87 83 104 59 102 62 84 56 72',[65,52],[67,72],[73,90],[73,99])}
];
const founderLanes=[
 [[35,95,0,6],[76,95,0,6],[45,84,0,6],[67,84,0,6]],
 [[53,94,14,5],[81,90,12,5],[29,86,10,5],[52,82,10,5]],
 [[74,98,19,0],[76,88,18,0],[36,97,14,0],[43,87,14,0]],
 [[81,88,12,-5],[62,83,12,-5],[51,96,10,-5],[30,91,10,-5]],
 [[27,87,0,-6],[85,87,0,-6],[41,96,0,-6],[73,96,0,-6]]
];
const {parts,bounds,lanes,fit}=regalia?require('./regalia-rig.cjs'):{parts:founderParts,bounds:founderBounds,lanes:founderLanes};
const round=n=>Math.round(n*100)/100;
function illustration(image,[x,y,X,Y],mask){
 const c=createCanvas(unit*ss,unit*ss).getContext('2d');
 c.scale(ss,ss);
 if(mask){
  const v=mask.split(' ').map(Number);
  c.beginPath();
  for(let i=0;i<v.length;i+=2)c.lineTo(v[i],v[i+1]);
  c.closePath();c.clip();
 }
 const w=X-x+1,h=Y-y+1,k=86/h;
 c.drawImage(image,x-6,y-6,w+12,h+12,56-(w/2+6)*k,14-6*k,(w+12)*k,(h+12)*k);
 return c.canvas;
}
function prepare(image,tribe,style){
 fit?.(tribe,style);
 for(const [i,v] of parts.entries()){
  const art=mask=>illustration(image,bounds[tribe][i],mask);
  v.whole=art();v.torso=art(v.back);
  if(i===2)v.face=art('52 18 65 8 99 9 100 54 87 54 79 48 74 37 58 31');
  for(const key of ['arm','farArm','hind','farHind']){
   const part=v[key];if(part)part.layer=art(part.mask);
  }
 }
}
function vector(x,y,a){
 return [x*Math.cos(a)-y*Math.sin(a),x*Math.sin(a)+y*Math.cos(a)];
}
function paintLimb(c,source,root,joint,wrist,pitch,shade){
 const {hip,knee,ankle}=source;
 c.save();
 if(shade)c.filter='brightness(58%) saturate(83%)';
 c.save();c.translate(...wrist);c.rotate(pitch);c.translate(-ankle[0],-ankle[1]);
 strip(c,source,ankle[1]-6,unit);c.restore();
 bone(c,source,knee,ankle,joint,wrist,knee[1]-6,ankle[1]+3);
 bone(c,source,hip,knee,root,joint,0,knee[1]+6);
 c.restore();
}
// Every ground stroke has an initial load, a flat planted interval, a
// bent-elbow recovery and an independently rotated palm at contact.
function pose(row,col,tribe){
 const pad=col>=13?66:regalia?10:0,size=unit+2*pad,cv=createCanvas(size*ss,size*ss);
 const c=cv.getContext('2d');c.scale(ss,ss);c.translate(pad,pad);
 const p=parts[row],walking=col>0&&col<13,phase=(col-1)/12;
 const side=Math.sin(row*Math.PI/4),swing=walking?Math.sin(turn*phase):0;
 const rally=col>=17&&col<=20?(col-16)/4:0;
 const fall=col>=27?(col-26)/7:0,hurt=col>=24&&col<27?(col-23)/3:0;
 const weight=[1.9,2.6,1.7][tribe],lead=row===0||row===4?1:0;
 const drift=[(1.6-.87*side)*swing-5*hurt*side,weight*swing*swing-3*rally+4*hurt+12*fall];
 const roll=(walking?.023*Math.sin(turn*(phase+.13)):0)-.05*hurt;
 const tumble=fall*fall*1.51-.118*hurt;
 const sources=[p.arm,p.farArm||p.arm,p.hind||parts[4].hind,p.farHind||p.hind||parts[4].farHind];
 if(regalia){
  // Take occluded feet and hands from unobstructed views of the same
  // costume. Otherwise a second bracer can travel on the end of a foot.
  if(row===1)sources[3]=parts[4].farHind;
  if(row===2)sources[1]=parts[1].farArm;
  if(row===3){sources[1]=parts[1].farArm;sources[3]=parts[2].hind}
 }
 const grips=[],support=[];
 c.translate(56,62);c.rotate(tumble);c.translate(-56,-62);
 function limb(index){
  const arm=index<2,far=index%2===1;
  const source=sources[index],{hip,knee,ankle,foot}=source;
  const origin=add(hip,drift),[x,y,ext,depth]=lanes[row][index];
  if(row===0&&!arm)origin[1]-=7;
  if(row===1&&index===3){origin[0]=51;origin[1]=regalia?53:42}
  if(row===2&&far){origin[0]+=regalia&&arm?-10:5;origin[1]-=5}
  if(regalia&&row===3&&index===3)origin[0]=26;
  if(row===3&&index===1){origin[0]=61;origin[1]-=1}
  let pitch=0,lift=0,hit,elbow;
  if(walking){
   const t=(col-1+[0,6,3,9][index])%12,plant=arm?5:6;
   const u=Math.max(0,(t-plant)/(12-plant));
   const reach=t<=plant?1-2*t/plant:-Math.cos(u*Math.PI);
   lift=Math.sin(Math.PI*u);
   const arc=(arm?[7.4,9,9.4][tribe]+1.4*side:5.4)*lift;
   hit=[x+ext*reach,y+depth*reach-arc];
   pitch=-.23*side*Math.sin(turn*u);
   origin[0]+=side*reach*(arm?2.5:1.5);
   if(t<=plant)support.push([Math.round(hit[0]*cell/unit),Math.round(hit[1]*cell/unit),arm?20:16]);
  }else{
   hit=foot.slice();
   if(row===0&&!arm||row===1&&index===3||row===2&&far||row===3&&index===1)hit=[x,y];
   if(arm&&col>=13){
    const front=row===0||row===4;
    const sign=front&&index===0||row===1&&index===0&&rally?-1:1;
    const strike=col<=16&&index===lead?(col-12)/4:col>=21&&col<=23&&index!==lead?(col-20)/3:0;
    const power=(row===2?.98:1.21)*strike+(row===2?1.76:2.13)*rally;
    const reach=(row===3?.78:row===4?.89:1)*power;
    const a=-sign*reach+.12*hurt;
    const tuck=fall*.82*(far?1:-1);
    const bend=a*.80+tuck;
    elbow=add(origin,vector(knee[0]-hip[0],knee[1]-hip[1],bend));
    hit=add(elbow,vector(foot[0]-knee[0],foot[1]-knee[1],a*1.14+tuck*1.38));
    pitch=a*1.15+tuck*1.65;
   }else if(fall){
    hit[0]+=fall*(far?-4:7);
    hit[1]-=fall*8;
   }
  }
  const wrist=add(hit,vector(ankle[0]-foot[0],ankle[1]-foot[1],pitch));
  if(!elbow){
   const f=length(hip,knee)/(length(hip,knee)+length(knee,ankle));
   const dx=wrist[0]-origin[0],dy=wrist[1]-origin[1];
   const bend=(arm?-1:1)*side*((arm?4.9:5.7)+(arm?5.4:2.5)*lift);
   const outward=side<.1?(x>56?1:-1)*(3.4+3*lift):0;
   elbow=[origin[0]+f*dx+bend+outward,origin[1]+f*dy-bend*dx/Math.max(27,dy)];
  }
  const shade=row===2&&far||row===0&&!arm||row===1&&index===3||row===3&&index===1;
  paintLimb(c,source,origin,elbow,wrist,pitch,shade);
  if(arm){
   const hand=add(hit,vector(0,-5,pitch));
   grips[index]=add([56,62],vector(hand[0]-56,hand[1]-62,tumble));
  }
 }
 if(!col){
  c.drawImage(p.whole,0,0,unit,unit);
  for(let i=0;i<2;i++)grips.push([...(i===1&&!p.farArm?lanes[row][i].slice(0,2):sources[i].foot)]);
  grips.forEach(v=>v[1]-=5);
 }else{
  const order=regalia&&walking?[[3,2,1,0,-1],[3,1,2,0,-1],[3,1,2,0,-1],[1,3,0,2,-1],[1,0,3,2,-1]][row]:[[3,2,1,0,-1],[3,1,2,-1,0],[3,1,2,-1,0],[1,3,0,-1,2],[1,0,-1,3,2]][row];
  for(const j of order){
   if(j!==-1){limb(j);continue}
   c.save();c.translate(56+drift[0],53+drift[1]);c.rotate(roll);
   c.drawImage(p.torso,-56,-53,unit,unit);c.restore();
  }
  if(p.face&&col>=13&&col<24)c.drawImage(p.face,...drift,unit,unit);
 }
 return {cv,grips:grips.flat(),support,pad};
}
// Trim disconnected flecks from fur tips along elbows, then fit wider
// action poses to the same cell without moving the pelvis or the grip.
function pack({cv,pad,grips,support},tribe,row,col){
 const w=cv.width,src=cv.getContext('2d').getImageData(0,0,w,w).data;
 const m=new Uint8Array(w*w),stack=new Int32Array(w*w);
 let x=w,y=w,X=0,Y=0;
 const mid=Math.round((pad+56)*ss);
 let seed=mid*w+mid;
 if(src[seed*4+3]<80)throw Error('Empty torso '+tribe+'/'+row+'/'+col);
 const neighbors=[-1,1,-w,w,-w-1,w+1,w-1,1-w];
 m[seed]=1;stack[0]=seed;
 for(let head=0,tail=1;head<tail;head++){
  const i=stack[head],a=i%w,b=(i-a)/w;
  x=Math.min(a,x);y=Math.min(b,y);X=Math.max(a,X);Y=Math.max(b,Y);
  for(const delta of neighbors){
   const j=i+delta;
   if(!m[j]&&src[4*j+3]>42){m[j]=1;stack[tail++]=j}
  }
 }
 if(!x||!y||X>=w-1||Y>=w-1)throw Error('Cropped pose '+tribe+'/'+row+'/'+col+' '+[x,y,X,Y]);
 for(let j=0;j<src.length;j+=4)if(src[j+3]&&!m[j/4])src[j+3]=0;
 const scale=pad===66?Math.min(1,105*ss/Math.max(X-x+1,Y-y+1)):1;
 const tx=pad===66?(unit-(X+x+1)*scale/ss)/2:-pad,ty=pad===66?(unit-(Y+y+1)*scale/ss)/2:-pad;
 if(pad===10&&(x<pad*ss||y<pad*ss||X>=(unit+pad)*ss||Y>=(unit+pad)*ss))
  throw Error('Walk exceeds frame '+[tribe,row,col,x/ss-pad,y/ss-pad,X/ss-pad,Y/ss-pad]);
 const map=v=>v.map((n,j)=>round(((n+pad)*scale+(j%2?ty:tx))*cell/unit));
 const hands=map(grips);
 const origin=pad===66?[...map([56,col>=24?(Y+1)/ss-pad:100]),Math.round(scale*1e5)/1e5]:null;
 const input=sharp(Buffer.from(src.buffer),{raw:{width:w,height:w,channels:4}});
 if(pad){
  const size=Math.round(unit*ss/scale),left=Math.round(-tx*ss/scale),top=Math.round(-ty*ss/scale);
  if(left<0||top<0||left+size>w||top+size>w)throw Error('Sheet bounds '+[left,top,size,w]);
  input.extract({left,top,width:size,height:size});
 }
 return {buffer:input.resize(cell,cell).raw().toBuffer(),hands,origin,support};
}
// The source mesh is connected at 3x, but reducing thin fur or a metal
// spur can leave a tiny island. Keep the silhouette attached at the final
// resolution, preserving the translucent fringe around the main body.
function fitStance(buf,support){
 const size=cell*cell,mask=new Uint8Array(size),queue=new Int32Array(size);
 const middle=Math.floor(cell/2)*(cell+1);
 const solid=i=>buf[4*i+3]>=80;
 if(!solid(middle))throw Error('Missing center of stance');
 const near=[-1,1,-cell,cell,-cell-1,-cell+1,cell-1,cell+1];
 let end=1;queue[0]=middle;mask[middle]=1;
 for(let j=0;j<end;j++){
  const i=queue[j];
  for(const d of near){
   const n=i+d;
   if(!mask[n]&&solid(n)){mask[n]=1;queue[end++]=n}
  }
 }
 let lost=0;
 for(let i=0;i<size;i++){
  if(mask[i]||!buf[i*4+3])continue;
  if(solid(i))lost++;
  else if(near.some(d=>mask[i+d]))continue;
  buf[i*4+3]=0;
 }
 if(lost>32)throw Error('Disconnected stance piece '+lost);
 // Regalia is fitted to three different body shapes. Set the plant just
 // under the visible foot rather than at the model's nominal ankle height.
 return support.map(([x,y,width])=>{
  let best=Infinity,bx=x,by=y;
  for(let j=y-13;j<=y+7;j++)for(let i=x-9;i<=x+9;i++){
   if(!mask[j*cell+i]||mask[(j+1)*cell+i])continue;
   const cost=(x-i)**2*1.6+(y-j-1)**2;
   if(cost<best){best=cost;bx=i;by=j+1}
  }
  return [bx,by,width];
 });
}
async function bake(image,tribe,style){
 const name=style?'armor-'+names[tribe]+'-'+style:names[tribe];
 const sheet=manifest.atlases.find(s=>s.id==='characters-march-'+name);
 const columns=34,width=columns*cell,height=5*cell;
 const data=Buffer.alloc(width*height*4),origins=[],hands=[],steps=[];
 prepare(image,tribe,style);
 for(let row=0;row<5;row++)for(let col=0;col<columns;col++){
  const f=pack(pose(row,col,tribe),tribe,row,col),buf=await f.buffer;
  hands.push(f.hands);
  if(f.origin)origins.push(f.origin);
  for(let j=3;j<buf.length;j+=4)buf[j]=Math.round(buf[j]/51)*51;
  if(f.support.length)steps.push(regalia?fitStance(buf,f.support):f.support);
  for(let i=0;i<cell;i++)
   buf.copy(data,((row*cell+i)*width+col*cell)*4,i*cell*4,(i+1)*cell*4);
 }
 const bytes=await sharp(data,{raw:{width,height,channels:4}}).webp({quality:90,alphaQuality:100,effort:5,smartSubsample:true}).toBuffer();
 const sha256=crypto.createHash('sha256').update(bytes).digest('hex');
 Object.assign(sheet,{width,height,columns,hands,steps,origins,sha256});
 fs.writeFileSync(path.join(root,'visual',sheet.file),bytes);
 console.log(name,bytes.length,'bytes',sha256);
}
(async()=>{
 const styles=['age1','age2','command','power','shadow'];
 const filters=process.argv.slice(2).filter(s=>styles.includes(s));
 for(const style of regalia?(filters.length?filters:styles):[null]){
  const image=await loadImage(path.join(root,style?'march/regalia/'+style+'.webp':'march/monarchs.webp'));
  for(let i=0;i<3;i++)await bake(image,i,style);
 }
 fs.writeFileSync(file,JSON.stringify(manifest)+'\n');
})().catch(e=>{console.error(e);process.exitCode=1});
