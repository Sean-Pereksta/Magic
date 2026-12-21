/* Bake just the unarmoured orangutan's stride. Original painted turnarounds
 * supply the limb textures. No runtime rig, extra sprite sheet or per-ape
 * canvas. Run with Node, @napi-rs/canvas and sharp, then measure-contacts.cjs.
 */
'use strict';
const fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const {createCanvas,loadImage}=require('@napi-rs/canvas'),sharp=require('sharp');
const root=path.resolve(__dirname,'../assets'),cell=112,period=12;
const file=path.join(root,'visual/march/manifest.json');
const manifest=JSON.parse(fs.readFileSync(file,'utf8'));
const body=manifest.atlases.find(s=>s.id==='characters-march-orangutan');
const {leg,add,length,turn,bone}=require('./march-rig.cjs');
// The root of each painted limb overlaps the chest. Draw the hidden
// limbs first, then the trunk and the pair nearest the camera.
const parts=[
 {back:'21 42 26 8 82 8 89 41 78 54 69 68 48 71 33 63',
  arm:leg('16 38 32 27 43 35 46 52 44 64 53 94 53 104 30 104 29 92 30 88 15 74',[35,40],[33,64],[39,90],[42,99]),
  farArm:leg('69 36 79 31 99 47 101 102 58 103 69 78 69 61 71 51',[79,40],[79,64],[78,89],[76,99])},
 {back:'18 50 21 13 86 10 90 43 81 55 69 56 64 64 53 65 45 58 36 57 30 65',
  arm:leg('43 34 56 31 59 46 63 61 69 82 76 94 77 105 54 103 44 80 37 62',[53,41],[49,64],[61,90],[66,99]),
  farArm:leg('71 48 81 44 102 57 105 97 76 97 76 84 69 70 68 57',[77,49],[82,68],[86,84],[87,93]),
  hind:leg('16 32 35 32 40 46 37 59 34 68 34 79 44 84 40 93 9 94 9 64',[29,47],[26,65],[24,81],[30,89])},
 {back:'11 42 17 16 96 7 100 56 85 56 73 49 62 53 56 62 40 68 24 64',
  arm:leg('63 35 71 28 77 35 78 48 87 68 90 85 99 94 99 105 77 104 65 89 55 70 59 53',[70,41],[69,64],[83,91],[89,99]),
  hind:leg('8 35 29 29 43 45 42 60 38 69 31 76 29 85 43 91 45 100 10 98 8 64',[30,46],[30,64],[20,87],[31,96])},
 {back:'19 51 26 30 50 19 53 10 85 9 91 42 74 52 61 64 44 65 34 69',
  arm:leg('67 36 76 32 102 67 100 98 78 97 82 84 69 74 60 55',[73,42],[81,64],[91,84],[91,93]),
  farHind:leg('15 38 34 38 36 52 36 65 31 74 32 85 36 90 34 98 9 98 9 54',[28,48],[25,67],[20,87],[24,94]),
  hind:leg('33 40 54 34 67 47 63 69 57 83 54 90 64 95 63 104 36 105 36 78 36 63',[49,49],[51,69],[44,91],[50,99])},
 {back:'25 57 25 19 42 9 82 10 89 48 72 70 55 78 32 69',
  arm:leg('21 32 39 31 42 45 34 69 36 88 20 90 19 53',[34,38],[30,61],[30,79],[30,87]),
  farArm:leg('71 37 79 29 96 39 96 90 79 90 76 73 75 55',[79,39],[83,61],[84,79],[85,87]),
  hind:leg('33 42 49 37 56 49 56 72 52 84 51 102 27 103 31 80 36 67',[45,52],[44,71],[42,92],[41,99]),
  farHind:leg('55 46 67 39 80 45 84 81 81 94 79 104 56 105 59 83 56 72',[66,52],[68,71],[71,92],[71,99])}
];
// x and y of the centre of each footfall, and excursion over the stance.
// Positive y points downhill in the isometric projection.
const lanes=[
 [[39,95,0,7],[76,95,0,7],[42,83,0,8],[68,83,0,8]],
 [[55,94,13,6],[78,88,13,6],[33,86,9,5],[49,81,9,5]],
 [[74,98,21,0],[77,89,21,0],[38,95,14,0],[41,87,14,0]],
 [[81,86,11,-5],[62,82,11,-5],[51,96,10,-5],[30,91,10,-5]],
 [[29,84,0,-7],[84,84,0,-7],[41,95,0,-6],[71,95,0,-6]]
];
function mask(image,row,poly){
 const c=createCanvas(cell,cell).getContext('2d');
 const xy=poly.split(' ').map(Number);
 c.beginPath();for(let i=0;i<xy.length;i+=2)c.lineTo(xy[i],xy[i+1]);
 c.closePath();c.clip();
 c.drawImage(image,cell*row,2*cell,cell,cell,0,0,cell,cell);
 return c.canvas;
}
function prepare(image){
 for(const [i,v] of parts.entries()){
  v.torso=mask(image,i,v.back);
  for(const key of ['arm','farArm','hind','farHind']){
   const part=v[key];if(!part)continue;
   part.layer=mask(image,i,part.mask);
  }
 }
}
function pose(row,k){
 const cv=createCanvas(cell*3,cell*3),c=cv.getContext('2d');c.scale(3,3);
 const p=parts[row],phase=k/period;
 const sway=Math.sin(turn*phase),side=Math.sin(row*Math.PI/4);
 const roll=.013*Math.sin(turn*(phase+.13)),bob=1.9*Math.sin(phase*turn)**2;
 const drift=[1.45*sway*(1-.62*side),bob];
 const sources=[p.arm,p.farArm||p.arm,p.hind||parts[4].hind,p.farHind||p.hind||parts[4].farHind];
 const grips=[],support=[];
 function limb(index){
  const hand=index<2,far=index%2===1;
  const part=sources[index],{hip,knee,ankle,foot}=part;
  const [x,y,ext,depth]=lanes[row][index];
  const t=(k+[0,6,3,9][index])%period;
  const plant=hand?5:6;
  const swing=Math.max(0,(t-plant)/(period-plant));
  const l=Math.sin(Math.PI*swing);
  const reach=t<=plant?1-2*t/plant:-Math.cos(swing*Math.PI);
  const pivot=[foot[0]-ankle[0],foot[1]-ankle[1]];
  const lift=l*(hand?7+2*side:5.5);
  const hit=[x+ext*reach,y+depth*reach-lift];
  const pitch=-.19*side*Math.sin(2*Math.PI*swing);
  const ankleNow=[hit[0]-pivot[0]*Math.cos(pitch)+pivot[1]*Math.sin(pitch),
                  hit[1]-pivot[1]*Math.cos(pitch)-pivot[0]*Math.sin(pitch)];
  const origin=add(hip,drift);
  if(row===0&&!hand){origin[0]+=far?-3:0;origin[1]-=7}
  if(row===1&&index===3){origin[0]=51;origin[1]=42}
  if(row===2&&far){origin[0]+=4;origin[1]-=4}
  if(row===3&&index===1){origin[0]=61;origin[1]-=1}
  origin[0]+=side*reach*(hand?2.6:1.5);
  const f=length(hip,knee)/(length(hip,knee)+length(knee,ankle));
  const deltaX=ankleNow[0]-origin[0],deltaY=ankleNow[1]-origin[1];
  const bend=(hand?-1:1)*side*((hand?4:5)+(hand?5:2)*l);
  const outward=side<.1?((x>56?1:-1)*(3.4+3*l)):0;
  const joint=[origin[0]+f*deltaX+bend+outward,origin[1]+f*deltaY-bend*deltaX/Math.max(27,deltaY)];
  // Paint the hidden pair in cool shade. Each of the four limbs has one
  // connected texture, including when the two hands pass in profile.
  c.save();
  if(row===2&&far||row===0&&!hand||row===1&&index===3||row===3&&index===1)
   c.filter='brightness(53%) saturate(78%)';
  const h=ankle[1],mid=knee[1];
  c.save();c.translate(...ankleNow);c.rotate(pitch);c.translate(-ankle[0],-h);
  c.drawImage(part.layer,0,h-6,cell,cell-h+6,0,h-6,cell,cell-h+6);c.restore();
  bone(c,part,knee,ankle,joint,ankleNow,mid-6,h+2);
  bone(c,part,hip,knee,origin,joint,0,mid+5);
  c.restore();
  if(hand)grips[index]=hit.map((n,i)=>Math.round((n-(i?4:0))*100)/100);
  if(t<=plant)support.push([Math.round(hit[0]),Math.round(hit[1]),hand?13:12]);
 }
 // Layer order changes between front, profile, and back turnarounds.
 const order=[[3,2,1,0],[3,1,2,0],[3,1,2,0],[1,3,0,2],[1,0,3,2]][row];
 for(let i=0;i<4;i++){
  if(i===[4,3,3,3,2][row]){
   c.save();c.translate(56+drift[0],53+drift[1]);c.rotate(roll);
   c.drawImage(p.torso,-56,-53);c.restore();
  }
  limb(order[i]);
 }
 if(row===0)c.drawImage(p.torso,...drift);
 return {frame:cv.toBuffer('image/png'),hands:grips.flat(),support};
}
async function bake(){
 prepare(await loadImage(path.join(root,'march/apes.webp')));
 const panels=[];
 body.steps=[];
 for(let row=0;row<5;row++)for(let k=0;k<period;k++){
  const {frame,hands,support}=pose(row,k);
  const input=await sharp(frame).resize(cell,cell).png().toBuffer();
  panels.push({input,top:row*cell,left:(k+1)*cell});
  body.hands[row*body.columns+k+1]=hands;
  body.steps.push(support);
 }
 const source=path.join(root,'march/orangutan-actions.webp');
 const raw=await sharp(source).ensureAlpha().raw().toBuffer({resolveWithObject:true});
 for(let y=0;y<raw.info.height;y++)raw.data.fill(0,(y*body.width+cell)*4,(y*body.width+cell*13)*4);
 const target=path.join(root,'visual',body.file);
 const merged=await sharp(raw.data,{raw:raw.info}).composite(panels).raw().toBuffer();
 for(let y=0;y<body.height;y++)for(let x=cell;x<cell*13;x++){
  const i=(y*body.width+x)*4+3;
  merged[i]=Math.round(merged[i]/51)*51;
 }
 const bytes=await sharp(merged,{raw:raw.info}).webp({quality:87,alphaQuality:100,effort:5}).toBuffer();
 body.sha256=crypto.createHash('sha256').update(bytes).digest('hex');
 fs.writeFileSync(target,bytes);
 fs.writeFileSync(file,JSON.stringify(manifest)+'\n');
 console.log('Baked',panels.length,'walk poses,',bytes.length,'bytes',body.sha256);
}
bake().catch(e=>{console.error(e);process.exitCode=1});
