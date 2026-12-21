/* Offline three-link gait baker for the five smaller rigs and armoured
 * turnarounds. Reads the existing action plates without ever modifying them.
 * Rerun measure-contacts.cjs after baking. Requires sharp and @napi-rs/canvas.
 * Use --output=DIR to inspect a candidate set before integrating it. */
'use strict';
const path=require('node:path'),fs=require('node:fs'),crypto=require('node:crypto');
const sharp=require('sharp'),{createCanvas,loadImage}=require('@napi-rs/canvas');
const {turn,length,add,bone,strip}=require('./march-rig.cjs');
const {bare}=require('./stride-poses.cjs');
const fitArmor=require('./armored-strides.cjs');
const root=path.resolve(__dirname,'../assets'),dir=path.join(root,'visual/march');
const args=process.argv.slice(2),filter=args.filter(n=>n[0]!=='-');
const option=key=>args.find(n=>n.startsWith('--'+key+'='))?.split('=')[1];
const output=path.resolve(option('output')||dir),ss=2,unit=112,period=12;
const manifest=JSON.parse(fs.readFileSync(path.join(dir,'manifest.json')));
const clamp=(x,a,b)=>Math.max(a,Math.min(b,x)),round=x=>Math.round(x*100)/100;
const configs={
 // Forepaw and rear foot swing in profile, lift, weight transfer, lateral
 // shift, and hind-limb phase. Speed and body size are handled by the game.
 gorilla:[20,15,8,5,2.5,1.8,3],
 chimpanzee:[21,16,9.5,7,2.3,1.7,2],
 orangutan:[21,15,8,5,1.8,1.5,3],
 gibbon:[23,17,11,7,2.6,1.5,2],
 mandrill:[19,15,8,6,2,1.4,3],
 capuchin:[17,13,7,6,2.1,1.25,2]
};
function cut(image,cell,row,poly){
 const cv=createCanvas(unit*ss,unit*ss),c=cv.getContext('2d');
 c.scale(ss,ss);
 const v=poly.split(' ').map(Number);
 c.beginPath();
 for(let i=0;i<v.length;i+=2)c.lineTo(v[i],v[i+1]);
 c.closePath();c.clip();
 c.drawImage(image,0,row*cell,cell,cell,0,0,unit,unit);
 return cv;
}
function prepare(image,n,def){
 return def.map(([mask,...links],i)=>{
  const trunk=cut(image,n,i,mask);
  const parts=links.map(a=>{
   if(!a)return a;
   const layer=cut(image,n,i,a.mask);
   const data=layer.getContext('2d').getImageData(0,0,layer.width,layer.height).data;
   let left=a.foot[0]-a.width*.5,right=a.foot[0]+a.width*.5;
   for(let y=Math.floor((a.ankle[1]-4)*ss);y<layer.height;y++){
    for(let x=0;x<layer.width;x++)if(data[(y*layer.width+x)*4+3]>60){
     left=Math.min(left,x/ss);right=Math.max(right,x/ss);
    }
   }
   return {...a,layer,left:a.foot[0]-left+4,right:right-a.foot[0]+4};
  });
  return {trunk,parts};
 });
}
// Pairs of contacts straddle the projection of the centre of mass. In a
// side view the far arm is hidden in the source, so use a shaded copy.
function reference(rig,row,index){
 const arm=index<2,far=index%2===1,p=rig[row].parts;
 const part=p[index]||(arm?p[0]||rig[0].parts[index]:p[2]||rig[4].parts[index]);
 const origin=part.hip.slice(),base=part.foot.slice(),shade=!p[index];
 // From behind, the knuckles of a fitted suit are largely hidden
 // by the boots. Use the matching gauntlet rather than cloning the toe.
 if(row===4&&arm&&shade){
  origin[1]+=2;
  base[1]=87;
  base[0]=far?84:28;
 }
 if(row===0&&!arm){
  origin[1]-=5;origin[0]+=(far?-2:2);
  base[0]=far?66:46;base[1]=84;
 }
 if(row===1&&index===3){
  origin[0]=49;origin[1]-=1;
  base[0]=49;base[1]=80;
 }
 if(row===2&&far){
  origin[0]+=arm?1:6;origin[1]-=3;
  base[0]+=arm?2:7;base[1]-=9;
 }
 if(row===3&&index===3&&shade){origin[0]=30;base[0]=24;base[1]=91}
 if(row===3&&index===1){
  origin[0]=61;origin[1]-=2;
  base[0]=63;base[1]=81;
 }
 return {part,origin,base,shade};
}
function gait(c,source,row,index,k,cfg,drift,scale){
 const {part,origin,base,shade}=source,{hip,knee,ankle,foot,width}=part;
 const arm=index<2,far=index%2===1,side=Math.sin(row*Math.PI/4),depth=Math.cos(row*Math.PI/4);
 const at=(k+(far?6:0)+(arm?0:cfg[6]))%period;
 const plant=arm?5:6,swing=clamp((at-plant)/(period-plant),0,1);
 const reach=at<=plant?1-2*at/plant:-Math.cos(swing*Math.PI);
 const lift=Math.sin(Math.PI*swing),speed=(arm?cfg[0]:cfg[1])*scale;
 const travel=side*speed;
 const endX=clamp(base[0],part.left+travel,unit-part.right-travel);
 const extent=depth*speed*.431;
 const endY=clamp(base[1],65,102-Math.abs(extent));
 const footfall=[endX+travel*reach,endY+extent*reach-lift*cfg[arm?2:3]*scale];
 const pitch=-.29*side*Math.sin(turn*swing);
 const u=foot[0]-ankle[0],v=foot[1]-ankle[1];
 const wrist=[footfall[0]-u*Math.cos(pitch)+v*Math.sin(pitch),
              footfall[1]-v*Math.cos(pitch)-u*Math.sin(pitch)];
 const root=add(origin,drift);
 root[0]+=(arm?2.9:2.1)*side*reach;
 const h=length(hip,knee),l=length(knee,ankle),f=h/(h+l);
 const dx=wrist[0]-root[0],dy=wrist[1]-root[1];
 // Bend away from the ribcage when lifting a paw, toward the sternum at
 // the knee. The angle follows the line between the shoulder and wrist.
 const natural=knee[0]-hip[0]-(ankle[0]-hip[0])*f;
 const out=base[0]<56?-1:1;
 const bend=clamp(natural,-6,6)*.54+side*(arm?-(3.3+5.4*lift):3.4+3.3*lift)*scale+
            Math.abs(depth)*out*(1.85+2.6*lift)*scale;
 const joint=[root[0]+f*dx+bend,root[1]+f*dy-bend*dx/Math.max(24,dy)];
 c.save();
 if(shade)c.filter=row===4?'brightness(79%) saturate(91%)':'brightness(57%) saturate(78%)';
 // The last link rotates separately. This is the only rigid, flat part of
 // the stride while supported. No other foot is baked into this layer.
 c.save();c.translate(...wrist);c.rotate(pitch);c.translate(-ankle[0],-ankle[1]);
 strip(c,part,ankle[1]-5,unit);c.restore();
 bone(c,part,knee,ankle,joint,wrist,knee[1]-5,ankle[1]+3);
 bone(c,part,hip,knee,root,joint,0,knee[1]+4);
 c.restore();
 return {footfall,width,contact:at<=plant,grip:[footfall[0]+Math.sin(pitch)*4,footfall[1]-Math.cos(pitch)*4]};
}
function pose(rig,row,k,kind,armored){
 const cv=createCanvas(unit*ss,unit*ss),c=cv.getContext('2d');
 c.scale(ss,ss);
 const cfg=configs[kind],weight=armored?.93:1,phase=turn*k/period;
 const sway=Math.sin(phase),side=Math.sin(row*Math.PI/4);
 const drift=[sway*cfg[5]*(1-.49*side),cfg[4]*sway*sway*weight];
 const roll=(armored?.013:.026)*Math.sin(phase+.37);
 const hands=[],support=[];
 const order=armored?[[3,2,1,0,-1],[3,1,2,0,-1],[3,1,2,0,-1],[1,3,0,2,-1],[1,0,3,2,-1]][row]:
   [[3,2,1,0,-1],[3,1,2,-1,0],[3,1,2,-1,0],[1,3,0,-1,2],[1,0,-1,3,2]][row];
 for(const i of order){
  if(i===-1){
   c.save();c.translate(56+drift[0],53+drift[1]);c.rotate(roll);
   c.drawImage(rig[row].trunk,-56,-53,unit,unit);c.restore();
  }else{
   const link=reference(rig,row,i);
   const p=gait(c,link,row,i,k,cfg,drift,weight);
   if(p.contact)support.push([...p.footfall,p.width]);
   if(i<2)hands[i]=p.grip;
  }
 }
 return {cv,hands:hands.flat(),support};
}
// Clean tips of hair at the edge of the overlap masks. Retain only the
// connected figure and register pressure under the actual painted pad.
function measure(bytes,n,hits,id,stats){
 const q=new Int32Array(n*n),visited=new Uint8Array(n*n);
 const edges=[1,-1,n,-n,n+1,n-1,1-n,-1-n];
 for(let i=3;i<bytes.length;i+=4)bytes[i]=Math.round(bytes[i]/51)*51;
 let start=0,largest=0,total=0;
 for(let i=0;i<visited.length;i++){
  if(visited[i]||bytes[i*4+3]<65)continue;
  let count=1;
  q[0]=i;visited[i]=1;
  for(let k=0;k<count;k++)for(const d of edges){
   const j=q[k]+d;
   if(!visited[j]&&bytes[j*4+3]>64){q[count++]=j;visited[j]=1}
  }
  total+=count;
  if(count>largest){largest=count;start=i}
 }
 if(largest<.061*n*n)throw Error('Missing silhouette at '+id);
 if(total-largest>stats.trim[0])stats.trim=[total-largest,id];
 visited.fill(0);visited[start]=1;q[0]=start;
 let count=1,cut=0;
 for(let k=0;k<count;k++)for(const d of edges){
  const j=q[k]+d;
  if(!visited[j]&&bytes[j*4+3]>64){q[count++]=j;visited[j]=1}
 }
 for(let i=0;i<visited.length;i++){
  const x=i%n,y=(i-x)/n;
  if(!x||x>=n-1||!y||y>=n-1){if(visited[i])cut++}
  else if(visited[i]||bytes[4*i+3]===51&&edges.some(d=>visited[i+d]))continue;
  bytes[i*4+3]=0;
 }
 if(cut>stats.cut[0])stats.cut=[cut,id];
 return hits.map(([x,y,w])=>{
  const a=Math.round(x*n/unit),b=Math.round(y*n/unit);
  let best=Infinity,foot;
  for(let i=-7;i<=7;i++)for(let j=-8;j<=4;j++){
   const X=i+a,Y=j+b,p=Y*n+X;
   if(!visited[p])continue;
   const cost=i*i+.86*(j+1)**2+(visited[p+n]?5:0);
   if(cost<best){best=cost;foot=[X,Y+1,Math.round(w*n/unit)]}
  }
  if(!foot)throw Error('Missed contact '+id+' at '+a+','+b);
  if(best>stats.error[0])stats.error=[Math.round(best),id];
  return foot;
 });
}
async function write(sheet,def,kind,armor,stats){
 const name=path.basename(sheet.file),file=path.join(root,'march/rest-and-actions',name);
 const src=fs.readFileSync(file),im=await loadImage(src);
 const {width,height,columns}=sheet,n=width/columns;
 const raw={width,height,channels:4};
 const data=await sharp(src).ensureAlpha().raw().toBuffer(),rig=prepare(im,n,def);
 const moves=[];
 for(let row=0;row<5;row++)for(let k=0;k<period;k++){
  const {cv,hands,support}=pose(rig,row,k,kind,armor);
  const bytes=await sharp(Buffer.from(cv.getContext('2d').getImageData(0,0,cv.width,cv.height).data),{raw:{width:unit*ss,height:unit*ss,channels:4}})
    .resize(n,n).raw().toBuffer();
  moves.push(measure(bytes,n,support,name+'/'+row+'/'+(k+1),stats));
  sheet.hands[row*columns+k+1]=hands.map(x=>round(x*n/unit));
  for(let j=0;j<n;j++)bytes.copy(data,((row*n+j)*width+(k+1)*n)*4,j*n*4,(j+1)*n*4);
 }
 const quality=Number(option('quality'))||(armor?79:86);
 const bytes=await sharp(data,{raw}).webp({quality,alphaQuality:100,effort:5,smartSubsample:!armor}).toBuffer();
 sheet.steps=moves;
 sheet.sha256=crypto.createHash('sha256').update(bytes).digest('hex');
 fs.writeFileSync(path.join(output,name),bytes);
 stats.total+=bytes.length;stats.before+=src.length;stats.sheets++;
 console.log(name,src.length,'=>',bytes.length);
}
async function bake(){
 fs.mkdirSync(output,{recursive:true});
 const stats={sheets:0,trim:[0],cut:[0],error:[0],total:0,before:0};
 for(const sheet of manifest.atlases){
  const id=path.basename(sheet.file,'.webp'),armor=id.startsWith('armor-');
  // The royal turnarounds have their own fitted articulated rig.
  if(/^armor-(ironback|shadowhand|emberwood)-/.test(id))continue;
  if(filter.length&&!filter.includes(id)&&!(filter.includes('bare')&&!armor)&&!(filter.includes('armor')&&armor))continue;
  if(bare[id])await write(sheet,bare[id],id,false,stats);
  if(armor){
   const n=sheet.width/sheet.columns;
   const src=path.join(root,'march/rest-and-actions',id+'.webp');
   const alpha=await sharp(src).extract({left:0,top:0,width:n,height:5*n}).ensureAlpha().extractChannel('alpha').raw().toBuffer();
   const {kind,parts}=fitArmor(id,alpha,n);
   await write(sheet,parts,kind,true,stats);
  }
 }
 fs.writeFileSync(path.join(output,'manifest.json'),JSON.stringify(manifest)+'\n');
 console.log(stats);
}
bake().catch(e=>{console.error(e);process.exitCode=1});
