/* Offline measurement only. No source artwork or frame registry is rewritten.
 * Run with Node + sharp when a directional body/compact atlas changes. */
'use strict';
const fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const sharp=require('sharp');
const root=path.join(__dirname,'../assets/visual');
const march=require('../assets/visual/march/manifest.json');
const frontier=require('../assets/visual/frontier/manifest.json');
const supports={};
const clamp=(v,a,b)=>Math.max(a,Math.min(v,b));
async function read(file){
 const bytes=fs.readFileSync(path.join(root,file));
 const {data,info}=await sharp(bytes).ensureAlpha().extractChannel('alpha').raw().toBuffer({resolveWithObject:true});
 return {data,width:info.width,hash:crypto.createHash('sha256').update(bytes).digest('hex')};
}
function measure(image,sheet,n,x0=0,y0=0,compact=false){
 const {data,width}=image;
 const out=[],bottom=new Int16Array(n);
 for(let row=0;row<sheet.rows;row++)for(let col=0;col<sheet.columns;col++){
  const x0f=x0+col*n,y0f=y0+row*n;
  // A single flyaway pixel or a semitransparent wisp is not a foot.
  let floor=-1,top=n;
  bottom.fill(-1);
  for(let y=n-1;y>=0;y--){
   const start=(y0f+y)*width+x0f;
   let count=0;
   for(let x=0;x<n;x++)if(data[start+x]>=116){
    count++;if(bottom[x]<0)bottom[x]=y;
   }
   if(count>=(n>48?2:1)){if(floor<0)floor=y;top=y}
  }
  if(floor<0)throw Error('Empty frame '+sheet.id+'/'+row+'/'+col);
  if(sheet.steps&&col>=1&&col<=12){
   // An articulated stride carries its actual support limbs. Use the
   // fixed stance plane even while a forward hand projects past it.
   const hits=sheet.steps[row*12+col-1];
   if(!hits?.length||hits.length>3)throw Error('Invalid support phase '+sheet.id+'/'+row+'/'+col);
   out.push(Math.round(100*n/112),top,hits.length);
   const scale=n*sheet.columns/sheet.width;
   for(const [x,y,w] of hits)out.push(Math.round(x*scale),Math.round(y*scale),Math.round(w*scale));
   continue;
  }
  const bands=[],depth=Math.ceil(n*.135),gap=Math.floor(n*.015);
  let start=-1,end=-1,peak=-1;
  for(let x=0;x<=n+gap;x++){
   if(x<n&&bottom[x]>=floor-depth){
    if(start<0)start=x;
    end=x;peak=Math.max(peak,Math.min(floor,bottom[x]));
   }else if(start>=0&&x-end>gap){
    const half=Math.max(1,Math.round(.054*n));
    let a=end,b=start;
    for(let i=start;i<=end;i++)if(bottom[i]>=peak-half){a=Math.min(i,a);b=Math.max(i,b)}
    bands.push({x:Math.round((a+b+1)/2),y:peak+1,w:clamp(b-a+1,2,Math.round(n*.32))});
    start=end=peak=-1;
   }
  }
  // Store up to three separate pressure points. Coarse secondary
  // contacts can be higher in the projected surface than the front paw.
  const hits=bands.sort((a,b)=>b.y-a.y||b.w-a.w).slice(0,3);
  out.push(floor+1,top,hits.length);
  for(const hit of hits)out.push(hit.x,hit.y,hit.w);
 }
 const key=sheet.id.slice('characters-'.length)+(compact?'-compact':'');
 supports[key]={hash:image.hash,cell:n,data:Buffer.from(out).toString('base64')};
}
async function main(){
 const compact=await read(march.compact.file),local=await read('frontier/compact.webp');
 for(const s of march.atlases){
  measure(await read(s.file),s,s.width/s.columns);
  const i=march.compact.ids.indexOf(s.id);
  const {cell,across}=march.compact;
  if(i>=0)measure(compact,s,cell,(i%across)*s.columns*cell,Math.floor(i/across)*s.rows*cell,true);
 }
 for(const s of frontier.sheets){
  measure(await read('frontier/'+s.file),s,s.width/s.columns);
  measure(local,s,frontier.compactCell,...s.compactXY,true);
 }
 const file=path.join(root,'province/contacts.json');
 fs.writeFileSync(file,JSON.stringify(supports,null,1)+'\n');
 console.log(Object.keys(supports).length,'appearances and variants measured,',fs.statSync(file).size,'bytes');
}
main().catch(e=>{console.error(e);process.exitCode=1});
