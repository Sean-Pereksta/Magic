/* Create one resident atlas from finished suits, averaging each source
 * square in isolation. Fully transparent RGB never leaks into a neighbour.
 * Requires Node and sharp. Run measure-contacts.cjs after this tool. */
'use strict';
const crypto=require('node:crypto'),fs=require('node:fs'),path=require('node:path');
const sharp=require('sharp');
const root=path.resolve(__dirname,'../assets/visual');
const file=path.join(root,'march/manifest.json');
const data=JSON.parse(fs.readFileSync(file));
const hash=b=>crypto.createHash('sha256').update(b).digest('hex');
(async()=>{
 const sheets=data.atlases.filter(a=>a.upgrade),{cell,across}=data.compact;
 const w=34*cell,h=5*cell,width=across*w,height=Math.ceil(sheets.length/across)*h;
 const pixels=Buffer.alloc(width*height*4);
 for(const [i,s] of sheets.entries()){
  const bytes=fs.readFileSync(path.join(root,s.file)),factor=s.width/w;
  if(hash(bytes)!==s.sha256||s.height!==h*factor||!Number.isInteger(factor))throw Error('Invalid '+s.file);
  const b=await sharp(bytes).ensureAlpha().raw().toBuffer();
  const startX=i%across*w,startY=Math.floor(i/across)*h;
  for(let y=0;y<h;y++)for(let x=0;x<w;x++){
   let red=0,green=0,blue=0,alpha=0;
   const top=(y*s.width+x)*factor*4;
   for(let j=0;j<factor;j++){
    const base=top+j*s.width*4;
    for(let k=base;k<base+factor*4;k+=4){
     const a=b[k+3];
     red+=b[k]*a;green+=b[k+1]*a;blue+=b[k+2]*a;alpha+=a;
    }
   }
   if(!alpha)continue;
   const p=((startY+y)*width+startX+x)*4;
   pixels[p]=Math.round(red/alpha);pixels[p+1]=Math.round(green/alpha);pixels[p+2]=Math.round(blue/alpha);
   pixels[p+3]=Math.round(alpha/(factor*factor));
  }
 }
 const packed=await sharp(pixels,{raw:{width,height,channels:4}}).webp({quality:61,alphaQuality:94,effort:5}).toBuffer();
 fs.writeFileSync(path.join(root,data.compact.file),packed);
 Object.assign(data.compact,{ids:sheets.map(s=>s.id),sha256:hash(packed)});
 fs.writeFileSync(file,JSON.stringify(data)+'\n');
 console.log(sheets.length,'fitted sheets packed,',packed.length,'bytes');
})().catch(e=>{console.error(e);process.exitCode=1});
