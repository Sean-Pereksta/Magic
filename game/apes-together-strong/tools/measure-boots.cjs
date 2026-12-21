/* Find each visible sole, including the higher foot in an oblique view.
 * Run after updating watchmen, aiming, specialist or regional turnarounds. */
'use strict';
const fs=require('node:fs'),vm=require('node:vm'),path=require('node:path'),sharp=require('sharp');
const root=path.join(__dirname,'../assets/visual'),sandbox={window:{}};
vm.runInNewContext(fs.readFileSync(path.resolve(__dirname,'../watch-art.js'),'utf8'),sandbox);
const {atRest,shouldered,specialists}=sandbox.window.ATSWatchArt;
async function measure(file,frames){
 const {data,info}=await sharp(path.join(root,file+'.webp')).ensureAlpha().raw().toBuffer({resolveWithObject:true});
 return frames.map(([x,y,w,h,ox=w*.5])=>{
  const split=Math.max(Math.ceil(.3*w),Math.min(Math.floor(.65*w),Math.round(ox)));
  return [[0,split],[split,w]].map(([left,right])=>{
   const col=[];
   for(let i=left;i<right;i++)for(let j=h-1;j>=h*.82;j--){
    if(data[4*((y+j)*info.width+x+i)+3]>145){col.push([i,j+1]);break}
   }
   if(col.length<3)return null;
   const floor=col.map(a=>a[1]).sort((a,b)=>b-a)[2];
   const edge=col.filter(a=>a[1]>=floor-h*.019).map(a=>a[0]);
   const start=Math.min(...edge),end=Math.max(...edge);
   return [Math.round((start+end+1)/2),floor,end-start+1];
  });
 });
}
(async()=>{
 const data={};
 for(const [id,name,frames] of [
  ['province-watchmen','province/watchmen',atRest.flat()],
  ['province-aiming','province/aiming',shouldered.flat()],
  ['province-specialists','province/specialists',specialists.flat()],
  ['ascendant','ascendant',require('../assets/visual/ascendant.json').frames.slice(25,60)]
 ])data[id]=await measure(name,frames);
 fs.writeFileSync(path.join(root,'province/boots.json'),JSON.stringify(data)+'\n');
 console.log('Measured',Object.values(data).flat().length,'uniforms and headings');
})().catch(e=>{console.error(e);process.exitCode=1});
