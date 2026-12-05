'use strict';
const assert=require('node:assert/strict'),path=require('node:path'),{pathToFileURL}=require('node:url');
const {chromium}=require('playwright');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
 try{
  const page=await browser.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href);
  await page.waitForFunction(()=>window.ATSVisualAssets?.status!=='loading'&&window.ATSCharacterArt,null,{timeout:60000});
  const report=await page.evaluate(async()=>{
   const assets=ATSVisualAssets,cm=assets.manifest.characters,sheets=assets.manifest.march.atlases;
   const cv=document.createElement('canvas');cv.width=cv.height=256;
   const c=cv.getContext('2d',{willReadFrequently:true}),r=new ATSRenderer(cv);
   r.time=1;r.camera.zoom=1;r.detailLevel=0;r.reducedMotion=false;
   const draw=c.drawImage.bind(c),seen=[];
   c.drawImage=(im,...args)=>{const id=sheets.find(s=>assets.images[s.id]===im)?.id;if(id)seen.push([id,...args,c.getTransform().a]);draw(im,...args)};
   c.translate(128,150);
   for(const s of sheets){
    const [im]=await assets.preload([s.id]),frames=cm.frames[s.id.slice(11)];
    if(!im||im.naturalWidth!==s.width||im.naturalHeight!==s.height)throw Error(s.id+' decode');
    if(s.columns!==34||s.origins.length!==105)throw Error(s.id+' incomplete actions');
    for(let row=0;row<5;row++)for(let col=0;col<s.columns;col++){
     const f=frames[row+':'+col];
     if(f.x!==col*f.w||f.y!==row*f.h||!Number.isFinite(f.anchorX+f.anchorY)||!(f.scale>0))throw Error(s.id+' crop');
     if(col<13&&(f.anchorX!==f.w/2||Math.abs(f.anchorY/f.h-100/112)>1e-6))throw Error(s.id+' origin');
    }
   }
   const a={id:'walk',species:'gorilla',hp:100,maxHp:100,x:0,y:0,moving:true,dir:0,age:240,state:'follow'};
   const rows=[2,1,0,1,2,3,4,3];
   for(let i=0;i<8;i++){
    const t=i*Math.PI/4,x=Math.cos(t)/.8,y=Math.sin(t)/.42;
    a.dir=Math.atan2(y-x,x+y);
    c.save();c.scale(Math.cos(a.dir)<-.15?-1:1,1);r.drawPrimateGeometry(c,a);c.restore();
    const f=seen.at(-1);
    if(!f||f[0]!=='characters-march-gorilla'||f[2]!==rows[i]*112||Math.sign(f[9])!==(i>=3&&i<=5?-1:1))throw Error('Facing '+i+' '+JSON.stringify(f));
   }
   const steps=new Set();
   for(let i=0;i<49;i++){a.x+=82/48;r.time+=1/60;r.drawPrimateGeometry(c,a);steps.add(seen.at(-1)[1])}
   r.reducedMotion=true;r.drawPrimateGeometry(c,a);
   if(seen.at(-1)[1]!==0)throw Error('Reduced motion must use resting pose');
   await assets.preload(['characters-march-armor-gorilla-tier3']);
   r.drawPrimateGeometry(c,{...a,champion:{prisonChampion:true}});
   if(seen.at(-1)[0]!=='characters-march-armor-gorilla-tier3')throw Error('Champion armor');
   for(const tribeId of ['ironback','shadowhand','emberwood']){
    r.drawPrimateGeometry(c,{...a,id:'king',tribeId},{king:true});
    if(seen.at(-1)[0]!=='characters-march-'+tribeId)throw Error(tribeId);
   }
   for(const [i,kind] of ['pistol','rifle','machine','sniper'].entries()){
    r.drawHuman(c,{...a,id:'soldier',type:'human',kind});
    if(seen.at(-1)[0]!=='characters-march-human'+i)throw Error(kind);
   }
   return {sheets:sheets.length,steps:steps.size,failures:assets.failures};
  });
  assert.deepEqual(report,{sheets:64,steps:12,failures:[]});assert.deepEqual(errors,[]);console.log(report);
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});

