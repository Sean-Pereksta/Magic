/* Test the game page itself. Identical poses must still paint the same
 * armor and equipment when the crowd takes its shorter drawing path. */
'use strict';
const assert=require('node:assert/strict'),path=require('node:path'),{pathToFileURL}=require('node:url');
const {chromium}=require('playwright');

(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
 try{
  const page=await browser.newPage({viewport:{width:1440,height:810}}),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  const file=process.argv[2]||path.resolve(__dirname,'../../apes-together-strong.html');
  await page.goto(pathToFileURL(file).href,{timeout:90000});
  await page.waitForFunction(()=>window.ATSVisualAssets?.status==='ready',null,{timeout:60000});
  const report=await page.evaluate(async()=>{
   const cv=document.createElement('canvas');cv.width=cv.height=160;
   const c=cv.getContext('2d',{willReadFrequently:true}),r=new ATSRenderer(cv);
   r.quality='high';r.busyScene=true;r.time=32;r.camera.zoom=1;r.detailLevel=0;r.reducedMotion=false;
   const assets=ATSVisualAssets,tribeId='ironback';
   const dummy={tribe:{id:tribeId},time:r.time};
   r._tribalGame=dummy;
   const draw=(a,quick)=>{
    c.clearRect(0,0,160,160);c.save();c.translate(80,113);
    if(quick){
     if(!r.drawMarcher(c,a))throw Error('Unexpected fallback '+a.id);
    }else r.drawApe(c,a,false);
    c.restore();
    return c.getImageData(0,0,160,160).data;
   };
   const bodies=[null,'basicArmor','reinforcedArmor','heavyArmor'];
   const seen=new Set();
   let count=0,worst=0,exceptions=0;
   for(const species of ATSCharacterArt.species)for(const body of bodies){
    const a={id:'unit-'+count,species,age:100,hp:110,maxHp:110,state:'follow',
     phase:count*.91,x:11,y:22,dir:.42,visualDir:.55,outfit:{body},bodyScale:1,moving:true};
    const sheet='characters-'+ATSOutfitArt.marchFor(a,{tribeId});
    assets.beginFrame();await assets.preload([sheet]);
    if(!assets.get(sheet))throw Error(sheet+' missing');
    seen.add(sheet);
    for(let i=0;i<8;i++){
     r.time+=.053;
     a.visualDir=Math.atan2(Math.sin(i*Math.PI/4)/.42-Math.cos(i*Math.PI/4)/.8,
       Math.sin(i*Math.PI/4)/.42+Math.cos(i*Math.PI/4)/.8);
     a.x+=5;a.y+=1;a.moving=i!==0;
     if(i===2||i===5)a.equipment={spear:true};else delete a.equipment;
     if(i===4)a.shield={hp:170,maxHp:180};else delete a.shield;
     const before=JSON.stringify(a),normal=draw(a,false),fast=draw(a,true);
     if(before!==JSON.stringify(a))throw Error(a.id+' mutated');
     let pixels=0,delta=0;
     for(let k=0;k<fast.length;k+=4){
      if(normal[k+3]>32)pixels++;
      for(let j=0;j<4;j++)delta+=Math.abs(fast[k+j]-normal[k+j]);
     }
     if(pixels<80)throw Error('Blank '+a.id);
     const error=delta/(4*pixels);worst=Math.max(error,worst);
     if(error>.2)throw Error('Diverged '+a.id+' '+species+' '+body+' direction '+i+' '+error);
     count++;
    }
    for(const extra of [{age:9},{champion:{archetype:'wallbreaker'}},{carrying:'wood'},
     {palisadeClimb:{}},{siegeTransition:{}},{kingdomMission:{pack:'food'}},{hp:9},{hitTimer:.2}]){
     if(r.drawMarcher(c,{...a,...extra}))throw Error('Missing special overlay');
     exceptions++;
    }
   }
   return {count,sheets:seen.size,worst,exceptions,errors:assets.failures};
  });
  assert.equal(report.count,192);assert.equal(report.sheets,24);
  assert.deepEqual(report.errors,[]);assert.deepEqual(errors,[]);
  console.log(report);
  // Compare a full interleaved draw list with the ordinary per-actor path.
  // A champion, a worker and trees interrupt runs. Later actors must not
  // inherit transforms, clipping or alpha from a preceding run.
  const grouped=await page.evaluate(async()=>{
   const g=new ATSGame('TEAL'),w=g.world,cv=document.createElement('canvas');
   cv.style.cssText='position:fixed;left:0;top:0;width:960px;height:580px';
   document.body.append(cv);
   const r=new ATSRenderer(cv);r.quality='high';r.camera.zoom=1.17;r.reducedMotion=true;
   w.ensure(0,0,1120);w.reveal(0,0,1140);g.time=20;g.viewRadius=980;
   const types=ATSCharacterArt.species,ids=new Set();
   for(let i=0;i<120;i++){
    const a=g.makeApe((i%15-7)*36,(Math.floor(i/15)-4)*50,'follow');
    a.phase=i/13;a.species=types[i%6];a.age=200;a.bodyScale=1+(i%5-2)*.025;
    a.dir=a.visualDir=(i%8)*Math.PI/4;a.moving=i%2===1;
    a.outfit={body:i%3?'reinforcedArmor':null};
    if(i===22)a.champion={archetype:'wallbreaker',prisonChampion:true};
    if(i===55)a.carrying='wood';
    if(i%11===0)a.equipment={spear:true};
    ids.add('characters-'+ATSOutfitArt.marchFor(a,{tribeId:g.tribe.id}));
   }
   ATSVisualAssets.beginFrame();await ATSVisualAssets.preload([...ids]);
   g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
   for(let i=0;i<8;i++)r.draw(g,0);
   const fast=r.drawMarcher,frame=()=>{
    r.draw(g,0);
    return r.ctx.getImageData(0,0,cv.width,cv.height).data;
   };
   r.drawMarcher=null;
   const normal=frame();let marched=0;
   r.drawMarcher=function(c,a,prepared){
    const drawn=fast.call(this,c,a,prepared);
    if(prepared&&drawn)marched++;
    return drawn;
   };
   const quick=frame();
   let error=0,large=0;
   for(let i=0;i<quick.length;i+=4){
    const diff=Math.abs(quick[i]-normal[i])+Math.abs(quick[i+1]-normal[i+1])+Math.abs(quick[i+2]-normal[i+2]);
    error+=diff;if(diff>90)large++;
   }
   cv.remove();return {marched,mean:error/(quick.length*.75),large};
  });
  assert.ok(grouped.marched>90,JSON.stringify(grouped));
  assert.ok(grouped.mean<.5&&grouped.large<600,JSON.stringify(grouped));
  console.log(grouped);

 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
