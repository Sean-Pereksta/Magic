/* Actual offline decode, every armor/action/facing, production UI and mobile. */
'use strict';
const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict'),{pathToFileURL}=require('node:url'),{chromium}=require('playwright');
(async()=>{
 const browser=await chromium.launch({headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{}),args:['--disable-dev-shm-usage']});const errors=[],remote=[],out=process.env.QA_ARTIFACT_DIR||path.join(__dirname,'../../../../work/armor-qa');fs.mkdirSync(out,{recursive:true});
 try{
  const page=await browser.newPage({viewport:{width:1440,height:1024}});page.on('pageerror',e=>{errors.push(e.message);console.error(e.message)});page.on('request',r=>{if(/^https?:/.test(r.url()))remote.push(r.url())});const url=pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href;
  await page.goto(url);await page.waitForFunction(()=>ATSVisualAssets.status==='ready');
  const coverage=await page.evaluate(async()=>{
   const assets=ATSVisualAssets,m=assets.manifest.march,cv=document.createElement('canvas');cv.width=cv.height=240;const r=new ATSRenderer(cv);cv.width=cv.height=240;r.camera.zoom=1;r.time=1.23;r.detailLevel=0;r.quality='high';r._tribalGame={tribe:{id:'ironback'}};const ctx=cv.getContext('2d'),hashes=[],states=['idle','walk','run','attack','heavy','hurt','carry','climb','command','death','fallen','chop','build','gather','cook','saw'];let poses=0,workers=0;
   window.armorActor=(name,state='idle',d=0)=>{
    const [kind,look]=name.split('-'),king=['ironback','shadowhand','emberwood'].includes(kind),a={id:king?'king':'armor-qa',species:king?'gorilla':kind,tribeId:king?kind:undefined,age:120,hp:160,maxHp:160,dir:d*Math.PI/4,phase:0,state:'follow',bodyScale:1,outfit:king?{royal:({age1:'age1Royal',age2:'age2Royal',command:'commandRoyal',power:'powerRoyal',shadow:'shadowRoyal'})[look]}:{body:({tier1:'basicArmor',tier2:'reinforcedArmor',tier3:'heavyArmor'})[look]}};
    if(state==='walk'||state==='run'){a.moving=true;a.sprinting=state==='run'}
    else if(state==='attack'||state==='heavy')a.animation={kind:state==='attack'?'hook':'slam',start:1.1,duration:.5};
    else if(state==='hurt')a.hitTimer=.2;else if(state==='carry'){a.carrying='wood';a.moving=true}else if(state==='climb')a.siegeTransition={};else if(state==='command')a.animation={kind:'rally',start:1.1,duration:.5};else if(state==='death'||state==='fallen'){a.hp=0;a.deathAge=state==='death'?.1:1}else if(['chop','build','gather','cook','saw'].includes(state))a.activity=state;
    return a;
   };
   // Base bodies and fitted armor now share the same 12-frame march library.
   // Group by appearance instead of counting supplemental and human sheets.
   const appearances=[...ATSCharacterArt.species.flatMap(s=>['base','tier1','tier2','tier3'].map(t=>s+'-'+t)),
    ...['ironback','shadowhand','emberwood'].flatMap(s=>['base','age1','age2','power','command','shadow'].map(t=>s+'-'+t))];
   window.appearanceId=name=>'characters-march-'+(name.endsWith('-base')?name.slice(0,-5):'armor-'+name);
   const tile=document.createElement('canvas');tile.width=tile.height=112;
   const tc=tile.getContext('2d',{willReadFrequently:true}),seen=new Set();
   function opaque(im,f){
    if(!f||f.floor==null)return false;
    if(seen.has(f))return true;
    tc.clearRect(0,0,112,112);tc.drawImage(im,f.x,f.y,f.w,f.h,0,0,112,112);
    let ink=0;const data=tc.getImageData(0,0,112,112).data;
    for(let i=3;i<data.length;i+=4)if(data[i]>128)ink++;
    if(ink<100)return false;seen.add(f);return true;
   }
   for(const name of appearances){
    const atlas=m.atlases.find(a=>a.id===appearanceId(name));
    if(!atlas)throw Error('Missing suit '+name);
    assets.beginFrame();await assets.preload([atlas.id]);const im=assets.get(atlas.id);if(!im||im.naturalWidth!==atlas.width||im.naturalHeight!==atlas.height)throw Error('Decode '+atlas.id);r._tribalGame.tribe.id=armorActor(name).tribeId||'ironback';
    for(const state of states)for(let d=0;d<8;d++){const a=armorActor(name,state,d),p=ATSCharacterArt.resolve(a,r.time,{tribeId:a.tribeId}),f=assets.manifest.characters.frames[p.atlas]?.[p.row+':'+p.column];if(p.atlas!==atlas.id.replace('characters-','')||!opaque(im,f))throw Error('Missing '+name+' '+state+' '+d+' '+p.row+':'+p.column);if(f.x+f.w>atlas.width||f.y+f.h>atlas.height)throw Error('Crop outside '+name);ctx.clearRect(0,0,240,240);ctx.save();ctx.translate(120,190);r.drawApe(ctx,a,a.id==='king');ctx.restore();poses++;if(p.worker)workers++;}
    const a=armorActor(name,'idle',1);ctx.clearRect(0,0,240,240);ctx.save();ctx.translate(120,190);r.drawApe(ctx,a,a.id==='king');ctx.restore();let h=0;for(const v of ctx.getImageData(0,0,240,240).data)h=Math.imul(h,31)+v|0;hashes.push(h);
   }
   // IDs are deliberately different: a shared loadout must not cache per unit.
   await assets.preload([appearanceId('gorilla-tier3')]);const beforeShared=r.loadoutComposites?.entries.size||0,a=armorActor('gorilla-tier3');a.outfit.weapon='club';for(let i=0;i<80;i++){a.id='shared-'+i;ctx.save();ctx.translate(120,190);r.drawApe(ctx,a,false);ctx.restore()}
   return{atlases:appearances.length,poses,workers,uniqueAppearances:new Set(hashes).size,cache:assets.cacheStats(),loadouts:r.loadoutComposites?.entries.size||0,loadoutPixels:r.loadoutComposites?.pixels||0,sharedGrowth:(r.loadoutComposites?.entries.size||0)-beforeShared,armorComposites:!!r.outfitComposites,failures:assets.failures};
  });
  assert.equal(coverage.atlases,42);assert.equal(coverage.uniqueAppearances,42);assert.equal(coverage.poses,42*16*8);assert.equal(coverage.armorComposites,false);assert.ok(coverage.sharedGrowth<=1);assert.ok(coverage.loadouts<=1024&&coverage.loadoutPixels<=16000000);assert.ok(coverage.cache.lazy<=24);assert.deepEqual(coverage.failures,[]);
  if(process.env.ARMOR_MOTION_QA)await require('./armor-motion-capture.cjs')(page,out);
  for(const group of ['followers','kings']){
   await page.evaluate(async group=>{const names=group==='followers'?['gorilla','chimpanzee','orangutan','gibbon','mandrill','capuchin']:['ironback','shadowhand','emberwood'],looks=group==='followers'?['base','tier1','tier2','tier3']:['base','age1','age2','command','power','shadow'],cv=document.createElement('canvas');cv.id='armorGallery';document.body.replaceChildren(cv);document.body.className='';document.body.style.cssText='overflow:visible;height:auto;background:#122b27';cv.width=1440;cv.height=names.length*280;cv.style.cssText='display:block;position:relative;width:1440px;height:auto';const r=new ATSRenderer(cv);cv.width=1440;cv.height=names.length*280;r.camera.zoom=1;r.time=1.23;r.quality='high';r.detailLevel=0;const c=cv.getContext('2d');c.fillStyle='#122b27';c.fillRect(0,0,cv.width,cv.height);
    for(let row=0;row<names.length;row++)for(let col=0;col<looks.length;col++){const name=names[row]+'-'+looks[col],id=appearanceId(name);ATSVisualAssets.beginFrame();await ATSVisualAssets.preload([id]);const a=armorActor(name,'idle',1);r._tribalGame={tribe:{id:a.tribeId||'ironback'}};const w=1440/looks.length;c.save();c.translate((col+.5)*w,row*280+235);c.scale(1.75,1.75);r.drawApe(c,a,a.id==='king');c.restore();c.fillStyle='#ead5ab';c.font='15px Arial';c.textAlign='center';c.fillText(name,(col+.5)*w,row*280+268)}
   },group);await page.locator('#armorGallery').screenshot({path:path.join(out,group+'-armor.png')});
  }
  await page.goto(url);await page.waitForFunction(()=>ATSVisualAssets.status==='ready');await page.locator('#newRun').click();await page.keyboard.press('Escape');await page.evaluate(()=>{const g=ATS.game;g.apes=[];g.humans=[];g.world.objects.clear();g.world._spatial.clear();g.world.sites.clear();g.world.ensure=()=>{};g.world.getSites=()=>[];g.world.terrain=()=>({biome:'forest',water:false});g.world.waterBlocked=()=>false;g.king.x=g.king.y=0;g.commandCD=0;for(let i=0;i<8;i++){const a=g.makeApe(i*4,20,'follow');a.species='chimpanzee'}g.syncIndexes();g.command('settle');const s=g.settlements[0];s.wood=s.food=10000;s.structures.push({id:s.id+'-armor-workshop',kind:'workShelter',x:50,y:0,stage:4,hp:250,maxHp:250});g.progression.tier=2;g.progression.acknowledged=2;g.syncIndexes();window.armorVillage=s});await page.locator('#resumeRun').click();await page.keyboard.press('b');
  await page.locator('#buildResources').getByRole('button',{name:'Equipment',exact:true}).click();
  await page.locator('#equipmentCouncil').getByRole('button',{name:'Armor',exact:true}).click();
  await page.getByRole('combobox',{name:'Recipients',exact:true}).selectOption('species:chimpanzee');assert.equal(await page.locator('[data-armor-id]').count(),3);await page.locator('[data-armor-id="basicArmor"] .og-order').click();assert.equal(await page.evaluate(()=>ATS.game.equipment.batches[0].item),'basicArmor');
  await page.getByRole('combobox',{name:'Recipients',exact:true}).selectOption('king');await page.getByRole('combobox',{name:'Crafting station',exact:true}).selectOption(await page.evaluate(()=>armorVillage.id+'-armor-workshop'));assert.equal(await page.locator('[data-armor-id]').count(),5);
  await page.locator('[data-armor-id="commandRoyal"]').getByRole('button',{name:'Fit King armor',exact:true}).click();assert.equal(await page.getByRole('dialog',{name:'Confirm permanent Warlord path'}).count(),1);assert.equal(await page.evaluate(()=>ATS.game.equipment.batches.filter(b=>b.ids.includes('king')).length),0);await page.getByRole('button',{name:'Choose command path',exact:true}).click();
  await page.evaluate(()=>{const g=ATS.game;for(let i=0;i<55;i++){g.time++;g.equipment.tick(1)}ATS.equipmentUI?.update?.()});assert.equal(await page.evaluate(()=>ATS.game.equipment.armorPath()),'command');
  await page.getByRole('combobox',{name:'Recipients',exact:true}).selectOption('selected');await page.getByRole('combobox',{name:'Recipients',exact:true}).selectOption('king');for(const id of ['commandRoyal','powerRoyal','shadowRoyal'])assert.equal(await page.locator('[data-armor-id="'+id+'"]').getByRole('button',{name:'Fit King armor',exact:true}).isDisabled(),true);
  await page.setViewportSize({width:390,height:844});await page.locator('#equipmentCouncil').scrollIntoViewIfNeeded();assert.ok(await page.locator('#equipmentCouncil').evaluate(e=>e.scrollWidth-e.clientWidth)<=2);await page.screenshot({path:path.join(out,'armor-mobile.png')});assert.deepEqual(errors,[]);assert.deepEqual(remote,[]);console.log(JSON.stringify({coverage,permanentChoiceConfirmed:true,mobileOverflow:false,offline:true}));
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
