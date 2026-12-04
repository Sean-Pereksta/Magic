'use strict';
// Run after node build.cjs, with Playwright and optionally CHROMIUM_PATH.
const assert=require('node:assert/strict'),{chromium}=require('playwright');
const path=require('node:path'),{pathToFileURL}=require('node:url');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});
 try{
  const page=await browser.newPage({viewport:{width:1280,height:800}}),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href);
  await page.click('#newRun');await page.waitForFunction(()=>ATS.screen==='play');await page.keyboard.press('Escape');
  await page.evaluate(()=>{
   const g=ATS.game,w=g.world;
   g.apes=[];g.humans=[];g.vehicles=[];g.helis=[];w.objects.clear();w._spatial.clear();w.sites.clear();
   w.ensure=()=>{};w.getSites=()=>[];w.terrain=()=>({biome:'forest',water:false,road:false});
   w.settlementPlot=()=>({valid:true,trees:[],rocks:[],blocked:[]});w.waterBlocked=()=>false;
   g.spawnSites=()=>{};g.nextCoronation=()=>null;g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e9;
   g.king.x=g.king.y=0;g.commandCD=0;
   for(let i=0;i<10;i++)g.makeApe(i*4,20,'follow');
   g.syncIndexes();g.command('settle');
   const s=g.settlements[0];s.wood=0;s.food=500;s.attack=false;g.king.x=s.x;g.king.y=s.y;
  });
  await page.click('#resumeRun');await page.keyboard.press('b');
  const root=page.locator('#buildResources'),button=name=>root.getByRole('button',{name,exact:true});
  await button('Walls').click();await button('Plan village walls').click();
  await page.evaluate(()=>{
   const g=ATS.game,s=g.settlements[0];
   for(let i=0;i<100&&s.perimeter.stage==='surveying';i++)g.colonies.advancePerimeter(s);
   if(s.perimeter.stage!=='building'||s.perimeter.plots.filter(p=>p.gate).length!==4)throw Error('Invalid village plan');
  });
  await button('Build').click();await button('Walls').click();
  assert(await button('Wall plan active').isDisabled());
  assert(await root.locator('canvas[role=img]').isVisible());
  assert.equal(await root.locator('progress').count(),1);
  assert.match(await root.innerText(),/Followers climb automatically/);
  await page.setViewportSize({width:390,height:844});
  await button('Queue').click();await button('Walls').click();
  assert(await root.evaluate(n=>n.scrollWidth<=n.clientWidth+2));
  assert(await page.evaluate(async()=>await ATSWallArt.ready&&['wall2','wall3','gate2','gate3','tower1','tower2','tower3'].every(id=>ATSWallArt.get(id)?.image.naturalWidth)));
  await root.getByLabel('Wall construction').selectOption('expand');
  await root.getByLabel('Automatic upgrade target').selectOption('3');
  await root.getByLabel('Timber to keep in reserve').fill('36');
  await button('Save governor orders').click();
  assert.equal(await root.getByLabel('Wall construction').inputValue(),'expand');
  assert.equal(await root.getByLabel('Timber to keep in reserve').inputValue(),'36');
  await page.evaluate(()=>{
   const g=ATS.game,s=g.settlements[0];s.wood=500;s.food=500;
   const b=g.world.createFortification({x:-160,y:0,w:16,h:66,team:'ape',height:34});
   s.barriers.push(b);
   s.facilities.push({id:'test-tower',kind:'spearTower',x:120,y:0,hp:220,maxHp:220,stage:4});
  });
  await button('Queue').click();await button('Walls').click();
  await button('Upgrade to ironbound').click();
  assert(await button('Upgrade to ironbound').isDisabled());
  await button('Upgrade for 12 timber and 5 food').click();
  assert(await page.evaluate(()=>{
   const s=ATS.game.settlements[0];
   return s.barriers[0].orderedWallTier===3&&s.projects.some(p=>p.kind==='towerUpgrade');
  }));
  // Exercise real keyboard input across an overlapping seam in the packaged game.
  await page.evaluate(()=>{
   const g=ATS.game,w=g.world,k=g.king;
   k.x=550;k.y=0;w.ensure=()=>{};w._streaming=false;
   for(const y of [-80,-20])w.createFortification({x:600,y,w:16,h:66,team:'ape',height:34});
   const r=ATS.renderer,draw=r.drawApe;window.phases=new Set();
   r.drawApe=function(ctx,a,...args){
    if(a===k&&a.palisadeClimb)phases.add(ATSPalisadePose(a).phase);
    return draw.call(this,ctx,a,...args);
   };
  });
  await page.click('#closeBuild');await page.keyboard.down('d');
  await page.waitForFunction(()=>!!ATS.game.king.palisadeClimb,null,{timeout:8000});
  await page.keyboard.up('d');
  await page.waitForFunction(()=>!ATS.game.king.palisadeClimb&&ATS.game.king.x>620,null,{timeout:5000});
  assert(await page.evaluate(()=>phases.has('climb')&&phases.has('jump')));
  assert.deepEqual(errors,[]);console.log('PASS village wall orders, four gates, progress, duplicate prevention and narrow layout');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
