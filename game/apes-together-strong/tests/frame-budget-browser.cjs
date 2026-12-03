'use strict';
const assert=require('node:assert/strict'),{chromium}=require('playwright');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});
 try{
  const page=await browser.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(require('url').pathToFileURL(require('path').resolve(__dirname,'../../apes-together-strong.html')).href);
  await page.click('#newRun');await page.waitForFunction(()=>ATS.screen==='play');
  await page.evaluate(()=>{
   const g=ATS.game,r=ATS.renderer,draw=r.draw,update=g.update;
   window.paints=0;window.steps=[];
   r.draw=function(...args){paints++;return draw.apply(this,args)};
   g.update=function(dt,...args){steps.push(dt);return update.call(this,dt,...args)};
   g.performance.frame=()=>{g.performance.ema=45};
  });
  await page.waitForFunction(()=>steps.includes(1/30));
  await page.locator('#fieldTools button').first().click();
  await page.getByRole('button',{name:'Kingdom map',exact:true}).click();
  await page.waitForTimeout(250);
  const before=await page.evaluate(()=>[paints,ATS.game.time]);
  await page.waitForTimeout(450);
  const after=await page.evaluate(()=>[paints,ATS.game.time]);
  assert.equal(after[0],before[0]);assert(after[1]>before[1]);
  await page.getByRole('button',{name:'Exit map'}).click();
  await page.waitForFunction(n=>paints>n,before[0]);
  await page.evaluate(()=>{steps.length=0;ATS.game.performance.frame=()=>{ATS.game.performance.ema=17}});
  await page.waitForFunction(()=>steps.includes(1/60));
  assert.deepEqual(errors,[]);
  console.log('PASS adaptive ticks, map culling, continuous simulation and recovery');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
