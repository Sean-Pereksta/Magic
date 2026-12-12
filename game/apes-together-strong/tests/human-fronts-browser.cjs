/* Opening a real city's intelligence panel and dispatching from reserve. */
'use strict';
const {chromium}=require('playwright'),assert=require('node:assert/strict');
(async()=>{
const b=await chromium.launch({executablePath:process.env.CHROMIUM_PATH,headless:true});
try{
for(const touch of [true,false]){
 const page=await b.newPage({viewport:touch?{width:368,height:760}:{width:1280,height:800},hasTouch:touch,isMobile:touch});
 page.setDefaultTimeout(10000);
 const errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(require('node:url').pathToFileURL(require('node:path').resolve(__dirname,'../../apes-together-strong.html')).href,{timeout:90000});
 await page.waitForFunction(()=>ATSVisualAssets.status==='ready',null,{timeout:90000});
 await page.evaluate(()=>document.querySelector('#seedInput').value='CIVIC');
 const click=locator=>touch?locator.tap():locator.click();
 await click(page.locator('#newRun'));await page.waitForFunction(()=>ATS.screen==='play');
 const setup=await page.evaluate(()=>{
  const g=ATS.game;
  g.update=()=>{};g.stats.peakCities=1;
  Object.assign(g.king,{x:4992,y:384});
  g.world.ensure(4992,384,1280);g.spawnSites();
  for(let i=0;i<12;i++)g.makeApe(g.king.x+i,g.king.y,'follow');
  g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
  g.world.reveal(4992,384,1000);
  const s=g.world.sites.get('site:6,0'),target=ATSHumanFronts.objectives(g,s).find(x=>x.kind==='commandHouse');
  ATSCityResponse.tick(g);
  Object.assign(ATS.renderer.camera,{x:target.x,y:target.y,zoom:1});
  return {site:s.id,name:s.name,target:target.id};
 });
 await page.evaluate(()=>new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r))));
 await click(page.locator('#rvCrown'));await click(page.locator('#rvNav [data-tab="threats"]'));
 const panel=page.locator('#rvPanel');
 await panel.getByLabel('Human site').selectOption(setup.site);
 assert.ok(await panel.evaluate(el=>el.scrollWidth<=el.clientWidth+1));
 await click(panel.getByRole('button',{name:'Target Command court',exact:true}));
 await click(panel.getByRole('button',{name:'Dispatch to objective',exact:true}));
 const sent=await page.evaluate(()=>{const g=ATS.game;return g.apes.map(a=>g.siege.groupFor(a)?.orders[0]?.targetId)});
 assert.equal(sent.filter(x=>x===setup.target).length,12);
 assert.deepEqual(errors,[]);
 console.log((touch?'Touch':'Desktop')+' render, panel width and dispatch to '+setup.name+' passed');
 await page.close();
}
}finally{await b.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
