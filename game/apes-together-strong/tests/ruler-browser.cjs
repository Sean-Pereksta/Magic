/* Integration against the lobby's actual single-file build. Run with Playwright. */
'use strict';
const {chromium}=require('playwright');
const assert=require('node:assert/strict');
const {pathToFileURL}=require('node:url');
const path=require('node:path');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
 const errors=[];
 try{
  const page=await browser.newPage({viewport:{width:390,height:844},hasTouch:true,isMobile:true});
  page.setDefaultTimeout(15000);
  page.on('pageerror',e=>{errors.push(e.message);console.error(e.message)});
  const touch=sel=>page.locator(sel).tap(),tab=name=>touch('#rvNav [data-tab="'+name+'"]');
  const panel=page.locator('#rvPanel');
  const act=name=>panel.getByRole('button',{name,exact:true}).tap();
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href,{timeout:90000});
  await page.locator('#seedInput').fill('CIVIC');
  await touch('#newRun');await page.waitForFunction(()=>ATS.game?.time>0);
  await touch('#rvCrown');
  assert.equal(await page.evaluate(()=>ATS.screen),'overview');
  assert.ok(await page.locator('#rvEnter').isDisabled());
  await touch('#closeOverview');
  await page.evaluate(()=>{
   const g=ATS.game;
   g.progression.tier=2;g.progression.acknowledged=2;
   g.king.hp=g.king.maxHp=10000;
   for(const [id,name,x,y,count] of [['hill','Cedar Ridge',0,0,100],['sea','Tidewater',1800,500,52]]){
    const s={id,name,x,y,level:5,radius:260,food:720,wood:540,livingFounding:true};
    g.settlements.push(s);
    for(let i=0;i<count;i++)g.makeApe(x+i%10*8,y+Math.floor(i/10)*8,'settled',id);
    g.syncIndexes();g.refreshSettlements();g.colonies.init(s);g.kingdom.ensure(s);
   }
   for(let i=0;i<46;i++)g.makeApe(110+i,110,'follow');
   g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
   g.world.ensure(4992,384,1280);
   for(let x=0;x<5500;x+=720)g.world.reveal(x,384,1050);
   const site=g.world.sites.get('site:6,0');
   g.world.reveal(site.x,site.y,980);
   ATSTrade.connect(g,g.settlements[0],'sea');
   const a=ATSFieldArmies.create(g,{count:16,name:'River Guard'});
   const b=ATSFieldArmies.create(g,{count:24,name:'Ash Watch'});
   if(!a||!b)throw Error('Missing field apes');
  });
  await page.keyboard.press('Shift+m');
  await page.waitForFunction(()=>ATS.screen==='ruler');
  await page.waitForFunction(()=>document.getElementById('rvClock').getAttribute('aria-pressed')==='true');
  const liveTime=await page.evaluate(()=>ATS.game.time);
  await page.waitForFunction(t=>ATS.game.time>t+.1,liveTime);
  await touch('#rvClock');
  assert.equal(await page.locator('#rvClock').getAttribute('aria-pressed'),'false');
  await touch('#rvExpand');assert.ok(await page.locator('#rvDesk').isHidden());
  await touch('#rvLabels');assert.equal(await page.locator('#rvLabels').getAttribute('aria-pressed'),'false');
  await touch('#rvLabels');await touch('#rvExpand');
  const paused=await page.evaluate(()=>[ATS.game.time,ATS.game.world.chunks.size]);
  for(const [width,height] of [[390,844],[320,640],[740,360],[1280,800]]){
   await page.setViewportSize({width,height});
   for(const id of ['realm','build','trade','provinces','hosts','threats']){
    await tab(id);
    assert.ok(await panel.evaluate(el=>el.scrollWidth<=el.clientWidth+1&&el.clientHeight>100),id+' at '+width);
    assert.ok(await page.locator('#rvMap').evaluate(el=>el.clientWidth>120&&el.clientHeight>120));
   }
  }
  await touch('#rvZoomOut');await touch('#rvZoomIn');await touch('#rvFit');
  assert.deepEqual(await page.evaluate(()=>[ATS.game.time,ATS.game.world.chunks.size]),paused,'inspection stays paused and never streams unseen terrain');
  await tab('hosts');
  await touch('#rvWatch');
  assert.ok(await page.locator('#rvTracking').isVisible());
  await touch('#rvTracking');
  await touch('#rvFit');
  await act('Move');
  assert.ok(await page.locator('#rvOrder').isVisible());
  await touch('#rvCancel');
  assert.equal(await page.evaluate(()=>ATSFieldArmies.list(ATS.game)[0].order),'Following');
  await act('Guard');
  await page.locator('#rvMap').tap();
  assert.ok(await page.locator('#rvOrder').isHidden());
  assert.deepEqual(await page.evaluate(()=>ATSFieldArmies.list(ATS.game).map(a=>a.order)),['Guarding','Following']);
  await tab('threats');
  await panel.getByLabel('Human site').selectOption('site:6,0');
  await panel.locator('button[aria-label^="Target "]:enabled').first().tap();
  await panel.getByLabel('Dispatch force').selectOption('banner-1');
  await act('Dispatch to objective');
  assert.deepEqual(await page.evaluate(()=>ATSFieldArmies.list(ATS.game).map(a=>a.order)),['Guarding','Attacking']);
  await tab('hosts');
  const selected=await page.evaluate(()=>ATSFieldArmies.list(ATS.game).map(a=>[a.x,a.y]));
  await touch('#rvClock');
  await page.waitForFunction(points=>ATSFieldArmies.list(ATS.game).some((a,i)=>Math.hypot(a.x-points[i][0],a.y-points[i][1])>6),selected);
  await page.evaluate(()=>ATS.game.king.hp-=5);
  await page.waitForFunction(()=>document.getElementById('rvClock').getAttribute('aria-pressed')==='false');
  await touch('#rvLegacy');await touch('#rvEnter');
  assert.equal(await page.locator('#rvClock').getAttribute('aria-pressed'),'false','opening from council keeps planning paused');
  await touch('#rvLeave');
  await page.waitForFunction(()=>ATS.screen==='play');
  await touch('#pauseButton');
  // Simulate a long, explored world without waiting for hours of play.
  await page.evaluate(()=>{ATS.game.stats.largeRunFixture='x'.repeat(5400000)});
  await touch('#saveRun');
  await page.waitForFunction(()=>JSON.parse(localStorage.getItem('ats-crown-save-v1'))?.largeReign===1);
  await page.reload({timeout:90000});
  await touch('#continueRun');
  await page.waitForFunction(()=>ATS.screen==='play');
  await touch('#rvCrown');
  assert.deepEqual(await page.evaluate(()=>[ATS.screen,ATS.game.stats.largeRunFixture.length,
   ATSFieldArmies.list(ATS.game).map(a=>a.name),ATSTrade.routes(ATS.game).length]),['ruler',5400000,['River Guard','Ash Watch'],1]);
  const stale=await page.evaluate(async()=>{
   const key='test-ats-pending',store=ATSReignStorage.create(key);
   const pending=store.write({test:'x'.repeat(2500000)});
   store.remove();await pending;
   return localStorage.getItem(key);
  });
  assert.equal(stale,null);
  assert.deepEqual(errors,[]);
  console.log('Ruler unlock, 4 screen sizes, paused map, independent orders, city dispatch, large save reload and interrupted writes passed.');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
