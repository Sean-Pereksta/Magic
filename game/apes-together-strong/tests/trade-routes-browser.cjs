'use strict';
const {chromium}=require('playwright');
const assert=require('node:assert/strict');
const {pathToFileURL}=require('node:url');
const path=require('node:path');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
 const page=await browser.newPage({viewport:{width:360,height:760},isMobile:true,hasTouch:true});
 const errors=[];page.on('pageerror',e=>errors.push(e.message));
 const panel=page.locator('#rvPanel');
 const tap=label=>panel.getByRole('button',{name:label,exact:true}).tap();
 const field=name=>panel.getByLabel(name,{exact:true});
 const fits=async()=>assert.ok(await panel.evaluate(el=>el.scrollWidth<=el.clientWidth+1),'controls fit horizontally');
 try{
  page.setDefaultTimeout(12000);
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href,{timeout:90000});
  await page.waitForFunction(()=>ATSVisualAssets.status==='ready',null,{timeout:90000});
  await page.locator('#newRun').tap();
  await page.waitForFunction(()=>ATS.screen==='play');
  await page.evaluate(()=>{
   const g=ATS.game;g.update=()=>{};
   g.humans=[];g.vehicles=[];g.humanGrid.rebuild([]);g.vehicleGrid.rebuild([]);
   g.progression.tier=2;g.progression.acknowledged=2;
   for(const [id,name,x,count] of [['wood','Cedar Ridge',0,100],['port','Windward Harbor',860,32]]){
    const s={id,name,x,y:0,population:count,food:x?0:700,wood:165,radius:140,level:1};
    g.settlements.push(s);
    for(let i=0;i<count;i++)g.makeApe(x+i,0,'settled',id);
    g.syncIndexes();g.refreshSettlements();g.colonies.init(s);
   }
  });
  await page.locator('#rvCrown').tap();await page.locator('#rvOrders').tap();await page.locator('#rvNav [data-tab="trade"]').tap();
  await panel.locator('summary').tap();await fits();
  await field('Food target').fill('550');
  await tap('Save requests');
  await field('Cargo').selectOption('food');await field('Interval').selectOption('45');
  await tap('Open route');await fits();
  await tap('Pause');assert.equal(await page.evaluate(()=>ATS.game.settlements[0].tradeRoutes[0].paused),true);
  await tap('Resume');
  const result=await page.evaluate(()=>{
   const g=ATS.game,s=g.settlements[0];
   ATSTrade.service(g,s);
   const [{mission,route}]=ATSTrade.routes(g);
   return [s.tradeGoals.food,s.food,route.interval,mission?.members.length];
  });
  assert.deepEqual(result,[550,660,45,3]);
  await page.locator('#rvNav [data-tab="trade"]').tap();await tap('Bring home');
  await page.setViewportSize({width:812,height:375});await fits();
  assert.ok(await page.evaluate(()=>ATSTrade.routes(ATS.game)[0].mission.returning));
  await field('Settlement').selectOption('port');
  await field('Direction').selectOption('in');
  await field('Cargo').selectOption('wood');await tap('Update route');
  assert.equal(await page.evaluate(()=>ATS.game.settlements[0].tradeRoutes[0].mode),'wood');
  await page.locator('#rvLegacy').tap();
  const council=page.locator('#settlementList');
  await council.getByRole('button',{name:'Trade',exact:true}).tap();
  await council.getByLabel('Cargo',{exact:true}).selectOption('needs');
  await council.getByRole('button',{name:'Update route',exact:true}).tap();
  assert.equal(await page.evaluate(()=>ATS.game.settlements[0].tradeRoutes[0].mode),'needs');
  assert.deepEqual(errors,[]);
  console.log('Touch trade passed in portrait and landscape including requests, dispatch, pause, recall and editing by importer.');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
