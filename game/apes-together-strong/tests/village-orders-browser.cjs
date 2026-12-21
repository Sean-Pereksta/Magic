/* Run against the actual distribution page with a settled campaign. */
'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {pathToFileURL}=require('node:url'),{chromium}=require('playwright');
function found(){
 const g=ATS.game;
 g.apes=[];g.humans=[];g.vehicles=[];g.helis=[];g.world.sites.clear();g.spawnSites=()=>{};g.responseDirector=()=>{};
 g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e8;g.king.hp=g.king.maxHp=9999;
 g.settlements=['Moonroot','Canopy Hollow','Stone Ridge','South Fork'].map((name,i)=>({id:'village'+i,name,x:i*1340,y:0,
  level:8,radius:350,developedRadius:350,population:[120,106,110,17][i],food:i===1?48:900,wood:225,gardens:12,age:0,birthTimer:-1e8}));
 for(const s of g.settlements)for(let i=0;i<s.population;i++){
  const a=g.makeApe(s.x+Math.cos(i*2.399)*55,Math.sin(i*2.399)*55,'settled',s.id);
  if(!i)Object.assign(a,{species:'gorilla',trainingLevel:3,veteran:true});
 }
 g.syncIndexes();g.refreshSettlements();
 for(const s of g.settlements){
  g.colonies.init(s);g.kingdom.ensure(s);
  const people=g.settlementMembers.get(s.id);g.colonies.resources(s);g.colonies.assignJobs(s,people);
  ATSCities.appoint(g,s,people[0].id);
 }
 g.progression.acknowledged=g.progression.tier;g.king.x=g.king.y=0;
}
function depot(){
 const g=ATS.game,s=g.settlements[0],chief=g.apesById.get(s.governorId);
 Object.assign(chief,{job:'guardian',x:s.x,y:s.y,towerId:null,carrying:false,trainingFacilityId:null});
 const site={id:'training-site',name:'West Gate',type:'depot',known:true,x:860,y:250,objects:['west-depot']};
 g.world.sites.set(site.id,site);g.world.objects.set('west-depot',{type:'depot',id:'west-depot',siteId:site.id,x:site.x,y:site.y,hp:150,w:42,h:34});
}
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});
 try{for(const phone of [false,true]){
  const page=await browser.newPage({viewport:phone?{width:390,height:844}:{width:1440,height:920},isMobile:phone,hasTouch:phone}),errors=[];
  page.on('pageerror',e=>{console.error(e.stack);errors.push(e.message)});
  page.setDefaultTimeout(16000);
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href,{timeout:90000});
  await page.waitForFunction(()=>window.ATSVisualAssets?.status==='ready',null,{timeout:60000});
  await page.locator('#seedInput').fill('TEAL');await page.locator('#newRun').click();
  await page.waitForFunction(()=>ATS.game?.time>.5);await page.evaluate(found);
  await page.waitForFunction(()=>!document.getElementById('buildButton').hidden);
  if(phone)await page.locator('#mobileSettlementButton').tap();else await page.keyboard.press('b');
  await page.waitForFunction(()=>ATS.screen==='build');
  const build=page.locator('#build'),nav=build.locator('nav.vc-nav'),ui=build.locator('.vo-panel');
  const button=(root,name)=>root.getByRole('button',{name,exact:true});
  const click=async(root,name)=>{const b=button(root,name);if(phone)await b.tap();else await b.click()};
  const snap=async name=>{
   assert.ok(await build.locator('.dialog').evaluate(d=>d.scrollWidth<=d.clientWidth+1),name+' page width');
   if(process.env.QA_ARTIFACT_DIR){fs.mkdirSync(process.env.QA_ARTIFACT_DIR,{recursive:true});
    await page.screenshot({path:path.join(process.env.QA_ARTIFACT_DIR,name+(phone?'-phone':'')+'.png')})}
  };
  await snap('council');await click(nav,'Stockpile');await click(ui,'Half capacity');
  await ui.getByLabel('Iron stockpile').fill('121');await click(ui,'Save stockpile');
  assert.match(await ui.getByRole('status').textContent(),/between 0 and 120/);
  assert.ok(await page.evaluate(()=>!ATS.game.settlements[0].stockpile));
  await ui.getByLabel('Iron stockpile').fill('12');await ui.getByLabel('Food stockpile').fill('285');
  await ui.getByLabel('Timber stockpile').fill('118');
  await click(ui,'Save stockpile');await snap('stores');
  assert.equal(await page.evaluate(()=>ATS.game.settlements[0].stockpile.food),285);
  await click(ui,'Manage network');await click(ui,'Link all villages');await snap('network');
  assert.equal(await page.evaluate(()=>ATS.game.settlements.filter(t=>t.supplyScope==='realm').length),4);
  await click(ui,'Pause deliveries');await click(ui,'Resume deliveries');
  await click(ui,'Send surplus');
  assert.ok(await page.evaluate(()=>ATSVillageOrders.trip(ATS.game.settlements[0])?.cargo?.food>0));
  await click(ui,'Recall carriers');
  assert.ok(await page.evaluate(()=>ATSVillageOrders.trip(ATS.game.settlements[0]).returning));
  await page.evaluate(depot);await click(nav,'Raids');
  await ui.getByLabel('Raid authority').selectOption('cautious');
  await ui.getByLabel('Preferred objective').selectOption('raid-supplies');
  await ui.getByLabel('Raider limit').fill('14');await ui.getByLabel('Plan public works').check();
  await click(ui,'Save authority');await snap('orders');
  assert.equal(await page.evaluate(()=>ATS.game.settlements[0].raidMandate.works),true);
  await click(ui,'Dispatch recommended raid');await snap('raid-brief');
  const chief=await page.evaluate(()=>{const s=ATS.game.settlements[0],p=s.frontierParties?.[0];return p?.captain===s.governorId&&p.led});
  assert.ok(chief);await click(ui,'Watch raid');await page.waitForFunction(()=>ATS.screen==='ruler');
  assert.match(await page.locator('#rvCommander').textContent(),/Governor/);
  await page.waitForTimeout(650);await page.locator('#rvClock').click();
  assert.ok(await page.locator('#rvTracking').isVisible());
  if(process.env.QA_ARTIFACT_DIR)await page.screenshot({path:path.join(process.env.QA_ARTIFACT_DIR,'raid-map'+(phone?'-phone':'')+'.png')});
  await page.locator('#rvOrders').click();await click(page.locator('#rvPanel'),'Recall party');
  assert.equal(await page.evaluate(()=>ATS.game.settlements[0].frontierParties[0].phase),'return');
  assert.ok(await page.evaluate(()=>!ATS.game.fieldArmies?.scope));
  await page.keyboard.press('Escape');
  for(let i=0;i<3&&await page.evaluate(()=>ATS.screen==='ruler');i++)await page.keyboard.press('Escape');
  await page.waitForFunction(()=>ATS.screen==='play');await page.keyboard.press('m');
  const overview=page.locator('#settlementList');await click(overview.locator('nav.vc-nav'),'Stockpile');
  assert.equal(await overview.getByLabel('Iron stockpile').inputValue(),'12');
  await overview.getByLabel('Manage village').selectOption('village1');await click(overview.locator('nav.vc-nav'),'Network');
  await click(overview.locator('.vo-panel'),'Leave network');
  assert.ok(await page.evaluate(()=>ATS.game.settlements[0].supplyScope==='realm'&&!ATS.game.settlements[1].supplyScope));
  assert.deepEqual(errors,[]);await page.close();console.log(phone?'Phone':'Desktop','council, supply network, raid, recall and remote controls passed.');
 }}finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
