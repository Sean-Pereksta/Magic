/* Real keyboard/touch checks for quiet gameplay and the paused main-hut council. */
'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
const {pathToFileURL}=require('node:url'),{chromium}=require('playwright');
(async()=>{
 const browser=await chromium.launch({headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{}),args:['--disable-dev-shm-usage']});
 try{for(const mobile of [false,true]){
  const page=await browser.newPage({viewport:mobile?{width:390,height:844}:{width:1440,height:900},isMobile:mobile,hasTouch:mobile}),errors=[];page.on('pageerror',e=>errors.push(e.message));
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href);await page.waitForFunction(()=>window.ATS?.screen==='menu');await page.locator('#seedInput').fill('VILLAGE-COUNCIL');await page.locator('#newRun').click();await page.waitForFunction(()=>window.ATS?.screen==='play');
  assert.equal(await page.locator('#toastArea').innerText(),'');assert.equal(await page.locator('#contextHint').isVisible(),false);assert.equal(await page.locator('#objectiveHint').isVisible(),false);
  await page.evaluate(()=>{const g=ATS.game,command=g.command.bind(g);g.king.hp=g.king.maxHp=100000;g.apes=[];g.humans=[];g.spawnSites=()=>{};g.responseDirector=()=>{};g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=100000;window.uiWorldGet=g.world.getObjects.bind(g.world);window.uiForceUpdate=g.forces.update;g.world.getObjects=(...args)=>uiWorldGet(...args).filter(o=>['tree','rock','berry','apeBuilding'].includes(o.type));g.forces.update=()=>true;for(let i=0;i<12;i++)g.makeApe(Math.cos(i/12*Math.PI*2)*75,Math.sin(i/12*Math.PI*2)*75,'follow');g.syncIndexes();g.apeGrid.rebuild([g.king,...g.apes]);g.humanGrid.rebuild(g.humans);window.uiCommands=[];g.command=(kind,aim)=>{const result=command(kind,aim);uiCommands.push({kind,aim,result,mode:g.mode,ordered:g.apes.filter(a=>a.state==='charge').map(a=>({id:a.id,state:a.state,commandStyle:a.commandStyle,target:{...a.target}}))});return result};g.notify('A routine command acknowledgement.','gold','routine')});
  const army=async()=>{
   await require('./touch-settlement.cjs')(page);
   await page.locator('[data-mobile-action=army]').tap();
  };
  if(mobile){
   await army();await page.locator('[data-army-command="spreadCharge"]').tap();assert.equal(await page.evaluate(()=>uiCommands.length),0);await page.locator('#gameCanvas').tap({position:{x:190,y:380}});
  }else await page.keyboard.press('x');
  const spread=await page.evaluate(()=>uiCommands.at(-1));assert.equal(spread.kind,'spreadCharge');assert.equal(spread.result,true);assert.equal(spread.mode,'spreadCharge');assert.equal(spread.ordered.length,12);assert.ok(spread.ordered.every(a=>a.state==='charge'&&a.commandStyle==='spreadCharge'));assert.equal(new Set(spread.ordered.map(a=>a.target.x+','+a.target.y)).size,12);assert.ok(Math.hypot(spread.ordered[0].target.x-spread.ordered.at(-1).target.x,spread.ordered[0].target.y-spread.ordered.at(-1).target.y)>800);
  await page.waitForFunction(()=>ATS.game.commandCD===0);
  if(mobile){await army();await page.locator('[data-army-command="charge"]').tap();await page.locator('#gameCanvas').tap({position:{x:185,y:390}})}else{await page.locator('#armyDock .army-expand').click();await page.locator('[data-army-command=charge]').click()}
  const ordinary=await page.evaluate(()=>uiCommands.at(-1));assert.equal(ordinary.kind,'charge');assert.equal(ordinary.result,true);assert.equal(ordinary.mode,'charge');assert.ok(ordinary.ordered.every(a=>a.commandStyle===undefined));assert.equal(new Set(ordinary.ordered.map(a=>a.target.x+','+a.target.y)).size,1);
  await page.waitForFunction(()=>ATS.game.commandCD===0);
  await page.evaluate(()=>{const g=ATS.game;window.uiNearestPairs=[];g.humans=[];for(let direction=0;direction<4;direction++){const angle=direction*Math.PI/2,h=g.makeHuman(Math.cos(angle)*190,Math.sin(angle)*190,null);h.hp=h.maxHp=100000;h.state='combat';for(let i=direction*3;i<direction*3+3;i++){const a=g.apes[i];a.x=Math.cos(angle)*(95+(i%3)*6);a.y=Math.sin(angle)*(95+(i%3)*6);a.personality='rescuer';a.attackCD=0;a._tacticThink=0;delete a._tacticTarget;uiNearestPairs.push({apeId:a.id,targetId:h.id})}}g.syncIndexes();g.apeGrid.rebuild([g.king,...g.apes]);g.humanGrid.rebuild(g.humans)});
  if(mobile){await army();await page.locator('[data-army-command="attackNearest"]').tap()}else{await page.locator('#armyDock .army-expand').click();await page.locator('[data-army-command=attackNearest]').click()}
  const nearest=await page.evaluate(()=>{const g=ATS.game,event=uiCommands.at(-1);g.performance.beginStep(g);g.navigation.beginFrame(g.time);for(const a of g.apes)g.updateApe(a,1/60);return{event,pairs:uiNearestPairs.map(pair=>({...pair,actual:g.apesById.get(pair.apeId)._tacticTarget?.id}))}});assert.equal(nearest.event.kind,'attackNearest');assert.equal(nearest.event.result,true);assert.equal(nearest.event.mode,'attackNearest');assert.ok(nearest.event.ordered.every(a=>a.state==='charge'&&a.commandStyle==='attackNearest'));assert.equal(new Set(nearest.pairs.map(pair=>pair.actual)).size,4);assert.ok(nearest.pairs.every(pair=>pair.actual===pair.targetId),'live nearest orders acquire independent foes in all four directions');assert.equal(await page.locator('#toastArea').innerText(),'');
  await page.evaluate(()=>{ATS.game.world.getObjects=uiWorldGet;ATS.game.forces.update=uiForceUpdate});
  await page.evaluate(()=>ATS.game.notify('Moonroot is under attack!','red','villageAttack'));assert.match(await page.locator('#toastArea').innerText(),/Moonroot is under attack/);
  const setup=await page.evaluate(()=>{
   const g=ATS.game;g.king.hp=g.king.maxHp=100000;g.apes=[];g.humans=[];g.vehicles=[];g.helis=[];g.world.sites.clear();g.spawnSites=()=>{};g.responseDirector=()=>{};g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=100000;
   const home={id:'council-home',name:'Moonroot',x:0,y:0,level:8,radius:350,developedRadius:350,population:120,food:2000,wood:300,gardens:12,livingFounding:true,known:false,age:0,birthTimer:-100000};
   g.settlements=[home];for(let i=0;i<120;i++)g.makeApe(Math.cos(i*2.399)*40,Math.sin(i*2.399)*40,'settled',home.id);g.syncIndexes();g.refreshSettlements();g.colonies.init(home);g.progression.acknowledged=g.progression.tier;g.king.x=g.king.y=0;
   const options=g.colonies.catalog(home);window.councilHome=home;return {tower:options.find(o=>o.kind==='spearTower'),training:options.find(o=>o.kind==='training')};
  });
  assert.equal(setup.tower.available,true);assert.equal(setup.training.available,true);await page.waitForFunction(()=>!document.getElementById('buildButton').hidden);
  const remote=await page.evaluate(()=>{const g=ATS.game,s=councilHome,before={wood:s.wood,food:s.food,commissions:s.commissions.length};g.king.x=5000;const result=g.colonies.commission(s.id,'spearTower');g.king.x=0;return {result,before,after:{wood:s.wood,food:s.food,commissions:s.commissions.length}}});assert.equal(remote.result.ok,false);assert.deepEqual(remote.before,remote.after);
  if(mobile)await page.locator('#mobileSettlementButton').tap();else await page.keyboard.press('b');await page.waitForFunction(()=>ATS.screen==='build');
  await page.locator('#closeBuild').focus();await page.keyboard.press('Shift+Tab');assert.equal(await page.evaluate(()=>document.activeElement===Array.from(document.querySelectorAll('#build :is(button,input,select,textarea,summary,a[href],[tabindex])')).filter(el=>el.tabIndex>=0&&!el.matches(':disabled')&&el.offsetParent!==null).at(-1)),true);await page.keyboard.press('Tab');assert.equal(await page.evaluate(()=>document.activeElement.id),'closeBuild');
  const pausedAt=await page.evaluate(()=>ATS.game.time);await page.waitForTimeout(220);assert.equal(await page.evaluate(()=>ATS.game.time),pausedAt);assert.equal(await page.locator('#build').getAttribute('aria-modal'),'true');
  const resources=page.locator('#buildResources .vc-stock');
  assert.ok(await resources.isVisible());
  assert.match(await resources.innerText(),/2,000\s*Food\s*300\s*Timber\s*\d+\s*Builders/);
  const thumbnail=page.locator('#buildResources .vc-hero .vc-icon');
  await thumbnail.evaluate(el=>el.decode());
  assert.ok(await thumbnail.evaluate(el=>el.naturalWidth>=120));
  await page.evaluate(()=>ATSWallArt.ready);
  for(const k of ['spearTower','defense','perimeter']){
   const built=page.locator('.build-card').filter({has:page.locator('[data-structure="'+k+'"]')});
   const pixels=await built.locator('canvas.vc-icon').evaluate(cv=>{
    const data=cv.getContext('2d').getImageData(0,0,cv.width,cv.height).data;
    let n=0;for(let i=3;i<data.length;i+=4)if(data[i]>100)n++;
    return n;
   });
   assert.ok(pixels>500,k+' should preview the field defense');
  }
  const before=await page.evaluate(()=>({wood:councilHome.wood,food:councilHome.food}));await page.locator('[data-structure="spearTower"]').click();
  const after=await page.evaluate(()=>({wood:councilHome.wood,food:councilHome.food,queued:councilHome.commissions.filter(c=>c.status!=='complete').length}));assert.equal(after.wood,before.wood-setup.tower.cost.wood);assert.equal(after.food,before.food-setup.tower.cost.food);assert.equal(after.queued,1);assert.match(await page.locator('#buildQueue').innerText(),/Spear.*Commissioned/i);assert.match(await page.locator('#buildFeedback').innerText(),/commissioned/);assert.equal(await page.evaluate(()=>ATS.game.time),pausedAt);
  if(process.env.QA_ARTIFACT_DIR){fs.mkdirSync(process.env.QA_ARTIFACT_DIR,{recursive:true});await page.screenshot({path:path.join(process.env.QA_ARTIFACT_DIR,mobile?'village-council-mobile.png':'village-council-desktop.png')})}
  // Submitting a previously enabled choice after leaving the lodge is rejected.
  await page.evaluate(()=>{ATS.game.king.x=5000});await page.locator('[data-structure="training"]').click();await page.waitForFunction(()=>ATS.screen==='play');assert.equal(await page.evaluate(()=>councilHome.commissions.filter(c=>c.kind==='training').length),0);
  await page.evaluate(()=>{ATS.game.king.x=0});await page.waitForFunction(()=>!document.getElementById('buildButton').hidden);if(mobile)await page.locator('#mobileSettlementButton').tap();else await page.keyboard.press('b');await page.waitForFunction(()=>ATS.screen==='build');
  // Advance the real work system while paused, then inspect the completed record.
  const completed=await page.evaluate(()=>{const g=ATS.game,s=councilHome,p=s.projects.find(p=>p.commissioned);g.colonies.assignJobs(s,g.colonies.members(s));s.simLOD=0;for(const a of g.apes){if(a.job==='builder'){a.x=p.x;a.y=p.y;a.workTargetId=p.id}}p.treeIds=[];g.time++;for(let i=0;i<60&&s.projects.includes(p);i++){g.time++;g.colonies.work(s)}return {done:!s.projects.includes(p),complete:s.commissions.some(c=>c.status==='complete'),facilities:s.facilities?.length||0}});assert.equal(completed.done,true);assert.equal(completed.complete,true);assert.ok(completed.facilities>=1);
  await page.locator('#closeBuild').click();await page.waitForFunction(()=>ATS.screen==='play');if(mobile)await page.locator('#mobileSettlementButton').tap();else await page.keyboard.press('b');await page.waitForFunction(()=>ATS.screen==='build');await page.locator('#buildResources .vc-nav').getByRole('button',{name:'Queue',exact:true}).click();assert.match(await page.locator('#buildCompleted').innerText(),/Spear/i);
  await page.keyboard.press('Escape');await page.waitForFunction(()=>ATS.screen==='play');await page.keyboard.press('Escape');await page.waitForFunction(()=>ATS.screen==='pause');await page.locator('#saveRun').click();assert.match(await page.locator('#pause .menu-feedback').innerText(),/saved on this device/);
  const invalid=Buffer.from('{"version":1}');await page.locator('#importInput').setInputFiles({name:'invalid.json',mimeType:'application/json',buffer:invalid});await page.waitForFunction(()=>document.querySelector('#pause .menu-feedback')?.textContent.includes('Import failed'));assert.match(await page.locator('#pause .menu-feedback').innerText(),/Import failed/);
  await page.locator('#quitRun').click();await page.reload();await page.waitForFunction(()=>ATS.screen==='menu');await page.locator('#continueRun').click();await page.waitForFunction(()=>ATS.screen==='play');await page.waitForFunction(()=>!document.getElementById('buildButton').hidden);if(mobile)await page.locator('#mobileSettlementButton').tap();else await page.keyboard.press('b');await page.waitForFunction(()=>ATS.screen==='build');assert.match(await page.locator('#buildCompleted').innerText(),/Spear/i);
  await page.evaluate(()=>ATS.game.end());await page.waitForFunction(()=>ATS.screen==='death');assert.equal(await page.locator('#build').isVisible(),false);await page.locator('#deathNew').click();await page.waitForFunction(()=>ATS.screen==='play');await page.keyboard.press('b');assert.equal(await page.evaluate(()=>ATS.screen),'play');
  assert.deepEqual(errors,[]);console.log(JSON.stringify({mobile,quiet:true,attackWarning:true,pausedCouncil:true,commission:after.queued,completed:true,remoteDenied:true,saved:true}));await page.close();
 }}finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
