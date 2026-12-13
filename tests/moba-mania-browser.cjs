'use strict';
/* Real browser checks. Inspection hooks exist only in this test server's response. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const {execFileSync} = require('node:child_process');
const {chromium} = require('playwright');
const repo = path.resolve(__dirname, '..');
const qaOutput = process.env.MOBA_QA_OUTPUT;
const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'moba-pack-test-'));
const hooks = '\nwindow.__mobaTest={get game(){return game},get renderer(){return renderer},get aim(){return aim},get pinnedGoal(){return pinnedGoal},get profile(){return profile},get controls(){return controls},get endSequence(){return endSequence},battleView,startMatch,openTalents,openShop,renderShop,refreshHUD,saveCurrent,itemPlan,writeProfile,storage};\n';
const mime = {'.html':'text/html','.mjs':'text/javascript','.js':'text/javascript','.css':'text/css','.json':'application/json'};
const missing = [];
function buildOfflinePack() {
  for (const file of ['build-packs.py', 'catalog.json', 'pack-index.json']) fs.copyFileSync(path.join(repo,'desktop-hub/content',file),path.join(temp,file));
  execFileSync(process.env.PYTHON || 'python3',[path.join(temp,'build-packs.py'),repo,repo,'--only','mobamania'],{stdio:'pipe'});
  const pack = path.join(temp,'packs/mobamania');
  const entry = fs.readFileSync(path.join(pack,'index.html'),'utf8');
  assert(!entry.includes('/hub/play-signal.mjs'),'offline pack must not call the web hub');
  for(const module of ['hall.mjs','menu.mjs','kingdom.mjs','menu.css','practice.mjs','models3d.mjs','terrain3d.mjs','battlefield.mjs','batches.mjs','spell-display.mjs','spells-origin.mjs','spells-warriors.mjs','spells-forge.mjs','spells-mystic.mjs','three.mjs','icons.mjs','paths.mjs','paths.css','grubnak.mjs','data.mjs','items.mjs','relics.mjs','armory.css','profile.mjs','engine.mjs','hero-skills.mjs','hero-expansion.mjs','solstice-runtime.mjs','resonance-data.mjs','resonance-heroes.mjs','hero-frontier-data.mjs','hero-frontier.mjs','late-talents.mjs','frontier-art.mjs','render-motion.mjs','renderer.mjs','combat-visuals.mjs','unit-animation.mjs','world-visuals.mjs','expansion-visuals.mjs','ui.mjs','style.css']) assert(fs.existsSync(path.join(pack,'moba-mania',module)),`offline pack missing ${module}`);
  assert(!fs.existsSync(path.join(pack,'moba-mania/CONTRACT.md')),'implementation coordination notes are not shipped');
  return pack;
}
const server = http.createServer((req,res)=>{
  try {
    const pathname = decodeURIComponent(new URL(req.url,'http://localhost').pathname);
    if(pathname==='/hub/play-signal.mjs'){res.writeHead(200,{'Content-Type':'text/javascript'});res.end('export {};');return;}
    if(pathname==='/favicon.ico'){res.writeHead(204);res.end();return;}
    const base = pathname.startsWith('/offline/') ? path.join(temp,'packs/mobamania') : repo;
    const relative = pathname.startsWith('/offline/') ? pathname.slice('/offline'.length) : pathname;
    const file = path.resolve(base,'.'+relative);
    if(!file.startsWith(base+path.sep))throw Error('outside test root');
    let data = fs.readFileSync(file);
    if(path.basename(file)==='ui.mjs')data=Buffer.from(data.toString()+hooks);
    res.writeHead(200,{'Content-Type':mime[path.extname(file)]||'application/octet-stream','Cache-Control':'no-store'});res.end(data);
  } catch(e) {missing.push(req.url);res.writeHead(404);res.end('Not found');}
});
async function inspectBounds(page, selectors) {
  const report = await page.evaluate(selectors=>selectors.map(selector=>{
    const el=document.querySelector(selector),r=el?.getBoundingClientRect(),style=el&&getComputedStyle(el);
    return {selector,visible:!!el&&style.display!=='none'&&style.visibility!=='hidden'&&r.width>=0&&r.height>0,x:r?.x,y:r?.y,w:r?.width,h:r?.height,vw:innerWidth,vh:innerHeight};
  }),selectors);
  for(const r of report){assert(r.visible,r.selector+' should be visible');assert(r.x>=-1&&r.y>=-1&&r.x+r.w<=r.vw+1&&r.y+r.h<=r.vh+1,r.selector+' escapes viewport: '+JSON.stringify(r));}
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false,'no horizontal page overflow');
}
async function verifyHeroMenu(page,context,device,saved=false) {
  const initial=await page.locator('#hero-grid [aria-pressed="true"]').getAttribute('data-hero');
  await inspectBounds(page,['.hall-head','#hero-grid','.hero-loadout','#difficulty','#start-match','.hall-launch']);
  const before=await page.evaluate(()=>{
    const grid=document.querySelector('#hero-grid'),menu=document.querySelector('#menu-screen'),start=document.querySelector('#start-match').getBoundingClientRect();
    return {overflow:grid.scrollHeight>grid.clientHeight+1,startY:start.y,gridHeight:grid.clientHeight,menuHeight:menu.clientHeight,menuContent:menu.scrollHeight};
  });
  assert(before.gridHeight>=70,'hero roster retains a usable independent viewport');
  assert(before.menuContent<=before.menuHeight+1,'the entire menu fits the viewport');
  await page.locator('#hero-grid').evaluate(el=>el.scrollTop=0);
  const box=await page.locator('#hero-grid').boundingBox();
  if(device.touch&&before.overflow){
    const session=await context.newCDPSession(page),x=box.x+box.width*.5,y=box.y+box.height-15;
    await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[{x,y,id:1}]});
    for(let n=1;n<=6;n++){await session.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[{x,y:y-(box.height-30)*n/6,id:1}]});await page.waitForTimeout(18);}
    await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});await session.detach();
  }else{
    await page.mouse.move(box.x+box.width*.5,box.y+box.height*.5);await page.mouse.wheel(0,800);
  }
  if(before.overflow)await page.waitForFunction(()=>document.querySelector('#hero-grid').scrollTop>0);
  const last=page.locator('#hero-grid [data-hero]').last(),lastId=await last.getAttribute('data-hero');
  await last.focus();await page.keyboard.press('Space');
  const selected=await page.evaluate(()=>{
    const grid=document.querySelector('#hero-grid'),button=grid.querySelector('[aria-pressed="true"]'),r=button.getBoundingClientRect(),g=grid.getBoundingClientRect();
    return {id:button.dataset.hero,focus:document.activeElement.dataset.hero,top:grid.scrollTop,inView:r.top>=g.top-1&&r.bottom<=g.bottom+1};
  });
  assert.equal(selected.id,lastId,'the final hero can be selected from the scrollable roster');
  assert.equal(selected.focus,lastId,'selection preserves keyboard focus after rebuilding cards');
  assert(selected.inView,'the selected final card remains inside the roster viewport');
  if(before.overflow)assert(selected.top>0,'selecting a hero does not reset the roster to its first row');
  await page.locator('.hero-loadout').evaluate(el=>el.scrollTop=el.scrollHeight);
  await inspectBounds(page,['#difficulty','#start-match','.hall-launch']);
  if(saved){await page.locator('#resume-saved-match').scrollIntoViewIfNeeded();await inspectBounds(page,['#resume-saved-match']);}
  const after=await page.evaluate(()=>({menu:document.querySelector('#menu-screen').scrollTop,page:document.scrollingElement.scrollTop,startY:document.querySelector('#start-match').getBoundingClientRect().y}));
  assert.equal(after.menu,0,'hero selection never scrolls the whole menu');assert.equal(after.page,0);
  assert(Math.abs(after.startY-before.startY)<1,'start button stays anchored while both panels scroll');
  if(qaOutput){fs.mkdirSync(qaOutput,{recursive:true});await page.screenshot({path:path.join(qaOutput,device.name+(saved?'-saved':'')+'-hero-menu.png')});}
  await page.locator(`#hero-grid [data-hero="${initial}"]`).click();
  await page.locator('.hero-loadout').evaluate(el=>el.scrollTop=0);
}
async function finishMatch(page,tag='') {
  const early=await page.evaluate(()=>{
    const g=__mobaTest.game;
    for(const u of g.units)if(u.kind==='tower'&&u.team===1){u.alive=false;u.hp=0;}
    const core=g.units.find(u=>u.kind==='core'&&u.team===1);
    g.damage(core,1e7,g.player,'test');
    __mobaTest.refreshHUD();
    return {time:g.time,sequence:__mobaTest.endSequence?.game===g,endOpen:document.querySelector('#end-dialog').open,
      saved:localStorage.getItem('moba-mania.match.v1'),mastery:__mobaTest.profile.heroes[g.player.heroId].xp};
  });
  assert(early.sequence&&!early.endOpen,'core destruction plays before the results dialog');
  assert.equal(early.saved,null,'completed match is cleared immediately, even during destruction');
  await page.waitForTimeout(160);
  const during=await page.evaluate(()=>({time:__mobaTest.game.time,elapsed:__mobaTest.battleView().presentationTime-__mobaTest.game.time}));
  assert.equal(during.time,early.time,'the finale does not advance combat');
  assert(during.elapsed>0&&during.elapsed<=1.201,'only the presentation clock advances');
  if(qaOutput&&tag){fs.mkdirSync(qaOutput,{recursive:true});await page.screenshot({path:path.join(qaOutput,tag+'-core-finale.png')});}
  await page.locator('#end-dialog').waitFor({state:'visible'});
  assert.equal(await page.evaluate(()=>__mobaTest.game.winner),0,'destroying enemy crystal wins');
  assert.equal(await page.evaluate(()=>__mobaTest.profile.heroes[__mobaTest.game.player.heroId].xp),early.mastery,'the finale awards mastery only once');
}
async function verifyNewHeroSessions(page,device) {
  await finishMatch(page);await page.locator('#change-hero').click();
  for(const id of ['rivet','brinehook','vela','solstice','ferrite','cadence']){
    await page.locator(`#hero-grid [data-hero="${id}"]`).click();await page.locator('#start-match').click();
    await page.locator('#hud').waitFor({state:'visible'});
    assert.equal(await page.evaluate(()=>__mobaTest.game.player.heroId),id);
    assert.equal(await page.locator('#ability-bar canvas').count(),4);
    await inspectBounds(page,['#ability-bar','#shop-button','#pause-button']);
    if(device.touch)await inspectBounds(page,['#joystick','#attack-button']);
    await page.locator('#pause-button').click();await page.locator('#quit-match').click();
    await page.reload();await page.waitForFunction(()=>!!window.__mobaTest);
    await page.locator('#resume-saved-match').click();await page.locator('#pause-dialog').waitFor({state:'visible'});
    assert.deepEqual(await page.evaluate(()=>({id:__mobaTest.game.player.heroId,paused:__mobaTest.game.paused})),{id,paused:true});
    await page.locator('#resume-match').click();
    await finishMatch(page);await page.locator('#change-hero').click();
  }
  console.log(JSON.stringify({device:device.name,newHeroSessions:['rivet','brinehook','vela','solstice','ferrite','cadence'],startSaveResumeFinish:true}));
}
async function verifyImpossibleMatch(page,device) {
  await page.locator('#difficulty').selectOption('impossible');
  assert.equal(await page.locator('#match-format').textContent(),'3 vs 4','the menu makes Impossible’s uneven teams explicit');
  await page.locator('#start-match').click();await page.locator('#hud').waitFor({state:'visible'});
  const roster=()=>page.evaluate(()=>{const g=__mobaTest.game,heroes=g.units.filter(u=>u.kind==='hero');return {difficulty:g.difficulty,allies:heroes.filter(u=>u.team===0).length,enemies:heroes.filter(u=>u.team===1).map(u=>u.heroId),humans:heroes.filter(u=>u.isPlayer).length};});
  const started=await roster();assert.equal(started.difficulty,'impossible');assert.equal(started.allies,3);assert.equal(started.enemies.length,4);assert.equal(new Set(started.enemies).size,4);assert.equal(started.humans,1);
  await page.locator('#pause-button').click();await page.locator('#quit-match').click();
  await page.reload();await page.waitForFunction(()=>!!window.__mobaTest);assert.equal(await page.locator('#match-format').textContent(),'3 vs 4');
  await page.locator('#resume-saved-match').click();await page.locator('#pause-dialog').waitFor({state:'visible'});assert.deepEqual(await roster(),started,'Impossible resumes the exact seven-hero draft');
  await page.locator('#resume-match').click();await finishMatch(page);await page.locator('#change-hero').click();
  await page.locator('#difficulty').selectOption('hard');assert.equal(await page.locator('#match-format').textContent(),'3 vs 3');
  console.log(JSON.stringify({device:device.name,impossible:true,allies:3,enemies:started.enemies,startSaveResumeFinish:true}));
}
async function clickBattlefield(page,device,unitId=null,offset=null,button='left') {
  const point=await page.evaluate(({unitId,offset})=>{
    const g=__mobaTest.game;
    const target=unitId?g.units.find(u=>u.id===unitId):{x:g.player.x+offset.x,y:g.player.y+offset.y,r:0};
    return __mobaTest.renderer.worldToScreen(target.x,target.y-target.r*.45);
  },{unitId,offset});
  if(device.touch)await page.touchscreen.tap(point.x,point.y);
  else await page.mouse.click(point.x,point.y,{button});
}
async function moveManually(page,context,device) {
  if(device.touch){
    const box=await page.locator('#joystick').boundingBox(),session=await context.newCDPSession(page);
    const touch={x:box.x+box.width/2,y:box.y+box.height/2,id:11};
    await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[touch]});
    await session.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[{...touch,x:touch.x-30}]});
    await page.waitForTimeout(100);
    await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});await session.detach();
  }else{await page.keyboard.down('a');await page.waitForTimeout(100);await page.keyboard.up('a');}
}
async function verifyAttackOrders(page,context,device) {
  const origin=await page.evaluate(()=>{
    const g=__mobaTest.game,h=g.player;
    __mobaTest.attackFixture={units:g.units,campStates:g.campStates,waveIn:g.waveIn,beastIn:g.beastIn,planIn:g.planIn};
    g.cancelPlayerOrder();g.units=[h];g.campStates=[];g.waveIn=g.beastIn=g.planIn=10000;g.projectiles=[];
    Object.assign(h,{x:1600,y:1100,attackTimer:0,status:{}});
    const tower=g.addUnit('tower',1,2600,1100,{name:'Distant tower',r:28,hp:5000,tier:0,lane:1,status:{stun:{remaining:10000}}});
    g.rebuildGrid();__mobaTest.refreshHUD();
    return {x:h.x,y:h.y,towerVisible:g.canSee(h.team,tower)};
  });
  assert(origin.towerVisible,'the regression requires a known distant structure');
  await page.waitForTimeout(300);
  if(device.touch)await page.locator('#attack-button').tap();else await page.locator('#attack-button').click();
  await page.waitForFunction(()=>!!__mobaTest.game.attackOrder);
  await page.waitForTimeout(250);
  assert.deepEqual(await page.evaluate(()=>({x:__mobaTest.game.player.x,y:__mobaTest.game.player.y,target:__mobaTest.game.player.targetId,move:__mobaTest.game.moveTarget})),
    {x:origin.x,y:origin.y,target:null,move:null},'actual Attack button must not walk toward a distant tower');
  await page.waitForFunction(()=>document.querySelector('#attack-button small').textContent==='READY');
  assert.match(await page.locator('#target-status').textContent(),/No nearby enemy/);
  await page.evaluate(()=>{__mobaTest.game.cancelPlayerOrder();__mobaTest.refreshHUD();});
  await clickBattlefield(page,device,null,{x:-130,y:60});
  await page.waitForFunction(()=>!!__mobaTest.game.attackOrder);
  await page.waitForTimeout(200);
  assert.deepEqual(await page.evaluate(()=>({x:__mobaTest.game.player.x,y:__mobaTest.game.player.y,target:__mobaTest.game.player.targetId,move:__mobaTest.game.moveTarget})),
    {x:origin.x,y:origin.y,target:null,move:null},'empty primary click/tap arms Attack without a movement order');
  const targets=await page.evaluate(()=>{
    const g=__mobaTest.game,h=g.player;g.cancelPlayerOrder();
    const near=g.addUnit('footman',1,h.x+90,h.y+25,{name:'Near target',hp:5000,speed:0,damage:0,status:{stun:{remaining:10000}}});
    const far=g.addUnit('footman',1,h.x+160,h.y-30,{name:'Focus target',hp:5000,speed:0,damage:0,status:{stun:{remaining:10000}}});
    g.rebuildGrid();__mobaTest.refreshHUD();return {near:near.id,far:far.id};
  });
  // Aim away from both targets; basic attacks must be selected by distance.
  await page.mouse.move(device.width*.15,device.height*.45);
  await clickBattlefield(page,device,null,{x:-130,y:60});
  await page.waitForFunction(id=>__mobaTest.game.player.targetId===id,targets.near);
  await page.waitForFunction(id=>__mobaTest.game.units.find(u=>u.id===id).hp<5000,targets.near);
  assert.equal(await page.evaluate(()=>__mobaTest.game.moveTarget),null,'a primary click/tap attacks instead of moving to the cursor');
  assert(await page.evaluate(()=>!!__mobaTest.game.attackOrder),'attack persists after the control is released');
  assert.equal(await page.locator('#attack-button').getAttribute('aria-pressed'),'true');
  await clickBattlefield(page,device,targets.far);
  await page.waitForTimeout(200);
  assert.equal(await page.evaluate(()=>__mobaTest.game.player.targetId),targets.far,'enemy click/tap overrides a nearer enemy');
  if(device.touch)await page.locator('#attack-button').tap();else await page.keyboard.press('Space');
  await page.waitForFunction(id=>__mobaTest.game.player.targetId===id&&!__mobaTest.game.attackOrder.explicit,targets.near);
  await clickBattlefield(page,device,targets.far);
  await page.waitForFunction(id=>__mobaTest.game.player.targetId===id&&__mobaTest.game.attackOrder.explicit,targets.far);
  await page.evaluate(id=>{const g=__mobaTest.game;g.damage(g.units.find(u=>u.id===id),1e6,g.player);},targets.far);
  await page.waitForFunction(id=>__mobaTest.game.player.targetId===id,targets.near);
  assert(await page.evaluate(()=>!!__mobaTest.game.attackOrder),'defeating a focused enemy continues the attack order');
  await moveManually(page,context,device);
  await page.waitForTimeout(150);
  assert.equal(await page.evaluate(()=>__mobaTest.game.attackOrder),null,'manual movement cancels the attack order after release');
  assert.equal(await page.evaluate(()=>__mobaTest.game.player.targetId),null,'manual movement clears focus');
  await clickBattlefield(page,device,targets.near);
  await page.waitForFunction(id=>__mobaTest.game.player.targetId===id,targets.near);
  await clickBattlefield(page,device,null,{x:-130,y:60});
  await page.waitForFunction(id=>__mobaTest.game.player.targetId===id&&!__mobaTest.game.attackOrder.explicit,targets.near);
  assert.equal(await page.evaluate(()=>__mobaTest.game.moveTarget),null,'ground tap/click reselects a nearby enemy without a move order');
  if(device.touch){
    await moveManually(page,context,device);
    await page.waitForFunction(()=>!__mobaTest.game.attackOrder);
  }else{
    await clickBattlefield(page,device,null,{x:-130,y:60},'right');
    await page.waitForFunction(()=>!__mobaTest.game.attackOrder&&!!__mobaTest.game.moveTarget);
  }
  assert.equal(await page.evaluate(()=>__mobaTest.game.player.targetId),null,'right-click or joystick movement replaces focused attack');
  await page.evaluate(()=>{
    const g=__mobaTest.game;g.cancelPlayerOrder();
    Object.assign(g,__mobaTest.attackFixture);delete __mobaTest.attackFixture;g.projectiles=[];g.rebuildGrid();
  });
}
async function verifyShop(page,device,items) {
  // Earn the first coins through actual combat. An allied finish pays the small lane stipend.
  const earned=await page.evaluate(()=>{
    const g=__mobaTest.game,h=g.player;
    g.cancelPlayerOrder();
    const helper=g.units.find(u=>u.kind==='hero'&&u.team===h.team&&u!==h);
    const bystander=g.units.find(u=>u.kind==='hero'&&u.team===h.team&&u!==h&&u!==helper);
    const total=u=>({level:u.level,xp:u.xp});
    const before=total(h),idleBefore=total(bystander),gold=h.gold;
    const assisted=g.addUnit('footman',1,h.x+70,h.y,{hp:100});
    g.damage(assisted,10,h);g.damage(assisted,200,helper);
    const assistGold=h.gold,after=total(h);
    const finished=g.addUnit('footman',1,h.x+80,h.y,{hp:20});
    g.damage(finished,100,h);__mobaTest.refreshHUD();
    return {gold,assistGold,afterGold:h.gold,before,after,idleBefore,idleAfter:total(bystander),gain:h.lastGoldGain,
      floating:g.texts.some(t=>/GOLD/.test(t.text))};
  });
  assert.equal(earned.assistGold,earned.gold+5,'nearby lane participation pays five gold');
  assert(earned.after.level>earned.before.level||earned.after.xp>earned.before.xp,'an actual contributor earns personal XP');
  assert.deepEqual(earned.idleAfter,earned.idleBefore,'uninvolved nearby teammate gets no XP');
  assert(earned.afterGold>earned.gold&&earned.gain.amount>0&&earned.floating,'a final hit earns visible gold');
  await inspectBounds(page,['#shop-button','#shop-gold']);
  if(device.touch)await page.locator('#shop-button').tap();else await page.keyboard.press('i');
  await page.locator('#shop-dialog').waitFor({state:'visible'});
  const paused=await page.evaluate(()=>__mobaTest.game.time);
  await page.waitForTimeout(120);
  assert.equal(await page.evaluate(()=>__mobaTest.game.time),paused,'shopping pauses combat');
  await inspectBounds(page,['#shop-dialog','#shop-balance','#close-shop']);
  for(const tier of [1,2,3,4,5]) {
    await page.locator(`[data-shop-tier="${tier}"]`).click();
    assert.equal(await page.locator('#shop-items [data-item-id]').count(),15,`tier ${tier} has fifteen items`);
    assert.equal(await page.locator('#shop-items .shop-item-heading > canvas').count(),15,`tier ${tier} has fifteen item icons`);
  }
  const legendary=items.find(i=>i.tier===3);
  const upgrade=items.find(i=>i.id===legendary.requires.find(id=>items.find(i=>i.id===id)?.tier===2));
  const foundation=items.find(i=>i.tier===1&&i.bonuses.hp);
  await page.evaluate(()=>{__mobaTest.game.player.gold=10000;__mobaTest.renderShop();__mobaTest.refreshHUD();});
  await page.locator('[data-shop-tier="2"]').click();
  assert(await page.locator(`[data-buy-item="${upgrade.id}"]`).isDisabled(),'gold alone cannot bypass upgrade prerequisites');
  await page.locator('[data-shop-tier="3"]').click();
  assert(await page.locator(`[data-buy-item="${legendary.id}"]`).isDisabled(),'advanced items require both ingredients');
  const buyIds=[...new Set([foundation.id,...upgrade.requires,...legendary.requires.filter(id=>id!==upgrade.id),upgrade.id,legendary.id])];
  let expectedGold=10000;
  const originalHp=await page.evaluate(()=>__mobaTest.game.player.maxHp);
  for(const id of buyIds) {
    const item=items.find(i=>i.id===id);
    await page.locator(`[data-shop-tier="${item.tier}"]`).click();
    const buy=page.locator(`[data-buy-item="${id}"]`);
    assert(await buy.isEnabled(),item.name+' becomes buyable with its prerequisites');
    await buy.click();expectedGold-=item.cost;
    const state=await page.evaluate(()=>({gold:__mobaTest.game.player.gold,items:[...__mobaTest.game.player.items]}));
    assert.equal(state.gold,expectedGold,'purchase charges the displayed additional cost exactly once');
    assert(state.items.includes(id),'purchase immediately activates '+item.name);
    assert(await buy.isDisabled(),'owned upgrade cannot be bought again');
    if(device.height<550&&device.width>560)await page.waitForFunction(id=>{
      const list=document.getElementById('shop-items').getBoundingClientRect();
      const card=document.querySelector(`#shop-items [data-item-id="${id}"]`);
      const heading=card.querySelector('.shop-item-heading').getBoundingClientRect();
      const action=card.querySelector('[data-buy-item]').getBoundingClientRect();
      return heading.top>=list.top-1&&action.bottom<=list.bottom+1;
    },id,{timeout:3000});
  }
  assert(await page.evaluate(()=>__mobaTest.game.player.maxHp)>originalHp,'buying health changes actual maximum health');
  assert.deepEqual(await page.evaluate(()=>__mobaTest.game.player.items),buyIds,'prerequisites remain active after advanced upgrades');
  assert((await page.locator('#shop-inventory').textContent()).length>0,'owned items appear in inventory');
  if(qaOutput){fs.mkdirSync(qaOutput,{recursive:true});await page.screenshot({path:path.join(qaOutput,device.name+'-shop.png')});}
  await page.evaluate(()=>{__mobaTest.game.player.gold=0;__mobaTest.renderShop();});
  await page.locator('[data-shop-tier="1"]').click();
  const unaffordable=items.find(i=>i.tier===1&&!buyIds.includes(i.id));
  assert(await page.locator(`[data-buy-item="${unaffordable.id}"]`).isDisabled(),'unaffordable purchases are disabled');
  if(device.touch)await page.locator('#close-shop').tap();else await page.keyboard.press('Escape');
  await page.waitForFunction(()=>!document.getElementById('shop-dialog').open&&!__mobaTest.game.paused);
  await page.locator('#shop-button').click();
  assert.deepEqual(await page.evaluate(()=>__mobaTest.game.player.items),buyIds,'closing and reopening retains purchases');
  await page.locator('#close-shop').click();
  await page.waitForFunction(()=>!__mobaTest.game.paused);
  await page.evaluate(()=>{const g=__mobaTest.game;g.gainXP(g.player,1e7);__mobaTest.refreshHUD();});
  assert.equal(await page.evaluate(()=>__mobaTest.game.player.level),18,'level cap is eighteen');
  assert.equal(await page.locator('#xp-fill').evaluate(el=>el.style.width),'100%','max-level XP bar is complete');
}
async function verifyExperience(page,context,device){
  await page.locator('#shop-button').click();
  const recommended=page.locator('[data-recommend-item]').first();
  const goal=await recommended.getAttribute('data-recommend-item');await recommended.click();
  const plan=await page.evaluate(()=>__mobaTest.itemPlan(__mobaTest.game.player,__mobaTest.pinnedGoal));
  assert.equal(await page.evaluate(()=>__mobaTest.pinnedGoal),goal);
  assert.match(await page.locator('#shop-goal-cost').textContent(),new RegExp(String(plan.cost)+' gold'));
  if(plan.next){
    await page.locator('#shop-goal-next').click();
    assert.equal(await page.locator(`[data-item-id="${plan.next.id}"]`).count(),1,'goal opens the next missing ingredient');
    await page.evaluate(cost=>{__mobaTest.game.player.gold=cost;__mobaTest.refreshHUD();},plan.next.cost);
    assert(await page.locator('#shop-ready').isVisible(),'affordable next component lights the HUD badge');
  }
  await page.locator('#shop-items .shop-compare summary').first().click();
  assert(await page.locator('#shop-items .shop-compare[open] table tr').count()>=11,'actual stats and all four cooldowns are compared, with relevant effect bonuses');
  await page.locator('#close-shop').click();
  await page.locator('#pause-button').click();await page.locator('#pause-controls').click();
  await page.locator('#controls-dialog').waitFor({state:'visible'});
  await page.locator('[data-control-preset="large"]').click();
  await page.locator('#control-handed').selectOption('left');
  assert.equal(await page.evaluate(()=>__mobaTest.controls.handed),'left');
  await page.locator('#close-controls').click();await page.locator('#pause-dialog').waitFor({state:'visible'});await page.locator('#resume-match').click();
  if(device.touch)await inspectBounds(page,['#joystick','#bottom-controls','#attack-button','#ability-bar']);
  const map=await page.locator('#minimap').boundingBox();
  if(device.touch){
    const session=await context.newCDPSession(page),touch={x:map.x+map.width*.7,y:map.y+map.height*.3,id:22};
    await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[touch]});await page.waitForTimeout(250);
    assert(await page.evaluate(()=>!!__mobaTest.renderer.peek),'holding minimap peeks at that position');
    await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});await session.detach();
  }else{
    await page.mouse.move(map.x+map.width*.7,map.y+map.height*.3);await page.mouse.down();await page.waitForTimeout(250);
    assert(await page.evaluate(()=>!!__mobaTest.renderer.peek));await page.mouse.up();
  }
  assert.equal(await page.evaluate(()=>__mobaTest.renderer.peek),null,'releasing minimap returns camera to hero');
  assert.equal(await page.locator('#map-dialog').evaluate(el=>el.open),false,'peek release does not also open orders');
  await page.evaluate(()=>{const g=__mobaTest.game;g.cancelPlayerOrder();const beast=g.addUnit('beast',-1,g.player.x+45,g.player.y,{name:'Test beast',hp:100,tier:1,lane:1});g.damage(beast,10000,g.player);__mobaTest.refreshHUD();});
  await page.locator('#beast-choice').waitFor({state:'visible'});await page.locator('[data-beast-lane="0"]').click();
  assert(await page.evaluate(()=>__mobaTest.game.units.some(u=>u.kind==='beast'&&u.team===__mobaTest.game.player.team&&u.lane===0)),'captured beast accepts selected lane');
  await page.locator('#pause-button').click();await page.locator('#save-match').click();
  assert.match(await page.locator('#pause-message').textContent(),/saved/i);
  const snapshot=await page.evaluate(()=>({time:__mobaTest.game.time,hero:__mobaTest.game.player.heroId,level:__mobaTest.game.player.level,items:[...__mobaTest.game.player.items],gold:__mobaTest.game.player.gold,pinned:__mobaTest.pinnedGoal}));
  await page.locator('#quit-match').click();await page.locator('#menu-screen').waitFor({state:'visible'});
  await verifyHeroMenu(page,context,device,true);
  await page.locator('#start-match').click();await page.locator('#replace-save-dialog').waitFor({state:'visible'});await page.locator('#keep-saved-match').click();
  assert(await page.locator('#resume-saved-match').isVisible(),'declining replacement keeps the saved match');
  await page.reload();await page.waitForFunction(()=>!!window.__mobaTest);await page.locator('#resume-saved-match').click();
  await page.locator('#pause-dialog').waitFor({state:'visible'});await page.waitForTimeout(150);
  const restored=await page.evaluate(()=>({time:__mobaTest.game.time,hero:__mobaTest.game.player.heroId,level:__mobaTest.game.player.level,items:[...__mobaTest.game.player.items],gold:__mobaTest.game.player.gold,pinned:__mobaTest.pinnedGoal}));
  assert.deepEqual(restored,snapshot,'reload restores complete personal progression and build target');
  assert.equal(await page.evaluate(()=>__mobaTest.game.paused),true,'resumed match waits for explicit player input');
  assert.equal(await page.evaluate(()=>__mobaTest.controls.handed),'left','control preferences survive reload');
  await page.locator('#resume-match').click();
  await page.locator('#pause-button').click();await page.locator('#pause-controls').click();await page.locator('[data-control-preset="default"]').click();await page.locator('#control-handed').selectOption('right');await page.locator('#close-controls').click();await page.locator('#resume-match').click();
}
async function verifyEpicExpansion(page,device,items){
  await page.locator('#shop-button').click();
  await page.evaluate(()=>{__mobaTest.game.player.gold=20000;__mobaTest.renderShop();});
  // Free the previous build before buying a different loadout.
  await page.locator('#shop-owned summary').click();
  const sale=page.locator('[data-owned-item="sovereign-aegis"] button:last-child');
  await sale.click();
  assert(!await sale.count(),'selling a complete recipe frees its slot');
  await page.locator('#shop-owned summary').click();
  const goals=['ascendant-codex','kings-ransom','inferno-heart','pandemic-engine','winters-dominion'];
  for(const goal of goals){
    const plan=await page.evaluate(id=>__mobaTest.itemPlan(__mobaTest.game.player,id),goal);
    for(const item of plan.remaining){
      await page.locator(`[data-shop-tier="${item.tier}"]`).click();
      const buy=page.locator(`[data-buy-item="${item.id}"]`);
      assert(await buy.isEnabled(),`${item.name} recipe is buyable in the real shop`);
      await buy.click();
    }
    await page.locator('[data-shop-tier="3"]').click();
    const card=page.locator(`[data-item-id="${goal}"]`),item=items.find(i=>i.id===goal);
    assert((await card.textContent()).includes(item.passive.name),'epic shows its gameplay passive');
    await card.locator('.shop-compare summary').click();
    assert((await card.locator('.shop-compare').textContent()).toLowerCase().includes('kill'),'expanded comparison shows personal reward bonuses');
    await inspectBounds(page,['#shop-dialog','#shop-balance','#close-shop']);
    await card.locator('.shop-compare summary').click();
  }
  const report=await page.evaluate(async()=>{
    const {killRewardBonus,itemBonus}=await import(new URL('./moba-mania/items.mjs',location.href).href);
    const h=__mobaTest.game.player;
    return {xp:killRewardBonus(h,'xp'),gold:killRewardBonus(h,'gold'),burn:itemBonus(h,'burnPower'),poison:itemBonus(h,'poisonPower'),slow:itemBonus(h,'slowPower'),items:[...h.items]};
  });
  assert(Math.abs(report.xp-.6)<1e-9&&Math.abs(report.gold-.45)<1e-9,'real purchases reach the documented personal reward caps');
  assert(Math.abs(report.burn-.75)<1e-9&&Math.abs(report.poison-.75)<1e-9&&Math.abs(report.slow-.35)<1e-9,'retained components produce documented effect build totals');
  for(const goal of goals)assert(report.items.includes(goal),'new epic stays equipped');
  await page.locator('#close-shop').click();await page.waitForFunction(()=>!__mobaTest.game.paused);
  console.log(JSON.stringify({device:device.name,newEpicRecipes:goals.length,personalKillXpBonus:report.xp,personalKillGoldBonus:report.gold}));
}
async function verifyLivingBattlefield(page,device,heroes) {
  const report=await page.evaluate(heroIds=>{
    const original=__mobaTest.game,r=__mobaTest.renderer,Game=original.constructor;
    const saved={camera:{...r.camera},lastTime:r.lastTime,hasCamera:r.hasCamera,peek:r.peek};
    let frames=0,bites=0,rocks=0,departures=0,collapses=0;
    const fixture=(hero='dragon')=>{
      const g=new Game({hero,seed:91}),h=g.player;
      g.units=[h];g.campStates=[];g.waveIn=g.beastIn=g.planIn=10000;g.time=10;
      Object.assign(h,{x:1600,y:1100,level:8,attackTimer:0});g.refreshStats(h);h.mana=h.maxMana;
      return g;
    };
    const draw=g=>{
      const before=JSON.stringify(g.serialize());r.hasCamera=false;r.peek=null;r.draw(g);
      if(JSON.stringify(g.serialize())!==before)throw Error('Living-world rendering altered battle state');
      if(r.effectBudget.remaining<0)throw Error('Living-world decorations exceeded their allowance');frames++;
    };
    try{
      for(const hero of heroIds){
        const g=fixture(hero),h=g.player,target=g.addUnit('footman',1,h.x+45,h.y,{hp:10000,damage:0,speed:0});
        g.rebuildGrid();if(!g.basicAttack(h,target))throw Error(hero+' basic attack failed');
        for(const dt of [0,.1,.2]){if(dt)g.update(dt);draw(g);}
      }
      for(const index of [0,1]){
        const g=fixture(),h=g.player;g.time=600;const beast=g.spawnBeast(index);
        h.x=beast.x-120;h.y=beast.y;h.hp=h.maxHp=10000;beast.aggroId=h.id;beast.aggroUntil=g.time+10;beast.slamIn=0;
        g.rebuildGrid();g.tickNeutral(beast,1/60);
        if(beast.tier!==7||beast.maxHp!==4914)throw Error('Late beast strength did not reach its new tier');
        if(index===0){if(!g.zones.some(z=>z.type==='maw-bite'))throw Error('Missing bite warning');bites++;}
        else{rocks=g.zones.filter(z=>z.type==='colossus-rock').length;if(rocks!==3)throw Error('Missing staggered rock warnings');}
        for(const dt of [0,.3,.5,.65]){if(dt)g.update(dt);draw(g);}
      }
      for(const subtype of ['treant','wolf','bear','spirit']){
        const g=fixture(subtype==='spirit'?'arc':'druid'),h=g.player;
        g.summon(h,subtype,1,{x:h.x+55,y:h.y},1.2);
        for(const dt of [0,.2,.55,.55]){if(dt)g.update(dt);draw(g);}
        if(!g.effects.some(e=>e.type==='summon-depart'&&e.subtype===subtype))throw Error('Missing summon departure: '+subtype);departures++;
      }
      const g=fixture(),h=g.player,tower=g.addUnit('tower',1,h.x+140,h.y,{hp:5200,tier:0,lane:1,r:28});
      for(const health of [1,.45,.2]){tower.hp=tower.maxHp*health;draw(g);}
      g.damage(tower,1e7,h);if(!g.effects.some(e=>e.type==='structure-collapse'))throw Error('Tower failed to collapse');collapses++;
      for(const dt of [0,.25,.55]){if(dt)g.update(dt);draw(g);}
    }finally{Object.assign(r.camera,saved.camera);r.lastTime=saved.lastTime;r.hasCamera=saved.hasCamera;r.peek=saved.peek;r.draw(original);}
    return {frames,bites,rocks,departures,collapses};
  },Object.keys(heroes));
  assert.equal(report.frames,Object.keys(heroes).length*3+30);assert.equal(report.bites,1);assert.equal(report.rocks,3);assert.equal(report.departures,4);assert.equal(report.collapses,1);
  console.log(JSON.stringify({device:device.name,livingBattlefield:report}));
}
async function verifyCombatVisuals(page,device,heroes) {
  const report=await page.evaluate(async heroes=>{
    const fx=await import(new URL('./moba-mania/combat-visuals.mjs',location.href).href);
    const canvas=document.createElement('canvas');canvas.width=canvas.height=128;
    const c=canvas.getContext('2d'),shells=[];
    // Inspect actual Canvas alpha, not just shield metadata or a mock context.
    for(const theme of ['fire','arcane','violet','holy','frost','nature','copper','tide','ivory','time','magnet','resonance']){
      c.clearRect(0,0,128,128);
      const unit={id:1,x:64,y:100,hp:500,alive:true,shield:100,shieldTime:4,status:{},shieldVisual:{theme,startedAt:9,amount:100}};
      fx.drawShieldShell(c,unit,10,80,88,true,fx.createEffectBudget(innerWidth));
      shells.push({theme,center:[...c.getImageData(64,61,1,1).data]});
      unit.shield=0;c.clearRect(0,0,128,128);
      if(fx.drawShieldShell(c,unit,10,80,88,true,fx.createEffectBudget(innerWidth)))throw Error('Expired shield still drawn');
      if(c.getImageData(64,61,1,1).data[3])throw Error('Expired shield left opaque pixels');
    }
    const original=__mobaTest.game,r=__mobaTest.renderer,Game=original.constructor;
    const camera={...r.camera},lastTime=r.lastTime,hasCamera=r.hasCamera,peek=r.peek;
    let casts=0,frames=0;
    try{
      for(const hero of heroes)for(let slot=0;slot<4;slot++){
        const g=new Game({hero,seed:73}),h=g.player;
        g.units=[h];g.campStates=[];g.waveIn=g.beastIn=g.planIn=10000;g.time=10;
        Object.assign(h,{x:1600,y:1100,level:8});g.refreshStats(h);h.hp=h.maxHp*.7;h.mana=h.maxMana;
        g.addUnit('footman',1,1680,1100,{hp:10000,damage:0,speed:0,status:{stun:{remaining:100}}});
        g.addUnit('footman',0,1620,1150,{hp:1000,maxHp:2000,damage:0,speed:0,status:{stun:{remaining:100}}});
        const ally=g.makeHero('dragon',0,1);Object.assign(ally,{x:1660,y:1110,bot:false,hp:300,status:{stun:{remaining:100}}});
        g.rebuildGrid();
        if(!g.cast(h,slot,{x:1680,y:1100}))throw Error(hero+' ability '+slot+' did not cast');
        if(!g.effects.some(e=>e.type==='combat-burst'&&e.fx==='cast'))throw Error('Missing successful-cast burst');
        r.hasCamera=false;r.peek=null;
        for(const ticks of [0,9,30]){
          for(let i=0;i<ticks;i++)g.update(1/60);
          const state=JSON.stringify(g.serialize());r.draw(g);
          if(JSON.stringify(g.serialize())!==state)throw Error('Rendering changed battle state');
          if(r.effectBudget.remaining<0||r.effectBudget.remaining>r.effectBudget.limit)throw Error('Particle budget exceeded');
          frames++;
        }
        casts++;
      }
    }finally{
      Object.assign(r.camera,camera);r.lastTime=lastTime;r.hasCamera=hasCamera;r.peek=peek;r.draw(original);
    }
    return {shells,casts,frames,limit:r.effectBudget.limit};
  },Object.keys(heroes));
  assert.equal(report.casts,Object.keys(heroes).length*4,'all playable abilities render in the browser');
  assert.equal(report.frames,Object.keys(heroes).length*12,'cast, flight, and impact phases render');
  assert.equal(report.limit,device.width<900?260:480,'compact viewports use the smaller particle allowance');
  for(const shell of report.shells)assert(shell.center[3]>0&&shell.center[3]<40,shell.theme+' shield interior stays translucent');
  assert.equal(new Set(report.shells.map(s=>s.center.slice(0,3).join(','))).size,12,'shield sources have distinct rendered colors');
  await page.emulateMedia({reducedMotion:'reduce'});
  const reduced=await page.evaluate(()=>{__mobaTest.renderer.draw(__mobaTest.game);return __mobaTest.renderer.effectBudget.limit;});
  assert.equal(reduced,100,'runtime motion-preference changes reduce the effect budget');
  await page.emulateMedia({reducedMotion:'no-preference'});
  console.log(JSON.stringify({device:device.name,pixelAbilityCasts:report.casts,pixelAbilityFrames:report.frames,translucentShieldThemes:12,reducedMotion:true}));
}
async function main(){
  const {ITEMS}=await import('../game/moba-mania/items.mjs');
  const {HEROES}=await import('../game/moba-mania/data.mjs');
  buildOfflinePack();
  await new Promise(r=>server.listen(0,'127.0.0.1',r));
  const origin='http://127.0.0.1:'+server.address().port;
  // Exercise real GL separately from the input timing suite. On software GL a
  // single readback can take longer than a simulated press.
  const launch={headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{})};
  const gpu=await chromium.launch({...launch,args:['--no-sandbox','--enable-unsafe-swiftshader','--use-gl=angle','--use-angle=swiftshader','--ignore-gpu-blocklist']});
  try{
    const page=await gpu.newPage({viewport:{width:880,height:520},hasTouch:true}),errors=[];
    page.on('pageerror',e=>errors.push(e.message));
    page.on('console',msg=>{if(msg.type()==='error')errors.push(msg.text());});
    await page.goto(origin+'/game/CatLanes.html');
    await page.waitForFunction(()=>!!window.__mobaTest);
    await page.locator('#hero-grid [data-hero=grubnak]').evaluate(el=>el.click());
    await page.waitForFunction(()=>document.querySelector('#hall-fallback').hidden);
    await page.locator('#start-match').evaluate(el=>el.click());
    const report=await page.evaluate(()=>{
      const {game:g,renderer:r}=__mobaTest,h=g.player;
      if(!r.stage)throw Error('3D renderer was not initialized');
      h.level=18;g.refreshStats(h);h.mana=h.maxMana;
      const {stage}=r;
      h.x=1470;h.y=1100;g.rebuildGrid();r.hasCamera=false;
      g.cast(h,0,h);g.cast(h,3,h);g.update(1/30);
      const before=JSON.stringify(g.serialize());
      r.draw(g);
      const p=r.worldToScreen(1502,1123),v=r.screenToWorld(p.x,p.y);
      const count=g.units.filter(u=>u.goblinRole&&stage.actors.has(u.id)).length;
      return {count,aligned:Math.hypot(v.x-1502,v.y-1123)<.01,calls:stage.gl.info.render.calls,
        triangles:stage.gl.info.render.triangles,pure:before===JSON.stringify(g.serialize())};
    });
    assert.equal(report.count,11);assert(report.aligned&&report.pure);
    assert(report.calls>0&&report.calls<180&&report.triangles>1000);
    await page.setViewportSize({width:390,height:844});
    await page.waitForFunction(()=>__mobaTest.renderer.width===390);
    assert.deepEqual(errors,[]);console.log(JSON.stringify({webgl:report}));
  }finally{await gpu.close();}
  const browser=await chromium.launch({...launch,args:['--no-sandbox','--disable-webgl']});
  try{
    for(const device of [
      {name:'desktop',width:1280,height:800,touch:false,hero:'arc'},
      {name:'phone-portrait',width:390,height:844,touch:true,hero:'dragon'},
      {name:'phone-landscape',width:844,height:390,touch:true,hero:'ranger'}
    ]){
      const context=await browser.newContext({viewport:{width:device.width,height:device.height},hasTouch:device.touch,isMobile:device.touch});
      const page=await context.newPage(),errors=[];page.setDefaultTimeout(15000);
      page.on('pageerror',e=>errors.push(e.message));
      await page.goto(origin+'/game/CatLanes.html');
      await page.waitForFunction(()=>!!window.__mobaTest);
      assert.equal(await page.locator('#hero-grid [data-hero]').count(),19,'all nineteen heroes are selectable');
      assert.equal(await page.locator('#hero-grid [data-hero="mouse"]').count(),0,'mouse removed from roster');
      await verifyHeroMenu(page,context,device);
      await page.locator(`#hero-grid [data-hero="${device.hero}"]`).click();
      await page.locator('#difficulty').selectOption('hard');
      await page.locator('#start-match').click();
      await page.locator('#hud').waitFor({state:'visible'});
      const setup=await page.evaluate(()=>({hero:__mobaTest.game.player.heroId,count:__mobaTest.game.units.filter(u=>u.kind==='hero').length}));
      assert.equal(setup.hero,device.hero);assert.equal(setup.count,6);
      await inspectBounds(page,['#health-fill','#mana-fill','#xp-fill','#ability-bar','#pause-button','#talent-button','#shop-button']);
      await page.evaluate(()=>{const g=__mobaTest.game;g.player.x=1600;g.player.y=1100;});
      await page.waitForTimeout(350);
      const before=await page.evaluate(()=>({x:__mobaTest.game.player.x,camera:__mobaTest.renderer.camera.x}));
      if(device.touch){
        await inspectBounds(page,['#joystick','#attack-button']);
        const box=await page.locator('#joystick').boundingBox(),session=await context.newCDPSession(page);
        const touch={x:box.x+box.width/2,y:box.y+box.height/2,id:1};
        await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[touch]});
        await session.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[{...touch,x:touch.x+38}]});
        await page.waitForTimeout(700);
        await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});
        await session.detach();
      }else{
        await page.keyboard.down('d');await page.waitForTimeout(700);await page.keyboard.up('d');
      }
      const after=await page.evaluate(()=>({x:__mobaTest.game.player.x,camera:__mobaTest.renderer.camera.x}));
      assert(after.x>before.x+30,'movement input advances the hero');
      assert(after.camera>before.camera+15,'camera follows hero movement');
      await verifyAttackOrders(page,context,device);
      const manaBefore=await page.evaluate(()=>__mobaTest.game.player.mana);
      if(device.touch){
        const box=await page.locator('#ability-bar [data-slot="0"]').boundingBox(),attackBox=await page.locator('#attack-button').boundingBox(),session=await context.newCDPSession(page);
        const attack={x:attackBox.x+attackBox.width/2,y:attackBox.y+attackBox.height/2,id:3};
        const touch={x:box.x+box.width/2,y:box.y+box.height/2,id:4};
        await page.evaluate(()=>{const g=__mobaTest.game,enemy=g.units.find(u=>u.kind==='hero'&&u.team===1);Object.assign(enemy,{x:g.player.x+100,y:g.player.y,bot:false});g.rebuildGrid();});
        await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[attack]});
        await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[attack,touch]});
        await session.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[attack,{...touch,x:touch.x-65,y:touch.y-55}]});
        await page.waitForTimeout(120);
        const aimed=await page.evaluate(()=>({x:__mobaTest.aim.x-__mobaTest.game.player.x,y:__mobaTest.aim.y-__mobaTest.game.player.y}));
        assert(aimed.x< -20&&aimed.y< -20,'holding ATTACK must not overwrite a manually aimed spell');
        await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});await session.detach();
        const shot=await page.evaluate(()=>__mobaTest.game.projectiles.filter(p=>p.ownerId===__mobaTest.game.player.id&&!p.basic).at(-1)?.angle);
        assert(Number.isFinite(shot)&&Math.cos(shot)<0&&Math.sin(shot)<0,'touch release fires in the chosen direction');
      }else{await page.mouse.move(device.width*.65,device.height*.45);await page.keyboard.press('q');}
      await page.waitForTimeout(80);
      assert(await page.evaluate(()=>__mobaTest.game.player.cooldowns[0]>0),'keyboard/touch ability input casts');
      assert(await page.evaluate(()=>__mobaTest.game.player.mana)<manaBefore,'cast spends mana');
      await page.locator('#pause-button').click();
      await page.locator('#pause-dialog').waitFor({state:'visible'});
      const paused=await page.evaluate(()=>__mobaTest.game.time);await page.waitForTimeout(120);
      assert.equal(await page.evaluate(()=>__mobaTest.game.time),paused,'pause freezes simulation');
      await page.locator('#resume-match').click();
      await page.evaluate(()=>{const g=__mobaTest.game;while(g.player.level<3)g.gainXP(g.player,g.player.xpNext);__mobaTest.refreshHUD();});
      await page.locator('#talent-button').click();
      await page.locator('#talent-dialog').waitFor({state:'visible'});
      assert.equal(await page.evaluate(()=>__mobaTest.game.paused),true,'talent choices pause solo match');
      assert.equal(await page.locator('[data-talent-choice][data-tier="3"]').count(),3,'every tier offers three talent paths');
      assert.equal(await page.locator('.talent-option canvas').count(),HEROES[device.hero].talents.reduce((n,t)=>n+t.choices.length,0),'every talent choice has an icon');
      assert.equal(await page.locator('#talent-tree .path-row:visible').count(),1,'quick pick opens to the next available level');
      await page.locator('#path-all').click();
      assert.equal(await page.locator('#talent-tree .path-row:visible').count(),7,'full tree exposes every level');
      await page.locator('[data-path-id="tier-18"]').click();
      assert.equal(await page.locator('[data-talent-choice][data-tier="18"]:disabled').count(),4,'late evolutions stay locked');
      const planned=page.locator('[data-section="18"] .path-pin').last();
      await planned.click();
      assert.equal(await planned.getAttribute('aria-pressed'),'true','locked options can be planned');
      assert.equal(await page.evaluate(()=>__mobaTest.game.player.talents[18]),undefined,'planning never spends a point');
      await page.locator('[data-path-id="tier-3"]').click();
      await page.locator('#path-all').click();
      const talent=page.locator('[data-talent-choice][data-tier="3"]').first();
      const choice=await talent.getAttribute('data-talent-choice');await talent.click();
      assert.equal(await page.evaluate(()=>__mobaTest.game.player.talents[3]),choice,'talent choice reaches simulation');
      if(await page.locator('#close-talents').isVisible())await page.locator('#close-talents').click();
      await page.waitForFunction(()=>__mobaTest.game.paused===false,{},{timeout:3000});
      assert.equal(await page.evaluate(()=>__mobaTest.game.paused),false,'closing tree resumes');
      await verifyShop(page,device,ITEMS);
      await verifyExperience(page,context,device);
      await verifyEpicExpansion(page,device,ITEMS);
      await verifyCombatVisuals(page,device,HEROES);
      await verifyLivingBattlefield(page,device,HEROES);
      if(qaOutput){fs.mkdirSync(qaOutput,{recursive:true});await page.screenshot({path:path.join(qaOutput,device.name+'.png')});}
      await finishMatch(page,device.name);
      assert.equal(await page.locator('#end-stats > div').count(),17,'all personal contribution metrics are shown');
      assert(await page.locator('#end-badges > span').count()>0,'match badges are visible');
      assert.match(await page.locator('#end-mastery').textContent(),/mastery XP/);
      assert.equal(await page.evaluate(()=>localStorage.getItem('moba-mania.match.v1')),null,'completed match clears its save slot');
      await page.locator('#play-again').click();
      await page.locator('#hud').waitFor({state:'visible'});
      assert.equal(await page.evaluate(()=>__mobaTest.game.winner),null,'replay starts fresh match');
      assert.equal(await page.evaluate(()=>__mobaTest.game.player.level),1,'replay resets progression');
      assert.deepEqual(await page.evaluate(()=>({gold:__mobaTest.game.player.gold,items:__mobaTest.game.player.items})),{gold:0,items:[]},'replay resets gold and inventory');
      const rewards=await page.evaluate(()=>{
        const g=__mobaTest.game,h=g.player;g.gainXP(h,h.xpNext);__mobaTest.refreshHUD();
        const target=g.addUnit('footman',1,h.x+40,h.y,{hp:1});g.damage(target,100,h);__mobaTest.refreshHUD();
        return {unlock:document.querySelector('[data-slot="1"]').classList.contains('ability-unlocked'),
          level:document.querySelector('#hero-level').classList.contains('level-pulse'),gold:document.querySelector('#shop-button').classList.contains('gold-pulse'),target:__mobaTest.battleView().rewardTarget};
      });
      assert(rewards.unlock&&rewards.level&&rewards.gold,'earned levels, new abilities and finishing-blow gold animate their HUD controls');
      assert(rewards.target&&rewards.target.x>=0&&rewards.target.x<=device.width&&rewards.target.y>=0&&rewards.target.y<=device.height,'gold flies toward the visible shop counter');
      assert.deepEqual(errors,[],device.name+' must not emit runtime errors');
      console.log(JSON.stringify({device:device.name,hero:device.hero,move:true,camera:true,nearestAttack:true,primaryClickAttacks:true,noDistantChase:true,enemyFocus:true,autoRetarget:true,moveCancelsAttack:true,talentIcons:HEROES[device.hero].talents.reduce((n,t)=>n+t.choices.length,0),saveResume:true,pinnedBuild:true,controlSettings:true,minimapPeek:true,mastery:true,shopItems:75,prerequisites:true,purchases:true,personalRewards:true,maxLevel:18,replay:true,errors:0}));
      await verifyNewHeroSessions(page,device);assert.deepEqual(errors,[],device.name+' new hero sessions have no runtime errors');
      await verifyImpossibleMatch(page,device);assert.deepEqual(errors,[],device.name+' Impossible has no runtime errors');
      await context.close();
    }
    {
      const device={name:'small-phone',width:320,height:568,touch:true},context=await browser.newContext({viewport:{width:device.width,height:device.height},hasTouch:true,isMobile:true}),page=await context.newPage();
      await page.goto(origin+'/game/CatLanes.html');await page.waitForFunction(()=>!!window.__mobaTest);
      await verifyHeroMenu(page,context,device);await context.close();
    }
    const context=await browser.newContext({viewport:{width:1280,height:800}}),page=await context.newPage(),errors=[];
    page.on('pageerror',e=>errors.push(e.message));
    await page.goto(origin+'/offline/index.html');await page.waitForFunction(()=>!!window.__mobaTest);
    const additionalHeroes=Object.keys(HEROES).filter(id=>!['arc','dragon','ranger'].includes(id));
    for(const hero of additionalHeroes){
      await page.locator(`#hero-grid [data-hero="${hero}"]`).click();await page.locator('#start-match').click();
      await page.locator('#hud').waitFor({state:'visible'});assert.equal(await page.evaluate(()=>__mobaTest.game.player.heroId),hero);
      assert.equal(await page.locator('#ability-bar canvas').count(),4,'every hero has four skill icons');
      await page.locator('#shop-button').click();await page.locator('#shop-dialog').waitFor({state:'visible'});
      assert.equal(await page.locator('#shop-items canvas').count(),15,'offline item icons load without extra assets');
      await page.locator('#close-shop').click();await page.waitForFunction(()=>!__mobaTest.game.paused);
      if(['druid','rivet','brinehook','vela','solstice','ferrite','cadence'].includes(hero)){
        await page.locator('#pause-button').click();await page.locator('#quit-match').click();
        await page.reload();await page.waitForFunction(()=>!!window.__mobaTest);
        await page.locator('#resume-saved-match').click();await page.locator('#pause-dialog').waitFor({state:'visible'});
        assert.equal(await page.evaluate(()=>__mobaTest.game.paused),true);assert.equal(await page.evaluate(()=>__mobaTest.game.player.heroId),hero);
        await page.locator('#resume-match').click();
      }
      await finishMatch(page);await page.locator('#change-hero').click();await page.locator('#menu-screen').waitFor({state:'visible'});
    }
    assert.deepEqual(errors,[]);await context.close();assert.deepEqual(missing,[],'no missing static modules/resources');
    console.log(JSON.stringify({offlinePack:true,otherHeroes:additionalHeroes,missingResources:0,errors:0}));
  }finally{await browser.close();await new Promise(r=>server.close(r));}
}
main().catch(e=>{console.error(e);process.exitCode=1;server.close();}).finally(()=>fs.rmSync(temp,{recursive:true,force:true}));

