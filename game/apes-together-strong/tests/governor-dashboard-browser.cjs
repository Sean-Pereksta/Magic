'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const {chromium} = require('playwright');

// Start with a settled group so the test exercises both normal management menus.
function foundVillage() {
  const game = ATS.game, world = game.world;
  game.apes = [];
  game.humans = [];
  game.vehicles = [];
  game.helis = [];
  world.objects.clear();
  world._spatial.clear();
  world.sites.clear();
  world.ensure = () => {};
  world.getSites = () => [];
  world.terrain = () => ({biome:'forest', water:false, road:false});
  world.settlementPlot = () => ({valid:true, trees:[], rocks:[], blocked:[]});
  world.waterBlocked = () => false;
  game.spawnSites = () => {};
  game.nextDirectorAt = game.nextConvoyAt = game.heliTimer = 1e9;
  game.king.x = game.king.y = game.commandCD = 0;
  for (let i = 0; i < 10; i++) game.makeApe(i * 4, 20, 'follow');
  game.syncIndexes();
  game.command('settle');
  const village = game.settlements[0];
  Object.assign(village, {name:'Cedar Hollow', wood:75, food:150, attack:false});
  Object.assign(game.king, {x:650, y:village.y});
  const leader = game.apes[0];
  leader.species = 'gorilla';
  game.champions.veteran(leader, {name:'Koa Cedar'});
  game.apes[1].trainingLevel = 2;
  game.syncIndexes();
  game.refreshSettlements();
  return leader.id;
}

async function capture(page, name) {
  if (!process.env.QA_ARTIFACT_DIR) return;
  await page.evaluate(async () => {
    await document.fonts.ready;
    await Promise.all([...document.images].filter(i => i.offsetWidth).map(i => i.decode()));
  });
  await page.screenshot({path:path.join(process.env.QA_ARTIFACT_DIR, name + '.png')});
}

(async () => {
  const browser = await chromium.launch({headless:true, executablePath:process.env.CHROMIUM_PATH});
  try {
    const page = await browser.newPage({viewport:{width:1360, height:1000}, hasTouch:true});
    const errors = [];
    page.setDefaultTimeout(6000);
    page.setDefaultNavigationTimeout(60000);
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(pathToFileURL(path.resolve(__dirname, '../../apes-together-strong.html')).href);
    await page.click('#newRun', {timeout:60000});
    await page.waitForFunction(() => ATS.screen === 'play');
    await page.keyboard.press('Escape');
    const id = await page.evaluate(foundVillage);
    await page.click('#resumeRun');
    await page.keyboard.press('m');
    const overview = page.locator('#settlementList');
    const governorTab = root => root.getByRole('button', {name:'Governor', exact:true});
    await overview.getByRole('button', {name:/Appoint a governor/}).click();
    await overview.locator('.gov-candidates canvas').first().waitFor();
    await overview.getByRole('button', {name:/Koa Cedar/}).click();
    await overview.getByRole('button', {name:/Industry/}).click();
    const dashboard = overview.locator('.gov');
    await dashboard.getByLabel('Wall plan').selectOption('maintain');
    await dashboard.getByLabel('Governor production').selectOption('glacier');
    await dashboard.getByLabel('Minimum guard share').selectOption('0.25');
    await dashboard.getByLabel('Food kept per resident for trade').selectOption('3');
    const readOrders = () => page.evaluate(() => {
      const village = ATS.game.settlements[0];
      return [village.governorId, village.governorFocus, village.wallPolicy.mode,
        village.forge.policy, village.realmGuard, village.realmReserve];
    });
    assert.deepEqual(await readOrders(), [id, 'industry', 'maintain', 'glacier', .25, 3]);
    await governorTab(overview).evaluate(tab => tab.scrollIntoView({block:'start'}));
    await capture(page, 'governor-desktop');

    await page.click('#closeOverview');
    await page.evaluate(() => {
      const village = ATS.game.settlements[0];
      Object.assign(ATS.game.king, {x:village.x, y:village.y});
    });
    await page.setViewportSize({width:390, height:844});
    await page.keyboard.press('b');
    const lodge = page.locator('#buildResources');
    await governorTab(lodge).tap();
    assert.equal(await lodge.getByRole('button', {name:/Industry/}).getAttribute('aria-pressed'), 'true');
    assert(await lodge.evaluate(n => n.scrollWidth <= n.clientWidth + 1));
    await capture(page, 'governor-mobile');
    await lodge.getByRole('button', {name:'Armor forge details'}).tap();
    assert.equal(await lodge.getByLabel('Governor production').inputValue(), 'glacier');
    await governorTab(lodge).tap();
    await lodge.getByRole('button', {name:/Growth/}).tap();
    await page.reload();
    await page.click('#continueRun', {timeout:60000});
    await page.waitForFunction(() => ATS.screen === 'play');
    assert.deepEqual(await readOrders(), [id, 'growth', 'maintain', 'glacier', .25, 3]);
    // Exercise the narrow regional controls with two full villages. Construction
    // and the cost of the hall are covered separately by village-commissions.
    await page.keyboard.press('b');
    await page.evaluate(() => {
      const g=ATS.game,home=g.settlements[0];
      const other={id:'second',name:'Juniper',x:home.x+900,y:home.y,level:4,age:0,birthTimer:0,food:500,wood:300};
      g.settlements.push(other);
      for(const s of [home,other]){
        const n=g.apes.filter(a=>a.settlementId===s.id).length;
        for(let i=n;i<100;i++)g.makeApe(s.x+i%10,s.y,'settled',s.id);
      }
      g.syncIndexes();g.refreshSettlements();g.colonies.init(other);g.kingdom.ensure(other);
      Object.assign(home,{food:500,wood:350});
      home.facilities.push({id:'regional-hall',kind:'governmentHall',x:home.x+100,y:home.y,stage:4,hp:650,maxHp:650});
      const chief=g.apesById.get(home.governorId);
      Object.assign(chief,{x:home.x,y:home.y,carrying:false,towerId:null,trainingFacilityId:null});
      g.humans=[];g.vehicles=[];g.humanGrid.rebuild([]);g.vehicleGrid.rebuild([]);
    });
    await governorTab(lodge).tap();
    await lodge.getByRole('button',{name:/Promote to Arch Governor/}).tap();
    await lodge.getByText(/Regional bonus active/).waitFor();
    assert(await lodge.evaluate(n=>n.scrollWidth<=n.clientWidth+1));
    await lodge.getByRole('button',{name:'Lead expedition'}).tap();
    await lodge.getByRole('button',{name:'Recall all regional parties'}).tap();
    await lodge.getByText(/Returning home ·/).first().waitFor();
    assert.deepEqual(errors, []);
    console.log('PASS governor appointment, remote orders, narrow lodge controls, save recovery, promotion and recall');
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
