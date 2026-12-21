/* Exercise the field scope switch and mobile quick orders in the shipped game. */
'use strict';
const assert=require('node:assert/strict');
const {chromium}=require('playwright');
const {pathToFileURL}=require('node:url');
const path=require('node:path');
async function run(browser,touch) {
  const page=await browser.newPage({viewport:touch?{width:360,height:760}:{width:1280,height:800},hasTouch:touch,isMobile:touch});
  const errors=[];
  page.setDefaultTimeout(12000);
  page.on('pageerror',e=>errors.push(e.message));
  const press=el=>touch?el.tap():el.click();
  const click=selector=>press(page.locator(selector));
  const panel=page.locator('#rvPanel');
  const act=label=>press(panel.getByRole('button',{name:label,exact:true}));
  try {
    await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href,{timeout:90000});
    await page.waitForFunction(()=>ATSVisualAssets.status==='ready',null,{timeout:90000});
    await click('#newRun');await page.waitForFunction(()=>ATS.screen==='play');
    await page.evaluate(()=>{
      const g=ATS.game;
      g.update=()=>{};g.stats.peakCities=1;
      g.apes=[];g.humans=[];g.vehicles=[];g.settlements=[];g.helis=[];g.effects=[];
      for(let i=0;i<30;i++)g.makeApe(g.king.x+i,g.king.y,'follow');
      g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
    });
    await click('#rvCrown');await click('#rvOrders');await click('#rvNav [data-tab="hosts"]');
    await panel.getByLabel('Force name (optional)').fill('Rain Watch');
    await act('Form force');
    assert.equal(await panel.getByLabel('Field force',{exact:true}).inputValue(),'banner-0');
    await press(panel.getByText('Organize force',{exact:true}));
    await panel.getByLabel('New name (optional)').fill('West Guard');
    await act('Split');
    assert.equal(await panel.getByLabel('Field force',{exact:true}).inputValue(),'banner-1');
    await act('Use this force');
    assert.ok(await panel.evaluate(el=>el.scrollWidth<=el.clientWidth+1));
    await click('#rvLeave');await page.waitForFunction(()=>ATS.screen==='play');
    await page.waitForFunction(()=>document.querySelector('#rvScope').textContent==='West Guard · 15');
    if(touch)await page.touchscreen.tap(242,380);else await page.keyboard.press('f');
    const result=await page.evaluate(touch=>ATS.game.apes.map(a=>touch?!!a.nearestOrder:a.state==='hold'),touch);
    assert.deepEqual(result,Array(15).fill(false).concat(Array(15).fill(true)));
    if(touch){
      await click('#mobileRecallButton');
      assert.equal(await page.evaluate(()=>ATS.game.apes.filter(a=>a.recallOrder).length),15);
    }
    await click('#rvScope');
    assert.equal(await page.evaluate(()=>ATSFieldArmies.active(ATS.game)),null);
    if(touch){
      await click('#mobileRecallButton');
      assert.equal(await page.evaluate(()=>ATS.game.apes.filter(a=>a.recallOrder).length),30);
    }
    assert.deepEqual(errors,[]);
    console.log((touch?'Touch':'Desktop')+' field force creation, split and scoped commands passed');
  } finally {
    if(errors.length)console.error(errors);
    await page.close();
  }
}
(async()=>{
  const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});
  try {for(const touch of [true,false])await run(browser,touch)}
  finally {await browser.close()}
})().catch(err=>{console.error(err);process.exitCode=1});
