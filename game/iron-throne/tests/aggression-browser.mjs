// Run with node --test tests/aggression-browser.mjs and the game's Playwright setup.
import test from 'node:test';
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
import {createGame} from './fixtures/legacy-game.mjs';
import {refreshKnowledge} from '../fog.mjs';
import {speechKind} from '../living.mjs';

const modules=process.env.CODEX_PRIMARY_RUNTIME_NODE_MODULES;
const {chromium}=createRequire(modules?`${modules}/playwright/package.json`:import.meta.url)('playwright');
const key='catnmice.iron-throne.v1';

test('private Aggression keeps threats editable, demands negotiable and declarations explicit',async t=>{
  const browser=await chromium.launch({executablePath:process.env.IRON_THRONE_CHROMIUM||undefined});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width:390,height:844},hasTouch:true});
  const errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  // Run the real board locally. No live lobby, verification service or AI calls.
  await page.route('**/*',route=>{
    const url=new URL(route.request().url());
    if(url.origin!=='https://game.invalid'||route.request().resourceType()==='image')return route.abort();
    if(url.pathname==='/lobby/firebase-config.mjs')return route.fulfill({contentType:'text/javascript',body:'export const firebaseConfig={};'});
    if(url.pathname.endsWith('/config.json'))return route.fulfill({json:{}});
    if(!url.pathname.startsWith('/game/iron-throne/'))return route.abort();
    const file=new URL('../'+url.pathname.slice('/game/iron-throne/'.length),import.meta.url);
    return route.fulfill({path:fileURLToPath(file),contentType:file.pathname.endsWith('.mjs')?'text/javascript':undefined});
  });
  const game=createGame(311);
  game.treaties.push({id:'ally',type:'alliance',parties:['ashen','wintermere'],expires:100});
  refreshKnowledge(game);
  await page.addInitScript(({key,game})=>localStorage.setItem(key,JSON.stringify(game)),{key,game});
  const state=()=>page.evaluate(key=>JSON.parse(localStorage.getItem(key)),key);
  await page.goto('https://game.invalid/game/iron-throne/index.html');
  await page.click('#resume');
  await page.click('[data-tab=council]');
  await page.click('[data-talk=wintermere]');
  const letter=page.locator('#chat-message'),sheet=page.locator('#formal-proposal-builder');
  const open=()=>page.click('#private-offer-request');
  const close=()=>sheet.locator('[data-formal-close]').first().click();
  const choose=async action=>{
    await open();
    await sheet.locator('[data-preset=aggression]').click();
    await sheet.locator(`[data-aggression=${action}]`).click();
  };

  await letter.fill('Keep this draft.');
  await choose('threat');
  assert.equal(await letter.inputValue(),'Keep this draft.');
  await close();
  await letter.fill('');
  await choose('threat');
  assert.equal(speechKind(await letter.inputValue()),'threat');
  assert.ok(await letter.evaluate(el=>el===document.activeElement));
  await letter.fill('');

  for(const type of ['WAR','BETRAY']){
    await open();
    await sheet.locator('[name=type]').selectOption(type);
    assert.ok(await sheet.locator('[data-confirm-war]').isVisible());
    await close();
  }
  await choose('vassalage');
  await sheet.locator('[data-demand-vassalage]').click();
  await sheet.waitFor({state:'hidden'});
  const proposal=(await state()).cooperation.formalProposals.at(-1);
  assert.equal(proposal.intent.type,'VASSALAGE');
  assert.deepEqual(proposal.requestedHouses,['wintermere']);
  assert.equal(proposal.direction,'offer');

  await choose('war');
  assert.match(await sheet.locator('.pressure-review').innerText(),/alliance/i);
  assert.ok(await sheet.evaluate(el=>el.scrollWidth<=el.clientWidth));
  assert.ok(!(await state()).wars.includes('ashen:wintermere'));
  await sheet.locator('[data-confirm-war]').click();
  await sheet.waitFor({state:'hidden'});
  const end=await state();
  assert.ok(end.wars.includes('ashen:wintermere'));
  assert.ok(!end.treaties.some(t=>t.id==='ally'));
  assert.deepEqual(errors,[]);
});
