import { clickChatAction, revealChatAction } from './fixtures/chat-actions.mjs';
import { createGame as legacyGame } from './fixtures/legacy-game.mjs';
// Functional browser checks only: no generated previews, screenshots or assets.
import assert from 'node:assert/strict';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const require = createRequire(process.env.CODEX_PRIMARY_RUNTIME_NODE_MODULES ? `${process.env.CODEX_PRIMARY_RUNTIME_NODE_MODULES}/playwright/package.json` : import.meta.url);
const { chromium } = require('playwright');
const root = fileURLToPath(new URL('../../../', import.meta.url));
const server = http.createServer(async (req, res) => {
  try {
    let pathname = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    if (pathname.endsWith('/')) pathname += 'index.html';
    const file = path.resolve(root, '.' + pathname);
    if (!file.startsWith(root)) throw new Error('outside root');
    const mime = { '.html': 'text/html', '.mjs': 'text/javascript', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.svg': 'image/svg+xml' }[path.extname(file)] || 'application/octet-stream';
    const body = await readFile(file);
    res.writeHead(200, { 'Content-Type': mime }); res.end(body);
  } catch { res.writeHead(404); res.end('Not found'); }
});
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
const base = `http://127.0.0.1:${server.address().port}`;
let browser;
try {
  for (const viewport of (process.env.IRON_THRONE_CHAT_ONLY ? [] : [{ width: 1280, height: 850 }, { width: 390, height: 844 }, { width: 844, height: 390 }].filter(v => !process.env.IRON_THRONE_VIEWPORT || String(v.width) === process.env.IRON_THRONE_VIEWPORT))) {
    browser = await chromium.launch({ headless: true, executablePath: process.env.IRON_THRONE_CHROMIUM || undefined, args: ['--no-sandbox', ...(process.env.IRON_THRONE_CHROMIUM ? ['--no-zygote', '--disable-dev-shm-usage', '--use-gl=angle', '--use-angle=swiftshader', '--enable-unsafe-swiftshader'] : [])] });
    const context = await browser.newContext({ viewport, hasTouch: viewport.width < 900 });
    await context.addInitScript(initial=>{
      if(!localStorage.getItem('catnmice.iron-throne.v1'))localStorage.setItem('catnmice.iron-throne.v1',JSON.stringify(initial));
      let verification;
      window.turnstile={render:(_el,o)=>{verification=o;queueMicrotask(()=>o.callback('smoke-test-token'));return 1;},reset:()=>queueMicrotask(()=>verification.callback('smoke-test-token'))};
    },legacyGame());
    const page = await context.newPage(), errors = [], external = [];
    // Startup artwork has a bounded 45-second fallback budget, including reloads.
    page.setDefaultNavigationTimeout(60000);
    await page.route('https://pub-*.r2.dev/**', route => route.fulfill({status:404,body:''}));
    page.on('pageerror', error => errors.push(error.message));
    page.on('request', r => { if (!r.url().startsWith(base)) external.push(r.url()); });
    await page.route('**/game/iron-throne/config.json', route => route.fulfill({ json: {diplomacyEndpoint:'https://worker.example/diplomacy',turnstileSiteKey:'public-test-key'} }));
    await page.route('https://worker.example/session',route=>route.fulfill({json:{token:'smoke-test-session',expires:Date.now()+1800000}}));
    await page.route('https://worker.example/diplomacy',route=>{
      const body=route.request().postDataJSON(),decision=body.world.formalDecision;
      if(body.mode==='allianceCouncil')return route.fulfill({json:{responses:[{speakerHouseId:body.world.participants.find(p=>p.ai).id,message:decision?.reason||'Our House has received the council dispatch.'}]}});
      const intents=!decision&&body.message==='An alliance for 60 gold'?[{type:'ALLIANCE',giveResource:'gold',giveAmount:60,duration:12}]:[];
      return route.fulfill({json:{reply:decision?.reason||'Wintermere has heard your envoy and will review the formal terms.',tone:'neutral',intents}});
    });
    await page.goto(`${base}/game/iron-throne/index.html`);
    await page.locator('#resume').click();
    assert.equal(await page.locator('#turn').textContent(), 'Turn 1');
    assert.equal(await page.locator('#latest-events').isVisible(), false);
    await page.locator('#dock [data-board=chronicle]').click();
    assert.equal(await page.locator('#latest-events').isVisible(), true);
    await page.keyboard.press('Escape');
    assert.equal(await page.locator('#chronicle-dialog').isVisible(), false);
    assert.equal(await page.locator('#ai-status').isVisible(), false);
    assert.equal(await page.locator('#chat-notice').isVisible(), false);
    await page.locator('#map').focus(); await page.keyboard.press('ArrowRight'); await page.locator('#home').click();
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    const bounds=await page.locator('#map').boundingBox(), zoom=Math.min(bounds.width<600?2.45:3.6,Math.max(1.35,bounds.height/150));
    // Home now frames the legacy save's level-one palisade at its own height.
    const citySize=Math.min(111,57+(zoom-1)*23);
    const palisadeWidth=Math.min(citySize,Math.max(60,citySize*.68));
    const badgeOffset=(palisadeWidth*.43-17+23+3)*zoom;
    await page.mouse.click(bounds.x+bounds.width/2,bounds.y+bounds.height/2+badgeOffset);
    assert.match(await page.locator('#coordinates').textContent(), /5,6$/, 'clicking the lower edge of an army banner selects its real tile');
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'viewport must not overflow horizontally');
    await page.locator('#map').focus(); await page.keyboard.press('ArrowDown');
    await page.locator('[data-build="farm"]').click();
    assert.match(await page.locator('#panel').textContent(), /Farmstead underway/);
    await page.locator('#end-turn').click();
    await page.waitForFunction(()=>document.getElementById('turn').textContent==='Turn 2'&&!document.getElementById('end-turn').disabled);
    assert.ok(!(await page.locator('#panel').textContent()).includes('Farmstead underway'));
    await page.locator('#dock [data-value=realm]').click();
    assert.equal(await page.locator('[data-rival-turn]').count(),5);
    await page.locator('[data-rival-turn="wintermere"] > summary').click();
    assert.match(await page.locator('[data-rival-turn="wintermere"]').textContent(),/Private priorities and unobserved orders require intelligence/);
    const firstRound=await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).strategy);
    assert.equal(firstRound.lastTurn,1);assert.equal(firstRound.history[0].houses.length,5);
    assert.ok(firstRound.history[0].houses.find(h=>h.owner==='wintermere')?.actions.length, 'the canonical council still acts behind its private report');
    await page.locator('[data-goto="5,6"]').first().click();
    await page.locator('[data-recruit="levy"]').click(); assert.match(await page.locator('#panel').textContent(), /36 troops/);
    await page.locator('[data-order]').first().click(); await page.locator('#map').focus(); await page.keyboard.press('ArrowDown'); await page.locator('[data-board=commit]').click(); await page.locator('#end-turn').click();
    await page.waitForFunction(()=>document.getElementById('turn').textContent==='Turn 3'&&!document.getElementById('end-turn').disabled);
    const saved = await page.evaluate(() => JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')));
    assert.equal(saved.armies.find(a => a.owner === 'ashen').tile, '5,7');
    await page.locator('[data-tab="council"]').click(); await page.locator('[data-talk="wintermere"]').click();
    await page.waitForFunction(()=>document.getElementById('chat-notice').textContent.includes('Gemini ready'));
    await page.locator('#chat-message').fill('An alliance for 60 gold'); await page.locator('#send-chat').click();
    await page.waitForFunction(() => document.getElementById('send-chat').textContent === 'Send envoy →');
    assert.match(await page.locator('#chat-notice').textContent(), /Gemini/i);
    assert.equal(await page.locator('#use-gemini').isChecked(), true);
    assert.equal(await page.locator('#use-gemini').isDisabled(), false);
    assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).conversations.wintermere.findLast(m=>m.role==='ruler').source),'gemini');
    await clickChatAction(page,'#quick-offer');await page.locator('[data-ratify]').first().click();
    await page.locator('.treaty-drawer-close').click();
    assert.match(await page.locator('#messages').textContent(), /ratified/);
    await page.locator('[data-close="diplomacy"]').click(); await page.locator('[data-tab="ledger"]').click();
    assert.match(await page.locator('#panel').textContent(), /alliance/);
    { await page.locator('#dock [data-board=people]').click(); await page.locator('[data-dispatch="wintermere"]').click(); }
    assert.equal(await page.locator('#diplomacy').evaluate(el => el.classList.contains('compact')),true);
    assert.match(await page.locator('#messages').textContent(),/ratified/);
    await page.locator('#chat-message').fill("I'll send you 20 food next turn."); await page.locator('#send-chat').click();
    await page.waitForFunction(() => document.getElementById('send-chat').textContent === 'Send envoy →');
    assert.equal((await page.evaluate(() => JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')))).pledges.length,0);
    await clickChatAction(page,'#expand-council');assert.equal(await page.locator('#diplomacy').evaluate(el=>el.classList.contains('compact')),false);
    await page.locator('[data-formal-ratify]').click();
    await page.waitForFunction(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).pledges.length===1);
    const oath=await page.evaluate(() => JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).pledges[0]);assert.equal(oath.status,'pending');
    assert.match(await page.locator('#messages').textContent(),/20 food/);
    assert.equal(await page.locator('#send-chat').isDisabled(),true);assert.match(await page.locator('#message-allowance').textContent(),/0\/3/);
    await clickChatAction(page,'#quick-promises');await page.locator('#council-records-body [data-deliver]').click();
    assert.equal((await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')))).pledges[0].status,'fulfilled');
    await page.locator('.treaty-drawer-close').click();
    await page.locator('[data-close="diplomacy"]').click();
    await page.reload(); await page.locator('#resume').click();
    await page.locator('#welcome').waitFor({state:'hidden'});
    assert.equal(await page.locator('#turn').textContent(), 'Turn 3');
    const resumed = await page.evaluate(() => JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')));
    assert.equal(resumed.treaties.find(t => t.type === 'alliance').parties[1], 'wintermere');
    // A touch drag pans without selecting a tile; two pointers may pinch together.
    const before = await page.locator('#coordinates').textContent();
    await page.locator('#map').evaluate(canvas => {
      const rect = canvas.getBoundingClientRect();
      for (const [type, x, y, id] of [['pointerdown', 110, 100, 1], ['pointermove', 170, 140, 1], ['pointerup', 170, 140, 1]]) canvas.dispatchEvent(new PointerEvent(type, { pointerId: id, pointerType: 'touch', clientX: rect.left + x, clientY: rect.top + y, bubbles: true }));
    });
    assert.equal(await page.locator('#coordinates').textContent(), before);
    assert.deepEqual(errors, []); assert.deepEqual(external.filter(url=>!url.startsWith('https://pub-47f679f65f034fbda4c4b2ee31b3818a.r2.dev/')&&!url.startsWith('https://worker.example/')), [], 'only artwork and mocked Gemini endpoints are requested');
    console.log(`PASS ${viewport.width}×${viewport.height}: build, recruit, march, turns, council, treaty, autosave/resume, layout`);
    // Expanded controls use the same saved campaign and authoritative actions.
    await page.evaluate(async()=>{
      const {createGame}=await import('./tests/fixtures/legacy-game.mjs'),{scheduleTrade}=await import('./trade.mjs');
      const s=createGame(511);s.turn=2;
      for(const k of s.kingdoms){for(const r of Object.keys(k.resources))k.resources[r]=400;k.commands=8;k.population=140;}
      s.kingdoms.find(k=>k.id==='wintermere').resources.iron=0;s.kingdoms.find(k=>k.id==='wintermere').resources.wood=550;
      s.tiles['5,6'].stable=true;s.tiles['5,6'].levels.stable=3;s.armies[0].units.spearman=10;
      scheduleTrade(s);localStorage.setItem('catnmice.iron-throne.v1',JSON.stringify(s));
    });
    await page.reload();await page.locator('#resume').click();
    await page.locator('[data-recruit="knight"]').click();
    await page.locator('[data-formation]').first().selectOption('flanking');
    assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).armies[0].formation),'flanking');
    await page.locator('#dock [data-value=realm]').click();
    assert.equal(await page.locator('[data-trade-review]').count(),1);
    const beforeReview=await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).kingdoms[0].resources);
    await page.locator('[data-trade-review]').click();
    assert.deepEqual(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).kingdoms[0].resources),beforeReview);
    if(await page.locator('#treaty-drawer').getAttribute('aria-hidden')==='true')await clickChatAction(page,'#quick-offer');
    await page.locator('[data-ratify]').first().click();
    assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).commerce.offers[0].status),'accepted');
    await page.locator('.treaty-drawer-close').click();
    if(await page.locator('#diplomacy').isVisible())await page.locator('[data-close="diplomacy"]').click();
    await page.locator('[data-goto="5,6"]').first().click();await page.locator('#map').focus();await page.keyboard.press('ArrowRight');
    await page.locator('[data-build="farm"]').click();
    assert.match(await page.locator('#panel').textContent(),/Agricultural Estate underway/);
    assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).tiles['6,6'].levels.farm),1);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
    const loaded=await page.locator('.catalog-art').first().evaluate(image=>image.complete&&image.naturalWidth>0);assert.equal(loaded,true);
    await page.locator('#dock [data-value=realm]').click();await page.locator('[data-goto="5,6"]').first().click();
    await page.locator('.catalog-group').filter({has:page.locator('summary',{hasText:'Government'})}).locator('summary').click();
    assert.match(await page.locator('[data-build="city"]').textContent(),/Chartered City.*1 \/ 3 city upgrades/);
    await page.locator('[data-build="city"]').click();
    assert.match(await page.locator('#panel').textContent(),/Chartered City underway/);
    assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).tiles['5,6'].project.level),2);
    assert.deepEqual(errors,[]);
    console.log(`PASS ${viewport.width}×${viewport.height}: knights, formation, trade review/ratification, farm and city upgrades, artwork, layout`);
    await context.close();
    await browser.close(); browser = null;
  }
  // Real browser behavior with fake verification/model responses: never consumes live quota.
  for (const verificationFails of [false, true]) {
    browser = await chromium.launch({ headless: true, executablePath: process.env.IRON_THRONE_CHROMIUM || undefined, args: ['--no-sandbox', ...(process.env.IRON_THRONE_CHROMIUM ? ['--no-zygote', '--disable-dev-shm-usage'] : [])] });
    const context = await browser.newContext({ viewport: { width: 390, height: 844 }, reducedMotion: 'reduce' });
    await context.addInitScript(initial=>{if(!localStorage.getItem('catnmice.iron-throne.v1'))localStorage.setItem('catnmice.iron-throne.v1',JSON.stringify(initial));},legacyGame());
    const page = await context.newPage(), errors = []; let modelCalls=0, scriptLoads=0, sessionCalls=0, configRoute;
    page.setDefaultNavigationTimeout(60000);
    await page.route('https://pub-*.r2.dev/**', route => route.fulfill({status:404,body:''}));
    page.on('pageerror', e => errors.push(e.message));
    // Hold configuration until a council is already open to exercise startup races.
    await page.route('**/game/iron-throne/config.json', route => { configRoute=route; });
    await page.route('https://challenges.cloudflare.com/**', async route => {
      scriptLoads++;
      if(verificationFails) return route.abort();
      await route.fulfill({ contentType:'text/javascript', body:`let options;window.testVerificationCount=0;const done=()=>{options.callback('test-token');window.testVerificationCount++;};window.turnstile={render(el,o){options=o;setTimeout(done,0);return 'widget';},reset(){setTimeout(done,0);}};` });
    });
    await page.route('https://worker.example/session', async route => {
      if(route.request().method()==='OPTIONS') return route.fulfill({status:204,headers:{'Access-Control-Allow-Origin':'*','Access-Control-Allow-Headers':'content-type,authorization'}});
      sessionCalls++;assert.equal(route.request().postDataJSON().turnstileToken,'test-token');
      await route.fulfill({headers:{'Access-Control-Allow-Origin':'*'},json:{token:'signed-browser-session',expires:Date.now()+1800000}});
    });
    await page.route('https://worker.example/diplomacy', async route => {
      if(route.request().method()==='OPTIONS') return route.fulfill({status:204,headers:{'Access-Control-Allow-Origin':'*','Access-Control-Allow-Headers':'content-type,authorization'}});
      modelCalls++;
      assert.equal(route.request().postDataJSON().turnstileToken,undefined);
      assert.equal(route.request().headers().authorization,'Bearer signed-browser-session');
      await route.fulfill(modelCalls===1?{headers:{'Access-Control-Allow-Origin':'*'},json:{reply:'The banners of Wintermere hear your envoy.',tone:'neutral',intents:[]}}:{status:429,headers:{'Access-Control-Allow-Origin':'*','Retry-After':'300'},body:''});
    });
    await page.goto(`${base}/game/iron-throne/index.html`);
    await page.locator('#resume').click();
    await page.locator('[data-tab="council"]').click(); await page.locator('[data-talk="wintermere"]').click();
    assert.equal(modelCalls,0);assert.equal(scriptLoads,0);
    await configRoute.fulfill({json:{diplomacyEndpoint:'https://worker.example/diplomacy',turnstileSiteKey:'public-test-key'}});
    await page.waitForFunction(() => !document.getElementById('use-gemini').disabled);
    assert.equal(await page.locator('#use-gemini').isChecked(),true);
    assert.equal(await (await revealChatAction(page,'#privacy')).isVisible(),true);
    await page.waitForFunction(fails => document.getElementById('chat-notice').textContent.includes(fails?'could not load':'Gemini ready'),verificationFails);
    assert.equal(modelCalls,0,'opening a council must not consume Gemini quota');
    assert.equal(await page.locator('#gemini-diagnostics').evaluate(el=>!el.hidden),false,'diagnostics appear after an attempted message');
    await page.locator('#chat-message').fill('Greetings, Queen.');await page.locator('#send-chat').click();
    await page.waitForFunction(() => document.getElementById('send-chat').textContent === 'Send envoy →');
    if(verificationFails){
      assert.equal(modelCalls,0);assert.match(await page.locator('#chat-notice').textContent(),/verification/i);
      assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).conversations.wintermere.filter(m=>m.role==='ruler').length),0,'verification failure creates no local answer');
    }
    else {
      assert.equal(modelCalls,1, await page.locator('#chat-notice').textContent());assert.match(await page.locator('#messages').textContent(),/banners of Wintermere/);
      assert.equal(await page.locator('#gemini-diagnostics').evaluate(el=>!el.hidden),false);
      assert.equal(await page.evaluate(() => window.testVerificationCount),1);assert.equal(sessionCalls,1);
      await page.locator('#chat-message').fill('Would you consider peace?');await page.locator('#send-chat').click();
      await page.waitForFunction(() => document.getElementById('send-chat').textContent === 'Send envoy →');
      assert.equal(modelCalls,2);assert.match(await page.locator('#chat-notice').textContent(),/rate-limited.*RATE_LIMIT_UNKNOWN/);assert.match(await page.locator('#messages').textContent(),/Wintermere/);
      assert.doesNotMatch(await page.locator('#ai-status').textContent(),/Local|Scripted/);
      const afterLimit=await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).conversations.wintermere.filter(m=>m.role==='ruler'));
      assert.equal(afterLimit.length,1,'rate limiting preserves the first Gemini reply without appending local speech');assert.equal(afterLimit[0].source,'gemini');
    }
    await clickChatAction(page,'#gemini-diagnostics');
    const failureReport=await page.locator('#diagnostics-report').inputValue();
    assert.ok(failureReport.includes(verificationFails?'TURNSTILE_LOAD_FAILED':'RATE_LIMIT_UNKNOWN'));
    assert.match(failureReport,/GEMINI_API_KEY: Unknown/);
    await page.locator('[data-close="gemini-diagnostics-dialog"]').click();
    await (await revealChatAction(page,'#use-gemini')).uncheck();const callsBefore=modelCalls,rulersBefore=await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).conversations.wintermere.filter(m=>m.role==='ruler').length);
    await page.locator('#chat-message').fill('An alliance for 60 gold');await page.locator('#send-chat').click();
    await page.waitForFunction(() => document.getElementById('send-chat').textContent === 'Send envoy →');
    assert.equal(modelCalls,callsBefore);assert.equal(await page.locator('#privacy').isVisible(),false);
    assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).conversations.wintermere.filter(m=>m.role==='ruler').length),rulersBefore,'opting out does not enable local ruler speech');
    await page.locator('[data-close="diplomacy"]').click();await page.locator('[data-talk="wintermere"]').click();
    assert.equal(await page.locator('#use-gemini').isChecked(),false,'manual opt-out survives reopening the council');
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth<=innerWidth),true);
    await page.unroute('**/game/iron-throne/config.json');
    await page.route('**/game/iron-throne/config.json',route=>route.fulfill({json:{diplomacyEndpoint:'https://worker.example/diplomacy',turnstileSiteKey:'public-test-key'}}));
    await page.reload();await page.locator('#resume').click();
    await page.waitForFunction(() => !document.getElementById('use-gemini').disabled);
    assert.equal(await page.locator('#use-gemini').isChecked(),true,'a new session defaults to Gemini on resume');
    assert.equal(modelCalls,callsBefore);
    assert.deepEqual(errors,[]);
    console.log(`PASS Gemini default: delayed config, ${verificationFails?'verification failure without synthetic speech':'single verification, session reuse and quota failure without synthetic speech'}, opt-out, resume, no automatic model calls`);
    await context.close(); await browser.close(); browser=null;
  }
  // Capture the reported /session 503, copy it without a request, then recover.
  for (const viewport of [{ width: 1280, height: 850 }, { width: 390, height: 844 }]) {
    browser = await chromium.launch({ headless: true, executablePath: process.env.IRON_THRONE_CHROMIUM || undefined, args: ['--no-sandbox', ...(process.env.IRON_THRONE_CHROMIUM ? ['--no-zygote', '--disable-dev-shm-usage'] : [])] });
    const context=await browser.newContext({viewport,reducedMotion:'reduce'}), page=await context.newPage(), errors=[];
    await context.addInitScript(initial=>{if(!localStorage.getItem('catnmice.iron-throne.v1'))localStorage.setItem('catnmice.iron-throne.v1',JSON.stringify(initial));},legacyGame());
    await page.route('https://pub-*.r2.dev/**', route => route.fulfill({status:404,body:''}));
    let configured=false, billingFailure=true, sessionCalls=0, modelCalls=0;
    page.on('pageerror',error=>errors.push(error.message));
    await page.addInitScript(()=>{
      Object.defineProperty(navigator,'clipboard',{value:{writeText:async text=>{window.copiedDiagnostics=text;}},configurable:true});
      window.testTimeOffset=0;const now=Date.now;Date.now=()=>now()+window.testTimeOffset;
    });
    await page.route('**/game/iron-throne/config.json',route=>route.fulfill({json:{diplomacyEndpoint:'https://worker.example/diplomacy',turnstileSiteKey:'public-test-key'}}));
    await page.route('https://challenges.cloudflare.com/**',route=>route.fulfill({contentType:'text/javascript',body:`let options;const done=()=>options.callback('private-test-token');window.turnstile={render(el,o){options=o;setTimeout(done,0);return 'widget';},reset(){setTimeout(done,0);}};`}));
    const cors={'Access-Control-Allow-Origin':'*','Access-Control-Allow-Headers':'content-type,authorization','Access-Control-Expose-Headers':'Retry-After'};
    await page.route('https://worker.example/session',async route=>{
      if(route.request().method()==='OPTIONS') return route.fulfill({status:204,headers:cors});
      sessionCalls++;
      return route.fulfill(configured ? {headers:cors,json:{token:'private-test-session',expires:Date.now()+1800000}}
        : {status:503,headers:cors,json:{fallback:true,diagnostics:{version:1,code:'CONFIG_MISSING',checks:{GEMINI_API_KEY:'present',TURNSTILE_SECRET:'missing',BUDGET:'present'}}}});
    });
    await page.route('https://worker.example/diplomacy',async route=>{
      if(route.request().method()==='OPTIONS') return route.fulfill({status:204,headers:cors});
      modelCalls++;
      return route.fulfill(billingFailure ? {status:503,headers:{...cors,'Retry-After':'60'},json:{fallback:true,diagnostics:{version:1,code:'GEMINI_BILLING',providerStatus:402,checks:{GEMINI_API_KEY:'present',TURNSTILE_SECRET:'present',BUDGET:'verified'}}}}
        : {headers:cors,json:{reply:'Your claim deserves a hearing. Let us speak of terms.',tone:'neutral',intents:[]}});
    });
    await page.goto(`${base}/game/iron-throne/index.html`);await page.locator('#resume').click();
    if(viewport.width>700){await page.locator('[data-tab="council"]').click();await page.locator('[data-talk="wintermere"]').click();}
    else { await page.locator('#dock [data-board=people]').click(); await page.locator('[data-dispatch="wintermere"]').click(); }
    await page.waitForFunction(()=>document.getElementById('chat-notice').textContent.includes('Missing from the running Worker'));
    assert.equal(await page.locator('#gemini-diagnostics').evaluate(el=>!el.hidden),false);
    await page.locator('#chat-message').fill('What would you need to support my claim?');await page.locator('#send-chat').click();
    await page.waitForFunction(()=>document.getElementById('send-chat').textContent==='Send envoy →');
    assert.equal(sessionCalls,1,'a failed send must not reset verification automatically');assert.equal(modelCalls,0);
    await clickChatAction(page,'#gemini-diagnostics');
    assert.match(await page.locator('#diagnostics-TURNSTILE_SECRET').textContent(),/Missing/);
    assert.match(await page.locator('#diagnostics-GEMINI_API_KEY').textContent(),/Present/);
    assert.match(await page.locator('#diagnostics-BUDGET').textContent(),/Present/);
    const captured=await page.locator('#diagnostics-report').inputValue();
    assert.match(captured,/Request: \/session/);assert.match(captured,/HTTP status: 503/);assert.match(captured,/CONFIG_MISSING/);
    assert.doesNotMatch(captured,/private-|support my claim/);
    await page.locator('#copy-diagnostics').click();assert.equal(await page.evaluate(()=>window.copiedDiagnostics),captured);
    assert.match(await page.locator('#diagnostics-copy-status').textContent(),/Report copied/);
    await page.evaluate(()=>{navigator.clipboard.writeText=async()=>{throw new Error('denied');};document.execCommand=()=>false;});
    await page.locator('#copy-diagnostics').click();
    assert.match(await page.locator('#diagnostics-copy-status').textContent(),/report is selected/);
    assert.equal(await page.locator('#diagnostics-report').evaluate(el=>el.selectionEnd-el.selectionStart),captured.length);
    assert.equal(await page.locator('#gemini-diagnostics-dialog').evaluate(el=>el.scrollWidth<=el.clientWidth),true,'diagnostics fit a mobile dialog');
    assert.equal(sessionCalls,1);assert.equal(modelCalls,0,'opening and copying use no requests');
    await page.locator('[data-close="gemini-diagnostics-dialog"]').click();await page.locator('[data-close="diplomacy"]').click();
    configured=true;{ await page.locator('#dock [data-board=people]').click(); await page.locator('[data-dispatch="wintermere"]').click(); }
    await page.waitForFunction(()=>document.getElementById('chat-notice').textContent.includes('Gemini ready'));
    await page.locator('#chat-message').fill('Name your terms.');await page.locator('#send-chat').click();
    await page.waitForFunction(()=>document.getElementById('send-chat').textContent==='Send envoy →');
    await clickChatAction(page,'#gemini-diagnostics');
    assert.match(await page.locator('#diagnostics-report').inputValue(),/Google HTTP status: 402/);
    assert.match(await page.locator('#diagnostics-report').inputValue(),/GEMINI_BILLING/);
    assert.match(await page.locator('#diagnostics-action').textContent(),/prepay/);
    await page.locator('[data-close="gemini-diagnostics-dialog"]').click();
    billingFailure=false;await page.evaluate(()=>{window.testTimeOffset=61000;});
    await page.locator('#chat-message').fill('Can we agree?');await page.locator('#send-chat').click();
    await page.waitForFunction(()=>document.getElementById('send-chat').textContent==='Send envoy →');
    assert.equal(await page.locator('#gemini-diagnostics').evaluate(el=>!el.hidden),false,'a successful Gemini reply clears diagnostics');
    assert.match(await page.locator('#messages').textContent(),/claim deserves a hearing/);
    assert.equal(sessionCalls,2);assert.equal(modelCalls,2);
    assert.doesNotMatch(await page.evaluate(()=>localStorage.getItem('catnmice.iron-throne.v1')),/CONFIG_MISSING|GEMINI_BILLING|private-test-/);
    assert.deepEqual(errors,[]);
    console.log(`PASS ${viewport.width}×${viewport.height} diagnostics: session 503, three settings, copy, manual copy, no extra requests, billing 402, recovery`);
    await context.close();await browser.close();browser=null;
  }
  browser = await chromium.launch({ headless: true, executablePath: process.env.IRON_THRONE_CHROMIUM || undefined, args: ['--no-sandbox', ...(process.env.IRON_THRONE_CHROMIUM ? ['--no-zygote', '--disable-dev-shm-usage'] : [])] });
  const artPage=await browser.newPage();
  await artPage.route('https://pub-*.r2.dev/**', route => route.fulfill({status:404,body:''}));
  await artPage.route('**/game/iron-throne/config.json',route=>route.fulfill({json:{}}));
  await artPage.goto(`${base}/game/iron-throne/index.html`);
  const graphics=await artPage.evaluate(async()=>{
    const {MapArt}=await import('../iron-throne/art.mjs');const {WorldMap}=await import('../iron-throne/map.mjs');const {createGame}=await import('../iron-throne/tests/fixtures/legacy-game.mjs');
    const art=new MapArt(),canvas=document.createElement('canvas');canvas.width=100;canvas.height=100;const c=canvas.getContext('2d');
    const fingerprint=()=>Array.from(c.getImageData(0,0,100,100).data).reduce((a,v,i)=>(a+v*(i%97+1))>>>0,0);
    const terrains=['plains','forest','mountain','hills','water','coast'].map(terrain=>{c.clearRect(0,0,100,100);art.ground(c,{terrain,q:1,r:2},50,50);art.terrain(c,{terrain,q:1,r:2},50,50);return fingerprint();});
    const buildings=['city','town','fort','farm','lumber','quarry','mine'].map(building=>{c.clearRect(0,0,100,100);art.building(c,{building},50,50,'#dfa94f');return fingerprint();});
    c.clearRect(0,0,100,100);art.building(c,{building:'city',walls:60,market:true,workshop:true},50,50,'#dfa94f');const upgraded=fingerprint();
    for(let i=0;i<1000;i++)art.ground(c,{terrain:'plains',q:i,r:i%30},50,50);
    const state=createGame(),map=Object.create(WorldMap.prototype);Object.assign(map,{canvas,ctx:c,art,getState:()=>state,width:100,height:100,dpr:1,zoom:.25,x:800,y:500,motion:{matches:true},selected:'5,6',armyId:state.armies[0].id});
    const begin=performance.now();for(let i=0;i<12;i++)map.render();const elapsed=performance.now()-begin;
    return {terrains,buildings,upgraded,cacheSize:art.cache.size,elapsed};
  });
  assert.equal(new Set(graphics.terrains).size,6);assert.equal(new Set(graphics.buildings).size,7);
  assert.notEqual(graphics.upgraded,graphics.buildings[0]);assert.ok(graphics.cacheSize<=192);
  console.log(`PASS graphics: six terrains, seven buildings, upgrades, bounded cache; 12 cached map draws ${Math.round(graphics.elapsed)}ms`);
  await artPage.close();
} finally { await browser?.close(); await new Promise(resolve => server.close(resolve)); }
