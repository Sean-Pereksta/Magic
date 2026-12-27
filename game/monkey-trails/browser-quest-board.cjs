const fs = require('node:fs'),
  path = require('node:path'),
  assert = require('node:assert/strict');
const { chromium } = require(process.env.MONKEY_TRAILS_PLAYWRIGHT || 'playwright');
const root = path.resolve(__dirname, '../..');
(async () => {
  const browser = await chromium.launch({
    headless: true,
    executablePath: process.env.MONKEY_TRAILS_BROWSER_EXECUTABLE,
  });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 844 } }),
      errors = [];
    page.on('pageerror', (e) => errors.push(e.message));
    await page.route('**/*', async (route) => {
      const url = new URL(route.request().url()),
        file = path.resolve(root, '.' + decodeURIComponent(url.pathname));
      if (url.hostname !== 'localhost' || !file.startsWith(root + path.sep) || !fs.existsSync(file))
        return route.abort();
      return route.fulfill({
        body: fs.readFileSync(file),
        contentType:
          { '.html': 'text/html', '.mjs': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.webp':'image/webp' }[
            path.extname(file)
          ] || 'application/octet-stream',
      });
    });
    await page.goto('http://localhost/game/monkey-trails.html');
    await page.evaluate(async () => {
      const C = await import('./monkey-trails/core.mjs'),
        { Vault } = await import('./monkey-trails/storage.mjs');
      const v = new Vault(() => {}),
        s = await v.open('Trail Practice', 'practice-only-not-ranked', {
          mode: 'practice',
          create: true,
          species: 'capuchin',
        });
      C.advance(s,405,0,405);
      await v.checkpoint(s,true);
      await v.sync();
    });
    await page.reload();
    await page.click('#practice-button');
    const pick=(a,id='',scope='')=>page.locator(scope+' [data-action="'+a+'"]'+(id?'[data-id="'+id+'"]':'')).first().click();
    const phone=async()=>{
      const fit=await page.evaluate(()=>{
        const d=document.querySelector('#inspect-dialog'),x=d.querySelector('.dialog-close').getBoundingClientRect();
        return {scroll:d.scrollWidth-d.clientWidth,page:document.documentElement.scrollWidth-innerWidth,close:document.elementFromPoint(x.x+x.width/2,x.y+x.height/2)?.closest('button')?.dataset.action};
      });
      assert.ok(fit.page<=1&&fit.scroll<=1);
      assert.equal(fit.close,'close-dialog');
    };
    await pick('quest-board');
    const dialog=page.locator('#inspect-dialog'),claims=dialog.locator('[data-board-op=claim]:enabled');
    assert.equal(await claims.count(),3);
    assert.equal(await dialog.locator('[data-action=journey]').count(),1);
    for(const [width,height] of [[320,620],[844,390],[390,844]]){
      await page.setViewportSize({width,height});await phone();
    }
    await pick('board-all');
    await page.waitForSelector('.pt-saga-reader[data-page="0"]');
    assert.match(await dialog.locator('.pt-saga-payment').innerText(),/3 rewards collected/);
    await pick('story-later');
    assert.equal(await claims.count(),0);
    const result=await dialog.locator('.pt-q-receipts').innerText();
    assert.match(result,/3 rewards collected/);
    assert.match(result,/5 fruit/);
    assert.equal(await dialog.locator('[data-action=journey]').count(),1);
    await pick('board-tab','trail');await phone();
    await pick('board-tab','places');await phone();
    await dialog.locator('.pt-q-story [data-action=deep-pin]').first().click();
    await phone();
    await pick('board-tab','quests');
    await pick('adventure-track');
    await page.waitForSelector('[data-action=adventure-track][aria-pressed=true]');
    await pick('close-dialog');
    await pick('practice-view');
    await page.waitForSelector('.pt-journey');
    await pick('quest-board');
    await pick('lands','','#inspect-dialog');
    await page.waitForSelector('.land-atlas');
    await pick('lands-preview','emerald-jungle');
    await page.waitForSelector('.pt-board');
    assert.equal(await claims.count(),0);
    await pick('close-dialog');
    await page.reload();await page.click('#practice-button');await pick('quest-board');
    assert.equal(await claims.count(),0);
    assert.equal(await dialog.locator('[data-action=journey]').count(),1);
    assert.equal(await dialog.locator('[data-action=adventure-track]').getAttribute('aria-pressed'),'true');
    assert.deepEqual(errors,[]);
    console.log('Quest board, reserved choices, pin, claim all, and reload passed.');
  } finally {await browser.close();}
})().catch(error=>{console.error(error);process.exitCode=1});
