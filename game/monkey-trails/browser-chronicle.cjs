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
    const invite=page.locator('#orchard-invitation button');
    await invite.click();
    await page.waitForSelector('.pt-saga-reader[data-page="-1"]');
    assert.match(await page.locator('.pt-saga-reader').innerText(),/Postage due/);
    await page.keyboard.press('Escape');
    assert.ok(await invite.evaluate(b=>document.activeElement===b));
    assert.ok(await page.locator('#game').isHidden());
    await page.evaluate(async () => {
      const C = await import('./monkey-trails/core.mjs'),
        { Vault } = await import('./monkey-trails/storage.mjs');
      const v = new Vault(() => {}),
        s = await v.open('Trail Practice', 'practice-only-not-ranked', {
          mode: 'practice',
          create: true,
          species: 'capuchin',
        });

      const R=await import('./monkey-trails/regional-adventures.mjs');
      s.world.totalDistance=310000;
      C.landProgress(s);
      const a=R.normalizeAdventures(s);
      for(const [i,region] of R.REGION_ADVENTURES.entries()){
        const row=a.regions[region.id],count=i===0?3:i===2?0:7;
        row.claimed=region.steps.slice(0,count).map(t=>t.id);
        row.stepId=region.steps[count]?.id??null;
        row.current=region.steps[count]?.goal||0;
        if(count===3)row.seen=['capuchin'];
      }
      C.validate(s);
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
    const dialog=page.locator('#inspect-dialog');
    const scene=key=>dialog.locator('.pt-saga-reader[data-page="'+key+'"]');
    const volume=i=>dialog.locator('[data-volume="'+i+'"]');
    await pick('quest-board');
    await dialog.locator('[data-quest-key^="chapter:"]').click();
    await scene(3).waitFor();
    await phone();
    await dialog.locator('[data-action=story-decide][data-value="1"]').click();
    await dialog.locator('[data-action=story-confirm][data-value="1"]').waitFor();
    await pick('story-open','3');
    await dialog.locator('[data-action=story-decide][data-value="1"]').click();
    await dialog.locator('[data-action=story-confirm][data-value="1"]').click();
    assert.match(await dialog.locator('.pt-saga-answer').innerText(),/private reunions/);
    assert.equal(await dialog.locator('[data-action=story-decide]').count(),0);
    await pick('story-book');
    await volume(1).locator('summary').click();await pick('story-open','9');
    assert.match(await scene(9).innerText(),/hidden pocket/);
    for(const [width,height] of [[320,620],[844,390],[390,844]]){
      await page.setViewportSize({width,height});await phone();
    }
    await pick('story-later');
    await pick('story-quiet');
    assert.equal(await dialog.locator('[data-action=story-quiet]').getAttribute('aria-pressed'),'false');
    await page.waitForTimeout(300);
    await page.reload();await page.click('#practice-button');await pick('quest-board');
    await pick('story-book');await volume(0).locator('summary').click();
    assert.match(await volume(0).innerText(),/private reunions/);
    assert.equal(await dialog.locator('[data-action=story-quiet]').getAttribute('aria-pressed'),'false');
    await volume(2).locator('summary').click();await pick('story-tasks','crystal-caverns');
    await dialog.locator('[data-quest-key^="chapter:"]').click();
    await dialog.locator('.pt-q-receipts').waitFor();
    assert.equal(await dialog.locator('.pt-saga-reader').count(),0);
    await pick('story-book');await volume(2).locator('summary').click();
    await pick('story-open','14');await scene(14).waitFor();
    await page.keyboard.press('Escape');await dialog.locator('.pt-saga-library').waitFor();
    await page.keyboard.press('Escape');await dialog.locator('.pt-board').waitFor();
    await pick('close-dialog');
    await pick('tab','sanctuary');
    await page.locator('#view .pt-saga-link [data-action=story-book]').click();
    await dialog.locator('.pt-saga-library').waitFor();await phone();
    await pick('close-dialog');
    assert.deepEqual(errors,[]);
    console.log('Story popups, deliberate choices, later echoes, skip, quiet claims and persistent journal passed.');
  } finally {await browser.close();}
})().catch(error=>{console.error(error);process.exitCode=1});
