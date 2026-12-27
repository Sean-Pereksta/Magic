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
      const J=await import('/game/monkey-trails/journeys.mjs'),E=await import('/game/monkey-trails/local-events.mjs');
      s.world.totalDistance=310000;C.landProgress(s);
      for(const [id,kind] of [['emerald-jungle','r'],['frostpeak-mountains','p']]){
       J.recordJourney(s,id,J.JOURNEY*7+55);
       for(let i=0;i<6;i++)J.claimDestination(s,id,i,0);
       const row=s.meta.journeys[id];let n=0;
       for(;n<6;n++){row.played=n;if(E.startEvent(s,id).kind===kind)break}
       if(n===6)throw Error('event not available');
      }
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
    await page.locator('.pt-goal').first().click();
    await pick('stamp-book','','#inspect-dialog');
    assert.match(await dialog.innerText(),/12 \/ 78 collected/);
    await pick('close-dialog');
    await pick('quest-board');
    await pick('local-start','emerald-jungle');
    await pick('local-hint');
    await page.setViewportSize({width:320,height:620});
    await phone();
    for(let step=0;step<30&&await dialog.locator('.pt-sluice').count();step++){
      if(!await dialog.locator('.pt-sluice .hint').count())await pick('local-hint');
      await dialog.locator('.pt-sluice button.hint').click();
    }
    await dialog.locator('.pt-crafted').waitFor();
    await pick('trail-desk','events','#inspect-dialog');
    await pick('local-start','frostpeak-mountains');
    await phone();
    await page.setViewportSize({width:390,height:844});
    for(let step=0;step<6&&await dialog.locator('.pt-mosaic').count();step++){
      if(!await dialog.locator('.pt-mosaic .hint').count())await pick('local-hint');
      const pair=await dialog.locator('.pt-mosaic .hint').evaluateAll(nodes=>nodes.map(n=>n.dataset.id));
      assert.equal(pair.length,2);
      for(const id of pair)await dialog.locator('.pt-mosaic button[data-id="'+id+'"]').click();
    }
    await dialog.locator('.pt-crafted').waitFor();
    await pick('murals','','#inspect-dialog');
    await pick('murals','frostpeak-mountains','.pt-wall-gallery');
    await dialog.locator('.pt-restoration').waitFor();
    await pick('quest-board','','#inspect-dialog');
    await pick('close-dialog');
    await page.reload();
    await page.click('#practice-button');
    await page.locator('.pt-goal').first().click();
    await pick('stamp-book','','#inspect-dialog');
    await pick('murals','','#inspect-dialog');
    assert.equal(await dialog.locator('.pt-wall-gallery [data-action=murals]').count(),1);
    assert.match(await dialog.innerText(),/1 \/ 13 RESTORED/i);
    assert.deepEqual(errors,[]);
    console.log('Waterworks, mural restoration, hints, stamp collection, and gallery reload passed.');
  } finally {await browser.close();}
})().catch(error=>{console.error(error);process.exitCode=1});
