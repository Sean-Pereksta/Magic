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
    const click=s=>page.locator(s).first().click();
    const action=a=>click('[data-social-action="'+a+'"]');
    const hall=a=>click('[data-hall="'+a+'"]');
    const move=(mode,id)=>click('[data-social-action="'+mode+'-move"][data-id="'+id+'"]');
    await click('#practice-button');
    await click('[data-action=tab][data-id=social]');
    await click('[data-hall=crew][data-index="1"]');
    await hall('prev');
    assert.match(await page.locator('.pt-hall-card').first().innerText(),/25 \/ 25/);
    for(let i=0;i<3;i++)await hall('next');
    await hall('raid');
    await page.setViewportSize({width:320,height:620});
    const overlap=await page.evaluate(()=>{
      const top=document.querySelector('.social-raid-arena').getBoundingClientRect().bottom;
      const buttons=Array.from(document.querySelectorAll('[data-social-action=raid-move]'),b=>b.getBoundingClientRect());
      return {gap:buttons[0].top-top,touch:buttons.every(b=>b.height>=44),overflow:document.documentElement.scrollWidth-innerWidth};
    });
    assert.ok(overlap.touch&&overlap.gap>=0&&overlap.gap<12&&overlap.overflow<=1);
    await move('raid','KingTide');
    await click('[data-action=practice-pair-move][data-id=guardBreak]');
    assert.match(await page.locator('.pt-pair-tip').innerText(),/Echo hit/);
    assert.ok(await page.locator('.pt-pair-go').evaluate(button=>button.getBoundingClientRect().bottom<=innerHeight));
    await page.keyboard.press('Escape');
    await page.waitForSelector('[data-raid-remaining="10"]');
    await page.setViewportSize({width:390,height:844});
    for(let i=0;i<10;i++){
      await move('raid',i===0?'KingTide':'strike');
      if(i===0)await click('[data-action=practice-pair-move][data-id=guardBreak]');
      await click('[data-action=practice-pair-send]');
      await page.waitForSelector('[data-raid-remaining="'+(9-i)+'"]');
    }
    assert.equal(await page.locator('[data-social-action=submit-raid]').count(),0);
    assert.match(await page.locator('.pt-hall-results').innerText(),/practice damage/);
    await action('return');
    assert.match(await page.locator('.pt-hall-card').first().innerText(),/Best this session/);
    await hall('duel');
    await move('duel','KingTide');
    await click('[data-action=practice-pair-send]');
    await page.waitForFunction(()=>document.querySelector('.social-battle .social-tag')?.textContent==='Turn 3');
    await action('surrender');
    await hall('again');
    await move('duel','strike');
    await click('[data-action=practice-pair-send]');
    await action('surrender');
    await hall('again');
    await page.waitForTimeout(930);
    assert.equal(await page.locator('.social-battle .social-tag').innerText(),'Turn 1');
    await action('surrender');
    await action('return');
    await click('[data-action=tab][data-id=team]');
    assert.equal(await page.locator('.pt-hall').count(),0);
    assert.deepEqual(errors,[]);
    console.log('Guardian rotation, paired preview, practice score and independent mirror rounds passed.');
  } finally {await browser.close();}
})().catch(error=>{console.error(error);process.exitCode=1});
