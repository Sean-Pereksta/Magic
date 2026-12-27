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
      s.world.totalDistance = 310000;
      C.landProgress(s);
      C.selectLand(s, 'bellreef-atolls');
      for (const id of ['nacreon','vitreus','bridgeback','orrakai','macaque','langur']) {
        const p = structuredClone(s.run.monkey);
        Object.assign(p, {
          id,
          species: id,
          types: C.SPECIES[id].types,
          loadout: ['strike', ...(C.SPECIES[id].signature?[C.SPECIES[id].signature]:[]), 'brace', 'breathe'],
        });
        p.hp = C.stats(p).hp;
        p.energy = C.stats(p).maxEnergy;
        s.collection[id] = p;
      }
      C.setParty(s, ['nacreon','bridgeback','orrakai']);
      // Use the same opponent each time. A knockout on the lead hit ends
      // the round before a rider can brace.
      s.rng = 765;
      s.run.nextEncounter = 1;
      await v.checkpoint(s, true);
      await v.sync();
    });
    await page.click('#practice-button');
    const click=(a,id='')=>page.locator('[data-action="'+a+'"]'+(id?'[data-id="'+id+'"]':'')).first().click();
    const pick=(key,id)=>page.click('[data-action=pair-select][data-field='+key+'][data-id="'+id+'"]');
    const visible=async(query)=>page.locator(query).first().isVisible();
    const fit=async()=>{
      const size=await page.evaluate(()=>{
        const d=document.querySelector('dialog[open]');
        return [document.documentElement.scrollWidth-innerWidth,d?d.scrollWidth-d.clientWidth:0];
      });
      assert.ok(size.every(x=>x<=1),'Horizontal overflow '+size);
    };
    await click('tab','team');await click('deep-pairs');await fit();
    const room=page.locator('.pt-pair-room');
    await pick('mode','demo');await pick('host','bridgeback');await pick('stage','3');
    assert.equal(await room.locator('.pt-carrier .monkey-art').getAttribute('data-stage'),'3');
    await pick('pose','walk');await page.waitForSelector('.pt-carrier .monkey-art[data-poses~="stride"]');
    await pick('pose','battle');await page.waitForSelector('.pt-passenger .monkey-art[data-poses~="cast"]');
    assert.equal(await visible('[data-action=deep-attach]'),false);
    await page.fill('[data-pair-search]','nonexistent');assert.match(await room.innerText(),/No matches/);
    await page.fill('[data-pair-search]','vitreus');await pick('rider','vitreus');
    assert.equal(await room.locator('[data-ride-id]').getAttribute('data-ride-id'),'vitreus');
    await page.fill('[data-pair-search]','');
    await page.selectOption('[data-pair-filter=filter]','water');
    await page.selectOption('[data-pair-filter=sort]','hp');
    assert.ok(await room.locator('[data-field=rider]').count()>0);
    await page.selectOption('[data-pair-filter=filter]','all');
    await pick('page','1');assert.match(await room.innerText(),/7–12 of 123/);
    for(const [width,height] of [[320,620],[844,390],[390,844]]){
      await page.setViewportSize({width,height});await fit();
    }
    await pick('mode','owned');await pick('host','nacreon');
    await pick('rider','macaque');await click('deep-attach');
    await page.waitForSelector('.team-slot .pt-duo[data-ride-id=macaque]');
    await click('deep-pairs');await pick('host','bridgeback');await pick('rider','macaque');
    assert.match(await room.innerText(),/will leave Nacreon/);
    await click('deep-attach');await page.waitForSelector('.team-slot [data-ride-host=bridgeback][data-ride-id=macaque]');
    assert.equal(await page.locator('.team-slot .pt-duo').count(),1);
    await click('deep-pairs');await pick('host','bridgeback');await click('pair-remove');
    assert.equal(await page.locator('.team-slot .pt-duo').count(),0);
    await click('deep-pairs');await pick('host','nacreon');await pick('rider','langur');await click('deep-attach');
    await click('tab','walk');await page.waitForSelector('.land-traveler .pt-duo[data-ride-id=langur]');
    await fit();await click('practice-view');
    await page.waitForSelector('.pt-ground [data-ride-id=langur]');await fit();await click('practice-view');
    await click('map-step','E');
    await page.locator('[data-action="encounter-begin"],[data-action="pending-begin"],[data-action="encounter-start"]').first().click();
    await click('ready');
    await page.waitForSelector('.pt-battler .pt-passenger [data-poses~="ride"]');
    await click('move','KingTide');await fit();
    assert.match(await page.locator('.pt-pair-abilities').innerText(),/Echo hit/);
    await click('pair-move','brace');assert.equal(await page.inputValue('#rider-move'),'brace');
    await page.setViewportSize({width:320,height:620});await fit();
    // The guard pose is shorter than a polling interval on a slow machine.
    // Observe the actual visible fighter from before the tap until its cue.
    await page.evaluate(()=>{
      window.pairCueSeen=false;
      const observer=new MutationObserver(entries=>{
        for(const {target} of entries){
          if(target.dataset.riderCue!=='guard')continue;
          const passenger=target.querySelector('.pt-passenger');
          if(passenger?.getBoundingClientRect().width>0&&getComputedStyle(target).visibility==='visible'){
            window.pairCueSeen=true;
            observer.disconnect();
          }
        }
      });
      observer.observe(document.querySelector('#view'),{subtree:true,attributes:true,attributeFilter:['data-rider-cue']});
    });
    await click('deep-turn');
    await page.waitForFunction(()=>window.pairCueSeen);
    await fit();
    assert.deepEqual(errors,[]);
    console.log('Sidekick preview, live swap, transfer, walk, and paired action passed on mobile.');
  } finally { await browser.close(); }
})().catch(e=>{console.error(e);process.exitCode=1});
