// Only the Realtime Database emulator may receive requests from these pages.
const fs = require('node:fs'),
  path = require('node:path'),
  assert = require('node:assert/strict');
const { chromium } = require('playwright-core');
const sdk = path.dirname(require.resolve('firebase/package.json'));
const endpoint = process.env.FIREBASE_DATABASE_EMULATOR_HOST;
assert.equal(endpoint, '127.0.0.1:19097');
function fixture(html) {
  return html
    .replace(
      /import \{ gamePlayer \}[\s\S]*?import \{\s*getDatabase,/,
      `
 import { initializeApp } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-app.js';
 import {connectDatabaseEmulator,getDatabase,`,
    )
    .replace(
      /const firebaseConfig = [\s\S]*?getDatabase\(app\);/,
      `
 const noop=()=>{},doc=noop,db=null,query=noop,collection=noop,where=noop,firestoreLimit=noop,
 onSnapshot=()=>noop,getDoc=async()=>({exists:()=>false}),setDoc=async()=>{},serverTimestamp=Date.now;
 const realtimeDb=getDatabase(initializeApp({projectId:'demo-gridbound',databaseURL:'https://demo-gridbound-default-rtdb.firebaseio.com'}));
 connectDatabaseEmulator(realtimeDb,'127.0.0.1',19097,{mockUserToken:{sub:location.search.slice(1),gridboundTest:true}});`,
    )
    .replace(
      /boot\(\);\s*\}\)\(\);/,
      () => `
 (async()=>{
 uid=username=location.search.slice(1);
 resize();input();queueSave=()=>{};saveProfileNow=async()=>{};await preloadGraphics();
 localPlayer=normalizeProfile(defaultProfile());
 currentRoomId='dungeon-1-crypt';currentDepth=1;
 map=generateDungeon(currentRoomId,currentDepth);Object.assign(localPlayer,map.spawn);
 await connectRoom(map);
 loading.style.display='none';revealAround(localPlayer.x,localPlayer.y,9);updateMovement(now());draw();
 window.testGame=fn=>eval('(async()=>{'+fn+'})()');
 })();
 })();`,
    );
}
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || 'C:/Program Files/Google/Chrome/Application/chrome.exe',
  });
  const errors = [];
  const server = require('node:http').createServer((req, res) => {
    res.setHeader('Content-Type', 'text/html');
    res.end(fs.readFileSync(path.join(__dirname, '../Gridbound_RPG_MMO.html')));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const host = '127.0.0.1:' + server.address().port;
  try {
    async function join(name) {
      const page = await browser.newPage();
      page.on('pageerror', (err) => {
        errors.push(String(err));
        console.log(err.stack);
      });
      page.on('console', (m) => {
        if (['error', 'warning'].includes(m.type())) console.log(name, m.text().slice(0, 300));
      });
      await page.route('**/*', (r) => {
        const u = new URL(r.request().url()),
          file = path.basename(u.pathname);
        if (u.host === endpoint || (u.host === host && r.request().isNavigationRequest()))
          return r.continue();
        if (['firebase-app.js', 'firebase-database.js'].includes(file))
          return r.fulfill({
            path: path.join(sdk, file),
            contentType: 'application/javascript',
            headers: { 'Access-Control-Allow-Origin': '*' },
          });
        if (u.host !== host || !/^gridbound[\w.-]+\.(js|html|webp)$/i.test(file))
          return r.fulfill({ body: '', contentType: 'application/javascript' });
        const f = path.join(__dirname, '..', file);
        if (file.endsWith('core.html'))
          return r.fulfill({ body: fixture(fs.readFileSync(f, 'utf8')), contentType: 'text/html' });
        return r.fulfill({ path: f });
      });
      await page.goto('http://' + host + '/game/Gridbound_RPG_MMO.html?' + name);
      await page.waitForFunction(() => !!window.testGame, null, { timeout: 8000 });
      return (code) => page.evaluate((fn) => window.testGame(fn), code);
    }
    const a = await join('a'),
      b = await join('b');
    const waitFor = async (fn) => {
      for (let i = 0; i < 80; i++) {
        if (await fn()) return;
        await new Promise((r) => setTimeout(r, 100));
      }
      throw Error('sync timed out');
    };
    await waitFor(() => a('return isController&&!!controllerLease&&onlinePlayers.length===2'));
    await waitFor(() => b('return onlinePlayers.length===2'));
    await b(`localPlayer.inventory.push({...getItem(localPlayer.equipment.armor),baseId:'windwalker_robe',id:'new-robe'});
      equipItem('new-robe'); draw();`);
    await waitFor(() =>
      a(
        `const p=activePresence('b');return p?.armorBaseId==='windwalker_robe'&&p.combat.stride===6&&!!gridArmorSprite(p.armorBaseId)`,
      ),
    );
    await a('draw()');
    console.log('Remote Windwalker appearance and six-tile movement synced.');
    await waitFor(() => b('return tacticalReady()'));
    const target = await b(
      `const [p]=tacticalMoves(true).values();await tacticalPick(p.x,p.y);return {x:p.x,y:p.y,ok:distance(localPlayer,p)===0}`,
    );
    console.log('Move', target);
    assert.ok(target.ok);
    await waitFor(() =>
      a('return onlinePlayers.some(p=>p.uid==="b"&&p.x===' + target.x + '&&p.y===' + target.y + ')'),
    );
    await a(`const v=[...tacticalMoves(true).values()].find(p=>p.cost===2&&(p.x===localPlayer.x||p.y===localPlayer.y));
 if(!v)throw Error('No free target cell');
 await rtdbSet(activeRoomEntityRef('enemies','training'),{...cleanEnemyForRealtime(roomState.enemies[0]),id:'training',x:v.x,y:v.y,spawnX:v.x,spawnY:v.y,type:'skeleton',hp:90,maxHp:90,moveReadyAt:now()+30000,attackReadyAt:now()+30000});
 `);
    await waitFor(() => a('return roomState.enemies.some(e=>e.id==="training")'));
    console.log(
      'Attack',
      await a(
        `const e=roomState.enemies.find(e=>e.id==='training');gridSelect('grid_line_fire');await tacticalPick(e.x,e.y);return lastAttackResult`,
      ),
    );
    await waitFor(() => b('return roomState.enemies.some(e=>e.id==="training"&&e.hp<90&&e.primer==="fire")'));
    assert.deepEqual(errors, []);
    console.log('Two Chrome clients synced movement and elemental damage.');
  } finally {
    server.close();
    await browser.close();
  }
})().catch((e) => {
  console.error(e.stack);
  process.exitCode = 1;
});
