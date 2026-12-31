// Offline test of the shipped loader and gameplay. Install playwright-core and set CHROME_PATH.
const fs = require('node:fs'),
  path = require('node:path'),
  assert = require('node:assert/strict');
const { chromium } = require('playwright-core');
async function smoke() {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || 'C:/Program Files/Google/Chrome/Application/chrome.exe',
    headless: true,
  });
  try {
    const page = await browser.newPage({ viewport: { width: 1220, height: 780 }, hasTouch: true }),
      errors = [];
    page.on('pageerror', (e) => {
      console.error(e.stack);
      errors.push(String(e));
    });
    page.on('console', (m) => {
      if (m.type() === 'error' || m.type() === 'warning') console.log(m.text().slice(0, 400));
    });
    await page.route('**/*', (r) => {
      const url = new URL(r.request().url()),
        file = path.basename(url.pathname);
      if (url.hostname === 'local.test' && /^gridbound-[a-z]+\.webp$/.test(file))
        return r.fulfill({ path: path.join(__dirname, file) });
      if (url.hostname !== 'local.test' || !/^gridbound[\w.-]+\.(js|html)$/i.test(file))
        return r.fulfill({ body: '', contentType: 'application/javascript' });
      let body = fs.readFileSync(path.join(__dirname, file), 'utf8');
      if (file.endsWith('core.html')) {
        body = body
          .replace(/import \{ gamePlayer \}[\s\S]*?firebase-database.js";/, '')
          .replace(/const app = initializeApp[\s\S]*?getDatabase\(app\);/, '')
          .replace(
            /boot\(\);\s*\}\)\(\);/,
            () => `
    (async()=>{
    await preloadGraphics();
    uid='test';username='Scout';roomSessionId='offline';
    localPlayer=normalizeProfile(defaultProfile());
    currentRoomId=ARENA_HUB_ROOM_ID;map=generateTown(currentRoomId,0);
    Object.assign(localPlayer,map.spawn);resize();input();loading.style.display='none';
    queueSave=()=>{};saveProfileNow=async()=>{};setPresence=async()=>true;
    window.runTest=async fn=>eval('(async()=>{'+fn+'})()');
    window.paint=()=>{updateMovement(now());updateHUD();updateActionDock(now());draw()};
    aliveResetWorld();centerCamera(true);revealAround(localPlayer.x,localPlayer.y,10);paint();drawDungeonMap(minimapCanvas);
    window.ready=true;
    })();
    })();`,
          );
      }
      return r.fulfill({ contentType: file.endsWith('html') ? 'text/html' : 'application/javascript', body });
    });
    await page.goto('http://local.test/game/Gridbound_RPG_MMO.html');
    await page.waitForFunction(() => window.ready, null, { timeout: 4500 });
    const run = (code) => page.evaluate((code) => runTest(code), code);
    const shot = async (name) => {
      if (process.env.SHOTS) await page.screenshot({ path: path.join(process.env.SHOTS, name + '.png') });
    };
    await shot('town');
    await page.click('[data-mode=wardrobe]');
    assert.equal(await run('return Object.keys(ARMORS).length'), 22);
    assert.equal(await run('return Object.keys(ARMORS).every(id=>gridArmorSprite(id)?.height>120)'), true);
    assert.equal(await page.locator('#suitRack [data-suit]').count(), 22);
    await shot('wardrobe');
    await page.keyboard.press('Escape');
    await page.click('[data-mode=mastery]');
    await shot('mastery');
    await page.keyboard.press('Escape');
    // A stray press must not sell a character's inventory.
    await run(`const weapon=getItem(localPlayer.equipment.weapon);
      for(const id of ['for-sale','keep'])localPlayer.inventory.push({...weapon,id,rarity:'Common',favorite:id==='keep',locked:false});
      inventoryView.quickSellRarity='Rare'`);
    await page.click('[data-mode=bag]');
    const sale = page.locator('[data-bulk-sell="weapon"]');
    await sale.tap({ timeout: 2500 });
    assert.ok(await run("return !!getItem('for-sale')"));
    await sale.click({ delay: 1280, timeout: 3500 });
    assert.deepEqual(
      await run(
        "return [!!getItem('for-sale'),!!getItem('keep'),!!equippedWeapon(),!!getItem('starter-patrol')]",
      ),
      [false, true, true, true],
    );
    await page.keyboard.press('Escape');
    await run(`currentRoomId='dungeon-1-crypt';roomSessionId='dungeon';currentDepth=1;map=generateDungeon(currentRoomId,1);
 Object.assign(localPlayer,map.spawn);aliveResetWorld();centerCamera(true);revealAround(localPlayer.x,localPlayer.y,10);isController=true;controllerLease='test';
 const x=localPlayer.x,y=localPlayer.y;
 for(let dx=-4;dx<=4;dx++)for(let dy=-4;dy<=4;dy++)if(inBounds(x+dx,y+dy))map.tiles[y+dy][x+dx]=0;
 roomState.enemies=[{id:'bone',type:'skeleton',x:x+2,y,hp:55,maxHp:55,armorBonus:0,effects:{},effectSources:{}},{id:'bone2',type:'skeleton',x:x+3,y,hp:55,maxHp:55,armorBonus:0,effects:{},effectSources:{}}];
 roomState.telegraphs=[{id:'red',enemyId:'bone',source:'Cleave',damage:7,createdAtMs:now(),resolveAtMs:now()+6000,tiles:[{x:x+1,y},{x,y}]}];
 markEntityIndexesDirty();paint();drawDungeonMap(minimapCanvas);`);
    const screen = async (dx, dy, z = 0) => {
      const { x, y } = await run(`return worldToScreen(localPlayer.x+${dx},localPlayer.y+${dy},${z})`);
      return [Math.round(x), Math.round(y)];
    };
    assert.equal(await page.locator('#confirmTargetBtn,[data-commit]').count(), 0);
    assert.ok(await run('return gridState.preview.tiles.length>8 && !gridState.mode'));
    const ground = await screen(0, 2);
    await page.mouse.move(...ground);
    assert.ok(await run('paint();return gridState.preview.valid'));
    await shot('moves');
    const before = await run('return localPlayer.y');
    await page.touchscreen.tap(...ground);
    assert.equal(await run('return localPlayer.y'), before + 2);
    await run('paint()');
    // One replaceable action while recovering. Aim at the actual painted body.
    await page.mouse.click(...(await screen(2, -2, 24)));
    assert.deepEqual(await run('return [gridState.queued?.id,gridState.queued?.enemyId]'), [
      'attack',
      'bone',
    ]);
    await page.touchscreen.tap(...(await screen(1, -2)));
    assert.equal(await run('paint();return gridState.queued?.id'), 'move');
    await page.click('[data-clear]');
    assert.equal(await run('return gridState.queued'), null);
    await page.click('[data-mode=grid_line_fire]');
    await page.mouse.move(...(await screen(2, -2)));
    await run('paint()');
    await shot('line');
    await run(
      `gridClear();gridState.until=0;localPlayer.y-=2;gridState.journey=null;markEntityIndexesDirty();centerCamera(true);paint()`,
    );
    await page.tap('[data-mode=grid_line_fire]');
    await page.touchscreen.tap(...(await screen(0, 2)));
    assert.deepEqual(await run('return [gridState.mode,gridState.until,localPlayer.y]'), [
      'grid_line_fire',
      0,
      before,
    ]);
    await page.mouse.move(...(await screen(2, 0)));
    await run('paint()');
    assert.equal(await run('return gridState.preview.tiles.filter(v=>v.hit).length>=3'), true);
    assert.equal(
      await run('return gridTargets(SKILLS.grid_line_fire,gridState.point,publicCombatData()).length'),
      2,
    );
    await shot('lance');
    const checks = await run(`
 const c=publicCombatData(),e=roomState.enemies[0],t=now();
 const hit=tacticalMatch(e,SKILLS.attack,c,t);
 const primer=tacticalMatch(e,SKILLS.grid_line_fire,c,t);applyGridReaction(e,primer,t,uid);
 const second=tacticalMatch(e,SKILLS.grid_area_poison,c,t+12000);
 const third=tacticalMatch(e,SKILLS.grid_area_poison,c,t+16000);
 const options=gridFlood({x:0,y:0},2,(x,y)=>!(x===1&&y===0),(x,y)=>x===0&&y===1?2:1,()=>false);
 return [hit.factor,second.reaction,third.reaction,options.has('1,1'),options.get('0,1').cost,tacticalRecovery(SKILLS.attack,c),c.stride];
 `);
    console.log(checks);
    assert.deepEqual(checks.slice(0, 5), [0.5, 'Combustion', '', false, 2]);
    await page.setViewportSize({ width: 390, height: 844 });
    // The fixture does not run the game loop. Let scheduled resize handlers finish before painting.
    await page.evaluate(
      () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(() => done()))),
    );
    await run('resize();paint()');
    await shot('mobile');
    // Drive actual controller code with retryable in-memory transactions. Do not contact Firebase.
    await run(`
 const state=new Map(),realtimeDb=null,rtdbChild=(parent,key)=>parent+'/'+key,rtdbRef=(_,key)=>key;
 const rtdbGet=async ref=>({val:()=>structuredClone(state.get(ref))??null});
 const rtdbSet=async(ref,data)=>state.set(ref,data);
 const rtdbUpdate=async(ref,data)=>state.set(ref,{...state.get(ref),...data});
 const rtdbServerTimestamp=()=>now();
 const runRtdbTransaction=async(ref,fn)=>{
  const data=fn(structuredClone(state.get(ref))??null);
  if(data!==undefined)state.set(ref,data);
  return {committed:data!==undefined,snapshot:await rtdbGet(ref)};
 };
 Object.assign(window,{realtimeDb,rtdbChild,rtdbRef,rtdbGet,rtdbSet,rtdbUpdate,rtdbServerTimestamp,runRtdbTransaction});
 refreshControllerLease=async()=>true;
 roomRef=activeRoomRef();roomMetaRef=activeRoomChild('meta');telegraphsCol=activeRoomChild('telegraphs');
 state.set(roomMetaRef,{roomId:currentRoomId});
 state.set(activeRoomEntityRef('players',uid),localPresenceView(null,true));
 for(const e of roomState.enemies)state.set(activeRoomEntityRef('enemies',e.id),structuredClone(e));
 window.attacks=[];
 submitAttackCommand=async payload=>{
   const result=await executeAuthoritativeAttack(payload);
   window.attacks.push({cmd:payload,result});return result;
 };
 `);
    await page.touchscreen.tap(...(await screen(2, 0)));
    await page.waitForFunction(() => window.attacks.length > 0, null, { timeout: 2500 });
    const combat = await run(`
 const [{cmd,result}]=window.attacks;
 if(!result?.success)throw Error(JSON.stringify(result));
 const hp=roomState.enemies.map(e=>e.hp);
 await executeAuthoritativeAttack(cmd);
 const replay=roomState.enemies.map(e=>e.hp);
 const rejected=await executeAuthoritativeAttack({...cmd,skillId:'grid_quick',attackId:'second',manaSpent:0});
 return [result.hitTargets.length,hp,replay,rejected.reason,gridState.until>now()];
 `);
    assert.equal(combat[0], 2);
    assert.deepEqual(combat[1], combat[2]);
    assert.equal(combat[3], 'cooldown');
    assert.equal(combat[4], true);
    assert.equal(await run('return gridState.mode'), '');
    await run(`gridState.until=0;paint()`);
    await page.mouse.click(...(await screen(2, 0, 24)));
    assert.deepEqual(await run('return window.attacks.map(a=>[a.cmd.skillId,a.cmd.targetId])'), [
      ['grid_line_fire', 'bone'],
      ['attack', 'bone'],
    ]);
    await run('gridState.until=0;localPlayer.skillCooldowns.attack=0;paint()');
    await page.tap('[data-mode=guard]');
    assert.ok(await run('return gridState.guard>now() && gridState.until>now()'));
    await page.touchscreen.tap(...(await screen(2, 0)));
    assert.equal(await run('return gridState.queued?.enemyId'), 'bone');
    await run(`roomState.enemies[0].id='new-occupant';markEntityIndexesDirty();gridState.until=0;paint()`);
    assert.deepEqual(await run('return [gridState.queued,gridState.mode,window.attacks.length]'), [
      null,
      '',
      2,
    ]);
    const drag = await screen(0, 2);
    await page.mouse.move(...drag);
    await page.mouse.down();
    await page.mouse.move(drag[0] + 50, drag[1], { steps: 5 });
    await page.mouse.up();
    assert.deepEqual(await run('return [gridState.until,localPlayer.y,window.attacks.length]'), [
      0,
      before,
      2,
    ]);
    // Ground patterns aim at the actual tile, even behind a tall sprite.
    await run(`centerCamera(true);gridClear();paint()`);
    await page.tap('[data-mode=grid_area_fire]');
    await page.touchscreen.tap(...(await screen(1, -1)));
    assert.deepEqual(
      await run(`const a=window.attacks.at(-1).cmd;
      return [a.skillId,a.castX-localPlayer.x,a.castY-localPlayer.y,gridState.mode]`),
      ['grid_area_fire', 1, -1, ''],
    );
    // The same blue tile queues a move when there is no active spell.
    await page.touchscreen.tap(...(await screen(0, 2)));
    assert.equal(await run('return gridState.queued?.id'), 'move');
    assert.deepEqual(
      await run(`gridState.until=0;await updateMovement(now());
       return [localPlayer.y,gridState.queued]`),
      [before + 2, null],
    );
    assert.deepEqual(
      await run(`
      map.isArena=true;
      roomState.eventState={participants:{[arenaKey()]:{uid,team:'blue'}}};
      const e=roomState.enemies[0];
      Object.assign(e,{arenaAvatar:true,arenaPlayerUid:'other',arenaTeam:'blue'});
      const friendly=gridHostileAt(e);
      e.arenaTeam='red';
      const hostile=gridHostileAt(e);
      e.arenaPlayerUid=uid;
      return [!!friendly,!!hostile,!!gridHostileAt(e)]`),
      [false, true, false],
    );
    assert.deepEqual(errors, []);
    console.log('Gridbound smoke passed');
  } finally {
    await browser.close();
  }
}
smoke().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
