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
    const page = await browser.newPage({ viewport: { width: 1220, height: 780 } }),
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
    await run(`currentRoomId='dungeon-1-crypt';roomSessionId='dungeon';currentDepth=1;map=generateDungeon(currentRoomId,1);
 Object.assign(localPlayer,map.spawn);aliveResetWorld();centerCamera(true);revealAround(localPlayer.x,localPlayer.y,10);isController=true;controllerLease='test';
 const x=localPlayer.x,y=localPlayer.y;
 for(let dx=-4;dx<=4;dx++)for(let dy=-4;dy<=4;dy++)if(inBounds(x+dx,y+dy))map.tiles[y+dy][x+dx]=0;
 roomState.enemies=[{id:'bone',type:'skeleton',x:x+2,y,hp:55,maxHp:55,armorBonus:0,effects:{},effectSources:{}},{id:'bone2',type:'skeleton',x:x+3,y,hp:55,maxHp:55,armorBonus:0,effects:{},effectSources:{}}];
 roomState.telegraphs=[{id:'red',enemyId:'bone',source:'Cleave',damage:7,createdAtMs:now(),resolveAtMs:now()+6000,tiles:[{x:x+1,y},{x,y}]}];
 markEntityIndexesDirty();paint();drawDungeonMap(minimapCanvas);`);
    await page.click('[data-mode=move]');
    const point = await run(
      `tacticalPick(localPlayer.x,localPlayer.y+2);paint();return gridState.preview.valid`,
    );
    assert.equal(point, true);
    await shot('moves');
    const before = await run('return localPlayer.y');
    await page.click('[data-commit]');
    assert.equal(await run('return localPlayer.y'), before + 2);
    await run(`paint();gridSelect('grid_line_fire');tacticalPick(localPlayer.x+2,localPlayer.y-2);paint()`);
    await shot('line');
    await run(`gridClear();gridState.until=0;localPlayer.y-=2;gridState.journey=null;markEntityIndexesDirty();centerCamera(true);
 gridSelect('grid_line_fire');tacticalPick(localPlayer.x+2,localPlayer.y);paint();`);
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
    await run('resize();paint()');
    await shot('mobile');
    // Drive actual controller code with retryable in-memory transactions. Do not contact Firebase.
    const combat = await run(`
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
 let cmd,result;
 submitAttackCommand=async payload=>{
   cmd=payload;result=await executeAuthoritativeAttack(payload);return result;
 };
 await gridCommit('grid_line_fire',{x:localPlayer.x+2,y:localPlayer.y});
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
