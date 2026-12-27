// Uses optional local test tooling; adds no game runtime dependency.
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const assert = require('node:assert/strict');
const {chromium} = require(process.env.PLAYWRIGHT_PATH || 'playwright');
const root = process.env.RUNNER_TEST_ROOT || path.resolve(__dirname, '../..');
const output = process.env.RUNNER_CAPTURE_DIR;
const server = http.createServer((req, res) => {
  const file = path.resolve(root, '.' + decodeURIComponent(req.url.split('?')[0]));
  if (!file.startsWith(root + path.sep)) {res.writeHead(403).end(); return;}
  fs.readFile(file, (error, data) => {
    if (error) {res.writeHead(404).end(); return;}
    res.setHeader('Content-Type', file.endsWith('.html') ? 'text/html' : file.endsWith('.js') ? 'text/javascript' : file.endsWith('.css') ? 'text/css' : file.endsWith('.json') ? 'application/json' : 'application/octet-stream');
    res.end(data);
  });
});

(async () => {
  if (output) fs.mkdirSync(output, {recursive: true});
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const browser = await chromium.launch({headless: true, ...(process.env.CHROME_PATH ? {executablePath: process.env.CHROME_PATH} : {}), args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader']});
  const errors = [], results = [];
  try {
    for (const mobile of [false, true]) {
      const context = await browser.newContext(mobile ? {viewport: {width: 430, height: 860}, isMobile: true, hasTouch: true, deviceScaleFactor: 1} : {viewport: {width: 1280, height: 800}});
      const page = await context.newPage();
      page.on('pageerror', error => errors.push(error.message));
      page.on('console', message=>{if(message.text().includes('Shader Error')) errors.push(message.text());});
      await page.route('https://**/*', route => {
        if (route.request().url().includes('three@0.160.0')) return route.fulfill({path: process.env.THREE_SOURCE, contentType: 'text/javascript'});
        if (route.request().url().startsWith('https://pub-b0a47452b499401bb0642836b2fe3501.r2.dev/')) {
          if (!process.env.RUNNER_ASSET_ROOT) return route.continue();
          const pathname=new URL(route.request().url()).pathname;
          const asset=path.resolve(process.env.RUNNER_ASSET_ROOT,'.'+pathname);
          if (!asset.startsWith(path.resolve(process.env.RUNNER_ASSET_ROOT)+path.sep)) return route.abort();
          return route.fulfill({path:asset,contentType:'model/gltf-binary',headers:{'Access-Control-Allow-Origin':'*'}});
        }
        return route.abort();
      });
      await page.goto(`http://127.0.0.1:${server.address().port}/game/chrisrunner.html`, {waitUntil: 'load'});
      await page.waitForFunction(()=>window.RunnerGraphics?.ready && document.getElementById('runnerLoadOverlay').hidden,{timeout:90000});
      // The shared runner asset must keep its hair for other characters.
      await page.emulateMedia({reducedMotion:'reduce'});
      const looks = await page.evaluate(() => {
        function inspect(key) {
          selectCharacter(key);
          renderCharacterPreview();
          let hair = 0;
          characterPreviewModel.traverseVisible(mesh=>{if(mesh.material?.name==='hair') hair++;});
          return {hair,width:characterPreviewModel.scale.x,depth:characterPreviewModel.scale.z};
        }
        const original=inspect('dawit'), bald=inspect('severing');
        return {original,bald};
      });
      assert.ok(looks.original.hair>0 && looks.bald.hair===0);
      assert.ok(looks.bald.width>1 && looks.bald.depth>1);
      if(output && !mobile) await page.locator('#characterPreviewWrap').screenshot({path:path.join(output,'Severing-portrait.png')});
      await page.evaluate(()=>selectCharacter('chris'));
      await page.emulateMedia({reducedMotion:'no-preference'});
      await page.evaluate(() => {startGame(2); gameStarted = false;});
      assert.equal(await page.evaluate(() => players.length), 2);
      for (const realm of process.env.RUNNER_TEST_REALMS ? process.env.RUNNER_TEST_REALMS.split(',') : process.env.RUNNER_TEST_ROOT ? ['forest', 'dream'] : ['forest', 'city', 'rooftops', 'construction', 'industrial', 'tunnel', 'ruins', 'snow', 'desert', 'dream', 'carnival', 'volcanic', 'crystal', 'neon', 'harbor', 'clockwork','aurora','reef','solar','sakura']) {
        const metrics = await page.evaluate(realm => {
          for (const objects of [enemies, dogs, spiritDogs, policeOfficers, desertStalkers]) for (const actor of objects) disposeRunnerObject(actor.rig);
          for (const c of worldChunks) disposeRunnerObject(c);
          worldChunks = []; walls = []; pickups = []; grassPatches = []; enemies = []; dogs = []; spiritDogs = []; policeOfficers = []; desertStalkers = []; dreamHazards = []; fallingStars = [];
          if (typeof resetRunnerEvolution === 'function') resetRunnerEvolution(271);
          setReplaySeed(271);
          const route = typeof runnerRealmForIndex === 'function' ? Array.from({length:20}, (_, i) => runnerRealmForIndex(i)) : ['forest', 'city', 'rooftops', 'construction', 'industrial', 'tunnel', 'ruins', 'snow', 'desert', 'dream'];
          const start = route.indexOf(realm) * CHUNK_LENGTH * 6;
          distance = start+26; player.rig.position.set(0, 0, distance); players[1].rig.position.set(2.6, 0, distance);
          for (let i = 0; i < 9; i++) generateChunk(start + i * CHUNK_LENGTH);
          if (realm === 'dream') {const dog = createSpiritDog(-3, start + 12); dog.heading = Math.PI; dog.rig.rotation.y = Math.PI; spiritDogs.push(dog);}
          if (typeof updateRunnerWorld === 'function') updateRunnerWorld(.016);
          for (const actor of enemies) animateRunner(actor, .016, false, true);
          if (typeof runnerFinishes!=='undefined' && !runnerFinishes.size) throw Error("Missing surface textures");
          snapCameraToPlayers(); updateEnvironmentSky(2); updateHUD();
          renderer.render(scene, camera);
          const timings = [];
          for (let i = 0; i < 3; i++) {const t = performance.now(); renderer.render(scene, camera); timings.push(performance.now() - t);}
          timings.sort((a, b) => a - b);
          return {realm, draws: renderer.info.render.calls, triangles: renderer.info.render.triangles, geometries: renderer.info.memory.geometries, medianSubmitMs: timings[1]};
        }, realm);
        results.push({mobile, ...metrics});
        console.log(JSON.stringify({mobile,realm:metrics.realm,draws:metrics.draws,triangles:metrics.triangles}));
        if (output) await page.screenshot({path: path.join(output, `${mobile ? 'mobile' : 'desktop'}-${realm}.png`)});
      }
      if (output && !mobile && !process.env.RUNNER_TEST_ROOT) {
        for (const shot of ['enemy-lineup', 'spirit-outline']) {
          await page.evaluate(shot => {
            const stage = new THREE.Scene(); stage.background = new THREE.Color(0x211635); stage.fog = new THREE.Fog(0x211635, 20, 80);
            stage.add(new THREE.HemisphereLight(0xd8edff, 0x3e294e, 2.3));
            const light = new THREE.DirectionalLight(0xffffff, 2.4); light.position.set(-5, 12, 8); stage.add(light);
            const ground = new THREE.Mesh(new THREE.PlaneGeometry(80, 80), new THREE.MeshStandardMaterial({color: 0x332745, roughness: .9})); ground.rotation.x = -Math.PI / 2; ground.position.y = -.05; stage.add(ground);
            const view = new THREE.PerspectiveCamera(38, 1280 / 800, .1, 100);
            if (shot === 'enemy-lineup') {
              view.position.set(0, 9, 31); view.lookAt(0, 2.3, 0);
              ['chaser', 'fast', 'heavy', 'ambusher', 'blocker', 'jumper', 'ranged', 'elite'].forEach((role, i) => {
                const made = buildRunnerEnemyModel(role, i % 6); stage.add(made.rig);
                const actor = {...made, role, activated: role !== 'ambusher', animTime: i * .6, torchCooldown: .4};
                animateRunner(actor, 1/60, true, false);
                for (let f = 0; f < 20; f++) {actor.rig.position.z += (role === 'heavy' ? 8 : 15) / 60; animateRunner(actor, 1/60, true, false);}
                actor.rig.position.x = (i - 3.5) * 3.7; actor.rig.position.z = 0;
              });
            } else {
              view.position.set(0, 4.5, 13); view.lookAt(0, 1, 0);
              const visible = createSpiritDog(-2, 0); visible.rig.rotation.y = .5; stage.add(visible.rig);
              const hidden = createSpiritDog(3, -4); stage.add(hidden.rig);
              const wall = new THREE.Mesh(new THREE.BoxGeometry(4, 4, 1), new THREE.MeshStandardMaterial({color: 0x77558d})); wall.position.set(3, 2, -1); stage.add(wall);
            }
            for (const id of ['hud','twoPlayerScoreboard','roundToast','mobileControls']) document.getElementById(id).style.visibility = 'hidden';
            window.runnerCaptureRender = renderer.render.bind(renderer);
            renderer.render = () => window.runnerCaptureRender(stage, view);
            renderer.render(); window.runnerCaptureStage = stage;
          }, shot);
          await page.screenshot({path: path.join(output, shot + '.png')});
          await page.evaluate(() => {renderer.render = window.runnerCaptureRender; disposeRunnerObject(window.runnerCaptureStage); for (const id of ['hud','twoPlayerScoreboard','roundToast','mobileControls']) document.getElementById(id).style.visibility = '';});
        }
      }
      for (const key of ['tyler','justin','severing']) {
        const result=await page.evaluate(key=>{
          selectedCharacterKey=key;startGame(1);gameStarted=false;
          player.rig.position.z=24; distance=24;
          if(key==='tyler') enemies.push(createEnemy(0,27));
          const ok=useRunnerAbility(player,player,new THREE.Vector3(0,0,1));
          if(key==='justin') for(let f=0;f<40;f++) updatePlayerActor(player,1/60,{});
          updateTempEffects(.32);
          for(let i=0;i<12;i++) {frameCount++; updateRunnerWorld(.016);}
          updateEnvironmentSky(2);
          snapCameraToPlayers();updateHUD();renderer.render(scene,camera);
          return {ok,cooldown:player.abilityCooldown,ride:!!player.parts.scooter?.visible};
        },key);
        assert.ok(result.ok && result.cooldown>0);
        if(key==='justin') assert.ok(result.ride);
        if(mobile){
          const state=await page.locator('#mobileSprint').evaluate(btn=>({
            cooldown:btn.dataset.special, width:btn.offsetWidth, height:btn.offsetHeight,
            fits:btn.scrollWidth<=btn.clientWidth+1 && btn.scrollHeight<=btn.clientHeight+1
          }));
          assert.equal(state.cooldown,'cooling');
          assert.ok(state.width>=110 && state.height>=110 && state.fits,JSON.stringify(state));
        }
        if(output) await page.screenshot({path:path.join(output,(mobile?'mobile-':'desktop-')+key+'.png')});
        if(key==='severing'){
          const returned=await page.evaluate(()=>{
            updateTempEffects(.3);
            animateRunner(player,.016,false,false);
            renderer.render(scene,camera);
            let scalp=false,hair=false;
            player.rig.traverseVisible(node=>{
              if(node.name==='head_skin') scalp=true;
              if(node.material?.name==='hair') hair=true;
            });
            return {scalp,hair};
          });
          assert.deepEqual(returned,{scalp:true,hair:false});
          if(output) await page.screenshot({path:path.join(output,(mobile?'mobile-':'desktop-')+'rematerialized.png')});
        }
      }
      // Exercise real key events, live animation, resize, and eight abilities.
      for (const key of ['chris', 'dawit', 'jay', 'anthony', 'kevon','tyler','justin','severing']) {
        await page.evaluate(key => {selectedCharacterKey = key; startGame(1);}, key);
        await page.keyboard.down('w'); await page.keyboard.down('Shift');
        await page.waitForTimeout(120); await page.keyboard.press('Space');
        await page.keyboard.up('Shift'); await page.keyboard.up('w');
        assert.ok(await page.evaluate(() => player.rig.position.toArray().every(Number.isFinite)));
      }
      await context.close();
    }
    assert.deepEqual(errors, []);
    if (output) fs.writeFileSync(path.join(output, 'render-metrics.json'), JSON.stringify(results, null, 2));
    console.log(JSON.stringify({pageErrors: errors, results}, null, 2));
  } finally {await browser.close(); server.close();}
})().catch(error => {console.error(error); server.close(); process.exitCode = 1;});
