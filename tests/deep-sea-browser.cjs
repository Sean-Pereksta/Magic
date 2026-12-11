'use strict';
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const {instrument,sourcePath} = require('./deep-sea-harness.cjs');

function getPlaywright(){
  return require(process.env.DEEP_SEA_PLAYWRIGHT || 'playwright');
}
const percentile=(xs,p)=>xs.length?[...xs].sort((a,b)=>a-b)[Math.min(xs.length-1,Math.floor(xs.length*p))]:0;
const summary=xs=>({count:xs.length,medianMs:+percentile(xs,.5).toFixed(2),p95Ms:+percentile(xs,.95).toFixed(2),maxMs:+Math.max(0,...xs).toFixed(2)});

async function serveGame(page, target, html) {
  const root = path.dirname(target);
  await page.route('**/*', async route => {
    const url = new URL(route.request().url());
    if(url.origin !== 'http://deep-sea.test') return route.abort();
    if(url.pathname === '/game/deep_sea.html'){
      return route.fulfill({contentType:'text/html',body:html});
    }
    // The optional hub heartbeat belongs to the launcher, outside this game.
    if(url.pathname === '/hub/play-signal.mjs') return route.fulfill({contentType:'application/javascript',body:''});
    if(/^\/game\/deep-sea\/[\w.-]+\.(js|css)$/.test(url.pathname)){
      const contentType=url.pathname.endsWith('.css')?'text/css':'application/javascript';
      return route.fulfill({contentType,path:path.join(root,url.pathname.slice('/game/'.length))});
    }
    return route.fulfill({status:404,body:''});
  });
  await page.goto('http://deep-sea.test/game/deep_sea.html',{waitUntil:'load'});
}

async function checkFrame(page, renderer) {
  const frame = await page.evaluate(expected => {
    const game = document.getElementById('game');
    const canvas = expected === 'webgl' ? document.getElementById('glScene') : game;
    const before = window.__meshDraws || 0;
    __deep.render();
    const width = canvas.width, height = canvas.height;
    let pixels, gpuError;
    if(expected === 'webgl'){
      const gl = canvas.getContext('webgl2') || canvas.getContext('webgl') || canvas.getContext('experimental-webgl');
      if(!gl) throw Error('Expected a live GPU context');
      pixels = new Uint8Array(4*width*height);
      gl.readPixels(0,0,width,height,gl.RGBA,gl.UNSIGNED_BYTE,pixels);
      gpuError = gl.getError();
    }else{
      pixels = canvas.getContext('2d').getImageData(0,0,width,height).data;
    }
    const colors = new Set();
    for(let y=4;y<height;y+=9){
      for(let x=4;x<width;x+=9){
        const i = (y*width+x)*4;
        colors.add(((pixels[i]>>3)<<10)|((pixels[i+1]>>3)<<5)|(pixels[i+2]>>3));
      }
    }
    return {renderer:game.dataset.renderer,width,height,colors:colors.size,draws:(window.__meshDraws || 0)-before,gpuError};
  },renderer);
  assert.equal(frame.renderer,renderer,'the playable canvas uses the expected renderer');
  assert.ok(frame.colors>20,`scene should contain lit detail (${frame.colors} quantized colors)`);
  if(renderer==='webgl'){
    assert.equal(frame.gpuError,0,'no WebGL errors after actual rendering and readback');
    assert.ok(frame.draws>1,'indexed creature and habitat geometry reached the GPU');
  }
  return frame;
}

async function checkFallback(browser,target,html){
  const context=await browser.newContext();
  try{
    const page=await context.newPage();
    const errors=[];
    page.on('pageerror',error=>errors.push(error.message));
    await page.addInitScript(()=>{
      const native=HTMLCanvasElement.prototype.getContext;
      HTMLCanvasElement.prototype.getContext=function(type,...args){
        return type.includes('webgl') ? null : native.call(this,type,...args);
      };
    });
    await serveGame(page,target,html);
    await page.locator('#startBtn').click();
    await page.locator('.upgradeCard').first().click();
    await page.waitForFunction(()=>document.getElementById('game').dataset.renderer==='canvas');
    const frame=await checkFrame(page,'canvas');
    assert.equal(await page.evaluate(()=>__deep.state.mode),'play');
    assert.deepEqual(errors,[]);
    return frame;
  }finally{await context.close();}
}

async function checkContextRestore(page){
  const supported=await page.evaluate(()=>{
    const surface=document.getElementById('glScene');
    const gl=surface.getContext('webgl2')||surface.getContext('webgl');
    const extension=gl.getExtension('WEBGL_lose_context');
    if(!extension) return false;
    window.__restoreOcean=()=>extension.restoreContext();
    extension.loseContext();
    return true;
  });
  if(!supported) return false;
  await page.waitForFunction(()=>document.getElementById('game').dataset.renderer==='canvas');
  await page.evaluate(()=>window.__restoreOcean());
  await page.waitForFunction(()=>document.getElementById('game').dataset.renderer==='webgl');
  await checkFrame(page,'webgl');
  return true;
}

async function checkOffshoreEncounter(page,out,device){
  const sight=await page.evaluate(()=>{
    const g=__deep,s=g.state,p=s.player;
    const site=g.habitats.offshoreSite(4,s.worldSeed);
    p.pos={x:site.x,y:g.waterColumnY(site.x,site.z,-850,180),z:site.z};
    p.vel={x:0,y:0,z:0};s.mode='play';
    for(let i=0;i<360 && !(s.giants && s.giants.length);i++){
      s.t+=1/60;
      g.updateGiants(1/60);
    }
    const giant=s.giants?.[0];
    if(!giant) throw Error('No leviathan appeared in deep offshore water');
    const a=giant.pos;
    // Look at the flank from outside its body, through the ordinary chase camera.
    const range=giant.size*27;
    const x=a.x-giant.dir.z*range,z=a.z+giant.dir.x*range;
    p.pos={x,y:g.waterColumnY(x,z,a.y+30,18),z};
    p.yaw=Math.atan2(a.x-x,a.z-z);
    p.pitch=Math.atan2(a.y-p.pos.y,Math.hypot(a.x-x,a.z-z));
    s.fish=[];s.obstacles=[];s.plants=[];
    s.survival.update(s,.25);g.updateGiants(1/60);
    g.updateCamera(2);g.updateUI();g.render();
    const region=g.habitats.frontier(x,z,s.worldSeed);
    const canvas=document.getElementById('glScene');
    const gl=canvas.getContext('webgl2')||canvas.getContext('webgl');
    const rendered=new Uint8Array(canvas.width*canvas.height*4),empty=new Uint8Array(rendered.length);
    gl.readPixels(0,0,canvas.width,canvas.height,gl.RGBA,gl.UNSIGNED_BYTE,rendered);
    const group=s.giants;
    s.giants=[];g.render();
    gl.readPixels(0,0,canvas.width,canvas.height,gl.RGBA,gl.UNSIGNED_BYTE,empty);
    s.giants=group;g.render();
    let visible=0;
    for(let i=0;i<rendered.length;i+=4){
      if(Math.abs(rendered[i]-empty[i])+Math.abs(rendered[i+1]-empty[i+1])+Math.abs(rendered[i+2]-empty[i+2])>8)visible++;
    }
    return {tier:region.tier,name:giant.type.name,drawn:g.rendererStats().giants,visibleFraction:visible/(canvas.width*canvas.height)};
  });
  assert.ok(sight.tier>0,'offshore scene is outside coastal geography');
  assert.ok(sight.drawn>0,'the leviathan mesh reaches the GPU in the outer ocean');
  assert.ok(sight.visibleFraction>.001,'the giant makes a visible silhouette in the water');
  const frame=await checkFrame(page,'webgl');
  if(out) await page.screenshot({path:path.join(out,`deep-sea-offshore-${device}.png`)});
  assert.ok(await page.locator('.frontierReadout').isVisible(),'offshore region and tier are visible while diving');
  if(device==='desktop')await page.keyboard.press('p');
  else await page.locator('#pauseBtn').click();
  await page.locator('.diveChart summary').click();
  await page.waitForFunction(()=>document.querySelector('.chartLocation').textContent.includes('Tier'));
  assert.ok(await page.locator('.sitesKey').isVisible(),'offshore chart identifies regional sites');
  await page.locator('.diveChart summary').click();
  await page.locator('#resumeBtn').click();
  await page.evaluate(()=>{__deep.state.mode='preview';});
  return {...sight,...frame};
}

async function main(){
  const baseline=process.argv.includes('--baseline');
  const target=process.env.DEEP_SEA_SOURCE || sourcePath;
  const label=baseline?'baseline':'living';
  const out=process.env.DEEP_SEA_OUTPUTS;
  const html=instrument(fs.readFileSync(target,'utf8'));
  const browser=await getPlaywright().chromium.launch({headless:true,...(process.env.DEEP_SEA_BROWSER?{executablePath:process.env.DEEP_SEA_BROWSER}:{})});
  const results=[];
  try{
    for(const mobile of [false,true]){
      const context=await browser.newContext({viewport:mobile?{width:390,height:844}:{width:1280,height:720},deviceScaleFactor:mobile?2:1,isMobile:mobile,hasTouch:mobile});
      const page=await context.newPage();const errors=[];page.on('pageerror',e=>errors.push(e.message));
      await page.addInitScript(()=>{let seed=42;Math.random=()=>{seed=(Math.imul(seed,1664525)+1013904223)>>>0;return seed/4294967296;};});
      if(!baseline) await page.addInitScript(()=>{
        window.__meshDraws=0;
        for(const api of [window.WebGLRenderingContext,window.WebGL2RenderingContext]){
          if(!api) continue;
          const draw=api.prototype.drawElements;
          api.prototype.drawElements=function(...args){window.__meshDraws++;return draw.apply(this,args);};
        }
      });
      await serveGame(page,target,html);
      if(out && !baseline){fs.mkdirSync(out,{recursive:true});await page.screenshot({path:path.join(out,`deep-sea-menu-${mobile?'mobile':'desktop'}.png`)});}
      await page.locator('#startBtn').click();
      await page.locator('.upgradeCard').first().click();
      assert.equal(await page.evaluate(()=>__deep.state.mode),'play','start and choose evolution');
      let reef,abyss;
      if(!baseline){
        reef=await checkFrame(page,'webgl');
        assert.ok(await page.locator('#diveMission').isVisible(),'food and hunt HUD is visible during play');
        assert.ok((await page.locator('.missionObjective').textContent()).trim().length>0);
        assert.equal(await page.locator('body').evaluate(el=>el.classList.contains('mobile-play')),mobile,'correct desktop/touch controls');
        if(!mobile)assert.equal(await page.locator('#hud').isVisible(),true,'desktop HUD stays visible');
      }
      await page.waitForTimeout(700);
      if(out){fs.mkdirSync(out,{recursive:true});await page.screenshot({path:path.join(out,`deep-sea-${label}-${mobile?'mobile':'desktop'}.png`)});}
      await page.evaluate(()=>{const g=__deep;g.state.player.mods.predatorResist=100;g.state.player.nextUpgradeAt=1e9;});
      const before=await page.evaluate(()=>__deep.state.player.yaw);
      if(mobile){
        await page.locator('#game').dispatchEvent('pointerdown',{pointerId:1,pointerType:'touch',clientX:65,clientY:670,isPrimary:true});
        await page.locator('#game').dispatchEvent('pointermove',{pointerId:1,pointerType:'touch',clientX:105,clientY:670,isPrimary:true});
        await page.waitForTimeout(200);
        await page.locator('#game').dispatchEvent('pointerup',{pointerId:1,pointerType:'touch',clientX:105,clientY:670,isPrimary:true});
      }else{
        await page.keyboard.down('Shift');await page.waitForTimeout(250);await page.keyboard.up('Shift');
        assert.ok(await page.evaluate(()=>__deep.state.player.sprintEnergy<100),'keyboard sprint drains energy');
        if(!baseline){
          const heading=await page.evaluate(()=>__deep.state.player.yaw);
          await page.keyboard.down('j');await page.waitForTimeout(150);await page.keyboard.up('j');
          assert.ok(Math.abs(await page.evaluate(()=>__deep.state.player.yaw)-heading)>.03,'J steers without pointer lock');
          const pitch=await page.evaluate(()=>__deep.state.player.pitch);
          await page.keyboard.down('i');await page.waitForTimeout(150);await page.keyboard.up('i');
          assert.ok(Math.abs(await page.evaluate(()=>__deep.state.player.pitch)-pitch)>.01,'I steers vertically');
        }
      }
      if(mobile)assert.ok(Math.abs(await page.evaluate(()=>__deep.state.player.yaw)-before)>.03,'touch stick changes heading');
      await page.evaluate(()=>{
        __deep.renderSamples.length=0;__deep.updateSamples.length=0;
        window.__rafTimes=[];let last=performance.now();
        function sample(t){__rafTimes.push(t-last);last=t;if(__rafTimes.length<240)requestAnimationFrame(sample);}requestAnimationFrame(sample);
      });
      await page.waitForTimeout(4500);
      const data=await page.evaluate(()=>({render:[...__deep.renderSamples],updates:[...__deep.updateSamples],raf:__rafTimes,fish:__deep.state.fish.length,mode:__deep.state.mode,edible:__deep.state.fish.filter(f=>f.size<__deep.state.player.size&&__deep.dist3(f.pos,__deep.state.player.pos)<100).length,score:__deep.state.player.fishEaten,perf:__deep.state.perf||null}));
      assert.equal(data.mode,'play');assert.equal(errors.length,0,errors.join('\n'));
      results.push({label,device:mobile?'mobile':'desktop',viewport:mobile?'390x844@2':'1280x720@1',render:summary(data.render),simulation:summary(data.updates),frameInterval:summary(data.raf.filter(x=>x>0)),fish:data.fish,edibleWithin100:data.edible,fishEaten:data.score,perf:data.perf,errors});
      if(!baseline){
        await page.evaluate(()=>document.exitPointerLock?.());
        await page.locator('#pauseBtn').click();
        const paused=await page.evaluate(()=>({mode:__deep.state.mode,time:__deep.state.t}));
        assert.equal(paused.mode,'paused');await page.waitForTimeout(200);
        assert.equal(await page.evaluate(()=>__deep.state.t),paused.time,'pause freezes world clock');
        await page.locator('.diveChart summary').click();
        await page.waitForFunction(()=>document.querySelector('.diveMap').getAttribute('aria-label').includes('You are in'));
        assert.ok(await page.locator('.diveMap').isVisible(),'paused chart displays the current geographic habitat');
        await page.locator('.diveChart summary').click();
        const soundButton=page.locator('#soundBtn');
        const soundMode=await soundButton.getAttribute('aria-pressed');
        await soundButton.click();
        assert.notEqual(await soundButton.getAttribute('aria-pressed'),soundMode,'sound can be toggled from pause');
        await soundButton.click();
        assert.equal(await soundButton.getAttribute('aria-pressed'),soundMode);
        await page.locator('#resumeBtn').click();assert.equal(await page.evaluate(()=>__deep.state.mode),'play');
        await page.locator('#qualitySelect').selectOption('fast');
        const fast=await page.evaluate(()=>({quality:__deep.state.quality,width:document.querySelector('#game').width}));
        assert.equal(fast.quality,0);
        await page.locator('#qualitySelect').selectOption('vivid');
        const vivid=await page.evaluate(()=>({quality:__deep.state.quality,width:document.querySelector('#game').width}));
        assert.equal(vivid.quality,2);assert.ok(vivid.width>fast.width,'quality changes rendering resolution');
        await page.locator('#qualitySelect').selectOption('auto');
        await page.evaluate(()=>{
          const g=__deep,p=g.state.player;
          p.pos={x:2290,y:g.waterColumnY(2290,0,-1370,24),z:0};p.yaw=0;p.pitch=0;
          p.vel={x:0,y:0,z:0};p.combo=0;p.comboUntil=0;p.nextUpgradeAt=p.fishEaten+4;
          g.state.fish=[];for(let i=0;i<g.MAX_FISH;i++)g.spawnFish(false);
          for(let i=0;i<48;i++)g.updateObstacles(.016);
          g.updatePlants(.016);g.updateBubbles(.016);g.updateWaterParticles(.016);
          g.rebuild();g.updateCamera(.4);g.updatePredatorPanic(.016);g.updateUI();g.state.mode='preview';g.render();
        });
        await page.waitForTimeout(150);
        if(out)await page.screenshot({path:path.join(out,`deep-sea-abyss-${mobile?'mobile':'desktop'}.png`)});
        abyss=await checkFrame(page,'webgl');
        Object.assign(results.at(-1),{reef,abyss});
        results.at(-1).offshore=await checkOffshoreEncounter(page,out,mobile?'mobile':'desktop');
        if(!mobile) results.at(-1).contextRestored=await checkContextRestore(page);
        await page.evaluate(()=>{
          const s=__deep.state;
          s.mode='play';
          s.survival.update(s,500);
        });
        await page.locator('#restartBtn').waitFor({state:'visible'});
        await page.locator('#restartBtn').click();
        await page.locator('.upgradeCard').first().click();
        assert.ok(await page.evaluate(()=>{
          const s=__deep.state;
          return s.mode==='play' && s.survival.hud(s).surveyed===0 && s.player.size===1;
        }),'a new playable dive starts after starvation');
        assert.equal(errors.length,0,errors.join('\n'));
      }
      await context.close();
    }
    const fallback=baseline ? undefined : await checkFallback(browser,target,html);
    const report={testedAt:new Date().toISOString(),source:target,results,fallback};
    if(out)fs.writeFileSync(path.join(out,`deep-sea-${label}-performance.json`),JSON.stringify(report,null,2)+'\n');
    console.log(JSON.stringify(report,null,2));
  }finally{await browser.close();}
}
main().catch(error=>{console.error(error);process.exitCode=1;});

