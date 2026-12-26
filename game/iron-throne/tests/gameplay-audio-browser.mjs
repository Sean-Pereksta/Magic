// Decode the actual files and observe the real Web Audio output. No model,
// external account, real browser profile or system volume adjustment.
import assert from 'node:assert/strict';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { fileURLToPath,pathToFileURL } from 'node:url';
import path from 'node:path';
const deps=process.env.CODEX_PRIMARY_RUNTIME_NODE_MODULES;
const {chromium}=createRequire(deps?deps+'/playwright/package.json':import.meta.url)('playwright');
const root=fileURLToPath(new URL('../../../',import.meta.url));
const types={'.mp3':'audio/mpeg','.html':'text/html','.mjs':'text/javascript','.js':'text/javascript',
  '.css':'text/css','.svg':'image/svg+xml','.webp':'image/webp','.png':'image/png'};
const server=http.createServer(async(req,res)=>{
  try{
    const file=path.resolve(root,'.'+new URL(req.url,'http://localhost').pathname);
    if(!file.startsWith(root))throw Error('outside test root');
    const bytes=await readFile(file);
    const match=req.headers.range?.match(/^bytes=(\d+)-(\d*)$/);
    const start=match?Number(match[1]):0,last=match?.[2]?Number(match[2]):bytes.length-1;
    res.setHeader('Content-Type',types[path.extname(file)]||'application/octet-stream');
    res.setHeader('Accept-Ranges','bytes');
    if(match){res.statusCode=206;res.setHeader('Content-Range',`bytes ${start}-${last}/${bytes.length}`);}
    res.end(bytes.subarray(start,last+1));
  }catch{res.writeHead(404);res.end();}
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const file=process.env.OFFLINE_PAGE;
const base=`http://127.0.0.1:${server.address().port}`;
const url=file?pathToFileURL(path.resolve(file)).href:base+'/game/iron-throne/index.html';
let browser;
try{
  browser=await chromium.launch({headless:true,executablePath:process.env.IRON_THRONE_CHROMIUM||undefined});
  for(const width of [1536,390]){
    const p=await browser.newPage({viewport:{width,height:width===390?844:864},reducedMotion:'reduce',offline:!!file});
    const errors=[];p.on('pageerror',e=>errors.push(e.message));
    await p.route('https://**',r=>r.abort());
    await p.route('**/config.json',r=>r.fulfill({json:{}}));
    await p.addInitScript(()=>{
      const create=AudioContext.prototype.createMediaElementSource;
      window.clips=[];window.calls=[];
      AudioContext.prototype.createMediaElementSource=function(player){
        const source=create.call(this,player);
        const analyser=this.createAnalyser();analyser.fftSize=2048;
        const data=new Float32Array(analyser.fftSize);
        const clip={player,peak:0};window.clips.push(clip);
        source.connect(analyser);
        setInterval(()=>{
          if(player.paused)return;
          analyser.getFloatTimeDomainData(data);
          for(const v of data)clip.peak=Math.max(clip.peak,Math.abs(v));
        },12);
        return source;
      };
      const play=HTMLMediaElement.prototype.play;
      HTMLMediaElement.prototype.play=function(){
        window.calls.push(this.src);return play.call(this);
      };
    });
    await p.goto(url);
    const click=s=>p.locator(s).first().click({timeout:12500});
    const snap=async name=>{
      if(process.env.SHOTS)await p.screenshot({path:process.env.SHOTS+'-'+width+'-'+name+'.png'});
    };
    await p.locator('#launch-coast').waitFor();
    assert.equal(await p.evaluate(()=>window.calls.length),0);
    await click('#launch-coast');
    await p.waitForSelector('#welcome',{state:'hidden'});
    await p.waitForFunction(()=>window.clips[0]?.player.currentTime>.5&&window.clips[0].peak>.0005);
    const state=()=>p.evaluate(()=>window.clips.map(({player,peak})=>[player.duration,player.paused,player.currentTime,peak]));
    const first=await state();assert.equal(first.length,1);assert(first[0][0]>165&&first[0][0]<180);
    await click('#menu-button');
    await snap('audio');
    const menu=await p.evaluate(()=>document.getElementById('campaign-sound').getBoundingClientRect().toJSON());
    assert(menu.left>=0&&menu.right<=width);
    for(const [n,seconds] of [[2,154],[1,171]]){
      // Seek through the song, then let the decoder fire its own ended event.
      if(!process.env.FULL_SONGS||width===390)await p.evaluate(()=>{
        const c=window.clips[0];c.peak=0;c.player.currentTime=c.player.duration-.36;
      });
      await p.waitForFunction(n=>document.getElementById('music-status').textContent==='Track '+n+' of 2'&&
        window.clips[0].player.currentTime>.35&&window.clips[0].peak>.0005,n,{timeout:process.env.FULL_SONGS?208000:15000});
      const clips=await state();assert.equal(clips.length,1);
      assert(Math.abs(clips[0][0]-seconds)<1);
      console.log(width,'decoded track',n,'length',clips[0][0].toFixed(2));
    }
    await click('#next-track');await p.waitForFunction(()=>window.clips[0].player.duration<160&&window.clips[0].player.currentTime>.2);
    await click('#mute-game');assert((await state())[0][1]);
    await click('#mute-game');await p.waitForFunction(()=>!window.clips[0].player.paused);
    await p.locator('#music-volume').press('Home');
    assert((await state())[0][1]);await p.locator('#music-volume').press('ArrowRight');
    await p.locator('#effects-volume').press('Home');
    await p.keyboard.press('Escape');
    const key='catnmice.iron-throne.v1.east-bridge';
    const point=async(q,r)=>p.evaluate(([key,q,r])=>{
      const {x,y,zoom:z}=JSON.parse(localStorage.getItem(key)).presentation.board;
      const b=document.querySelector('#map').getBoundingClientRect(),pitch=1-.23*Math.min(1,Math.max(0,(z-1)/1.7));
      return [b.x+b.width/2+(25*Math.sqrt(3)*(q+r/2)-x)*z,b.y+b.height/2+(r*37.5-y)*z*pitch];
    },[key,q,r]);
    const guard=await point(14,12);
    await p.mouse.click(...guard);await p.waitForTimeout(300);assert.equal((await state()).length,1);
    if(await p.isVisible('#sheet-close'))await click('#sheet-close');
    await click('#menu-button');
    await p.locator('#effects-volume').press('End');
    await p.waitForFunction(()=>window.clips[1]?.peak>.004);
    await p.keyboard.press('Escape');
    await p.mouse.click(...guard);await click('[data-order="army-1"]');
    const dest=await point(16,12);
    const before=await p.evaluate(()=>window.calls.length);
    await p.mouse.move(...dest);await p.waitForTimeout(320);
    assert.equal(await p.evaluate(()=>window.calls.length),before);
    await p.mouse.click(...dest);
    await click('[data-board=commit]');
    await p.waitForFunction(()=>window.clips[2]?.peak>.002);
    const heard=await state();
    assert.equal(heard.length,3);assert(heard[1][0]<.26&&heard[2][0]>.7&&heard[2][0]<.95);
    console.log(width,'audible selection and confirmed march');
    if(await p.isVisible('#sheet-close'))await click('#sheet-close');
    await click('#menu-button');await click('#return-to-main');
    await p.waitForFunction(()=>window.clips.every(c=>c.player.paused));
    await p.reload();await click('#launch-coast');
    await p.waitForSelector('#welcome',{state:'hidden'});await click('#menu-button');
    assert.equal(await p.inputValue('#music-volume'),'1');assert.equal(await p.inputValue('#effects-volume'),'100');
    assert.deepEqual(errors,[]);await p.close();
  }
}finally{await browser?.close();server.close();}
