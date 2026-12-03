'use strict';
// Run after build.cjs. Requires Playwright and its Chromium, or CHROMIUM_PATH.
// node tests/crowd-browser-benchmark.cjs [forest|city] [bundle] [sample frames] [starting followers] [extra city defenders]
// Measures real requestAnimationFrame intervals, including browser scheduling.
// No artificial delay, synthetic FPS estimates or forced graphics quality.
const {chromium}=require('playwright'),path=require('node:path'),{pathToFileURL}=require('node:url');
(async()=>{
 const [mode='forest',bundle=path.join(__dirname,'../../apes-together-strong.html'),frames='180',count='200',extra='0']=process.argv.slice(2);
 const followers=Number(count);if(!Number.isInteger(followers)||followers<1||followers>900)throw Error('Choose 1 to 900 followers');
 const defenders=Number(extra);if(!Number.isInteger(defenders)||defenders<0||defenders>100)throw Error('Choose 0 to 100 extra defenders');
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
 try {
 const p=await browser.newPage({viewport:{width:1280,height:720}}),errors=[];
 p.on('pageerror',e=>errors.push(e.message));
 await p.addInitScript(()=>{let n=1279;Math.random=()=>((n=Math.imul(1664525,n)+1013904223|0)>>>0)/4294967296});
 await p.goto(pathToFileURL(path.resolve(bundle)).href);await p.evaluate(()=>document.getElementById('seedInput').value='CITY-FPS-01');await p.click('#newRun');await p.waitForFunction(()=>ATS.screen==='play');
 await p.evaluate(({mode,followers,defenders})=>{
  const g=ATS.game,k=g.king;let city=null;
  if(mode==='city'){
    g.world.ensure(4992,384,900);city=g.world.sites.get('site:6,0');
    if(!city?.city)throw Error('Expected city missing');
    const entry=city.entries[0];Object.assign(k,g.findOpen(entry.x,entry.y,12));
    g.spawnSites();
  }
  g.nextCoronation=()=>null;k.hp=k.maxHp=1e6;
  for(let i=0;i<followers;i++){
    const a=g.makeApe(k.x-170+(i%20)*17,k.y+80+Math.floor(i/20)*17,'follow');a.hp=a.maxHp=1e6;
  }
  for(let i=0;i<(city?defenders:80);i++){
    const h=g.makeHuman(k.x-140+i%16*18,k.y-185+Math.floor(i/16)*17);
    Object.assign(h,{hp:1e6,maxHp:1e6,targetId:'king',state:'combat',suspicion:1,lastSeenAt:g.time});
  }
  g.syncIndexes();g.apeGrid.rebuild([k,...g.apes]);g.humanGrid.rebuild(g.humans);
  if(city){
    // Advance the response director once per second so the measured window includes reinforcements.
    for(let i=0;i<25;i++){g.time++;ATSCityResponse.tick(g)}
    if(!city.cityResponse?.stage)throw Error('No active city response');
  }
  window.benchCity=city;window.samples=[];
  const original=g.performance.frame;
  g.performance.frame=function(ms,sim,render,dt,playing){
   if(playing)samples.push([ms,sim,render,this.qualityLevel,g.apes.length,g.humans.length]);
   return original.apply(this,arguments)
  };
 },{mode,followers,defenders});
 await p.waitForFunction(()=>samples.length>=60,null,{timeout:90000});
 let session;
 if(process.env.PROFILE_CROWD){session=await p.context().newCDPSession(p);await session.send('Profiler.enable');await session.send('Profiler.start')}
 await p.evaluate(()=>{samples.length=0;window.startSim=ATS.game.time;window.startMs=performance.now()});
 await p.waitForFunction(n=>samples.length>=n,+frames,{timeout:120000});
 if(session){const {profile}=await session.send('Profiler.stop');console.log(profile.nodes.sort((a,b)=>b.hitCount-a.hitCount).slice(0,30).map(n=>[n.callFrame.functionName,n.callFrame.lineNumber,n.hitCount]))}
 const result=await p.evaluate(()=>{
   const summary=i=>{const a=samples.map(f=>f[i]).sort((a,b)=>a-b),at=q=>+a[Math.floor((a.length-1)*q)].toFixed(2);return {median:at(.5),p95:at(.95),max:at(1)}};
   return {fps:+(samples.length*1000/(performance.now()-startMs)).toFixed(1),seed:ATS.game.seed,simSecondsPerSecond:+((ATS.game.time-startSim)*1000/(performance.now()-startMs)).toFixed(3),frames:samples.length,frameMs:summary(0),simulationMs:summary(1),drawMs:summary(2),quality:summary(3),apes:summary(4),humans:summary(5),over50ms:samples.filter(a=>a[0]>50).length,stage:benchCity?.cityResponse?.stage,backingScale:ATS.renderer.dpr}
 });
 if(errors.length)throw Error(errors.slice(0,3).join('\n'));console.log(JSON.stringify({mode,followers,defenders,...result}));
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
