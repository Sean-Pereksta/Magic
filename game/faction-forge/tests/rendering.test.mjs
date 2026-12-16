import test from 'node:test';
import assert from 'node:assert/strict';
import {normalizeAssetBase,safeAssetUrl,frameRectangle,animationDefinition,createAssetLoader,drawSpriteFrame,manifestImagePaths} from '../assets.js';
import {MotionTrack,animationFrame,resolveAnimation,burrowPose,createBattleRenderer} from '../renderer.js';
import {forgeEligibility,upgradeCount} from '../ui.js';
import {ASSET_MANIFEST} from '../manifest.js';

const spec={path:'units/rifleman-tier1.webp',frameWidth:128,frameHeight:128,columns:6,rows:6,pivot:[.5,.9375],animations:{idle:{frames:[0,1,2,3,4,5],duration:900},move:{frames:[6,7,8,9,10,11],duration:540},ability:{frames:[18,19,20,21,22,23],duration:600},death:{frames:[30,31,32,33,34,35],duration:700,loop:false}}};
const image={width:768,height:768};

test('graphics are opt-in and cannot escape the configured R2 folder',()=>{
  assert.equal(normalizeAssetBase(''),'');
  assert.equal(normalizeAssetBase('https://assets.example.test/forge/'),'https://assets.example.test/forge/');
  assert.equal(safeAssetUrl('https://assets.example.test/forge/','units/golem-tier3.webp'),'https://assets.example.test/forge/units/golem-tier3.webp');
  for(const path of ['../othergame.webp','https://other.example/pic.webp','//evil.example/pic.webp','%2e%2e/othergame.webp','units/a.webp?token=secret'])assert.throws(()=>safeAssetUrl('https://assets.example.test/forge/',path));
  assert.throws(()=>normalizeAssetBase('http://assets.example/'));
});

test('every frame crops only its own integer source cell, including the final death frame',()=>{
  const seen=new Set();for(let frame=0;frame<36;frame++){const rect=frameRectangle(spec,frame,image);assert.equal(rect.width,128);assert.equal(rect.height,128);assert.ok(rect.x+128<=768 && rect.y+128<=768);assert.equal(rect.x%128,0);assert.equal(rect.y%128,0);seen.add(JSON.stringify(rect));}assert.equal(seen.size,36);
  assert.deepEqual(frameRectangle(spec,35,image),{x:640,y:640,width:128,height:128});
  assert.throws(()=>frameRectangle(spec,36,image));
  assert.throws(()=>frameRectangle({...spec,frames:[{x:1.5,y:0,width:128,height:128}]},0,image));
});

test('canvas drawing clips the destination and uses nine-argument sprite extraction',()=>{
  const calls=[];const context=Object.fromEntries(['save','beginPath','rect','clip','translate','scale','drawImage','restore'].map(name=>[name,(...args)=>calls.push([name,...args])]));
  const rect=frameRectangle(spec,12,image);drawSpriteFrame(context,image,rect,{flip:true,width:64,height:64});
  const draw=calls.find(c=>c[0]==='drawImage');assert.equal(draw.length,10);assert.deepEqual(draw.slice(2,6),[0,256,128,128]);assert.ok(calls.findIndex(c=>c[0]==='clip')<calls.findIndex(c=>c[0]==='drawImage'));assert.deepEqual(calls.find(c=>c[0]==='scale'),['scale',-1,1]);
});

test('movement remains smooth at any rendering cadence and never mutates logical units',()=>{
  const logical={x:1,y:2};const motion=new MotionTrack(logical.x,logical.y,0);motion.move(2,2,0,400);assert.deepEqual(logical,{x:1,y:2});assert.equal(motion.sample(200).x,1.5);assert.equal(motion.sample(400).x,2);assert.equal(motion.sample(400).moving,false);
  const cadenceA=new MotionTrack(0,0,0),cadenceB=new MotionTrack(0,0,0);cadenceA.move(2,1,0,400);cadenceB.move(2,1,0,400);for(let t=0;t<200;t+=16)cadenceA.sample(t);for(let t=0;t<200;t+=33)cadenceB.sample(t);assert.deepEqual(cadenceA.sample(200),cadenceB.sample(200));
  motion.move(0,3,401,400);assert.equal(motion.sample(601).facing,-1);assert.equal(motion.sample(801).x,0);
});

test('ability/hurt aliases work and death holds its final frame',()=>{
  assert.deepEqual(animationDefinition(spec,'cast').frames,[18,19,20,21,22,23]);
  assert.equal(animationFrame(spec,'death',2000),35);assert.equal(animationFrame(spec,'move',540),6);
  assert.equal(resolveAnimation({hp:3,animUntil:1200,animType:'cast'},1000,true),'cast');
  assert.equal(resolveAnimation({hp:3,hitUntil:1100},1000,false),'hit');
  assert.equal(resolveAnimation({hp:0,animUntil:1200,animType:'cast'},1000,true),'death');
});

test('a burrow descends at the entrance, disappears and emerges only at the exit',()=>{
  const r={burrowStart:700,burrowUntil:980,burrowFromX:0,burrowFromY:9,burrowToX:4,burrowToY:0};
  const pose=(ms,reduced=false)=>burrowPose(r,r.burrowStart+ms,reduced);
  assert.deepEqual(pose(0),{x:0,y:9,hidden:false,depth:0});
  assert.deepEqual(pose(50),{x:0,y:9,hidden:false,depth:.5});
  for(const ms of [100,125,149])assert.equal(pose(ms).hidden,true);
  assert.deepEqual(pose(150),{x:4,y:0,hidden:false,depth:1});
  assert.deepEqual(pose(215),{x:4,y:0,hidden:false,depth:.5});
  assert.equal(pose(280),null);
  for(const ms of [0,99,125,160])assert.deepEqual(pose(ms,true),{x:4,y:0,hidden:false,depth:0});
});

test('burrowing cancels the pending walk and hides the complete classic piece, including HP',()=>{
  for(const reducedMotion of [false,true]){
    let time=0;
    const renderer=createBattleRenderer({now:()=>time,reducedMotion,intensity:'off'});
    const motion=renderer.createMotionTrack(0,9,0);
    const node={style:{}},host={style:{},closest:()=>node,classList:{toggle(){}}};
    const unit=Object.freeze({type:'burrower',id:'b',x:0,y:9,p:0,hp:10,motion});
    renderer.renderUnit(host,unit);
    motion.move(4,0,time,455);
    const ev={type:'combat',unitType:unit.type,sourceId:'b',x:0,y:9,targetX:4,targetY:0};
    renderer.event({...ev,kind:'burrow'});
    renderer.event({...ev,kind:'attack',x:4,y:0,targetX:5});
    time=50;renderer.renderUnit(host,unit);
    assert.equal(node.style.transform,reducedMotion?'translate(272px,0px)':'translate(0px,612px)');
    time=115;renderer.renderUnit(host,unit);
    assert.equal(node.style.visibility,reducedMotion?'':'hidden');
    time=200;renderer.renderUnit(host,unit);
    assert.equal(node.style.transform,'translate(272px,0px)');
    assert.equal(node.style.visibility,'');
    time=290;renderer.renderUnit(host,unit);
    assert.equal(host.style.clipPath,'');
    assert.equal(host.style.translate,'');
    assert.deepEqual(motion.sample(time),{x:4,y:0,moving:false,facing:1});
    assert.deepEqual([unit.x,unit.y],[0,9]);
    motion.move(4,1,300,300);
    assert.equal(motion.sample(450).y,.5);
    renderer.destroy();
  }
});

test('binding retains its own status color when shock is also active',()=>{
  const renderer=createBattleRenderer({now:()=>0}),classes={};
  const host={style:{},ownerDocument:{},querySelector:()=>null,setAttribute(){},classList:{toggle(name,on){classes[name]=on;}}};
  const unit={id:'target',type:'guardian',hp:5,p:0,x:1,y:1,statusShockUntil:Date.now()+10000};
  renderer.renderUnit(host,{...unit,bindUntil:unit.statusShockUntil});
  assert.equal(classes['ff-bound'],true);assert.equal(classes['ff-shocked'],false);
  assert.match(host.style.filter,/#e185ff/);
  renderer.renderUnit(host,unit);
  assert.equal(classes['ff-bound'],false);assert.equal(classes['ff-shocked'],true);
  assert.match(host.style.filter,/#8cdcff/);
  renderer.destroy();
});

function mockImageFactory(){return ()=>{const image={width:768,height:768,onload:null,onerror:null};Object.defineProperty(image,'src',{set(value){image.source=value;queueMicrotask(()=>value.includes('missing')?image.onerror?.():image.onload?.());},get(){return image.source;}});return image;};}
test('sheets load lazily, deduplicate concurrent requests, and bound decoded cache',async()=>{
  let manifestFetches=0;const loader=createAssetLoader({baseUrl:'https://assets.example/forge',manifestUrl:'https://assets.example/forge/manifest.json',maxSheets:2,imageFactory:mockImageFactory(),fetchImpl:async()=>{manifestFetches++;return {ok:true,json:async()=>({units:{rifleman:{tiers:{'1':spec}}}})};}});
  assert.equal(loader.stats.loads,0);const [a,b]=await Promise.all([loader.unit('rifleman',1),loader.unit('rifleman',1)]);assert.ok(a);assert.equal(a.image,b.image);assert.equal(loader.stats.loads,1);assert.equal(manifestFetches,1);
  await loader.loadImage('effects/a.webp');await loader.loadImage('effects/b.webp');assert.equal(loader.cacheSize,2);assert.equal(loader.stats.evictions,1);
  assert.equal(await loader.loadImage('units/missing.webp'),null);assert.equal(await loader.loadImage('units/missing.webp'),null);assert.equal(loader.stats.failures,1);
});

test('startup preloads every Cloudflare tier and art group once, waits for decode, and retains all graphics',async()=>{
  const paths=manifestImagePaths(ASSET_MANIFEST),requested=[],decoders=[],progress=[];
  assert.equal(paths.length,139);assert.equal(new Set(paths).size,139);
  for(const group of ['units','terrain','backgrounds','effects','ui'])assert.ok(paths.some(path=>path.startsWith(group+'/')));
  const loader=createAssetLoader({baseUrl:'https://forge-assets.test',maxSheets:2,imageFactory:()=>{
    const image={width:768,height:768,decode:()=>new Promise(resolve=>decoders.push(resolve))};
    Object.defineProperty(image,'src',{set(value){requested.push(value);queueMicrotask(()=>image.onload?.());}});return image;
  }});
  let finished=false;const startup=loader.preloadAll({concurrency:4,onProgress:value=>progress.push(value)}).then(value=>{finished=true;return value;});
  await new Promise(resolve=>setImmediate(resolve));assert.equal(requested.length,4);assert.equal(finished,false);assert.equal(loader.stats.loads,0);
  while(!finished){for(const resolve of decoders.splice(0))resolve();await new Promise(resolve=>setImmediate(resolve));}
  assert.deepEqual(await startup,{loaded:139,total:139});assert.equal(requested.length,139);assert.equal(loader.preloadedSize,139);
  assert.equal(progress.at(-1).loaded,139);assert.equal(progress.at(-1).completed,139);
  for(const path of paths)assert.ok(loader.peek(path),path);
  await loader.unit('rifleman',1);await loader.asset('ui','menu-background');
  assert.equal(requested.length,139,'opening menus or battles reuses retained decoded images');
});

test('strict preload rejects failed downloads or decodes and retry requests only the failed graphics',async()=>{
  const manifest={units:{rifleman:{tiers:{'1':{path:'units/good.webp'},'2':{path:'units/missing.webp'}}}},ui:{panel:'ui/panel.webp',alias:'ui/panel.webp'}},requested=[];
  let failing=true;
  const loader=createAssetLoader({baseUrl:'https://forge-assets.test',manifest,fetchImpl:async()=>({ok:false,status:404}),imageFactory:()=>{
    const image={width:768,height:768,decode:async()=>{if(failing&&image.source.endsWith('panel.webp'))throw new Error('Decode failed');}};
    Object.defineProperty(image,'src',{set(value){image.source=value;requested.push(value);queueMicrotask(()=>failing&&value.endsWith('missing.webp')?image.onerror?.():image.onload?.());}});return image;
  }});
  await assert.rejects(loader.preloadAll(),error=>{assert.deepEqual(error.paths.sort(),['ui/panel.webp','units/missing.webp']);return true;});
  assert.equal(loader.preloadedSize,1);failing=false;
  assert.deepEqual(await loader.preloadAll({retry:true}),{loaded:3,total:3});
  assert.equal(requested.filter(path=>path.endsWith('/good.webp')).length,1);
  assert.equal(requested.filter(path=>path.endsWith('/missing.webp')).length,2);
  assert.equal(requested.filter(path=>path.endsWith('/panel.webp')).length,2);
});

test('best-effort startup attempts every graphic and reports download, decode and timeout reasons',async()=>{
  const manifest={units:{},ui:{good:'ui/good.webp',missing:'ui/missing.webp',bad:'ui/bad.webp',slow:'ui/slow.webp'}},requested=[];
  let failing=true;
  const loader=createAssetLoader({baseUrl:'https://forge-assets.test',manifest,requestTimeout:15,fetchImpl:async()=>({ok:false,status:404,statusText:'Not Found'}),imageFactory:()=>{
    const image={width:768,height:768,decode:async()=>{
      if(failing&&image.source.endsWith('/bad.webp'))throw new Error('Unsupported image encoding');
      if(failing&&image.source.endsWith('/slow.webp'))await new Promise(()=>{});
    }};
    Object.defineProperty(image,'src',{set(value){image.source=value;if(!value)return;requested.push(value);queueMicrotask(()=>failing&&value.endsWith('/missing.webp')?image.onerror?.({message:'Image download failed'}):image.onload?.());}});return image;
  }});
  const report=await loader.preloadAll({allowFailures:true});
  assert.equal(report.loaded,1);assert.equal(report.completed,4);assert.equal(report.total,4);
  assert.deepEqual(new Set(requested),new Set(Object.values(manifest.ui).map(path=>'https://forge-assets.test/'+path)));
  const byPath=Object.fromEntries(report.failures.map(entry=>[entry.path,entry]));
  assert.equal(byPath['ui/missing.webp'].stage,'download');assert.equal(byPath['ui/missing.webp'].httpStatus,404);
  assert.equal(byPath['ui/missing.webp'].url,'https://forge-assets.test/ui/missing.webp');assert.match(byPath['ui/missing.webp'].probeMessage,/404 Not Found/);
  assert.equal(byPath['ui/bad.webp'].stage,'decode');assert.match(byPath['ui/bad.webp'].message,/Unsupported image encoding/);
  assert.equal(byPath['ui/slow.webp'].stage,'timeout');assert.equal(byPath['ui/slow.webp'].during,'decode');assert.match(byPath['ui/slow.webp'].message,/15 ms while decoding/);
  failing=false;const retried=await loader.preloadAll({retry:true,allowFailures:true});assert.equal(retried.loaded,4);assert.deepEqual(retried.failures,[]);
  assert.equal(requested.filter(url=>url.endsWith('/good.webp')).length,1,'successfully decoded images stay cached during retry');
});

test('cross-origin diagnostic failures preserve the actual browser message without inventing an HTTP status',async()=>{
  const loader=createAssetLoader({baseUrl:'https://forge-assets.test',manifest:{units:{},ui:{missing:'missing.webp'}},fetchImpl:async()=>{throw new TypeError('Failed to fetch');},imageFactory:mockImageFactory()});
  await loader.preloadAll({allowFailures:true});await new Promise(resolve=>setImmediate(resolve));
  assert.equal(loader.report.failures[0].httpStatus,undefined);assert.match(loader.report.failures[0].probeMessage,/Failed to fetch.*HTTP status is unavailable/);
});

test('best-effort preload reports an unavailable manifest without preventing startup',async()=>{
  const loader=createAssetLoader({baseUrl:'https://forge-assets.test',manifestUrl:'https://forge-assets.test/custom-manifest.json',fallbackManifest:null,fetchImpl:async()=>({ok:false,status:503,statusText:'Service Unavailable'})});
  const report=await loader.preloadAll({allowFailures:true});assert.equal(report.total,0);
  assert.equal(report.failures[0].stage,'manifest');assert.equal(report.failures[0].url,'https://forge-assets.test/custom-manifest.json');assert.match(report.failures[0].message,/HTTP 503 Service Unavailable/);
});

test('unconfigured or unavailable graphics gracefully keep legacy artwork',async()=>{
  let fetches=0;const disabled=createAssetLoader({fetchImpl:()=>{fetches++;throw new Error('Unexpected fetch');}});assert.equal(disabled.enabled(),false);assert.equal(await disabled.unit('rifleman',1),null);assert.equal(fetches,0);
  const failed=createAssetLoader({baseUrl:'https://assets.example/',manifestUrl:'https://assets.example/manifest.json',fallbackManifest:null,fetchImpl:async()=>({ok:false})});assert.equal(await failed.unit('rifleman',1),null);assert.equal(await failed.unit('golem',3),null);assert.equal(failed.stats.failures,1);
});

test('folder-only R2 uploads work without a remote manifest or CORS headers',async()=>{
  let fetches=0;const loader=createAssetLoader({baseUrl:'https://assets.example/forge/',imageFactory:mockImageFactory(),fetchImpl:async()=>{fetches++;throw new Error('No hosted manifest');}});
  const sheet=await loader.unit('rifleman',1);assert.ok(sheet);assert.equal(fetches,0);assert.equal(sheet.image.crossOrigin,undefined);assert.equal(sheet.spec.path,'units/rifleman-tier1.webp');assert.deepEqual(sheet.spec.origin,[64,120]);assert.equal(sheet.spec.sha256,ASSET_MANIFEST.units.rifleman.tiers['1'].sha256);
  const strict=createAssetLoader({baseUrl:'https://assets.example/forge/',imageFactory:mockImageFactory(),crossOrigin:'anonymous'});assert.equal((await strict.unit('rifleman',1)).image.crossOrigin,'anonymous');
  const custom=createAssetLoader({baseUrl:'https://assets.example/forge/',manifestUrl:'https://assets.example/manifest.json',imageFactory:mockImageFactory(),fetchImpl:async()=>({ok:false})});assert.ok(await custom.unit('golem',3));assert.equal(custom.stats.failures,1);
});

test('checked-in manifest covers all96 delivered sheets with valid action crops',()=>{
  assert.equal(Object.keys(ASSET_MANIFEST.units).length,32);const paths=new Set();
  for(const [key,unit] of Object.entries(ASSET_MANIFEST.units))for(const tier of ['1','2','3']){const sheet=unit.tiers[tier];paths.add(sheet.path);assert.equal(sheet.path,`units/${key}-tier${tier}.webp`);assert.equal(sheet.frames.length,36);for(const name of ['idle','move','attack','ability','hurt','death'])for(const frame of animationDefinition(sheet,name).frames)frameRectangle(sheet,frame,{width:sheet.width,height:sheet.height});}
  assert.equal(paths.size,96);assert.equal(ASSET_MANIFEST.terrain['contested-forge'].path,'terrain/contested-tiles.webp');assert.equal(ASSET_MANIFEST.ui['card-frame-vanir'].path,'ui/vanir-card-frame.webp');
});

test('Forge tiers and battle ranks stay separate and active matches block upgrades',()=>{
  const profile={forgeDust:450,troops:{rifleman:{forgeTier:1,cards:10,unlocked:true},golem:{forgeTier:2,cards:30,unlocked:true},railbreaker:{forgeTier:1,cards:20,unlocked:false}}};
  assert.equal(forgeEligibility(profile,'rifleman').available,true);assert.equal(forgeEligibility(profile,'rifleman',{active:true}).available,false);assert.equal(forgeEligibility(profile,'railbreaker').available,false);assert.equal(upgradeCount(profile),2);
  profile.troops.rifleman.battleRank=3;assert.equal(forgeEligibility(profile,'rifleman').tier,1);
  profile.troops.golem.forgeTier=3;assert.equal(forgeEligibility(profile,'golem').reason,'Elite tier reached.');
  profile.upgradeCosts={1:{cards:15,dust:90},2:{cards:45,dust:300}};assert.equal(forgeEligibility(profile,'rifleman').available,false);assert.equal(forgeEligibility(profile,'rifleman').cost.cards,15);
});
