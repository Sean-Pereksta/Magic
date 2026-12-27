// Integration through the real starting menu, browser crypto, Auth and Firestore.
// The only external files allowed are the same three public SDK modules as in
// storage.mjs. Set MONKEY_TRAILS_SDK_DIR to an offline copy of those modules.
const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict');
const {randomUUID}=require('node:crypto');
const {chromium}=require(process.env.MONKEY_TRAILS_PLAYWRIGHT||'playwright');
const root=path.resolve(__dirname,'../..');
let base;
const mime={'.html':'text/html','.mjs':'text/javascript','.js':'text/javascript','.css':'text/css','.webp':'image/webp','.svg':'image/svg+xml','.json':'application/json','.png':'image/png','.woff2':'font/woff2'};
const sdkSource=fs.readFileSync(path.join(__dirname,'storage.mjs'),'utf8');
const sdkRoot=sdkSource.match(/https:\/\/www\.gstatic\.com\/firebasejs\/[0-9.]+\//)[0];
const sdkFiles=new Map(),issues=[];
function host(env){
 const m=/^(127\.0\.0\.1|localhost):(\d+)$/.exec(process.env[env]||'');
 assert.ok(m,'A loopback emulator is required for '+env);
 return '127.0.0.1:'+m[2];
}
const auth=host('FIREBASE_AUTH_EMULATOR_HOST'),firestore=host('FIRESTORE_EMULATOR_HOST');
const clientConfig=`
 import {initializeApp} from '${sdkRoot}firebase-app.js';
 import {getAuth,connectAuthEmulator} from '${sdkRoot}firebase-auth.js';
 import {getFirestore,connectFirestoreEmulator} from '${sdkRoot}firebase-firestore.js';
 export const firebaseConfig={projectId:'demo-monkey-trails',appId:'demo-monkey-trails',apiKey:'demo-key'};
 const app=initializeApp(firebaseConfig);
 connectAuthEmulator(getAuth(app),'http://${auth}',{disableWarnings:true});
 connectFirestoreEmulator(getFirestore(app),'127.0.0.1',${Number(firestore.split(':')[1])});`;
async function sdk(){
 for(const key of ['app','auth','firestore']){
   const filename='firebase-'+key+'.js',url=sdkRoot+filename;
   const local=process.env.MONKEY_TRAILS_SDK_DIR;
   if(local)sdkFiles.set(url,fs.readFileSync(path.join(local,filename),'utf8'));
   else {
     const response=await fetch(url,{signal:AbortSignal.timeout(30000),redirect:'error'});
     if(!response.ok)throw Error('Could not load '+filename);
     sdkFiles.set(url,await response.text());
   }
 }
}
async function device(browser){
 const ctx=await browser.newContext({viewport:{width:390,height:844},hasTouch:true,isMobile:true,serviceWorkers:'block'});
 await ctx.route('**/*',route=>{
  const req=route.request(),url=new URL(req.url());
  if(url.origin===base&&url.pathname==='/game/monkey-trails.html')return route.continue();
  if(url.origin==='http://'+auth||url.origin==='http://'+firestore)return route.continue();
  const js=body=>route.fulfill({body,contentType:'text/javascript',headers:{'access-control-allow-origin':'*'}});
  if(sdkFiles.has(url.href))return js(sdkFiles.get(url.href));
  if(url.origin!==base){
    if(/(googleapis\.com|firebaseio\.com|firebaseapp\.com)$/.test(url.hostname))issues.push('Unexpected request blocked: '+url.hostname);
    return route.abort();
  }
  if(url.pathname==='/hub/play-signal.mjs')return js('// Analytics disabled for isolated test');
  if(url.pathname==='/lobby/firebase-config.mjs')return js(clientConfig);
  const file=path.resolve(root,'.'+decodeURIComponent(url.pathname));
  if(!file.startsWith(root+path.sep)||!fs.existsSync(file)||!fs.statSync(file).isFile())return route.abort();
  if(url.pathname==='/game/monkey-trails/app.mjs'){
   // Only this intercepted response has a probe. Do not expose it in the game.
   return js(fs.readFileSync(file,'utf8')+'\nObject.defineProperty(window,"__trailProbe",{get:()=>({C,vault,state,busy,social,checkpoint,walking,render})});');
  }
  return route.fulfill({path:file,contentType:mime[path.extname(file)]||'application/octet-stream'});
 });
 const p=await ctx.newPage();p.setDefaultTimeout(22000);
 p.on('pageerror',e=>issues.push(e.message.slice(0,240)));
 if(process.env.MONKEY_TRAILS_TEST_LOG){
   p.on('requestfailed',r=>{const u=new URL(r.url());console.log('failed',u.origin,u.pathname.slice(0,95),r.failure()?.errorText);});
   p.on('console',m=>{if(m.type()==='error'||m.type()==='warning')console.log(m.type(),m.text().replaceAll(/\?[^\s"']+/g,'').slice(0,400));});
 }
 await p.goto(base+'/game/monkey-trails.html');
 await p.waitForFunction(()=>!!window.__trailProbe);
 return p;
}
async function enter(p,name,password,create){
 await p.locator('[data-action=welcome-'+(create?'new':'continue')+']').click();
 if(create)await p.locator('[data-starter=langur]').click();
 await p.fill('#creature-name',name);await p.fill('#creature-password',password);
 await p.locator('[id=remember-account]').check();
 await p.locator('#save-form [value='+(create?'create':'open')+']').click();
 await p.locator('#game').waitFor({state:'visible'});
 await p.waitForFunction(()=>!window.__trailProbe.busy);
 await p.waitForFunction(()=>['ready','error','offline'].includes(window.__trailProbe.social.model.status));
 const model=await p.evaluate(()=>{const {social}=window.__trailProbe;return {status:social.model.status,message:social.model.error,uid:social.model.me?.uid};});
 if(model.status!=='ready'){
  const status=await p.evaluate(async()=>{try{
    const {connectFirebase}=await import('/game/monkey-trails/storage.mjs');
    const {context}=await connectFirebase();
    return {signedIn:!!context.auth.currentUser,save:document.querySelector('#save-status').textContent};
  }catch(e){return {error:e.message,code:e.code};}});
  console.log('Browser connection diagnostics',status,issues);
 }
 assert.equal(model.status,'ready',model.message);
 assert.ok(model.uid);
 return model.uid;
}
async function run(){
 await sdk();
 const chrome=await chromium.launch({headless:true,executablePath:process.env.MONKEY_TRAILS_BROWSER_EXECUTABLE||process.env.MONKEY_TRAILS_CHROME||undefined});
 // Give Chrome an actual loopback document address, including for the
 // emulator's streaming transport and local network permission checks.
 const server=require('node:http').createServer((req,res)=>{
   if(req.url!=='/game/monkey-trails.html'){res.writeHead(404);res.end();return;}
   res.setHeader('content-type','text/html; charset=utf-8');
   res.end(fs.readFileSync(path.join(root,'game','monkey-trails.html')));
 });
 try{
  await new Promise((resolve,reject)=>server.once('error',reject).listen(0,'127.0.0.1',resolve));
  base='http://127.0.0.1:'+server.address().port;
  const name='Lagoon '+randomUUID().slice(0,7),phrase=randomUUID();
  const a=await device(chrome);
  const uidA=await enter(a,name,phrase,true);
  const written=await a.evaluate(async()=>{
   const {C,state,vault,checkpoint}=window.__trailProbe;
   const [J,W,T]=await Promise.all(['journeys','workshop','trail-ledger'].map(id=>import('/game/monkey-trails/'+id+'.mjs')));
   const feet=650;C.advance(state,feet*C.FEET,feet*C.FEET,0);
   C.advance(state,125*C.FEET,0,125*C.FEET);
   const station=J.journeyBook(state)[0].id;
   J.claimDestination(state,station,0,0);
   const id=W.RELICS[0].id;
   W.makeRecipe(state,{id,wear:state.run.monkey.id,sequence:W.recipe(state,id).sequence});
   T.earnSeeds(state,5);T.purchaseRoot(state,T.ROOTS[0].id,0);
   await checkpoint(true);
   if(!await vault.flushCloud({timeoutMs:16000}))throw Error('No cloud acknowledgement: '+document.querySelector('#save-status').innerText);
   return {distance:state.run.distance,revision:vault.base,feedback:document.querySelector('#save-status').textContent,uid:vault.adapter.context.auth.currentUser.uid};
  });
  assert.equal(written.uid,uidA);
  assert.ok(written.revision>=2);
  assert.ok(Math.abs(written.distance-775*.3048)<.01);
  assert.match(written.feedback,/cloud synced/i);
  console.log('PASS browser sign-in, social registration, mixed tracked distance, recipe, upgrade and sync indicator');
  const b=await device(chrome);
  const uidB=await enter(b,name,phrase,false);
  assert.notEqual(uidB,uidA);
  const read=await b.evaluate(async()=>{
    const {state,vault,social}=window.__trailProbe;
    const T=await import('/game/monkey-trails/trail-ledger.mjs');
    return {version:social.store.combatVersion,rank:T.career(state).rank,distance:state.run.distance,
      species:state.run.monkey.species,relic:state.run.monkey.trailRelic?.level,revision:vault.base};
  });
  assert.equal(read.distance,written.distance);
  assert.equal(read.species,'langur');assert.equal(read.rank,1);assert.equal(read.relic,1);
  assert.ok(read.revision>=written.revision);
  assert.equal(read.version,(await import('./social-store.mjs')).PUBLISHED_COMBAT_VERSION);
  await b.reload();await b.locator('#reopen-account').click();
  await b.locator('#game').waitFor({state:'visible'});
  await b.waitForFunction(()=>window.__trailProbe.social.model.status==='ready');
  assert.equal(await b.evaluate(()=>window.__trailProbe.social.model.me.uid),uidB);
  assert.equal(await b.evaluate(()=>window.__trailProbe.state.run.distance),written.distance);
  console.log('PASS second browser restore and remembered key after reload, original profile on same device');
  assert.deepEqual(issues,[]);
 }finally{server.close();await chrome.close();}
}
run().catch(e=>{console.error(e);process.exitCode=1;});
