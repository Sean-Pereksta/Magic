// Actual hub and launcher with deterministic Firebase fixtures. No production writes.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import http from 'node:http';
import {fileURLToPath,pathToFileURL} from 'node:url';
const browserModule=process.env.PLAYWRIGHT_MODULE||'playwright';
const {chromium}=await import(path.isAbsolute(browserModule)?pathToFileURL(browserModule).href:browserModule);
const root=path.resolve(fileURLToPath(new URL('../..',import.meta.url)));
const allGameKeys=Object.keys(JSON.parse(fs.readFileSync(path.join(root,'lobby/assets/game-artwork.json'),'utf8')).games);
const lobbyPage=fs.readFileSync(path.join(root,'lobby/lobby.html'),'utf8');
const exclusions=/const hiddenGameKeys=new Set\((\[[\s\S]*?\])\);/;
const hiddenKeys=new Set(JSON.parse(lobbyPage.match(exclusions)[1]));
const expectedGameKeys=allGameKeys.filter(key=>!hiddenKeys.has(key));
const expectedGameCount=expectedGameKeys.length;
const firebase=String.raw`
const fixture=globalThis.__fixture,clean=value=>JSON.parse(JSON.stringify(value));
const snap=ref=>({ref,metadata:{hasPendingWrites:false},id:ref.path.split('/').at(-1),exists:()=>Object.hasOwn(fixture.data,ref.path),data:()=>clean(fixture.data[ref.path])});
const matches=(data,f)=>{if(f.kind!=='where')return true;const value=data[f.field];if(f.operator==='==')return value===f.value;if(f.operator==='array-contains')return(value||[]).includes(f.value);return true;};
const list=ref=>{const docs=Object.keys(fixture.data).filter(key=>key.startsWith(ref.path+'/')&&key.split('/').length===ref.path.split('/').length+1).map(key=>snap({path:key})).filter(doc=>(ref.filters||[]).every(f=>matches(doc.data(),f)));return{docs,empty:!docs.length,size:docs.length,forEach:fn=>docs.forEach(fn),docChanges:()=>[]};};
const emit=()=>{for(const item of fixture.listeners)queueMicrotask(()=>item.fn(item.ref.kind==='doc'?snap(item.ref):list(item.ref)));};
export const documentId=()=>'__name__',startAfter=()=>({}),endBefore=()=>({}),limitToLast=()=>({});
export const initializeApp=()=>({}),getFirestore=()=>({});
const auth={currentUser:{uid:'fixture-user',isAnonymous:!fixture.user,emailVerified:!!fixture.user,getIdTokenResult:async()=>({claims:{}})}};
const unused=async()=>{throw Error('Unexpected account operation')};
export const signInWithEmailAndPassword=unused,createUserWithEmailAndPassword=unused,sendEmailVerification=unused,sendPasswordResetEmail=unused,signOut=unused,EmailAuthProvider={},reauthenticateWithCredential=unused;
export const getAuth=()=>auth,signInAnonymously=async()=>({user:auth.currentUser});
export const onAuthStateChanged=(_auth,fn)=>{queueMicrotask(()=>fn(auth.currentUser));return()=>{};};
export const collection=(_db,...p)=>({kind:'collection',path:p.join('/')}),doc=(_db,...p)=>({kind:'doc',path:p.join('/')});
export const query=(ref,...filters)=>({...ref,filters}),where=(field,operator,value)=>({kind:'where',field,operator,value});
export const limit=value=>({kind:'limit',value}),orderBy=(field,direction)=>({kind:'order',field,direction});
export const serverTimestamp=()=>Date.now(),increment=value=>({__increment:value});
export const getDoc=async ref=>snap(ref),getDocFromServer=getDoc,getDocs=async ref=>list(ref),getCountFromServer=async ref=>({data:()=>({count:list(ref).size})});
function put(ref,patch,merge=true){const prior=fixture.data[ref.path]||{},next=merge?{...prior}:{};for(const[key,value]of Object.entries(patch))next[key]=value?.__increment?Number(prior[key]||0)+value.__increment:value;fixture.data[ref.path]=clean(next);emit();}
export const setDoc=async(ref,patch,options)=>put(ref,patch,!!options?.merge),updateDoc=async(ref,patch)=>put(ref,patch);
export const addDoc=async(ref,value)=>{const target={kind:'doc',path:ref.path+'/created-'+(++fixture.sequence)};put(target,value,false);return{...target,id:target.path.split('/').at(-1)};};
export const deleteDoc=async ref=>{delete fixture.data[ref.path];emit();};
export const onSnapshot=(ref,fn,third)=>{if(typeof fn!=='function')fn=third;const item={ref,fn};fixture.listeners.push(item);queueMicrotask(()=>fn(ref.kind==='doc'?snap(ref):list(ref)));return()=>{fixture.listeners=fixture.listeners.filter(x=>x!==item);};};
export const runTransaction=async(_db,fn)=>fn({get:getDoc,update:(ref,patch)=>put(ref,patch),set:(ref,patch)=>put(ref,patch),delete:ref=>{delete fixture.data[ref.path];emit();}});
export const writeBatch=()=>({delete:ref=>{delete fixture.data[ref.path];},commit:async()=>emit()});
`;
const mime={'.mp4':'video/mp4','.vtt':'text/vtt','.html':'text/html','.js':'text/javascript','.mjs':'text/javascript','.css':'text/css','.png':'image/png','.webp':'image/webp','.svg':'image/svg+xml'};
const server=http.createServer((req,res)=>{
  const name=path.resolve(root,'.'+decodeURIComponent(new URL(req.url,'http://fixture').pathname));
  if(!name.startsWith(root+path.sep)||!fs.existsSync(name)||!fs.statSync(name).isFile()){res.writeHead(404);return res.end('Not found');}
  res.setHeader('content-type',mime[path.extname(name)]||'application/octet-stream');res.end(fs.readFileSync(name));
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const origin=`http://127.0.0.1:${server.address().port}`;
const browser=await chromium.launch({headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{})});
const checks=[],contexts=[],errors=[];
const check=(message,value=true)=>{assert.ok(value,message);checks.push(message);};
const lobbyDocuments='projects/magic-servers-1ca0c/databases/(default)/documents';
const fixtureHostId='90000000-0000-4000-9000-000000000001';
const managedRooms={
  acornrally:{title:'Acorn Rally',name:'Forest Racers',phase:'racing',players:4},
  bannerlands:{title:'Bannerlands',name:'Castle Watch',phase:'waiting',players:2},
  trashtactics:{title:'Trash Tactics',name:'Scrap Crew',phase:'playing',players:3},
  lastsignal:{title:'Last Signal',name:'Northern Beacon',phase:'finished',players:1},
  cat:{title:'Cat & Mouse',name:'Cheese Brigade',phase:'waiting',players:5}
};
const roomOrigin=game=>'https://arcade-fixture-'+game+'.trycloudflare.com';
function managedListingResponse(game){
  const room=managedRooms[game];
  const acorn=game==='acornrally';
  const collection=acorn?'acornRallyLobbies':'managedGameDirectories/'+game+'/lobbies';
  const now=Date.now();
  return [{document:{name:lobbyDocuments+'/'+collection+'/1234',fields:{
    ownerUid:{stringValue:'fixture-host'},hostId:{stringValue:fixtureHostId},
    name:{stringValue:room.name},visibility:{stringValue:'public'},phase:{stringValue:room.phase},
    origin:{stringValue:roomOrigin(game)},joinUrl:{stringValue:roomOrigin(game)+(acorn?'/?room=join':'/__catnmice/join')},
    players:{integerValue:String(room.players)},capacity:{integerValue:'8'},queued:{integerValue:'0'},
    joinable:{booleanValue:room.phase==='waiting'},
    updatedAt:{timestampValue:new Date(now).toISOString()},expiresAt:{timestampValue:new Date(now+90000).toISOString()}
  }}}];
}
async function open({legacy=[],width=1440,user='',saved='discover',recent=[],favorites=[],reduced=false,missingArt=false,missingCatalog=false,failedArcadeUpgrade=false,missingFirebase=false,liveDirectory=false,query=''}={}){
  const context=await browser.newContext({viewport:{width,height:1000},reducedMotion:reduced?'reduce':'no-preference'});contexts.push(context);context.setDefaultTimeout(12000);
  await context.addInitScript(({user,saved,recent,favorites})=>{
    globalThis.__fixture={user,data:{'factionForgeAccounts/fixture-user':{uid:'fixture-user',username:'Tester',verified:true},'users/Tester':{username:'Tester',displayName:'Tester',chatAuthUid:'fixture-user',favoriteGames:favorites,recentlyPlayed:recent,gamePlayCounts:{warrealms:99,cat:20}},'users/Friend':{username:'Friend'},'gameStats/warrealms':{plays:99},'gameStats/cat':{plays:20},'lobbies/friend-room':{name:'Friend room',gameType:'cat',status:'waiting',players:['Friend'],host:'Friend',visibility:'public',createdAt:Date.now()}},listeners:[],sequence:0};
    localStorage.setItem('gh.lastTab',saved);localStorage.setItem('gh.profilePromptSeen','1');localStorage.setItem('gh.recentGames',JSON.stringify(recent));localStorage.setItem('gh.favorites',JSON.stringify(favorites));if(user)localStorage.setItem('gh.username',user);
  },{user,saved,recent,favorites});
  await context.route('**/*',route=>{
    const request=route.request(),url=new URL(request.url());
    if(url.hostname==='www.gstatic.com'&&url.pathname.includes('/firebasejs/'))return missingFirebase?route.abort():route.fulfill({contentType:'text/javascript',body:firebase});
    if(liveDirectory&&url.hostname==='firestore.googleapis.com'&&url.pathname.startsWith('/v1/'+lobbyDocuments)){
      const headers={'access-control-allow-origin':'*','access-control-allow-headers':'content-type'};
      if(request.method()==='OPTIONS')return route.fulfill({status:204,headers});
      const game=url.pathname==='/v1/'+lobbyDocuments+':runQuery'?'acornrally':url.pathname.match(/\/managedGameDirectories\/([a-z]+):runQuery$/)?.[1];
      return game&&Object.hasOwn(managedRooms,game)?route.fulfill({headers,json:managedListingResponse(game)}):route.abort();
    }
    if(liveDirectory&&url.origin===roomOrigin('bannerlands')){
      if(url.pathname==='/__catnmice/status')return route.fulfill({headers:{'access-control-allow-origin':'*'},json:{
        game:'bannerlands',hostId:fixtureHostId,visibility:'public',phase:'waiting',players:2,capacity:8,queued:0,joinable:true
      }});
      if(url.pathname==='/__catnmice/join')return route.fulfill({contentType:'text/html',body:'<main id="launched">Matched server reached</main>'});
    }
    if(url.origin!==origin)return route.abort();
    // Exercise retired routes in isolated fixtures while testing the public library as served.
    if(legacy.length&&url.pathname==='/lobby/lobby.html'){
      const keys=JSON.stringify([...hiddenKeys].filter(k=>!legacy.includes(k)));
      return route.fulfill({contentType:'text/html',body:lobbyPage.replace(exclusions,'const hiddenGameKeys=new Set('+keys+');')});
    }
    if(missingCatalog&&url.pathname==='/lobby/lobby-catalog-organization.js')return route.abort();
    if(failedArcadeUpgrade&&url.pathname==='/lobby/lobby-arcade.js')return route.fulfill({contentType:'text/javascript',body:fs.readFileSync(path.join(root,'lobby/lobby-arcade.js'),'utf8')+'\nglobalThis.GameHubArcade={...globalThis.GameHubArcade,upgradeHtml(){throw new Error("Fixture: arcade transformation unavailable");}};'});
    if(url.pathname.startsWith('/game/')&&(/\.html$/.test(url.pathname)||url.pathname.endsWith('/')))return route.fulfill({contentType:'text/html',body:'<!doctype html><title>Launched</title><main id="launched">Game route reached</main>'});
    if(missingArt&&/\.(png|webp|jpe?g|svg)$/.test(url.pathname))return route.abort();
    return route.continue();
  });
  const page=await context.newPage();page.on('pageerror',error=>errors.push(error.message));
  await page.goto(origin+'/lobby/lobby.html'+query);
  if(missingFirebase)await page.locator('#live-lobbies').waitFor();
  else await page.locator('#cnmFlagshipGrid .game-card').nth(5).waitFor({state:'attached'});
  if(!missingFirebase&&!failedArcadeUpgrade)await page.locator('.nx-hero').waitFor({state:'attached',timeout:5000});
  if(user)await page.waitForFunction(()=>document.getElementById('accountButtonText').textContent==='Tester');
  return page;
}
async function nav(page,view){
  const selector=await page.locator('.main-nav').isVisible()?'.main-nav':'.mobile-nav';
  if(await page.locator('.nx-more [data-view="'+view+'"]').count()){
    await page.locator('.nx-menu').click();
    await page.locator('.nx-more [data-view="'+view+'"]').click();
  }else await page.locator(selector+' [data-view="'+view+'"]').click();
  await page.locator('#view-'+view+'.active').waitFor();
}
async function keys(page){return page.locator('#singleGameGrid .game-card').evaluateAll(cards=>cards.map(card=>card.dataset.gameKey));}
async function checkHostRoute(page, link, destination){
  const url=new URL(destination,origin).href;
  await page.route(target=>target.href===url,route=>route.fulfill({
    contentType:'text/html',body:'<!doctype html><title>Hosting</title><main id="launched">Hosting route reached</main>'
  }));
  assert.equal(await link.getAttribute('href'),destination);
  await Promise.all([page.waitForURL(url),link.click()]);
  await page.locator('#launched').waitFor();
  await page.goBack();
}
try{
  let page=await open();
  check('New spotlight uses Cat & Mouse and the current registry',await page.locator('.nx-hero[data-scene="cat"]').isVisible()&&await page.locator('.nx-tile').count()===5&&await page.locator('.nx-tile[data-game-key="falsewake"]').isVisible());
  const trailer=page.locator('#cnmFlagshipGrid [data-game-key="apestogetherstrong"] .watch-trailer');
  check('Discover offers the Apes trailer without preloading the movie',
    await trailer.isVisible() && await page.evaluate(()=>!performance.getEntriesByType('resource').some(r=>r.name.endsWith('.mp4'))));
  await trailer.focus();await page.keyboard.press('Enter');
  const player=page.locator('dialog.game-trailer[open] video');
  await player.waitFor();
  check('Trailer plays in place with controls and subtitles',
    await player.evaluate(v=>v.controls&&v.playsInline&&v.src.endsWith('/apes-together-strong.mp4')&&v.textTracks.length===1));
  await page.keyboard.press('Escape');
  await page.locator('dialog.game-trailer').waitFor({state:'detached'});
  check('Closing the player restores focus without launching the game',
    await trailer.evaluate(el=>el===document.activeElement));
  await page.locator('#cnmCreateProfile').click();await page.locator('#createPane').waitFor();
  await page.keyboard.press('Escape');await page.locator('.nx-x').click();
  check('Guest invitation is dismissible',!await page.locator('#cnmProfileOffer').isVisible());
  await page.locator('.nx-controls button').last().click();
  check('Next spotlight changes the visible game',await page.locator('.nx-hero[data-scene="theinstitute"]').isVisible());
  await page.locator('.nx-dots [aria-label^="Show Bannerlands"]').click();
  check('Carousel dots can select Bannerlands directly',await page.locator('.nx-hero[data-scene="bannerlands"]').isVisible());
  const spotlight=page.locator('.nx-play [data-choose-mode]');
  await spotlight.click();
  check('Spotlight opens the available play modes',await page.locator('.nx-play dialog[open] [data-game-action="single"]').isVisible());
  await page.keyboard.press('Escape');
  check('Escape returns focus to Play',await spotlight.evaluate(node=>node===document.activeElement));
  await page.locator('.nx-tile[data-game-key="falsewake"] .nx-tile-action').click();
  const wake=page.locator('#nxGame [data-game-key="falsewake"]');
  check('False Wake offers solo, create and find',await wake.locator('[data-game-action="single"]').isVisible()&&await wake.locator('[data-game-action="lobby"]').isVisible()&&await wake.locator('[data-game-action="rooms"]').isVisible());
  await wake.locator('.watch-trailer').click();
  await player.waitFor();
  check('False Wake trailer includes captions',await player.evaluate(v=>v.src.endsWith('/false-wake.mp4')&&v.textTracks.length===1));
  await page.keyboard.press('Escape');
  await page.locator('dialog.game-trailer').waitFor({state:'detached'});
  check('Escape returns to the open False Wake card',await wake.locator('.watch-trailer').evaluate(el=>el===document.activeElement));
  await page.keyboard.press('Escape');
  await page.locator('.nx-tile-action').first().click();
  check('Featured actions keep the catalog host link',await page.locator('#nxGame [data-game-key="bannerlands"] a[href*="host=1"]').count()===1);
  await page.keyboard.press('Escape');
  await nav(page,'rankings');await page.locator('#view-rankings button').first().waitFor({state:'attached'});
  await nav(page,'forum');await page.locator('#view-forum button').first().waitFor({state:'attached'});
  await page.context().close();

  page=await open({user:'Tester',query:'?game=falsewake#multiplayer'});
  await page.locator('#view-multiplayer.active').waitFor();
  await page.reload();
  await page.locator('#view-multiplayer.active').waitFor();
  await page.waitForFunction(()=>document.getElementById('lobbyGameFilter').value==='falsewake');
  await page.locator('#openCreateLobby').click();
  check('Waiting rooms retains False Wake on refresh and defaults to Rush hour',await page.locator('#newLobbyGame').inputValue()==='falsewake'&&await page.locator('#falseWakeTraffic').inputValue()==='288');
  await page.context().close();

  for(const [width,height] of [[360,440],[1280,470]]){
    page=await open({width,reduced:true});
    await page.setViewportSize({width,height});
    await page.locator('#cnmCreateProfile').click();
    const jump=page.locator('#accountScroll');
    await jump.click();
    await page.locator('#accountScroll[data-end="true"]').waitFor();
    await jump.click();
    await page.waitForFunction(()=>document.getElementById('accountBody').scrollTop===0);
    check(`${width}x${height} More and Top work without a scroll wheel`);
    await page.locator('#createEmail').hover();
    // Playwright clicks auto-scroll even overflow:hidden containers. Test real
    // scrolling and hit-test both ends of each button before clicking it.
    const scrollToActions=async selectors=>{
      await page.mouse.wheel(0,1200);
      await page.waitForFunction(ids=>ids.every(id=>{
        const button=document.querySelector(id);
        const {left,right,top,bottom}=button.getBoundingClientRect();
        return [top+3,bottom-3].every(y=>button.contains(document.elementFromPoint((left+right)/2,y)));
      }),selectors);
    };
    await scrollToActions(['#createSubmit','#accountGuest','#accountModal .modal-close']);
    check(`${width}×${height} can scroll to signup and guest actions`);
    await page.locator('#createConfirm').focus();
    await page.keyboard.press('Tab');
    check(`${width}×${height} keyboard reaches signup after password confirmation`,await page.locator('#createSubmit:focus').count()===1);
    await page.locator('#createEmail').fill('signup@example.test');
    await page.locator('#createPassword').fill('different from confirmation');
    await page.locator('#createConfirm').fill('mismatched fixture');
    await page.locator('#createSubmit').click();
    check(`${width}x${height} password mismatch is visible`,await page.locator('#accountMessage.error').evaluate(node=>{
      const box=node.getBoundingClientRect(),body=node.closest('.modal-body').getBoundingClientRect();
      return node.textContent.length>0&&box.top>=body.top&&box.bottom<=body.bottom;
    }));
    await page.locator('#accountModal .account-note summary').click();
    await scrollToActions(['#accountGuest']);
    await page.locator('#accountGuest').click();
    await page.locator('#accountModal').waitFor({state:'hidden'});
    check(`${width}×${height} guest exit remains reachable after expanding account help`);
    await page.context().close();
  }

  page=await open({saved:'singleplayer'});
  await page.locator('#singleGameGrid .game-card').nth(expectedGameCount-1).waitFor({state:'attached'});
  check('every listed game remains available',(await keys(page)).length===expectedGameCount);
  check('Every library tile has one Play control',await page.locator('#singleGameGrid .game-card').evaluateAll(cards=>cards.every(card=>{
    const controls=card.querySelectorAll('.game-actions > :is(button,a)');
    return controls.length===1&&controls[0].textContent==='Play'&&!card.querySelector('dialog[open]');
  })));
  const full=await keys(page);
  check('public catalog keys match artwork after exclusions',JSON.stringify([...full].sort())===JSON.stringify([...expectedGameKeys].sort()));
  const hostRoutes={
    bannerlands:'https://sean-pereksta.github.io/Truth/games/bannerlands/?host=1',
    cat:'/game/catandmouse/edition/?host=1',
    trashtactics:'/game/trash-tactics/?online=1&host=1'
  };
  for(const [game, destination] of Object.entries(hostRoutes)){
    await page.locator(`#singleGameGrid [data-game-key="${game}"] [data-choose-mode]`).click();
    const host=page.locator(`#singleGameGrid [data-game-key="${game}"]`).getByRole('link', {name:/Host Lobby/});
    await checkHostRoute(page, host, destination);
    check(`${game}: Arcade Host Lobby opens the game's hosting screen`);
  }
  check('retired cards remain off the public shelf',!full.some(k=>hiddenKeys.has(k)));
  await page.context().close();
  const legacyFilters=['flag','balatle','mtgcatalog','versemem','pdfreader','fantasyfootball'];
  page=await open({saved:'singleplayer',legacy:legacyFilters});
  const filterCount=expectedGameCount+legacyFilters.filter(k=>hiddenKeys.has(k)).length;
  await page.locator('#gameStatus').selectOption('prototype');
  check('Experimental filter reveals actual prototype cards',await page.locator('#singleGameGrid .game-card').evaluateAll(cards=>cards.length>0&&cards.every(card=>card.dataset.catalogStatus==='prototype'&&card.getClientRects().length>0)));
  await page.locator('#gameStatus').selectOption('tools');
  check('Tools filter includes all five tools',(await keys(page)).length===5&&(await keys(page)).includes('mtgcatalog'));
  await page.locator('#gameMode').selectOption('multi');
  check('combined unsupported mode and status produces a useful empty state',(await keys(page)).length===0&&(await page.locator('#singleGameGrid').innerText()).length>20);
  check('result count announces zero matches',/\b0\b/.test(await page.locator('#gameResultCount').innerText()));
  await page.locator('#clearGameFilters').click();
  check('Clear restores every game and resets status/mode/genre/search',(await keys(page)).length===filterCount&&await page.locator('#gameStatus').inputValue()==='all'&&await page.locator('#gameMode').inputValue()==='all'&&await page.locator('#gameSearch').inputValue()==='');
  await page.locator('#gameStatus').selectOption('playable');
  check('In production remains discoverable',await page.locator('#singleGameGrid .game-card').evaluateAll(cards=>cards.length>0&&cards.every(card=>card.dataset.catalogStatus==='playable')));
  await page.locator('#gameStatus').selectOption('showcase');
  check('Complete filter matches editorial status',await page.locator('#singleGameGrid .game-card').evaluateAll(cards=>cards.length>0&&cards.every(card=>card.dataset.catalogStatus==='showcase')));
  await page.locator('#clearGameFilters').click();await page.locator('#gameSort').selectOption('title');
  const titles=await page.locator('#singleGameGrid .game-name').allTextContents();
  check('title sort is honored across development statuses',titles.every((title,index)=>index===0||titles[index-1].replace(/\s*\(Incomplete\)\s*/gi,' ').trim().localeCompare(title.replace(/\s*\(Incomplete\)\s*/gi,' ').trim())<=0));
  check('all three original downloads and NFL Radio retain their exact targets',JSON.stringify(await page.locator('#singleGameGrid .download-game-btn').evaluateAll(links=>links.map(link=>link.getAttribute('href')).sort()))===JSON.stringify(['/game/apes-together-strong.html','/game/hearthmouse/Hearthmouse-Browser.zip','/game/ironfield/IRONFIELD.html','/game/nfl-radio/NFL-Radio.apk?v=2'].sort()));
  await page.locator('#gameMode').selectOption('multi');
  await page.locator('#categoryPills .category-btn').filter({hasText:/^Strategy$/}).click();
  check('genre and multiplayer filters combine',(await keys(page)).includes('chesswarlord')&&!(await keys(page)).includes('arcanewilds')&&!(await keys(page)).includes('cat'));
  check('active filters are visible',(await page.locator('#gameActiveFilters').innerText()).trim().length>0);
  await nav(page,'discover');await nav(page,'singleplayer');
  check('returning to library retains the displayed genre filter',(await page.locator('#gameActiveFilters').innerText()).includes('Strategy'));
  await page.locator('#gameSearch').fill('Chess Warlord');check('name search combines with active filters',(await keys(page)).join(',')==='chesswarlord');
  await page.locator('#clearGameFilters').click();check('clear keeps selected sort',await page.locator('#gameSort').inputValue()==='title');
  await page.locator('#gameSearch').fill('unmatched-search-87269');check('no results includes a clear next action',await page.locator('#singleGameGrid button,#singleGameGrid a').count()>0);
  await page.context().close();

  const crossingUrl='https://sean-pereksta.github.io/Truth/games/operation-whiskerfall/crossing.html';
  const bannerlandsUrl='https://sean-pereksta.github.io/Truth/games/bannerlands/';
  const rallyUrl='https://sean-pereksta.github.io/Truth/games/acorn-rally/';
  const atlasUrl='https://sean-pereksta.github.io/Truth/games/critter-atlas/';
  for(const [width,mode,genre,title,key,cover,button,target] of [
    [360,'single','Strategy','Bannerlands · The War of Crowns','bannerlands','bannerlands-v2.webp','Play in Browser',bannerlandsUrl],
    [1440,'single','Strategy','Bannerlands · The War of Crowns','bannerlands','bannerlands-v2.webp','Play in Browser',bannerlandsUrl],
    [360,'multi','Racing','Acorn Rally','acornrally','acorn-rally-v2.webp','Multiplayer',rallyUrl+'?room=join'],
    [1440,'single','Racing','Acorn Rally','acornrally','acorn-rally-v2.webp','Play in Browser',rallyUrl],
    [360,'single','Adventure','Operation Whiskerfall · The Last Train Home','operationwhiskerfall','operation-whiskerfall-v3.webp','Play Solo / Local Co-op',crossingUrl],
    [1440,'single','Adventure','Operation Whiskerfall · The Last Train Home','operationwhiskerfall','operation-whiskerfall-v3.webp','Play Solo / Local Co-op',crossingUrl],
    [360,'single','Adventure','Monkey Trails · Wild Companions','monkeytrails','monkeytrails-orchard.webp','Play',origin+'/game/monkey-trails.html'],
    [1440,'single','Adventure','Monkey Trails · Wild Companions','monkeytrails','monkeytrails-orchard.webp','Play',origin+'/game/monkey-trails.html'],
    [360,'single','Action','False Wake','falsewake','false-wake.webp','Play Solo / Local Co-op',origin+'/game/false-wake/index.html'],
    [1440,'single','Action','False Wake','falsewake','false-wake.webp','Play Solo / Local Co-op',origin+'/game/false-wake/index.html'],
    [360,'single','Adventure','Critter Atlas','critteratlas','critter-atlas-v2.webp','Play',atlasUrl],
    [1440,'single','Adventure','Critter Atlas','critteratlas','critter-atlas-v2.webp','Play',atlasUrl],
  ]){
    page=await open({width,saved:'singleplayer',legacy:key==='critteratlas'?[key]:[]});
    await page.locator('#gameMode').selectOption(mode);
    await page.locator('#categoryPills').getByRole('button',{name:genre,exact:true}).click();
    await page.locator('#gameSearch').fill(title);
    assert.deepEqual(await keys(page),[key]);
    const card=page.locator(`#singleGameGrid [data-game-key="${key}"]`);
    const image=card.locator('.game-art img').first();
    await image.scrollIntoViewIfNeeded();
    await image.evaluate(img=>img.decode());
    check(width+'px '+title+' tile has its own loaded artwork',await image.evaluate((img,file)=>img.naturalWidth>0&&img.currentSrc.includes(file),cover));
    check(width+'px '+title+' card keeps its accessible favorite button',await card.getByRole('button',{name:'Favorite '+title}).isVisible());
    const play=card.getByRole('button',{name:'Play: '+title,exact:true});
    const multiple=await play.getAttribute('aria-haspopup')==='dialog';
    if(multiple){
      await play.press('Enter');
      const dialog=card.getByRole('dialog');
      check(width+'px '+title+' mode picker fits',await dialog.evaluate(node=>node.scrollWidth<=node.clientWidth&&node.getBoundingClientRect().right<=innerWidth));
    }
    const action=multiple?card.getByRole('button',{name:button+': '+title,exact:true}):play;
    await page.route(target,route=>route.fulfill({contentType:'text/html',body:'<title>Game launch target</title>'}));
    await action.focus();
    await page.keyboard.press('Enter');
    await page.waitForURL(target);
    check(width+'px guest keyboard launch reaches '+button,page.url()===target);
    await page.context().close();
  }

  page=await open({missingFirebase:true,query:'#live-lobbies'});
  const hosting=page.locator('details.live-lobbies-hosting');
  const showHosting=async()=>{if(!await hosting.evaluate(details=>details.open))await hosting.locator('summary').click();};
  for(const [section, destination] of [['catandmouse',hostRoutes.cat], ['bannerlands',hostRoutes.bannerlands]]){
    await showHosting();
    const host=page.locator(`[data-live-section="${section}"]`).getByRole('link', {name:/Host Lobby/});
    await checkHostRoute(page, host, destination);
    check(`${section}: Host Lobby opens the game's hosting screen when Firebase cannot load`);
  }
  await showHosting();
  for(const section of ['acornrally','trashtactics','lastsignal']){
    const host=page.locator(`[data-live-section="${section}"]`).getByRole('link', {name:'Get Windows Game Hub'});
    check(`${section}: Windows Game Hub download is available when Firebase cannot load`,
      await host.getAttribute('href')==='/hub/download.html'&&await host.isVisible());
  }
  await page.context().close();

  page=await open({width:360,liveDirectory:true});
  await nav(page,'singleplayer');
  await nav(page,'livelobbies');
  const livePage=page.locator('#view-livelobbies');
  const liveRows=livePage.locator('[data-live-rooms] > [data-room-id]:visible');
  await liveRows.nth(4).waitFor();
  check('Live Lobbies shows active servers from every managed game',await liveRows.count()===5);
  for(const room of Object.values(managedRooms)){
    const row=liveRows.filter({has:page.getByRole('heading',{name:room.name,exact:true})});
    check(`Live Lobbies identifies ${room.title} and its player count`,
      await row.locator('.live-lobbies-game').innerText()===room.title&&
      new RegExp(`${room.players}\\s*/\\s*8`).test(await row.locator('.live-lobbies-players').innerText()));
  }
  check('Live Lobbies separates playing games from waiting lobbies',
    /in game/i.test(await liveRows.filter({hasText:'Scrap Crew'}).locator('.live-lobbies-status').innerText())&&
    /in lobby/i.test(await liveRows.filter({hasText:'Castle Watch'}).locator('.live-lobbies-status').innerText()));
  const liveSearch=livePage.locator('[data-live-search]');
  await liveSearch.fill('cheese');
  check('Lobby search filters by server name',await liveRows.count()===1&&/Cheese Brigade/.test(await liveRows.first().innerText()));
  await liveSearch.fill('acorn rally');
  check('Lobby search also matches a game title',await liveRows.count()===1&&/Forest Racers/.test(await liveRows.first().innerText()));
  await liveSearch.fill('');
  await livePage.locator('[data-live-filter="bannerlands"]').click();
  check('Game filter keeps only the selected game',await liveRows.count()===1&&/Castle Watch/.test(await liveRows.first().innerText()));
  check('Live Lobbies has no mobile horizontal overflow',await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
  await Promise.all([
    page.waitForURL(url=>url.origin===roomOrigin('bannerlands')&&url.pathname==='/__catnmice/join'),
    liveRows.first().getByRole('button',{name:/Join Castle Watch in Bannerlands/i}).click()
  ]);
  check('Join opens the verified server from its visible row',await page.locator('#launched').isVisible());
  await page.context().close();

  page=await open({user:'Tester',recent:[{key:'cat',playedAt:Date.now()},'warrealms','cat','deleted'],favorites:['warrealms']});
  check('Continue playing deduplicates and excludes stale recents',JSON.stringify(await page.locator('#cnmRecentGrid [data-game-key]').evaluateAll(cards=>cards.map(card=>card.dataset.gameKey)))===JSON.stringify(['cat','warrealms']));
  await nav(page,'mygames');
  check('My games keeps legacy online and solo recents',await page.locator('#cnmMyRecentGrid [data-game-key]').count()===2);
  check('personal library explains per-game saves',/progress.*each game/i.test(await page.locator('#view-mygames').innerText()));
  for(const grid of ['cnmMyFavoritesGrid','cnmMyRecentGrid']){
    const card=page.locator('#'+grid+' [data-game-key="warrealms"]');
    await card.locator('[data-choose-mode]').click();
    check(grid+' offers solo and hosted play',await card.locator('dialog[open] [data-game-action]').count()===2);
    await card.locator('[data-close-modes]').click();
  }
  await page.locator('#cnmMyFavoritesGrid [data-game-key="warrealms"] .favorite-btn').click();
  await page.waitForFunction(()=>JSON.parse(localStorage.getItem('gh.favorites')).length===0);
  check('favorite removal persists and leaves an actionable empty state',await page.locator('#cnmMyFavoritesGrid [data-game-key]').count()===0&&await page.locator('#cnmMyFavoritesGrid button,#cnmMyFavoritesGrid a').count()>0);
  await nav(page,'singleplayer');await page.locator('#gameSearch').fill('Cat & Mouse');
  await page.locator('#singleGameGrid .favorite-btn').click();await page.waitForFunction(()=>JSON.parse(localStorage.getItem('gh.favorites')).includes('cat'));
  await nav(page,'mygames');check('favorite addition refreshes personal cards',await page.locator('#cnmMyFavoritesGrid [data-game-key="cat"] .favorite-btn').getAttribute('aria-pressed')==='true');
  await nav(page,'multiplayer');await page.locator('#lobbyGrid .lobby-card .join').first().click();await page.locator('#currentLobbyContent:not([hidden])').waitFor();
  check('Join waits for host and retains lobby URL',new URL(page.url()).pathname==='/lobby/lobby.html'&&await page.locator('#waitingForHost').isVisible()&&!(await page.locator('#startGameBtn').isVisible()));
  await page.locator('#leaveLobbyBtn').click();
  await page.locator('#openCreateLobby').click();await page.locator('#newLobbyGame').selectOption('cat');await page.locator('#newLobbyName').fill('Acceptance room');await page.locator('#createLobbySubmit').click();
  await page.waitForFunction(()=>document.getElementById('currentLobbyName').textContent==='Acceptance room');
  check('Create leaves host in an unstarted room',new URL(page.url()).pathname==='/lobby/lobby.html'&&await page.locator('#startGameBtn').isVisible());
  await page.locator('#invitePlayerBtn').click();await page.locator('#inviteUsername').fill('Friend');await page.locator('#sendInviteSubmit').click();
  await page.waitForFunction(()=>Object.keys(__fixture.data).some(key=>key.startsWith('lobbyInvites/')));
  check('host invitation retains recipient and room identity',await page.evaluate(()=>Object.entries(__fixture.data).some(([key,value])=>key.startsWith('lobbyInvites/')&&value.toUsername==='Friend'&&value.lobbyName==='Acceptance room'&&value.gameType==='cat')));
  await page.locator('#modalLayer').waitFor({state:'hidden'});
  await page.locator('#startGameBtn').click();await page.waitForURL('**/game/catandmouse.html?*');
  const started=new URL(page.url());check('host Start carries actual lobby and username to the original route',started.searchParams.get('gameId')==='created-1'&&started.searchParams.get('username')==='Tester');
  await page.context().close();

  page=await open({user:'Tester',saved:'singleplayer',recent:['cat','warrealms'],legacy:['gridbound']});
  await page.locator('#gameSort').selectOption('recent');check('recent sort retains stored recency order',JSON.stringify((await keys(page)).slice(0,2))===JSON.stringify(['cat','warrealms']));
  await page.locator('#gameSort').selectOption('popular');check('popular sort follows recorded play counts',JSON.stringify((await keys(page)).slice(0,2))===JSON.stringify(['warrealms','cat']));
  await nav(page,'profile');await page.locator('#editProfileBtn').click();await page.locator('#profileDisplayNameInput').fill('Arcade Tester');await page.locator('#saveProfileSubmit').click();await page.waitForFunction(()=>document.getElementById('profileName').textContent==='Arcade Tester');
  check('profile editor retains its save behavior');
  await nav(page,'multiplayer');await page.locator('#onlineWorldGrid [data-game-key="gridbound"] .join-online-world').click();await page.waitForURL('**/game/Gridbound_RPG_MMO.html?*');
  const realm=new URL(page.url());check('online world action keeps the persistent realm identity',realm.searchParams.get('realm')==='public-gridbound-realm'&&realm.searchParams.get('username')==='Tester');await page.context().close();

  page=await open();
  const guestAction=page.locator('#cnmFlagshipGrid [data-game-key="ironthrone"] [data-choose-mode]');
  const chooseLobby=()=>page.locator('#cnmFlagshipGrid [data-game-key="ironthrone"] [data-game-action="lobby"]').click();
  const waitForGuestFocus=async()=>{
    // Closing visibility and restoring focus are separate MutationObserver work.
    // Wait for the user-visible focus state, retaining a strict opener assertion.
    try{
      await page.waitForFunction(()=>document.activeElement===document.querySelector('#cnmFlagshipGrid [data-game-key="ironthrone"] [data-choose-mode]'),{},{timeout:3000});
    }catch(error){
      const focus=await guestAction.evaluate(node=>({opener:{connected:node.isConnected,disabled:node.disabled,visible:!!node.getClientRects().length},active:{tag:document.activeElement?.tagName,id:document.activeElement?.id,action:document.activeElement?.getAttribute('data-game-action'),game:document.activeElement?.closest('[data-game-key]')?.getAttribute('data-game-key')},modalHidden:document.getElementById('modalLayer').hidden}));
      throw new Error('Dialog closed without restoring its original action: '+JSON.stringify(focus),{cause:error});
    }
  };
  await guestAction.focus();await page.keyboard.press('Enter');await chooseLobby();
  check('guest multiplayer retains the account gate',await page.locator('#accountGateModal').isVisible());
  const gate=page.locator('#accountGateModal'),gateControls=gate.locator('button:visible:not([disabled]),input:visible:not([disabled]),select:visible:not([disabled]),textarea:visible:not([disabled]),a[href]:visible,[tabindex="0"]:visible');
  assert.equal(await gate.getAttribute('role'),'dialog');assert.equal(await gate.getAttribute('aria-modal'),'true');
  assert.ok(await gate.getAttribute('aria-labelledby'));
  await gateControls.last().focus();await page.keyboard.press('Tab');
  assert.equal(await gateControls.first().evaluate(node=>node===document.activeElement),true);
  await page.keyboard.press('Shift+Tab');
  assert.equal(await gateControls.last().evaluate(node=>node===document.activeElement),true);
  await page.keyboard.press('Escape');await gate.waitFor({state:'hidden'});
  await waitForGuestFocus();
  check('guest dialog traps keyboard focus and Escape restores its original action',await guestAction.evaluate(node=>node===document.activeElement));
  // Repeat with browsers' immediate blur-on-disable behavior made deterministic.
  await guestAction.evaluate(node=>{const native=Object.getOwnPropertyDescriptor(HTMLButtonElement.prototype,'disabled');Object.defineProperty(node,'disabled',{configurable:true,get(){return native.get.call(this);},set(value){const focused=document.activeElement===this;native.set.call(this,value);if(value&&focused){this.blur();this.dataset.blurredOnDisable='true';}}});});
  await page.keyboard.press('Enter');await chooseLobby();await gate.waitFor({state:'visible'});
  await page.waitForFunction(()=>document.getElementById('accountGateModal').contains(document.activeElement));
  assert.equal(await guestAction.getAttribute('data-blurred-on-disable'),'true');
  await page.keyboard.press('Escape');await gate.waitFor({state:'hidden'});await waitForGuestFocus();
  check('dialog restores its captured action after disabling it blurred focus to body',await guestAction.evaluate(node=>node===document.activeElement));
  await page.locator('#inviteToggle').click();
  assert.equal(await page.locator('#inviteToggle').getAttribute('aria-expanded'),'true');
  assert.equal(await page.locator('#invitePanel').isVisible(),true);
  await page.keyboard.press('Escape');await page.locator('#invitePanel').waitFor({state:'hidden'});
  check('invite dropdown exposes expanded state and Escape restores its trigger',await page.locator('#inviteToggle').getAttribute('aria-expanded')==='false'&&await page.locator('#inviteToggle').evaluate(node=>node===document.activeElement));
  await nav(page,'multiplayer');await page.locator('[data-multi-target="lobbySearch"]').click();
  check('multiplayer shortcut focuses search without removing it from the Tab order',await page.locator('#lobbySearch').evaluate(node=>node===document.activeElement&&node.tabIndex===0));
  await page.locator('[data-multi-target="onlineWorldSection"]').focus();await page.keyboard.press('Tab');
  check('lobby search remains reachable through normal keyboard navigation',await page.locator('#lobbySearch').evaluate(node=>node===document.activeElement));
  await nav(page,'mygames');check('first-visit personal empty states have next actions',await page.locator('#cnmMyRecentGrid button,#cnmMyRecentGrid a').count()>0&&await page.locator('#cnmMyFavoritesGrid button,#cnmMyFavoritesGrid a').count()>0);
  await nav(page,'discover');await guestAction.click();await page.locator('#cnmFlagshipGrid [data-game-key="ironthrone"] [data-game-action="single"]').click();await page.waitForURL('**/game/iron-throne/index.html');
  check('solo action retains exact Iron Thrones URL');await page.context().close();

  page=await open({user:'Tester',query:'?lobby=friend-room'});await page.locator('#linkLobbyModal:not([hidden])').waitFor();
  check('invite link previews without joining',await page.evaluate(()=>!__fixture.data['lobbies/friend-room'].players.includes('Tester')));
  await page.locator('#linkLobbyJoinBtn').click();await page.locator('#currentLobbyContent:not([hidden])').waitFor();
  check('invite confirmation joins only after explicit action',await page.evaluate(()=>__fixture.data['lobbies/friend-room'].players.includes('Tester')));await page.context().close();

  page=await open({saved:'singleplayer',missingCatalog:true});
  await page.locator('#singleGameGrid .game-card').nth(expectedGameCount-1).waitFor({state:'attached'});
  check('missing catalog helper leaves every registered game available',(await keys(page)).length===expectedGameCount);
  check('missing catalog helper disables only the unavailable status filter',await page.locator('#gameStatus').isDisabled()&&/unavailable/i.test(await page.locator('#gameStatus option:checked').innerText())&&await page.locator('#gameSearch').isEnabled());
  await nav(page,'discover');await page.locator('#cnmSearch').fill('War Realms');await page.locator('#cnmSearchForm [type="submit"]').click();
  check('search still opens the matching game when the catalog helper is missing',(await keys(page)).join(',')==='warrealms');
  await page.locator('#clearGameFilters').click();
  check('clearing search restores every registered game without the catalog helper',(await keys(page)).length===expectedGameCount);
  await nav(page,'profile');check('profile navigation still renders without the catalog helper',await page.locator('#profileGuest').isVisible());
  await nav(page,'multiplayer');check('multiplayer navigation still renders without the catalog helper',await page.locator('#lobbySearch').isVisible());
  await page.context().close();

  page=await open({saved:'singleplayer',failedArcadeUpgrade:true,legacy:legacyFilters});
  await page.locator('#singleGameGrid .catalog-shelf-heading').first().waitFor({state:'attached'});
  check('rejected arcade transformation keeps the legacy layout despite the API global',await page.evaluate(()=>!!globalThis.GameHubArcade&&!document.body.classList.contains('arcade-hub')&&!document.querySelector('link[href*="lobby-arcade.css"]')));
  check('rejected arcade transformation preserves legacy catalog grouping and every game',(await keys(page)).length===filterCount&&await page.locator('#singleGameGrid .catalog-status-badge').count()===filterCount&&await page.locator('#singleGameGrid .catalog-prototype-toggle').count()===1);
  await page.locator('#singleGameGrid .catalog-prototype-toggle').click();
  check('legacy experimental controls remain functional after a rejected transformation',await page.locator('#singleGameGrid .catalog-prototype-card').evaluateAll(cards=>cards.length>0&&cards.every(card=>card.getClientRects().length>0)));
  await page.context().close();

  for(const width of [360,768,1440]){
    page=await open({width,reduced:true,missingArt:true});
    for(const view of ['discover','singleplayer','mygames','multiplayer','profile','rankings','forum']){
      if(view!=='discover')await nav(page,view);
      check(`${width}px ${view} fits viewport`,await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
    }
    await nav(page,'singleplayer');await page.locator('#gameSearch').focus();await page.keyboard.press('Tab');
    check(`${width}px keyboard focus stays visible`,await page.evaluate(()=>{const e=document.activeElement,s=getComputedStyle(e);return e!==document.body&&(s.outlineStyle!=='none'||s.boxShadow!=='none');}));
    check(`${width}px reduced motion has no long running animation`,await page.evaluate(()=>document.getAnimations().filter(a=>a.playState==='running').every(a=>a.effect?.getTiming().duration<=1)));
    check(`${width}px failed artwork keeps launch actions enabled`,await page.locator('#singleGameGrid [data-game-key="apestogetherstrong"] [data-game-action="single"]').isEnabled());
    await page.context().close();
  }
  check('no uncaught browser errors',errors.length===0);
  console.log(JSON.stringify({passed:checks.length,checks},null,2));
}catch(error){console.error(JSON.stringify({passed:checks.length,last:checks.at(-1),errors},null,2));throw error;}
finally{await Promise.allSettled(contexts.map(context=>context.close()));await browser.close();server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}

