// Run with Playwright installed: node game/nfl-radio/browser-smoke.mjs
// Optional: CHROMIUM_PATH=/path/to/chromium. Network/audio are fixture-controlled.
import assert from 'node:assert/strict';
import {verifyPlayers} from './player-smoke.mjs';
import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {resolve,extname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {createRequire} from 'node:module';
const require=createRequire(import.meta.url);
let playwright;
try{playwright=require('playwright');}catch{if(!process.env.CODEX_PRIMARY_RUNTIME_NODE_MODULES)throw new Error('Install Playwright to run browser smoke tests.');playwright=require(`${process.env.CODEX_PRIMARY_RUNTIME_NODE_MODULES}/playwright`);}
const root=fileURLToPath(new URL('../../',import.meta.url));
const server=createServer(async(req,res)=>{try{const path=resolve(root,`.${new URL(req.url,'http://local').pathname}`);if(!path.startsWith(root)){res.writeHead(403).end();return;}const content=await readFile(path);res.setHeader('Content-Type',({'.html':'text/html','.mjs':'text/javascript','.css':'text/css','.json':'application/json'})[extname(path)]||'application/octet-stream');res.end(content);}catch{res.writeHead(404).end();}});
await new Promise(r=>server.listen(0,'127.0.0.1',r));
const origin=`http://127.0.0.1:${server.address().port}`;
let browser;
try{
 browser=await playwright.chromium.launch({headless:true,...(process.env.CHROMIUM_PATH?{executablePath:process.env.CHROMIUM_PATH}:{}),args:['--no-sandbox','--disable-dev-shm-usage']});
 const page=await browser.newPage({viewport:{width:390,height:844}}),errors=[];page.on('pageerror',e=>{errors.push(String(e));console.error(e.stack);});
 const athlete=(id,displayName,shortName,position)=>({id,displayName,shortName,position:{abbreviation:position}});
 const det=[athlete('goff','Jared Goff','J. Goff','QB'),athlete('gibbs','Jahmyr Gibbs','J. Gibbs','RB'),athlete('brown','Amon-Ra St. Brown','A. St. Brown','WR'),athlete('bates','Jake Bates','J. Bates','K')];
 const gb=[athlete('mckinney','Xavier McKinney','X. McKinney','S')];
 const teams={8:{id:'8',abbreviation:'DET',location:'Detroit',name:'Lions',displayName:'Detroit Lions'},9:{id:'9',abbreviation:'GB',location:'Green Bay',name:'Packers',displayName:'Green Bay Packers'},2:{id:'2',abbreviation:'BUF',name:'Bills'},12:{id:'12',abbreviation:'KC',name:'Chiefs'}};
 for(const t of Object.values(teams))t.logo=`https://a.espncdn.com/test/${t.abbreviation}.png`;
 const makePlay=(id,text)=>({id:String(id),sequenceNumber:String(id),text,type:{text:'Rush'},period:{number:3},clock:{displayValue:'12:05'},start:{down:1,distance:10,yardsToEndzone:60,shortDownDistanceText:'1st & 10',team:{id:'8'}},end:{down:2,yardsToEndzone:52,team:{id:'8'}}});
 let plays=[makePlay(1,'J.Gibbs left tackle to DET 42 for 8 yards.')],failBoard=false,failSummary=false;
 const otherPlays=[];
 let otherState='pre',holdFirstSummary=null;
 const game=(id,away,home,last)=>({id,date:'2026-10-04T17:00:00Z',status:{type:{state:'in',shortDetail:'12:05 - 3rd'},period:3,displayClock:'12:05'},competitions:[{competitors:[{id:away.id,homeAway:'away',team:away,score:'10'},{id:home.id,homeAway:'home',team:home,score:'17'}],situation:{possession:home.id,downDistanceText:'2nd & 2 at DET 42',lastPlay:last}}]});
 await page.route('**/*',async route=>{
  const url=new URL(route.request().url());
  const json=body=>route.fulfill({json:body});
  if(url.pathname.endsWith('/scoreboard')){
   const other=game('g2',teams[12],teams[2],otherState==='pre'?undefined:otherPlays.at(-1));
   other.status.type.state=otherState;
   return failBoard?route.fulfill({status:503,body:'unavailable'}):json({events:[game('g1',teams[9],teams[8],plays.at(-1)),other]});
  }
  if(url.pathname.endsWith('/summary')){
   const first=url.searchParams.get('event')==='g1';
   if(first&&holdFirstSummary)await holdFirstSummary;
   return failSummary?route.fulfill({status:503,body:'unavailable'}):json({drives:{current:{team:first?teams[8]:teams[2],plays:first?plays:otherPlays}},boxscore:{players:first?[{team:teams[8],statistics:[{name:'rushing',labels:['CAR','YDS','TD'],athletes:[{athlete:det[1],stats:['12','85','1']}]},{name:'receiving',labels:['REC','YDS','TD','TGTS'],athletes:[{athlete:det[2],stats:['5','70','1','7']}]}]}]:[]}});
  }
  if(url.pathname.endsWith('/roster')){const id=url.pathname.split('/').at(-2);return json({team:teams[id],athletes:[{items:id==='8'?det:id==='9'?gb:[athlete(`p${id}`,'Some Runner','S. Runner','RB')]}]});}
  if(url.hostname.endsWith('radio-browser.info'))return json([{stationuuid:'fixture-stream',name:'Fixture radio',url_resolved:'https://stream.example/fixture.mp3',lastcheckok:1,ssl_error:0,codec:'MP3'}]);
  if(url.origin===origin)return route.continue();
  return route.fulfill({status:204});
 });
 await page.addInitScript(()=>{
  if(!localStorage.getItem('nfl-dial:rotation'))localStorage.setItem('nfl-dial:rotation','["g1","g2"]');
  const interval=window.setInterval.bind(window);window.setInterval=(fn,ms,...args)=>interval(fn,ms===5000?90:ms,...args);
  window.__spoken=[];window.__audios=[];
  // A mobile recognition failure can omit onend entirely.
  Object.defineProperty(window,'SpeechRecognition',{value:class{
    start(){this.onerror({error:'not-allowed'});}
    stop(){} abort(){}
  }});
  window.Audio=function(){const audio=document.createElement('audio');window.__audios.push(audio);return audio;};
  HTMLMediaElement.prototype.play=function(){if(!window.__holdRadio)queueMicrotask(()=>this.dispatchEvent(new Event('playing')));return Promise.resolve();};
  HTMLMediaElement.prototype.pause=function(){this.dispatchEvent(new Event('pause'));};HTMLMediaElement.prototype.load=function(){};
  class Utterance{constructor(text){this.text=text;}}
  const synth=new EventTarget();Object.assign(synth,{
   speaking:false,pending:false,
   getVoices:()=>[{name:'English Basic',voiceURI:'basic',lang:'en-US',default:true,localService:true},{name:'English Natural',voiceURI:'natural',lang:'en-US'}],
   resume(){},cancel(){this.speaking=false;},
   speak(u){
    if(!u.text.trim())return;
    if(window.__blockNextSpeech){window.__blockNextSpeech=false;queueMicrotask(()=>u.onerror?.({error:'not-allowed'}));return;}
    this.speaking=true;window.__spoken.push(u);
    const finish=()=>{this.speaking=false;u.onend?.();};
    window.__finishSpeech=finish;
    if(u.text==='Play calls are on.'){
     window.__activationFromGesture=navigator.userActivation.isActive;
     if(window.__holdActivation){window.__startSpeech=()=>u.onstart?.();return;}
     u.onstart?.();queueMicrotask(finish);return;
    }
    u.onstart?.();
   }
  });
  Object.defineProperty(window,'speechSynthesis',{value:synth,configurable:true});Object.defineProperty(window,'SpeechSynthesisUtterance',{value:Utterance,configurable:true});
 });
 const navigate=id=>page.locator('[data-go='+id+']').click();
 const center=async(tab='center')=>{
  await navigate('games');
  await page.locator('#games [data-game-id=g1] [data-action=view]').click();
  await page.locator('#'+tab+'Tab').click();
 };
 const listen=()=>navigate('listen');
 page.setDefaultTimeout(5500);
 await page.goto(`${origin}/game/nfl-radio.html`);
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='1');
 assert.match(await page.locator('#latestPlay').textContent(),/Jahmyr Gibbs runs left for 8 yards/);
 await center();
 const firstReplay=page.locator('#transcriptList .replayPlay').first();
 await firstReplay.press('Enter');
 assert.equal(await page.evaluate(()=>window.__spoken.at(-1).text),await page.locator('#latestPlay').textContent());
 assert.match(await firstReplay.getAttribute('aria-label'),/^Stop audio/);
 assert.match(await page.locator('#speechIndicator').textContent(),/Playing replay/);
 assert.equal(await page.locator('#announcementsToggle').getAttribute('aria-pressed'),'false');
 await firstReplay.click();
 assert.match(await firstReplay.getAttribute('aria-label'),/^Play audio/);
 await page.locator('#replayLatestCall').click();
 assert.match(await page.locator('#speechIndicator').textContent(),/Playing replay/);
 await page.evaluate(()=>window.__finishSpeech());
 for(const width of [360,390,768,1280]){await page.setViewportSize({width,height:844});assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true,`no overflow at ${width}px`);}
 await page.setViewportSize({width:390,height:844});
 await listen();
 assert.equal(await page.locator('#radioState').textContent(),'BROADCAST OFF');
 assert.equal(await page.evaluate(()=>window.__audios.length),0,'following games does not start a station');
 await page.locator('#mic').click();
 assert.equal(await page.locator('#mic').getAttribute('aria-pressed'),'false');
 assert.doesNotMatch(await page.locator('#speechIndicator').textContent(),/microphone/i);
 await page.locator('#jumpToLog').click();
 const feed=page.locator('#listenLog');
 await feed.locator('.listenEntry').first().waitFor();
 assert.equal(await feed.locator('.listenEntry').count(),1);
 assert.equal(await feed.locator('.listenEntry').getAttribute('data-status'),'history');
 assert.equal(await feed.locator('.listenCall').textContent(),await page.locator('#latestPlay').textContent());
 await feed.locator('.listenReplay').click();
 assert.equal(await feed.locator('.listenCall').textContent(),await page.evaluate(()=>window.__spoken.at(-1).text));
 assert.equal(await feed.locator('.listenEntry').getAttribute('data-status'),'speaking');
 await feed.locator('.listenReplay').click();
 assert.equal(await feed.locator('[aria-current=true]').count(),0);
 await page.locator('#radioPower').click();await page.waitForFunction(()=>document.querySelector('#liveDot').classList.contains('playing'));
 await page.evaluate(()=>{window.__holdActivation=true;});
 await page.locator('[data-play-mode=every]').click();
 assert.equal(await page.evaluate(()=>window.__spoken.at(-1)?.text),'Play calls are on.');
 assert.equal(await page.evaluate(()=>window.__activationFromGesture),true);
 assert.match(await page.locator('#speechIndicator').textContent(),/Starting audio/);
 await page.evaluate(()=>window.__startSpeech());
 assert.match(await page.locator('#speechIndicator').textContent(),/Speaking/);
 await page.evaluate(()=>{window.__holdActivation=false;window.__finishSpeech();});
 plays.push(makePlay(2,'J.Gibbs right guard for 5 yards.'));
 await page.waitForFunction(()=>window.__spoken.some(u=>u.text.includes('runs right for 5 yards')));
 assert.equal(await page.evaluate(()=>window.__audios.at(-1).volume),.18,'radio is ducked while speech is active');
 assert.ok((await page.evaluate(()=>window.__spoken.at(-1).text)).endsWith(await page.locator('#latestPlay').textContent()));
 await center();
 await page.locator('#transcriptList .transcriptPlay').filter({hasText:'for 8 yards'}).locator('.replayPlay').click();
 assert.match(await page.evaluate(()=>window.__spoken.at(-1).text),/runs left for 8 yards/);
 assert.match(await page.locator('#speechIndicator').textContent(),/Playing replay.*1 queued/);
 await page.evaluate(()=>window.__finishSpeech());
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('runs right for 5 yards'));
 await page.evaluate(()=>window.__finishSpeech());assert.equal(await page.evaluate(()=>window.__audios.at(-1).volume),1,'radio volume restored');
 await listen();
 await page.locator('[data-play-mode=touchdowns]').click();
 const before=await page.evaluate(()=>window.__spoken.length);
 plays.push(makePlay(3,'J.Gibbs right tackle for 3 yards.'));
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='3');assert.equal(await page.evaluate(()=>window.__spoken.length),before);
 plays.push({...makePlay(4,'J.Goff pass short middle to A.St. Brown for 22 yards, TOUCHDOWN.'),scoreValue:6,team:{id:'8'}});
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('touchdown Detroit'));
 await page.evaluate(()=>window.__finishSpeech());
 const afterTouchdown=await page.evaluate(()=>window.__spoken.length);
 plays[3]={...plays[3],text:'J.Goff pass short middle to A.St. Brown for 23 yards, TOUCHDOWN.'};
 // Correction is reflected on the next summary refresh (force a scoreboard update to a new last-play key).
 plays.push(makePlay(5,'J.Gibbs up the middle for 2 yards.'));
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='5');assert.equal(await page.evaluate(()=>window.__spoken.length),afterTouchdown);
 await page.locator('[data-play-mode=players]').click();
 await page.locator('#playerSearch').fill('St. Brown');await page.locator('.playerOption').filter({hasText:'Amon-Ra'}).click();
 await page.locator('#playerSearch').fill('Gibbs');await page.locator('.playerOption').filter({hasText:'Jahmyr'}).click();
 assert.equal(await page.locator('.playerChip').count(),2);
 await page.locator('#playerSearch').fill('');assert.ok(await page.locator('.rosterGroup').filter({hasText:'Green Bay Packers'}).count());
 await page.locator('#voiceOutputSettings summary').click();
 await page.locator('#voiceSelect').selectOption('basic');await page.locator('#voiceStyle').selectOption('excited');
 await page.locator('#closePlayByPlay').click();
 plays.push(makePlay(6,'J.Bates 43 yard field goal is GOOD.'));
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='6');assert.equal(await page.evaluate(()=>window.__spoken.length),afterTouchdown);
 plays.push(makePlay(7,'J.Goff pass short middle to A.St. Brown for 14 yards.'));
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 14 yards'));
 assert.equal(await page.evaluate(()=>window.__spoken.at(-1).voice.voiceURI),'basic');await page.evaluate(()=>window.__finishSpeech());
 await center();
 const fieldGoalReplay=page.locator('#transcriptList .transcriptPlay').filter({hasText:'43-yard field goal'}).locator('.replayPlay');
 await fieldGoalReplay.click();
 assert.match(await page.evaluate(()=>window.__spoken.at(-1).text),/43-yard field goal/);
 await page.evaluate(()=>window.__finishSpeech());
 await listen();
 await page.locator('#next').click();assert.equal(await page.locator('#transcriptGame').inputValue(),'g2');
 await page.locator('#prev').click();assert.equal(await page.locator('#transcriptGame').inputValue(),'g1');
 await page.locator('#pause').click();await page.waitForFunction(()=>!document.querySelector('#liveDot').classList.contains('playing'));
 await page.locator('#pause').click();await page.waitForFunction(()=>document.querySelector('#liveDot').classList.contains('playing'));
 await page.locator('#stations').click();assert.ok(await page.locator('#stationList .sourceOption').count());await page.locator('#closeStations').click();
 await page.reload();await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='7');
 assert.equal(await page.locator('[data-play-mode=players]').getAttribute('aria-pressed'),'true');
 await page.locator('#playByPlayButton').click();assert.equal(await page.locator('.playerChip').count(),2);assert.equal(await page.locator('#voiceSelect').inputValue(),'basic');assert.equal(await page.locator('#voiceStyle').inputValue(),'excited');
 await page.locator('#closePlayByPlay').click();
 failSummary=true;plays.push(makePlay(8,'J.Gibbs right end for 7 yards.'));await page.waitForFunction(()=>document.querySelector('#transcriptMeta').textContent.includes('Latest play only'));
 failBoard=true;await page.waitForFunction(()=>document.querySelector('#gameLiveState').textContent==='RECONNECTING');
 failBoard=false;failSummary=false;await page.waitForFunction(()=>document.querySelector('#gameLiveState').textContent==='LIVE');
 await page.evaluate(()=>window.__finishSpeech?.());
 await listen();await page.locator('[data-play-mode=every]').click();
 await center('visual');
 assert.equal(await page.locator('#visualPanel').isVisible(),true);
 assert.equal(await page.locator('#playPanel').isVisible(),false);
 assert.equal(await page.locator('.fieldCard').count(),2);
 assert.equal(await page.locator('.fieldCard svg').count(),2);
 for(const width of [360,390,768,1280]){await page.setViewportSize({width,height:844});assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true,`visual layout at ${width}px`);}
 plays.push(makePlay(9,'J.Gibbs right tackle for 9 yards.'));
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 9 yards'));
 assert.match(await page.evaluate(()=>window.__spoken.at(-1).text),/First and 10/);
 const speakingCount=await page.evaluate(()=>window.__spoken.length);
 plays.push(makePlay(10,'J.Gibbs right tackle for 10 yards.'));
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='10');
 plays[9]={...plays[9],text:'J.Gibbs right tackle for 11 yards.'};
 plays.push({...makePlay(11,'J.Goff pass short middle to A.St. Brown for 14 yards.'),type:{text:'Pass Reception'}});
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='11');
 assert.equal(await page.evaluate(()=>window.__spoken.length),speakingCount,'new plays wait behind current speech');
 assert.match(await page.locator('#speechIndicator').textContent(),/2 queued/);
 assert.match(await page.locator('.fieldCard[data-game-id="g1"] .lastPlayRoute').getAttribute('d'),/Q/);
 const activeLog=page.locator('#listenLog .listenEntry[aria-current=true] .listenCall');
 assert.equal(await activeLog.textContent(),await page.evaluate(()=>window.__spoken.at(-1).text));
 assert.equal(await feed.locator('[data-status=queued]').count(),2);
 assert.equal(await feed.locator('.listenCall').filter({hasText:'for 10 yards'}).count(),0);
 assert.equal(await feed.locator('.listenCall').filter({hasText:'for 11 yards'}).count(),1);
 await page.locator('#playTab').click();await page.locator('#visualTab').click();
 assert.equal(await page.evaluate(()=>window.__spoken.length),speakingCount,'view changes never interrupt speech');
 await page.evaluate(()=>window.__finishSpeech());await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 11 yards'));
 assert.equal(await activeLog.textContent(),await page.evaluate(()=>window.__spoken.at(-1).text));
 await page.evaluate(()=>window.__finishSpeech());await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 14 yards'));
 await page.evaluate(()=>window.__finishSpeech());
 await page.reload();await page.waitForFunction(()=>document.querySelector('#gameCenter').dataset.view==='visual');await center('visual');await page.waitForSelector('.fieldCard');assert.equal(await page.locator('#visualPanel').isVisible(),true);
 await page.locator('.fieldCard[data-game-id="g1"]').press('Enter');
 assert.equal(await page.locator('#statsPanel').isVisible(),true);
 assert.equal(await page.locator('#gamePlayerStats').getAttribute('open'),'');
 assert.match(await page.locator('.statsLeaders').textContent(),/Jahmyr Gibbs.*85 yd/);
 const brown=page.locator('.statPlayer[data-player-id="brown"]');
 assert.match(await brown.textContent(),/18.00 PPR/);
 await page.locator('[aria-label="Fantasy scoring"]').selectOption('standard');
 assert.match(await brown.textContent(),/13.00 STANDARD/);
 await brown.locator('summary').click();await brown.getByText(/Fantasy points breakdown/).first().waitFor();assert.match(await brown.textContent(),/Fantasy points breakdown/);
 await page.locator('[aria-label="Player position"]').selectOption('WR');
 assert.equal(await page.locator('.statPlayer').count(),1);
 assert.match(await page.locator('#latestPlayStats').textContent(),/5 rec · 70 receiving yd/);
 assert.match(await page.locator('#latestPlayStats').textContent(),/Latest game totals/);
 for(const width of [360,390,768,1280]){await page.setViewportSize({width,height:844});assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true,`stats layout at ${width}px`);}
 await page.locator('#playByPlayButton').click();
 await page.locator('#voiceOutputSettings summary').click();
 await page.locator('#voiceEngine').selectOption('natural');
 await page.locator('#loadNaturalVoice').click();
 await page.waitForFunction(()=>!document.querySelector('#loadNaturalVoice').disabled);
 assert.match(await page.locator('#naturalVoiceStatus').textContent(),/Device voice|device voice/);
 await page.locator('#closePlayByPlay').click();
 await listen();
 await page.locator('#radioPower').click();
 assert.equal(await page.locator('#radioState').textContent(),'BROADCAST OFF');
 await page.locator('#playByPlayButton').click();
 await page.locator('summary').filter({hasText:'Broadcast & score reminders'}).click();
 await page.locator('#includeRadioGame').uncheck();
 await page.locator('#closePlayByPlay').click();
 await page.locator('#radioPower').click();
 await page.waitForFunction(()=>document.querySelector('#radioState').textContent==='BROADCAST ON AIR');
 const beforeSuppressed=await page.evaluate(()=>window.__spoken.length);
 plays.push(makePlay(12,'J.Gibbs right end for 12 yards.'));
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='12');
 assert.equal(await page.evaluate(()=>window.__spoken.length),beforeSuppressed,'only an on-air broadcast suppresses calls');
 await page.locator('#pause').click();
 plays.push(makePlay(13,'J.Gibbs right end for 13 yards.'));
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 13 yards'));
 await page.evaluate(()=>window.__finishSpeech());
 await page.evaluate(()=>{window.__holdRadio=true;});
 await page.locator('#pause').click();
 await page.waitForFunction(()=>document.querySelector('#radioState').textContent==='CONNECTING BROADCAST');
 await page.locator('#radioPower').click();
 await page.evaluate(()=>{window.__audios.at(-1).dispatchEvent(new Event('playing'));window.__holdRadio=false;});
 assert.equal(await page.locator('#radioState').textContent(),'BROADCAST OFF');
 assert.equal(await page.evaluate(()=>window.__audios.at(-1).hasAttribute('src')),false);
 await page.locator('#next').click();
 assert.equal(await page.locator('#radioState').textContent(),'BROADCAST OFF','rotating games leaves the broadcast off');

 await page.locator('#editPlayFilters').click();
 await page.locator('#defaultPlayMode').selectOption('players');
 await page.locator('#listen-game-g1').selectOption('every');
 await page.locator('#playTypes input[value="run"]').check();
 await page.locator('#playerGame').selectOption('g2');
 await page.locator('#playerPosition').selectOption('RB');
 await page.locator('#playerSearch').fill('BUF runner');
 await page.locator('.playerOption').filter({hasText:'Some Runner'}).click();
 assert.equal(await page.locator('.playerChip').count(),3,'followed players remain visible across games');
 await page.locator('#closePlayByPlay').click();
 await page.evaluate(()=>{// Simulate autoplay denial on a browser without worker support.
  window.__savedWorker=window.Worker;window.Worker=undefined;window.__blockNextSpeech=true;});
 let releaseSummary;
 holdFirstSummary=new Promise(resolve=>{releaseSummary=resolve;});
 plays.push(makePlay(14,'J.Gibbs right end for 25 yards.'));
 otherState='in';
 otherPlays.push({...makePlay(102,'S.Runner up the middle for 31 yards.'),participants:[{athlete:{id:'p2'}}]});
 await page.waitForFunction(()=>document.querySelector('#speechIndicator').textContent.includes('Voice needs a tap'));
 await page.locator('#resumeVoice').click();
 await page.evaluate(()=>{window.Worker=window.__savedWorker;});
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 31 yards'));
 assert.match(await page.locator('#speechIndicator').textContent(),/Speaking/);
 await page.evaluate(()=>window.__finishSpeech());
 assert.match(await page.locator('#lastSpoken').textContent(),/Last play call/);
 holdFirstSummary=null;releaseSummary();
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 25 yards'));
 await page.waitForFunction(()=>document.querySelector('#listenLog .listenEntry[aria-current=true]')?.dataset.gameId==='g1');
 assert.equal(await activeLog.textContent(),await page.evaluate(()=>window.__spoken.at(-1).text));
 assert.match(await feed.locator('[data-game-id=g2]').first().textContent(),/KC vs BUF.*31 yards/);
 assert.equal(await feed.locator('[data-game-id=g2]').first().getAttribute('data-status'),'played');
 await page.locator('#fieldVoiceToggle').click();
 assert.match(await page.locator('#speechIndicator').textContent(),/Play calls off/);
 await page.reload();
 await page.waitForFunction(()=>document.querySelector('#radioState').textContent==='BROADCAST OFF');
 await page.locator('#playByPlayButton').click();
 assert.equal(await page.locator('#listen-game-g1').inputValue(),'every');
 assert.equal(await page.locator('#playTypes input[value="run"]').isChecked(),true);
 assert.equal(await page.locator('.playerChip').count(),3);
 await page.locator('#closePlayByPlay').click();
 await verifyPlayers(page);
 // Fresh session, no followed games, no radio, and a muted radio slider.
 // The scoreboard shows a game even before the user chooses a station.
 await page.evaluate(()=>{
  localStorage.clear();
  localStorage.setItem('nfl-dial:rotation','[]');
  localStorage.setItem('nfl-dial:volume','0');
 });
 await page.setViewportSize({width:360,height:780});
 await page.reload();
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='14');
 await listen();
 await page.evaluate(()=>{
  speechSynthesis.getVoices=()=>[
   {name:'Google UK English Female',voiceURI:'uk-female',lang:'en-GB',default:true,localService:true},
   {name:'Google UK English Male',voiceURI:'uk-male',lang:'en-GB',localService:true},
   {name:'Google US English',voiceURI:'us',lang:'en-US',localService:false}
  ];
  speechSynthesis.dispatchEvent(new Event('voiceschanged'));
 });
 assert.match(await page.locator('#voiceName').textContent(),/Browser default/);
 await page.locator('[data-play-mode=every]').click();
 await page.waitForFunction(()=>window.__spoken.length===1);
 assert.deepEqual(await page.evaluate(()=>JSON.parse(localStorage.getItem('nfl-dial:rotation'))),['g1']);
 assert.equal(await page.evaluate(()=>window.__activationFromGesture),true);
 assert.equal(await page.evaluate(()=>window.__spoken[0].voice),undefined);
 assert.equal(await page.evaluate(()=>window.__spoken[0].volume),1);
 plays.push(makePlay(15,'J.Gibbs right tackle for 6 yards.'));
 await page.waitForFunction(()=>window.__spoken.at(-1)?.text.includes('for 6 yards'));
 assert.equal(await page.evaluate(()=>window.__spoken.at(-1).voice),undefined);
 assert.equal(await page.evaluate(()=>window.__spoken.at(-1).volume),1);
 assert.equal(await page.evaluate(()=>window.__audios.length),0,'every play does not depend on a radio stream');
 assert.equal(await page.locator('#radioState').textContent(),'BROADCAST OFF');
 // A stale browser flag must not interrupt the active utterance.
 await page.evaluate(()=>{speechSynthesis.speaking=false;});
 await page.waitForTimeout(1050);
 assert.equal(await page.evaluate(()=>window.__spoken.length),2);
 assert.equal(await activeLog.textContent(),await page.evaluate(()=>window.__spoken[1].text));
 await page.evaluate(()=>window.__finishSpeech());
 await page.locator('#jumpToLog').click();
 const latest=feed.locator('.listenEntry').first();
 assert.equal(await latest.getAttribute('data-status'),'played');
 await latest.locator('.listenReplay').click();
 assert.equal(await page.evaluate(()=>window.__spoken[1].text===window.__spoken[2].text),true);
 await page.evaluate(()=>window.__finishSpeech());
 // A zero-volume preference must have an obvious and usable recovery path.
 await page.locator('#playByPlayButton').click();
 await page.locator('#voiceOutputSettings summary').click();
 await page.locator('#voice-volume').evaluate(input=>{input.value='0';input.dispatchEvent(new Event('input'));});
 assert.match(await page.locator('#voiceHealth').textContent(),/muted/);
 await page.locator('#previewVoice').click();
 assert.equal(await page.evaluate(()=>window.__spoken.at(-1).volume),1);
 assert.match(await page.evaluate(()=>window.__spoken.at(-1).text),/Sound check/);
 await page.evaluate(()=>window.__finishSpeech());
 await page.locator('#closePlayByPlay').click();
 await page.evaluate(()=>{
  speechSynthesis.getVoices=()=>[];
  speechSynthesis.dispatchEvent(new Event('voiceschanged'));
 });
 await page.locator('#testVoice').click();
 assert.deepEqual(await page.evaluate(()=>{
  const {lang,voice,rate,pitch,volume}=window.__spoken.at(-1);
  return [lang,voice??null,rate,pitch,volume];
 }),['en-US',null,1,1,1]);
 await page.evaluate(()=>window.__finishSpeech());

 // Real Web Audio and the bundled worker, with the platform engine failing.
 // Observe the signal after the volume control while leaving the output intact.
 await page.evaluate(()=>{
  const connect=AudioNode.prototype.connect;
  window.__peaks=[];
  AudioNode.prototype.connect=function(output,...args){
   if(output===this.context.destination&&this instanceof GainNode){
    const tap=this.context.createAnalyser();
    connect.call(this,tap);
    const index=window.__peaks.push(0)-1,buffer=new Float32Array(tap.fftSize);
    const timer=setInterval(()=>{
     tap.getFloatTimeDomainData(buffer);
     if(buffer.some(sample=>Math.abs(sample)>.03))window.__peaks[index]++;
     if(window.__peaks[index]>=8)clearInterval(timer);
    },35);
   }
   return connect.call(this,output,...args);
  };
 });
 // A device can also report success with no sound. The explicit switch
 // must bypass it completely and survive a settings reload.
 await page.locator('#fixSound').click();
 await page.waitForFunction(()=>window.__peaks[0]>=8);
 assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('nfl-dial:voice')).engine),'backup');
 await page.locator('#fixSound').click();
 assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('nfl-dial:voice')).engine),'device');
 await page.evaluate(()=>{
  window.__finishSpeech();
  window.__peaks=[];
  window.__deviceFailures=0;
  speechSynthesis.speak=u=>{window.__deviceFailures++;u.onerror?.({error:'synthesis-failed'});};
 });
 await page.locator('#testVoice').click();
 await page.waitForFunction(()=>window.__peaks[0]>=8);
 assert.match(await page.locator('#voiceName').textContent(),/Backup/);
 await page.waitForFunction(()=>!document.querySelector('#speechIndicator').textContent.includes('Speaking'));
 plays.push(makePlay(16,'J.Gibbs left tackle for 18 yards.'));
 await page.waitForFunction(()=>window.__peaks[1]>=8);
 assert.equal(await page.evaluate(()=>window.__deviceFailures),1);
 assert.equal(await page.evaluate(()=>window.__audios.length),0);
 assert.equal(await page.locator('#radioState').textContent(),'BROADCAST OFF');
 await page.locator('#fixSound').click();
 await page.waitForFunction(()=>window.__deviceFailures===2);
 await page.waitForFunction(()=>window.__peaks[2]>=8);

 assert.deepEqual(errors,[]);
 console.log('Browser smoke passed: mobile/desktop layout, radio playback/rotation/stations, transcript, filters, player search, voice persistence, duck/restore, corrections and data recovery.');
}finally{await browser?.close();await new Promise(r=>server.close(r));}
