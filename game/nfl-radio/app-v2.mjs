import {collegeStationSearches,collegeExternalOptions} from './college-stations.mjs';
import {college,leagueName,storagePrefix,SCOREBOARD_URL,isTop25} from './league.mjs';
import {enqueueBrowserSpeech,cancelBrowserSpeech,suspendBrowserSpeech,unlockBrowserSpeech} from './speech-queue.mjs?v=voice3';
import {team,parseSchedule,registerCollegeTeam,resolveVoice,playable,feedQueue,cycle,RadioPlayer} from './core.mjs';
import {catalog} from './catalog.mjs';
import {PROVIDERS,providerCandidates,safeListeningUrl} from './providers.mjs';
import {discoverTeamStreams,mergeInAppQueues} from './station-discovery.mjs';
import {installRotation} from './rotation.mjs';
import {installDial} from './dial.mjs';
import {registerRadioAudio,setRadioVolume,cancelRadioResume,isRadioPausedForSpeech} from './radio-audio-bridge.mjs';

const $=id=>document.getElementById(id);
const read=(key,fallback)=>{try{return JSON.parse(localStorage.getItem(`${storagePrefix}:${key}`))??fallback;}catch{return fallback;}};
const save=(key,value)=>{try{localStorage.setItem(`${storagePrefix}:${key}`,JSON.stringify(value));}catch{}if(key==='rotation')window.dispatchEvent(new CustomEvent('nfl-radio:rotation'));}
const notice=message=>{$('notice').textContent=message;};
const label=g=>`${team(g.away)?.abbreviation||g.away} vs ${team(g.home)?.abbreviation||g.home}`;
const button=(text,fn,cls='')=>{const b=document.createElement('button');b.textContent=text;b.className=cls;b.onclick=fn;return b;};
const paragraph=(text,cls='')=>{const p=document.createElement('p');p.textContent=text;p.className=cls;return p;};
const badge=(text,kind='free')=>{const s=document.createElement('span');s.className=`sourceBadge ${kind}`;s.textContent=text;return s;};

let games=[],feeds=[],current=null,requestedTeam=null,activeFeed=null,phase='idle',scheduleBusy=false,playbackToken=0;
let radioEnabled=read('broadcastEnabled',false)===true;
let selected=new Set(Array.isArray(read('rotation',[]))?read('rotation',[]).filter(v=>typeof v==='string'):[]);
let preferences=read('preferences',{});if(!preferences||typeof preferences!=='object'||Array.isArray(preferences))preferences={};
let preferencesPending=null,finishDiscovery=null;
const stationCache=new Map();
const stationPending=new Map();

const currentGame=()=>games.find(g=>g.id===current);
const rotation=()=>[...selected].filter(id=>games.some(g=>g.id===id));
const favorites=()=>read('favorites',[]);
const preferredSides=g=>[g.away,g.home].sort((a,b)=>Number(favorites().includes(b))-Number(favorites().includes(a)));
let dial,board={},events=[];
function setRotation(ids){
 selected=new Set(ids);
 save('rotation',[...selected]);renderGames();renderRotation();warmRotation();
}
window.addEventListener('nfl-radio:follow-lists',({detail})=>{
 const additions=detail.filter(id=>games.some(g=>g.id===id)&&!selected.has(id));
 if(additions.length)setRotation([...selected,...additions]);
});
function followFavorites(){
 const ids=new Set(selected);
 for(const g of games)if(favorites().some(t=>t===g.home||t===g.away))ids.add(g.id);
 if(ids.size!==selected.size)setRotation(ids);
}
function syncBoard(data){
 events=data.events;games=parseSchedule(data);
}
function restoreApp(){
 preferences=read('preferences',{});
 selected=new Set(read('rotation',[]));
 $('collegeFilter').value=read('gameFilter','all');
 window.dispatchEvent(new CustomEvent('nfl-radio:profile'));
 window.dispatchEvent(new CustomEvent('nfl-radio:preferences'));
 setRotation([...selected]);
}
const streamsFor=teamId=>stationCache.get(teamId)||[];
const externalButton=$('externalFallback');

function hideExternalFallback(){
 externalButton.hidden=true;
 externalButton.classList.remove('glow');
 externalButton.textContent='External options';
}
function showExternalFallback(){
 externalButton.hidden=false;
 externalButton.classList.add('glow');
 externalButton.textContent='NO IN-APP STREAM · EXTERNAL OPTIONS';
 notice('No stream played for this selection. Try another broadcast or choose an external provider.');
}

async function warmTeam(teamId){
 if(!teamId)return [];
 if(stationCache.has(teamId))return stationCache.get(teamId);
 if(stationPending.has(teamId))return stationPending.get(teamId);
 const work=discoverTeamStreams(teamId,{searches:college?collegeStationSearches(team(teamId)):undefined}).then(list=>{
  stationCache.set(teamId,list);
  stationPending.delete(teamId);
  renderGames();
  return list;
 }).catch(()=>{
  stationCache.set(teamId,[]);
  stationPending.delete(teamId);
  renderGames();
  return [];
 });
 stationPending.set(teamId,work);
 return work;
}
function warmGame(g){if(!g)return;void warmTeam(g.away);void warmTeam(g.home);}
// Keep foreground Play responsive when following a full college slate.
let warmGeneration=0;
async function warmRotation(){
 const generation=++warmGeneration;
 for(const id of rotation()){
  if(generation!==warmGeneration)return;
  const g=games.find(g=>g.id===id);
  if(g&&g.state!=='post')await Promise.all([warmTeam(g.away),warmTeam(g.home)]);
 }
}

function publicQueue(g,target,role){
 if(!target||role==='national'||role==='spanish')return [];
 return streamsFor(target).map(feed=>({...feed,team:target}));
}
function inAppQueue(g,target,role,preferred){
 return mergeInAppQueues(feedQueue(feeds,g,target,preferred,role),publicQueue(g,target,role));
}

function paintBroadcast(){
 const playing=radioEnabled&&phase==='playing';
 globalThis.RadioDevice?.broadcast(radioEnabled&&canPauseBroadcast());
 queueMicrotask(()=>dial?.paintRadio());
 const labels={playing:'BROADCAST ON AIR',paused:'BROADCAST PAUSED',searching:'FINDING A STATION',loading:'CONNECTING BROADCAST',buffering:'BROADCAST BUFFERING',fallback:'TRYING ANOTHER STATION',blocked:'BROADCAST NEEDS A TAP',unavailable:'BROADCAST UNAVAILABLE'};
 $('radioState').textContent=radioEnabled?(labels[phase]||'BROADCAST READY'):'BROADCAST OFF';
 $('radioPower').textContent=radioEnabled?'Turn radio off':'Turn radio on';
 $('radioPower').dataset.on=String(radioEnabled);
 $('pause').textContent=radioEnabled&&canPauseBroadcast()?'⏸':'▶';
 $('pause').setAttribute('aria-label',radioEnabled&&canPauseBroadcast()?'Pause broadcast':'Play broadcast');
 $('liveDot').classList.toggle('playing',playing);
 const nowGame=$('nowGame');
 const onAir=playing?current:'';
 if((nowGame.dataset.playingGameId||'')!==onAir){
  nowGame.dataset.playingGameId=onAir;
  window.dispatchEvent(new CustomEvent('nfl-radio:broadcast'));
 }
 if('mediaSession' in navigator)navigator.mediaSession.playbackState=playing?'playing':radioEnabled?'paused':'none';
}
const player=new RadioPlayer(()=>registerRadioAudio(globalThis.RadioDevice?RadioDevice.audio():new Audio()),(state,feed)=>{
 if(state==='unavailable'&&finishDiscovery){
  const finish=finishDiscovery;finishDiscovery=null;void finish();return;
 }
 if(!radioEnabled||state==='paused'&&isRadioPausedForSpeech()&&phase==='playing')return;
 phase=state;activeFeed=feed;
 if(feed?.team&&currentGame()&&[currentGame().away,currentGame().home].includes(feed.team)&&feed.team!==requestedTeam){
  requestedTeam=feed.team;
  for(const control of $('broadcastRoles').children)control.setAttribute('aria-pressed',String(control.dataset.role===(requestedTeam===currentGame().home?'home':'away')));
 }
 paintBroadcast();
 if(feed)$('nowStation').textContent=`${feed.name} · ${feed.gameAudio?'verified game audio':'free station stream'}`;
 const messages={
  loading:'Connecting inside Catnmice…',
  buffering:'Broadcast interrupted. Waiting for audio to resume…',
  playing:feed?.gameAudio?'Listening to verified game audio in app':'Listening to the station in app · game carriage is controlled by the broadcaster',
  paused:'Paused',
  fallback:'That stream did not play. Trying the next in-app option…',
  unavailable:'No in-app stream played.',
  blocked:'Your browser blocked autoplay. Tap ▶ once to resume the in-app stream.'
 };
 notice(messages[state]||state);
 if(state==='loading'||state==='playing'||state==='fallback')hideExternalFallback();
 if(state==='unavailable')showExternalFallback();
 if(state==='playing'&&preferencesPending===feed?.id){preferences[requestedTeam]=feed.id;save('preferences',preferences);preferencesPending=null;}
 if('mediaSession' in navigator){
  if(feed&&typeof MediaMetadata!=='undefined')navigator.mediaSession.metadata=new MediaMetadata({title:currentGame()?label(currentGame()):`${leagueName} Radio Dial`,artist:feed.name,album:'Catnmice'});
 }
});

function stopBroadcast({turnOff=false}={}){
 playbackToken++;finishDiscovery=null;
 player.stop();registerRadioAudio(null);
 activeFeed=null;preferencesPending=null;phase='idle';hideExternalFallback();
 if(turnOff){
  radioEnabled=false;save('broadcastEnabled',false);
  $('nowStation').textContent='Live stations';
  notice('Radio is off. Spoken updates have their own controls.');
 }
 paintBroadcast();
}
function enableBroadcast(){
 radioEnabled=true;save('broadcastEnabled',true);paintBroadcast();
}

async function routePlayback(g,role,manual=false){
 if(!radioEnabled||!g)return;
 stopBroadcast();
 const token=++playbackToken;
 hideExternalFallback();
 const target=role==='home'?g.home:role==='away'?g.away:requestedTeam||g.away;
 requestedTeam=target;
 for(const control of $('broadcastRoles').children)control.setAttribute('aria-pressed',String(control.dataset.role===(role|| (target===g.home?'home':'away'))));
 const alternate=target===g.away?g.home:g.away;
 const sides=role?[target]:[target,alternate];
 const verified=sides.map(id=>feedQueue(feeds,g,id,preferences[id],role));
 const queue=mergeInAppQueues(...verified,...sides.map(id=>publicQueue(g,id,role)));
 // A verified feed can start before directory searches finish. If it fails,
 // wait for any remaining candidates before surfacing external providers.
 if(!['national','spanish'].includes(role)&&sides.some(id=>!stationCache.has(id))){
  finishDiscovery=async()=>{
   phase='searching';paintBroadcast();
   $('nowStation').textContent='Finding stations…';
   notice('Checking available stations for '+label(g)+'.');
   const found=await Promise.all(sides.map(warmTeam));
   if(token!==playbackToken||!radioEnabled||current!==g.id)return;
   const tried=new Set(queue.map(f=>f.streamUrl));
   const remaining=mergeInAppQueues(...found).filter(f=>!tried.has(f.streamUrl));
   if(manual)preferencesPending=remaining[0]?.id;
   player.select(remaining);
  };
 }
 if(manual)preferencesPending=queue[0]?.id;
 player.select(queue);
}

function selectGame(id,teamId,fromVoice=false,role){
 if(!fromVoice)cancelSpeech();
 const g=games.find(item=>item.id===id);if(!g)return;
 current=id;requestedTeam=teamId||preferredSides(g)[0];preferencesPending=null;
 $('nowGame').dataset.gameId=id;
 window.dispatchEvent(new CustomEvent('nfl-radio:selection',{detail:{gameId:id}}));
 if(radioEnabled){
  for(const id of [g.home,g.away])if(stationCache.get(id)?.length===0)stationCache.delete(id);
  warmGame(g);
 }
 $('nowGame').textContent=`${label(g)} · ${g.state==='in'?'LIVE':g.state==='post'?'FINAL':new Date(g.date).toLocaleString([],{weekday:'short',hour:'numeric',minute:'2-digit'})}`;
 if(radioEnabled)void routePlayback(g,role,!!role);
 renderRotation();
}
function selectRole(role){
 cancelSpeech();const g=currentGame();
 if(!g){
  const first=dial.preferred();
  if(!first){notice('Choose a game first.');return;}
  enableBroadcast();return selectGame(first.id,first[role],false,role);
 }
 if(role==='home'||role==='away')requestedTeam=g[role];
 enableBroadcast();
 void routePlayback(g,role,true);
}
function selectInAppStation(feed){
 cancelSpeech();const g=currentGame();if(!g)return;
 const target=feed.team||requestedTeam;
 stopBroadcast();enableBroadcast();
 requestedTeam=target;preferencesPending=feed.id;hideExternalFallback();
 let queue;
 if(feed.gameAudio&&playable(feed,g)){
  const rest=inAppQueue(g,target,feed.language==='es'?'spanish':undefined,feed.id);
  queue=[feed,...rest.filter(item=>item.id!==feed.id)];
 }else{
  const rest=mergeInAppQueues(streamsFor(target),feedQueue(feeds,g,target,preferences[target]));
  queue=[feed,...rest.filter(item=>item.id!==feed.id)];
 }
 player.select(queue);
 if($('stationDialog').open)$('stationDialog').close();
}
function nextGame(direction){
 const ids=rotation();
 if(ids.length===1&&ids[0]===current){notice('Follow another game to switch broadcasts.');return;}
 const id=cycle(ids,current,direction);if(id)selectGame(id);else notice('Follow games to switch broadcasts.');
}
function canPauseBroadcast(){return ['playing','loading','searching','buffering','fallback'].includes(phase);}
function pauseBroadcast(){
 cancelRadioResume();
 if(!radioEnabled||!canPauseBroadcast())return;
 if(phase==='searching'||!player.audio){stopBroadcast();phase='paused';paintBroadcast();notice('Paused');}
 else player.pause();
}
function toggle(){
 cancelSpeech();
 if(radioEnabled&&canPauseBroadcast())pauseBroadcast();
 else startBroadcast();
}
function startBroadcast(){
 enableBroadcast();
 if(player.audio&&['paused','blocked'].includes(phase))player.resume();
 else if(currentGame())void routePlayback(currentGame());
 else if(dial.preferred())selectGame(dial.preferred().id);
 else notice('Waiting for the schedule. Try refreshing Games.');
}

function renderGames(){dial?.render();}
function availability(g){
 const verified=feeds.some(f=>playable(f,g));
 const found=streamsFor(g.away).length+streamsFor(g.home).length;
 return verified?'Verified game feed':found?found+' station stream'+(found===1?'':'s')+' · game coverage varies':
  stationPending.has(g.away)||stationPending.has(g.home)?'Finding stations…':
  stationCache.has(g.away)&&stationCache.has(g.home)?'No station found':'Listen to check station availability';
}
function listen(g){
 if(!g)return;
 dial.go('listen');
 if(current===g.id&&canPauseBroadcast())return;
 if(current===g.id&&phase==='paused')return startBroadcast();
 enableBroadcast();selectGame(g.id);
}

function renderRotation(){
 $('rotation').replaceChildren();
 for(const id of rotation()){
  const g=games.find(item=>item.id===id);if(!g)continue;
  const b=button('',()=>listen(g),'dialButton'+(current===id?' active':''));
  const strong=document.createElement('strong');strong.textContent=label(g);
  const small=document.createElement('small');small.textContent=g.state==='in'?'● Live · '+g.status:g.status;
  b.append(strong,small);$('rotation').append(b);
 }
 if(!$('rotation').children.length)$('rotation').append(paragraph('Follow games to switch between them here.','settingHint'));
 dial?.paintRadio();
 for(const id of ['prev','next','miniNext'])$(id).disabled=!rotation().length;
}

const sourceBadges=(labelText='IN APP')=>{const box=document.createElement('div');box.className='sourceBadges';box.append(badge('FREE','free'),badge(labelText,'providerTag'));return box;};
function inAppRow(feed){
 const row=document.createElement('div');row.className='station sourceOption';row.append(sourceBadges(feed.gameAudio?'VERIFIED GAME':'DIRECT STREAM'));
 row.append(button(`${activeFeed?.id===feed.id?'●':'▶'} ${feed.name}`,()=>selectInAppStation(feed)),paragraph(feed.gameAudio?'Verified authorized game audio.':'Public station stream plays directly in Catnmice. The station may substitute non-game programming online.'));
 return row;
}
function externalCandidatesFor(g,target,role){
 if(college)return collegeExternalOptions(team(target));
 const raw=providerCandidates(catalog,g,target,role,preferences[target]);
 const options=[];
 for(const option of raw){
  const converted=option.type==='widget'?{...option,type:'external',inApp:false,url:option.widget?.url,label:`${option.widget?.name||option.label} · ${PROVIDERS[option.provider]?.name||option.provider}`,detail:'EXTERNAL ONLY · This provider player does not meet Catnmice single-tap in-app playback requirements.'}:option;
  if(converted.url&&safeListeningUrl(converted.url))options.push(converted);
 }
 const seen=new Set();
 return options.filter(option=>{const key=option.url;if(seen.has(key))return false;seen.add(key);return true;});
}
function externalRow(option){
 const row=document.createElement('div');row.className='station sourceOption externalSource';
 const box=document.createElement('div');box.className='sourceBadges';box.append(badge(option.auth==='none'?'FREE':'LOGIN',option.auth==='none'?'free':'login'),badge('EXTERNAL','externalTag'));row.append(box);
 const a=document.createElement('a');a.className='provider';a.href=option.url;a.target='_blank';a.rel='noopener noreferrer';a.textContent=`Open ${option.label} ↗`;
 row.append(a,paragraph(option.detail||'External provider option.'));return row;
}
function stations(includeExternal=false){
 const g=currentGame()||dial.preferred();if(!g){notice('Choose a game first.');return;}
 if(!currentGame()){
  current=g.id;requestedTeam=preferredSides(g)[0];
  $('nowGame').dataset.gameId=current;
  renderRotation();
 }
 const target=requestedTeam||g.away;
 if(!stationCache.has(target)){
  warmTeam(target).then(()=>{if($('stationDialog').open&&current===g.id&&requestedTeam===target)stations(includeExternal);});
 }
 $('stationHint').textContent=includeExternal?`${label(g)} · No stream played for this selection. External services are listed separately.`:`${label(g)} · Only streams that can play inside Catnmice are shown. External providers stay hidden until all in-app choices fail.`;
 const list=$('stationList');list.replaceChildren();
 const roles=document.createElement('div');roles.className='roles';for(const role of ['home','away','national','spanish'])roles.append(button(roleLabel(role,g),()=>{ $('stationDialog').close();selectRole(role); }));list.append(roles);
 const h=document.createElement('h3');h.textContent='PLAY IN APP';list.append(h);
 const direct=feedQueue(feeds,g,target,preferences[target]);
 const discovered=streamsFor(target);
 const inApp=mergeInAppQueues(direct,discovered);
 if(inApp.length)for(const feed of inApp)list.append(inAppRow(feed));
 else list.append(paragraph(stationPending.has(target)?'Still searching free direct streams…':'No playable in-app stream was found for this selection.'));
 if(includeExternal){
  const eh=document.createElement('h3');eh.textContent='EXTERNAL ONLY · OPTIONAL';list.append(eh);
  const options=externalCandidatesFor(g,target);
  if(options.length)for(const option of options)list.append(externalRow(option));
  else list.append(paragraph('No verified external provider destination is mapped for this broadcast.'));
 }
 if(!$('stationDialog').open)$('stationDialog').showModal();
}

async function json(url){if(globalThis.RadioDevice&&url===SCOREBOARD_URL)return RadioDevice.json(url);const controller=new AbortController();const timer=setTimeout(()=>controller.abort(),12000);try{const r=await fetch(url,{cache:'no-store',signal:controller.signal});if(!r.ok)throw new Error(`HTTP ${r.status}`);return await r.json();}finally{clearTimeout(timer);}}
async function refresh(){
 if(scheduleBusy)return;scheduleBusy=true;$('refresh').disabled=true;
 try{
  const results=await Promise.allSettled([json(SCOREBOARD_URL),json('./nfl-radio/feeds.json')]);
  if(results[1].status==='fulfilled'&&Array.isArray(results[1].value.feeds))feeds=results[1].value.feeds.filter(f=>f&&typeof f.id==='string'&&typeof f.name==='string');
  if(results[0].status==='rejected')throw results[0].reason;
  board=results[0].value;syncBoard(board);
  const period=JSON.stringify([board.season?.year,board.season?.type,board.week?.number]);
  if(games.length&&read('followFavorites',false)&&read('lastWeek','')!==period){followFavorites();save('lastWeek',period);}
  window.dispatchEvent(new CustomEvent('nfl-radio:scoreboard',{detail:results[0].value}));save('schedule',{at:Date.now(),games});
  $('scheduleStatus').textContent=`${results[0].value.week?.number?'Week '+results[0].value.week.number+' · ':''}Updated ${new Date().toLocaleTimeString([],{hour:'numeric',minute:'2-digit'})}`;
  warmRotation();$('offline').hidden=true;
 }catch{
  if(!games.length){const cached=read('schedule',null);if(cached&&Date.now()-cached.at<86400000&&Array.isArray(cached.games))games=cached.games.filter(g=>{if(college&&g?.homeTeam&&g?.awayTeam){registerCollegeTeam(g.homeTeam);registerCollegeTeam(g.awayTeam);}return g&&team(g.home)&&team(g.away)&&Number.isFinite(Date.parse(g.date));});}
  $('scheduleStatus').textContent=games.length?'Offline · showing cached schedule, live status may be outdated':'Schedule unavailable. Check your connection and retry.';
  $('offline').hidden=false;$('offline').textContent=$('scheduleStatus').textContent;
 }finally{scheduleBusy=false;$('refresh').disabled=false;renderGames();renderRotation();}
}

function speak(text,then){
 const token=commandSerial,key=`voice-command:${token}`;
 let done=false;
 const finish=()=>{if(done)return;done=true;clearTimeout(timer);if(token===commandSerial)then?.();};
 // Keep the existing command fallback if the browser never finishes its utterance.
 const timer=setTimeout(()=>{cancelBrowserSpeech(item=>item.key===key);finish();},then?5000:Math.max(9000,text.length*100));
 unlockBrowserSpeech();
 const queued=enqueueBrowserSpeech(text,{source:'voice-command',key,rate:1.08,shouldPlay:()=>token===commandSerial,onEnd:finish,onError:finish});
 if(!queued)finish();
}
let commandSerial=0;
function cancelSpeech(){commandSerial++;cancelBrowserSpeech(item=>item.source==='voice-command');}
function handleCommand(text){
 cancelSpeech();
 const command=new CustomEvent('nfl-radio:list-command',{detail:{text},cancelable:true});
 if(!window.dispatchEvent(command)){
  if(command.detail.error){notice(command.detail.error);speak(command.detail.error);}
  else dial.go('listen');
  return;
 }
 if(auto.command(text))return;const token=commandSerial;const result=resolveVoice(text,games,currentGame());notice(`Heard: “${text}”`);
 if(result.kind==='game'){
  pauseBroadcast();const phrase=result.matchup?`${team(result.team).name} versus ${team(result.game.home===result.team?result.game.away:result.game.home).name}`:team(result.team).name;
  speak(phrase,()=>{if(token===commandSerial){enableBroadcast();selectGame(result.game.id,result.team,true);}});
 }else if(result.kind==='feed')selectRole(result.role);
 else if(result.kind==='cycle')nextGame(result.direction);
 else if(result.kind==='nextStation'){
  const g=currentGame();if(!g)return notice('Choose a game first.');const queue=inAppQueue(g,requestedTeam,undefined,preferences[requestedTeam]);
  if(!queue.length){enableBroadcast();void routePlayback(g);return;}
  const index=queue.findIndex(f=>f.id===activeFeed?.id);selectInAppStation(queue[(index+1+queue.length)%queue.length]);
 }else if(result.kind==='pause')pauseBroadcast();
 else if(result.kind==='resume')startBroadcast();
 else{notice(result.message);speak(result.message);}
}

function roleLabel(role,g){
 if(role==='home'||role==='away')return g?(team(g[role])?.nickname||g[role])+' radio':role==='home'?'Home':'Away';
 return role==='national'?'National':'Spanish';
}
for(const role of ['home','away','national','spanish']){
 const b=button(roleLabel(role),()=>selectRole(role));b.dataset.role=role;$('broadcastRoles').append(b);
}
$('listening').onclick=()=>{$('listeningDialog').showModal();};
$('closeListening').onclick=()=>$('listeningDialog').close();
$('refresh').onclick=refresh;$('stations').onclick=()=>stations(false);$('closeStations').onclick=()=>$('stationDialog').close();
externalButton.onclick=()=>stations(true);
$('prev').onclick=()=>nextGame(-1);$('next').onclick=()=>nextGame(1);$('pause').onclick=toggle;
$('radioPower').onclick=()=>{cancelSpeech();if(radioEnabled)stopBroadcast({turnOff:true});else startBroadcast();};
$('commandForm').onsubmit=e=>{e.preventDefault();const text=$('command').value.trim();if(text)handleCommand(text);$('command').value='';};

// Android launches the radio directly from the hub, so return to its shell.
if(window.top===window)for(const link of document.querySelectorAll('a[href="/lobby/lobby.html"]'))link.href='/';

const Recognition=window.SpeechRecognition||window.webkitSpeechRecognition;
const mic=$('mic');
let recognition=null,held=false,voiceTimer=null,heldAudio=null,heldVolume=1;
function resetMic(){
 clearTimeout(voiceTimer);
 recognition=null;held=false;
 mic.setAttribute('aria-pressed','false');mic.textContent='🎙 HOLD TO TALK';
 if(heldAudio)heldAudio.volume=heldVolume;
 heldAudio=null;
 suspendBrowserSpeech(false);
}
function release(cancel=false){
 const session=recognition;
 if(!session)return;
 held=false;mic.setAttribute('aria-pressed','false');mic.textContent='🎙 HOLD TO TALK';
 if(cancel){
  resetMic();
  try{session.abort();}catch{}
  return;
 }
 // A denied or interrupted recognizer may never emit end. Don't leave
 // the announcer paused indefinitely when the user releases the button.
 clearTimeout(voiceTimer);
 voiceTimer=setTimeout(()=>release(true),2000);
 try{session.stop();}catch{release(true);}
}
function hold(){
 if(held||recognition)return;
 let session;
 try{session=new Recognition();}catch{notice('Voice could not start. Type a team below.');return;}
 cancelSpeech();
 const token=commandSerial,wasPlaying=phase==='playing';
 let text='';
 recognition=session;held=true;
 suspendBrowserSpeech(true);
 mic.setAttribute('aria-pressed','true');mic.textContent='LISTENING… RELEASE TO SWITCH';
 heldAudio=player.audio;heldVolume=heldAudio?.volume??1;
 if(heldAudio)heldAudio.volume=Math.min(heldVolume,.12);
 session.lang='en-US';session.continuous=true;session.interimResults=true;
 session.onstart=()=>{if(session===recognition&&!held)release();};
 session.onresult=e=>{
  if(session!==recognition)return;
  text=Array.from(e.results).map(r=>r[0].transcript).join(' ').trim();
  notice('Hearing: '+text);
 };
 session.onerror=e=>{
  if(session!==recognition)return;
  resetMic();
  notice(e.error==='not-allowed'?'Microphone permission denied. Allow the microphone or type a team below.':`Voice unavailable (${e.error}). Type a team below.`);
 };
 session.onend=()=>{
  if(session!==recognition)return;
  resetMic();
  if(token!==commandSerial)return;
  if(text)handleCommand(text);
  else if(wasPlaying)notice('No team heard. Hold to talk again, or type below.');
 };
 voiceTimer=setTimeout(()=>release(),15000);
 try{session.start();}catch{release(true);notice('Voice could not start. Type a team below.');}
}
window.addEventListener('nfl-radio:device-stop',()=>{
 // Invalidate command continuations before canceling their speech. An
 // interrupted "switch to ..." confirmation must not start a new station.
 commandSerial++;
 cancelRadioResume();
 stopBroadcast({turnOff:true});
 cancelBrowserSpeech();
 release(true);
 window.dispatchEvent(new CustomEvent('nfl-radio:announcer',{detail:{enabled:false}}));
});
window.addEventListener('nfl-radio:stop-listening',()=>release(true));
if(!Recognition||!window.isSecureContext){mic.disabled=true;mic.textContent='VOICE UNAVAILABLE · TYPE BELOW';}
else{
 mic.onpointerdown=e=>{if(e.button!==0)return;e.preventDefault();mic.setPointerCapture(e.pointerId);hold();};mic.onpointerup=e=>{e.preventDefault();release();};mic.onpointercancel=()=>{release(true);};mic.oncontextmenu=e=>e.preventDefault();mic.onkeydown=e=>{if((e.key===' '||e.key==='Enter')&&!e.repeat){e.preventDefault();hold();}};mic.onkeyup=e=>{if(e.key===' '||e.key==='Enter'){e.preventDefault();release();}};window.addEventListener('blur',()=>{if(held){release(true);}});
}
if('mediaSession' in navigator)for(const [action,handler]of Object.entries({play:()=>{if(radioEnabled&&phase!=='playing')startBroadcast();},pause:pauseBroadcast,previoustrack:()=>nextGame(-1),nexttrack:()=>nextGame(1)})){try{navigator.mediaSession.setActionHandler(action,handler);}catch{}}
window.addEventListener('pagehide',event=>{release(true);if(event.persisted)return;cancelSpeech();cancelBrowserSpeech();stopBroadcast();});
window.addEventListener('online',()=>{
 for(const [id,items] of stationCache)if(!items.length)stationCache.delete(id);
 refresh();
 if(radioEnabled&&phase==='unavailable'&&currentGame())void routePlayback(currentGame());
});document.addEventListener('visibilitychange',()=>{if(!document.hidden)refresh();});
document.title=`${leagueName} Radio · Catnmice`;
$('leagueHeading').textContent=college?'CFB ▾':'NFL ▾';
for(const link of document.querySelectorAll('[data-league]')){if((link.dataset.league==='college')===college)link.setAttribute('aria-current','page');}
$('collegeFilters').hidden=!college;
$('collegeFilter').value=read('gameFilter','all');
$('collegeFilter').onchange=()=>{save('gameFilter',$('collegeFilter').value);renderGames();};
$('playByPlayScoreScope').options[1].textContent=`All started ${leagueName} games`;
$('command').placeholder=college?'Ohio State / away broadcast':'Lions / away broadcast';
const auto=installRotation({read,save,rotation,currentGame,selectGame,nextGame,toggle,hold,release,speak,notice,games:()=>games,phase:()=>phase,favorites,
 available:g=>preferredSides(g).find(id=>inAppQueue(g,id,undefined,preferences[id]).length)});
window.addEventListener('nfl-radio:resume-blocked',()=>{if(radioEnabled&&phase==='playing'){phase='blocked';paintBroadcast();notice('Tap play to resume your station.');}});
dial=installDial({read,save,rotation,currentGame,setRotation,listen,availability,roleLabel,toggle,followFavorites,restoreApp,setRadioVolume,drive:auto.drive,
 games:()=>games,events:()=>events,week:()=>board.week?.number,season:()=>board.season,
 radio:()=>({audio:player.audio,phase,radioEnabled,requestedTeam,activeFeed,canPause:canPauseBroadcast()}),syncBoard});
hideExternalFallback();paintBroadcast();refresh();setInterval(()=>{if(!document.hidden)refresh();if(radioEnabled&&activeFeed?.gameAudio&&!playable(activeFeed,currentGame()))void routePlayback(currentGame());},60000);
