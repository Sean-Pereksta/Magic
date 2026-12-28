import {loadNaturalVoice,onNaturalVoiceStatus,naturalVoiceReady,backupVoiceAvailable} from './natural-voice.mjs?v=voice3';
import {readSettings as readRecapSettings} from './game-updates.mjs?v=android2';
import {gamePlayerStats,playStatFooter} from './player-stats.mjs';
import {gameAlert,gameSnapshot,playerAlerts,commentary,applyPreset} from './announcer.mjs';
import {installAnnouncerControls,gameRules} from './announcer-controls.mjs';
import {createCallLog} from './call-log.mjs?v=voice3';
import {installListenLog} from './listen-log.mjs?v=voice3';
import {installTranscript} from './transcript.mjs?v=voice3';
import {mixGames,mixRule} from './list-mix.mjs';
import {installStatsView,listIds,listRoster,playerVoiceIds,fantasyPoints} from './stats-view.mjs';
import {installFieldView} from './field-view.mjs';
import {leagueName,storagePrefix,API,SCOREBOARD_URL} from './league.mjs';
import {browserSpeechAvailable,usableDeviceVoices,retryDeviceVoice,cancelBrowserSpeech,enqueueBrowserSpeech,getBrowserSpeechQueueState,playBrowserSpeechNow,removeQueuedSpeech,resumeBrowserSpeech,unlockBrowserSpeech,onBrowserSpeechQueueState} from './speech-queue.mjs?v=voice3';
import {configureRadioMix,setRadioDucked} from './radio-audio-bridge.mjs';
import {PLAY_TYPES,formatPlay,mergePlayers,summaryPlayers,rosterPlayers,shouldAnnouncePlay} from './play-formatter.mjs';
import {createPlayTracker,playIdentity,playsFromSummary} from './play-tracker.mjs';
import {STORAGE_KEY,readPlayByPlaySettings,settingsForGame,selectedGameIds,normalizeScoreInterval} from './play-settings.mjs';
import {readVoiceSettings,saveVoiceSettings,englishVoices,playVoiceOptions,SYSTEM_VOICE,chooseVoice} from './voice-settings.mjs?v=voice3';
export {readPlayByPlaySettings,selectedGameIds,normalizeScoreInterval,DEFAULT_SCORE_INTERVAL_MINUTES,MAX_SCORE_INTERVAL_MINUTES} from './play-settings.mjs';
export const PLAY_POLL_MS=5000;


const searchKey=value=>String(value??'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
const clean=value=>String(value??'').replace(/\s+/g,' ').trim();
const canonical=value=>({WSH:'WAS',JAC:'JAX',LA:'LAR'}[value]||value);
const scoreNumber=value=>Number.isFinite(Number(value))?Number(value):0;
const competition=event=>event?.competitions?.[0]||null;
const competitors=event=>competition(event)?.competitors||[];
const teamLabel=entry=>entry?.team?.shortDisplayName||entry?.team?.name||entry?.team?.displayName||entry?.team?.abbreviation||'';
const gameState=event=>competition(event)?.status?.type?.state||event?.status?.type?.state||'pre';
function eventMatchup(event){return ['away','home'].map(role=>canonical(competitors(event).find(c=>c.homeAway===role)?.team?.abbreviation)).filter(Boolean);}
export function radioLabelMatchup(label){const match=clean(label).match(/^([A-Z]{2,3})\s+vs\s+([A-Z]{2,3})\b/);return match?[canonical(match[1]),canonical(match[2])]:[];}
export function matchupMatchesRadioLabel(matchup,label){const current=radioLabelMatchup(label);return current.length===2&&matchup?.length===2&&current[0]===canonical(matchup[0])&&current[1]===canonical(matchup[1]);}
export function eventMatchesRadioLabel(event,label){return matchupMatchesRadioLabel(eventMatchup(event),label);}
export function latestPlayAnnouncement(event,{players=[]}={}){
  const raw=competition(event)?.situation?.lastPlay;
  if(!raw||gameState(event)!=='in')return null;
  const formatted=formatPlay(raw,{event,players:mergePlayers(players,summaryPlayers(null,event))});
  return formatted.text?{...formatted,gameId:String(event.id),key:playIdentity(raw),matchup:eventMatchup(event),raw,play:formatted.text,speech:formatted.text}:null;
}
export function collectNewPlayAnnouncements(events,selectedIds,seenKeys=new Map(),{announceInitial=false,settings={},players=[]}={}){
  const selected=new Set((selectedIds||[]).map(String)),announcements=[];
  for(const event of events||[]){
    if(!selected.has(String(event.id)))continue;
    const out=latestPlayAnnouncement(event,{players});if(!out)continue;
    const previous=seenKeys.get(out.gameId);
    const seen=previous instanceof Set?previous:new Set(previous?[previous]:[]);
    const fresh=!seen.has(out.key);seen.add(out.key);seenKeys.set(out.gameId,seen);
    if(fresh&&(previous||announceInitial)&&shouldAnnouncePlay(out.raw,settingsForGame(settings,out.gameId),{event,players,formatted:out}))announcements.push(out);
  }
  return announcements;
}
function scoreStatusLabel(event){
  const c=competition(event);
  const state=gameState(event);
  const detail=clean(c?.status?.type?.shortDetail||c?.status?.type?.detail||event?.status?.type?.shortDetail||event?.status?.type?.detail);
  if(state==='post')return 'Final';
  if(/half/i.test(detail))return 'Halftime';
  return '';
}

export function scoreLine(event){
  const state=gameState(event);
  if(state==='pre')return '';
  const away=competitors(event).find(c=>c.homeAway==='away');
  const home=competitors(event).find(c=>c.homeAway==='home');
  const awayName=teamLabel(away);
  const homeName=teamLabel(home);
  if(!awayName||!homeName)return '';
  const prefix=scoreStatusLabel(event);
  const line=`${awayName} ${scoreNumber(away?.score)}, ${homeName} ${scoreNumber(home?.score)}.`;
  return prefix?`${prefix}: ${line}`:line;
}

export function buildScoreUpdateSpeech(events,{selectedIds=[],scope='rotation'}={}){
  const selected=new Set((selectedIds||[]).map(String));
  const lines=(events||[])
    .filter(event=>gameState(event)!=='pre')
    .filter(event=>scope==='all'||selected.has(String(event?.id??'')))
    .map(scoreLine)
    .filter(Boolean);
  return lines.length?`${leagueName} score update. ${lines.join(' ')}`:'';
}

async function fetchJson(url){
  if(globalThis.RadioDevice)return RadioDevice.json(url);
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),9000);
  try{const response=await fetch(url,{cache:'no-store',signal:controller.signal});if(!response.ok)throw new Error(`HTTP ${response.status}`);return await response.json();}finally{clearTimeout(timer);}
}
function element(tag,text,attrs={}){
  const node=document.createElement(tag);if(text!=null)node.textContent=text;
  for(const [key,value] of Object.entries(attrs))if(key==='class')node.className=value;else if(key in node)node[key]=value;else node.setAttribute(key,value);
  return node;
}
export function installLivePlayByPlay(){
  if(typeof document==='undefined'||!document.getElementById('activeGame'))return;
  const $=id=>document.getElementById(id);
  let settings=readPlayByPlaySettings(),voiceSettings=readVoiceSettings();
  let recapsEnabled=readRecapSettings().enabled;
  let gameOptionsKey='',playerPaintKey='',listeningGamesKey='',lastSpoken='',heroKey='';
  let events=[],viewedGame='',polling=false,nextScoreAt=Date.now()+settings.scoreIntervalMinutes*60000,disposed=false,dataFailed=false;
  let renderPending=false,viewOnly='',outsideEvent=null,mutedUntil=0,muteTimer;
  const muted=()=>Date.now()<mutedUntil;
  const automatic=()=>settings.enabled&&!muted();
  const alertBaseline=new Map(),phrasing=new Map();
  const emit=(name,detail)=>window.dispatchEvent(new CustomEvent('nfl-radio:'+name,{detail}));
  const callLog=createCallLog();
  const tracker=createPlayTracker(),summaries=new Map(),rosters=new Map(),playersByGame=new Map(),historyStatus=new Map();
  const liveGames=new Set(),gameRequests=new Map();
  const fields=installFieldView();
  const statsView=installStatsView(),statsByGame=new Map();
  const paintFields=()=>fields?.render(events,targetIds(),id=>tracker.history(id).at(-1),{stale:dataFailed,focusedGame:viewedGame,getSummary:id=>summaries.get(String(id))?.data,isStale:id=>!!summaries.get(String(id))?.failed,getFooter:id=>playStatFooter(tracker.history(id).at(-1),statsByGame.get(id)||[])});
  const save=()=>{try{localStorage.setItem(STORAGE_KEY,JSON.stringify(settings));}catch{}};
  const currentRadioId=()=>$('nowGame')?.dataset.gameId||'';
  const onAirGame=()=>$('nowGame')?.dataset.playingGameId||'';
  const monitored=()=>selectedGameIds();
  const selectedPlayers=id=>settings.selectedPlayersByGame[String(id)]||[];
  const rule=id=>{
    const options=settingsForGame(settings,id);
    if(settings.listOnly)return mixRule(options,listIds());
    options.selectedPlayerIds=[...new Set([...options.selectedPlayerIds,...playerVoiceIds()])];
    return options;
  };
  const playerPicks=id=>{
    const selected=settings.listOnly?[]:selectedPlayers(id),ids=new Set(settings.listOnly?listIds():playerVoiceIds());
    return [...selected,...(playersByGame.get(id)||[]).filter(p=>ids.has(p.id)&&!selected.some(s=>s.id===p.id))];
  };
  const targetIds=()=>{
    const ids=monitored();
    if(viewOnly&&!ids.includes(viewOnly))ids.push(viewOnly);
    if(!events.some(e=>ids.includes(String(e.id)))){
      const featured=events.find(e=>gameState(e)==='in')||events[0];
      if(featured)ids.push(String(featured.id));
    }
    return ids;
  };
  const currentBoard=()=>outsideEvent?events.filter(e=>e!==outsideEvent):events;
  const followLists=()=>{
    if(settings.enabled&&settings.listOnly)emit('follow-lists',mixGames(currentBoard(),listRoster()));
  };
  const targets=()=>{const ids=new Set(targetIds());return events.filter(event=>ids.has(String(event.id)));};
  const rotationEvents=()=>{const ids=new Set(monitored());return currentBoard().filter(event=>ids.has(String(event.id)));};
  const gameName=event=>eventMatchup(event).join(' vs ')||event?.shortName||'Game';
  const canHear=event=>{
    const id=String(event.id),options=rule(id);
    if(options.mode==='off'||(!settings.includeRadioGame&&onAirGame()===id))return false;
    if(options.mode!=='players'||options.alerts.length)return true;
    return playerPicks(id).length>0||(settings.listOnly&&mixGames([event],listRoster()).length>0);
  };
  const currentEvent=()=>events.find(e=>String(e.id)===viewedGame);
  const renderLiveUpdates=()=>{
    if(renderPending)return;
    renderPending=true;
    requestAnimationFrame(()=>{
      renderPending=false;
      if(disposed)return;
      paintHero();
      if($('playByPlayDialog').open)paintPlayers();
    });
  };
  const logView=installListenLog({
    onReplay:row=>{
      // Selecting a queued play moves it to the front without a duplicate.
      removeQueuedSpeech(item=>item.key===row.key);
      playOnDemand(row.text,{
        source:'listen-replay',key:'listen-replay:'+row.key,...playVoiceOptions(row,voiceSettings.style),
        onEnd:()=>{row.status='played';paintLog();}
      });
    },
    onStop:row=>{
      if(getBrowserSpeechQueueState().current?.key===row.key)row.status='skipped';
      cancelBrowserSpeech(item=>item.key===row.key||item.key==='listen-replay:'+row.key);
      paintLog();
    }
  });
  $('jumpToLog').onclick=()=>{
    document.body.classList.remove('radioOnly');
    $('listenLog').focus({preventScroll:true});
    $('listenLog').scrollIntoView({block:'start'});
  };
  function paintLog(){
    const games=rotationEvents().filter(canHear);
    const rules=new Map(games.map(game=>[String(game.id),{event:game,options:rule(game.id)}]));
    const rows=callLog.rows(rules.keys(),entry=>{
      const {event,options}=rules.get(entry.gameId);
      return shouldAnnouncePlay(entry.raw,options,{event,players:playersByGame.get(entry.gameId)||[],formatted:entry});
    });
    const current=getBrowserSpeechQueueState().current;
    // A correction can change a queued row. Keep an active utterance's
    // displayed text stable until it finishes.
    if(current){
      const index=rows.findIndex(row=>row.key===current.key||'listen-replay:'+row.key===current.key);
      if(index>=0&&rows[index].text!==current.text)rows[index]={...rows[index],text:current.text};
    }
    logView.render({rows,gameCount:games.length,stale:dataFailed||games.some(game=>summaries.get(String(game.id))?.failed)});
  }
  const allowed=entry=>{
    const event=events.find(e=>String(e.id)===entry.gameId);
    const latest=tracker.history(entry.gameId).find(play=>play.key===entry.key)||entry;
    const directListHit=settings.listOnly&&listIds().length&&rule(entry.gameId).mode!=='off'&&
      (settings.includeRadioGame||onAirGame()!==entry.gameId);
    return !!event&&event!==outsideEvent&&automatic()&&monitored().includes(entry.gameId)&&(directListHit||canHear(event))&&
      shouldAnnouncePlay(latest.raw,rule(entry.gameId),{event,players:playersByGame.get(entry.gameId)||[],formatted:latest});
  };
  const status=message=>{$('playByPlayStatus').textContent=message;};
  const replayKey=entry=>`transcript-replay:${entry.gameId}:${entry.key}`;
  function paintReplayButtons(state){
    const active=['transcript-replay','listen-replay'].includes(state.current?.source)?state.current.key:'';
    for(const button of document.querySelectorAll('.replayPlay[data-speech-key]')){
      const playing=button.dataset.speechKey===active;
      button.textContent=playing?'■':'🔊';
      button.setAttribute('aria-pressed',String(playing));
      button.setAttribute('aria-label',`${playing?'Stop':'Play'} audio for ${button.dataset.playLabel}`);
      button.title=playing?'Stop replay':'Replay this play';
      button.disabled=!state.available;
    }
  }
  const paintVoiceState=(state=getBrowserSpeechQueueState())=>{
    const ready=rotationEvents().filter(canHear),live=ready.filter(event=>gameState(event)==='in').length;
    const silent=voiceSettings.volume===0;
    const pending=!globalThis.RadioDevice&&!state.activated&&!state.starting&&!state.speaking&&(settings.enabled||recapsEnabled);
    $('resumeVoice').hidden=silent||!state.available||(!state.blocked&&!pending);
    const backup=state.usingBackup||voiceSettings.engine==='backup';
    for(const id of ['fixSound','fixSoundSettings']){
      $(id).textContent=silent?'Unmute voice':backup||!backupVoiceAvailable()?(globalThis.RadioDevice?'Use Android voice':'Use browser voice'):'Use backup voice';
      $(id).title='Switch voices and play a sound check at full announcer volume';
    }
    const candidate=events.find(e=>String(e.id)===currentRadioId())||currentEvent();
    const follow=$('followForSpeech');
    follow.hidden=!settings.enabled||!candidate||candidate===outsideEvent||monitored().includes(String(candidate.id));
    if(!follow.hidden){
      follow.textContent='Follow '+gameName(candidate);
      follow.onclick=()=>emit('follow-for-speech',{gameId:String(candidate.id)});
    }
    const indicator=$('speechIndicator');
    const queue=state.queued?` · ${state.queued} queued`:'';
    let message='Play calls off',tone='off';
    if(!state.available){message='Voice unavailable in this browser';tone='attention';}
    else if(silent){message='Voice volume is muted';tone='attention';}
    else if(state.blocked||pending){message=(state.blocked?'Voice needs a tap':'Tap to start voice')+queue;tone='attention';}
    else if(state.suspended){message='Voice paused for microphone'+queue;tone='attention';}
    else if(state.speaking){message=(['transcript-replay','listen-replay'].includes(state.current?.source)?'Playing replay':'Speaking')+queue;tone='speaking';}
    else if(state.starting){message=(['transcript-replay','listen-replay'].includes(state.current?.source)?'Starting replay':'Starting audio')+queue;tone='on';}
    else if(muted()){message='Announcements muted until '+new Date(mutedUntil).toLocaleTimeString([],{hour:'numeric',minute:'2-digit'});}
    else if(settings.enabled){
      tone='on';
      if(dataFailed)message='Play calls on · reconnecting to ESPN';
      else if(!monitored().length)message='Play calls on · add games to your rotation';
      else if(!events.length)message='Play calls on · waiting for the schedule';
      else if(!ready.length)message=!settings.includeRadioGame&&onAirGame()?'Play calls on · on-air game excluded':'Play calls on · choose games or follow players';
      else if(!live)message='Play calls on · waiting for live games';
      else message=`Play calls on · ${live} live ${live===1?'game':'games'}`;
      message+=queue;
    }
    if(indicator.textContent!==message)indicator.textContent=message;
    indicator.dataset.tone=tone;
    if($('voiceHealth').textContent!==message)$('voiceHealth').textContent=message;
    $('lastSpoken').textContent=lastSpoken?`Last play call ${lastSpoken}`:'';
    showVoiceName(state);
    logView.setState(state);
    paintReplayButtons(state);
  };
  const modeOptions=[['','Use default'],['every','All players'],['touchdowns','Touchdowns only'],['players','Followed players only'],['scores','Score changes only'],['off','Mute this game']];
  function paintListeningGames(){
    const games=rotationEvents(),container=$('listeningGames');
    const key=JSON.stringify(games.map(event=>{const id=String(event.id);return [id,gameName(event),settings.modeByGame[id],playerPicks(id).length,onAirGame()===id&&!settings.includeRadioGame];}));
    if(key===listeningGamesKey)return;
    listeningGamesKey=key;
    const focused=document.activeElement?.dataset.listenGame;
    container.replaceChildren();
    for(const event of games){
      const id=String(event.id),name=gameName(event);
      const row=element('div',null,{class:'listeningGame'});
      const label=element('label',null,{htmlFor:`listen-game-${id}`});
      const detail=onAirGame()===id&&!settings.includeRadioGame?'On-air broadcast · play calls paused':`${playerPicks(id).length} followed`;
      label.append(element('strong',name),element('small',detail));
      const select=element('select',null,{id:`listen-game-${id}`});select.dataset.listenGame=id;
      for(const [value,text] of modeOptions)select.append(element('option',text,{value}));
      select.value=settings.modeByGame[id]||'';
      select.onchange=()=>{delete settings.overrides[id];if(select.value)settings.modeByGame[id]=select.value;else delete settings.modeByGame[id];saveFilters();};
      row.append(label,select);
      gameRules(row,settings,id,reset=>{if(reset)listeningGamesKey='';saveFilters();});
      container.append(row);
      if(focused===id)select.focus({preventScroll:true});
    }
    if(!games.length)container.append(element('p','Add games to your rotation to set up play calls.',{class:'emptyState'}));
  }
  const transcript=installTranscript({bindReplay,paintReplayButtons});
  const controls=installAnnouncerControls({getSettings:()=>settings,getVoice:()=>voiceSettings,
    onPreset:value=>choosePreset(value),onVoice:()=>{
      saveVoiceSettings(voiceSettings);
      if(voiceSettings.volume===0)cancelBrowserSpeech();
      paintVoiceState();
    },
    onSave:reset=>{if(reset)listeningGamesKey='';saveFilters();},onMute:value=>setMute(value)});
  const paintControls=()=>{
    $('defaultPlayMode').value=settings.mode;
    for(const input of $('playTypes').querySelectorAll('input'))input.checked=settings.playTypes.includes(input.value);
    for(const button of document.querySelectorAll('[data-play-mode]')){
      const mode=button.dataset.playMode;
      button.setAttribute('aria-pressed',String(mode===settings.mode&&(mode!=='every'||!settings.playTypes.length)));
    }
    $('playByPlayButton').dataset.on=String(automatic());
    $('fieldVoiceToggle').textContent=settings.enabled?'Play calls on':'Enable play calls';
    $('fieldVoiceToggle').setAttribute('aria-pressed',String(settings.enabled));
    $('announcementsToggle').textContent=settings.enabled?'Play calls on':'Enable play calls';
    $('announcementsToggle').setAttribute('aria-pressed',String(settings.enabled));
    $('playByPlayEnabled').checked=settings.enabled;$('playByPlayDuckRadio').checked=settings.duckRadio;
    $('includeRadioGame').checked=settings.includeRadioGame;$('playByPlayScoreInterval').value=settings.scoreIntervalMinutes;$('playByPlayScoreScope').value=settings.scoreScope;
    $('voiceStyle').value=voiceSettings.style;
    $('voiceEngine').value=voiceSettings.engine||'device';$('naturalVoice').value=voiceSettings.naturalVoice||'am_fenrir';
    const games=rotationEvents();
    const followed=games.flatMap(event=>playerPicks(String(event.id)));
    const count=followed.length;
    const names=[...new Set(followed.map(p=>p.name))];
    $('selectedPlayerSummary').textContent=names.slice(0,4).join(' · ')+(names.length>4?` · +${names.length-4} more`:'');
    $('selectedPlayerSummary').hidden=!count;
    $('selectedPlayerCount').textContent=count?`· ${count}`:'';
    $('listenToFollowed').hidden=settings.mode==='players';
    $('listenToFollowed').disabled=!count;
    const overrides=games.filter(event=>settings.modeByGame[String(event.id)]||settings.overrides[String(event.id)]).length;
    const types=settings.playTypes.map(type=>PLAY_TYPES[type]);
    const detail=settings.listOnly?'Fantasy lists only · All play types':settings.mode==='scores'?'Alerts only':settings.mode==='touchdowns'?'Touchdowns only':[settings.mode==='players'?'Followed players':'All players',types.length?types.join(', '):'Every play type'].join(' · ');
    $('announcementHint').textContent=!browserSpeechAvailable()?'Voice is unavailable in this browser. Live transcripts still work.':
      `${detail}${overrides&&!settings.listOnly?` · ${overrides} ${overrides===1?'game has':'games have'} custom settings`:''}`;
    controls.render(muted());
    configureRadioMix(settings);
    paintListeningGames();paintVoiceState();paintLog();
    emit('voice-state',{enabled:settings.enabled,muted:muted(),listOnly:settings.listOnly});
  };
  function showVoiceName(state=getBrowserSpeechQueueState()){
    const voice=chooseVoice(usableDeviceVoices(),voiceSettings.voiceURI);
    const useModel=voiceSettings.engine==='natural'&&naturalVoiceReady();
    const backup=state.usingBackup||voiceSettings.engine==='backup';
    const name=backup?'Backup · US English':useModel?(voiceSettings.naturalVoice==='af_heart'?'Heart':'Fenrir'):voice?.name||(globalThis.RadioDevice?'Android · US English':'Browser default · US English');
    const label='Voice · '+name;
    if($('voiceName').textContent!==label)$('voiceName').textContent=label;
  }
  const paintVoiceList=()=>{
    showVoiceName();
    const voices=englishVoices(usableDeviceVoices()),select=$('voiceSelect');
    select.replaceChildren(element('option','Automatic · Phone or browser voice',{value:''}),element('option','System default',{value:SYSTEM_VOICE}));
    for(const voice of voices)select.append(element('option',`${voice.name} · ${voice.lang}`,{value:voice.voiceURI}));
    if(voiceSettings.voiceURI&&voiceSettings.voiceURI!==SYSTEM_VOICE&&!voices.some(v=>v.voiceURI===voiceSettings.voiceURI))select.append(element('option','Saved voice unavailable · using automatic',{value:voiceSettings.voiceURI}));
    select.value=voiceSettings.voiceURI;
  };
  const paintGameOptions=()=>{
    const ids=targetIds(),available=targets();
    for(const id of alertBaseline.keys())if(!monitored().includes(id))alertBaseline.delete(id);
    tracker.retain(ids);callLog.retain(ids);
    for(const cache of [summaries,playersByGame,historyStatus,statsByGame])for(const id of cache.keys())if(!ids.includes(id))cache.delete(id);
    for(const id of liveGames)if(!ids.includes(id))liveGames.delete(id);
    if(!available.some(e=>String(e.id)===viewedGame))viewedGame=available.find(e=>String(e.id)===(viewOnly||currentRadioId()))?.id||available[0]?.id||'';
    viewedGame=String(viewedGame);
    const optionsKey=monitored().join(',')+'|'+available.map(e=>`${e.id}:${eventMatchup(e).join('-')}`).join('|');
    if(optionsKey===gameOptionsKey){$('transcriptGame').value=viewedGame;return;}
    gameOptionsKey=optionsKey;
    for(const id of ['transcriptGame','playerGame']){
      const select=$(id),previous=select.value;
      select.replaceChildren();
      const choices=id==='playerGame'?rotationEvents():available;
      if(id==='playerGame'||!choices.length)select.append(element('option',choices.length?'All followed games':'Follow a game first',{value:''}));
      for(const event of choices)select.append(element('option',eventMatchup(event).join(' vs '),{value:String(event.id)}));
      select.value=id==='transcriptGame'?viewedGame:choices.some(e=>String(e.id)===previous)?previous:'';
    }
  };
  function paintHero(){
    paintFields();paintLog();
    const snapshot=summaries.get(viewedGame);
    statsView.render(statsByGame.get(viewedGame)||[],eventMatchup(currentEvent()).join(' vs '),snapshot?`${dataFailed||snapshot.failed?'Data delayed · last saved totals':'Latest ESPN game totals'} · ${new Date(snapshot.at).toLocaleTimeString()} · may trail live plays`:'Waiting for ESPN player stats.',{statsByGame,events,viewedGame,monitored:monitored(),history:id=>tracker.history(id),summaries,dataFailed});
    const histories=new Map(targetIds().map(id=>[id,tracker.history(id)]));
    emit('live',{events:currentBoard(),viewedGame,history:tracker.history(viewedGame),histories,statsByGame,summaries,playersByGame,stale:dataFailed});
    const event=currentEvent(),c=competition(event),hero=$('gameScore');
    const key=JSON.stringify([viewedGame,dataFailed,c?.status||event?.status,c?.situation?.possession,c?.situation?.downDistanceText,
      c?.situation?.awayTimeouts,c?.situation?.homeTimeouts,competitors(event).map(e=>[e.team?.id,e.score,e.team?.logo])]);
    if(heroKey===key){paintTranscript();return;}
    heroKey=key;
    hero.replaceChildren();
    $('gameLiveState').textContent=dataFailed?'RECONNECTING':event?gameState(event)==='in'?'LIVE':gameState(event)==='post'?'FINAL':'UPCOMING':'YOUR DIAL';
    $('gameLiveState').classList.toggle('isLive',!!event&&gameState(event)==='in'&&!dataFailed);
    if(!event){hero.append(element('p','Pick your games. We’ll follow the action.',{class:'gameEmpty'}));$('gameSituation').textContent='Add games below to start your live companion.';paintTranscript();return;}
    const gameStatus=c?.status||event.status||{};
    for(const role of ['away','home']){
      const entry=competitors(event).find(c=>c.homeAway===role),team=entry?.team||{};
      const side=element('div',null,{class:`scoreTeam ${role}`});
      const logo=team.logo||team.logos?.[0]?.href;
      if(/^https:\/\//.test(logo||'')){const img=element('img',null,{src:logo,alt:'',width:72,height:72});img.onerror=()=>{img.hidden=true;};side.append(img);}
      const name=element('div',null,{class:'teamIdentity'});name.append(element('span',team.location||'',{class:'teamCity'}),element('strong',team.name||team.shortDisplayName||team.abbreviation||'Team'));
      if(gameState(event)==='in'&&String(c.situation?.possession)===String(team.id||entry.id))name.append(element('span','● Possession',{class:'possession'}));
      side.append(name,element('b',gameState(event)==='pre'?'—':entry?.score??'—',{class:'scoreValue'}));hero.append(side);
    }
    const clock=gameStatus.displayClock,period=gameStatus.period;
    const time=gameState(event)==='in'&&clock&&period?`${period>4?'OT':`Q${period}`} · ${clock}`:gameStatus.type?.shortDetail||gameStatus.type?.detail||'Scheduled';
    $('gameSituation').textContent=[time,c?.situation?.downDistanceText].filter(Boolean).join('  ·  ');
    paintTranscript();
  }
  function paintTranscript(){
    transcript.render({history:tracker.history(viewedGame),viewedGame,stats:statsByGame.get(viewedGame)||[],
      status:historyStatus.get(viewedGame),event:currentEvent(),selectedPlayers:playerPicks(viewedGame),roster:playersByGame.get(viewedGame)||[]});
  }
  function bindReplay(button,entry){
    button.hidden=!entry;
    if(!entry){delete button.dataset.speechKey;button.onclick=null;return;}
    const key=replayKey(entry);
    button.dataset.speechKey=key;
    button.dataset.playLabel=[entry.label,entry.period?`Q${entry.period}`:'',entry.clock].filter(Boolean).join(' · ');
    button.onclick=()=>{
      if(getBrowserSpeechQueueState().current?.key===key)cancelBrowserSpeech(item=>item.key===key);
      else replayPlay(entry);
    };
  }
  async function ensureRoster(team){
    if(!team?.id)return [];
    const id=String(team.id),existing=rosters.get(id);
    if(existing?.pending)return existing.pending;
    if(existing&&Date.now()<existing.expires)return existing.players;
    const entry={players:existing?.players||[],expires:Date.now()+60000};
    entry.pending=fetchJson(`${API}/teams/${encodeURIComponent(id)}/roster`).then(data=>{entry.players=rosterPlayers(data,team);entry.expires=Date.now()+3600000;entry.failed=false;return entry.players;}).catch(()=>{entry.failed=true;return entry.players;}).finally(()=>{entry.pending=null;});
    rosters.set(id,entry);return entry.pending;
  }
  function cachePlayers(event,summary){
    const id=String(event.id);
    const lists=competitors(event).map(c=>rosters.get(String(c.team.id))?.players||[]);
    const saved=[...selectedPlayers(id),...listRoster().filter(p=>competitors(event).some(c=>c.team.abbreviation===p.team))].map(p=>({id:p.id,displayName:p.name,team:competitors(event).find(c=>c.team.abbreviation===p.team)?.team||{abbreviation:p.team}}));
    const players=mergePlayers(saved,...lists,summaryPlayers(summary,event));playersByGame.set(id,players);
    return players;
  }
  function loadRosters(games=rotationEvents()){
    for(const event of games){
      const id=String(event.id);
      const requests=competitors(event).filter(c=>{
        const roster=rosters.get(String(c.team.id));return !roster||(!roster.pending&&Date.now()>=roster.expires);
      }).map(c=>ensureRoster(c.team));
      if(!requests.length)continue;
      void Promise.all(requests).then(()=>{
        if(disposed||!targetIds().includes(id))return;
        const summary=summaries.get(id)?.data;
        statsByGame.set(id,gamePlayerStats(summary,cachePlayers(event,summary)));
        renderLiveUpdates();
        if($('playByPlayDialog').open)paintPlayers();
      });
    }
  }
  function paintPlayers(){
    const id=$('playerGame').value,query=searchKey($('playerSearch').value);
    const all=rotationEvents(),games=id?all.filter(event=>String(event.id)===id):all;
    const positionSelect=$('playerPosition'),previousPosition=positionSelect.value;
    const gamePlayers=event=>playersByGame.get(String(event.id))||[];
    const positions=[...new Set(games.flatMap(gamePlayers).map(player=>player.position).filter(Boolean))].sort();
    if([...positionSelect.options].slice(1).map(option=>option.value).join('|')!==positions.join('|')){
      positionSelect.replaceChildren(element('option','All positions',{value:''}),...positions.map(position=>element('option',position,{value:position})));
      positionSelect.value=positions.includes(previousPosition)?previousPosition:'';
    }
    const position=positionSelect.value,list=$('playerList'),tags=$('selectedPlayers');
    const rosterStates=games.flatMap(event=>competitors(event).map(c=>rosters.get(String(c.team.id))));
    const renderKey=JSON.stringify([id,query,position,all.map(event=>[event.id,selectedPlayers(event.id)]),games.map(gamePlayers),rosterStates.map(roster=>[!!roster?.pending,!!roster?.failed])]);
    if(renderKey===playerPaintKey)return;
    playerPaintKey=renderKey;
    const focused=document.activeElement?.dataset.playerKey,scroll=list.scrollTop;
    const searchWords=query.split(' ').filter(Boolean);
    list.replaceChildren();tags.replaceChildren();
    const toggle=(id,player)=>{
      const existing=selectedPlayers(id),has=existing.some(p=>p.id===player.id);
      settings.selectedPlayersByGame[id]=has?existing.filter(p=>p.id!==player.id):[...existing,{id:player.id,name:player.name,team:player.team}];
      saveFilters();paintPlayers();
    };
    for(const event of all)for(const player of selectedPlayers(event.id)){
      const chip=element('button',null,{class:'playerChip','aria-label':`Remove ${player.name}, ${gameName(event)}`});
      chip.append(document.createTextNode(`${player.name} ×`),element('small',gameName(event)));
      chip.onclick=()=>{toggle(String(event.id),player);$('playerSearch').focus({preventScroll:true});};tags.append(chip);
    }
    let matchesCount=0;
    for(const event of games){
      const gameId=String(event.id),players=gamePlayers(event),chosen=selectedPlayers(gameId);
      const gameGroup=element('section',null,{class:'pickerGame'});
      gameGroup.append(element('h4',gameName(event)));
      for(const {team} of competitors(event)){
        const name=team.displayName||team.shortDisplayName||team.abbreviation;
        const matches=players.filter(player=>{
          if(!player.id||(player.teamId!==String(team.id)&&player.team!==team.abbreviation)||(position&&player.position!==position))return false;
          const searchable=searchKey(`${player.name} ${player.position} ${name} ${team.abbreviation}`);
          return searchWords.every(word=>searchable.includes(word));
        }).sort((a,b)=>a.name.localeCompare(b.name));
        if(!matches.length)continue;
        const group=element('section',null,{class:'rosterGroup'});group.append(element('h5',name));
        for(const player of matches){
          const option=element('button',null,{class:'playerOption','aria-pressed':String(chosen.some(p=>p.id===player.id))});
          option.dataset.playerKey=`${gameId}:${player.id}`;
          option.append(element('span',player.name),element('small',[player.position,team.abbreviation].filter(Boolean).join(' · ')));
          option.onclick=()=>toggle(gameId,player);
          group.append(option);
        }
        matchesCount+=matches.length;gameGroup.append(group);
      }
      if(gameGroup.childElementCount>1)list.append(gameGroup);
    }
    if(focused)[...list.querySelectorAll('.playerOption')].find(button=>button.dataset.playerKey===focused)?.focus({preventScroll:true});
    list.scrollTop=scroll;
    const loading=rosterStates.some(roster=>roster?.pending),failed=rosterStates.some(roster=>roster?.failed);
    $('rosterStatus').textContent=!games.length?'Add games to your rotation to find players.':[
      `${matchesCount} ${matchesCount===1?'player':'players'} found · ${tags.childElementCount} followed across your rotation`,
      loading?'Loading rosters…':failed?'Some rosters could not load. Use Retry rosters to try again.':''
    ].filter(Boolean).join('. ');
    $('retryRoster').disabled=!games.length;
  }
  function callFormatter(entry){
    const variant=phrasing.get(entry.kind)||0;
    phrasing.set(entry.kind,variant+1);
    const style=voiceSettings.style;
    const matchup=rotationEvents().filter(event=>gameState(event)==='in'&&canHear(event)).length>=2
      ?competitors(events.find(event=>String(event.id)===entry.gameId)).map(teamLabel).filter(Boolean):[];
    return play=>{
      const spoken=commentary(play,{variant,style,stats:statsByGame.get(play.gameId),points:fantasyPoints,summary:summaries.get(play.gameId)?.data});
      return matchup.length===2?`${matchup.join(' and ')}. ${spoken}`:spoken;
    };
  }
  function enqueuePlay(row){
    const entry=row.entry;
    if(!row.text||!allowed(entry))return false;
    const started=Date.now();
    row.status='queued';
    const setStatus=value=>{row.status=value;paintLog();};
    const accepted=enqueueBrowserSpeech(row.text,{
      getText:()=>row.text,
      source:'play-by-play',key:row.key,...playVoiceOptions(entry,voiceSettings.style),
      shouldPlay:()=>Date.now()-started<(entry.important?90000:45000)&&allowed(entry),
      onStart:()=>{if(settings.duckRadio)setRadioDucked(true);status(`Speaking: ${entry.label}`);},
      onEnd:()=>{lastSpoken=new Date().toLocaleTimeString([],{hour:'numeric',minute:'2-digit'});setRadioDucked(false);setStatus('played');status('Ready for the next play.');},
      onError:error=>{setRadioDucked(false);if(error==='canceled'&&(!automatic()||voiceSettings.volume===0))setStatus('skipped');if(error!=='canceled')status(error==='speech-blocked'?'Voice needs a tap. Use Resume voice; your calls are still queued.':'Recovering voice; your calls remain queued.');},
      onSkip:()=>setStatus('skipped')
    });
    if(!accepted)row.status='skipped';
    return accepted;
  }
  function playOnDemand(text,options){
    if(voiceSettings.volume===0){paintVoiceState();status('Voice volume is muted. Tap Unmute voice to hear calls.');return;}
    if(getBrowserSpeechQueueState().suspended)emit('stop-listening');
    const queued=playBrowserSpeechNow(text,{
      ...options,
      onStart:()=>{if(settings.duckRadio)setRadioDucked(true);options.onStart?.();},
      onEnd:()=>{setRadioDucked(false);options.onEnd?.();},
      onError:error=>{setRadioDucked(false);if(error==='speech-blocked')status('Audio did not start. Tap Resume voice to retry.');}
    });
    if(!queued)status('This browser could not start speech playback.');
  }
  function replayPlay(entry){
    playOnDemand(entry.text,{
      source:'transcript-replay',key:replayKey(entry),
      ...playVoiceOptions(entry,voiceSettings.style),
      getText:()=>tracker.history(entry.gameId).find(play=>play.key===entry.key)?.text||entry.text,
      onStart:()=>status(`Replaying ${entry.label}`),
      onEnd:()=>{lastSpoken=new Date().toLocaleTimeString([],{hour:'numeric',minute:'2-digit'});status('Replay finished.');}
    });
  }
  function confirmVoice(){
    playOnDemand(settings.enabled?'Play calls are on.':'Voice is ready.',{
      source:'voice-activation',key:'voice-activation',
      onEnd:()=>status(settings.enabled?'Ready for the next matching play.':'Voice is ready.')
    });
  }
  function testVoice(){
    if(!voiceSettings.engine||voiceSettings.engine==='device')retryDeviceVoice();
    // No scoreboard, live game, radio stream or microphone required. Start
    // playback synchronously within the tap, ahead of any stalled calls.
    if(voiceSettings.volume===0){
      voiceSettings.volume=1;saveVoiceSettings(voiceSettings);paintControls();
    }
    playOnDemand('Sound check. First down and ten.',{
      source:'voice-test',key:'voice-test',rate:1,pitch:1
    });
    for(const note of document.querySelectorAll('.voiceHelpNote')){
      note.hidden=false;
      note.textContent='Listen for “Sound check. First down and ten.”';
    }
  }
  function switchVoice(){
    if(voiceSettings.volume!==0){
      const backup=getBrowserSpeechQueueState().usingBackup||voiceSettings.engine==='backup';
      voiceSettings.engine=backup||!backupVoiceAvailable()?'device':'backup';
      voiceSettings.voiceURI='';voiceSettings.speed=1;voiceSettings.pitch=1;
      retryDeviceVoice();
    }
    voiceSettings.volume=1;
    saveVoiceSettings(voiceSettings);
    paintVoiceList();paintControls();testVoice();
  }
  $('fixSound').onclick=$('fixSoundSettings').onclick=switchVoice;
  $('testVoice').onclick=$('previewVoice').onclick=testVoice;
  function enqueueScores({manual=false}={}){
    const games=manual?currentBoard():currentBoard().filter(e=>rule(e.id).mode!=='off'&&(settings.includeRadioGame||onAirGame()!==String(e.id)));
    const speech=buildScoreUpdateSpeech(games,{selectedIds:monitored(),scope:settings.scoreScope});
    if(!speech){status('No started games available for a score update.');return;}
    const start=Date.now();
    enqueueBrowserSpeech(speech,{source:'score-update',key:`score-update:${speech}`,rate:1.08,shouldPlay:()=>manual||(automatic()&&Date.now()-start<60000),
      onStart:()=>{if(settings.duckRadio)setRadioDucked(true);},onEnd:()=>setRadioDucked(false),onError:()=>setRadioDucked(false)});
  }
  function enqueueAlert(text,id=''){
    if(!text||!automatic()||settings.listOnly)return;
    const start=Date.now();
    const shouldPlay=()=>automatic()&&Date.now()-start<60000&&(!id||
      rotationEvents().some(event=>String(event.id)===id&&canHear(event)));
    if(!shouldPlay())return;
    enqueueBrowserSpeech(text,{source:'dial-alert',key:'alert:'+id+':'+text,shouldPlay,
      ...playVoiceOptions({important:true},voiceSettings.style),
      onStart:()=>{if(settings.duckRadio)setRadioDucked(true);},
      onEnd:()=>setRadioDucked(false),onError:()=>setRadioDucked(false)});
  }
  function checkGameAlerts(event){
    const id=String(event.id),before=alertBaseline.get(id),now=gameSnapshot(event);
    alertBaseline.set(id,now);
    const speech=gameAlert(before,now,rule(id).alerts);
    if(speech)enqueueAlert(speech,id);
  }
  function processPlays(event,last,summary,complete,players){
      const id=String(event.id),state=gameState(event),options=rule(id);
      const lastKey=last?playIdentity(last):'';
      const plays=playsFromSummary(summary,last);
      if(plays.length||complete){
        const result=tracker.ingest(event,plays,{players,settings:{mode:'every'},complete});
        const arrivals=state==='in'||liveGames.has(id)?result.announcements:[];
        const clock=competition(event)?.status||event.status;
        const calls=callLog.update(id,result.history,arrivals,callFormatter,{
          lastKey,period:clock?.period,clock:clock?.displayClock
        });
        for(const row of calls){
          const entry=row.entry;
          const spoken=enqueuePlay(row);
          if(!spoken&&options.alerts.includes('injury')&&entry.playerIds.some(id=>options.selectedPlayerIds.includes(id))&&/\binjur(?:y|ies|ed)\b/i.test(entry.raw.text))enqueueAlert(entry.text,id);
        }
      }
  }
  async function updateGame(event){
    const id=String(event.id),state=gameState(event),last=competition(event)?.situation?.lastPlay;
    const lastKey=last?playIdentity(last):'';
    if(gameRequests.has(id)){
      // A slow drive response must not stall the next scoreboard update.
      const previous=tracker.history(id).at(-1);
      if(last&&state==='in'&&previous&&lastKey!==previous.key&&lastKey!==gameRequests.get(id)){
        processPlays(event,last,null,false,cachePlayers(event,summaries.get(id)?.data));
        renderLiveUpdates();
      }
      return;
    }
    if(state==='pre'){
      tracker.ingest(event,[],{complete:true});
      statsByGame.set(id,gamePlayerStats(null,cachePlayers(event,null)));
      return;
    }
    gameRequests.set(id,lastKey);
    try{
      const old=summaries.get(id);
      let snapshot=old,failed=false;
      if(!old||old.failed||(state==='in'&&!lastKey)||old.key!==lastKey||Date.now()-old.at>(state==='post'?300000:30000)){
        try{
          // Prefer the complete drive for ordered multi-play bursts. If it
          // stalls, call the scoreboard play using the already primed roster.
          let fallback;
          if(last&&old&&state==='in'&&old.key!==lastKey&&tracker.history(id).length){
            fallback=setTimeout(()=>{
              if(disposed||!targetIds().includes(id))return;
              processPlays(event,last,null,false,cachePlayers(event,old.data));
              renderLiveUpdates();
            },900);
          }
          const data=await fetchJson(`${API}/summary?event=${encodeURIComponent(id)}`).finally(()=>clearTimeout(fallback));
          if(!data||typeof data!=='object')throw new Error('Invalid ESPN summary');
          snapshot={data,key:lastKey,at:Date.now()};
        }catch{failed=true;snapshot=old?{...old,failed:true}:undefined;}
      }
      if(disposed||!targetIds().includes(id))return;
      if(snapshot)summaries.set(id,snapshot);
      const summary=snapshot?.data;
      const complete=!failed&&(!!summary?.drives||Array.isArray(summary?.plays));
      const players=cachePlayers(event,summary);
      const previous=statsByGame.get(id),rows=gamePlayerStats(summary,players);
      statsByGame.set(id,rows);
      const options=rule(id);
      if(!failed&&(state==='in'||liveGames.has(id))&&options.alerts.length&&automatic()){
        enqueueAlert(playerAlerts(previous,rows,options.selectedPlayerIds,options.alerts,fantasyPoints),id);
      }
      historyStatus.set(id,complete?'Latest 60 plays · updated from ESPN':'Latest play only · retrying ESPN play history.');
      processPlays(event,last,summary,complete,players);
      if(state==='in')liveGames.add(id);
    }catch{
      if(!disposed&&targetIds().includes(id))historyStatus.set(id,'Could not read play history · retrying ESPN.');
    }finally{
      gameRequests.delete(id);
      if(!disposed&&targetIds().includes(id))renderLiveUpdates();
    }
  }
  async function poll(){
    if(polling||disposed||(!events.length&&!monitored().length&&!(automatic()&&settings.scoreIntervalMinutes&&settings.scoreScope==='all')))return;
    polling=true;
    try{
      const board=await fetchJson(SCOREBOARD_URL);if(disposed)return;
      if(!Array.isArray(board?.events))throw new Error('Invalid ESPN scoreboard');
      events=board.events.slice();
      if(outsideEvent&&!events.some(e=>String(e.id)===viewOnly))events.push(outsideEvent);
      else outsideEvent=null;
      dataFailed=false;followLists();paintGameOptions();paintControls();
      $('liveDataStatus').textContent=`Updated ${new Date().toLocaleTimeString([],{hour:'numeric',minute:'2-digit'})}`;
      for(const event of rotationEvents())checkGameAlerts(event);
      const games=targets();
      loadRosters(games);
      for(const event of games)void updateGame(event);
      if(automatic()&&!settings.listOnly&&settings.scoreIntervalMinutes&&Date.now()>=nextScoreAt){enqueueScores();nextScoreAt=Date.now()+settings.scoreIntervalMinutes*60000;}
      paintHero();if($('playByPlayDialog').open)paintPlayers();
    }catch{dataFailed=true;$('liveDataStatus').textContent='Live data interrupted · retrying';status('ESPN is unavailable. Saved plays remain visible; live updates will retry.');paintHero();paintVoiceState();}
    finally{polling=false;}
  }
  const saveFilters=()=>{
    save();
    removeQueuedSpeech(item=>['play-by-play','dial-alert'].includes(item.source)&&!item.shouldPlay?.());
    paintControls();
  };
  const stopAutomatic=()=>cancelBrowserSpeech(item=>['play-by-play','score-update','voice-activation','dial-alert'].includes(item.source)||item.key?.startsWith('game-update:auto:'));
  function setMute(minutes){
    clearTimeout(muteTimer);
    mutedUntil=Date.now()+Math.max(0,Number(minutes)||0)*60000;
    if(muted()){stopAutomatic();muteTimer=setTimeout(()=>setMute(0),Math.max(0,mutedUntil-Date.now()));}
    paintControls();
  }
  function choosePreset(preset){
    settings.listOnly=false;applyPreset(settings,preset);
    nextScoreAt=Date.now()+settings.scoreIntervalMinutes*60000;
    listeningGamesKey='';saveFilters();
  }
  const setEnabled=(value,{checkSound=false}={})=>{
    const wasEnabled=settings.enabled;
    settings.enabled=!!value;save();clearTimeout(muteTimer);mutedUntil=0;
    if(settings.enabled){
      if(voiceSettings.volume===0){voiceSettings.volume=1;saveVoiceSettings(voiceSettings);}
      const state=getBrowserSpeechQueueState();
      // Enabling the announcer must work with no station selected and no
      // previous rotation. Never start the radio or replace existing picks.
      if(settings.listOnly)followLists();else emit('ensure-speech-game');
      if(!wasEnabled||state.blocked||(!state.activated&&!state.starting)||
         (checkSound&&!onAirGame()&&!state.speaking&&!state.starting))confirmVoice();
      nextScoreAt=Date.now()+settings.scoreIntervalMinutes*60000;void poll();
    }else{
      stopAutomatic();
      if($('updatesEnabled')?.checked){$('updatesEnabled').checked=false;$('updatesEnabled').dispatchEvent(new Event('change'));}
    }
    paintControls();
  };
  const openSettings=section=>{
    paintVoiceList();paintGameOptions();paintListeningGames();loadRosters();paintPlayers();$('playByPlayDialog').showModal();
    if(!section)$('playByPlayDialog').scrollTop=0;else controls.focus(section);
    if(section==='players')$('playerSearch').focus({preventScroll:true});
    if(section==='filters')$('listenFilterHeading').focus({preventScroll:true});
  };
  for(const [value,text] of Object.entries(PLAY_TYPES)){
    const choice=element('label',null),input=element('input',null,{type:'checkbox',value});
    input.onchange=()=>{settings.preset='custom';listeningGamesKey='';settings.playTypes=[...$('playTypes').querySelectorAll('input:checked')].map(control=>control.value);saveFilters();};
    choice.append(input,document.createTextNode(text));$('playTypes').append(choice);
  }
  for(const button of document.querySelectorAll('[data-play-mode]'))button.onclick=()=>{
    settings.listOnly=false;settings.preset='custom';settings.mode=button.dataset.playMode;settings.alerts=[];listeningGamesKey='';
    if(settings.mode!=='touchdowns')settings.playTypes=[];
    saveFilters();setEnabled(true,{checkSound:settings.mode==='every'});
    if(settings.mode==='players')openSettings('players');
  };
  $('changeVoice').onclick=()=>openSettings('voice');
  $('fieldVoiceToggle').onclick=()=>setEnabled(!settings.enabled);
  $('announcementsToggle').onclick=()=>setEnabled(!settings.enabled);$('playByPlayEnabled').onchange=()=>setEnabled($('playByPlayEnabled').checked);
  $('defaultPlayMode').onchange=()=>{settings.listOnly=false;settings.preset='custom';settings.mode=$('defaultPlayMode').value;listeningGamesKey='';saveFilters();};
  $('listenToFollowed').onclick=()=>{settings.listOnly=false;settings.preset='custom';settings.mode='players';saveFilters();setEnabled(true);$('playerSearch').focus();};
  $('playByPlayButton').onclick=()=>openSettings();$('choosePlayers').onclick=()=>openSettings('players');$('editPlayFilters').onclick=()=>openSettings('filters');$('closePlayByPlay').onclick=()=>$('playByPlayDialog').close();
  $('playByPlayDuckRadio').onchange=()=>{settings.duckRadio=$('playByPlayDuckRadio').checked;save();const state=getBrowserSpeechQueueState();setRadioDucked(settings.duckRadio&&state.speaking&&state.current?.source!=='voice-command');};
  $('includeRadioGame').onchange=()=>{settings.includeRadioGame=$('includeRadioGame').checked;saveFilters();};
  $('playByPlayScoreInterval').onchange=()=>{settings.preset='custom';settings.scoreIntervalMinutes=normalizeScoreInterval($('playByPlayScoreInterval').value);save();nextScoreAt=Date.now()+settings.scoreIntervalMinutes*60000;paintControls();};
  $('playByPlayScoreScope').onchange=()=>{settings.scoreScope=$('playByPlayScoreScope').value;save();};
  onNaturalVoiceStatus(message=>{
    $('naturalVoiceStatus').textContent=message;showVoiceName();
  });
  $('voiceEngine').onchange=()=>{
    retryDeviceVoice();voiceSettings.engine=$('voiceEngine').value;
    saveVoiceSettings(voiceSettings);paintVoiceList();paintControls();
  };
  $('naturalVoice').onchange=()=>{voiceSettings.naturalVoice=$('naturalVoice').value;saveVoiceSettings(voiceSettings);showVoiceName();};
  $('loadNaturalVoice').onclick=async()=>{const button=$('loadNaturalVoice');button.disabled=true;try{await loadNaturalVoice();retryDeviceVoice();voiceSettings.engine='natural';voiceSettings.naturalVoice=$('naturalVoice').value;saveVoiceSettings(voiceSettings);paintControls();showVoiceName();}catch(error){$('naturalVoiceStatus').textContent=error.message+' Device voice remains available.';}finally{button.disabled=false;}};
  $('voiceSelect').onchange=()=>{
    retryDeviceVoice();voiceSettings.engine='device';voiceSettings.voiceURI=$('voiceSelect').value;
    saveVoiceSettings(voiceSettings);paintControls();
  };
  $('voiceStyle').onchange=()=>{voiceSettings.style=$('voiceStyle').value;saveVoiceSettings(voiceSettings);};
  $('speakLatestPlays').onclick=()=>{const latest=tracker.history(viewedGame).at(-1);if(latest)replayPlay(latest);else status('No plays are available to replay.');};
  $('speakScoresNow').onclick=()=>{unlockBrowserSpeech();enqueueScores({manual:true});};
  $('transcriptGame').onchange=()=>{viewedGame=$('transcriptGame').value;paintHero();};
  $('playerGame').onchange=()=>paintPlayers();$('playerPosition').onchange=()=>paintPlayers();$('playerSearch').oninput=()=>paintPlayers();
  $('retryRoster').onclick=()=>{
    const id=$('playerGame').value,games=rotationEvents().filter(event=>!id||String(event.id)===id);
    for(const event of games)for(const c of competitors(event)){const entry=rosters.get(String(c.team.id));if(entry&&!entry.pending)entry.expires=0;}
    loadRosters(games);paintPlayers();
  };
  const updates=$('gameUpdatesButton');if(updates)$('extraVoiceActions').append(updates);
  onBrowserSpeechQueueState(paintVoiceState);
  $('resumeVoice').onclick=()=>{if(getBrowserSpeechQueueState().queued)unlockBrowserSpeech();else confirmVoice();};
  globalThis.speechSynthesis?.addEventListener?.('voiceschanged',paintVoiceList);
  window.addEventListener('nfl-radio:scoreboard',e=>{if(!events.length){events=(e.detail.events||[]).slice();paintGameOptions();paintHero();paintControls();}void poll();});
  window.addEventListener('nfl-radio:rotation',()=>{paintGameOptions();paintHero();paintControls();if($('playByPlayDialog').open)paintPlayers();void poll();});
  window.addEventListener('nfl-radio:broadcast',()=>{paintListeningGames();paintVoiceState();paintLog();});
  window.addEventListener('nfl-radio:recaps',event=>{recapsEnabled=event.detail.enabled;paintVoiceState();});
  function viewGame({gameId,event},inspect=false){
    const id=String(gameId||'');
    events=currentBoard();outsideEvent=null;
    if(event&&String(event.id)===id&&!events.some(e=>String(e.id)===id)){outsideEvent=event;events.push(event);}
    viewOnly=monitored().includes(id)?'':id;
    viewedGame=id;paintGameOptions();paintHero();
    if(inspect)statsView.open();
    const game=currentEvent();
    if(game){loadRosters([game]);void updateGame(game);}
  }
  window.addEventListener('nfl-radio:view',e=>viewGame(e.detail));
  window.addEventListener('nfl-radio:inspect',e=>viewGame(e.detail,true));
  window.addEventListener('nfl-radio:selection',e=>viewGame(e.detail));
  window.addEventListener('nfl-radio:announcer',({detail})=>{
    const {enabled,mode,preset,repeat,muteMinutes,section}=detail;
    if(preset)choosePreset(preset);
    if(['every','players','touchdowns'].includes(mode)){
      settings.listOnly=false;settings.mode=mode;settings.playTypes=[];settings.alerts=[];settings.preset='custom';
      if(mode==='touchdowns'){
        settings.modeByGame=Object.create(null);settings.overrides=Object.create(null);listeningGamesKey='';
        settings.scoreIntervalMinutes=0;
        if($('updatesEnabled')?.checked){$('updatesEnabled').checked=false;$('updatesEnabled').dispatchEvent(new Event('change'));}
      }
      saveFilters();
    }
    if(typeof enabled==='boolean'||mode)setEnabled(enabled??true);
    if(muteMinutes!=null)setMute(muteMinutes);
    if(repeat)$('speakLatestPlays').click();
    if(section)openSettings(section);
  });
  window.addEventListener('nfl-radio:player-announcement',e=>enqueueAlert(e.detail.text));
  window.addEventListener('nfl-radio:players-mode',()=>emit('announcer',{mode:'players',enabled:true}));
  window.addEventListener('nfl-radio:list-mode',event=>{
    if(event.detail?.stop){setEnabled(false);return;}
    stopAutomatic();
    settings.listOnly=true;settings.mode='players';settings.preset='custom';
    setEnabled(true,{checkSound:true});
  });
  window.addEventListener('nfl-radio:player-voice',()=>{
    if(settings.listOnly){
      if(!listIds().length&&settings.enabled){setEnabled(false);return;}
      removeQueuedSpeech(item=>item.source==='play-by-play'&&!item.shouldPlay?.());
      followLists();
    }
    paintControls();paintTranscript();
  });
  window.addEventListener('nfl-radio:preferences',()=>{
    stopAutomatic();settings=readPlayByPlaySettings();voiceSettings=readVoiceSettings();
    nextScoreAt=Date.now()+settings.scoreIntervalMinutes*60000;
    listeningGamesKey='';paintVoiceList();paintGameOptions();paintControls();paintHero();void poll();
  });
  window.addEventListener('storage',e=>{if(e.key===STORAGE_KEY){settings=readPlayByPlaySettings();paintControls();if($('playByPlayDialog').open)paintPlayers();}if(e.key===`${storagePrefix}:rotation`){paintGameOptions();paintHero();paintControls();void poll();}});
  const reconnect=()=>{if(settings.enabled||recapsEnabled)resumeBrowserSpeech();void poll();};
  document.addEventListener('visibilitychange',()=>{if(!document.hidden)reconnect();});
  window.addEventListener('online',reconnect);
  window.addEventListener('pageshow',event=>{if(event.persisted)reconnect();});
  // Android owns the clock even when Chromium throttles background timers.
  const timer=globalThis.RadioDevice?null:setInterval(poll,PLAY_POLL_MS);
  window.addEventListener('nfl-radio:tick',()=>void poll());
  window.addEventListener('pagehide',event=>{if(event.persisted)return;disposed=true;clearInterval(timer);setRadioDucked(false);});
  paintControls();paintVoiceList();paintGameOptions();paintHero();void poll();
}
if(typeof document!=='undefined')installLivePlayByPlay();
