import {storagePrefix,API,SCOREBOARD_URL} from './league.mjs';
import {formatPlay,summaryPlayers,shouldAnnouncePlay} from './play-formatter.mjs';
import {readPlayByPlaySettings,settingsForGame} from './play-settings.mjs';
import {setRadioDucked} from './radio-audio-bridge.mjs';
import {
  browserSpeechAvailable,
  cancelBrowserSpeech,
  enqueueBrowserSpeech,
  getBrowserSpeechQueueState,
  unlockBrowserSpeech
} from './speech-queue.mjs?v=voice3';

const STORAGE_KEY=`${storagePrefix}:spokenUpdates`;
const ROTATION_KEY=`${storagePrefix}:rotation`;

const SUMMARY_URL=id=>`${API}/summary?event=${encodeURIComponent(id)}`;

export const DEFAULT_UPDATE_SETTINGS={
  enabled:false,
  minutes:1,
  scoring:true,
  lastPlay:true,
  leaders:true
};

const clean=value=>String(value??'').replace(/\s+/g,' ').trim();
const canonical=value=>({WSH:'WAS',JAC:'JAX',LA:'LAR'}[value]||value);

export function readSettings(storage=globalThis.localStorage){
  try{
    const saved=JSON.parse(storage?.getItem(STORAGE_KEY)||'null')||{};
    const minutes=[1,2,3,5,10,15].includes(Number(saved.minutes))?Number(saved.minutes):1;
    return {...DEFAULT_UPDATE_SETTINGS,...saved,minutes};
  }catch{return {...DEFAULT_UPDATE_SETTINGS};}
}

export function selectedGameIds(storage=globalThis.localStorage){
  try{
    const value=JSON.parse(storage?.getItem(ROTATION_KEY)||'[]');
    return Array.isArray(value)?value.filter(id=>typeof id==='string'):[];
  }catch{return [];}
}

function competition(event){return event?.competitions?.[0]||null;}
function competitors(event){return competition(event)?.competitors||[];}
function participant(event,homeAway){return competitors(event).find(c=>c.homeAway===homeAway);}
function teamLabel(entry){return entry?.team?.shortDisplayName||entry?.team?.name||entry?.team?.displayName||entry?.team?.abbreviation||'Team';}
function teamById(event,id){return competitors(event).find(c=>String(c.id)===String(id));}
function replaceAbbreviations(text,event){
  let out=clean(text);
  for(const c of competitors(event)){
    const raw=c.team?.abbreviation,aliases=[raw,canonical(raw)].filter(Boolean);
    for(const abbr of new Set(aliases))out=out.replace(new RegExp(`\\b${abbr}\\b`,'g'),teamLabel(c));
  }
  return out.replace(/\s*&\s*/g,' and ');
}
function leaderByName(event,name){return (competition(event)?.leaders||[]).find(group=>group.name===name)?.leaders?.[0]||null;}
function leaderPhrase(event,name,label){
  const item=leaderByName(event,name);
  const athlete=item?.athlete?.displayName||item?.athlete?.fullName;
  const yards=Number(item?.value);
  if(!athlete||!Number.isFinite(yards))return '';
  return `${label} leader ${athlete}, ${Math.round(yards)} yards`;
}
function scorePlayId(play,index){return String(play?.id??`${play?.period?.number||play?.period||0}:${play?.clock?.displayValue||''}:${index}:${play?.text||''}`);}

export function buildGameUpdate(event,summary=null,options={}){
  const settings={...DEFAULT_UPDATE_SETTINGS,...options};
  const c=competition(event);
  if(!event||!c)return {speech:'',scoreIds:[],state:'unknown'};
  const away=participant(event,'away'),home=participant(event,'home');
  const awayName=teamLabel(away),homeName=teamLabel(home);
  const awayScore=clean(away?.score||'0'),homeScore=clean(home?.score||'0');
  const state=c.status?.type?.state||event.status?.type?.state||'pre';
  const status=clean(c.status?.type?.shortDetail||event.status?.type?.shortDetail||c.status?.type?.detail||event.status?.type?.detail);
  const parts=[`${awayName} ${awayScore}, ${homeName} ${homeScore}.`];
  if(status)parts.push(`${status}.`);

  const situation=c.situation;
  const players=summaryPlayers(summary,event);
  const playSettings=options.playSettings||{};
  const allowed=play=>shouldAnnouncePlay(play,playSettings,{event,players});
  const call=play=>formatPlay(play,{event,players}).text;
  if(state==='in'&&situation){
    const possessing=teamById(event,situation.possession);
    if(possessing){
      const spot=replaceAbbreviations(situation.downDistanceText||situation.possessionText||'',event);
      parts.push(`${teamLabel(possessing)} has the ball${spot?`, ${spot}`:''}.`);
    }else if(situation.downDistanceText){
      parts.push(`${replaceAbbreviations(situation.downDistanceText,event)}.`);
    }
    if(settings.lastPlay&&situation.lastPlay?.text&&allowed(situation.lastPlay))parts.push(`Last play: ${call(situation.lastPlay)}`);
  }else if(state==='post'){
    parts.push('Final.');
  }

  const seen=options.seenScoreIds instanceof Set?options.seenScoreIds:new Set(options.seenScoreIds||[]);
  const scoringPlays=Array.isArray(summary?.scoringPlays)?summary.scoringPlays:[];
  const allScoreIds=scoringPlays.map(scorePlayId);
  if(settings.scoring&&scoringPlays.length){
    const fresh=scoringPlays.map((play,index)=>({play,id:scorePlayId(play,index)})).filter(x=>!seen.has(x.id)&&allowed(x.play)&&!(settings.lastPlay&&situation?.lastPlay?.id&&String(situation.lastPlay.id)===x.id)).slice(-2);
    if(fresh.length){
      const text=fresh.map(({play})=>call(play)).filter(Boolean).join(' Next, ');
      if(text)parts.push(`Recent scoring: ${text}`);
    }
  }else if(settings.scoring&&!settings.lastPlay&&situation?.lastPlay?.scoreValue>0&&situation.lastPlay?.text&&allowed(situation.lastPlay)){
    parts.push(`Scoring play: ${call(situation.lastPlay)}`);
  }

  if(settings.leaders){
    const leaders=[
      leaderPhrase(event,'passingYards','Passing'),
      leaderPhrase(event,'rushingYards','Rushing'),
      leaderPhrase(event,'receivingYards','Receiving')
    ].filter(Boolean);
    if(leaders.length)parts.push(`${leaders.join('. ')}.`);
  }
  return {speech:parts.join(' ').replace(/\s+/g,' ').trim(),scoreIds:allScoreIds,state};
}

async function fetchJson(url,{timeout=10000}={}){
  if(globalThis.RadioDevice)return RadioDevice.json(url);
  const controller=new AbortController();
  const timer=setTimeout(()=>controller.abort(),timeout);
  try{
    const response=await fetch(url,{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error(`HTTP ${response.status}`);
    return await response.json();
  }finally{clearTimeout(timer);}
}

async function summaryFor(id){
  try{return await fetchJson(SUMMARY_URL(id),{timeout:9000});}catch{return null;}
}

export function speakBrowserDefault(text,{onStart,onEnd,onError,key,shouldPlay}={}){
  return enqueueBrowserSpeech(text,{
    source:'game-update',
    key:key||`game-update:${text}`,
    shouldPlay,
    rate:1.04,
    onStart:()=>{if(readPlayByPlaySettings().duckRadio)setRadioDucked(true);onStart?.();},
    onEnd:()=>{setRadioDucked(false);onEnd?.();},
    onError:error=>{setRadioDucked(false);onError?.(error);}
  });
}

function element(tag,text,attrs={}){
  const node=document.createElement(tag);
  if(text!=null)node.textContent=text;
  for(const [key,value] of Object.entries(attrs)){
    if(key==='class')node.className=value;
    else if(key==='for')node.htmlFor=value;
    else if(key in node)node[key]=value;
    else node.setAttribute(key,value);
  }
  return node;
}

export function installSpokenUpdates(){
  if(typeof document==='undefined'||!document.querySelector('.toolbar')||document.getElementById('gameUpdatesButton'))return;
  const toolbar=document.querySelector('.toolbar');
  const shortcut=document.getElementById('gameRecapShortcut');
  const open=element('button','🔊 Game updates',{id:'gameUpdatesButton'});
  toolbar.insertBefore(open,document.getElementById('refresh'));

  const dialog=element('dialog',null,{id:'gameUpdatesDialog'});
  const title=element('div',null,{class:'sectionTitle'});
  title.append(element('h2','Spoken game updates'),element('button','✕',{id:'closeGameUpdates','aria-label':'Close game updates'}));
  dialog.append(title);

  const intro=element('p','Speak live score, clock, possession, field position, recent scoring, last play, and passing/rushing/receiving leaders for games in your rotation. Uses your selected voice and the shared announcement queue. While live play calls are on, automatic recaps cover scores and leaders; use Speak update now to replay play details.');
  intro.className='availability updateIntro';
  dialog.append(intro);

  const controls=element('div',null,{class:'updateControls'});
  const enabledLabel=element('label',null,{class:'updateToggle'});
  const enabled=element('input',null,{id:'updatesEnabled',type:'checkbox'});
  enabledLabel.append(enabled,document.createTextNode(' Speak automatic updates'));
  controls.append(enabledLabel);

  const intervalLabel=element('label','How often');
  const interval=element('select',null,{id:'updateInterval'});
  for(const value of [1,2,3,5,10,15])interval.append(element('option',value===1?'Every minute':`Every ${value} minutes`,{value:String(value)}));
  intervalLabel.append(interval);
  controls.append(intervalLabel);

  for(const [id,text] of [['updatesScoring','Include recent scoring plays'],['updatesLastPlay','Include last play'],['updatesLeaders','Include passing, rushing, and receiving leaders']]){
    const label=element('label',null,{class:'updateToggle'}),input=element('input',null,{id,type:'checkbox'});
    label.append(input,document.createTextNode(` ${text}`));
    controls.append(label);
  }
  dialog.append(controls);

  const actions=element('div',null,{class:'updateActions'});
  const speakNow=element('button','Speak update now',{id:'speakUpdateNow'});
  actions.append(speakNow);
  dialog.append(actions);
  const status=element('p','Updates are off.',{id:'gameUpdateStatus',class:'availability','aria-live':'polite'});
  dialog.append(status);
  document.body.append(dialog);

  let settings=readSettings();
  globalThis.RadioDevice&&window.dispatchEvent(new CustomEvent('nfl-radio:recaps',{detail:{enabled:settings.enabled}}));
  let timer=null,nextRecap=0,revision=0;
  let fetching=false,muted=false;
  window.addEventListener('nfl-radio:voice-state',e=>{muted=!!e.detail.muted||!!(e.detail.enabled&&e.detail.listOnly);});
  window.addEventListener('nfl-radio:preferences',()=>{
    cancelBrowserSpeech(item=>item.key?.startsWith('game-update:auto:'));
    settings=readSettings();hydrate();paint();schedule();
    window.dispatchEvent(new CustomEvent('nfl-radio:recaps',{detail:{enabled:settings.enabled}}));
  });
  const seenScores=new Map();

  const saveSettings=()=>{
    settings={
      enabled:enabled.checked,
      minutes:Number(interval.value)||1,
      scoring:document.getElementById('updatesScoring').checked,
      lastPlay:document.getElementById('updatesLastPlay').checked,
      leaders:document.getElementById('updatesLeaders').checked
    };
    try{localStorage.setItem(STORAGE_KEY,JSON.stringify(settings));}catch{}
    if(settings.enabled)unlockBrowserSpeech();
    else cancelBrowserSpeech(item=>item.key.startsWith('game-update:auto:'));
    schedule();
    paint();
    window.dispatchEvent(new CustomEvent('nfl-radio:recaps',{detail:{enabled:settings.enabled}}));
  };

  const hydrate=()=>{
    enabled.checked=!!settings.enabled;
    interval.value=String(settings.minutes);
    document.getElementById('updatesScoring').checked=settings.scoring!==false;
    document.getElementById('updatesLastPlay').checked=settings.lastPlay!==false;
    document.getElementById('updatesLeaders').checked=settings.leaders!==false;
  };

  const paint=message=>{
    const count=selectedGameIds().length;
    open.textContent=settings.enabled?`🔊 Updates ON · ${settings.minutes}m`:'🔊 Game updates';
    open.classList.toggle('active',!!settings.enabled);
    if(shortcut){
      shortcut.textContent=settings.enabled?`Recaps on · ${settings.minutes}m`:'Game recaps';
      shortcut.classList.toggle('active',!!settings.enabled);
    }
    if(message){status.textContent=message;return;}
    if(!browserSpeechAvailable()){
      status.textContent='This browser does not expose text-to-speech.';
      return;
    }
    const voice=getBrowserSpeechQueueState();
    status.textContent=settings.enabled
      ?`Checking ${count} selected game${count===1?'':'s'} every ${settings.minutes===1?'minute':`${settings.minutes} minutes`}. Shared voice queue: ${voice.queued}${voice.speaking?' + 1 speaking':''}.`
      :'Updates are off. Interval defaults to one minute when enabled.';
  };

  const schedule=()=>{
    clearInterval(timer);
    timer=null;
    nextRecap=0;
    if(!settings.enabled)return;
    if(globalThis.RadioDevice)nextRecap=Date.now()+settings.minutes*60000;
    else timer=setInterval(()=>announce(false),settings.minutes*60000);
  };
  window.addEventListener('nfl-radio:tick',()=>{
    if(!nextRecap||Date.now()<nextRecap)return;
    nextRecap=Date.now()+settings.minutes*60000;
    void announce(false);
  });
  window.addEventListener('nfl-radio:device-stop',()=>{
    // Also invalidate a pending "Speak now" request, even when automatic
    // recaps were off, or if the user immediately starts a new session.
    revision++;
    fetching=false;
    enabled.checked=false;
    saveSettings();
    cancelBrowserSpeech(item=>item.source==='game-update');
  });

  const announce=async manual=>{
    if(fetching||(!manual&&(!settings.enabled||muted)))return;
    const ids=selectedGameIds();
    if(!ids.length){paint('Add games to your rotation first.');return;}
    const started=revision;
    fetching=true;
    paint('Getting live game updates…');
    try{
      const board=await fetchJson(SCOREBOARD_URL,{timeout:10000});
      if(started!==revision)return;
      const events=(board.events||[]).filter(event=>ids.includes(String(event.id)));
      const live=events.filter(event=>(competition(event)?.status?.type?.state||event.status?.type?.state)==='in');
      const targets=live.length?live:(manual?events:[]);
      if(!targets.length){paint('None of your selected games are live right now.');return;}

      const summaries=await Promise.all(targets.map(event=>settings.scoring?summaryFor(event.id):Promise.resolve(null)));
      if(started!==revision||(!manual&&(!settings.enabled||muted)))return;
      const liveSettings=readPlayByPlaySettings();
      const onAir=document.getElementById('nowGame')?.dataset.playingGameId;
      let queued=0;
      targets.forEach((event,index)=>{
        const id=String(event.id),match=competitors(event).map(teamLabel).join(' and ');
        const seen=seenScores.get(id)||new Set();
        const calls=settingsForGame(liveSettings,id);
        if(!manual&&(calls.mode==='off'||!liveSettings.includeRadioGame&&onAir===id))return;
        const hasLiveCalls=liveSettings.enabled&&(liveSettings.includeRadioGame||onAir!==id)&&!['off','scores'].includes(calls.mode)&&(calls.mode!=='players'||calls.selectedPlayerIds.length>0);
        const recapSettings=!manual&&hasLiveCalls?{...settings,lastPlay:false,scoring:false}:settings;
        const update=buildGameUpdate(event,summaries[index],{...recapSettings,seenScoreIds:seen});
        if(!update.speech)return;
        if(speakBrowserDefault(update.speech,{
          key:`game-update:${manual?'manual':'auto'}:${id}`,
          shouldPlay:()=>manual||(!muted&&settings.enabled&&selectedGameIds().includes(id)),
          onStart:()=>paint(`Speaking ${match}…`),
          onEnd:()=>{seenScores.set(id,new Set(update.scoreIds));paint(`Last spoken update ${new Date().toLocaleTimeString([],{hour:'numeric',minute:'2-digit'})}.`);},
          onError:error=>{if(error!=='canceled')paint('Voice is trying to resume. Check the voice status above the games.');}
        }))queued++;
      });
      if(queued){
        const voice=getBrowserSpeechQueueState();
        if(!voice.speaking)paint(voice.blocked?'Tap Resume voice to hear queued recaps.':`${queued} game ${queued===1?'recap':'recaps'} queued.`);
      }else{
        paint('Those recaps may already be queued. Check the voice status above the games.');
      }
    }catch{
      if(started===revision)paint('Could not load live game updates. The next scheduled update will retry.');
    }finally{
      if(started===revision)fetching=false;
    }
  };

  hydrate();
  paint();
  schedule();

  const rearm=()=>{if(settings.enabled)unlockBrowserSpeech();};
  document.addEventListener('pointerdown',rearm,{passive:true});
  document.addEventListener('keydown',rearm);

  const openDialog=()=>{
    settings=readSettings();
    hydrate();
    if(settings.enabled)unlockBrowserSpeech();
    paint();
    dialog.showModal();
  };
  open.onclick=openDialog;
  if(shortcut)shortcut.onclick=openDialog;
  document.getElementById('closeGameUpdates').onclick=()=>dialog.close();
  for(const control of controls.querySelectorAll('input,select'))control.onchange=saveSettings;
  speakNow.onclick=()=>{
    unlockBrowserSpeech();
    announce(true);
  };
  window.addEventListener('pagehide',event=>{if(!event.persisted)clearInterval(timer);});
}

if(typeof document!=='undefined')installSpokenUpdates();
