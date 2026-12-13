// Recommendations reuse the live scoreboard and resolved station queues. They never
// open a provider, fetch a station, or start a paused radio.
import {resolveVoice,team} from './core.mjs';
import {icon} from './dial-ui.mjs';
import {fieldPosition} from './field-view.mjs';
import {stat} from './player-stats.mjs';
import {readPlayerDashboard,playerVoiceIds} from './stats-view.mjs';

const modes={
  manual:['Manual','Stay on the station you choose.'],
  timed:['Timed','Cycle through live games in your saved order.'],
  scoring:['Scoring opportunities','Move to games inside the 20 or within 35 yards of the end zone.'],
  close:['Close games','Prioritize games within eight points.'],
  fourth:['Fourth quarter','Prioritize the fourth quarter and overtime.'],
  favorites:['Favorite teams','Stay with a favorite whenever one is live.'],
  smart:['Smart rotation','Weigh late drives, possession, fourth downs, the score, favorites and followed players.']
};
const intervals=[60,120,180,300,600,900];
export function rotationPreferences(data){
  return {
    mode:Object.hasOwn(modes,data?.mode)?data.mode:'manual',
    interval:intervals.includes(data?.interval)?data.interval:120,
    locked:data?.locked===true
  };
}
const valid=value=>value!==null&&value!==undefined&&String(value).trim()!==''&&Number.isFinite(Number(value));
const nickname=id=>team(id)?.nickname||id;
const abbreviation=id=>team(id)?.abbreviation||id;
const compact=game=>[game.away,game.home].map(abbreviation).join(' at ');
const secondsLeft=status=>{
  if(valid(status.clock))return Number(status.clock);
  const match=String(status.displayClock).match(/^(\d+):(\d\d)$/);
  return match?Number(match[1])*60+Number(match[2]):Infinity;
};
export function gameFacts(game,event){
  const c=event?.competitions?.[0],s=c?.situation||{},sides=c?.competitors||[];
  const status=c?.status||event?.status||{},state=status.type?.state||game.state;
  const side=role=>sides.find(t=>t.homeAway===role);
  const score=role=>side(role)?.score??game[role+'Score'];
  const away=score('away'),home=score('home');
  const margin=valid(away)&&valid(home)?Math.abs(Number(away)-Number(home)):Infinity;
  const role=s.possession!=null&&sides.find(t=>String(t.team?.id??t.id)===String(s.possession))?.homeAway;
  const hasBall=role?game[role]:null;
  const spot=fieldPosition({...s,team:{id:s.possession}},sides);
  const yards=valid(s.yardsToEndzone)?Number(s.yardsToEndzone):
    role&&spot!=null?(role==='away'?spot:100-spot):Infinity;
  const red=typeof s.isRedZone==='boolean'?s.isRedZone:yards>0&&yards<=20;
  const scoring=red||(yards>0&&yards<=35);
  const detail=status.type?.shortDetail||game.status;
  const period=Number(status.period)||Number(detail?.match(/\b([1-4])(?:st|nd|rd|th)\b/i)?.[1])||(/\b(?:[0-9]+)?OT\b/i.test(detail)?5:0);
  const clock=status.displayClock||detail?.match(/\b\d+:\d\d\b/)?.[0];
  const seconds=secondsLeft({...status,displayClock:clock});
  const active=state==='in'&&!/half.?time|suspended|delay|postponed/i.test([detail,status.type?.name].join(' '));
  const down=Number(s.down)||(/^4th/i.test(s.shortDownDistanceText||s.downDistanceText)?4:0);
  const close=margin<=8;
  const late=period>=4&&seconds<=120;
  const chasing=role&&margin<=8&&(role==='away'?Number(away)<=Number(home):Number(home)<=Number(away));
  return {game,away,home,role,margin,close,active,hasBall,red,scoring,yards,period,seconds,clock,detail,state,down,late,chasing};
}

export function rankGame(facts,mode,{favorites=[],following=[]}={}){
  const {game,close,red,scoring,period,late,margin,chasing,down,active,hasBall,yards,clock}=facts;
  if(!active)return null;
  const favorite=favorites.includes(game.away)||favorites.includes(game.home);
  const watched=following.includes(game.id);
  const meets={scoring,close,fourth:period>=4,favorites:favorite,smart:true,timed:true};
  if(!meets[mode])return null;
  const reason=[];
  let priority=0;
  if(mode==='timed')return {priority,reason:'Next live game in your rotation.'};
  if(period>4){priority+=45;reason.push('Overtime');}
  else if(period===4){priority+=15;reason.push('Fourth quarter');}
  if(late){
    priority+=close?35:4;
    if(clock)reason.push(clock+' left');
    if(chasing){priority+=18;reason.push('Potential go-ahead drive');}
  }else if(period===2&&facts.seconds<=120){priority+=7;reason.push('Final two minutes of the half');}
  if(close){
    priority+=25-margin;
    reason.push(margin===0?'Tied':margin+'-point game');
  }
  if(scoring){
    priority+=red?35:15;
    if(yards<=5&&yards>0)priority+=10;
    reason.push(hasBall&&yards<=35&&yards>0?nickname(hasBall)+' at the '+yards: red?'Red zone':'Scoring range');
  }
  if(down===4){priority+=14;reason.push('Fourth down');}
  if(favorite){priority+=22;reason.push('Favorite team');}
  if(watched){priority+=12;reason.push('Player you follow');}
  return {priority,reason:reason.join(' · ')||'Live game in your rotation'};
}

// Avoid repeated switching on a one-point change or the same set of signals.
export function nextBroadcast({facts,current,prefs,favorites,following,available,elapsed,skipped=[]}){
  const {mode,interval,locked}=prefs;
  if(locked||mode==='manual'||!current||elapsed<(mode==='timed'?interval:75))return null;
  const index=facts.findIndex(f=>f.game.id===current);
  if(index<0)return null;
  const rank=f=>rankGame(f,mode,{favorites,following});
  const previous=rank(facts[index]);
  let best=null;
  for(let step=1;step<facts.length;step++){
    const f=facts[(index+step)%facts.length],g=f.game;
    if(skipped.includes(g.id))continue;
    const candidate=rank(f);
    if(!candidate)continue;
    const teamId=available(g);
    if(!teamId)continue;
    const choice={...candidate,teamId,game:g};
    if(mode==='timed')return choice;
    if(previous&&candidate.priority<previous.priority+8)continue;
    if(!best||candidate.priority>best.priority)best=choice;
  }
  return best;
}

const clean=text=>String(text??'').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f.'’]/g,'').replace(/[^a-z0-9]+/g,' ').trim();
const scoreLine=({game,away,home,state,detail})=>{
  const score=state!=='pre'&&valid(away)&&valid(home);
  return [nickname(game.away)+(score?' '+away:''),nickname(game.home)+(score?' '+home:''),detail].filter(Boolean).join(', ');
};
function playerAnswer(text,rows){
  const match=text.match(/\b(?:(passing|rushing|receiving) )?(yards|receptions|catches|touchdowns|fantasy points) (?:does |did |for |has )?(.+)$/);
  if(!match)return null;
  const [,category,metric,query]=match;
  const name=query.replace(/(?: has| have| get| got| so far| today| this game)+$/,'').trim();
  if(!name)return null;
  const exact=rows.filter(p=>clean(p.name)===name);
  const options=exact.length?exact:rows.filter(p=>(' '+clean(p.name)+' ').includes(' '+name+' '));
  if(!options.length)return 'No player by that name in your followed games.';
  if(options.length>1)return 'More than one match. Say the player’s full name.';
  const p=options[0];
  const field=metric==='yards'?'YDS':metric==='touchdowns'?'TD':'REC';
  const categories=field==='REC'?['receiving']:category?[category]:['rushing','receiving','passing'];
  const results=metric==='fantasy points'?(valid(p.points)?[p.points+' estimated fantasy points']:[]):
    categories.map(c=>{
      const n=stat(p,c,field);
      return n===null?null:n+' '+(field==='REC'?'receptions':c+' '+metric);
    }).filter(Boolean);
  return results.length?(p.stale?'Last available box score. ':'')+p.name+' has '+results.join(' and ')+'.':'No reported '+metric+' yet for '+p.name+'.';
}
export function radioCommand(input,{facts=[],current=null,dashboard={}}={}){
  const text=clean(input).replace(/^(?:please |can you )+| please$/g,'');
  const reply=message=>({message});
  if(/^(?:switch |skip |go |move |change )?(?:to )?(?:the )?(next|previous|last)(?: game| broadcast)$/.test(text))
    return {cycle:text.includes('next')?1:-1};
  if(/^(?:stay here|stay on (?:this|the) game)$/.test(text))return {stay:true};
  if(/^(?:lock(?: the| this)? (?:game|broadcast|station))$/.test(text))return {locked:true};
  if(/^(?:unlock(?: the| this)? (?:game|broadcast|station)|resume rotation)$/.test(text))return {locked:false};
  if(/\b(?:repeat|replay|read) (?:the )?(?:last|latest) play\b/.test(text))return {alert:{repeat:true}};
  if(/\b(?:only|just) (?:announce |tell me about )?touchdowns?\b|\btouchdowns? only\b/.test(text))return {alert:{mode:'touchdowns',enabled:true}};
  if(/\b(?:announce|read|call) (?:every play|all plays)\b/.test(text))return {alert:{mode:'every',enabled:true}};
  const snooze=text.match(/\b(?:mute|pause|silence) (?:the )?(?:announcements|play calls|alerts|updates|announcer) for (\d+|one|two|five|ten|fifteen|thirty) minutes?$/);
  if(snooze){
    const mins={one:1,two:2,five:5,ten:10,fifteen:15,thirty:30}[snooze[1]]??Number(snooze[1]);
    return {alert:{muteMinutes:Math.min(120,mins)}};
  }
  if(/\b(?:mute|stop|pause|disable|turn off|unmute|resume|enable|turn on) (?:the )?(?:announcements|play calls|alerts|updates|announcer)\b/.test(text))
    return {alert:{enabled:/\b(?:unmute|resume|enable|turn on)\b/.test(text)}};
  if(/\b(?:announcements|play calls|alerts|updates|announcer) (on|off)$/.test(text))
    return {alert:{enabled:text.endsWith(' on')}};
  if(/\b(?:yards|receptions|catches|touchdowns|fantasy points)\b/.test(text)){
    const answer=playerAnswer(text,dashboard.rows||[]);
    if(answer)return reply(answer);
  }
  if(/\bfantasy (?:scores?|points?|update|totals?)\b/.test(text)){
    const selected=dashboard.selected||[];
    if(!selected.length)return reply('Follow players to hear your fantasy update.');
    if(!valid(dashboard.total))return reply('Your players have no reported fantasy points yet.');
    const top=selected.filter(p=>valid(p.points)).sort((a,b)=>b.points-a.points).slice(0,3);
    return reply((dashboard.stale?'Last available box scores. ':'')+'Estimated total, '+dashboard.total+' points. '+top.map(p=>p.name+', '+p.points).join('. ')+'.');
  }
  const red=/\bred ?zone\b/.test(text),close=/\bclose (?:games|scores)|games (?:are )?close\b/.test(text);
  const league=/\bleague (?:update|scores?)\b|\baround the league\b|\ball (?:the )?scores\b/.test(text);
  if(league||red||close){
    const matches=facts.filter(f=>f.active&&(red?f.red:close?f.close:true));
    if(!matches.length)return reply(red?'No reported red zone drives right now.':close?'No live games within eight points.':'No live games reported.');
    const lines=matches.slice(0,5).map(f=>red&&f.hasBall?nickname(f.hasBall)+' in the red zone. '+scoreLine(f):scoreLine(f));
    if(matches.length>5)lines.push('And '+(matches.length-5)+' more games.');
    return reply(lines.join('. ')+'.');
  }
  if(/\bscores?\b|\bwhos winning\b/.test(text)){
    const result=resolveVoice(text,facts.map(f=>f.game),current);
    const target=result.kind==='game'?result.game:/^(?:whats |what is |tell me |read )?(?:the )?(?:(?:current|this game|this games) )?(?:score|whos winning)$/.test(text)?current:null;
    const match=facts.find(f=>f.game.id===target?.id);
    return reply(match?scoreLine(match):result.kind==='ambiguous'?result.message:'Which team would you like a score for?');
  }
  return null;
}

const $=id=>document.getElementById(id);
function set(id,text,symbol){
  const el=$(id);
  if(el.textContent===text&&(!symbol||el.childElementCount))return;
  if(symbol)el.replaceChildren(icon(symbol),document.createTextNode(text));
  else el.textContent=text;
}
function controls(){
  $('rotationControls').classList.add('block');
  $('rotationControls').innerHTML=`
    <div class="rotateRow">
      <label>Switch broadcasts<select id="autoMode"></select></label>
      <label hidden id="rotateTiming">Switch every<select id="rotateInterval"></select></label>
      <button type="button" id="rotateLock" aria-pressed="false">Lock broadcast</button>
    </div>
    <p id="autoHint"></p>
    <details class="rotationHelp">
      <summary>Try these commands</summary>
      <p>Try “Play the Bengals game”, “Switch to the next game”, “What’s the Browns score?” or “Who’s in the red zone?”</p>
      <p>Ask “How many yards does Chase have?”, “Read my fantasy scores”, “Which games are close?” or “Give me a league update”.</p>
      <p>Say “Only announce touchdowns”, “Repeat the last play”, “Turn off announcements” or “Lock this game”.</p>
    </details>`;
  $('commandForm')?.after(document.querySelector('.rotationHelp'));
  for(const [key,[name]] of Object.entries(modes))$('autoMode').add(new Option(name,key));
  for(const n of intervals)$('rotateInterval').add(new Option(n/60+' min',n));
  const drive=document.createElement('dialog');
  drive.id='driveMode';
  drive.setAttribute('aria-labelledby','driveTitle');
  drive.innerHTML=`
    <div class="driveShell">
      <div class="driveHeader"><strong id="driveTitle">Driving mode</strong><button type="button" id="driveExit">Exit</button></div>
      <div class="driveInfo"><p id="driveStation"></p><strong id="driveScore"></strong><p id="driveStatus" role="status"></p></div>
      <div class="driveKeys">
        <button type="button" id="drivePrev" aria-label="Previous game">Prev</button>
        <button type="button" id="drivePlay">Play</button>
        <button type="button" id="driveNext" aria-label="Next game">Next</button>
        <button type="button" id="driveMic" aria-pressed="false">Voice command</button>
        <button type="button" id="driveAlerts">Mute alerts</button>
        <button type="button" id="driveLock">Lock broadcast</button>
      </div>
    </div>`;
  document.body.append(drive);
  set('drivePrev','Prev','prev');
  set('driveNext','Next','next');
  const banner=document.createElement('aside');
  banner.id='switchPrompt';
  banner.hidden=true;
  banner.innerHTML=`
    <div role="status"><strong id="switchDestination"></strong><p id="switchWhy"></p></div>
    <button type="button" id="switchStay">Stay here</button>`;
  document.body.append(banner);
  return {drive,banner};
}

export function installRotation(api){
  const {drive,banner}=controls();
  const readPrefs=()=>rotationPreferences(api.read('autoRotation',{}));
  let prefs=readPrefs(),events=new Map(),lastSuccess=0,stale=false;
  let pending=null,attempt=null,started=Date.now(),snooze=0,commandTimer;
  let voiceOn=$('announcementsToggle')?.getAttribute('aria-pressed')==='true',muted=false;
  let recaps=!!api.read('spokenUpdates',{})?.enabled;
  const alertsOn=()=>!muted&&(voiceOn||recaps);
  const cooldown=new Map();
  const announce=detail=>window.dispatchEvent(new CustomEvent('nfl-radio:announcer',{detail}));
  const respond=message=>{api.notice(message);api.speak(message);};
  const clear=()=>{pending=null;banner.hidden=true;};
  const reset=()=>{started=Date.now();snooze=0;clear();attempt=null;};
  const facts=()=>api.games().map(g=>gameFacts(g,events.get(g.id)));
  const oldData=()=>stale||Date.now()-lastSuccess>90000;
  function paintDrive(){
    if(!drive.open)return;
    const game=api.currentGame(),phase=api.phase();
    const f=game&&gameFacts(game,events.get(game.id));
    const live=f&&f.state!=='pre'&&valid(f.home)&&valid(f.away);
    const playing=['playing','loading','searching','buffering','fallback'].includes(phase);
    const held=$('mic').getAttribute('aria-pressed')==='true';
    const station=$('nowStation').textContent;
    set('driveStation',station||'Radio');
    set('driveScore',live?abbreviation(game.away)+' '+f.away+' – '+f.home+' '+abbreviation(game.home):game?compact(game):'Choose a game');
    const notice=$('notice').textContent;
    const short=/^Listening to (?:verified game audio|the station in app)/.test(notice)?'':notice;
    set('driveStatus',held?'Listening…':[oldData()?'Scores may be delayed':f?.detail,short].filter(Boolean).join(' · '));
    set('drivePlay',playing?'Pause':'Play',playing?'pause':'play');
    set('driveAlerts',alertsOn()?'Mute alerts':'Enable alerts');
    set('driveLock',prefs.locked?'Unlock broadcast':'Lock broadcast');
    set('driveMic',$('mic').disabled?'Voice unavailable':held?'Listening · Tap to finish':'Voice command','mic');
    $('driveMic').disabled=$('mic').disabled;
    $('driveMic').setAttribute('aria-pressed',String(held));
    $('driveLock').setAttribute('aria-pressed',String(prefs.locked));
    $('drivePrev').disabled=$('driveNext').disabled=!api.rotation().length;
  }
  function paint(){
    $('autoMode').value=prefs.mode;
    $('rotateInterval').value=prefs.interval;
    $('rotateTiming').hidden=prefs.mode!=='timed';
    $('rotateLock').setAttribute('aria-pressed',String(prefs.locked));
    set('rotateLock',prefs.locked?'Unlock broadcast':'Lock broadcast');
    const hint=prefs.locked?'Locked until you unlock. You can still change stations yourself.':
      modes[prefs.mode][1]+(prefs.mode==='manual'?'':' Follow at least two games. Switching uses available streams only. Radio may trail the scoreboard. Stay here pauses switching for three minutes.');
    set('autoHint',hint);
    paintDrive();
  }
  function update(changes){
    prefs=rotationPreferences({...prefs,...changes});
    api.save('autoRotation',prefs);
    reset();paint();
  }
  function check(){
    const now=Date.now(),current=api.currentGame(),phase=api.phase();
    paintDrive();
    if(attempt&&attempt.id===current?.id&&phase==='unavailable'){
      // A directory listing is no guarantee of playback. Return to the previous
      // game once; never oscillate between two stations that both fail.
      const back=attempt.from;
      cooldown.set(current.id,now+10*60000);
      attempt=null;
      if(api.rotation().includes(back)&&!prefs.locked){
        const previous=api.games().find(game=>game.id===back);
        const target=previous&&api.available(previous);
        if(target)api.selectGame(back,target);
      }
      return;
    }
    if(attempt&&(attempt.id!==current?.id||phase==='playing'||phase==='paused'||phase==='blocked'))attempt=null;
    if(!current||phase!=='playing'||prefs.locked||prefs.mode==='manual'||snooze>now||oldData()||
       document.hidden||$('mic').getAttribute('aria-pressed')==='true'||document.querySelector('dialog[open]:not(#driveMode)')){
      clear();return;
    }
    // Begin the warning before the requested interval so a one-minute rotation
    // actually switches once per minute under normal timer conditions.
    const elapsed=(now-started)/1000+(prefs.mode==='timed'?12:0);
    if(elapsed<(prefs.mode==='timed'?prefs.interval:75))return;
    const followed=api.rotation();
    if(followed.length<2){clear();return;}
    const byId=new Map(api.games().map(g=>[g.id,g]));
    const options=followed.map(id=>byId.get(id)).filter(Boolean).map(g=>gameFacts(g,events.get(g.id)));
    const dashboard=readPlayerDashboard();
    const following=dashboard.selected.map(p=>p.gameId);
    const picks=api.read('livePlayByPlay',{})?.selectedPlayersByGame||{};
    for(const id of followed)if(picks[id]?.length)following.push(id);
    const voiceIds=new Set(playerVoiceIds());
    if(voiceIds.size)for(const p of dashboard.rows)if(voiceIds.has(p.id))following.push(p.gameId);
    const choice=nextBroadcast({facts:options,current:current.id,elapsed,prefs,following,
      favorites:[...api.favorites()],available:api.available,skipped:[...cooldown].filter(([,until])=>now<until).map(([id])=>id)});
    if(!choice){clear();return;}
    if(!pending||choice.game.id!==pending.id||now>pending.at+3000){
      pending={id:choice.game.id,at:now+12000};
      set('switchDestination','Switching to '+compact(choice.game));
      banner.hidden=false;
    }
    set('switchWhy',choice.reason);
    const left=Math.ceil((pending.at-now)/1000);
    set('switchStay','Stay here · '+Math.max(0,left)+'s');
    if(left>0)return;
    clear();
    cooldown.set(current.id,now+(prefs.mode==='timed'?0:150000));
    api.selectGame(choice.game.id,choice.teamId);
    attempt={id:choice.game.id,from:current.id};
  }
  function board({detail}){
    if(detail.stale){stale=true;clear();return;}
    if(!Array.isArray(detail.events)||!detail.events.length)return;
    events=new Map(detail.events.map(event=>[String(event.id),event]));
    stale=false;lastSuccess=Date.now();paintDrive();
  }
  function command(text){
    const result=radioCommand(text,{facts:facts(),current:api.currentGame(),dashboard:readPlayerDashboard()});
    if(!result)return false;
    if(result.cycle)api.nextGame(result.cycle);
    else if(result.alert)announce(result.alert);
    else if(result.stay)$('switchStay').click();
    else if(result.locked!==undefined){
      update({locked:result.locked});
      respond(prefs.locked?'Broadcast locked.':'Broadcast unlocked.');
    }else respond((oldData()?'Last available update. ':'')+result.message);
    paintDrive();
    return true;
  }
  $('autoMode').onchange=e=>update({mode:e.target.value});
  $('rotateInterval').onchange=e=>update({interval:Number(e.target.value)});
  $('rotateLock').onclick=$('driveLock').onclick=()=>update({locked:!prefs.locked});
  $('switchStay').onclick=()=>{clear();snooze=Date.now()+180000;api.notice('Staying here for three minutes.');paintDrive();};
  $('drivePrev').onclick=()=>api.nextGame(-1);
  $('driveNext').onclick=()=>api.nextGame(1);
  $('drivePlay').onclick=()=>{api.toggle();paintDrive();};
  $('driveAlerts').onclick=()=>announce({enabled:!alertsOn()});
  $('driveMic').onclick=()=>{
    clearTimeout(commandTimer);
    if($('mic').getAttribute('aria-pressed')==='true')api.release();
    else{
      api.hold();
      commandTimer=setTimeout(()=>{if($('mic').getAttribute('aria-pressed')==='true')api.release();paintDrive();},6000);
    }
    paintDrive();
  };
  $('driveExit').onclick=()=>drive.close();
  drive.onclose=()=>{
    clearTimeout(commandTimer);
    if($('mic').getAttribute('aria-pressed')==='true')api.release(true);
    document.body.append(banner);
  };
  window.addEventListener('nfl-radio:voice-state',({detail})=>{voiceOn=detail.enabled;muted=detail.muted;paintDrive();});
  window.addEventListener('nfl-radio:recaps',({detail})=>{recaps=!!detail.enabled;paintDrive();});
  window.addEventListener('nfl-radio:scoreboard',board);
  window.addEventListener('nfl-radio:live',board);
  window.addEventListener('nfl-radio:profile',()=>{prefs=readPrefs();reset();paint();});
  window.addEventListener('nfl-radio:broadcast',()=>{started=Date.now();clear();paintDrive();});
  window.addEventListener('nfl-radio:selection',()=>{reset();paintDrive();});
  window.addEventListener('nfl-radio:rotation',()=>{clear();paintDrive();});
  document.addEventListener('visibilitychange',clear);
  const timer=setInterval(check,1000);
  window.addEventListener('pagehide',e=>{clear();if(!e.persisted)clearInterval(timer);});
  paint();
  return {command,drive:()=>{drive.append(banner);drive.showModal();paintDrive();}};
}
