import {storagePrefix} from './league.mjs';
import {getBrowserSpeechQueueState} from './speech-queue.mjs?v=voice3';
import {playStatFooter, fantasyBreakdown} from './player-stats.mjs';
import {readScoring,readPlayerDashboard} from './stats-view.mjs';
import {commentary} from './announcer.mjs';
import {matchesPlayType,PLAY_TYPES} from './play-formatter.mjs';

const preferenceKey = storagePrefix + ':transcript';
const styles = {standard:'Standard',compact:'Compact',broadcast:'Broadcast',detailed:'Detailed',fantasy:'Fantasy'};
const groups = {quarter:'By quarter',drive:'By drive',both:'Quarter and drive',none:'No grouping'};
const categories = {all:'Every play',big:'Big plays',...PLAY_TYPES};
const signed = value => (value > 0 ? '+' : '') + value;
const sourceText = entry => entry.raw?.text || entry.raw?.shortText || entry.text;
const quarter = n => n > 4 ? (n === 5 ? 'OT' : (n-4)+'OT') : n ? 'Q'+n : '';
const normalize = s => s.normalize('NFKD').toLowerCase().replace(/[^a-z0-9]/g,'');

// The tracker replaces entries on correction, so we can reuse this classification
// across renders of the same play without keeping older snapshots alive.
const scoreCache = new WeakMap();
function isScore(entry) {
  if(!scoreCache.has(entry)) scoreCache.set(entry,matchesPlayType(entry.raw,entry,['scoring']));
  return scoreCache.get(entry);
}

export function matchesCategory(entry,category) {
  if(category==='all') return true;
  if(category==='scoring') return isScore(entry);
  if(category==='big') return isScore(entry)||matchesPlayType(entry.raw,entry,['turnover','explosive','sack']);
  return matchesPlayType(entry.raw,entry,[category]);
}

// Per-play estimates only use unambiguous passing/rushing results. They never
// feed the fantasy scoreboard, which uses corrected ESPN box scores.
export function writtenPlay(entry,style,scoring) {
  if (style === 'broadcast') {
    const variant = Array.from(entry.key || '').reduce((sum,c)=>sum+c.codePointAt(0),0);
    return commentary(entry,{style:'excited',variant});
  }
  if (style === 'detailed') {
    const end = entry.raw?.end;
    const spot = end?.downDistanceText || end?.possessionText;
    return spot && !entry.touchdown ? entry.text+' Next spot · '+spot : entry.text;
  }
  const result = entry.result;
  if (!result || !Number.isFinite(result.yards) || entry.turnover || entry.raw?.isPenalty ||
      /\b(no play|no touchdown|penalty|lateral|fumble\w*|overturned|reversed|nullified|incomplete|challenge\w*|review\w*)\b/i.test(sourceText(entry))) return entry.text;
  const {passer,receiver,runner,yards} = result;
  if (!runner && !(passer && receiver)) return entry.text;
  const label = runner || passer+' → '+receiver;
  const compact = label+' · '+signed(yards)+' yd'+(entry.touchdown?' · TD':entry.firstDown?' · First down':'');
  if (style === 'compact') return compact;
  if (style !== 'fantasy') return entry.text;
  const estimate = (name,category) => {
    const stats = {YDS:yards,TD:Number(!!entry.touchdown),REC:1};
    const {total} = fantasyBreakdown({categories:{[category]:stats}},scoring);
    return name+' '+signed(total);
  };
  const points = runner ? estimate(runner,'rushing') : estimate(receiver,'receiving')+' · '+estimate(passer,'passing');
  return points+' · Est. pts'+(entry.touchdown?' · TD':'');
}

function node(tag,text,cls) {
  const n = document.createElement(tag);
  if (text) n.textContent = text;
  if (cls) n.className = cls;
  return n;
}
function choices(title,options) {
  const select = node('select');
  select.setAttribute('aria-label',title);
  for (const [value,label] of Object.entries(options)) select.add(new Option(label,value));
  return select;
}
function headingFor(entry,group) {
  const period = group==='quarter'||group==='both' ? quarter(entry.period) : '';
  const drive = group==='both'||group==='drive';
  const {driveId,driveStart,driveTeam} = entry.raw || {};
  const label = driveId==null ? 'Drive unavailable' : [driveTeam?.abbreviation, 'drive',driveStart].filter(Boolean).join(' ');
  return {key:JSON.stringify([period,drive?driveId:null]),text:[period,drive?label:''].filter(Boolean).join(' · ')};
}
function addHighlights(element,text,followed) {
  let rest = text;
  while (rest) {
    let pos = rest.length, match = '';
    for (const name of followed) {
      const at = rest.indexOf(name);
      if (at >= 0 && at < pos) {pos = at; match = name;}
    }
    element.append(rest.slice(0,pos));
    if (!match) break;
    element.append(node('mark',match));
    rest = rest.slice(pos+match.length);
  }
}
function eventMark(entry) {
  const glyph = node('span',entry.touchdown?'TD':entry.turnover?'↺':isScore(entry)?'★':
    ({pass:'↗',run:'→',penalty:'⚑',sack:'↓',punt:'⇗','field-goal':'Y',fumble:'!'}[entry.kind]||'•'),'eventMark');
  glyph.setAttribute('aria-hidden','true');
  return glyph;
}

export function installTranscript({bindReplay,paintReplayButtons}) {
  const $ = id => document.getElementById(id);
  const list = $('transcriptList'), panel = $('liveTranscript');
  const bar = node('div',null,'playTools');
  const style = choices('Play descriptions',styles), group = choices('Group plays',groups);
  function restore(){
    let saved;
    try { saved = JSON.parse(localStorage.getItem(preferenceKey)); } catch {}
    style.value = Object.hasOwn(styles,saved?.style) ? saved.style : 'standard';
    group.value = Object.hasOwn(groups,saved?.group) ? saved.group : 'quarter';
  }
  restore();
  const filters = node('details',null,'playFilterMenu'), label = node('summary','Search & filter');
  const controls = node('div',null,'playFilterFields'), search = node('input');
  search.type='search';
  search.placeholder='Find a play, player or team';
  search.setAttribute('aria-label','Search recent plays');
  const category = choices('Play type',categories), player = choices('Filter by player',{all:'All players',followed:'Followed players'});
  const clear = node('button','Clear filters'), jump = node('button','↑ Latest plays','latestPlays');
  jump.type=clear.type='button';
  jump.hidden=true;
  controls.append(search,category,player,group,clear);
  filters.append(label,controls);
  bar.append(style,filters);
  const listBox=node('div',null,'playHistory');
  list.before(bar,listBox);
  listBox.append(jump,list);
  let data,previousKey='',lastGame='',lastTop='',playerKey='',selectedKey='';
  const save = ()=>{
    try {localStorage.setItem(preferenceKey,JSON.stringify({style:style.value,group:group.value}));}catch{}
    refresh();
  };
  const toTop = ()=>{list.scrollTop=0;jump.hidden=true;};
  const clearFilters = ()=>{
    search.value='';
    category.value='all';
    player.value='all';
    toTop();
  };
  clear.onclick=()=>{clearFilters();refresh();};
  jump.onclick=toTop;
  list.addEventListener('scroll',()=>{if(list.scrollTop<8)jump.hidden=true;},{passive:true});
  search.oninput=category.onchange=player.onchange=()=>{toTop(); refresh();};
  style.onchange=group.onchange=save;
  window.addEventListener('nfl-radio:scoring',refresh);
  window.addEventListener('nfl-radio:player-dashboard',()=>{
    const next = JSON.stringify(readPlayerDashboard().selected.map(p=>[p.id,p.gameId]));
    if(next!==selectedKey){selectedKey=next;refresh();}
  });
  window.addEventListener('nfl-radio:profile',()=>{restore();refresh();});
  window.addEventListener('nfl-radio:show-plays',()=>{
    panel.open=true;
    filters.open=false;
    clearFilters();
    refresh();
  });

  function refresh() {
    if(!data)return;
    const {history,viewedGame,stats=[],roster=[],status,event,selectedPlayers=[]} = data;
    const gameChanged = viewedGame!==lastGame;
    if(gameChanged) {lastGame=viewedGame;clearFilters();}
    const scoring = style.value==='fantasy' ? readScoring() : undefined;
    const followed = new Map(selectedPlayers.map(p=>[String(p.id),p.name]));
    for(const p of readPlayerDashboard().selected) if(p.gameId===viewedGame) followed.set(String(p.id),p.name);
    const knownPlayers = new Map([...roster,...stats].map(p=>[String(p.id),p.name]));
    for (const [id,name] of followed) knownPlayers.set(id,name);
    const names = new Map();
    for(const entry of history) {
      for(const player of [...(entry.raw?.participants||[]),...(entry.raw?.athletesInvolved||[])]) {
        const actor=player?.athlete||player;
        if(actor?.id && actor.displayName) knownPlayers.set(String(actor.id),actor.displayName);
      }
      for (const id of entry.playerIds || []) {
        const name = knownPlayers.get(String(id));
        if(name) names.set(String(id),name);
      }
    }
    const options = [...names].sort((a,b)=>a[1].localeCompare(b[1]));
    const nextPlayerKey=JSON.stringify(options);
    if(playerKey!==nextPlayerKey) {
      playerKey=nextPlayerKey;
      const value=player.value;
      player.length=2;
      for(const [id,name] of options) player.add(new Option(name,id));
      player.value=names.has(value)||value==='followed'?value:'all';
    }
    const query=normalize(search.value);
    const filterCount=Number(!!query)+Number(category.value!=='all')+Number(player.value!=='all');
    label.textContent=filterCount?'Filters · '+filterCount:'Search & filter';
    clear.disabled=!filterCount;
    const latest=history.at(-1);
    const describe = entry => writtenPlay(entry,style.value,scoring);
    const colors = new Map((event?.competitions?.[0]?.competitors||[]).map(({team})=>[team?.abbreviation,team?.color]));
    const rows=[];
    for(let i=history.length-1;i>=0;i--) {
      const entry=history[i], ids=(entry.playerIds||[]).map(String);
      const selected = ids.map(id=>followed.get(id)).filter(Boolean);
      if(!matchesCategory(entry,category.value))continue;
      if(player.value==='followed' ? !selected.length : player.value!=='all'&&!ids.includes(player.value))continue;
      const text=describe(entry);
      if(query&&!normalize([entry.label,entry.team,entry.text,sourceText(entry),text,...ids.map(id=>names.get(id))].join(' ')).includes(query))continue;
      rows.push({entry,text,selected,footer:playStatFooter(entry,stats),heading:headingFor(entry,group.value)});
    }
    const key=JSON.stringify([viewedGame,[...colors],style.value,history.length,filterCount,status,latest?.key,latest?.label,
      latest?describe(latest):'',playStatFooter(latest,stats),rows.map(({entry:e,text,selected,footer,heading})=>
      [e.key,e.kind,e.label,e.important,e.clock,e.period,e.touchdown,e.turnover,isScore(e),sourceText(e),text,selected,footer,heading])]);
    if(key===previousKey)return;
    previousKey=key;
    $('transcriptMeta').textContent=status||'Recent plays appear here when ESPN posts them.';
    $('transcriptCount').textContent=filterCount?rows.length+' of '+history.length:String(history.length);
    $('latestPlay').textContent=latest?describe(latest):'Waiting for the next play.';
    $('latestPlayStats').textContent=playStatFooter(latest,stats);
    $('latestPlayLabel').textContent=latest?.label||'LIVE PLAY CALL';
    $('latestCall').dataset.kind=latest?.kind||'play';
    bindReplay($('replayLatestCall'),latest);

    // Keep a partially read card at the same offset even if new plays arrive
    // or ESPN corrects the length of a call above it.
    const top=list.getBoundingClientRect().top, scroll=list.scrollTop;
    const oldRows=Array.from(list.querySelectorAll('.transcriptPlay'));
    const anchor=scroll>8&&list.clientHeight?oldRows.find(row=>row.getBoundingClientRect().bottom>top):null;
    const offset=anchor?anchor.getBoundingClientRect().top-top:0;
    const opened=new Set(gameChanged?[]:oldRows.filter(row=>row.querySelector('details[open]')).map(row=>row.dataset.key));
    const focus=list.contains(document.activeElement)?document.activeElement:null;
    const focusKey=focus?.closest('.transcriptPlay')?.dataset.key;
    const fragment=document.createDocumentFragment();
    const newRows=new Map();
    let headingKey;
    for(const {entry,text,footer,selected,heading} of rows) {
      if(heading.key!==headingKey&&heading.text) fragment.append(node('li',heading.text,'playGroup'));
      headingKey=heading.key;
      const row=node('li',null,'transcriptPlay');
      row.dataset.key=entry.key;
      row.dataset.kind=entry.kind;
      newRows.set(entry.key,row);
      row.classList.toggle('important',!!entry.important);
      row.classList.toggle('playScore',!!isScore(entry));
      const color=colors.get(entry.teamAbbr);
      if(/^[a-f\d]{6}$/i.test(color||''))row.style.setProperty('--play-team','#'+color);
      const meta=node('div',null,'playMeta');
      meta.append(eventMark(entry),node('strong',entry.label));
      if(selected.length) {
        const star=node('span','★','followMark');
        star.setAttribute('aria-label','Followed · '+selected.join(', '));
        meta.append(star);
      }
      meta.append(node('span',[quarter(entry.period),entry.clock].filter(Boolean).join(' · '),'playClock'));
      const call=node('div',null,'playWithAudio');
      const details=node('details',null,'playOriginal'), summary=node('summary');
      details.open=opened.has(entry.key);
      addHighlights(summary,text,selected);
      summary.title='Show original play description';
      const raw=node('div',null,'playSource');
      raw.append(node('b','ESPN · Original play'),node('p',sourceText(entry)));
      details.append(summary,raw);
      const replay=node('button',null,'replayPlay');
      replay.type='button';
      bindReplay(replay,entry);
      call.append(details,replay);
      row.append(meta,call);
      if(footer&&style.value!=='compact')row.append(node('small',footer,'playStatFooter'));
      fragment.append(row);
    }
    if(!rows.length) fragment.append(node('li',history.length?'No matching plays. Try clearing your filters.':'No plays yet for this game.','emptyState'));
    list.replaceChildren(fragment);
    const nextTop=rows[0]?.entry.key;
    if(scroll>8&&lastTop&&nextTop&&nextTop!==lastTop)jump.hidden=false;
    lastTop=nextTop;
    if(anchor&&newRows.has(anchor.dataset.key)) {
      list.scrollTop+=newRows.get(anchor.dataset.key).getBoundingClientRect().top-list.getBoundingClientRect().top-offset;
    } else list.scrollTop=scroll;
    if(focusKey) newRows.get(focusKey)?.querySelector(focus.tagName==='SUMMARY'?'summary':'button')?.focus({preventScroll:true});
    paintReplayButtons(getBrowserSpeechQueueState());
  }
  return {render(snapshot){data=snapshot;refresh();}};
}
