import {mixPlayers,listCommand} from './list-mix.mjs';
import {el as node,icon,button,emit} from './dial-ui.mjs';
import {storagePrefix,college} from './league.mjs';
import {fantasyBreakdown,scoringRules,scoringWeights,stat} from './player-stats.mjs';
import {scoreRows,playerLeaders,groupTotals,createFantasyTracker} from './fantasy-board.mjs';

const modes=[['ppr','PPR'],['half','Half PPR'],['standard','Standard'],['custom','Custom']];
const formats=[['cards','Cards'],['compact','Compact'],['table','Table']];
const categories=[['passing','Top passer'],['rushing','Top rusher'],['receiving','Top receiver']];
function read(key,fallback){
 try{const value=localStorage.getItem(storagePrefix+':'+key);return (key==='fantasy'?value:JSON.parse(value))??fallback;}catch{return fallback;}
}
function write(key,value){
 try{localStorage.setItem(storagePrefix+':'+key,key==='fantasy'?value:JSON.stringify(value));}catch{}
}
function restoreScoring(){
 const choice=read('fantasy','ppr'),mode=modes.some(([id])=>choice===id)?choice:'ppr';
 return {mode,weights:scoringWeights(mode,read('fantasy-custom',{}))};
}
let scoring=restoreScoring(),voiceIds=[],dashboard={rows:[],selected:[],total:null,mode:scoring.mode,leaders:[]};
export function readScoring(){return scoring;}
export function fantasyPoints(row){return row?.hasStats?fantasyBreakdown(row,scoring).total:null;}
export function readPlayerDashboard(){return dashboard;}
export function playerVoiceIds(){return voiceIds;}
let mixIds=[],mixRoster=[];
export function listIds(){return mixIds;}
export function listRoster(){return mixRoster;}

const ids=value=>Array.isArray(value)?[...new Set(value.map(String))]:[];
const points=value=>value==null?'—':value.toFixed(2);
const modeName=()=>modes.find(([key])=>key===scoring.mode)[1].toUpperCase();
const keyOf=p=>p.gameId+':'+p.id;
const keyText=text=>String(text).normalize('NFKD').toLowerCase().replace(/[^a-z0-9]/g,'');
function control(label,type='text'){
 const n=node('input');n.type=type;n.setAttribute('aria-label',label);return n;
}
function options(select,items,value){
 select.replaceChildren(...items.map(([id,name])=>new Option(name,id)));
 select.value=value;
}
function select(label,items=[]){
 const n=node('select');n.setAttribute('aria-label',label);options(n,items,items[0]?.[0]);return n;
}
function fold(text,cls){
 const el=node('details',null,cls);el.append(node('summary',text));return el;
}
function labeled(text,input){
 const n=node('label');n.append(input,document.createTextNode(text));return n;
}
function picture(src,cls){
 if(!/^https:\/\//.test(src||''))return null;
 const img=node('img',null,cls);img.alt='';img.loading='lazy';img.onerror=()=>img.remove();img.src=src;return img;
}
function line(p){
 const parts=[];
 for(const [category,title] of [['passing','pass'],['rushing','rush'],['receiving','rec']]){
  if(!p.categories[category])continue;
  const rec=stat(p,category,'REC'),td=stat(p,category,'TD');
  if(rec!=null)parts.push(rec+' catches');
  parts.push((stat(p,category,'YDS')??'—')+' '+title+' yd');
  if(td)parts.push(td+' TD');
 }
 return parts.join('  ·  ')||'No reported stats';
}
function breakdown(p){
 const result=node('div',null,'playerBreakdown');
 function add(title,items){
  const dl=node('dl',null,'statValues');
  for(const [key,value] of items)dl.append(node('dt',key),node('dd',value));
  result.append(node('h4',title),dl);
 }
 if(p.latest)result.append(node('p','Latest involvement · '+p.latest));
 for(const [category,values] of Object.entries(p.categories))add(category.replace(/([A-Z])/g,' $1'),Object.entries(values));
 if(p.parts)add('Fantasy points breakdown (estimate)',p.parts.map(([label,value])=>[label,points(value)]));
 if(!result.childElementCount)result.append(node('p','Waiting for a box score.'));
 return result;
}
function group(id,name,players=[]){return {id,name,players:ids(players),format:'cards',announce:false,sort:'points'};}
export function installStatsView(){
 const root=document.getElementById('gamePlayerStats');
 const heading=node('summary','Players'),container=node('div',null,'playersBody');
 root.append(heading,container);
 let scope='game',label='',message='',context={statsByGame:new Map()},list=[],allRows=[],changes=[],tracker=createFantasyTracker();
 let groups,current,known,individual,enabled,matchAlerts,limit=30;
 const groupChoice=select('Active player group'),compare=select('Opponent group');
 const groupBar=node('div',null,'groupBar'),editor=node('div',null,'groupEditor');editor.hidden=true;
 const newName=control('Group name');newName.maxLength=36;newName.placeholder='e.g. Sunday starters';
 const create=node('form',null,'groupBar'),submit=node('button','Create');submit.type='submit';newName.required=true;
 const manage=button('Manage',()=>showEditor(editor.hidden));
 function showEditor(show){
  editor.hidden=!show;manage.setAttribute('aria-expanded',String(show));
 }
 const start=button('+ Group',()=>{showEditor(true);newName.focus();});
 groupBar.append(groupChoice,start,manage);create.append(newName,submit);
 const rename=button('Rename',()=>changeGroup(false)),remove=button('Delete group',()=>{remove.hidden=true;confirm.hidden=false;});
 const confirm=button('Confirm deletion',()=>{
  groups=groups.filter(g=>g!==current);current=groups[0];resetGroup();
 });
 const announce=control('Include this group in play calls','checkbox'),lead=control('Announce matchup lead changes','checkbox');
 const hear=button('Hear only this group',()=>playLists([current.id]));
 const mix=document.getElementById('mixChoices'),play=document.getElementById('mixPlay');
 const statusLine=document.getElementById('mixStatus');
 let listKey='',mixActive=false;
 document.getElementById('mixEdit').onclick=()=>document.querySelector('#mainNav [data-go="players"]').click();
 function playLists(ids){
  if(!groups.some(g=>ids.includes(g.id)&&g.players.length))return;
  for(const g of groups)g.announce=ids.includes(g.id);
  sync();save();emit('list-mode');
 }
 play.onclick=()=>emit('list-mode',{stop:mixActive});
 window.addEventListener('nfl-radio:voice-state',({detail})=>{
  mixActive=detail.enabled&&detail.listOnly;
  play.setAttribute('aria-pressed',String(mixActive));
  play.textContent=mixActive?'Stop list calls':'Hear lists only';
  paintMix();
 });
 window.addEventListener('nfl-radio:list-command',e=>{
  const ids=listCommand(e.detail.text,groups);
  if(!ids)return;
  e.preventDefault();
  if(ids.length)playLists(ids);
  else e.detail.error='Choose a saved, non-empty list. Try “Play list Sunday starters”.';
 });
 function paintMix(){
  const count=mixIds.length;
  play.disabled=!count&&!mixActive;
  hear.disabled=!current.players.length;
  const ready=new Set(list.filter(p=>mixIds.includes(p.id)).map(p=>p.id)).size;
  const summary=count?(mixActive?'Listening · ':'')+count+' unique player'+(count===1?'':'s')+(ready<count?' · '+(count-ready)+' awaiting games or rosters':''):'Pick one or more lists. Add players in Edit lists.';
  if(statusLine.textContent!==summary)statusLine.textContent=summary;
  const key=JSON.stringify(groups.map(g=>[g.id,g.name,g.announce,g.players.map(id=>known.get(id)?.name||id)]));
  if(listKey===key)return;
  listKey=key;
  const focused=document.activeElement?.dataset.mix;
  mix.replaceChildren(...groups.map(g=>{
   const check=control(g.name,'checkbox');check.dataset.mix=g.id;
   check.checked=g.announce;check.disabled=!g.players.length&&!g.announce;
   check.onchange=()=>{g.announce=check.checked;announce.checked=current.announce;save();};
   const label=node('label',null,'mixRow'),copy=node('span',g.name);
   copy.append(node('small',g.players.map(id=>known.get(id)?.name).filter(Boolean).join(' · ')||'Add players in Edit lists'));
   label.append(check,copy,node('b',String(g.players.length)));return label;
  }));
  if(focused)[...mix.querySelectorAll('input')].find(c=>c.dataset.mix===focused)?.focus({preventScroll:true});
  const example=groups.find(g=>g.announce&&g.players.length)||groups.find(g=>g.players.length);
  document.getElementById('mixHelp').textContent=example?'Follows matching games this week. Say “Play list '+example.name+'” or join names with “and”.':'Follow games first, then save your starters and bench as separate groups.';
 }
 const editActions=node('div',null,'groupBar');editActions.append(rename,remove,confirm);
 editor.append(create,editActions,labeled('Include group in player alerts',announce),hear,
  node('p','Combine groups in Listen. Individual speaker picks stay separate from list-only calls.','settingHint'));
 const scoreStrip=node('div',null,'playerScore'),versus=fold('Compare groups','groupMatch');
 const matchup=node('div',null,'matchScore');versus.append(compare,matchup,labeled('Announce lead changes with voice on',lead));
 const feed=fold('Point changes','pointHistory'),timeline=node('ol');feed.append(timeline);
 const mode=select('Fantasy scoring',modes),format=select('Player layout',formats),position=select('Player position',
  [['ALL','All positions'],...['QB','RB','WR','TE','FB','HB'].map(p=>[p,p])]);
 const filter=select('Players to display',[['all','All players'],['selected','My group'],['in','Live now'],['pre','Upcoming'],['post','Finished'],['past','Previously followed']]);
 const search=control('Find a player or team in stats','search');search.placeholder='Search players or teams';
 const controls=node('div',null,'statsControls');controls.append(search,position,filter,format,mode);
 const rules=fold('Scoring rules','scoreRules'),weights=node('div',null,'scoreWeights'),weightFields=new Map();
 for(const [key,title] of scoringRules){
  const field=control(title,'number');field.step='any';field.min=-1000;field.max=1000;field.required=true;
  field.onchange=()=>{
   if(!field.reportValidity())return;
   write('fantasy-custom',{...scoring.weights,[key]:field.valueAsNumber});scoreChanged();
  };
  weightFields.set(key,field);
  const label=node('label',title);label.append(field);weights.append(label);
 }
 const reset=button('Copy PPR values',()=>{write('fantasy-custom',scoringWeights());scoreChanged();});
 rules.append(node('p','Estimated points per unit. Missing categories add nothing. Excludes two-point conversions, bonuses, return yards, kicking and defense.','settingHint'),weights,reset);
 const choices=fold('Game leader settings','leaderChoices'),checks=new Map();
 for(const [category,title] of categories){
  const field=control(title,'checkbox');checks.set(category,field);
  field.onchange=()=>{enabled=categories.map(([id])=>id).filter(id=>checks.get(id).checked);save();paint();};
  choices.append(labeled(title,field));
 }
 const picker=fold('Choose players to track','statPicker'),pickerList=node('div',null,'statPickerList');picker.append(pickerList);
 const leaders=node('div',null,'statsLeaders'),players=node('div',null,'statsPlayers'),status=node('p',null,'settingHint');
 const more=button('Show more players',()=>{limit+=30;paint();},'morePlayers');
 const tools=node('div',null,'playerTools');
 tools.append(rules,picker);
 container.append(groupBar,editor,scoreStrip,versus,feed,controls,tools,leaders,choices,status,players,more);
 function sync(){
  options(groupChoice,groups.map(g=>[g.id,g.name]),current.id);
  options(compare,[['','Choose an opponent'],...groups.filter(g=>g!==current).map(g=>[g.id,g.name])],current.opponent||'');
  if(!compare.value)compare.value='';
  announce.checked=current.announce;lead.checked=matchAlerts;
  format.value=current.format;mode.value=scoring.mode;confirm.hidden=true;remove.hidden=rename.hidden=current===groups[0];
  for(const [id,field] of checks)field.checked=enabled.includes(id);
  for(const [key,field] of weightFields){field.disabled=mode.value!=='custom';field.value=scoring.weights[key];}
  reset.hidden=mode.value!=='custom';rules.firstChild.textContent=mode.value==='custom'?'Edit custom scoring':'Scoring rules';
 }
 function restore(){
  const old=read('stats-display',{}),data=read('player-groups',{});
  groups=[group('watch','Watchlist',old.players)];
  for(const saved of Array.isArray(data.groups)?data.groups:[]){
   if(!saved||typeof saved.name!=='string'||!saved.id)continue;
   const item=group(saved.id,saved.name,saved.players);
   item.announce=!!saved.announce;item.opponent=saved.opponent;
   if(formats.some(([id])=>id===saved.format))item.format=saved.format;
   if(typeof saved.sort==='string'&&/^-?(name|points|yards|td)$/.test(saved.sort))item.sort=saved.sort;
   if(item.id==='watch')groups[0]=item;else groups.push(item);
  }
  current=groups.find(g=>g.id===data.active)||groups[0];
  enabled=Array.isArray(old.leaders)?old.leaders:categories.map(([id])=>id);
  known=new Map((Array.isArray(data.known)?data.known:[]).filter(p=>p?.id).map(p=>[p.id,p]));
  individual=new Set(ids(data.individual));matchAlerts=!!data.matchAlerts;
  filter.value=old.scope==='selected'?'selected':'all';
  scoring=restoreScoring();sync();tracker=createFantasyTracker();updateRows();
 }
 function save(){
  write('stats-display',{players:groups[0].players,leaders:enabled,scope:filter.value});
  write('player-groups',{groups,active:current.id,individual:[...individual],known:[...known.values()],matchAlerts});
  publish();
 }
 function publish(){
  const selected=list.filter(p=>current.players.includes(p.id));
  const previous=mixIds.join(',');
  mixIds=mixPlayers(groups);mixRoster=mixIds.map(id=>known.get(id)).filter(Boolean);
  const next=[...new Set([...individual,...mixIds])];
  paintMix();
  if(next.join(',')!==voiceIds.join(',')||previous!==mixIds.join(',')){voiceIds=next;emit('player-voice');}
  dashboard={rows:list,selected,mode:scoring.mode,leaders:playerLeaders(list),...groupTotals(selected)};
  emit('player-dashboard',dashboard);
 }
 function updateRows(){
  const next=scoreRows(context,scoring);
  const statsKey=JSON.stringify([context.monitored,next.map(p=>[keyOf(p),p.name,p.position,p.team,p.state,p.stale,p.categories,p.latest,p.logo,p.photo])]);
  if(statsKey===lastKey)return;
  lastKey=statsKey;
  allRows=next;
  // Inspecting a past game must never change this week's fantasy matchup.
  const monitored=context.monitored?new Set(context.monitored):null;
  list=monitored?allRows.filter(p=>monitored.has(p.gameId)):allRows;
  const tracked=new Set(groups.flatMap(g=>g.players));
  for(const {id,name,team,position} of list)if(tracked.has(id))known.set(id,{id,name,team,position});
  changes=tracker.track(list);publish();paint();
 }
 function scoreChanged(){
  write('fantasy',mode.value);scoring=restoreScoring();tracker=createFantasyTracker();
  lastKey=null;sync();updateRows();emit('scoring',scoring);
 }
 function resetGroup(){
  sync();search.value='';position.value='ALL';filter.value=current.players.length?'selected':'all';limit=30;
  tracker.resetLead();save();paint();
 }
 function changeGroup(adding){
  const name=newName.value.trim();
  newName.setCustomValidity(!name?'Enter a name':groups.some(g=>g.name.toLowerCase()===name.toLowerCase())?'Choose a different name':'');
  if(!newName.reportValidity())return;
  if(adding){current=group('group-'+Date.now(),name);groups.push(current);}else current.name=name;
  newName.value='';showEditor(false);resetGroup();
 }
 function togglePlayer(p,voice=false){
  const set=voice?individual:new Set(current.players);
  if(set.has(p.id))set.delete(p.id);
  else{
   set.add(p.id);known.set(p.id,{id:p.id,name:p.name,team:p.team,position:p.position});
  }
  if(!voice)current.players=[...set];
  tracker.resetLead();save();paint();
 }
 function paintSummary(selected){
  const totals=groupTotals(selected);
  const name=node('span',current.name),sum=node('strong',points(totals.total));
  const caption=node('small',modeName()+' pts · '+totals.reported+' reported');
  const line=node('div',null,'playerSum');line.append(name,sum,caption);
  const info=node('div',null,'playerStates');
  for(const [title,value] of [['Live',totals.live],['To play',totals.remaining],['Final',totals.done]]){
   const n=node('span',title);n.prepend(node('b',String(value)));info.append(n);
  }
  scoreStrip.replaceChildren(line,info);scoreStrip.hidden=!current.players.length;
  const missing=current.players.length-new Set(selected.map(p=>p.id)).size;
  if(missing>0)scoreStrip.append(node('small',missing+' outside '+(scope==='game'?'this game':'followed games')+' · omitted from estimates'));
  if(totals.stale)scoreStrip.append(node('small','Some scores are delayed.'));
  const opponent=groups.find(g=>g.id===compare.value);
  versus.hidden=scope==='game'||groups.length<2;
  versus.firstChild.textContent=opponent?'Matchup · '+opponent.name:'Compare groups';
  matchup.replaceChildren();lead.parentElement.hidden=!opponent;
  if(opponent){
   const other=groupTotals(list.filter(p=>opponent.players.includes(p.id)));
   const own=groupTotals(dashboard.selected);
   for(const [side,total] of [[current,own],[opponent,other]]){
    const n=node('div');n.append(node('span',side.name),node('strong',points(total.total)),node('small',total.remaining+' left · '+total.live+' live'));matchup.append(n);
   }
   const margin=tracker.leadChange(own,other);
   if(margin&&matchAlerts)emit('player-announcement',{text:(margin>0?current.name:opponent.name)+' has taken the lead by '+Math.abs(margin)+' fantasy points.'});
  }
  const keys=new Set(selected.map(keyOf)),recent=changes.filter(c=>keys.has(keyOf(c))).slice(0,20);
  feed.hidden=!current.players.length;timeline.replaceChildren();
  for(const change of recent){
   const item=node('li');item.append(node('time',new Date(change.at).toLocaleTimeString([],{hour:'numeric',minute:'2-digit'})),
    node('span',change.name),node('b',(change.change>0?'+':'')+points(change.change)),node('span',points(change.points)));timeline.append(item);
  }
  feed.firstChild.textContent=recent.length?'Point changes · '+recent[0].name+' '+(recent[0].change>0?'+':'')+points(recent[0].change):'Point changes';
  timeline.prepend(node('li',recent.length?'Observed changes this session, including corrections.':'Changes will appear after the next box score update.','settingHint'));
 }
 function paintLeaders(rows){
  leaders.replaceChildren();leaders.hidden=filter.value!=='all'||scope!=='game'||!rows.length;choices.hidden=leaders.hidden;
  if(leaders.hidden)return;
  const best=playerLeaders(rows);
  for(const [category,title] of categories){
   if(!enabled.includes(category))continue;
   const top=best.filter(p=>p.category===category);
   const card=node('div',null,'statLeader');
   card.append(node('strong',title),node('p',top.map(p=>p.name+' · '+p.team+' · '+p.yards+' yd').join(' / ')||'Not reported yet'));
   leaders.append(card);
  }
 }
 function action(p,voice=false){
  const enabled=voice?individual.has(p.id):current.players.includes(p.id);
  const b=button(voice?'':enabled?'✓':'+',()=>togglePlayer(p,voice),voice?'voicePlayer':'followPlayer');
  b.setAttribute('aria-pressed',String(enabled));
  b.title=voice?'Individual alerts for '+p.name:(enabled?'Remove '+p.name+' from ':'Add '+p.name+' to ')+current.name;
  b.setAttribute('aria-label',b.title);
  if(voice)b.append(icon('sound'));
  return b;
 }
 function card(p){
  const item=node('div',null,'playerRow');item.dataset.key=keyOf(p);
  const box=fold(null,'statPlayer'),summary=box.firstChild;box.dataset.playerId=p.id;
  const name=node('strong',p.name),caption=node('small',[p.team,p.position,p.stale?'Delayed':p.state==='post'?'Final':p.state==='in'?'Live':p.state==='pre'?'Upcoming':''].filter(Boolean).join(' · '));
  const identity=node('div',null,'playerIdentity');identity.append(name,caption);
  const img=picture(p.photo||(!college&&/^\d+$/.test(p.id)?'https://a.espncdn.com/i/headshots/nfl/players/full/'+p.id+'.png':''),'playerPhoto');
  const logo=picture(p.logo,'playerLogo');
  if(logo)caption.prepend(logo);
  if(img&&format.value==='cards')summary.append(img);
  summary.append(identity,node('span',p.points==null?'—':points(p.points)+' '+modeName()+' pts*','fantasyTotal'),node('small',line(p),'statLine'));
  if(p.latest&&format.value==='cards')summary.append(node('small',p.latest,'lastTouch'));
  box.ontoggle=()=>{if(box.open&&box.childElementCount===1)box.append(breakdown(p));};
  const buttons=node('div',null,'playerActions');buttons.append(action(p),action(p,true));
  item.append(box,buttons);return item;
 }
 const columns=[['name','Player'],['yards','Yds'],['td','TD'],['points','Pts']];
 const value=(p,key)=>key==='yards'||key==='td'?categories.reduce((sum,[c])=>sum+(stat(p,c,key==='td'?'TD':'YDS')||0),0):p[key];
 function table(rows){
  const table=node('table',null,'playerTable'),titles=table.createTHead().insertRow();
  for(const [id,title] of columns){
   const th=node('th'),active=current.sort.replace('-','')===id,reverse=current.sort==='-'+id;
   const ascending=reverse!==(id==='name');
   const sort=()=>{current.sort=active&&!reverse?'-'+id:id;save();paint();};
   th.append(button(title+(active?ascending?' ↑':' ↓':''),sort));
   if(active)th.setAttribute('aria-sort',ascending?'ascending':'descending');titles.append(th);
  }
  titles.append(node('th','Add'));
  const body=table.createTBody();
  for(const p of rows){
   const row=body.insertRow(),name=row.insertCell(),details=fold(p.name,'tablePlayer');
   details.append(node('small',p.team+' · '+p.position+' · '+line(p)),action(p,true));name.append(details);
   for(const [id] of columns.slice(1))row.insertCell().textContent=p.hasStats?id==='points'?points(p.points):value(p,id):'—';
   row.insertCell().append(action(p));
  }
  return table;
 }
 function paintRows(rows){
  const opened=new Set([...players.querySelectorAll('.statPlayer[open]')].map(box=>box.parentElement.dataset.key));
  const previous=new Map([...players.children].map(el=>[el.dataset.key,el]));
  const active=document.activeElement,focusKey=active?.closest('.playerRow')?.dataset.key;
  const focusClass=active?.className;
  const visible=rows.slice(0,limit);more.hidden=rows.length<=limit;
  const nodes=[];
  if(!rows.length){
   const message=!list.length?'Follow a game in Games to load its players.':filter.value==='selected'?'No matching players in this group. Choose All players and tap + to add them.':'No matching players. Try changing the filters.';
   nodes.push(node('p',message,'emptyState'));
  }else if(format.value==='table')nodes.push(table(visible),node('p','Yards and touchdowns combine passing, rushing and receiving.','settingHint'));
  else for(const p of visible){
   const old=previous.get(keyOf(p)),fingerprint=JSON.stringify([format.value,p.name,p.position,p.team,p.stale,p.state,p.categories,p.latest,p.photo,p.logo,scoring,current.name,current.players.includes(p.id),individual.has(p.id)]);
   if(old&&old.fingerprint===fingerprint){nodes.push(old);continue;}
   const item=card(p);item.fingerprint=fingerprint;item.firstChild.open=opened.has(keyOf(p));nodes.push(item);
  }
  players.dataset.format=format.value;
  nodes.forEach((item,i)=>{
   if(players.children[i]!==item)players.insertBefore(item,players.children[i]||null);
  });
  while(players.children.length>nodes.length)players.lastChild.remove();
  if(focusKey){
   const row=nodes.find(item=>item.dataset.key===focusKey);
   (row?.querySelector(['followPlayer','voicePlayer'].includes(focusClass)?'.'+focusClass:'summary'))?.focus({preventScroll:true});
  }

 }
 function paint(){
  const rows=scope==='game'?allRows.filter(p=>p.gameId===context.viewedGame):list;
  heading.textContent=scope==='game'?'Players · '+(label||'game leaders & fantasy'):scope==='fantasy'?'Fantasy football':'Players';
  const selected=rows.filter(p=>current.players.includes(p.id));
  paintSummary(selected);paintLeaders(rows);
  const query=keyText(search.value);
  const matches=p=>(position.value==='ALL'||p.position===position.value)&&keyText([p.name,p.team,p.teamName,p.position].join(' ')).includes(query);
  const available=new Set(rows.map(p=>p.id));
  const missing=[...known.values()].filter(p=>!available.has(p.id)).map(p=>({...p,gameId:'',categories:{},hasStats:false,points:null}));
  const source=rows.concat(scope==='game'||!['past','selected'].includes(filter.value)?[]:missing).filter(matches);
  const filtered=source.filter(p=>{
   if(filter.value==='selected')return current.players.includes(p.id);
   if(filter.value==='past')return known.has(p.id);
   return filter.value==='all'||p.state===filter.value;
  });
  const sort=format.value==='table'?current.sort:'points',key=sort.replace('-',''),direction=sort.startsWith('-')?-1:1;
  filtered.sort((a,b)=>{
   const byName=a.name.localeCompare(b.name);
   if(key==='name')return direction*byName;
   return Number(b.hasStats)-Number(a.hasStats)||direction*(value(b,key)-value(a,key))||byName;
  });
  const delayed=rows.some(p=>p.stale);
  status.textContent=scope==='game'?message:filtered.length+' players · '+(delayed?'Data delayed · saved totals':'Followed games only · estimated points');
  picker.firstChild.textContent='Choose players ('+current.players.length+')';
  paintRows(filtered);
  if(picker.open){
   const before=pickerList.scrollTop,focused=document.activeElement?.dataset?.pick;
   const items=source.slice(0,Math.max(100,limit)).map(p=>{
    const check=control(p.name,'checkbox');check.checked=current.players.includes(p.id);check.dataset.pick=p.id;
    check.onchange=()=>togglePlayer(p);
    return labeled([p.name,p.team,p.position].filter(Boolean).join(' · '),check);
   });
   if(!items.length)items.push(node('p','No matching players available yet.','emptyState'));
   if(source.length>items.length)items.push(node('p','Search to narrow these results.','settingHint'));
   pickerList.replaceChildren(...items);pickerList.scrollTop=before;
   if(focused)[...pickerList.querySelectorAll('input')].find(c=>c.dataset.pick===focused)?.focus({preventScroll:true});
  }
 }
 function setView(view){
  scope=view;root.open=true;limit=30;search.value='';position.value='ALL';
  if(view==='selected'||view==='fantasy')filter.value=view==='selected'||current.players.length?'selected':'all';
  else if(view==='game'||view==='players')filter.value='all';
  if(view==='settings')rules.open=true;
  paint();
 }
 let lastKey=null;
 create.onsubmit=event=>{event.preventDefault();changeGroup(true);};
 newName.oninput=()=>newName.setCustomValidity('');
 groupChoice.onchange=()=>{current=groups.find(g=>g.id===groupChoice.value);resetGroup();};
 announce.onchange=()=>{current.announce=announce.checked;save();};
 compare.onchange=()=>{current.opponent=compare.value;tracker.resetLead();save();paint();};
 lead.onchange=()=>{matchAlerts=lead.checked;tracker.resetLead();save();paint();};
 format.onchange=()=>{current.format=format.value;save();paint();};
 mode.onchange=()=>{rules.open=mode.value==='custom';scoreChanged();};
 search.oninput=position.onchange=()=>{limit=30;paint();};
 filter.onchange=()=>{limit=30;save();paint();};
 picker.ontoggle=()=>{if(picker.open){rules.open=false;paint();}};
 rules.ontoggle=()=>{if(rules.open)picker.open=false;};
 window.addEventListener('nfl-radio:players-view',e=>setView(e.detail.view));
 window.addEventListener('nfl-radio:profile',()=>{lastKey=null;restore();emit('scoring',scoring);});
 restore();
 return {
  render(rows,title,statusText,extra){
   const old=context.viewedGame;
   context=extra||{statsByGame:new Map([['game',rows]]),viewedGame:'game'};
   if(scope==='game'&&(old!==context.viewedGame||title!==label))lastKey=null;
   if(scope==='game')status.textContent=statusText;
   label=title;message=statusText;updateRows();
  },
  open(){setView('game');root.scrollIntoView({block:'start'});}
 };
}
