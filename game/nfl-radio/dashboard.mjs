import {$,el,button,row,icon} from './dial-ui.mjs';
import {sections,defaults} from './preferences.mjs';
import {team} from './core.mjs';
import {leagueName} from './league.mjs';
import {drawField,fieldModel} from './field-view.mjs';
import {readPlayerDashboard} from './stats-view.mjs';
import {teamColor,logoUrl,inRedZone} from './games.mjs';

export function teamMark(g,side){
 const n=el('span',null,'crest'),url=logoUrl(g,side);
 n.style.setProperty('--color',teamColor(g,side));
 const letters=el('b',team(g[side])?.abbreviation||g[side]);
 n.append(letters);
 if(url){
  const img=el('img');img.alt='';img.onload=()=>{letters.hidden=true;img.hidden=false;};
  img.hidden=true;img.src=url;n.append(img);
 }
 return n;
}
export function tint(node,g){
 for(const side of ['away','home'])node.style.setProperty('--'+side,teamColor(g,side));
}
const short=(g,side)=>team(g[side])?.abbreviation||g[side];
export const score=g=>['away','home'].map(side=>short(g,side)+(g.state==='pre'?'':' '+(g[side+'Score']??'–'))).join('  ·  ');
const clock=g=>g.state==='pre'?new Date(g.date).toLocaleString([],{weekday:'short',month:'short',day:'numeric',hour:'numeric',minute:'2-digit'}):g.status;
const empty=text=>el('p',text,'emptyState');
const situation=e=>e?.competitions?.[0]?.situation;
const segmentModes={sunday:['scores','redzone','highlights'],redzone:['redzone'],highlights:['highlights']};
export function gameStats(data,g){
 const table=el('div',null,'summaryStats');
 const rows=data?.boxscore?.teams||[];
 const bySide=side=>rows.find(row=>String(row.team?.id)===String(g[side+'Team']?.id))?.statistics||[];
 const home=bySide('home'),away=bySide('away');
 if(!home.length&&!away.length)return empty('Team totals appear when ESPN reports them.');
 const line=(a,name,b)=>{const line=el('div');line.append(el('b',a),el('span',name),el('b',b));table.append(line);};
 line(short(g,'away'),'Team totals',short(g,'home'));
 for(const name of new Set([...away,...home].map(stat=>stat.name))){
  const a=away.find(stat=>stat.name===name),h=home.find(stat=>stat.name===name),stat=a||h;
  line(a?.displayValue??'–',stat.label||stat.displayName||name,h?.displayValue??'–');
 }
 return table;
}
export function dashboard(api){
 const {games,events,read,save,rotation,view,listen,follow,go,filter,week,live,card,currentGame}=api;
 let layoutKey='',blocks=new Map(),expanded=new Set();
 window.addEventListener('nfl-radio:profile',()=>{layoutKey='';expanded.clear();});
 const toggle=(key,box,control)=>{
  const collapsed=new Set(read('collapsed',[]));
  if(collapsed.has(key))collapsed.delete(key);else collapsed.add(key);
  save('collapsed',[...collapsed]);box.hidden=collapsed.has(key);control.setAttribute('aria-expanded',String(!box.hidden));
  if(!box.hidden)render();
 };
 function layout(keys,mode){
  const signature=JSON.stringify([keys,mode]);
  if(signature===layoutKey)return;
  layoutKey=signature;blocks.clear();
  const children=[];
  for(const key of keys){
   const section=el('section',null,'dashSection'),body=el('div',null,'dashBody');
   section.dataset.section=key;
   if(key!=='featured'){
    const heading=el('div',null,'dashHeading');
    const collapse=button(sections[key],()=>toggle(key,body,collapse),'collapse','down');
    body.hidden=read('collapsed',[]).includes(key);
    collapse.setAttribute('aria-expanded',String(!body.hidden));
    heading.append(collapse);
    if(['scores','redzone','upcoming','final','favorites'].includes(key))heading.append(button('Games ›',()=>filter(({redzone:'redzone',upcoming:'upcoming',final:'completed',favorites:'my'})[key]||'all'),'quiet'));
    section.append(heading);
   }
   section.append(body);blocks.set(key,body);children.push(section);
  }
  $('dashboard').replaceChildren(...children);
 }
 function hero(g,event){
  const wrap=el('div',null,'featured'),top=el('div',null,'featureTop');
  tint(wrap,g);
  const status=el('span',g.state==='in'?'Live':g.state==='pre'?'Next up':'Final','airTag');
  status.dataset.live=g.state==='in';
  top.append(status,el('span',clock(g)),button(rotation().includes(g.id)?'Following':'Follow',()=>follow(g),'featureFollow'));
  const board=button(null,()=>view(g),'versus');
  const sit=situation(event);
  for(const side of ['away','home']){
   const group=el('span',null,'club');
   const t=team(g[side]);
   group.append(teamMark(g,side),el('b',t.nickname||short(g,side)),el('small',t.city));
   if(g.state==='in'&&sit?.possession!=null&&String(sit.possession)===String(g[side+'Team']?.id))group.classList.add('hasBall');
   if(side==='home'){
    const middle=el('span',null,'middle');
    if(g.state==='pre')middle.append(el('span','VS'));
    else middle.append(el('b',g.awayScore??'–'),el('span','–'),el('b',g.homeScore??'–'));
    board.append(middle);
   }
   board.append(group);
  }
  const actions=el('div',null,'featureActions');
  actions.append(button('Listen',()=>listen(g),'cta','radio'),button('Game center',()=>view(g)));
  wrap.append(top,board);
  if(g.state==='in'&&sit?.downDistanceText)wrap.append(el('div',sit.downDistanceText,'spot'));
  wrap.append(actions);return wrap;
 }
 function playList(key,slate,byId){
  const list=el('div',null,'dashList'),all=[];
  for(const g of slate){
   const detail=live(),last=situation(byId.get(g.id))?.lastPlay;
   const plays=[...(detail.histories?.get(g.id)||[])].reverse();
   if(last?.text&&!plays.some(p=>p.raw?.id===last.id))plays.unshift({text:last.text,raw:last});
   for(const [rank,p] of plays.entries()){
    const raw=p.raw||{},scoring=raw.scoringPlay||Number(raw.scoreValue)>0||p.kind==='touchdown';
    if(/no play|nullified|overturned|reversed/i.test(raw.text||'')&&key!=='plays')continue;
    const big=scoring||p.important||raw.isTurnover||Number(raw.statYardage)>=20||/intercepted|touchdown|fumble|for (?:[2-9]\d|1\d\d) yards/i.test(raw.text||'');
    if(key==='scoring'&&!scoring||key==='highlights'&&!big)continue;
    all.push({rank,g,p,at:Date.parse(raw.wallclock)||0});
   }
  }
  all.sort((a,b)=>a.at&&b.at?b.at-a.at:a.rank-b.rank);
  for(const {g,p} of all.slice(0,expanded.has(key)?50:5)){
   const when=[p.period?'Q'+p.period:'',p.clock].filter(Boolean).join(' ');
   const item=row([short(g,'away')+' at '+short(g,'home'),p.label,when].filter(Boolean).join(' · '),p.text,()=>view(g,null,'play'));
   item.dataset.kind=p.kind||'';list.append(item);
  }
  if(!all.length)list.append(row('No matching plays yet','Follow games to include their recent history.',()=>filter('all'),'ball'));
  if(all.length>5)list.append(expandButton(key));
  return list;
 }
 function expandButton(key){return button(expanded.has(key)?'Show fewer':'Show more',()=>{
  if(expanded.has(key))expanded.delete(key);else expanded.add(key);
  blocks.get(key).paintKey=null;render();
 },'quiet wide');}
 function render(){
  if($('homePage').hidden)return;
  const mode=read('focus','home'),slate=games(),ids=rotation(),fav=read('favorites',[]);
  const byId=new Map(events().map(e=>[String(e.id),e])),data=live();
  const keys=segmentModes[mode]||read('layout',defaults).filter(k=>Object.hasOwn(sections,k));
  layout(keys,mode);
  $('homeTitle').textContent=({sunday:'Sunday dashboard',redzone:'Red zone',highlights:'Big plays'})[mode]||'Game day';
  $('weekName').textContent=[leagueName,week()?'Week '+week():'',slate.filter(g=>g.state==='in').length+' live'].filter(Boolean).join('  /  ');
  const favorite=g=>fav.includes(g.away)||fav.includes(g.home);
  const priority=g=>(g.state==='in'?8:g.state==='pre'?1:0)+(favorite(g)?4:0)+(ids.includes(g.id)?2:0);
  const ordered=slate.slice().sort((a,b)=>priority(b)-priority(a));
  const g=currentGame()||ordered[0],event=byId.get(g?.id);
  const panel=readPlayerDashboard();
  for(const [key,body] of blocks){
   if(body.hidden)continue;
   const paint=(value,fn)=>{
    const mark=JSON.stringify(value);if(mark===body.paintKey)return;
    body.paintKey=mark;
    const focused=body.contains(document.activeElement)?[...body.querySelectorAll('button')].indexOf(document.activeElement):-1;
    body.replaceChildren(fn());
    if(focused>=0)body.querySelectorAll('button')[focused]?.focus({preventScroll:true});
   };
   if(!g){paint($('scheduleStatus').textContent,()=>key==='featured'||key===keys[0]?row('Schedule',$('scheduleStatus').textContent,()=>go('games'),'refresh'):empty('Waiting for games.'));continue;}
   if(key==='featured')paint([g,ids,situation(event)?.downDistanceText,situation(event)?.possession],()=>hero(g,event));
   else if(key==='radio')paint([currentGame(),$('nowStation').textContent,$('radioState').textContent],()=>row(currentGame()?score(currentGame()):'Choose a broadcast',$('radioState').textContent+' · '+$('nowStation').textContent,()=>go('listen'),'radio'));
   else if(['scores','redzone','upcoming','final','favorites'].includes(key)){
    const subset=ordered.filter(game=>key==='redzone'?inRedZone(byId.get(game.id)):key==='favorites'?favorite(game):key==='upcoming'?game.state==='pre':key==='final'?game.state==='post':game.state==='in');
    const detailed=!!segmentModes[mode];
    const selected=subset.slice(0,expanded.has(key)||detailed?undefined:5);
    if(detailed&&selected.length){
     body.className='dashBody grid';
     const map=new Map([...body.children].map(n=>[n.dataset.gameId,n]));
     selected.forEach((game,i)=>{
      const item=map.get(game.id)||card(game);item.paint(game,byId.get(game.id),ids,fav);
      if(body.children[i]!==item)body.insertBefore(item,body.children[i]||null);map.delete(game.id);
     });
     for(const old of map.values())old.remove();
     body.paintKey=null;continue;
    }
    body.className='dashBody';
    paint([subset,ids],()=>{
     const list=el('div',null,'dashList');
     for(const game of selected){
      const line=button(null,()=>view(game),'scoreLine');
      line.append(teamMark(game,'away'),el('b',score(game)),teamMark(game,'home'),el('small',clock(game)),icon('arrow'));list.append(line);
     }
     if(!subset.length)list.append(empty(key==='redzone'?'No teams inside the 20 right now.':key==='favorites'?'Choose your teams in Settings to see their games.':key==='scores'?'No live games. Browse the schedule for kickoff times.':'No games to show.'));
     if(subset.length>selected.length||expanded.has(key))list.append(expandButton(key));
     return list;
    });
   }else if(['players','leaders','fantasy'].includes(key)){
    const rows=key==='leaders'?panel.leaders:panel.selected;
    paint([rows,panel.total,panel.mode],()=>{
     const list=el('div',null,'dashList');
     if(key==='fantasy')list.append(row(panel.total==null?'No total yet':panel.total.toFixed(2)+' pts',panel.mode.toUpperCase()+' · Estimated',()=>go('players','fantasy'),'trophy'));
     for(const p of rows.slice(0,6))list.append(row(p.name,[p.team,p.position,key==='leaders'?p.category+' · '+p.yards+' yd':p.points!=null?p.points.toFixed(2)+' pts':'Waiting for stats',p.stale?'Delayed':''].filter(Boolean).join(' · '),()=>go('players',key==='leaders'?'players':'selected')));
     if(!rows.length)list.append(row('Pick players','Follow a game to track its players.',()=>go('players'),'star'));
     return list;
    });
   }else if(['field','drive','stats'].includes(key)){
    const summary=data.summaries?.get(g.id)?.data,drive=summary?.drives?.current;
    const entry=data.histories?.get(g.id)?.at(-1);
    paint([g.id,situation(event),entry?.text,drive?.description,summary?.boxscore?.teams],()=>{
     const wrapper=el('div',null,'dashList');wrapper.append(row(score(g),key==='drive'?drive?.description||situation(event)?.downDistanceText||'View drive history':clock(g),()=>view(g,null,({drive:'drives',stats:'stats'})[key])));
     if(key==='field'&&event){const field=button(null,()=>view(g),'inlineField');field.setAttribute('aria-label','Expand field');field.append(drawField(fieldModel(event,entry)));wrapper.append(field);}
     if(key==='stats')wrapper.append(gameStats(summary,g));
     return wrapper;
    });
   }else paint(ordered.map(game=>[game.id,situation(byId.get(game.id))?.lastPlay?.text,data.histories?.get(game.id)?.map(p=>p.text)]),()=>playList(key,ordered,byId));
  }
 }
 return render;
}
