import {college,storagePrefix} from './league.mjs';
import {team,TEAMS} from './core.mjs';
import {$,button,close,el,emit,row,select,sheet} from './dial-ui.mjs';

export const sections={
 featured:'Featured game',scores:'Live scoreboard',favorites:'My teams',plays:'Latest plays',
 players:'My players',highlights:'Big plays',radio:'Current broadcast',field:'Football field',
 fantasy:'Fantasy points',scoring:'Scoring plays',redzone:'Red zone',leaders:'Stat leaders',
 upcoming:'Upcoming games',stats:'Game statistics',drive:'Current drive',final:'Final scores'
};
export const defaults=['featured','scores','plays','players','highlights'];
export const modes={
 radio:['Radio only','Large controls and a simple scoreboard','radio'],
 single:['Single game','Field, recent plays and stats','ball'],
 sunday:['Sunday dashboard','Compare live scores and game situations','grid'],
 redzone:['Red zone','Live scoring opportunities','flag'],
 selected:['My players','Just the players you picked','star'],
 fantasy:['Fantasy','Points, matchups and leaders','trophy'],
 highlights:['Big plays','Breakaways, touchdowns and turnovers','bolt'],
 stats:['Statistics','Team totals and player performance','chart'],
 custom:['Custom','Choose and arrange your home sections','sliders']
};
const keys=['rotation','livePlayByPlay','spokenUpdates','autoRotation','stats-display','fantasy','fantasy-custom','player-groups','transcript','favorites','display','layout','collapsed','focus','volume','preferences','view','fieldSize','gameFilter','followFavorites','voice','audioChoice'];
const key=name=>name==='voice'?'nfl-dial:voice':storagePrefix+':'+name;
export function snapshot(storage){
 return Object.fromEntries(keys.map(k=>[k,storage.getItem(key(k))]));
}
export function restore(storage,state){
 for(const k of keys){
  if(!Object.hasOwn(state,k))continue;
  if(state[k]===null)storage.removeItem(key(k));
  else if(typeof state[k]==='string')storage.setItem(key(k),state[k]);
 }
}
export function move(items,from,to){
 if(from<0||from>=items.length||to<0||to>=items.length)return items;
 const result=items.slice();result.splice(to,0,result.splice(from,1)[0]);return result;
}
export function installPreferences({read,save,games,go,focus,refresh,restoreApp,followFavorites,drive}){
 const hint=text=>el('p',text,'settingHint');
 const action=(label,fn)=>button(label,fn,'cta wide');
 const announce=section=>emit('announcer',{section});
 const settings=[
  ['Display','Theme, text size and motion',display,'sliders'],
  ['My teams','Favorites and preferred broadcasts',()=>teams(false),'star'],
  ['Radio','Stations, volume and automatic switching',()=>go('listen'),'radio'],
  ['Announcer','Voice, style, speed and volume',()=>announce('voice'),'mic'],
  ['Alerts','Choose events and frequency by game',()=>announce('filters'),'bolt'],
  ['Players','Manage watchlists and player groups',()=>go('players'),'star'],
  ['Fantasy','Scoring rules and matchups',()=>go('players','settings'),'trophy'],
  ['Focus profiles','Save or restore your setup',profiles,'focus'],
  ['Advanced','League, data and connection status',advanced,'settings']
 ];
 $('settingsList').append(...settings.map(args=>row(...args)));
 function apply(){
  const d=read('display',{});
  const html=document.documentElement;
  html.dataset.theme=d.theme==='system'?(matchMedia('(prefers-color-scheme: light)').matches?'light':'dark'):d.theme||'dark';
  html.dataset.size=d.size||'normal';html.dataset.motion=d.motion||'system';
  document.querySelector('meta[name="theme-color"]').content=html.dataset.theme==='light'?'#eef3f8':'#08111e';
 }
 apply();matchMedia('(prefers-color-scheme: light)').addEventListener('change',apply);
 function display(){
  const d=read('display',{});
  const field=(title,k,opts)=>select(title,opts,d[k]||Object.keys(opts)[0],value=>{d[k]=value;save('display',d);apply();});
  sheet('Display',field('Appearance','theme',{dark:'Midnight',light:'Daylight',system:'Match device'}),
   field('Text size','size',{normal:'Default',large:'Large',larger:'Larger'}),
   field('Animations','motion',{system:'Match device',reduced:'Reduced'}),
   row('Home layout','Show, hide and reorder sections',customize,'grid'));
 }
 function advanced(){
  sheet('Advanced',row('Football league',college?'College football':'NFL',leagues,'ball'),
   hint($('scheduleStatus').textContent),hint($('liveDataStatus').textContent),
   hint('Radio · '+$('radioState').textContent+' · '+$('nowStation').textContent),hint($('speechIndicator').textContent),
   button('Refresh schedule',()=>{close();$('refresh').click();go('games');},'wide','refresh'),
   row('How playback works','Station streams and availability',()=>{close();$('listening').click();},'radio'));
 }
 function leagues(){
  const links=el('nav',null,'leagueTabs');
  for(const [key,name] of [['nfl','NFL'],['college','College football']]){
   const link=el('a',name);link.href='?league='+key;
   if((key==='college')===college)link.setAttribute('aria-current','page');
   links.append(link);
  }
  sheet('Football league',links,hint('Switching leagues stops playback. Each league keeps its own games and dashboard.'));
 }
 function focusMenu(){
  const menu=sheet('Choose your focus');
  menu.append(row('My home','Return to your dashboard',()=>{close();focus('home');},'home'));
  for(const [id,[name,desc,symbol]] of Object.entries(modes)){
   const b=row(name,desc,()=>{close();if(id==='custom')customize();else focus(id);},symbol);
   b.setAttribute('aria-pressed',String(id===read('focus','home')));menu.append(b);
  }
  menu.append(row('Driving mode','Large controls and voice commands',()=>{close();drive();},'car'),
   row('Save or manage profiles','Keep a favorite setup for later',profiles,'focus'));
  for(const p of read('profiles',[]))menu.append(row(p.name,'Load saved profile',()=>loadProfile(p),'star'));
 }
 function loadProfile(p){
  restore(localStorage,p.state);close();apply();restoreApp();focus(read('focus','home'));
 }
 function profiles(){
  const list=read('profiles',[]);
  const name=el('input');name.maxLength=40;name.placeholder='Sunday afternoon';name.setAttribute('aria-label','Profile name');
  const status=hint('Includes your current focus, layout, games, players, radio preferences and alerts. Save again to update a profile.');
  const saveList=()=>{
   save('profiles',list);
   if(JSON.stringify(read('profiles',[]))!==JSON.stringify(list)){status.textContent='Could not save on this device. Check browser storage.';return;}
   profiles();
  };
  const body=sheet('Focus profiles',status,name,action('Save current setup',()=>{
   const title=name.value.trim();
   if(!title||list.some(p=>p.name===title)){status.textContent='Enter a new name or update an existing profile below.';name.focus();return;}
   list.push({name:title,state:snapshot(localStorage)});saveList();
  }));
  list.forEach((p,i)=>{
   const item=el('div',null,'profileRow');
   const confirm=(title,fn)=>button(title,e=>{
    if(e.currentTarget.dataset.confirm)fn();
    else {e.currentTarget.dataset.confirm='1';e.currentTarget.textContent='Confirm '+title.toLowerCase();}
   });
   item.append(button(p.name,()=>loadProfile(p),'profileName'),confirm('Update',()=>{p.state=snapshot(localStorage);saveList();}),confirm('Delete',()=>{list.splice(i,1);saveList();}));
   body.append(item);
  });
 }
 function customize(){
  let shown=read('layout',defaults),order=[...new Set([...shown,...Object.keys(sections)])].filter(k=>Object.hasOwn(sections,k));
  const list=el('div'),note=hint('Drag a row or use the arrows to change its position. Changes save automatically.');
  let dragging=-1;
  function store(){
   shown=order.filter(k=>shown.includes(k));
   save('layout',shown);save('focus','home');refresh();
  }
  function reorder(i,j){order=move(order,i,j);store();paint();list.children[j]?.querySelector('input').focus({preventScroll:true});}
  function paint(){
   list.replaceChildren();
   order.forEach((key,i)=>{
    const line=el('div',null,'reorder'),label=el('label'),check=el('input');
    check.type='checkbox';check.checked=shown.includes(key);
    check.onchange=()=>{
     if(check.checked)shown.push(key);
     else if(shown.length>1)shown=shown.filter(x=>x!==key);
     else {check.checked=true;note.textContent='Keep at least one section visible.';}
     store();
    };
    label.append(check,sections[key]);line.draggable=true;
    line.ondragstart=event=>{dragging=i;event.dataTransfer.setData('text/plain',key);};
    line.ondragend=()=>{dragging=-1;};line.ondragover=e=>e.preventDefault();
    line.ondrop=e=>{e.preventDefault();reorder(dragging,i);dragging=-1;};
    const handle=el('span','⠿','handle');
    handle.onpointerdown=e=>{if(e.pointerType==='mouse')return;handle.setPointerCapture(e.pointerId);dragging=i;};
    handle.onpointermove=e=>{
     if(!handle.hasPointerCapture(e.pointerId))return;
     const target=document.elementFromPoint(e.clientX,e.clientY)?.closest('.reorder');
     for(const child of list.children)child.classList.toggle('dropTarget',child===target);
    };
    handle.onpointerup=e=>{
     if(!handle.hasPointerCapture(e.pointerId))return;
     const target=document.elementFromPoint(e.clientX,e.clientY)?.closest('.reorder');
     reorder(i,[...list.children].indexOf(target));dragging=-1;
    };
    line.append(handle,label);
    for(const [delta,symbol] of [[-1,'up'],[1,'down']]){
     const b=button('',()=>reorder(i,i+delta),'',symbol);b.disabled=!order[i+delta];b.setAttribute('aria-label','Move '+sections[key]+' '+symbol);line.append(b);
    }
    list.append(line);
   });
  }
  paint();sheet('Customize home',note,list,action('Done',()=>{close();focus('home');}),button('Restore default layout',()=>{save('layout',defaults);save('collapsed',[]);customize();refresh();},'wide'));
 }
 function teams(wizard){
  const options=college?[...new Set(games().flatMap(g=>[g.home,g.away]))].map(team).filter(Boolean).sort((a,b)=>a.name.localeCompare(b.name)):TEAMS;
  const picks=new Set(read('favorites',[])),list=el('div',null,'teamPicker'),input=el('input');
  input.type='search';input.placeholder='Search teams';input.setAttribute('aria-label','Search teams');
  const addTeam=t=>{
   const b=button(t.name,()=>{
    if(picks.has(t.id))picks.delete(t.id);else picks.add(t.id);
    b.setAttribute('aria-pressed',String(picks.has(t.id)));
   });b.setAttribute('aria-pressed',String(picks.has(t.id)));list.append(b);
  };
  input.oninput=()=>{list.replaceChildren();options.filter(t=>[t.name,t.abbreviation||t.id].join(' ').toLowerCase().includes(input.value.toLowerCase())).forEach(addTeam);};
  input.oninput();
  const toggle=el('label',null,'checkLine'),check=el('input');check.type='checkbox';check.checked=read('followFavorites',true);toggle.append(check,'Follow my teams each new week');
  const finish=()=>{
   const commit=()=>{save('favorites',[...picks]);save('followFavorites',check.checked);if(check.checked)followFavorites();refresh();};
   if(!wizard){commit();close();return;}
   step(2,'What brings you here?',{radio:'Listen to football',single:'Follow a game',fantasy:'Fantasy football',selected:'Follow players',home:'Everything'},goal=>{
    step(3,'What would you like to hear?',{radio:'Live radio',voice:'Personalized announcer',both:'Radio and announcer',silent:'No audio'},audio=>{
     step(4,'How often should we update you?',{minimal:'Minimal',occasional:'Occasional',balanced:'Balanced',frequent:'Frequent',everything:'Everything'},preset=>{
      commit();skip();close();
      save('audioChoice',audio);
      emit('announcer',{enabled:['voice','both'].includes(audio),preset});
      if(['silent','voice'].includes(audio)&&$('radioPower').dataset.on==='true')$('radioPower').click();
      focus(goal);
     });
    });
   });
  };
  sheet(wizard?'1 of 4 · Pick your teams':'My teams',hint('Your teams appear first and get broadcast priority. Choose specific stations under Listen.'),input,list,toggle,
   action(wizard?'Continue':'Save teams',finish),...(wizard?[skipButton()]:[]));
  if(!options.length)list.append(hint('Waiting for the schedule. You can choose teams later in Settings.'));
 }
 function skip(){save('onboarded',true);$('welcome').hidden=true;}
 const skipButton=()=>button('Skip setup',()=>{skip();close();},'wide');
 function step(num,title,choices,next){
  sheet(num+' of 4 · Quick setup',el('h3',title),...Object.entries(choices).map(([id,text])=>row(text,'',()=>next(id))),skipButton());
 }
 $('leagueHeading').onclick=leagues;$('focusButton').onclick=focusMenu;
 $('customize').onclick=customize;$('closeSheet').onclick=close;
 $('welcome').hidden=read('onboarded',false)||read('rotation',[]).length>0;
 $('setupStart').onclick=$('setupAgain').onclick=()=>teams(true);
 $('skipSetup').onclick=skip;
}
