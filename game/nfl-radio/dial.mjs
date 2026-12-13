import {createSpectrum} from './spectrum.mjs';
import {$,el,emit,icon,on} from './dial-ui.mjs';
import {installGames,editRotation} from './games.mjs';
import {installPreferences} from './preferences.mjs';
import {dashboard,score,teamMark,tint,gameStats} from './dashboard.mjs';

export function installDial(api){
 const {read,save,games,rotation,setRotation,listen,currentGame,radio,drive,roleLabel,events}=api;
 for(const item of document.querySelectorAll('[data-icon]'))item.prepend(icon(item.dataset.icon));
 const spectrum=createSpectrum();
 let data={},page='',archived=null,renderFrame=0,artKey='',statsKey='';
 const nav=document.querySelectorAll('[data-go]'),positions=new Map();
 const browser=installGames({...api,view});
 const filter=name=>{browser.filter(name);go('games');};
 const follow=g=>setRotation(editRotation(rotation(),games(),'toggle',[],g.id));
 const home=dashboard({...api,view,go,filter,follow,live:()=>data,card:browser.card});
 const teamStats=el('details',null,'block');teamStats.append(el('summary','Team statistics'),el('div'));$('statsPanel').prepend(teamStats);
 function viewed(){return games().find(g=>g.id===data.viewedGame)||(archived?.id===data.viewedGame?archived:null);}
 function preferred(){
  const fav=read('favorites',[]);
  return currentGame()||games().find(g=>rotation().includes(g.id))||games().find(g=>fav.includes(g.home)||fav.includes(g.away))||games()[0];
 }
 function go(next,scope='players'){
  const previous=page;
  if(page)positions.set(page,window.scrollY);
  page=next;
  if(next!=='listen')document.body.classList.remove('radioOnly');
  for(const section of document.querySelectorAll('[data-page]'))section.hidden=section.dataset.page!==next;
  for(const b of nav){
   if(b.dataset.go===(next==='center'?'games':next))b.setAttribute('aria-current','page');
   else b.removeAttribute('aria-current');
  }
  if(next==='players'||next==='center'){
   const mount=$(next==='players'?'playerMount':'statsPanel');
   if($('gamePlayerStats').parentElement!==mount)mount.append($('gamePlayerStats'));
   emit('players-view',{view:next==='players'?scope:'game'});
   for(const button of document.querySelectorAll('[data-players]'))button.setAttribute('aria-pressed',String(button.dataset.players===(scope==='settings'?'fantasy':scope)));
  }
  if(next!=='center'&&archived){archived=null;emit('view',{gameId:currentGame()?.id||''});}
  if(next==='home'){
   if(previous==='center'&&currentGame()&&data.viewedGame!==currentGame().id)emit('view',{gameId:currentGame().id});
   home();
  }
  if(next==='games')browser.render();
  if(next==='center')paintCenter();
  paintRadio();
  window.scrollTo(0,previous===next||next==='center'?0:positions.get(next)||0);
 }
 function view(g,raw,tab='center'){
  if(!g)return filter('all');
  archived=raw?g:null;
  emit('view',{gameId:g.id,event:raw});
  go('center');emit('field-view',{view:tab});
  if(tab==='play')emit('show-plays');
 }
 function focus(key){
  save('focus',key);positions.clear();
  if(key==='radio'){go('listen');document.body.classList.add('radioOnly');}
  else if(key==='single'||key==='stats')view(viewed()||preferred(),null,key==='stats'?'stats':'center');
  else if(key==='selected'||key==='fantasy')go('players',key);
  else go('home');
 }
 function paintCenter(){
  const g=viewed();
  $('centerFollow').hidden=$('centerListen').hidden=!g||g===archived;
  if(!g)return;
  const followed=rotation().includes(g.id);
  $('centerFollow').textContent=followed?'Following':'Follow';$('centerFollow').setAttribute('aria-pressed',String(followed));
  tint($('activeGame'),g);
  const summary=data.summaries?.get(g.id)?.data;
  const key=JSON.stringify([g.id,summary?.boxscore?.teams]);
  if(statsKey!==key){statsKey=key;teamStats.lastElementChild.replaceChildren(gameStats(summary,g));}
  const event=events().find(e=>String(e.id)===g.id);
  for(const side of ['away','home']){
   const row=$('gameScore').querySelector('.'+side+' .teamIdentity');
   const timeouts=event?.competitions?.[0]?.situation?.[side+'Timeouts'];
   if(row&&!row.querySelector('.timeouts')&&g.state==='in'&&Number.isInteger(timeouts))row.append(el('small',timeouts+' timeouts','timeouts'));
  }
 }
 function paintRadio(){
  const {phase,radioEnabled,requestedTeam,canPause,activeFeed,audio}=radio();
  const g=currentGame(),sample=g||preferred(),isPlaying=phase==='playing';
  $('mini').hidden=page==='listen'||!radioEnabled||!g;
  document.body.classList.toggle('withMini',!$('mini').hidden);
  $('player').classList.toggle('onAir',isPlaying);
  const transport=canPause?'pause':'play';
  for(const id of ['pause','miniPause']){
   const b=$(id);
   if(!b.querySelector('svg')||b.dataset.symbol!==transport){b.dataset.symbol=transport;b.replaceChildren(icon(transport));}
   b.setAttribute('aria-label',canPause?'Pause broadcast':'Play broadcast');
  }
  for(const b of $('broadcastRoles').children){
   b.disabled=!sample;
   const label=roleLabel(b.dataset.role,sample);if(b.textContent!==label)b.textContent=label;
  }
  $('stations').disabled=!sample;
  if(!sample)return;
  const side=sample.home===requestedTeam?'home':'away';
  const key=sample.id+side;
  if(key!==artKey){
   artKey=key;tint($('player'),sample);tint($('mini'),sample);
   const wave=el('div',null,'signal');
   for(let i=0;i<37;i++){
    const bar=el('i');bar.style.height=(10+Math.abs(Math.cos(i*5)*Math.sin(i*.21))*85)+'%';
    bar.style.animationDelay=(-i*.095)+'s';wave.append(bar);
   }
   $('radioArt').replaceChildren(teamMark(sample,'away'),wave,teamMark(sample,'home'));
   $('miniTeam').replaceChildren(teamMark(sample,side));
  }
  spectrum(page==='listen'&&isPlaying?audio:null,$('radioArt').querySelector('.signal'));
  const text=score(sample);
  if($('miniScore').textContent!==text)$('miniScore').textContent=text;
  $('miniStation').textContent=isPlaying?activeFeed?.name||'Live radio':$('radioState').textContent;
  const gameTitle=text+'  ·  '+sample.status;
  if($('nowGame').textContent!==gameTitle)$('nowGame').textContent=gameTitle;
 }
 function render(){
  if(renderFrame)return;
  renderFrame=requestAnimationFrame(()=>{
   renderFrame=0;
   if(page==='home')home();
   if(page==='games')browser.render();
   if(page==='center')paintCenter();
   paintRadio();
  });
 }
 on('live',detail=>{
  data=detail;
  if(detail.events.length&&detail.events!==events())api.syncBoard(detail);
  if(detail.stale){$('offline').hidden=false;$('offline').textContent='Live updates interrupted. Showing the last scores while we reconnect.';}
  else if(detail.events.length)$('offline').hidden=true;
  render();
 });
 on('player-dashboard',render);
 let awaitingGame=false;
 function followDisplayed(){
  if(rotation().length){awaitingGame=false;return;}
  const game=(page==='center'?viewed():preferred())||viewed();
  awaitingGame=!game;
  if(game&&game!==archived)follow(game);
 }
 on('ensure-speech-game',followDisplayed);
 on('scoreboard',()=>{if(awaitingGame)queueMicrotask(followDisplayed);});
 on('follow-for-speech',({gameId})=>{
  const game=games().find(g=>g.id===gameId);
  if(game&&!rotation().includes(gameId))follow(game);
 });
 on('voice-state',({enabled,muted})=>{if(!enabled)awaitingGame=false;$('playByPlayButton').dataset.on=String(enabled&&!muted);});
 document.addEventListener('visibilitychange',paintRadio);
 on('field-changed',({view})=>{
  if(page==='center'&&view==='stats')emit('players-view',{view:'game'});
 });
 let swipe;
 $('gameCenter').addEventListener('touchstart',e=>{
  swipe=e.touches.length===1&&!e.target.closest('input,select,button,table,[contenteditable]')?e.touches[0]:null;
 },{passive:true});
 $('gameCenter').addEventListener('touchend',e=>{
  if(!swipe)return;
  const t=e.changedTouches[0],dx=t.clientX-swipe.clientX,dy=t.clientY-swipe.clientY;swipe=null;
  if(Math.abs(dx)<70||Math.abs(dx)<Math.abs(dy)*2)return;
  const tabs=[...document.querySelectorAll('button[data-view]')];
  tabs[tabs.findIndex(b=>b.getAttribute('aria-selected')==='true')-Math.sign(dx)]?.click();
 },{passive:true});
 window.addEventListener('scroll',()=>{if(page==='center')$('activeGame').classList.toggle('compact',scrollY>165);},{passive:true});
 for(const b of nav)b.onclick=()=>{
  if(b.dataset.go==='home')save('focus','home');
  go(b.dataset.go);
 };
 for(const b of document.querySelectorAll('[data-players]'))b.onclick=()=>go('players',b.dataset.players);
 $('backToGames').onclick=()=>go('games');
 $('centerFollow').onclick=()=>{const g=viewed();if(g){follow(g);emit('view',{gameId:g.id});}};
 $('centerListen').onclick=()=>listen(viewed());
 $('edit').onclick=()=>browser.openManager();
 $('myGames').onclick=()=>browser.openManager();
 $('pickGame').onclick=()=>filter('all');
 $('drive').onclick=drive;
 $('expandRadio').onclick=()=>go('listen');
 $('miniPause').onclick=api.toggle;
 $('miniNext').onclick=()=>$('next').click();
 $('volume').oninput=()=>{const value=Number($('volume').value);save('volume',value);api.setRadioVolume(value/100);};
 function volume(){$('volume').value=read('volume',100);api.setRadioVolume(Number($('volume').value)/100);}
 volume();on('profile',volume);
 function updates(both){
  const g=currentGame()||preferred();
  if(!g)return go('games');
  if(!rotation().includes(g.id))follow(g);
  if(both)listen(g);else if(radio().radioEnabled)$('radioPower').click();
  emit('announcer',{enabled:true});
 }
 $('voiceOnly').onclick=()=>updates(false);$('voiceBoth').onclick=()=>updates(true);
 installPreferences({...api,go,focus,refresh:render});
 go('home');
 const initial=read('focus','home');
 if(initial!=='home'){
  const open=()=>{window.removeEventListener('nfl-radio:scoreboard',open);if(page==='home'&&read('focus','home')===initial)queueMicrotask(()=>focus(initial));};
  window.addEventListener('nfl-radio:scoreboard',open);
 }
 return {go,paintRadio,render,preferred};
}
