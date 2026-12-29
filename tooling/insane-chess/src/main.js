import './style.css'
import './hud.css'
import { icon, pixels, heart, mountArt } from './art.js'
import { sound, wake, enableSound, silence } from './sound.js'
import { Conquest, ROUND_MS } from './conquest.js'
import { Classic } from './classic.js'
import { Atlas } from './minimap.js'
import { firebaseConfig } from './config.js'
import { Score } from './score.js'
import { insigniaSVG, squadName, bannerSVG } from './insignia.js'
import { attackName, attacks } from './attacks.js'
import { showSquads } from './roster.js'
import './extras.css'

const $=id=>document.getElementById(id)
const dialog=$('modal'), hud=$('hud')
const units={p:'Pawn',n:'Knight',b:'Bishop',r:'Rook',q:'Queen',k:'King'}
const modes={bot:'vs. AI',local:'Local 1v1',online:'Online 1v1'}
const choices={easy:'Easy',normal:'Normal',hard:'Hard'}
const boards=[[48,'Sunspire',12,9],[120,'Frostfang',40,16],[300,'Crownfields',100,25]]
const params=new URLSearchParams(location.search)
const opts={sound:true,effects:!matchMedia('(prefers-reduced-motion:reduce)').matches,lite:false}
try{Object.assign(opts,JSON.parse(localStorage.getItem('insaneChessPrefs1')||'{}'))}catch{}
let world,game,atlas,selected,moves=[],paused=false,mapSize=300,difficulty='normal',left=ROUND_MS,last=0,dialogBack='',page='',mode='',lastMessage,overTimer,focusIndex=0,plan=null,fxTimer,attack='p',attackType=4
let generation=0, connecting, busyUntil=0, score
const isConquest=()=>mode==='war'
const done=()=>isConquest()?game.winner!==null:game?.over
const tool=(id,svg,label,extra='')=>`<button class="tool" data-go="${id}" title="${label}" aria-label="${label}" ${extra}>${icon(svg)}</button>`
const row=(id,svg,title,desc,trail=icon('ChevronRight'),cls='')=>`<button class="row ${cls}" data-go="${id}">${icon(svg)}<span><b>${title}</b><small>${desc}</small></span>${trail}</button>`
const action=(id,label,svg='Play',cls='')=>`<button class="action ${cls}" data-go="${id}">${icon(svg)}${label}</button>`
const pick=(id,title,on,cls='')=>`<button class="choice ${cls} ${on?'picked':''}" aria-pressed="${on}" data-go="${id}">${title}</button>`
const tier=()=>`<h3>AI difficulty</h3><div class="choices">${Object.entries(choices).map(([v,name])=>pick('level-'+v,name,v===difficulty)).join('')}</div>`
const coord=(x,y)=>isConquest()?`${x+1}, ${game.size-y}`:'abcdefgh'[x]+(8-y)
const mapPic=i=>pixels(['.......o.......','.......orr.....','.......orr.....','...g.g.o.g.g...','...gygggggyg...','...ggggggggg...','...swwswswws...','...bwbswsbwb...','...swwswswws...','..yswwooowwsy..','.yysssoooossyy.','gygggggggggggyg','.bbgggyyyggbbb.','...bbbgwgbbb...','......bbb......'],[{g:'#ce773a',y:'#ffd15b',s:'#daab7b',w:'#ffebb9'},{g:'#5883c1',y:'#a4fafa',s:'#9bc9ec',w:'#eeffff'},{g:'#4bba75',y:'#c8fc69',s:'#be9768',w:'#ffda8e'}][i])
function toast(text,time=2050){
 clearTimeout(lastMessage);$('toast').textContent=text;$('toast').hidden=false
 lastMessage=setTimeout(()=>$('toast').hidden=true,time)
}
function utilities(){
 $('utilities').innerHTML=tool('audio',opts.sound?'Volume2':'VolumeX',opts.sound?'Mute sounds':'Enable sounds')+
  tool('settings','Settings','Settings')+(document.fullscreenEnabled?tool('fullscreen',document.fullscreenElement?'Minimize':'Maximize','Toggle fullscreen'):'')
}
function prefs(){
 enableSound(opts.sound);utilities()
 if(world){world.effects=opts.effects||mode==='gallery';world.lite=opts.lite}
 try{localStorage.setItem('insaneChessPrefs1',JSON.stringify(opts))}catch{}
}
function panel(name,title,svg,contents,back='',wide=false){
 page=name;dialogBack=back;dialog.className=wide?'wide':''
 dialog.innerHTML=`<div class="dhead">${icon(svg)}<h2>${title}</h2>${tool('back','X','Close')}</div>${contents}`
 if(!dialog.open)dialog.showModal()
 dialog.scrollTop=0
 dialog.querySelector('button')?.blur()
}
function dismiss(){page='';dialog.close();last=performance.now()}
function guide(){
 panel('guide','How to play','BookOpen',`<h3>Conquest</h3>
  <p>You lead <strong>White with blue flags</strong>. Black moves first. Teams alternate every five seconds. Take the enemy capital three times to win. After each hit, guards return and a shield blocks the next two enemy turns.</p>
  <h3>Command a squad</h3>
  <p>Click a piece, then a cyan move or red capture. Queue one order per squad, even during Black’s turn. White executes legal orders first. Bots move the other squads. Press <strong>Space</strong> to pause and plan.</p>
  <h3>Hold the crowns</h3>
  <p>Land on a crown to claim its forge. Hold it for four of your turns to produce a queen. Kings can fall. Pawns promote to queens. Conquest skips check, castling and en passant.</p>
  <h3>Classic 1v1</h3>
  <p>Play standard chess on an 8×8 board. Checkmate the king. Choose a bot, share a screen or invite a friend with a private room link.</p>
  <div class="tip">${icon('Move')} Drag to pan, scroll or pinch to zoom, and use Q / E to rotate. Click the map to travel.</div>
  ${game?'':action('gallery','Attack gallery','Flame')}`,game?'menu':'',true)
}
function settings(){
 const toggle=(key,ico,label,tip)=>row('flip-'+key,ico,label,tip,`<em>${opts[key]?'On':'Off'}</em>`,opts[key]?'':'off')
 panel('settings','Settings','Settings',toggle('sound','Volume2','Sound effects','Clicks, shots and explosions')+toggle('effects','Sparkles','Capture effects','Weapons, debris and shock waves')+toggle('lite','Cpu','Performance mode','Lower resolution and fewer particles')+action('back','Done','Check'),game?'menu':'')
}
function conquest(){
 panel('conquest','Conquest','Swords',`<p>Black moves first. You command White. Take the enemy capital three times and hold forges to recruit queens.</p>
 <h3>Choose a battlefield</h3>
 <div class="choices">${boards.map(([n,name,,r],i)=>pick('size-'+n,`${mapPic(i)}<b>${name}</b><small>${n} × ${n}</small><small>${r} regions</small>${n===mapSize?'<span class="check">'+icon('Check')+'</span>':''}`,n===mapSize,'map')).join('')}</div>
 ${tier()}
 <div class="tip">${icon('Flag')}${boards.find(([n])=>n===mapSize)[2]} squads per side · ${(boards.find(([n])=>n===mapSize)[2]*32).toLocaleString('en-US')} pieces · 5s turns</div>
 ${action('war','Start conquest','Swords')}`,'',true)
}
function classic(){
 panel('classic','Classic 1v1','Crown',`<p>Standard chess. One king to protect.</p>
 ${row('ai','Cpu','Play against AI','Practice offline at three skill levels')}
 ${row('local','Users','Local 1v1','Take turns on this device')}
 ${row('online','Globe','Online 1v1','Create a private room or join by code')}`)
}
function ai(){
 panel('ai','Play against AI','Cpu',`<p>Play White. Your opponent thinks locally on this device.</p>
 ${tier()}<div class="tip">${icon('Target')}${{easy:'A forgiving opponent for learning the board.',normal:'Watch for forks, checks and unprotected pieces.',hard:'A deeper search for tactics and forced mates.'}[difficulty]}</div>${action('bot','Play as white')}`,'classic')
}
function online(){
 panel('online','Online 1v1','Globe',`<p>Create a private match as White or enter a friend’s code to play Black. Use the same browser to rejoin.</p>
 ${action('host','Create room','Plus')}
 <h3>Join a room</h3><form id="join"><input id="code" required minlength="10" maxlength="10" autocomplete="off" autocapitalize="characters" aria-label="Room code" placeholder="Room code"><button class="action" type="submit">Join</button></form>
 <p id="problem" class="error" role="alert"></p>`,'classic')
 $('join').onsubmit=e=>{e.preventDefault();const code=$('code').value.trim();if(code)start('online',code)}
}
function menu(){
 if(!game)return
 const match=isConquest()
 panel('menu',match?'Battle menu':'Match menu','Menu',
 `<p>${match?mapSize+' × '+mapSize+' · '+game.squads+' squads per side · '+choices[difficulty]:modes[mode]+(mode==='bot'?' · '+choices[difficulty]:'')+(mode==='online'?' · Room '+game.roomCode:'')}</p>`+
 row('resume','Play','Return to board',match?'Continue planning the next turn':'Return to the match')+
 (match?row('roster','Flag','Squads','Find a banner and jump to its troops'):'')+
 row('results','Crown',done()?'Final standings':'Scoreboard','Team totals and individual rankings')+
 row('settings','Settings','Settings','Sound, capture effects and performance')+
 row('guide','BookOpen','How to play','Rules and camera controls')+
 (mode==='online'&&!game.over?row('resign','Flag',game.waiting?'Cancel invitation':'Resign',game.waiting?'Close the room':'End this game and concede the match'):'')+
 row('quit','Home','Main menu',mode==='online'?'Use the room code to reconnect':'Leave the current game'))
}
function finish(){
 const war=isConquest(), final=done(),book=war?score:Score.classic(game)
 const title=!final?'Scoreboard':war?(game.winner?'Defeat':'Victory'):game.winner==null?'Game over':(game.winner?'Black wins':'White wins')
 const {teams,mvp}=book.result(game.winner)
 const badge=r=>war?insigniaSVG(r.id,26,r.side):icon('Crown')
 const team=t=>`<section class="rankings t${t.side}"><h4>${t.label}<span>${t.score} pts</span></h4>
 <small>${t.captures} captures · ${war?t.hits+' hits':t.moves+' moves'}</small>
 ${war?`<small>${t.claims} forges · ${t.queens} queens</small>`:''}
 <div class="players">${t.list.map((r,i)=>`<div><em>${i+1}</em>${badge(r)}<span>${r.label}${war?` <small>#${r.id+1}</small>`:''}</span><b>${r.score}</b></div>`).join('')}</div></section>`
 panel('finish',title,'Crown',`<p>${war?`${game.round} turns · ${mapSize} × ${mapSize} · ${choices[difficulty]}${final?' · '+teams[game.winner].label+' took the capital':''}`:game.result||game.round+' moves'}</p>
 ${mvp?`<div class="mvp" role="status">${war?bannerSVG(mvp.id,84,mvp.side):icon('Crown')}<div><h3>${final?'Match MVP':'Current leader'}</h3><b>${book.sides[mvp.side]} · ${mvp.label}</b></div><strong>${mvp.score} pts</strong></div>`:''}
 <div class="teams">${teams.map(team).join('')}</div>
 <details><summary>How points work</summary><p>Captures earn 1 for a pawn, 3 for a knight or bishop, 5 for a rook and 9 for a queen. Promotion earns 5. ${war?'Earn 10 for a king, 5 for a forge, 3 per forged queen and 25 per capital hit. Three hits win the game.':'Checkmate earns 25. Pieces are listed by starting square.'}</p></details>`+
 (final?action(mode==='online'?'newOnline':'restart',mode==='online'?'New room':'Play again','RotateCcw')+
 '<button class="learn exit" data-go="quit">MAIN MENU</button>':action('resume','Return to board')), '',true)
}
function invite(){
 panel('invite','Invite a friend','Globe',`<p>Waiting for Black. Send your opponent this link or room code.</p><div class="code">${game.roomCode}</div>${action('copy','Copy invite link','Copy')}<p class="error" id="problem"></p>`)
}
async function share(){
 const url=new URL(location.href);url.search='';url.searchParams.set('room',game.roomCode)
 try{await navigator.clipboard.writeText(url.href);if(page==='invite')$('problem').textContent='Link copied!';else toast('Invite link copied')}
 catch{if(!dialog.open)invite();$('problem').textContent='Copy this link';const el=document.createElement('input');el.value=url.href;el.readOnly=true;dialog.append(el);el.select()}
}
function stop(){
 silence();busyUntil=0
 $('battle').classList.remove('theater')
 generation++;clearTimeout(overTimer);clearTimeout(fxTimer);clearTimeout(lastMessage)
 if(connecting)connecting.destroy()
 connecting=null;game?.destroy?.();game=null;atlas=null;mode='';selected=null;moves=[];plan=null
 if(world)world.paused=true
 $('battle').hidden=true;$('front').hidden=false;hud.innerHTML='';$('toast').hidden=true
 if(location.search)history.replaceState({},'',location.pathname)
 dismiss()
}
async function start(next,code){
 stop()
 const task=generation
 panel('loading',next==='online'?'Connecting':'Loading board',next==='online'?'Globe':'Crown','<p>Preparing your pieces…</p>')
 try{
  const {World}=await import('./world.js')
  if(task!==generation)return
  let fresh
  if(next==='war')fresh=new Conquest(mapSize,difficulty,Date.now())
  else if(next==='gallery')fresh=showcaseBoard()
  else{
   fresh=new Classic({mode:next,difficulty,onChange:events=>{if(game===fresh)changed(events)},onError:e=>toast(e.message,4000)})
   if(next==='online'){
    connecting=fresh
    await fresh.connect(firebaseConfig,code)
    if(task!==generation){fresh.destroy();return}
    connecting=null
    history.replaceState({},'',location.pathname+'?room='+fresh.roomCode)
   }
  }
  if(task!==generation)return
  $('front').hidden=true;$('battle').hidden=false
  $('battle').classList.toggle('theater',next==='gallery')
  game=fresh;mode=next;focusIndex=0;paused=false;left=ROUND_MS
  score=isConquest()?new Score(game):null
  world??=new World($('stage'),{onClick:clickBoard,onView:viewChanged})
  world.insets={top:innerHeight<540?48:72,bottom:innerHeight<540?48:72}
  world.paused=false;prefs()
  world.setGame(game,mode==='online'&&game.mySide===1)
  dismiss()
  if(mode==='gallery'){gallery();return}
  drawHUD()
  if(isConquest())atlas=new Atlas($('map'),game,(x,y)=>world.focus(x,y))
  viewChanged(world.view());updateInfo()
  if(game.waiting)invite()
  if(done())finish()
  last=performance.now()
 }catch(err){
  if(task!==generation)return
  console.error(err);stop()
  if(next==='online'){online();$('problem').textContent=err.message}
  else panel('error','Couldn’t load board','Cpu','<p>Check that your browser supports WebGL 2 and hardware acceleration, then try again.</p>')
 }
}

function drawHUD(){
 const war=isConquest()
 const team=(side)=>`<button class="plate team t${side}" data-go="base-${side}" title="Visit ${side?'enemy':'your'} capital">${icon('Castle')}<div><b>${side?'BLACK':'WHITE'}</b><span id="hearts${side}"></span></div><div class="stats" id="stats${side}"></div></button>`
 hud.className=war?'war':'duel'
 hud.innerHTML=`<div class="topbar">${tool('menu','Menu','Game menu')}

 ${war?`<div class="score">${team(0)}<div class="clock plate"><b id="wave" aria-live="polite"></b><span id="sec"></span><i id="bar"></i></div>${team(1)}</div>`:
 `<div class="score classicTitle plate"><div id="turn"></div><span id="opponent"></span></div>`}
 ${war?tool('pause','Pause','Pause to plan','id="halt"'):tool('history','List','Move history')}
 </div>
 ${war?`<aside class="plate radar" id="radar"><button class="region" data-go="mapToggle">${icon('Map')}<b id="region"></b>${icon('Minus')}</button><canvas id="map" aria-label="Navigate the battlefield"></canvas><button class="region small" data-go="site">${icon('Crown')}<span id="forge"></span>${icon('ChevronRight')}</button></aside>`:''}
 <div class="camera">${(war?tool('roster','Flag','Find a squad'):'')+tool('in','Plus','Zoom in')+tool('out','Minus','Zoom out')+tool('center','Crosshair','Reset view')+tool('rotate','RotateCw','Rotate camera (E)')}</div>
 <div id="info" class="plate"></div>`
}
function viewChanged(v){
 if(mode==='war'&&$('region')){
  atlas?.draw(v)
  const newName=game.regionAt(Math.round(v.x),Math.round(v.y))?.name||'Frontier'
  if($('region').textContent!==newName)$('region').textContent=newName
 }
}
function mark(){
 world.select(selected,moves,game.orders)
 updateInfo()
}
function clear(){selected=null;moves=[];plan=null;mark()}
function updateInfo(){
 if(!game||!$('info'))return
 const war=isConquest(),c=game
 let text='',label='',extra=''
 if(war){
  for(const cap of c.capitals){
   const s=cap.side
   $('hearts'+s).innerHTML=[0,1,2].map(i=>heart(i>=3-cap.hits)).join('')
   $('hearts'+s).setAttribute('aria-label',(3-cap.hits)+' hearts remaining')
   $('stats'+s).innerHTML=`<b>${c.counts[s]}</b>${cap.shield?'Shield '+cap.shield:'Pieces'}`
  }
  hud.dataset.turn=c.turn; $('wave').textContent=done()?'FINAL':(c.turn?'BLACK':'WHITE')+' TURN'
  $('forge').textContent=`Forges ${c.sites.filter(s=>s.owner===0).length}/${c.sites.length}`
  $('halt').innerHTML=icon(paused?'Play':'Pause')
  $('halt').classList.toggle('active',paused)
  $('halt').title=paused?'Resume turns':'Pause to plan'
  $('halt').setAttribute('aria-label',$('halt').title)
  text=paused?'Planning paused':c.turn?'Plan your next move':'White to move'
  label=c.orders.size?`${c.orders.size} squad order${c.orders.size===1?'':'s'} queued`:'Pick a piece with a blue flag'
  if(c.orders.size)extra=tool('cancelLast','Undo2','Undo last order')
  if(plan){
   if(plan.hits!=null){text=plan.side?'Black capital':'White capital';label=`${3-plan.hits} hearts · ${plan.shield?'Shield for '+plan.shield+' enemy turns':'Open to attack'}`}
   else{text=plan.name+' forge';label=plan.owner==null?'Neutral · Land here to claim':`${plan.owner?'Black':'White'} · Queen in ${4-plan.progress} turns`}
  }
  tickBar()
 }else{
  const name=c.turn?'Black':'White'
  $('turn').innerHTML=`<i class="disc d${c.turn}"></i>${c.over?'Game over':c.waiting?'Waiting for Black':!c.connected?'Reconnecting…':name+' to move'}${c.inCheck&&!c.over?'<b class="checkLabel">CHECK</b>':''}`
  $('opponent').textContent=modes[mode]+(mode==='bot'?' · '+choices[difficulty]:mode==='online'?' · You are '+(c.mySide?'Black':'White'):'')
  text=c.history.length?'Last move · '+c.history.at(-1):'Classic chess'
  label=c.over?c.result:c.waiting?'Room '+c.roomCode:c.canPlay?'Select a '+name.toLowerCase()+' piece':mode==='bot'?'AI is thinking…':'Waiting for your opponent'
  if(mode==='online')extra=tool('copy','Copy','Copy invite link')
  else if(c.round)extra=tool('undo','Undo2','Take back move')
 }
 if(selected){
  text=war?`#${selected.squad+1} · ${squadName(selected.squad,selected.side)}`:units[selected.type]+' · '+coord(selected.x,selected.y)
  label=(war?(selected.side?'Enemy ':'')+units[selected.type]+' · '+coord(selected.x,selected.y)+' · ':'')+moves.length+' move'+(moves.length===1?'':'s')+' · '+moves.filter(m=>m.capture).length+' captures'
  extra=tool('clear','X','Deselect')
  if(war&&c.orders.has(selected.squad)&&!selected.side)extra=tool('cancel','Undo2','Cancel squad order')+extra
 }
 $('info').innerHTML=`${selected&&war?`<button data-go="roster" title="Browse squad banners">${bannerSVG(selected.squad,66,selected.side)}</button>`:icon(selected?'MousePointerClick':war?'Flag':'Crown')}<div><b>${text}</b><small>${label}</small></div>${extra}`
}
function clickBoard(x,y){
 if(!game||mode==='gallery'||done()||dialog.open)return
 if(!isConquest()&&performance.now()<busyUntil)return
 if(!isConquest()&&!game.canPlay){if(game.waiting)invite();return}
 const piece=game.at(x,y),dest=moves.find(m=>m.x===x&&m.y===y)
 if(dest&&selected){
  const mover=selected
  if(isConquest()&&!mover.side){
   if(game.queue(mover,x,y)){sound('order');clear();toast(squadName(mover.squad,mover.side)+' → '+coord(x,y),1050)}
   return
  }else if(!isConquest()){
   if(dest.promotion){
    plan=dest
    panel('promotion','Promote pawn','Crown',Object.entries(units).filter(([k])=>!['p','k'].includes(k)).map(([k,name])=>row('promote-'+k,'Crown',name,'Promote to '+name.toLowerCase())).join(''))
   }else game.move(mover,x,y)
   return
  }
 }
 const site=isConquest()&&[...game.sites,...game.capitals].find(s=>s.x===x&&s.y===y)
 if(piece&&piece!==selected&&(isConquest()||piece.side===game.turn)){
  selected=piece;moves=game.moves(piece);plan=null;sound('tap');mark()
  if(site)toast(site.hits!=null?'Capital · '+(3-site.hits)+' hearts':site.name+' forge · '+(site.owner==null?'Neutral':4-site.progress+' turns to queen'))
 }else{
  plan=site||null;selected=null;moves=[];mark()
 }
}
function changed(events){
 if(!game||mode==='gallery')return
 let wait=0
 if(page==='invite'&&!game.waiting)dismiss()
 if(events.length){
  const capture=world.sync(events)
  if(capture){
    sound('boom',capture.style,capture.impact)
    wait=Math.ceil(1000*capture.impact)+985
  }
  else sound('step')
 }else {world.sync();if(!isConquest()&&game.mode!=='online')silence()}
 if(!isConquest()){game.presentationDelay=wait;busyUntil=wait?performance.now()+wait:0}
 if(isConquest()){
  score.record(events)
  atlas.rebuild()
  const breach=events.find(e=>e.kind==='capital')
  if(breach){
   const cap=breach.capital
   toast(squadName(breach.piece.squad,breach.piece.side)+' hit the '+(cap.side?'Black':'White')+' capital! '+(3-cap.hits)+' hearts left',3000)
  }else{
   const spawn=events.filter(e=>e.kind==='spawn'&&e.site&&!e.piece.side).length
   const claim=events.find(e=>e.kind==='site'&&!e.piece.side)
   if(spawn)toast('+'+spawn+' new queen'+(spawn===1?'':'s')+' from your forges')
   else if(claim)toast(squadName(claim.piece.squad,0)+' took the '+claim.site.name+' forge')
  }
  if(selected&&!selected.dead)moves=game.moves(selected)
  else {selected=null;moves=[]}
  mark()
 }else clear()
 if(done()){
  clearTimeout(overTimer)
  overTimer=setTimeout(()=>{if(game&&done())finish()},events.length?Math.max(wait+550,1700):150)
 }
}
function tickBar(){
 if(!$('bar'))return
 $('bar').style.transform=`scaleX(${left/ROUND_MS})`
 const s=paused?'PAUSED':(left/1000).toFixed(1)+'s'
 if($('sec').textContent!==s)$('sec').textContent=s
}
setInterval(()=>{
 const now=performance.now(),dt=now-last
 last=now
 if(!isConquest()||document.hidden||dialog.open||paused||done())return
 left-=dt
 if(left<=0){
  left=ROUND_MS+Math.max(left,-250)
  const planned=game.turn===1?game.orders.size:0
  const events=game.step()
  const dropped=planned-game.orders.size
  if(dropped>0&&!done()&&!events.some(e=>e.kind==='capital'))toast(dropped===1?'One blocked order cleared':dropped+' blocked orders cleared')
  changed(events)
 }
 tickBar()
},50)
function pause(){paused=!paused;updateInfo()}
function showcaseBoard(){
 return {size:8,round:0,pieces:[],sites:[],capitals:[],regions:[],focus:{x:3.5,y:3.5},at(x,y){return this.pieces.find(p=>p.x===x&&p.y===y)}}
}
function gallery(){
 hud.className='show'
 hud.innerHTML=`<div class="topbar">${tool('quit','ArrowLeft','Main menu')}<strong class="plate">${icon('Flame')} ATTACK GALLERY</strong>${tool('replay','RotateCcw','Replay attack')}</div>
 <div id="gallery"><div class="pieces">${Object.entries(units).map(([k,n])=>pick('piece-'+k,n,k===attack)).join('')}</div><div class="choices">${attacks.map(i=>pick('style-'+i,attackName(i,attack),i===attackType)).join('')}</div></div>`
 replay()
}
function framing(){
 if(mode!=='gallery')return
 const high=attackType>=4||attackType===2
 const ratio=$('stage').clientWidth/Math.max(1,$('stage').clientHeight)
 world.insets={top:0,bottom:0}
 world.tilt(29)
 world.focus(4,attackType===8?1.02:high?1.95:3.26,high?Math.max(5.1,ratio*(attackType===8?4.45:3.8)):Math.max(4.6,ratio*2.98),true)
}
new ResizeObserver(framing).observe($('stage'))
function replay(){
 silence()
 clearTimeout(fxTimer)
 const piece={id:10,x:3,y:4,side:0,squad:0,type:attack},victim={id:21,x:5,y:4,side:1,squad:0,type:'r'}
 game.pieces=[piece,victim]
 world.setGame(game);framing()
 fxTimer=setTimeout(()=>{
  game.pieces=[piece];piece.x=victim.x
  const capture=world.sync([{piece,kind:'move',from:{x:3,y:4},x:5,y:4,captured:victim,style:attackType}])
  if(capture)sound('boom',attackType,capture.impact)
 },400)
}
function goto(p,span){
 if(p)world.focus(p.x,p.y,span)
}
function back(){
 if(page==='loading'){stop();return}
 if(dialogBack){go(dialogBack);return}
 dismiss()
}

function go(key){
 const [id,arg]=key.split('-')
 switch(id){
  case 'conquest':return conquest()
  case 'classic':return classic()
  case 'ai':return ai()
  case 'settings':return settings()
  case 'guide':return guide()
  case 'online':return online()
  case 'audio':opts.sound=!opts.sound;wake();prefs();return
  case 'flip':opts[arg]=!opts[arg];prefs();settings();return
  case 'fullscreen':(document.fullscreenElement?document.exitFullscreen():document.documentElement.requestFullscreen()).catch(()=>toast('Fullscreen unavailable'));return
  case 'size':mapSize=+arg;conquest();return
  case 'level':difficulty=arg;return page==='ai'?ai():conquest()
  case 'war':case 'local':case 'bot':case 'gallery':return start(id)
  case 'attacks':return start('gallery')
  case 'squads':case 'roster':return showSquads({panel,game,selected,score:game?score:null,back:page==='menu'?'menu':'',jump:p=>{
   if(!p)return
   dismiss();plan=null;selected=p;moves=game.moves(p);goto(p,10);mark()
  }})
  case 'host':return start('online')
  case 'enter':return start('online',params.get('room'))
  case 'newOnline':stop();return online()
  case 'copy':return share()
  case 'piece':attack=arg;return gallery()
  case 'style':attackType=+arg;return gallery()
  case 'replay':return replay()
  case 'back':return back()
  case 'resume':dismiss();return
  case 'menu':return menu()
  case 'results':return finish()
  case 'quit':return stop()
  case 'restart':return start(mode)
  case 'history':{
   const pairs=game.history.reduce((a,m,i)=>{if(i%2)a[a.length-1]+='   '+m;else a.push((i/2+1)+'.   '+m);return a},[])
   panel('history','Move history','List','<div class="log">'+(pairs.join('<br>')||'No moves yet.')+'</div>')
   return
  }
  case 'resign':return panel('resign',game.waiting?'Cancel invite?':'Resign?','Flag',action('forfeit',game.waiting?'Close room':'Resign match','Flag','warn')+row('resume','Play','Keep playing','Return to the board'),'menu')
  case 'forfeit':dismiss();return game.resign()
  case 'promote':dismiss();return game.move(selected,plan.x,plan.y,arg)
  case 'clear':return clear()
  case 'cancel':game.cancel(selected.squad);clear();return
  case 'cancelLast':game.cancel([...game.orders.keys()].at(-1));mark();return
  case 'undo':return game.undo()
  case 'pause':return pause()
  case 'center':return world.home()
  case 'in':return world.zoom(1.38)
  case 'out':return world.zoom(1/1.38)
  case 'rotate':return world.rotate(1)
  case 'base':clear();plan=game.capitals[+arg];if(+arg===1)world.focus(plan.x,-.5,Math.max(15,innerWidth/innerHeight*18.8));else goto(plan,13);updateInfo();return
  case 'site':clear();plan=game.sites[focusIndex++%game.sites.length];goto(plan,11);updateInfo();return
  case 'mapToggle':$('radar').classList.toggle('fold');return
 }
}
document.addEventListener('pointerdown',wake,{passive:true})
document.addEventListener('click',e=>{
 const b=e.target.closest('[data-go]')
 if(!b)return
 if(b.dataset.go!=='audio')sound('tap')
 go(b.dataset.go)
})
document.addEventListener('keydown',e=>{
 if(dialog.open||e.ctrlKey||e.metaKey||e.altKey)return
 wake()
 if(!game){
  if(e.key==='Enter'&&document.activeElement===document.body)conquest()
  return
 }
 if(mode==='gallery'){
  if(e.key==='Escape')stop()
  if(e.key==='ArrowLeft'||e.key==='ArrowRight'){
   const dir=e.key==='ArrowLeft'?-1:1
   attackType=attacks[(attacks.indexOf(attackType)+dir+attacks.length)%attacks.length];gallery()
  }
  if(e.key===' '&&document.activeElement===document.body){e.preventDefault();if(!e.repeat)replay()}
  return
 }
 const key=e.key.toLowerCase()
 if(key==='escape')return selected?clear():menu()
 if(key===' '&&isConquest()){e.preventDefault();if(!e.repeat)pause();return}
 const actions={'+':'in','=':'in','-':'out','0':'center',e:'rotate'}
 if(actions[key])go(actions[key])
 if(key==='q')world.rotate(-1)
 const dx=({arrowleft:-1,a:-1,arrowright:1,d:1})[key]||0,dy=({arrowup:-1,w:-1,arrowdown:1,s:1})[key]||0
 if(dx||dy){
  const {x,y,angle,span}=world.target,c=Math.cos(angle),s=Math.sin(angle)
  world.focus(x+(dx*c+dy*s)*span*.12,y+(dy*c-dx*s)*span*.12)
 }
})
document.addEventListener('visibilitychange',()=>{last=performance.now()})
document.addEventListener('fullscreenchange',utilities)
dialog.addEventListener('cancel',e=>{e.preventDefault();back()})
dialog.addEventListener('click',e=>{
 const r=dialog.getBoundingClientRect()
 if(e.target===dialog&&(e.clientX<r.x||e.clientX>r.right||e.clientY<r.y||e.clientY>r.bottom))back()
})
mountArt();prefs()
if(window.top!==window.self)$('arcade').href='/lobby/lobby.html'
if(params.has('room')){
 online()
 $('code').value=params.get('room').slice(0,10)
 $('code').focus()
}else if(params.get('online'))online()
else if(params.get('squads'))go('squads')
else if(params.get('gallery')){
 if(params.has('attack')&&attacks.includes(+params.get('attack')))attackType=+params.get('attack')
 start('gallery')
}
