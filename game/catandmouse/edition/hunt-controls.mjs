import { TROOPS, SETTLEMENTS, refundFor } from './settlements.mjs';
import { TOWERS } from './battlefield.mjs';
import { createSoundscape } from './hunt-audio.mjs';

const byId=id=>document.getElementById(id);
const num=n=>Math.round(n).toLocaleString('en-US');
const timeLabel=ms=>Math.floor(ms/60000)+'m '+String(Math.floor(ms/1000)%60).padStart(2,'0')+'s';
const orderNames={follow:'Follow me',defend:'Defend',guard:'Guard gate',patrol:'Patrol',hold:'Hold',attack:'Attack',retreat:'Retreat',home:'Go home',hide:'Hide'};
const targeted=['defend','guard','patrol','attack'];
export function controls({canvas,map,id,board,send,clearBuild,settings,getAudio}) {
  const abort=new AbortController();
  const listen=(el,event,fn,capture=false)=>el.addEventListener(event,fn,{signal:abort.signal,capture});
  const root=document.createElement('div');
  root.className='hunt-ui';
  root.innerHTML=`
    <div class="hunt-location"><b></b><small></small>
      <div class="hunt-gauge"><span>Stamina</span><meter min="0" max="100" low="25" high="50" optimum="100" aria-label="Stamina"></meter><output></output></div>
      <div class="hunt-clue"></div></div>
    <div class="hunt-commands">
      <button data-act="sneak" title="Move quietly · Shift">Sneak</button>
      <button data-act="run" title="Run · Space">Run</button>
      <button data-act="army" title="Select all your troops">Troops</button>
      <button data-act="atlas" title="Tactical map · M">Atlas</button>
      <button data-act="turn" title="Rotate · Q or E">↻</button>
    </div>
    <div class="hunt-tip" role="status" hidden></div>
    <div class="hunt-dial" hidden></div>
    <div class="hunt-selection" hidden></div>
    <div class="hunt-atlas" hidden><h2></h2><canvas width="672" height="672"></canvas>
    <p>Choose a discovered tile to look closer or mark a route.</p>
    <button data-act="pin">Place pin</button> <button data-act="remove">Clear pins</button> <button data-act="close">Close</button></div>`;
  byId('battle').append(root);
  byId('battle').classList.add('hunting');
  const dial=root.querySelector('.hunt-dial'),tip=root.querySelector('.hunt-tip'),box=root.querySelector('.hunt-selection');
  const atlas=root.querySelector('.hunt-atlas'), paper=atlas.querySelector('canvas');
  const act=name=>root.querySelector('[data-act="'+name+'"]');
  const actionMap=new Map();
  let state, player, selection=[], target=null, markers=[], lastTap={}, pace='walk', pinned=false, drag, sound, noteUntil=0, lastHud=-1000, nextMap=0;
  const mine=()=>state.allies.filter(a=>a.ownerId===id);
  const rotate=step=>board.rotate?.(step);
  function note(msg,duration=3300){
    tip.textContent=msg;tip.hidden=false;noteUntil=performance.now()+duration;
  }
  function close(){
    dial.hidden=atlas.hidden=box.hidden=tip.hidden=true;
    selection=[];target=null;drag=null;
  }
  function menu(label,actions,x=innerWidth/2,y=innerHeight/2){
    clearBuild();
    actionMap.clear();
    dial.replaceChildren();
    const heading=document.createElement('strong');
    heading.textContent=label;
    dial.append(heading);
    actions.push(['Close',close]);
    const many=actions.length>9;
    dial.classList.toggle('dense',many);
    actions.forEach(([name,handler,desc],i)=>{
      const b=document.createElement('button');
      b.type='button';b.textContent=name;b.title=desc||name;
      b.dataset.choice=i;actionMap.set(i,handler);
      const theta=2*Math.PI*i/actions.length-Math.PI/2;
      b.style.setProperty('--x',Math.cos(theta).toFixed(4));
      b.style.setProperty('--y',Math.sin(theta).toFixed(4));
      dial.append(b);
    });
    dial.hidden=false;
    const w=dial.offsetWidth/2,h=dial.offsetHeight/2;
    dial.style.left=Math.max(w,Math.min(innerWidth-w,x))+'px';
    dial.style.top=Math.max(h,Math.min(innerHeight-h,y))+'px';
  }
  function building(s,e){
    const def=TOWERS[s.type], place={x:s.x,y:s.y};
    const op=(type,extra={})=>()=>send({type,...place,...extra});
    const items=[];
    if(s.type!=='gate' && (Math.round(player.x)!==s.x || Math.round(player.y)!==s.y))
      items.push(['Climb',op('move'),'Scramble onto the roof. Tap the ground beyond to climb down.']);
    if(!s.branch)for(const [branch,b] of Object.entries(def.upgrades||{}))items.push([b.name+' · '+b.cost,op('upgrade',{branch}),b.description]);
    if(s.type==='barracks')items.push(['Train',()=>{
      const options=Object.entries(TROOPS).filter(([key])=>!['flea','rabbit'].includes(key)).map(([unit,t])=>[
        (unit===(s.unit||'ranger')?'✓ ':'')+t.name,op('train',{unit}),t.description]);
      menu('Next recruit · '+(s.companySize||0)+' / '+(s.level>=3?4:3),options);
    }]);
    if(s.type==='tunnel'||s.type==='burrow')items.push([s.type==='tunnel'?'Travel':'Escape',op('use')]);
    if(s.hp<s.maxHp)items.push(['Repair · 1',op('repair'),'Restore 25 health for one cheese']);
    if(!s.dismantleAt)items.push(['Salvage +'+refundFor(s),()=>menu('Dismantle for '+refundFor(s)+' cheese?',[
      ['Confirm',()=>{if(send({type:'dismantle',...place}))note('Dismantling · stay nearby for 2 seconds');}]
    ],e.clientX,e.clientY)]);
    if(mine().length)items.push(['Post guards',()=>send({type:'order',order:'guard',...place})]);
    const wait=Math.ceil((player.nextRecruitAt-state.time)/1000);
    const status=def.role!=='Producer' ? s.awareness||'hidden'
      : mine().length>=player.troopLimit ? 'Army full' : wait>0 ? 'Recruit delay '+wait+'s' : s.awareness||'hidden';
    menu(def.name+' · '+Math.ceil(s.hp)+' HP · '+status,items,e.clientX,e.clientY);
  }
  function orders(ids,x,y){
    if(!ids.length){note('Build a Rabbit Den, Flea Nest or Barracks to train troops.');return;}
    selection=ids;
    menu(ids.length===1?(TROOPS[mine().find(a=>a.id===ids[0])?.type]?.name||'Orders'):ids.length+' troops',
      Object.entries(orderNames).map(([order,label])=>[label,()=>{
        if(targeted.includes(order)){target=order;note(label+' · tap the destination or press Esc',30000);}
        else {send({type:'order',order,ids});selection=[];}
      }]),x,y);
  }
  function choose(x,y,e) {
    if(!atlas.hidden){close();return true;}
    if(target){
      send({type:'order',order:target,x,y,ids:selection});close();return true;
    }
    const ally=mine().find(a=>Math.hypot(a.x-x,a.y-y)<.82);
    if(ally){
      const all=lastTap.type===ally.type&&performance.now()-lastTap.time<430;
      lastTap={time:performance.now(),type:ally.type};
      orders(all?mine().filter(a=>a.type===ally.type).map(a=>a.id):[ally.id],e.clientX,e.clientY);
      return true;
    }
    const s=state.structures.find(b=>b.x===x&&b.y===y&&b.ownerId===id);
    if(s){building(s,e);return true;}
    if(!dial.hidden){close();return true;}
    return false;
  }
  function mode(value){
    pace=value;send({type:'pace',mode:pace});
    for(const name of ['sneak','run'])act(name).setAttribute('aria-pressed',String(pace===name));
  }
  function mapView(){
    const ctx=paper.getContext('2d'),n=map.size,size=paper.width/n;
    ctx.fillStyle='#10191b';ctx.fillRect(0,0,paper.width,paper.height);
    for(let i=0;i<n*n;i++){
      if(!state.explored[i])continue;
      const y=Math.floor(i/n),x=i%n;
      ctx.fillStyle=map.tiles[y][x]==='#'?'#433e33':map.tiles[y][x]==='~'?'#417c82':state.visible[i]?'#cdad73':'#7d7056';
      ctx.fillRect(x*size,y*size,size+.2,size+.2);
    }
    function dot(p,color,r){
      ctx.fillStyle=color;ctx.beginPath();ctx.arc((p.x+.5)*size,(p.y+.5)*size,r,0,2*Math.PI);ctx.fill();
    }
    for(const nest of map.spawns)if(state.explored[nest.y*n+nest.x])dot(nest,'#e78e53',6);
    for(const s of state.structures)dot(s,'#5eebdf',3);
    for(const find of state.finds||[])dot(find,'#94ceff',6);
    for(const e of state.enemies)dot(e,'#fb6650',e.type==='cat'?9:4);
    for(const m of markers)dot(m,'#ffc232',7);
    for(const p of state.players)dot(p,p.id===id?'white':'#75ee87',7);
    ctx.font='bold 15px Georgia';ctx.fillStyle='#fff1c4';ctx.textAlign='center';
    for(const r of map.rooms)if(state.explored[r.cy*n+r.cx])ctx.fillText(r.name,r.cx*size,(r.cy-3)*size);
    atlas.querySelector('h2').textContent=map.name+' · '+state.stats.discovered+' / '+map.rooms.length;
  }
  function showMap(){const hidden=atlas.hidden;close();if(hidden){atlas.hidden=false;mapView();}}
  listen(paper,'click',e=>{
    const x=Math.floor(e.offsetX*map.size/paper.clientWidth),y=Math.floor(e.offsetY*map.size/paper.clientHeight);
    if(!state.explored[y*map.size+x])return;
    if(pinned){if(markers.length>=8)markers.shift();markers.push({x,y,label:'Pin'});mapView();}
    else {board.pan(x,y);close();}
  });
  listen(root,'click',e=>{
    const b=e.target.closest('button');if(!b)return;
    const a=b.dataset.act;
    if(b.dataset.choice!==undefined){dial.hidden=true;actionMap.get(Number(b.dataset.choice))?.();return;}
    if(a==='run'||a==='sneak')mode(pace===a?'walk':a);
    if(a==='turn')rotate(1);
    if(a==='army')orders(mine().map(a=>a.id));
    if(a==='atlas')showMap();
    if(a==='pin'){pinned=!pinned;act('pin').setAttribute('aria-pressed',String(pinned));}
    if(a==='remove'){markers.length=0;mapView();}
    if(a==='close')close();
  });
  listen(window,'keydown',e=>{
    if(byId('overlay').open||!player||e.repeat||state.status!=='active')return;
    const key=e.key.toLowerCase();
    if(key==='escape'&&(!dial.hidden||target||!atlas.hidden)){close();e.stopImmediatePropagation();return;}
    if(e.altKey||e.ctrlKey||e.metaKey||e.target.matches?.('input,textarea,select,[contenteditable=true]'))return;
    if(key==='shift')mode('sneak');
    if(key===' '){e.preventDefault();mode('run');}
    if(key==='q'||key==='e')rotate(key==='q'?-1:1);
    if(key==='m')showMap();
  },true);
  listen(window,'keyup',e=>{if((e.key==='Shift'&&pace==='sneak')||(e.key===' '&&pace==='run'))mode('walk');});
  listen(window,'blur',()=>mode('walk'));
  listen(canvas,'pointerdown',e=>{
    if(!state||!board.tileX||e.button!==0||!e.isPrimary||target||byId('battle').classList.contains('touch-aim')||document.querySelector('[data-build][aria-pressed="true"]'))return;
    const q=board.coordinates(e.offsetX,e.offsetY);
    const ally=mine().find(a=>Math.hypot(a.x-q.x,a.y-q.y)<.77);
    if(!ally&&!e.ctrlKey)return;
    e.stopImmediatePropagation();
    drag={x:e.clientX,y:e.clientY,pointer:e.pointerId,ally,at:performance.now()};
    canvas.setPointerCapture(e.pointerId);
  },true);
  listen(canvas,'pointermove',e=>{
    if(!drag||e.pointerId!==drag.pointer)return;
    const w=Math.abs(e.clientX-drag.x),h=Math.abs(e.clientY-drag.y);
    if(w+h<15)return;
    box.hidden=false;
    Object.assign(box.style,{left:Math.min(drag.x,e.clientX)+'px',top:Math.min(drag.y,e.clientY)+'px',width:w+'px',height:h+'px'});
  },true);
  listen(canvas,'pointercancel',()=>{drag=null;box.hidden=true;});
  listen(canvas,'pointerup',e=>{
    if(!drag||drag.pointer!==e.pointerId)return;
    e.stopImmediatePropagation();
    const {ally,x,y}=drag;drag=null;
    if(!box.hidden){
      box.hidden=true;
      const group=mine().filter(a=>{const [u,v]=board.project(a.x,a.y);return (u-x)*(u-e.clientX)<=0&&(v-y)*(v-e.clientY)<=0;});
      orders(group.map(a=>a.id),e.clientX,e.clientY);
    }else if(ally)choose(Math.round(ally.x),Math.round(ally.y),e);
  },true);
  function update(next,events,ctx) {
    state=next; player=state.players.find(p=>p.id===id);
    if(!player)return;
    state.markers=markers;state.selectedAllies=selection;
    const rot=board.camera.rotation||0;
    state.sounds=(state.ears?.[player.color]||[]).map(s=>({...s,direction:[s.direction,-s.vertical,-s.direction,s.vertical][rot]}));
    if(getAudio()&&!sound)sound=createSoundscape(getAudio());
    sound?.update(state,events,player,ctx||settings);
    if(events.some(e=>e.type==='alarm'))note('Alarm bell · movement near your settlement');
    if(events.some(e=>e.type==='squeak'))note('Alarm squeak · nearby hunters are investigating',1800);
    if(events.some(e=>e.type==='hush'))note('Call interrupted',1400);
    if(events.some(e=>e.type==='report'))note('A messenger reached a nest. A building has been reported.');
    if(events.some(e=>e.type==='creak'&&e.entityId===id))note('Loose board! Sneak across cracked planks.',1800);
    if(events.some(e=>e.type==='sealed'))note('Wall built · nest sealed for 16 seconds',1900);
    if(events.some(e=>e.kind==='squeeze'&&e.entityId===id))note('Slipped through',850);
    if(events.some(e=>e.type==='roar'))note('Roar · troops shaken');
    for(const e of events)if(e.type==='discovery')note(e.kind==='crate'?'Supply cache · 18 cheese':e.kind==='relic'?'Healing relic · 30 seconds':'Blueprint · faster production for 45 seconds');
    if(state.time-lastHud<125)return;
    lastHud=state.time;
    if(performance.now()>noteUntil)tip.hidden=true;
    const room=map.roomAt(Math.round(player.x),Math.round(player.y));
    const tag=player.detection||'hidden';
    root.querySelector('meter').value=player.stamina??100;
    root.querySelector('output').textContent=Math.ceil(player.stamina??100);
    const nearNest=state.nests?.find(p=>Math.hypot(p.x-player.x,p.y-player.y)<=6);
    const hole=map.holeAt(player.x,player.y);
    const surface=map.surface(player.x,player.y);
    const clue=root.querySelector('.hunt-clue');
    const touch=matchMedia('(pointer:coarse)').matches;
    clue.textContent=player.exhausted?'Winded · walk to recover':
      hole?'Sneak into the mouse hole':
      nearNest?(nearNest.readyAt>state.time?'Nest · '+nearNest.phase:'Build a wall within 3 tiles to seal the nest'):
      player.concealed?(tag==='chased'?'Spotted in cover':'In cover · hold still'):
      player.shaded?'Stop here to hide':
      player.sprinting?'Loud footsteps':surface==='water'?'Water washes away tracks':
      surface==='carpet'?'Carpet · soft steps':player.byWall?'Wall · soft steps':
      player.sneak?'Sneaking · watch their facing arcs':
      state.time<14000?(touch?'Stop in cover to hide':'Shift · Sneak    Space · Run'):'';
    root.dataset.alert=tag;
    const cat=state.enemies.find(e=>e.type==='cat'),nearby=state.sounds.find(s=>s.type==='cat'&&s.distance<14);
    root.dataset.side=nearby?(nearby.direction<0?'left':nearby.direction>0?'right':'both'):'';
    root.querySelector('.hunt-location b').textContent=(room?.name||'Passage')+'  ·  '+timeLabel(state.time);
    const perch=({up:'Climbing',down:'Dropping',top:'On top'})[player.climbPhase];
    root.querySelector('.hunt-location small').textContent=(perch||SETTLEMENTS[player.settlementLevel]||'Wilds')+' · '+tag+(cat?' · Cat '+(cat.enraged?'enraged':cat.intent||'in view'):nearby?' · Pawsteps':'');
    act('army').textContent='Troops '+mine().length+'/'+player.troopLimit;
    act('army').title='Select all troops. Dens, nests and barracks share your limit and recruit at most once every 4 seconds.';
    if(state.catHp){
      const {hp,maxHp}=state.catHp;
      byId('objective').style.setProperty('--remaining',100*hp/maxHp+'%');
      byId('objective').title=num(hp)+' / '+num(maxHp);
    }
    if(!atlas.hidden&&state.time>=nextMap){mapView();nextMap=state.time+250;}
  }
  return {choose,close,update,dispose(){abort.abort();root.remove();byId('battle').classList.remove('hunting');sound?.dispose();},
    pause(){if(player)sound?.update(state,[],player,{...settings,volume:0});}};
}
