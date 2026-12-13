import { HEROES, WORLD, lanePoint, segmentDistance } from './data.mjs';

// Clockwise from twelve o'clock. Client and host use the same vocabulary.
// A client can request a call, never supply its sender, text or visibility.
export const signals=[
  ['push','Attack','↑','#ffb36c'],
  ['beast','Contest','◆','#dfafff'],
  ['coming','On my way','➜','#7cddff'],
  ['help','Assist','✚','#ffc974'],
  ['retreat','Retreat','↓','#ff8075'],
  ['regroup','Regroup','◎','#7ef0c3'],
  ['missing','Missing','?','#fff1aa'],
  ['defend','Defend','⬟','#8dc5ff']
];
export function closestLane(p){
  let result=1,best=Infinity;
  for(const lane of WORLD.lanes){
    for(let i=1;i<lane.points.length;i++){
      const d=segmentDistance(p.x,p.y,lane.points[i-1],lane.points[i]);
      if(d<best){best=d;result=lane.id;}
    }
  }
  return result;
}

export function signalTeam(game,hero,id,lane,quick=false){
  const definition=signals.find(s=>s[0]===id);
  if(!definition||!Number.isInteger(lane)||lane<0||lane>2||game.winner!==null||
     !hero?.heroId||hero.nextPingAt>game.time||!game.units.includes(hero))return false;
  const team=hero.team,tactical=['push','defend','beast'].includes(id);
  hero.nextPingAt=game.time+1.8;
  let point=hero;
  if(tactical){
    if(!quick)game.cancelPlayerOrder(hero);
    const order={type:id,lane,until:game.time+22};
    if(id==='beast'){
      // Spawn locations are public. Never transmit a moving monster's hidden position.
      const living=game.units.filter(u=>u.alive&&u.kind==='beast'&&u.team===-1);
      const boss=living.find(u=>u.lane===lane)||living[0];
      if(boss){order.beastId=boss.id;order.lane=lane=boss.lane;point={x:boss.homeX,y:boss.homeY};}
      else point=lanePoint(lane,.5);
    }else point=lanePoint(lane,id==='push'?.5:team?.75:.25);
    if(game.online)game.teamOrders[team]=order;
    else game.order=order;
    game.teamPlans[team]={...order};
  }
  const text=HEROES[hero.heroId].name+' · '+definition[1]+' · '+WORLD.lanes[lane].name;
  game.announce(text,'ping',{team,signal:id,lane,sender:hero.id,x:point.x,y:point.y});
  return true;
}

const step=Math.PI/4;
export function sector(dx,dy){
  return Math.hypot(dx,dy)<15?-1:(Math.round(Math.atan2(dx,-dy)/step)+8)%8;
}

export function bindSignals(button,gameFor,playing,send,openMap,notify){
  const wheel=document.createElement('div'),label=document.createElement('strong');
  wheel.id='signal-wheel';wheel.hidden=true;wheel.setAttribute('aria-live','polite');
  const choices=signals.map(([,name,symbol,color],index)=>{
    const option=document.createElement('span'),icon=document.createElement('b');
    icon.textContent=symbol;
    option.append(icon,(index+1)+' '+name);
    option.style.setProperty('--signal',color);
    option.style.left=50+35*Math.sin(index*step)+'%';
    option.style.top=50-35*Math.cos(index*step)+'%';
    wheel.append(option);return option;
  });
  wheel.append(label);
  document.getElementById('hud').append(wheel);
  const marker=document.createElement('span');
  marker.id='signal-marker';marker.hidden=true;
  document.getElementById('map-button').append(marker);
  button.title='Tap for the map. Hold and flick to signal, or press G then 1–8.';
  button.setAttribute('aria-label',button.title);
  button.setAttribute('aria-keyshortcuts','G');
  button.textContent='ORDERS · HOLD';
  let press=null,index=-1,timer,held=false,blockClick=0,lastPing=null;
  function paint(next){
    index=next;
    choices.forEach((o,i)=>o.classList.toggle('pointed',i===index));
    label.textContent=index<0?(held?'Flick':'G · 1–8'):signals[index][1];
  }
  function close(){
    clearTimeout(timer);wheel.hidden=true;press=null;held=false;index=-1;
  }
  function show(){
    if(!playing()){close();return;}
    held=!!press;
    const extent=Math.min(242,innerWidth-14,innerHeight-14),half=extent/2+6;
    wheel.style.width=extent+'px';
    wheel.style.left=Math.max(half,Math.min(innerWidth-half,press?.x??innerWidth/2))+'px';
    wheel.style.top=Math.max(half,Math.min(innerHeight-half,press?.y??innerHeight/2))+'px';
    wheel.hidden=false;paint(-1);
    if(!held)timer=setTimeout(close,4500);
  }
  function call(i){
    close();
    if(i<0||!playing())return;
    const game=gameFor(),hero=game.player;
    if(hero.nextPingAt>game.time){notify('Signal ready in '+(hero.nextPingAt-game.time).toFixed(1)+'s',900);return;}
    send(signals[i][0],closestLane(hero));
  }
  button.addEventListener('contextmenu',event=>event.preventDefault());
  button.addEventListener('pointerdown',event=>{
    if(!playing()||press||event.button!==0)return;
    close();blockClick=0;button.setPointerCapture(event.pointerId);
    press={x:event.clientX,y:event.clientY,id:event.pointerId};
    timer=setTimeout(show,210);
  });
  button.addEventListener('pointermove',event=>{
    if(press?.id!==event.pointerId)return;
    const next=sector(event.clientX-press.x,event.clientY-press.y);
    if(!held&&next>=0){clearTimeout(timer);show();}
    if(held)paint(next);
  });
  button.addEventListener('pointerup',event=>{
    if(press?.id!==event.pointerId)return;
    const selected=sector(event.clientX-press.x,event.clientY-press.y);
    if(!held&&selected===-1){close();return;}
    blockClick=performance.now()+500;
    call(selected);
  });
  for(const type of ['pointercancel','lostpointercapture'])button.addEventListener(type,e=>{
    if(press?.id===e.pointerId)close();
  });
  button.addEventListener('click',event=>{
    if(event.detail&&blockClick>performance.now()){event.preventDefault();return;}
    openMap();
  });
  window.addEventListener('keydown',event=>{
    if(event.altKey||event.ctrlKey||event.metaKey||!playing()||document.querySelector('dialog[open]'))return;
    if(event.code==='KeyG'&&!event.repeat){
      if(wheel.hidden)show();else close();
    }else if(!wheel.hidden&&!held&&/^Digit[1-8]$/.test(event.code))call(+event.code.slice(-1)-1);
    else if(!wheel.hidden&&event.code==='Escape')close();
    else return;
    event.stopImmediatePropagation();event.preventDefault();
  },true);
  window.addEventListener('blur',close);
  return game=>{
    if(!playing()||document.querySelector('dialog[open]'))close();
    const ping=game.events.findLast(e=>e.type==='ping'&&e.team===game.player.team&&e.signal&&game.time-e.time<3.5);
    const entry=ping&&signals.find(s=>s[0]===ping.signal);
    marker.hidden=!entry;
    if(!entry){lastPing=null;return;}
    if(lastPing===ping.id)return;
    lastPing=ping.id;
    marker.textContent=entry[2];marker.style.color=entry[3];
    marker.style.left=100*ping.x/WORLD.width+'%';marker.style.top=100*ping.y/WORLD.height+'%';
  };
}
