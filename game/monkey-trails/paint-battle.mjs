import {ELEMENTS,MOVES,SPECIES} from './data.mjs';

const pause=(ms,signal)=>new Promise(resolve=>{
  const done=()=>{clearTimeout(handle);signal.removeEventListener('abort',done);resolve();};
  const handle=setTimeout(done,ms);
  signal.addEventListener('abort',done,{once:true});
});
function cue(action){
  const move=MOVES[action.id],hit=action.hit;
  const name=move?.name||'Switch';
  const kind=action.kind;
  const mode=kind==='guard'?'guard':kind==='switch'?'switch':kind==='charge'?'charge':
      kind==='heal'||kind==='skill'?'skill':move?.signature||move?.type&&move.type!=='neutral'?'cast':'strike';
  const element=ELEMENTS[move?.type]?move.type:(action.actor?.types[0]||'neutral');
  const status=kind==='charge'?'Charging':kind==='switch'?'Relay':hit?.interrupted?'Interrupted':
      hit?.blocked?'Blocked':hit?.critical?'Critical':hit?.combo?'Combo':hit?.perfectTiming?'Perfect':
      hit?.multiplier>1?'Strong':hit?.multiplier<1?'Resisted':kind==='guard'?'Guard up':'';
  return {name,element,mode,status};
}

export function turnSummary(trace){
  if(!trace?.actions?.length)return '';
  return trace.actions.map(action=>{
    const {name,status}=cue(action);
    return (action.side!=='player'?'Rival':isSidekick(action)?unitName(action.actor):'You')+' · '+name+(action.hit?' −'+action.hit.damage:'')+(status?' '+status:'');
  }).join('   /   ');
}

const isSidekick=a=>a.actor?.id!=null&&a.actor.id===a.before?.[a.side==='player'?0:1]?.rider?.id;

function updateBars(fighter,unit){
  if(!unit)return;
  for(const [i,bar] of [...fighter.querySelectorAll('.meter')].slice(0,2).entries()){
    const n=Math.max(0,Math.round((i===0?unit.hp:unit.energy)||0));
    const max=Math.max(1,Math.round((i===0?unit.maxHP:unit.maxEnergy)||Number(bar.getAttribute('aria-valuemax'))||1));
    bar.setAttribute('aria-valuemax',String(max));
    if(i===0){
      const label=unit.shared?'Shared health':'Health';
      bar.setAttribute('aria-label',label);
      const head=bar.previousElementSibling?.firstElementChild;
      if(head)head.textContent=label;
    }
    bar.setAttribute('aria-valuenow',String(Math.min(max,n)));
    if(bar.firstElementChild)bar.firstElementChild.style.width=Math.min(100,n*100/max)+'%';
    const number=bar.previousElementSibling?.lastElementChild;
    if(number)number.textContent=n+' / '+max;
  }
}
function floatText(host,label,tone){
  const el=document.createElement('b');
  el.className='pt-impact-text '+tone;
  el.textContent=label;
  host.appendChild(el);return el;
}
function burst(host,element){
  const art=document.createElement('span');
  art.className='pt-impact pt-attack-'+element;
  art.setAttribute('aria-hidden','true');
  art.innerHTML=Array.from({length:10},(_,i)=>`<i style="--angle:${i*36}deg;--distance:${i%2?47:63}px"></i>`).join('');
  host.append(art);
}
const unitName=p=>p?.nickname||SPECIES[p?.species]?.name||'Companion';

// DOM playback receives no state mutator. Replays, skips and interruption
// cannot resolve a second attack, award XP or advance the combat RNG.
export async function playRound(field,trace,{signal,retarget,fast=false}){
  const fighters=field&&[...field.querySelectorAll(':scope>.fighter')];
  if(!trace||!field||fighters.length!==2||signal.aborted)return;
  const caption=field.querySelector('.pt-action-caption');
  const actors=fighters.map(el=>el.querySelector('.pt-battler'));
  if(!caption||actors.some(a=>!a))return;
  const paintUnits=units=>fighters.forEach((f,i)=>{
    const unit=units[i];if(!unit)return;
    if(f.dataset.unit!==unit.id){
      retarget?.(f,unit,i===1);
      f.dataset.unit=unit.id;
      f.querySelector('h3').textContent=unitName(unit);
    }
    updateBars(f,unit);
  });
  const cleanup=()=>{
    for(const f of fighters){
      f.removeAttribute('data-cue');
      f.removeAttribute('data-contact');
      f.removeAttribute('data-rider-cue');
      for(const svg of f.querySelectorAll('.pt-battler .monkey-art'))svg.dataset.state='idle';
      f.querySelectorAll('.pt-impact,.pt-impact-text').forEach(n=>n.remove());
    }
  };
  try{
    field.classList.add('pt-playing');
    paintUnits(trace.before);
    for(const action of trace.actions){
      if(!field.isConnected||signal.aborted||document.hidden)return;
      const side=action.side==='player'?0:1;
      const actor=fighters[side],target=fighters[1-side];
      const {name,mode,element,status}=cue(action);
      const windup=fast?120:mode==='cast'?245:180;
      const recover=fast?190:mode==='cast'?355:295;
      paintUnits(action.before);
      const hit=action.hit;
      const color=ELEMENTS[element]?.color||'#ffe566';
      field.style.setProperty('--spark',color);
      field.dataset.attackBy=side?'enemy':'player';
      const sidekick=isSidekick(action);
      caption.textContent=(side?'Rival':sidekick?unitName(action.actor):'You')+' · '+name;
      if(sidekick)actor.dataset.riderCue=mode;
      actor.dataset.cue=mode;
      const actorArt=actors[side].querySelector(sidekick?'.pt-passenger .monkey-art':'.monkey-art');
      if(actorArt)actorArt.dataset.state=MOVES[action.id]?.signature?'signature':mode==='strike'?'attack':mode;
      if(hit){
        const trail=document.createElement('span');
        trail.className='pt-impact pt-comet pt-attack-'+element;
        actors[side].append(trail);
      }
      await pause(windup,signal);
      if(signal.aborted||!field.isConnected||document.hidden)return;
      if(status)caption.textContent+=' · '+status;
      if(hit){
        target.dataset.contact=hit.blocked?'block':'hit';
        burst(actors[1-side],element);
        floatText(actors[1-side],hit.damage?'−'+hit.damage:'Block',hit.critical?'critical':'damage');
      }else if(mode==='guard')floatText(actors[side],'Guard','shield');
      else if(mode==='charge')floatText(actors[side],'Charge','shield');
      const hp=Math.round((action.user?.hp??0)-(action.actor?.hp??0));
      if(hp!==0)floatText(actors[side],hp>0?'+'+hp:'−'+Math.abs(hp),hp>0?'restore':'damage');
      // A relay must finish the outgoing move before the incoming fighter
      // appears. A separate switch action follows in the recorded trace.
      if(action.after)paintUnits(action.after.map((unit,i)=>
        action.kind!=='switch'&&unit?.id!==action.before[i]?.id?action.before[i]:unit));
      await pause(recover,signal);
      cleanup();
    }
  }finally{
    cleanup();
    field.classList.remove('pt-playing');
    delete field.dataset.attackBy;
    field.style.removeProperty('--spark');
    caption.textContent='';
  }
}

// A social snapshot can be delivered repeatedly (e.g. presence or rewards).
// Only play an impact for the attack immediately preceding this sequence.
// Never derive a second combat action, edit a team or spend any resources.
export function socialImpact(model){
  const wrapper=model?.duel||model?.raid;
  if(!wrapper)return null;
  const duel=!!model.duel;
  const state=wrapper.state||wrapper.duel||wrapper.attempt||wrapper;
  const hit=state.lastHit;
  if(!hit||!Number.isInteger(hit.sequence)||hit.sequence+1!==state.sequence||
    ![0,1].includes(hit.side)||!Object.hasOwn(MOVES,hit.moveId)||
    !Number.isFinite(hit.damage)||hit.damage<0)return null;
  const mine=duel?state.players?.indexOf(model.me?.uid||model.me?.id||model.uid):0;
  if(mine!==0&&mine!==1)return null;
  const units=duel?state.teams?.map((team,i)=>team[state.active?.[i]||0]):[state.team?.[state.active],state.boss];
  const host=units?.[hit.side],rider=!!host?.rider&&host.rider.id===hit.actorId;
  const actor=rider?host.rider:host,target=units?.[1-hit.side];
  if(!actor||!target||actor.id!==hit.actorId||target.id!==hit.targetId)return null;
  const {element,mode}=cue({actor,id:hit.moveId,hit});
  return {id:JSON.stringify([duel?'duel':'raid',wrapper.id||model.me?.activeDuel||model.me?.activeRaid||'',state.sequence,hit.side,hit.actorId,hit.targetId,hit.moveId]),
    ...(rider?{rider:true}:{}),side:mine===hit.side?0:1,damage:hit.damage,critical:!!hit.critical,blocked:!!hit.blocked,
    element:Object.hasOwn(ELEMENTS,element)?element:'neutral',mode};
}
const socialPlaybacks=new WeakMap();
export function paintSocialImpact(root,model,{reducedMotion=false}={}){
  const field=root.querySelector('.social-battlefield');
  if(!field)return;
  const effect=socialImpact(model);
  if(!effect){socialPlaybacks.delete(root);return;}
  const now=performance.now();
  let last=socialPlaybacks.get(root);
  if(last?.id!==effect.id){
    last={id:effect.id,start:now};socialPlaybacks.set(root,last);
  }
  const age=now-last.start;
  if(age>710||reducedMotion||document.hidden||window.matchMedia?.('(prefers-reduced-motion: reduce)').matches)return;
  const fighters=[...field.querySelectorAll('.social-fighter')],actor=fighters[effect.side],defender=fighters[1-effect.side];
  const source=actor?.querySelector('.pt-battler'),target=defender?.querySelector('.pt-battler');
  if(!source||!target)return;
  field.style.setProperty('--spark',ELEMENTS[effect.element]?.color||'#fff7ac');
  field.style.setProperty('--pt-delay',-Math.round(age)+'ms');
  field.dataset.impact=String(effect.side);
  if(age<485){
    actor.dataset.cue=effect.mode;
    if(effect.rider)actor.dataset.riderCue=effect.mode;
    const comet=document.createElement('span');
    comet.className='pt-impact pt-comet pt-attack-'+effect.element;
    comet.setAttribute('aria-hidden','true');
    source.append(comet);
    setTimeout(()=>{delete actor.dataset.cue;delete actor.dataset.riderCue;comet.remove();},485-age);
  }
  setTimeout(()=>{
    if(!field.isConnected||document.hidden)return;
    defender.dataset.contact=effect.blocked?'block':'hit';
    burst(target,effect.element);
    floatText(target,effect.damage?'−'+Math.round(effect.damage):'Block',effect.critical?'critical':'damage');
  },Math.max(0,190-age));
  setTimeout(()=>{
    delete field.dataset.impact;
    delete defender.dataset.contact;
    for(const node of target.querySelectorAll('.pt-impact,.pt-impact-text'))node.remove();
  },Math.max(0,730-age));
}
