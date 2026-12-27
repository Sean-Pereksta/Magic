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
    return (action.side==='player'?'You':'Rival')+' · '+name+(action.hit?' −'+action.hit.damage:'')+(status?' '+status:'');
  }).join('   /   ');
}

function updateBars(fighter,unit){
  if(!unit)return;
  for(const [i,bar] of [...fighter.querySelectorAll('.meter')].slice(0,2).entries()){
    const n=Math.max(0,Math.round(i===0?unit.hp:unit.energy));
    const max=Number(bar.getAttribute('aria-valuemax'))||1;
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
      const svg=f.querySelector('.pt-battler .monkey-art');
      if(svg)svg.dataset.state='idle';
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
      caption.textContent=(side?'Rival':'You')+' · '+name;
      actor.dataset.cue=mode;
      const actorArt=actors[side].querySelector('.monkey-art');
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
