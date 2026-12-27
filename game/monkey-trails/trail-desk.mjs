import {career} from './trail-ledger.mjs';
import {localEvents,lampHint} from './local-events.mjs';
import {destinationNames} from './journeys.mjs';
import {PAINTINGS} from './path-art.mjs';
import {scenery} from './paint-walk.mjs';
import {collectIcon,enamel} from './paint.mjs';
import {inventorySprite} from './item-art.mjs';

const seed=(n,short=false)=>`<b class="pt-seeds">${enamel('sun')}${n}${short?'':' sun seed'+(n===1?'':'s')}</b>`;
const icon=(i,size='')=>collectIcon(i,'craft',size);
const material=i=>destinationNames[i][2];
const stampCount=bits=>[1,2,4].filter(x=>bits&x).length;
const allowed=s=>['camp','trail'].includes(s.run.phase);
const progress=(n,total)=>`<span class="pt-goal-meter"><i style="width:${Math.min(100,n/total*100)}%"></i></span>`;

export function walkNav(s){
  const d=career(s),ready=d.cards.filter(c=>c.complete).length,events=localEvents(s).reduce((n,r)=>n+r.waiting,0);
  return `<div class="pt-trail-nav" aria-label="Trail activities">${[
    ['events','Events','pearl',events],['challenges','Challenges','album',ready],['roots','Legacy','legacy',d.seeds]
  ].map(([id,label,key,count])=>`<button type="button" data-action="trail-desk" data-id="${id}">${enamel(key)}<span>${label}</span>${count?`<b>${count}</b>`:''}</button>`).join('')}</div>`;
}
export function evergreenLink(s){
  const d=career(s);
  return `<button class="pt-pin-strip pt-root-link" data-action="trail-desk" data-id="roots">${enamel('legacy')}<span><b>Evergreen upgrades · Rank ${d.rank.toLocaleString()}</b><small>${d.seeds} sun seeds available · No final rank</small></span><strong>›</strong></button>`;
}
function orders(d){
  return `<p>These challenges wait for you. Finish one to earn seeds and reveal the next. You can swap an unfinished challenge for free.</p>
    <div class="pt-orders">${d.cards.map(c=>`<article class="pt-order ${c.complete?'is-ready':''}">
    <div class="pt-quest-row">${enamel(c.icon)}<div><small>${c.title} · ${1+c.step}</small><h3>${c.name}</h3></div>${seed(c.reward,true)}</div>
    ${c.objectives.map(g=>`<div class="pt-quest-line"><span>${g.label}</span><b>${g.count.toLocaleString()} / ${g.target.toLocaleString()}${g.suffix}</b></div>${progress(g.count,g.target)}`).join('')}
    <button class="wide ${c.complete?'pt-gold':''}" data-action="contract-${c.complete?'collect':'review'}" data-id="${c.index}" data-step="${c.step}">${c.complete?'Claim '+c.reward+' sun seeds':'Swap challenge'}</button>
    </article>`).join('')}</div>`;
}
export function reviewSwap(c){
  return `<section class="pt-book"><span class="eyebrow">${c.title}</span><h2>Swap “${c.name}”?</h2><p>Progress on this card will reset. Your other two challenges will keep their progress.</p>
  <div class="pt-makers"><button class="pt-gold" data-action="contract-skip" data-id="${c.index}" data-step="${c.step}">Swap</button><button data-action="trail-desk" data-id="challenges">Keep it</button></div></section>`;
}
function roots(d){
  return `<p>These ranks never run out. Upgrades activate on the next expedition. Earn seeds from wins, visits, local events and challenges.</p>
  <div class="pt-root-tree">${d.roots.map(r=>`<article class="pt-order">
    <div class="pt-quest-row">${enamel(r.icon)}<div><small>Rank ${r.rank.toLocaleString()}${r.active!==r.rank?' · '+r.active+' active':''}</small><h3>${r.name}</h3></div></div>
    <div class="pt-upgrade-effect"><b>+${r.current} → +${r.next}</b> ${r.label}</div>
    <button class="wide ${r.cost<=d.seeds?'pt-gold':''}" data-action="root-buy" data-id="${r.id}" data-rank="${r.rank}" ${d.seeds<r.cost?'disabled':''}>${r.cost>d.seeds?'Need '+(r.cost-d.seeds)+' more':'Grow'} · ${r.cost} seeds</button>
  </article>`).join('')}</div>
  <p>Fractional fruit and materials carry over. Your current expedition keeps the bonuses you started with.</p>
  <button class="wide" data-action="legacy-open">Spend Trail Wisdom →</button>`;
}
function events(s){
  const rows=localEvents(s),n=rows.reduce((a,b)=>a+stampCount(b.won),0);
  return `<p>${n} / 39 stories solved. Each destination gift opens a local event. Play when you’re stopped and ready. Unplayed events wait here.</p>
  <div class="pt-event-list">${rows.sort((a,b)=>Number(!!b.waiting)-Number(!!a.waiting)||a.index-b.index).map(r=>`<button class="pt-local-event" data-action="${r.waiting?'local-start':'journey'}" data-id="${r.id}" ${r.waiting&&!allowed(s)?'disabled':''}>
    <span class="pt-scene-thumb" style='${scenery(PAINTINGS[r.index])}'>${collectIcon(r.index)}</span>
    <span><small>${r.place} · ${stampCount(r.won)} / 3</small><b>${r.title}</b><small>${r.waiting?r.game+' · '+r.waiting+' ready':r.region}</small></span><strong>›</strong>
  </button>`).join('')}</div>`;
}
export function trailDesk(s,id='events',receipt=''){
  const d=career(s);
  return `<section class="pt-book pt-ledger">
  <div class="pt-hero-scene pt-${id}"><div><span>${id==='roots'?'PERMANENT LEGACY':id==='challenges'?d.claimed+' COMPLETED':'DESTINATION STORIES'}</span>
  <h2>${id==='roots'?'Evergreen grove':id==='challenges'?'Challenge board':'Local events'}</h2>${seed(d.seeds)}</div></div>
  <div class="pt-switch">${[['events','Events'],['challenges','Challenges'],['roots','Legacy']].map(([k,label])=>`<button data-action="trail-desk" data-id="${k}" aria-pressed="${k===id}">${label}</button>`).join('')}</div>
  ${receipt?`<p class="pt-earned" role="status">${receipt}</p>`:''}
  ${id==='roots'?roots(d):id==='challenges'?orders(d):events(s)}</section>`;
}

function puzzleBody(g){
  if(g.kind==='m'){
    return `<p>Match the pairs. Turn over any two cards to see what’s underneath.</p>
     <div class="pt-puzzle-cards" style="--cols:${g.cards.length/2}">${g.cards.map((value,i)=>{
       const found=g.found.includes(i),open=found||g.open.includes(i)||g.assisted;
       return `<button data-action="local-play" data-id="${i}" class="${found?'paired':open?'open':''}" aria-label="Card ${i+1}${open?' '+material(value):''}" ${found?'disabled':''}>${open?icon(value):enamel('leaf')}</button>`;
     }).join('')}</div>
     <p>${g.found.length/2} / ${g.cards.length/2} pairs</p>`;
  }
  if(g.kind==='e'){
    const shown=g.showNotes;
    return `<p>${shown?'Remember the symbols from left to right.':'Tap the symbols in the same order. You can look again.'}</p>
    <div class="pt-notes" aria-label="Echo sequence">${g.notes.map((n,i)=>`<span class="${i<g.progress?'heard':''}">${shown||i<g.progress?icon(g.symbols[n]):'?'}</span>`).join('')}</div>
    ${shown?'<button data-action="local-notes" class="wide pt-gold">Start the echo</button>':`<div class="pt-puzzle-cards" style="--cols:4">${g.symbols.map((n,i)=>`<button data-action="local-play" data-id="${i}" aria-label="${material(n)}">${icon(n)}</button>`).join('')}</div>`}`;
  }
  if(g.kind==='l'){
    const help=g.assisted?lampHint(g.lights):-1;
    return `<p>Light all the lanterns. Each tap flips that light and its neighbors.</p>
    <div class="pt-puzzle-cards pt-lights" style="--cols:${g.lights.length}">${g.lights.map((v,i)=>`<button data-action="local-play" data-id="${i}" aria-label="Lantern ${i+1}${v?' on':' off'}" aria-pressed="${v}" class="${v?'lit':''} ${help===i?'hint':''}">${inventorySprite('relic3',60)}</button>`).join('')}</div>
    <p>${g.lights.filter(Boolean).length} / ${g.lights.length} lit ${help>=0?' · Tap lantern '+(help+1):''}</p>`;
  }
  const target=g.total-g.added;
  return `<p>Bring the offering to exactly ${g.total} units. You can use each piece more than once.</p>
   <div class="pt-quest-line"><strong>${g.added} / ${g.total}</strong><b>${target} left</b></div>
   ${progress(g.added,g.total)}
   <div class="pt-puzzle-cards" style="--cols:4">${g.weights.map((w,i)=>`<button data-action="local-play" data-id="${i}" ${w>target?'disabled':''} class="${g.assisted&&w===Math.max(...g.weights.filter(n=>n<=target))?'hint':''}">${icon(g.symbols[i])}<b>+${w}</b></button>`).join('')}</div>`;
}
export function renderPuzzle(g){
 return `<section class="pt-book pt-minigame">
  <div class="pt-window" style='${scenery(PAINTINGS[g.index])}'><span>${g.place} · ${g.game}</span><h2>${g.title}</h2></div>
  <p>${g.story}</p>${puzzleBody(g)}
  <div class="pt-response" role="status">${g.message||'Prize · 1 '+g.material+' and '+(g.won&(1<<g.task)?1:3)+' sun seeds'}</div>
  <div class="pt-makers">
    <button data-action="local-hint">${g.kind==='e'?'See pattern':g.kind==='m'?'Peek':'Hint'}</button>
    <button data-action="local-retry">Restart</button>
  </div><button class="pt-link" data-action="trail-desk" data-id="events">‹ Back to events</button>
 </section>`;
}
export function eventPrize(p){
  return `<section class="pt-book pt-crafted"><span class="eyebrow">${p.first?'NEW STORY SOLVED':'STORY COMPLETE'}</span>
   <div class="pt-treasure">${collectIcon(p.index,'medals','pt-huge')}</div><h2>${p.title}</h2>
   <p>+1 ${p.material}</p>${seed(p.seeds)}
   <div class="pt-makers">${p.more?`<button class="pt-gold" data-action="local-start" data-id="${p.id}">Play next</button>`:''}
   <button data-action="trail-desk" data-id="events">All events</button><button data-action="close-dialog">Done</button></div></section>`;
}
