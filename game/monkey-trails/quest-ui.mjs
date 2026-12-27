import {LANDS} from './lands.mjs';
import {RELICS} from './workshop.mjs';
import {bookLink} from './chronicle-ui.mjs';
import {inventorySprite} from './item-art.mjs';
import {questBoard,describePrize} from './quest-board.mjs';
import {discoverableLocations} from './living-world.mjs';
import {speciesMinimumFeet} from './regional-adventures.mjs';
import {enamel,collectIcon} from './paint.mjs';
import {scenery} from './paint-walk.mjs';
import {PAINTINGS} from './path-art.mjs';

const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c]);
const clamp=x=>Math.min(100,Math.max(0,Number(x)||0));
const rank=t=>t.ready?4:t.tracked?3:t.kind==='chapter'?2:1;
const sortRows=(a,b)=>rank(b)-rank(a)||b.percent-a.percent;
const completed=b=>b.ready.length;
const num=(n,s)=>n+' '+s+(n===1?'':'s');
const action=(a,id,title,opt='')=>`<button type="button" data-action="${a}" data-id="${esc(id)}" ${opt}>${title}</button>`;
const badge=(kind)=>({chapter:'legacy',challenge:'shield',side:'boot',milestone:'sun',contract:'leaf',journal:'album',basket:'fruit'})[kind];
const slots=['Quests','Places','Trail'];
const summary=b=>{
  if(completed(b))return num(completed(b),'reward')+' ready';
  if(b.journey.waiting)return 'Choose a visit reward';
  if(b.event?.waiting)return 'Local event ready';
  const target=b.tasks.filter(t=>!t.claimed).sort(sortRows)[0];
  return target?(target.tracked?'Pinned · ':'')+target.title:b.land.name;
};
export function quickBoard(s){
  const b=questBoard(s),available=b.ready.length+b.journey.waiting+(b.event?.waiting||0);
  return `<button type="button" class="pt-quest-entry" data-action="quest-board" data-id="${b.land.id}" aria-label="Quests and rewards · ${esc(summary(b))}">
    ${enamel('legacy')}<span><strong>Quests</strong><small>${esc(summary(b))}</small></span>
    <b>${available?`<i>${available}</i>`:''} ›</b></button>`;
}

const findClaim={challenge:'challenge-claim',chapter:'adventure-claim',side:'sidequest-claim',milestone:'world-achievement-claim'};
const findTrack={challenge:'challenge-track',chapter:'adventure-track',side:'world-pin'};
function card(s,b,t){
  const key=`data-quest-key="${esc(t.key)}"`;
  const idAttr=t.kind==='challenge'?` data-challenge-id="${esc(t.id)}"`:t.kind==='chapter'?` data-adventure-id="${esc(t.id)}"`:t.kind==='side'?` data-world-quest="${esc(t.id)}"`:'';
  const progress=t.claimed?'Collected':t.ready?'Ready':t.progress;
  const track=['challenge','chapter','side','journal'].includes(t.kind);
  const atGuardian=t.guardian&&b.here&&s.run.phase==='trail'&&s.run.distance/.3048+1e-6>=speciesMinimumFeet(b.story.guardian);
  const button= t.ready||t.claimed?
    action(findClaim[t.kind]||'board-claim',t.id,t.claimed?'Claimed':'Claim',`data-board-op="claim" class="${t.claimed?'':'pt-gold'}" ${key} ${!b.available||t.claimed?'disabled':''}`):
    atGuardian?action('guardian-begin',b.land.id,'Fight','class="pt-gold"'):
    track?action(findTrack[t.kind]||'board-track',t.id,t.tracked?'Pinned':'Pin',`data-board-op="track" aria-pressed="${t.tracked}" ${key}`):
    t.kind==='contract'?action('contract-review',t.id,'Swap',`data-step="${t.step}"`):'';
  return `<article class="pt-quest-card ${t.kind==='challenge'?'region-challenge':''} ${t.claimed?'is-claimed':t.ready?'is-ready':''}"${idAttr}>
     <div class="pt-q-main">
       <div class="pt-q-flag"><span>${enamel(badge(t.kind))}${t.tag}</span><b>${esc(progress)}</b></div>
       <strong>${esc(t.title)}</strong>
       ${t.ready||t.claimed?'':`<span class="pt-q-bar" role="progressbar" aria-label="${esc(t.title)}" aria-valuemin="0" aria-valuenow="${Math.floor(clamp(t.percent))}" aria-valuemax="100" aria-valuetext="${esc(t.progress)}"><i style="width:${clamp(t.percent)}%"></i></span>`}
       ${t.reward?`<small>${esc(t.reward)}</small>`:''}
     </div>
     <div class="pt-q-actions">${button}</div>
     ${!t.claimed&&!t.ready&&t.detail?`<details data-row-detail="${esc(t.key)}"><summary>How to finish</summary><p>${esc(t.detail)}</p></details>`:''}
  </article>`;
}

function visit(b){
  const j=b.journey,game=b.event;
  if(!j.waiting&&!game?.waiting)return '';
  return `<div class="pt-quest-choices">
   ${j.waiting?`<article>${collectIcon(j.index)}<div><strong>${esc(j.pending.name)}</strong><small>${j.pending.goal} · ${num(j.waiting,'visit')}</small></div>
    ${action('journey',j.id,'Choose',`class="pt-gold" ${b.available?'':'disabled'}`)}</article>`:''}
   ${game?.waiting?`<article>${enamel('sun')}<div><strong>${esc(game.game)}</strong><small>${num(game.waiting,'local event')} ready</small></div>
    ${action('local-start',game.id,'Play',b.available?'':'disabled')}</article>`:''}
  </div>`;
}
function questList(s,b,rows){
  const open=rows.filter(t=>!t.ready&&!t.claimed).sort(sortRows);
  const done=rows.filter(t=>t.claimed);
  return `<div class="pt-board-list">${open.map(t=>card(s,b,t)).join('')||'<p>All current goals complete.</p>'}
    ${done.length?`<details class="pt-q-fold" data-row-detail="finished"><summary>Collected · ${done.length}</summary>${done.map(t=>card(s,b,t)).join('')}</details>`:''}
  </div>`;
}
function stories(s,b){
  if(!b.stories.length)return '';
  return `<h3>Local stories</h3>${b.stories.map(q=>{
    const x=q.step,started=q.pinned&&b.here;
    const task=q.done?q.ending:!q.unlocked?'Complete the earlier story to unlock this one.':x?.text||'';
    const enable=b.available&&b.here&&q.unlocked&&!q.done;
    const step=started&&x?.choices?x.choices.map((choice,i)=>action('deep-choice',i,esc(choice),`data-story="${q.id}" data-stage="${q.stage}" ${!enable||x.kind==='camp'&&s.run.phase!=='camp'?'disabled':''}`)).join(''):
      started&&x?.kind==='pace'&&!s.run.pace?action('deep-pace','','Start timed run',enable?'':'disabled'):
      started&&['block','interrupt'].includes(x?.kind)?action('deep-guardian','','Challenge guardian',s.run.phase==='trail'?'':'disabled'):
      !started&&enable?action('deep-pin',q.id,'Start tracking',`data-story="${q.id}"`):'';
    return `<article class="pt-q-story"><span class="eyebrow">${q.done?'COMPLETE':q.pinned?'TRACKED':'STORY'} · ${q.stage} / ${q.steps.length}</span>
    <strong>${esc(q.name)}</strong><p>${esc(task)}${x?.goal>1?' · '+Math.floor(q.count)+' / '+x.goal:''}</p>
    ${step?`<div>${step}</div>`:''}</article>`;
  }).join('')}`;
}
function places(s,b){
  const available=discoverableLocations(b.land.id),{event,journey}=b;
  return `<section class="pt-q-places">
   <h3>Current route</h3>
   <article class="pt-q-story"><strong>${esc(journey.where===journey.goal?journey.goal:journey.where+' → '+journey.goal)}</strong>
     <p>${journey.left} ft left · ${journey.claimed} visits · ${journey.stock} ${journey.material}</p>
     <div>${action('journey',b.land.id,'Visit rewards')}${action('stamp-book','','Trail stamps')}</div>
   </article>
   ${!event?.waiting?`<p>${esc(event?.game)} unlocks with your next visit.</p>`:''}
   <h3>Special destinations</h3>
   ${b.places.map(site=>{
     const label=site.ready?'Review reward':site.arrived?'Visit':site.pinned?'Pinned':'View';
     const info=site.ready?'Check the cost and reward':site.arrived?'You’ve arrived':site.safeRoute?Math.ceil(site.approachRemaining/.3048)+' ft left':Math.ceil(site.distance)+' m away';
     return `<article class="pt-q-site">${enamel('map')}<div><strong>${esc(site.name)}</strong><small>${info}</small></div>${action('world-location-open',site.id,label)}</article>`;
   }).join('')||'<p>Explore another 1,500–3,500 ft for a chance to discover a site. Every site offers a flexible route.</p>'}
   <details class="pt-q-fold" data-row-detail="sites"><summary>Possible finds · ${available.length}</summary>
     ${available.map(site=>`<p><b>${esc(site.name)}</b><br>${esc(site.description)}</p>`).join('')}
   </details>
   ${stories(s,b)}
   <div class="pt-q-links">${action('deep-journal','','All stories')}${action('deep-hunts','','Mythic hunts')}</div>
  </section>`;
}
function storyMap(b){
  const {story}=b;
  return `<details class="pt-q-fold" data-row-detail="chapter"><summary>${esc(story.title)} · ${story.steps.filter(x=>x.claimed).length} / ${story.steps.length}</summary>
     <p>${esc(story.story)} Finish all chapters to earn ${esc(story.keepsake)}.</p>
     <ol>${story.steps.map(row=>`<li>${esc(row.title)} ${row.claimed?'✓':row.active?'· Now':''}</li>`).join('')}</ol>
   </details>`;
}

export function receiptSummary(receipts){
  const total={fruit:0,seeds:0,items:{},essence:{},gear:[]},other=[];
  for(const row of receipts){
    const g=row.grant||{};
    total.fruit+=g.fruit||0;
    total.seeds+=g.seeds||0;
    for(const family of ['items','essence'])for(const [id,n] of Object.entries(g[family]||{})){
      total[family][id]=(total[family][id]||0)+n;
    }
    if(g.gear)total.gear.push(...(Array.isArray(g.gear)?g.gear:[g.gear]));
    if(g.cosmetic)other.push('Regional keepsake');
    if(g.decoration)other.push(row.reward);
  }
  return [describePrize(total),...other].filter(Boolean).join(' · ');
}

export function boardRoom(s,b,tab='quests',receipts=[],art=''){
  const region=b.land.id,icon=LANDS.findIndex(l=>l.id===region),rewards=completed(b);
  const tabs=slots.map((label,i)=>{
    const key=label.toLowerCase(),count=i===0?b.tasks.filter(t=>!t.claimed&&!t.ready).length:i===1?b.places.length+b.stories.filter(q=>!q.done&&q.unlocked).length:b.trail.filter(t=>!t.claimed&&!t.ready).length;
    return action('board-tab',key,label+(count?' · '+count:''),`aria-pressed="${tab===key}"`);
  }).join('');
  return `<section class="pt-book pt-board" data-region-board="${region}">
   <div class="pt-q-banner" style='${scenery(PAINTINGS[icon])}'>
    <div><span class="eyebrow">${b.here?'HERE NOW':'REGION GUIDE'}</span><h2>${esc(b.land.name)}</h2></div>
    <span>${collectIcon(icon)}</span>
   </div>
   <div class="pt-q-switch">
     ${action('lands','','‹ All regions','class="land-back"')}
     ${action('land-select',region,b.here?'Back to the trail':'Visit '+esc(b.land.name),b.available?'':'disabled')}
   </div>
   ${receipts.length?`<section role="status" class="pt-q-receipts"><strong>✓ ${num(receipts.length,'reward')} collected</strong><small>${esc(receiptSummary(receipts))}</small></section>`:''}
   ${rewards?`<aside class="pt-q-claims">
     <div>${enamel('sun')}<b>${num(rewards,'reward')} ready</b>
     ${rewards>1?action('board-all',region,'Claim all',`class="pt-gold" ${!b.available?'disabled':''}`):''}</div>
     ${b.ready.slice(0,3).map(t=>card(s,b,t)).join('')}${rewards>3?`<details class="pt-q-fold" data-row-detail="more-rewards"><summary>${rewards-3} more ready</summary>${b.ready.slice(3).map(t=>card(s,b,t)).join('')}</details>`:''}
   </aside>`:''}
   ${visit(b)}
   <div class="pt-q-tabs" role="group" aria-label="Quest board sections">${tabs}</div>
   ${tab==='places'?places(s,b):tab==='trail'?
     `<p>These goals count across all regions.</p>${questList(s,b,b.trail)}<div class="pt-q-links">${action('trail-desk','challenges','All challenges')}${action('adventure-journal','','Journal')}</div>`:
     `${bookLink(s,region)}${questList(s,b,b.tasks)}${storyMap(b)}`}
   <details class="pt-q-fold pt-q-land" data-row-detail="land"><summary>About ${esc(b.land.name)}</summary>
   ${art?`<div class="land-preview-art">${art}</div>`:''}
   <p>${esc(b.land.description)} · ${esc(b.land.landmark)}</p></details>
  </section>`;
}

function tile(land,index,b,distance){
  const ready=b?.tasks.filter(t=>t.ready).length||0;
  const visits=b?.journey.waiting||0,events=b?.event?.waiting||0;
  const note=ready?num(ready,'reward')+' ready':visits?num(visits,'visit')+' saved':events?num(events,'event')+' ready':
    b?b.journey.goal:land.label;
  const status=b?.here?'You’re here':b?'Visit':'Opens at '+distance(land.unlock);
  return action('lands-preview',land.id,
    `<span class="land-thumb" style='${scenery(PAINTINGS[index])}'>
      <span class="land-tile-status">${esc(status)}</span>
     </span>
     <strong>${esc(land.name)}</strong>
     <span class="pt-atlas-note">${esc(note)}</span>`,
    `class="land-tile ${b?.here?'is-current ':''}${b?'is-unlocked':'is-locked'} ${ready||visits||events?'has-prizes':''}" ${b?.here?'aria-current="location"':''}`);
}

export function atlas(s,p,distance){
  const opened=new Map(p.unlocked.map(land=>[land.id,questBoard(s,land.id)]));
  const trail=opened.get(p.activeId)?.trail.filter(t=>t.ready).length||0;
  return `<section class="pt-book pt-atlas" data-distance="${Math.floor(p.totalDistance)}">
    <header>${enamel('map')}<div><span class="eyebrow">${s.mode==='practice'?'PRACTICE · ':''}${distance(p.totalDistance)} WALKED</span><h2>Regions</h2></div></header>
    <div class="pt-atlas-head"><b>${opened.size} of ${LANDS.length} open</b>
      ${action('quest-board',p.activeId,trail?num(trail,'trail reward')+' ready ›':'Trail goals ›','data-section="trail" class="pt-link"')}</div>
    <div class="land-atlas">${LANDS.map((l,i)=>tile(l,i,opened.get(l.id),distance)).join('')}</div>
   </section>`;
}

export function lockedRegion(s,p,land,distance,progress){
  const i=LANDS.indexOf(land),b=questBoard(s,land.id),j=b.journey;
  return `<section class="pt-book pt-atlas pt-atlas-preview">
    <div class="pt-q-banner" style='${scenery(PAINTINGS[i])}'>
      <div><span class="eyebrow">${esc(land.label)} · PREVIEW</span><h2>${esc(land.name)}</h2></div>
      ${collectIcon(i)}
    </div>
    <div class="pt-q-switch">${action('lands','','‹ All regions','class="land-back"')}${action('close-dialog','','Keep walking')}</div>
    <div class="pt-q-story">
      <strong class="land-unlock-copy">Opens at ${distance(land.unlock)} total walking</strong>
      <div class="region-unlock-progress" data-region-unlock-progress="${land.id}">${progress}</div>
    </div>
    <p>${esc(land.description)}</p>
    <h3>What you’ll find</h3>
    <article>${enamel('map')}<div><strong>${esc(j.goal)}</strong><small>First visit · ${esc(j.task)}</small></div></article>
    <article>${inventorySprite(RELICS[i].id,52)}<div><strong>${esc(RELICS[i].name)}</strong><small>Forge with ${esc(j.material)}</small></div></article>
    <article>${enamel('legacy')}<div><strong>${esc(b.story.title)}</strong><small>${num(b.story.steps.length,'scene')} · ${esc(b.story.keepsake)}</small></div></article>
    <article>${enamel('sun')}<div><strong>${esc(b.event.game)}</strong><small>Local event</small></div></article>
   </section>`;
}
