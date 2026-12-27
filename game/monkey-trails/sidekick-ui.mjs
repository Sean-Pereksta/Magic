// Rendering is read-only. A carrier and its passenger always keep separate
// identities, poses and equipment, including while sharing the same HP pool.
import * as C from './core.mjs';
import * as D from './deep-journal.mjs';
import * as Pair from './sidekicks.mjs';
import {hosts,deepSpecies} from './deep-roster.mjs';
import {LANDS} from './lands.mjs';
import {portrait} from './art.mjs';
import {enamel} from './paint.mjs';
import {equipmentMoveCost} from './equipment-battle.mjs';
const esc=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c]);
const title=p=>esc(Pair.label(p));
const names=['Base','Awakened','Elder','Ascendant'];
const accent=p=>C.ELEMENTS[p.mastery||p.types?.[0]]?.color||'#ffe397';

export function duo(h,r,options={}){
  if(!r)return portrait(h,options);
  const pose=options.state==='walk'?'idle':options.state;
  return `<span class="pt-duo" role="img" aria-label="${title(h)} carrying ${title(r)}" data-ride-host="${esc(h.species)}" data-ride-id="${esc(r.id)}" style="--pair-color:${accent(r)}">
    <span class="pt-carrier" aria-hidden="true">${portrait(h,options)}</span>
    <span class="pt-seat" aria-hidden="true">
      <svg class="pt-perch" viewBox="0 0 94 42" width="94" height="42" fill="none">
        <path d="M7 3Q39 11 87 1L76 14Q71 32 52 38L30 32Q17 28 12 13Z" stroke="#4a2918" stroke-width="4" fill="#ad4022"/>
        <path d="M13 8Q46 20 83 6L65 26L51 35L28 28Z" stroke="#ffdb71" stroke-width="3" fill="#166757"/>
        <path d="M29 14L48 26L69 13M8 7Q41 16 85 5" stroke="#ffe8a1" stroke-width="3"/>
        <path d="M48 15L58 23L51 34L39 24Z" fill="var(--pair-color)" stroke="#ffc149" stroke-width="3"/>
      </svg>
      <span class="pt-passenger">${portrait(r,{...options,state:pose||'idle'})}</span>
    </span>
  </span>`;
}
export function traveling(s,p,options){
  return duo(p,p?.id&&s?.collection?.[p.id]===p&&D.rider(s,p),options);
}
export function teamButton(s){
  const carriers=Pair.carriers(s),n=carriers.filter(h=>D.rider(s,h)).length;
  const msg=!carriers.length?'Try all '+Pair.speciesIds.length+' riders':n?n+' of '+carriers.length+' paired':'Choose a partner';
  return `<button type="button" class="pt-pair-open" data-action="deep-pairs">${enamel('wraps')}<b>Sidekicks</b><span>${msg} ›</span></button>`;
}
const pick=(field,value,body,on,extra='')=>`<button type="button" data-action="pair-select" data-field="${field}" data-id="${esc(value)}" aria-pressed="${!!on}" ${extra}>${body}</button>`;
const opts=(rows,value)=>rows.map(([id,label])=>`<option value="${esc(id)}" ${value===id?'selected':''}>${esc(label)}</option>`).join('');
const types=p=>`<span class="pt-pair-types">${p.types.map(t=>`<i style="--affinity:${C.ELEMENTS[t].color}">${C.ELEMENTS[t].name}</i>`).join('')}</span>`;
function gallery(s,v){
  const list=v.demo?hosts.map(id=>Pair.previewMonkey(id,v.stage)):Pair.carriers(s);
  return `<div class="pt-pair-hosts" role="group" aria-label="Choose a carrier">${list.map(h=>pick('host',h.id,`${portrait(h)}<span>${title(h)}</span>`,v.host===h.id)).join('')}</div>`;
}
export function grid(s,v){
  const {total,rows,page,pages}=Pair.candidates(s,v),now=s.meta.deep?.pairs||{};
  const cards=rows.map(r=>{
    const carrier=!v.demo&&Object.keys(now).find(id=>now[id]===r.id);
    const status=carrier===v.host?'Paired':carrier?'Riding':v.demo?'#'+String(C.SPECIES[r.species].number).padStart(3,'0'):'Lv '+r.level;
    return pick('rider',r.id,`<span class="pt-rider-art">${portrait(r)}</span><span class="pt-rider-name">${title(r)}</span><small>${status} · ${r.hp} HP</small>`,v.selected===r.id,`style="--gem:${accent(r)}"`);
  });
  return `<div class="pt-rider-grid">${cards.join('')||`<p>${v.query||v.filter!=='all'?'No matches. Try a different element or name.':'Your conscious reserves will appear here.'}</p>`}</div>
    <div class="pt-pair-pages">${pages>1?pick('page',page-1,'‹',false,'aria-label="Previous sidekicks" '+(!page?'disabled':'')):''}<small role="status">${total?((page*Pair.slotCount+1)+'–'+(page*Pair.slotCount+rows.length)+' of '+total+' sidekicks'):'0 results'}</small>${pages>1?pick('page',page+1,'›',false,'aria-label="Next sidekicks" '+(page+1===pages?'disabled':'')):''}</div>`;
}
function showcase(h,r,pose){
  return `<div class="pt-pair-stage" data-mode="${pose}" data-home="${esc(h.species)}">
    <span class="pt-pair-companions">${duo(h,r)}</span>
    <span class="pt-pair-dust" aria-hidden="true"></span>
  </div>`;
}
function summary(s,v,d){
  const {h,selected:r,current,from,health,baseline}=d;
  const delta=health.max-baseline.max;
  const place=LANDS.find(x=>x.id===deepSpecies.find(row=>row.id===h.species)?.region);
  return `<div class="pt-pair-overlook" aria-live="polite">
    ${showcase(h,r,v.pose)}
    <div class="pt-pair-facts">
      <strong>${title(h)}${r?' <i>+</i> '+title(r):''}</strong>
      ${r?types(r):''}
      <b>${health.now} / ${health.max} HP</b>
      <span>${v.demo?'Shared health':delta?`${delta>0?'+':''}${delta} max HP`:current?.id===r?.id&&r?'Paired now':'Shared health'}</span>
      ${v.demo?`<small>Find ${title(h)} in ${esc(place?.name)}</small>`:r?`<small>${title(r)} · Lv ${r.level} · ${Pair.pairStats(s,r).atk} ATK</small>`:''}
    </div></div>
    <div class="pt-pair-poses">${[['idle','Rest'],['walk','Walk'],['battle','Attack']].map(([k,label])=>pick('pose',k,label,v.pose===k)).join('')}</div>
    <p class="pt-pair-tip">${enamel('punch')}<span>${Pair.carrierHint[h.species]}</span></p>
    ${v.demo?`<div class="pt-pair-forms" role="group" aria-label="Preview both forms">${names.map((x,i)=>pick('stage',i,x,v.stage===i)).join('')}</div>`:''}`;
}
function footer(s,v,d){
  if(v.demo)return `<p class="pt-pair-guide">This is a preview. To pair your crew, bring a carrier into your lineup and choose a conscious reserve at camp or before walking.</p>`;
  const {current,old,from,canSave,locked,h,selected}=d;
  const button=from?'Move '+title(selected):!canSave&&current?'Paired':old?'Swap sidekick':'Pair up';
  return `<footer class="pt-pair-save">
    ${locked?`<small>${esc(locked)}</small>`:''}
    ${from?`<small>${title(selected)} will leave ${title(s.collection[from])} and ride with ${title(h)}.</small>`:''}
    ${old&&selected?.id!==old&&s.collection[old]?`<small>${title(s.collection[old])} returns to your reserves.</small>`:''}
    <div>${old?`<button data-action="pair-remove" data-old="${esc(old)}" ${!Pair.setup(s)?'disabled':''}>Unpair ${title(s.collection[old])}</button>`:''}
    <button class="pt-gold" data-action="deep-attach" data-id="${esc(h.id)}" data-old="${esc(old)}" data-from="${esc(from)}" ${canSave?'':'disabled'}>${button}</button></div>
  </footer>`;
}
export function room(s,v){
  const d=Pair.pairData(s,v),own=Pair.carriers(s).length>0;
  return `<section class="pt-book pt-pair-room">
    <span class="eyebrow">TRAIL CREW · ${v.demo?'PREVIEW':'PAIR SETUP'}</span>
    <div class="pt-pair-heading"><h2>Sidekicks</h2>
      ${own?pick('mode',v.demo?'owned':'demo',v.demo?'My team ›':'Try all pairs ›',false):'<small>Try any pair</small>'}
    </div>
    ${gallery(s,v)}
    ${summary(s,v,d)}
    <div class="pt-pair-filters">
      <input type="search" maxlength="40" aria-label="Find a sidekick" placeholder="Search riders" data-pair-search value="${esc(v.query)}">
      <select data-pair-filter="filter" aria-label="Rider element">${opts([['all','Types'],...Object.entries(C.ELEMENTS).map(([id,m])=>[id,m.name])],v.filter)}</select>
      <select data-pair-filter="sort" aria-label="Sort riders by">${opts([['guide','Guide'],['hp','HP'],['level','Level'],['power','Attack']],v.sort)}</select>
    </div>
    <div data-pair-grid>${grid(s,v)}</div>
    ${footer(s,v,d)}
  </section>`;
}
function target(s,actor,r,move,key,preferred){
  const list=[...s.run.party.map(id=>s.collection[id]),r].filter(p=>p.hp>0);
  const selected=list.some(p=>p.id===preferred)?preferred:actor.id;
  return `<label ${!move?.healTarget?'hidden':''}>${title(actor)} helps
    <select id="${key}-ally">${opts(list.map(p=>[p.id,Pair.label(p)+' · '+p.hp+' HP']),selected)}</select>
  </label>`;
}
export function turn(s,move,technique='',preferred='',targets={}){
  const h=s.run.monkey,r=D.rider(s,h),b=s.run.battle,m=C.MOVES[move];
  if(!r||!b||!m)throw Error('Select a pair in battle.');
  const list=r.loadout.map(id=>{
    const ability=C.MOVES[id],cost=equipmentMoveCost(b,r,ability),usable=C.moveAvailable(b,r,id)&&r.energy>=cost;
    const note=Pair.bonus(m,ability),wait=Math.max(0,(r.cooldowns[id]||0)-b.round);
    return {id,ability,cost,usable,note,wait};
  });
  return pairedControls({h,r,m,move,list,round:b.round,technique,preferred,
    help:(actor,ability,key)=>target(s,actor,r,ability,key,targets[key])});
}

// Both the live expedition and the clockwork hall preview the same choices.
// The caller owns the available moves, target roster and commit operation.
export function pairedControls({h,r,m,move,list,round,technique='',preferred='',help,practice=false}){
  const active=list.find(row=>row.usable&&row.id===preferred)||list.find(row=>row.usable&&row.note)||list.find(row=>row.usable);
  const cards=list.map(row=>{
    const {id,ability:a,cost,usable,note,wait}=row;
    const label=!usable?wait?'Ready in '+wait:r.energy<cost?'Needs '+cost+' energy':'Unavailable':note||a.type&&C.ELEMENTS[a.type]?.name||'Basic';
    return `<button type="button" data-action="${practice?'practice-pair-move':'pair-move'}" data-id="${esc(id)}" aria-pressed="${row===active}" ${usable?'':'disabled'}>
      <span>${enamel(a.guard||a.shield?'shield':a.heal||a.healTarget?'tonic':a.signature?'sun':'punch')}<b>${esc(a.name)}</b></span>
      <small>${esc(label)}${usable?' · '+cost+' EN':''}</small>
    </button>`;
  }).join('');
  return `<section class="pt-book pt-pair-turn" data-host-move="${esc(move)}" data-technique="${esc(technique)}">
    <span class="eyebrow">ROUND ${round} · PAIRED TURN</span>
    <h2>One turn, two moves</h2>
    <div class="pt-pair-overlook">
      ${showcase(h,r,'idle')}
      <div class="pt-pair-facts">
        <span>1 · ${title(h)}</span><strong>${esc(m.name)}</strong>
        <span>2 · ${title(r)}</span><strong>${active?esc(active.ability.name):'Rest'}</strong>
      </div>
    </div>
    ${help(h,m,'host')}
    <h3>${title(r)} <small>${r.energy} energy</small></h3>
    <input type="hidden" id="rider-move" value="${esc(active?.id||'')}">
    <div class="pt-pair-abilities">${cards}</div>
    ${help(r,active?.ability,'rider')}
    <p class="pt-pair-tip" aria-live="polite">${enamel(active?.note?'sun':'album')}<span>${active?`${active.note?`<b>${active.note}</b> · `:''}${esc(active.ability.desc||active.ability.name)}`:'No sidekick move is available. Switch companions or use an item.'}</span></p>
    <button type="button" class="pt-gold pt-pair-go" data-action="${practice?'practice-pair-send':technique?'deep-technique':'deep-turn'}" data-id="${esc(technique||move)}" ${!active?'disabled':''}>Confirm both abilities</button>
  </section>`;
}
