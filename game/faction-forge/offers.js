import {draftCardPresentation} from './drafting.js';
import {COMBO_BY_ID,comboStatus} from './combos.js';
import {evolutionFor} from './evolutions.js';
import {draftStrategy} from './strategy.js';
import {decorateRarity,rarityLabel} from './rarity.js';
import {painting} from './painting.js';

const roman=['','I','II','III'];
const escape=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const icons={
  troop:'M12 2L21 6V11Q21 18 12 22Q3 18 3 11V6ZM8 11H16M12 7V15',
  combo:'M13 2L4 14H11L10 22L20 9H13Z',
  upgrade:'M4 12L12 4L20 12M4 20L12 12L20 20',
  evolution:'M12 2L15 9L22 12L15 15L12 22L9 15L2 12L9 9Z',
  double:'M3 3H16V16H3ZM8 16V21H21V8H16',
  tactic:'M5 21V3H20L17 8L20 13H5',
  relic:'M3 7L8 2H16L21 7L12 22ZM3 7H21M8 2L12 22L16 2',
  formation:'M12 2L16 6L12 10L8 6ZM6 11L10 15L6 19L2 15ZM18 11L22 15L18 19L14 15Z',
  detail:'M3 4Q8 2 12 5Q16 2 21 4V20Q16 18 12 21Q8 18 3 20ZM12 5V21',
  target:'M21 12A9 9 0 1 0 3 12A9 9 0 1 0 21 12M12 1V7M12 17V23M1 12H7M17 12H23',
  play:'M6 4V20L20 12Z',arrow:'M4 12H20M14 6L20 12L14 18'
};
const icon=key=>`<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${icons[key]||icons.evolution}"/></svg>`;
const labels={troop:'Recruit',combo:'Enhance',upgrade:'Upgrade',evolution:'Specialize',double:'Double',tactic:'Take tactic',formation:'Deploy',relic:'Equip'};
const own=(ctx,key)=>ctx.roster.find(r=>r.type===key&&r.count>0);
const joinNames=(keys,ctx)=>keys.map(key=>ctx.troops[key].name).join(' + ');
const shownLevel=combo=>combo?.level?roman[combo.level]:'—';
const levelGains={
 'thunderclap':'Shockwave damage 2 → 3. Enemies are held for 370 ms.',
 'static-tempest':'Chain damage 2 → 3, hitting up to four enemies.',
 'lightning-echo':'Echo damage 1 → 2, hitting up to three enemies.',
 'arcane-fortress':'Golem shield 2 → 3 for three seconds.',
 'blood-chain':'Corrosive blast damage 2 → 3.',
 'underground-detonation':'Blast damage 2 → 3 near an ambush.',
 'plague-explosion':'Initial damage 1 → 2 before the toxic cloud.',
 'brood-detonation':'The Matron can summon an extra Hell Spawn.',
 'predators-feast':'Maximum healing 2 → 3 HP.',
 'guided-barrage':'Blast damage 2 → 3, hitting up to three enemies.',
 'suppression-bombardment':'Secondary blast damage 2 → 3.',
 'electromagnetic-barrage':'Pulse damage 2 → 3, ignoring armor.',
 'fortified-artillery':'Charged strike damage 3 → 4.',
 'precision-execution':'Rail follow-up damage 2 → 3, hitting up to two enemies.'
};

function appearance(o,ctx,key,before){
  const rank=(!before&&o.key===key?o.resultingRank:own(ctx,key)?.lvl)||1;
  const evolution=rank>1&&((!before&&o.key===key&&o.card.path)||ctx.evolutions[key]||'a')||undefined;
  const active=ctx.comboEnhancements.filter(id=>COMBO_BY_ID[id]?.units.includes(key));
  if(!before&&o.combo&&!active.includes(o.combo.id))active.push(o.combo.id);
  return {type:key,lvl:rank,battleRank:rank,forgeTier:ctx.tiers[key]||1,evolution,comboEnhancements:active};
}
function assess(unit,ctx){
  return draftStrategy({...ctx,key:unit.type,rank:unit.lvl,tier:unit.forgeTier,evolution:unit.evolution});
}

export function describeOffer(card,ctx){
  const kind=card.type==='special'?card.special:card.type;
  const combo=kind==='combo'&&COMBO_BY_ID[card.key];
  const meta=draftCardPresentation(card,ctx.roster,ctx);
  const {key,currentRank,resultingRank,comboPreview}=meta;
  const troop=ctx.troops[key];
  const count=own(ctx,key)?.count||0;
  const o={...meta,card,kind,combo,units:combo?.units||(troop?[key]:[]),action:labels[kind]||'Choose',
    title:troop?.name||card.name,label:kind,tag:'',summary:card.desc,note:'',count};
  if(!troop){
    o.label={formation:'Formation',relic:'Army relic',tactic:'Tactic'}[kind]||'Special';
    o.tag={formation:'Deployment',relic:'Army',tactic:'Opening'}[kind];
    o.note={formation:'Replaces your current formation',relic:'Applies to your army',tactic:'Triggers at the start of battle'}[kind];
    return o;
  }
  o.after=appearance(o,ctx,key,false);
  o.strategy=assess(o.after,ctx);
  const path=evolutionFor(key,o.after.evolution);
  o.label=o.strategy.role;
  o.tag=`Rank ${roman[resultingRank]}`;
  o.summary=o.strategy.strength;
  if(combo){
    const prev=comboStatus(ctx.roster,ctx.faction,ctx.comboEnhancements).find(c=>c.id===combo.id);
    const next=comboPreview.find(c=>c.id===combo.id);
    o.title=combo.name;
    o.label='Combo';
    o.summary=combo.description;
    o.tag=next?.enhances?`${shownLevel(prev)} → ${shownLevel(next)}`:`Level ${shownLevel(prev)}`;
    o.note=joinNames(combo.units,ctx);
    o.gain=next?.enhances?levelGains[combo.id]:'Already boosted by your troops’ ranks. The seal guarantees at least level II.';
  }else if(kind==='upgrade'||kind==='evolution'){
    o.label=kind==='evolution'?'Specialization':'Rank upgrade';
    o.summary=path?.description||o.improvement;
    o.note=path?.name;
    if(currentRank!==resultingRank)o.tag=`${roman[currentRank]} → ${roman[resultingRank]}`;
    if(kind==='upgrade'&&resultingRank===3&&ctx.legendary[key]){
      o.summary=ctx.legendary[key].desc;
      o.note=ctx.legendary[key].name;
    }
  }else if(kind==='double'){
    o.tag=`${count} → ${count*2}`;
    o.note='Double your deployed copies';
  }else{
    const unlock=comboPreview.find(c=>c.unlocks);
    const plus=o.strategy.strong.find(r=>r.inRoster&&!o.strategy.weak.some(w=>w.key===r.key&&w.bonus>0));
    const risk=o.strategy.weak.find(r=>r.inRoster);
    if(unlock){o.note='Unlocks '+unlock.name;o.link=true;}
    else if(plus){o.note=plus.bonus>0?`+${plus.bonus}% vs ${plus.name}`:plus.reason;o.favorable=true;}
    else if(risk){o.note='Watch for '+risk.name;o.risk=true;}
    else o.note=troop.role==='back'?'Back line':'Front line';
    if(count)o.action='Add copy';
  }
  return o;
}

function artwork(o){
  if(!o.units.length)return `<div class="ff-sigil">${icon(o.kind)}</div>`;
  return `<div class="ff-mural" data-size="${o.units.length}">${o.units.map(painting).join('')}</div>`;
}
function cardMarkup(o,index){
  return `<article class="card ff-offer" data-kind="${escape(o.kind)}" data-index="${index}">
    <div class="ff-window">${artwork(o)}</div>
    <div class="ff-brief">
      <div class="ff-kicker"><span>${icon(o.kind)}${escape(o.label)}</span><b>${escape(o.tag)}</b></div>
      <h3>${escape(o.title)}</h3>
      <p>${escape(o.summary)}</p>
      <div class="ff-insight ${o.link?'linked':o.risk?'risk':o.favorable?'favorable':''}">${icon(o.link?'combo':o.kind==='troop'?'target':o.kind)}<span>${escape(o.note)}</span>${o.kind==='troop'&&o.count?`<small>×${o.count} owned</small>`:''}</div>
    </div>
    <div class="ff-offer-actions">
      <button type="button" data-pick aria-label="${escape(o.action+' '+o.title)}">${escape(o.action)} ${icon('arrow')}</button>
      <button type="button" class="cardInfoBtn" aria-haspopup="dialog" aria-label="Details for ${escape(o.title)}">${icon('detail')} Details</button>
    </div>
  </article>`;
}

let current,dialog;
function inspectBoard(open){
  document.getElementById('viewport')?.classList.toggle('ff-board-only',open);
  const toggle=document.getElementById('ffBoardToggle');
  if(toggle){
    toggle.textContent=open?'Back to cards':'View board';
    toggle.setAttribute('aria-pressed',String(open));
  }
}
function returnToDraft(e){
  if(e.key==='Escape'&&document.getElementById('viewport')?.classList.contains('ff-board-only')){
    inspectBoard(false);
    document.getElementById('ffBoardToggle')?.focus();
  }
}
export function clearOffers(row){
  if(!current)return;
  closeDossier(false);
  inspectBoard(false);
  document.removeEventListener('keydown',returnToDraft);
  current=null;
  row.onclick=null;
  row.classList.remove('ff-drafting');
  row.replaceChildren();
  row.style.display='none';
  document.getElementById('counterGuideModal').style.display='none';
}
export function renderOffers(row,ctx){
  const {troops,legendary,...data}=ctx;
  const signature=JSON.stringify(data);
  // Network snapshots and clock updates must not reset the comparison or steal focus.
  if(current?.signature===signature)return;
  clearOffers(row);
  const draft=current={signature,ctx,row,busy:false};
  const offers=ctx.pack.map(card=>describeOffer(card,ctx));
  row.classList.add('ff-drafting');
  row.style.display='flex';
  row.innerHTML=`<div class="ff-draft-layout">
    <header><span class="ff-draft-progress">${ctx.phase==='loser-bonus'?'Bonus pick':`Pick ${ctx.pick+1} <em>/ 3</em>`}</span>
      <h2>Choose a reinforcement</h2>
      <button type="button" data-guide>${icon('detail')} Strategy guide</button>
    </header>
    <section class="ff-offers" aria-label="Draft choices">${offers.map(cardMarkup).join('')}</section>
  </div>`;
  row.querySelectorAll('.ff-offer').forEach((node,i)=>{
    const offer=offers[i];
    const key=offer.key||offer.card.key;
    if(!rarityLabel(key))return;
    decorateRarity(node,key);
    const tag=document.createElement('span');
    tag.className='ff-rarity-chip';tag.textContent=rarityLabel(key);
    node.querySelector('.ff-window').append(tag);
  });
  const toggle=document.getElementById('ffBoardToggle');
  if(toggle)toggle.onclick=()=>inspectBoard(toggle.getAttribute('aria-pressed')!=='true');
  document.addEventListener('keydown',returnToDraft);
  row.scrollTop=0;
  const pick=async index=>{
    if(current!==draft||draft.busy)return;
    draft.busy=true;
    closeDossier(false);
    try{await ctx.choose(index);}finally{draft.busy=false;}
  };
  row.onclick=event=>{
    if(event.target.closest('[data-guide]'))return ctx.guide();
    const card=event.target.closest('.ff-offer');
    if(!card)return;
    const index=Number(card.dataset.index);
    const info=event.target.closest('.cardInfoBtn');
    if(info){event.stopPropagation();openDossier(offers[index],ctx,info,()=>pick(index));}
    else pick(index);
  };
}

function stats(strategy,previous){
  return `<div class="ff-numbers">${[['hp','Health'],['dmg','Attack'],['armor','Armor'],['range','Range']].map(([key,title])=>{
    const val=strategy.stats[key],prev=previous?.stats[key];
    return `<div><small>${title}</small><strong>${prev!=null&&prev!==val?`<s>${prev}</s> `:''}${val}</strong></div>`;
  }).join('')}</div>`;
}
function matchGuide(s){
  return `<div class="ff-guide-lines">${[
    ['Strengths',s.strong,s.strength],
    ['Weaknesses',s.weak,s.weakness],
    ['Resists',s.resists,s.resistance]
  ].map(([label,cases,why])=>`<div><b>${label}</b><div>${escape(why)}
    ${cases.length?`<div class="ff-examples">${cases.slice(0,2).map(c=>`<button type="button" data-compare="${escape(c.key)}" title="${escape(c.reason)}">${c.saved?'Block '+c.saved+' from ':c.bonus>0?(cases===s.strong?'Deal +':'Take +')+c.bonus+'% '+(cases===s.strong?'to ':'from '):(cases===s.strong?'Counters ':'Watch for ')}${escape(c.name)}</button>`).join('')}</div>`:''}
    </div></div>`).join('')}</div>`;
}
const signed=value=>(value>0?'+':'')+value+'%';
function damageLine(title,hit){
  const modifiers=[
    hit.bonus&&signed(hit.bonus)+' '+(hit.reason||'counter'),
    hit.penetration&&hit.penetration+'% penetration',
    hit.armorPierce&&'Pierces '+hit.armorPierce+' armor',
    hit.blocked&&hit.blocked+' blocked'
  ].filter(Boolean);
  return `<div><b>${title} <strong>${hit.damage}</strong></b><span>${escape(modifiers.join(' · ')||hit.reason||'Standard hit')}</span></div>`;
}
function showMatchup(panel,s,enemy){
  const m=s.matchups.find(m=>m.key===enemy)||s.matchups[0];
  panel.querySelector('select').value=m.key;
  const extra=[s.strong,s.weak].flat().filter(x=>x.key===m.key&&x.ability);
  panel.querySelector('.ff-projection').innerHTML=`
    <div class="ff-duel">${damageLine('Deal',m.outgoing)}${damageLine('Take',m.incoming)}</div>
    ${extra.map(x=>`<p>${s.weak.includes(x)?'Opponent':'Your troop'} · ${escape(x.reason)}</p>`).join('')}
    <small>Direct damage per hit after armor. Bonuses apply before rounding. Auras, temporary effects and follow-ups are excluded.</small>`;
}
function comparison(s){
  const entries=owned=>s.matchups.filter(m=>m.inRoster===owned).map(m=>`<option value="${escape(m.key)}">${escape(m.name)} · ${roman[m.rank]}${m.inRoster?' · Enemy':''}</option>`).join('');
  const known=entries(true);
  return `<section class="ff-matchup"><label>Compare with <select aria-label="Compare opponent">
    ${known?`<optgroup label="Enemy roster">${known}</optgroup>`:''}
    <optgroup label="Other troops at rank I">${entries(false)}</optgroup>
    </select></label><div class="ff-projection" aria-live="polite"></div></section>`;
}
function synergy(o,ctx,before){
  const active=before?comboStatus(ctx.roster,ctx.faction,ctx.comboEnhancements):[];
  const combos=o.combo?[o.combo]:o.comboPreview;
  return combos.map(next=>{
    const c=active.find(combo=>combo.id===next.id)||next;
    return `<div class="ff-synergy">
    <b>${escape(c.name)} · ${c.cooldown/1000}s cooldown</b>
    <span>${escape(joinNames(c.units,ctx))}</span>
    <p>${escape(c.description)} ${escape(o.combo&&!before?o.gain:c.unlocks?'This pick activates it.':c.missing?.length?'Needs '+joinNames(c.missing,ctx)+'.':'Level '+shownLevel(c)+'.')}</p>
    <p>Counterplay · ${escape(c.counterplay)}</p></div>`;
  }).join('');
}
function describeUnit(o,ctx,unit,s,previous,before){
  const path=unit.evolution&&evolutionFor(unit.type,unit.evolution);
  const ability=unit.lvl===3&&ctx.legendary[unit.type];
  return `<div class="ff-role">${escape(s.role)} · ${ctx.troops[unit.type].role==='back'?'Back line':'Front line'} · Rank ${roman[unit.lvl]}</div>
    ${stats(s,previous)}
    <div class="ff-advice">${escape(s.indirect||`Attacks every ${Number((s.stats.cd/1000).toFixed(2))}s.`)} ${escape(s.tactic)}</div>
    ${path?`<div class="ff-path"><b>${escape(path.name)}</b> · ${escape(path.description)} <span>${escape(path.tradeoff)}</span></div>`:''}
    ${ability?`<div class="ff-path"><b>${escape(ability.name)}</b> · ${escape(ability.desc)}</div>`:''}
    ${o.combo?synergy(o,ctx,before):''}
    ${matchGuide(s)}
    ${comparison(s)}
    ${!o.combo?synergy(o,ctx,before):''}`;
}

export function closeDossier(restore=true){
  if(!dialog)return;
  const {modal,body,viewer,trigger,keydown}=dialog;
  dialog=null;
  document.removeEventListener('keydown',keydown,true);
  modal.style.display='none';
  body.replaceChildren();
  modal.classList.remove('ff-dossier');
  current.row.inert=false;
  viewer?.dispose();
  if(restore&&trigger.isConnected)trigger.focus({preventScroll:true});
}
function openDossier(o,ctx,trigger,pick){
  closeDossier(false);
  const modal=document.getElementById('cardInfoModal'),body=document.getElementById('cardInfoBody');
  const d=dialog={trigger,modal,body,key:o.key,before:false};
  current.row.inert=true;
  modal.classList.add('ff-dossier');
  document.getElementById('cardInfoTitle').textContent=o.title;
  const switchable=['upgrade','evolution','combo'].includes(o.kind);
  const tabs=o.combo?`<div class="ff-switch">${o.units.map(key=>`<button type="button" data-member="${escape(key)}">${escape(ctx.troops[key].name)}</button>`).join('')}</div>`:'';
  body.innerHTML=`<div class="ff-dossier-grid">
    <div class="ff-showcase">
      ${tabs}
      <div class="ff-mini-stage">${artwork(o)}</div>
      ${switchable?`<div class="ff-switch"><button type="button" data-before="yes">Current</button><button type="button" data-before="no">After pick</button></div>`:''}
      <div class="ff-inspector-tools" hidden><span>Drag to rotate</span><button type="button" data-act>${icon('play')} Action</button></div>
    </div>
    <div class="ff-facts"></div>
    </div>
    <footer class="ff-offer-actions"><button type="button" data-back>Back to draft</button><button type="button" data-pick>${escape(o.action)} ${icon('arrow')}</button></footer>`;
  modal.style.display='flex';
  const panel=body.querySelector('.ff-facts'),stage=body.querySelector('.ff-mini-stage');
  const close=modal.querySelector('.cardInfoClose');
  close.focus({preventScroll:true});
  modal.querySelector('.cardInfoPanel').scrollTop=0;
  d.keydown=e=>{
    if(e.key==='Escape'){e.preventDefault();e.stopPropagation();closeDossier();return;}
    if(e.key!=='Tab')return;
    const controls=[...modal.querySelectorAll('button,select,canvas')].filter(el=>el.getClientRects().length);
    if(e.shiftKey&&document.activeElement===controls[0]){controls.at(-1).focus();e.preventDefault();}
    else if(!e.shiftKey&&document.activeElement===controls.at(-1)){controls[0].focus();e.preventDefault();}
  };
  document.addEventListener('keydown',d.keydown,true);
  body.querySelector('[data-pick]').onclick=pick;
  body.querySelector('[data-back]').onclick=()=>closeDossier();
  if(!o.units.length){
    panel.innerHTML=`<div class="ff-role">${escape(o.label)}</div><h3>${escape(o.summary)}</h3><p>${escape(o.note)}.</p>`;
    return;
  }
  function refresh(){
    body.querySelectorAll('[data-member]').forEach(el=>el.setAttribute('aria-pressed',String(el.dataset.member===d.key)));
    body.querySelectorAll('[data-before]').forEach(el=>el.setAttribute('aria-pressed',String((el.dataset.before==='yes')===d.before)));
    const unit=d.unit=appearance(o,ctx,d.key,d.before);
    const s=assess(unit,ctx);
    const prev=switchable&&!d.before?assess(appearance(o,ctx,d.key,true),ctx):null;
    if(d.viewer)d.viewer.choose(d.key,Math.max(unit.lvl,unit.forgeTier),unit);
    else stage.innerHTML=painting(d.key);
    panel.innerHTML=describeUnit(o,ctx,unit,s,prev,d.before);
    const update=key=>{d.enemy=key;showMatchup(panel,s,key);};
    const sample=[s.strong[0],s.weak[0],s.resists[0]].find(r=>r?.inRoster);
    update(d.enemy||sample?.key||s.matchups.find(m=>m.inRoster)?.key||s.strong[0]?.key||s.weak[0]?.key);
    panel.querySelector('select').onchange=e=>update(e.target.value);
    for(const button of panel.querySelectorAll('[data-compare]'))button.onclick=()=>{
      update(button.dataset.compare);
      panel.querySelector('.ff-matchup').scrollIntoView({block:'nearest'});
    };
  }
  refresh();
  body.querySelectorAll('[data-before]').forEach(el=>el.onclick=()=>{d.before=el.dataset.before==='yes';refresh();});
  body.querySelectorAll('[data-member]').forEach(el=>el.onclick=()=>{d.key=el.dataset.member;refresh();});
  body.querySelector('[data-act]').onclick=()=>d.viewer?.perform();
  import('./inspect.js').then(({inspect})=>{
    if(dialog!==d||!stage.isConnected)return;
    d.viewer=inspect(stage,ctx.troops,{compact:true});
    stage.querySelector('.ff-painting')?.remove();
    d.viewer.choose(d.key,Math.max(d.unit.lvl,d.unit.forgeTier),d.unit);
    body.querySelector('.ff-inspector-tools').hidden=false;
  }).catch(()=>{
    // The illustrated selection and matchup comparison work without WebGL.
    if(dialog===d){d.viewer?.dispose();d.viewer=null;stage.innerHTML=painting(d.key);}
  });
}

