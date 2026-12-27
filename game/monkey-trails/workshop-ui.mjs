import {SPECIES,ELEMENTS,ITEMS} from './data.mjs';
import {enamel,collectIcon} from './paint.mjs';
import {inventorySprite as icon} from './item-art.mjs';
import {RELICS,SUPPLIES,MAX_RELIC,recipe,pinnedRecipe,relicLabel} from './workshop.mjs';
import {journeyBook} from './journeys.mjs';

const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const title=p=>esc(p?.nickname||SPECIES[p?.species]?.name||'your companion');
const target=(s,id)=>s.collection[id]||s.run.monkey;
const region=(s,station)=>station||s.world?.activeLand;
const dots=level=>`<span class="pt-rank" aria-label="Rank ${level} of ${MAX_RELIC}">${Array.from({length:MAX_RELIC},(_,i)=>`<i class="${i<level?'lit':''}"></i>`).join('')}</span>`;
const ingredient=(x,n)=>`<li class="${x.have<x.need*n?'short':''}">${x.id==='material'?collectIcon(x.index,'craft'):enamel(x.id==='fruit'?'fruit':'pearl')}<span>${x.name}</span><strong>${x.have.toLocaleString()} / ${x.need*n}</strong></li>`;
const ownerHint=(s,row)=>row.owner?`Equipped by ${title(s.collection[row.owner])}`:row.level?'In your workshop':'Uncrafted';
const nextHint=r=>r.maxed?'Masterwork':r.gear?'Rank '+r.rank:'Make ×'+r.quantity;
const selector=(s,p)=>`data-monkey="${esc(p.id)}"`;

export function relicSlot(s,p){
  const relic=p?.trailRelic,def=RELICS.find(r=>r.id===relic?.id);
  const owned=Object.keys(s.meta.workshop?.entries||{}).length;
  return `<button class="pt-relic-slot" data-action="relic-slots" ${selector(s,p)}>
    ${def?icon(def.id,43):enamel('legacy')}
    <span><b>${def?def.name+' · R'+relic.level:'Regional relic'}</b>
    <small>${def?relicLabel(relic,p.types):owned?owned+' crafted · Choose a relic':'Earn materials on a walk and craft one'}</small></span>
    <strong>${def?'Change':owned?'Equip':'Craft'} ›</strong></button>`;
}
export function workshopHeader(s,p){
  const book=journeyBook(s),pin=pinnedRecipe(s),row=book.find(r=>r.id===s.world.activeLand)||book[0];
  const available=RELICS.map(x=>recipe(s,x.id,null,book)).filter(x=>x.ready);
  const highlight=pin||available[0]||recipe(s,RELICS[row.index].id,null,book);
  return `<section class="pt-workshop">
    <div class="pt-anvil"><div><span>REGIONAL CRAFTING</span><h2>Canopy workshop</h2>
      <p>${Object.keys(s.meta.workshop?.entries||{}).length} / ${RELICS.length} relics · ${book.reduce((n,r)=>n+r.stock,0)} stored</p></div></div>
    <div class="pt-workshop-actions">
    <button class="pt-feature" data-action="recipe" data-id="${highlight.id}" data-station="${highlight.row.id}" ${selector(s,p)}>
      ${icon(highlight.id,64)}
      <span><small>${pin?'Pinned recipe':highlight.ready?'Ready to craft':'From '+highlight.row.goal}</small>
      <b>${highlight.def.name}</b><small>${highlight.maxed?'Masterwork':highlight.ready?nextHint(highlight):highlight.row.material+' · '+highlight.row.stock+' / '+highlight.stock}</small></span>
      <strong>›</strong>
    </button>
    <div><button class="pt-gold" data-action="recipes" data-id="relics" ${selector(s,p)}>${enamel('album')}Recipes</button>
    <button data-action="recipes" data-id="supplies" ${selector(s,p)}>${enamel('tonic')}Supplies</button>
    <button data-action="mix-jump">${enamel('forge')}Mixer</button></div>
    </div></section>`;
}
export function pinnedStrip(s){
  const r=pinnedRecipe(s);
  if(!r)return '';
  return `<button class="pt-pin-strip" data-action="recipe" data-id="${r.id}" data-station="${r.row.id}">
    ${icon(r.id,38)}<span><b>${r.def.name}</b><small>${r.ready?'Ready to craft':r.reason}</small></span><strong>›</strong></button>`;
}

export function recipeBook(s,id='relics',monkeyId,station){
  const p=target(s,monkeyId),book=journeyBook(s),tab=id==='supplies'?id:'relics';
  const material=region(s,station),selected=book.find(x=>x.id===material)||book[0];
  const recipes=(tab==='relics'?RELICS:SUPPLIES).map(x=>recipe(s,x.id,material,book));
  const tabs=[['relics','Relics'],['supplies','Supplies']];
  return `<section class="pt-book">
    <span class="eyebrow">CANOPY WORKSHOP</span><h2>Recipe book</h2>
    <div class="pt-switch">${tabs.map(([key,name])=>`<button data-action="recipes" ${selector(s,p)} data-id="${key}" data-station="${selected.id}" aria-pressed="${tab===key}">${name}</button>`).join('')}</div>
    ${tab==='supplies'?`<label class="pt-station">Material to use<select data-workshop-station ${selector(s,p)}>${book.map(r=>`<option value="${r.id}" ${r.id===selected.id?'selected':''}>${r.material} × ${r.stock} · ${r.region}</option>`).join('')}</select></label>`:
    `<p>Craft one of each relic, then refine it up to rank 5. Relics and materials stay with you across expeditions.</p>`}
    <div class="pt-recipe-grid">${recipes.map(r=>`<button class="pt-recipe-card ${r.ready?'can-make':''}" data-action="recipe" data-id="${r.id}" ${selector(s,p)} data-station="${r.row.id}">
      ${icon(r.id,71)}<b>${r.def.name}</b>${r.gear?dots(r.level):''}
      <small>${r.maxed?'Masterwork':r.ready?'Ready · '+nextHint(r):r.row.material+' '+r.row.stock+' / '+r.stock}</small>
      ${r.pinned?'<i>Pinned</i>':''}
    </button>`).join('')}</div>
  </section>`;
}
export function recipeDetail(s,id,monkeyId,station,count=1){
  const p=target(s,monkeyId),plan=recipe(s,id,station);
  const {row,level,def,gear,rank,ingredients,ready,owner,sequence,maxed}=plan;
  const n=Math.max(1,Math.min(count,plan.canMake));
  const attrs=`data-id="${id}" data-station="${row.id}" ${selector(s,p)}`;
  const execute=`${attrs} data-count="${n}" data-sequence="${sequence}"`;
  const base=gear?relicLabel({id,level:rank}):'';
  const bonus=gear?relicLabel({id,level:rank},p.types):'';
  const handoff=owner&&owner!==p.id;
  return `<section class="pt-book">
   <button class="pt-link" data-action="recipes" data-id="${gear?'relics':'supplies'}" data-station="${row.id}" ${selector(s,p)}>‹ Recipe book</button>
   <div class="pt-recipe-hero">${icon(id,115)}<div><span class="eyebrow">${gear?row.region:'SUPPLIES'}</span>
   <h2>${def.name}</h2>${gear?dots(level):''}<p>${gear?ownerHint(s,plan):'In pack · '+(s.run.items[id]||0)}</p></div></div>
   ${gear?`<div class="pt-stats-pair"><div><small>Current</small><b>${level?relicLabel({id,level},p.types):'Uncrafted'}</b></div>
   <strong>→</strong><div><small>${nextHint(plan)}</small><b>${bonus}</b></div></div>
   <p class="pt-note">${title(p)} · ${ELEMENTS[def.element].name} affinity ${base===bonus?'grants +1 to the main stat':'included (+1)'}. Expedition battles only.</p>`:`<p>${esc(ITEMS[id].description||ITEMS[id].effect||ITEMS[id].name)}</p>`}
   ${!maxed?`<h3>Ingredients ${n>1?'× '+n:''}</h3>
    <ul class="pt-ingredients">${ingredients.map(x=>ingredient(x,n)).join('')}</ul>
    ${gear?'':`<div class="pt-count"><button data-action="recipe" ${attrs} data-count="${n-1}" ${n<=1?'disabled':''} aria-label="One fewer batch">−</button>
    <b>${n} ${n===1?'batch':'batches'} · ${n*plan.quantity} items</b>
    <button data-action="recipe" ${attrs} data-count="${n+1}" ${n>=plan.canMake?'disabled':''} aria-label="One more batch">+</button></div>`}
    ${!ready?`<p class="pt-hint">${plan.reason}. ${row.stock<plan.stock?'Visit '+row.goal+' in '+row.region+' for '+row.material+'.':''}</p>`:''}
    <div class="pt-makers">
      ${ready&&gear&&!handoff&&owner!==p.id?`<button class="pt-gold" data-action="make-and-fit" ${execute}>${level?'Refine':'Craft'} & equip ${title(p)}</button>`:''}
      <button ${ready&&(!gear||handoff||owner===p.id)?'class="pt-gold"':''} data-action="make-recipe" ${execute} ${ready?'':'disabled'}>${level?'Refine to rank '+rank:gear?'Craft relic':'Craft × '+plan.quantity*n}</button>
      <button data-action="pin-recipe" ${attrs} aria-pressed="${plan.pinned}">${plan.pinned?'Unpin':'Pin to walk'}</button>
    </div>`:'<p class="pt-hint">Masterwork · Fully refined</p>'}
    ${level?`<button class="pt-link" data-action="relic-slots" ${selector(s,p)}>Choose a relic for ${title(p)} →</button>`:''}
  </section>`;
}

export function relicMenu(s,monkeyId){
  const p=target(s,monkeyId),rows=RELICS.filter(r=>s.meta.workshop?.entries[r.id]);
  return `<section class="pt-book"><span class="eyebrow">EXPEDITION LOADOUT</span>
    <h2>Relics for ${title(p)}</h2>
    <p>Equip one relic alongside ordinary gear. A matching element adds one point to its main stat.</p>
    ${!rows.length?'<p class="pt-hint">Collect a destination gift, then turn its materials into your first relic.</p>':''}
    <div class="pt-relic-list">
    ${rows.map(row=>{
      const {level,owner}=s.meta.workshop.entries[row.id];
      const selected=owner===p.id,label=selected?'Remove':owner?'Move':'Equip';
      return `<button data-action="${selected?'relic-remove':owner?'relic-confirm':'relic-fit'}" data-id="${row.id}" ${selector(s,p)}>
        ${icon(row.id,54)}<span><b>${row.name} · R${level}</b><small>${relicLabel({id:row.id,level},p.types)}</small>
        ${owner?`<small>${selected?'Equipped':'With '+title(s.collection[owner])}</small>`:''}</span>
        <strong>${label}</strong>
      </button>`;
    }).join('')}</div>
    <button class="pt-gold wide" data-action="recipes" data-id="relics" ${selector(s,p)}>${enamel('forge')} Craft & refine</button>
  </section>`;
}
export function relicConfirmation(s,id,monkeyId){
  const p=target(s,monkeyId),r=recipe(s,id);
  return `<section class="pt-book">
   <div class="pt-recipe-hero">${icon(id,86)}<h2>Move ${r.def.name}?</h2></div>
   <p>${title(s.collection[r.owner])} will take it off. ${title(p)} will gain ${relicLabel({id,level:r.level},p.types)}. ${p.trailRelic?'The previous relic returns to your workshop.':''}</p>
   <div class="pt-makers"><button class="pt-gold" data-action="relic-fit" data-id="${id}" data-from="${esc(r.owner)}" ${selector(s,p)}>Move relic</button><button data-action="relic-slots" ${selector(s,p)}>Cancel</button></div>
  </section>`;
}
export function recipeResult(s,outcome,p){
  return `<section class="pt-book pt-crafted">
    <span class="eyebrow">${outcome.rank>1?'REFINED':'CRAFTED'}</span>
    <div class="pt-treasure">${icon(outcome.id,135)}</div>
    <h2>${outcome.name}${outcome.gear?'':' × '+outcome.quantity}</h2>
    ${outcome.gear?dots(outcome.rank):''}
    <p>${outcome.gear?outcome.owner?'Equipped by '+title(s.collection[outcome.owner])+' · '+relicLabel({id:outcome.id,level:outcome.rank},s.collection[outcome.owner].types):'Stored in your workshop.':'Added to your pack.'}</p>
    <div class="pt-makers">
    ${outcome.gear&&!outcome.owner?`<button data-action="relic-fit" ${selector(s,p)} data-id="${outcome.id}" class="pt-gold">Equip ${title(p)}</button>`:''}
    <button data-action="recipes" data-id="${outcome.gear?'relics':'supplies'}" ${selector(s,p)}>Recipe book</button>
    <button data-action="close-dialog">Done</button></div>
  </section>`;
}
