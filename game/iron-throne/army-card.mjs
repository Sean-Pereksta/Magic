import { BUILDINGS, FORMATIONS, UNITS } from './data.mjs';
import { kingdom, sizeOf, strength, treaty } from './core.mjs';
import { armyName } from './army-organization.mjs';
import { boardingSummary } from './naval-ui.mjs';
import { generalArmyControls } from './command-ui.mjs';
import { portraitStyle } from './court-portraits.mjs';
import { esc } from './expansion-ui.mjs';

// Sheet coordinates are independent of the order in a saved army's unit map.
const portraits=[
  'levy','archer','cavalry','spearman',
  'menAtArms','heavyInfantry','veteranArcher','crossbow',
  'scout','lightCavalry','knight',null,
  'siege','ram','catapult','trebuchet'
];

export function troopTiles(units){
  const roster=portraits.filter(id=>id&&units[id]>0);
  if(!roster.length)return '';
  return `<ul class="company-roster${roster.length>3?' many':''}" aria-label="Troops by type">${roster.map(id=>{
    const index=portraits.indexOf(id),name=UNITS[id].name,count=units[id];
    return `<li class="company" aria-label="${esc(count)} ${esc(name)}">
      <span class="company-portrait" aria-hidden="true" style="background-position:${index%4*100/3}% ${Math.floor(index/4)*100/3}%"></span>
      <b class="company-count">${esc(count)}x</b><span class="company-type">${esc(name)}</span>
    </li>`;
  }).join('')}</ul>`;
}

function currentOrder(s,a,own){
  if(a.embarkOrder)return boardingSummary(s,a);
  if(a.order==='ranged')return `Firing on ships at ${a.target} at end of turn`;
  if(a.structureTarget)return `${a.order==='bombard'?'Bombarding':'Attacking'} ${BUILDINGS[a.structureTarget].name} at ${a.target}`;
  if(a.path?.length)return `Marching toward ${a.target} (${a.path.length} ${a.path.length===1?'hex':'hexes'})`;
  return own?'Holding position':'Observed here · orders unknown';
}

const marks={
  march:'M5 19 19 5M6 5h13v13',
  attack:'M4 3l4 1 12 12-4 4L4 8 4 3Zm10 16 5-5m-2 3 4 4M4 20l5-5m-5-1 5 5m5-11 4-4 3-1-1 4-4 4',
  hold:'M12 2 4 5v7c0 4 4 8 8 10 4-2 8-6 8-10V5L12 2Zm0 4v11'
};
function mark(key){
  return `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="2"><path d="${marks[key]}"/></svg>`;
}

function armyOrders(s,a,canMerge){
  const id=esc(a.id),formation=FORMATIONS[a.formation]||FORMATIONS.balanced;
  const command=a.legacyOrder||a.commandId||s.commanders?.roster?.some(g=>g.owner===a.owner);
  return `<div class="field-orders">
      <button class="primary" data-order="${id}">${mark('march')}March</button>
      <button data-attack-order="${id}" aria-label="Attack tile">${mark('attack')}Attack</button>
      <button data-hold="${id}">${a.embarkOrder?'Cancel boarding':mark('hold')+'Hold'}</button>
    </div>
    <div class="field-formation">
      <label>Formation<select data-formation="${id}">${Object.entries(FORMATIONS).map(([key,f])=>
        `<option value="${key}" ${formation===f?'selected':''}>${esc(f.name)}</option>`).join('')}</select></label>
      <p>${esc(formation.description)}</p>
    </div>
    <div class="field-organize">
      <button data-sort-army="${id}">Sort Army</button>
      <button data-quick-split="${id}">Quick Split</button>
      ${canMerge?'<button data-merge="true" aria-label="Combine armies here">Combine</button>':''}
    </div>
    ${command?`<div class="field-general">${generalArmyControls(s,a)}</div>`:''}`;
}

export function armyCards(s,armies,localHouse,selectedArmy){
  const canMerge=armies.filter(a=>a.owner===localHouse).length>1;
  return armies.map(a=>{
    const own=a.owner===localHouse,selected=a.id===selectedArmy;
    const house=kingdom(s,a.owner),name=own?armyName(a):a.name||house.name;
    const vassal=treaty(s,localHouse,a.owner,'vassalage');
    const choose=own&&!selected;
    const banner=`<span class="field-shield" aria-hidden="true" style='${portraitStyle(a.owner,s.cast?.byHouse?.[a.owner])}'></span>
      <span class="field-heading"><span class="field-house">${esc(house.name)}${vassal?' · Vassal':''}</span>
      <strong>${esc(name)}</strong></span>
      <span class="field-total"><b>${sizeOf(a)}</b> troops</span>`;
    return `<article class="army-card field-army${selected?' selected':''}" aria-label="${esc(name)}"${selected?' aria-current="true"':''}>
      ${choose?`<button class="field-banner" data-goto="${esc(a.tile)}" data-army="${esc(a.id)}" aria-label="Select ${esc(name)}">${banner}</button>`:`<div class="field-banner">${banner}</div>`}
      <div class="field-strength">
        <span>Strength <b>${Math.round(strength(a))}</b></span>
        ${own?`<span>Morale <b>${Math.round((a.morale??1)*100)}%</b></span><span>Retreats <b>${a.retreats||0}</b></span>`:''}
      </div>
      ${troopTiles(a.units)}
      <div class="field-status">${esc(currentOrder(s,a,own))}</div>
      ${a.boardingNotice?`<p class="fine negative">${esc(a.boardingNotice)}</p>`:''}
      ${own?armyOrders(s,a,canMerge):`<button class="full" data-talk="${esc(a.owner)}">Speak to ruler</button>`}
    </article>`;
  }).join('');
}

