import {merchantOffer} from './campaign-replies.mjs';
import { troopPortrait } from './troop-portrait.mjs';
import { cityStyle } from './atlas.mjs';
import { courtFrame,drawCourtyard } from './courtyard.mjs';
import { sheetImage,standards } from './painted.mjs';
import { drawFrame, keepFrame, keepScale, wardFrame } from './keep.mjs';
import { tradeItems, itemText } from './trade-package.mjs';
import { knowledgeView } from './fog.mjs';
import { localHouseId } from './house-control.mjs';
import { structureHealth, structureMaximum } from './structures.mjs';
import { BUILDINGS, FORMATIONS, REGIONS, RESOURCES, UNITS } from './data.mjs';
import { ART, displayArtURL } from './asset-manifest.mjs';
import { buildCheck, economyProjection, findPath, kingdom, recruitCheck, recruitmentCost, settlements, treaty } from './core.mjs';
import { buildingLevel, buildingSpec, cityBenefits, constructionDuration, constructionSpec, fortMaximum, storageCapacity, tileProduction, wallMaximum } from './economy.mjs';
import { economicRelationship } from './living.mjs';
import { publicEconomy, tradeInfrastructure, tradeRoute } from './trade.mjs';
export const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const cost=c=>Object.entries(c).map(([r,n])=>`<i aria-hidden="true" class="trade-resource resource-${esc(r)} cost-art"></i> ${n} ${esc(r)}`).join(' · ');
export const art=(url,alt,cls='catalog-art')=>`<img class="${cls}" data-iron-art src="${esc(displayArtURL(url))}" alt="${esc(alt)}" loading="lazy">`;
const sections={kingdom:'Realm',trade:'Trade',construction:'Construction',army:'Recruit troops',battle:'Battle',diplomacy:'Diplomacy',treasury:'Treasury',great_projects:'Great projects'};
export const systemTitle=id=>`<div class="royal-heading ${esc(id)}"><i aria-hidden="true"></i>${esc(sections[id])}</div>`;
function cityBenefitText(level){const c=buildingSpec('city',level);return `+${c.growth} growth/turn · ${c.capacity} population capacity · +${c.food} food and +${c.gold} gold/turn before local bonuses · +${c.orders} kingdom build/recruit orders (8 total maximum).`;}
// Catalog thumbnails and the board use the same owner-specific cloth, even
// if the panel opens before the board has finished loading its textures.
const sheets=new Map();
const cataloguePaint={};
async function paintCourt(element,scale){
  const {styleName,level,owner,color,sigil,buildings}=element.dataset;
  const tier=Number(level),frame=courtFrame(styleName,tier);
  const tile={building:'city',levels:{city:tier}};
  for(const entry of (buildings||'').split(' ')){
    if(!entry)continue;
    const [id,n]=entry.split('=');
    if(!Object.hasOwn(BUILDINGS,id))continue;
    tile.levels[id]=Number(n);
    if(id==='wall')tile.walls=60;
    else tile[id]=true;
  }
  const names=[frame.sheet,'charges','banners',...(buildings?['guilds','districts','limestone']:[])];
  await Promise.all(names.map(async name=>{
    if(cataloguePaint[name])return;
    const image=sheetImage(name);
    try{await image.decode();}catch{return;}
    cataloguePaint[name]=image;
    if(name==='charges'||name==='banners')standards[name]=image;
  }));
  if(!element.isConnected)return true;
  if(!cataloguePaint[frame.sheet])return false;
  const canvas=document.createElement('canvas');canvas.width=canvas.height=240;
  const c=canvas.getContext('2d');c.imageSmoothingQuality='high';
  drawCourtyard(c,cataloguePaint,tile,styleName,120,236,190*scale,{color,sigil,id:owner});
  element.replaceChildren(canvas);
  return true;
}
if(globalThis.customElements&&!customElements.get('realm-landmark')){
  customElements.define('realm-landmark',class extends HTMLElement{
    async connectedCallback(){
      const {sheet,color,sigil}=this.dataset;
      const [cols,rows,index,scale]=this.dataset.frame.split(',').map(Number);
      if(this.dataset.styleName&&await paintCourt(this,scale))return;
      if(!sheets.has(sheet)){
        const image=new Image();
        image.src=new URL('./'+sheet+'.webp',import.meta.url).href;
        sheets.set(sheet,image);
      }
      const img=sheets.get(sheet);
      const paint=()=>{
        if(!this.isConnected||!img.naturalWidth)return;
        const canvas=document.createElement('canvas');
        canvas.width=canvas.height=208;
        const c=canvas.getContext('2d');
        c.imageSmoothingQuality='high';
        drawFrame(c,img,{sheet,cols,rows,index},104,206,204*scale,{color,sigil});
        this.replaceChildren(canvas);
      };
      if(img.complete)paint();
      else img.addEventListener('load',paint,{once:true});
    }
  });
}

function landmark(frame,name,house,cls='catalog-art',scale=1,keep=null){
  const {sheet,cols,rows,index}=frame;
  let details='';
  if(keep){
    const {style,level,t}=keep;
    const buildings=t.fog!=='visible'||t.knownCapital?'':Object.keys(BUILDINGS)
      .filter(id=>(BUILDINGS[id].settlement||id==='wall'&&t.walls>0)&&buildingLevel(t,id))
      .map(id=>id+'='+buildingLevel(t,id)).join(' ');
    details=` data-style-name="${style}" data-level="${level}" data-owner="${esc(house?.id)}" data-buildings="${esc(buildings)}"`;
  }
  return `<realm-landmark class="${cls} landmark-art" role="img" aria-label="${esc(name)}" data-sheet="${sheet}" data-frame="${cols},${rows},${index},${scale}" data-color="${esc(house?.color)}" data-sigil="${esc(house?.sigil)}"${details}></realm-landmark>`;
}

function structurePortrait(s,t,id,level,name){
  const frame=id==='city'?keepFrame(cityStyle(s.tiles,t),level):wardFrame(id);
  const keep=id==='city'?{t,style:cityStyle(s.tiles,t),level}:null;
  return frame?landmark(frame,name,s.kingdoms?.find(h=>h.id===t.owner),'catalog-art',1,keep):art(ART.structures[id][level],name);
}
export function keepProgression(s,t){
  if(t.building!=='city'||t.knownCapital||t.fog!=='visible')return '';
  const current=buildingLevel(t,'city'),style=cityStyle(s.tiles,t);
  const house=s.kingdoms?.find(h=>h.id===t.owner);
  const titles=['City','Chartered','Grand','Royal'];
  const cards=BUILDINGS.city.levels.map(spec=>{
    const level=spec.level,active=level===current;
    const status=active?'Current':level<current?'Built':t.project?.type==='city'&&t.project.level===level?'Building':level===current+1?'Next':'Future';
    return `<label class="keep-tier">
      <input type="radio" name="keep-level" value="${level}" ${active?'checked':''} aria-label="${esc(spec.name)}, level ${level}, ${status}">
      <span class="keep-face">${landmark(keepFrame(style,level),spec.name,house,'keep-mini',keepScale(level),{style,level,t})}
        <b>${titles[level-1]}</b><small>${status}</small></span>
      <span class="keep-effect"><strong>${esc(spec.name)} · Level ${level}</strong> ${cityBenefitText(level)}</span>
    </label>`;
  }).join('');
  return `<section class="keep-tiers" aria-label="Compare keep upgrades"><h3>${style} keep</h3><div class="keep-choices">${cards}</div></section>`;
}

export function buildingInspection(s,t){s=knowledgeView(s,localHouseId(s));t=s.tiles[t.id];if(t.fog!=='visible')return '';
  let html=`<p class="fine">${esc((s.regions?.[t.region]||REGIONS[t.region])?.name)} · ${esc((s.regions?.[t.region]||REGIONS[t.region])?.description)}</p>`;
  const output=tileProduction(t,t.owner);
  html+=Object.keys(BUILDINGS).filter(id=>buildingLevel(t,id)).map(id=>{const level=buildingLevel(t,id),b=BUILDINGS[id],spec=buildingSpec(id,level),next=constructionSpec(t,id,s,t.owner||localHouseId(s));return `<article class="realm-card inspection">${structurePortrait(s,t,id,level,spec.name)}<div><strong>${esc(spec.name)} · Level ${level}</strong><p class="fine">Durability ${structureHealth(t,id)} / ${structureMaximum(t,id)}</p>${Object.keys(b.yield||{}).length?`<p class="fine">${Object.keys(b.yield).map(r=>`+${output[r]} ${r}/turn`).join(' · ')}</p>`:''}${b.recipe?`<p class="fine">Per production batch: ${cost(b.recipe.input)} → ${cost(b.recipe.output)}. Level ${level}.</p>`:''}${id==='city'?`<p class="fine">${level-1} / 3 city upgrades · ${cityBenefitText(level)}</p>`:''}${id==='wall'?`<p class="fine">Integrity ${t.walls}/${wallMaximum(t)}</p>`:id==='fort'?`<p class="fine">Defensive integrity ${t.fortIntegrity??fortMaximum(t)}/${fortMaximum(t)}</p>`:''}${next?`<p class="fine">${next.repair?'Repair':esc(next.name)} · ${constructionDuration(s,t.owner||localHouseId(s),t,id,next)} turns · ${cost(next.cost)}</p>`:'<p class="fine">Maximum level</p>'}</div></article>`;}).join('');
  if(t.project){const p=t.project,spec=buildingSpec(p.type,p.level);html+=`<div class="realm-card inspection">${art(ART.construction[Math.min(2,Math.floor((1-p.remaining/p.total)*3))],'Under construction')}<div><strong>${esc(spec.name)} underway${p.repair?' · Repair':''}</strong><p>Turn ${p.total-p.remaining}/${p.total} · ${p.remaining} remaining</p><progress max="${p.total}" value="${p.total-p.remaining}"></progress><p class="fine">The completed tier stays active during an upgrade.</p></div></div>`;}
  const stalls=(t.owner===localHouseId(s)?economyProjection(s,t.owner).stalls:[]).filter(x=>x.tile===t.id);for(const x of stalls)html+=`<p class="negative">${x.type==='blockade'?'Naval blockade: fishing and harbor income suspended.':`${esc(BUILDINGS[x.type].name)} paused: needs ${cost(x.input)} per turn.`}</p>`;
  return html;
}
export function constructionBrowser(s,t){s=knowledgeView(s,localHouseId(s));t=s.tiles[t.id];if(t.fog!=='visible')return '';
 const owner=localHouseId(s),existing=Object.keys(BUILDINGS).some(id=>buildingLevel(t,id)>0);
 const options=Object.entries(BUILDINGS).map(([id,b])=>({id,b,why:buildCheck(s,owner,t.id,id)})).filter(({why})=>!existing||!why);
 const progression=keepProgression(s,t);
 if(!options.length)return progression+'<p class="fine">No construction options available here right now.</p>';
 const categories=['Economy','Trade','Military','Defense','Government','Great Projects'].filter(category=>options.some(({b})=>b.category===category));
 return `${systemTitle('construction')}${progression}<p class="fine">Select a project to start. Materials and one order are paid now. Upgrades activate after their final turn.</p>`+categories.map((category,index)=>`<details class="catalog-group" ${index===0?'open':''}><summary>${category}</summary>${category==='Great Projects'?systemTitle('great_projects'):''}<div class="build-list">${options.filter(({b})=>b.category===category).map(({id,b,why})=>{const spec=constructionSpec(t,id,s,t.owner||localHouseId(s)),level=spec?.level||buildingLevel(t,id)||1,turns=constructionDuration(s,t.owner||localHouseId(s),t,id,spec);return `<button class="build-card" data-build="${id}" ${why?'disabled':''} title="${esc(why||b.description)}">${structurePortrait(s,t,id,level,spec?.name||b.name)}<span class="build-title">${esc(spec?.name||b.name)} ${spec?.repair?'· Repair':`· ${level}`}</span><span class="build-cost">${spec?`${cost(spec.cost)} · ${turns} turns · Ready turn ${s.turn+turns}`:'Complete'}</span><span class="build-desc">${why?esc(why):benefits(id,level)}</span></button>`;}).join('')}</div></details>`).join('');
}
function benefits(id,level){const b=BUILDINGS[id];if(id==='city')return esc(`${level-1} / 3 city upgrades. ${cityBenefitText(level)}`);if(b.recipe)return `Manufactures ${cost(b.recipe.output)} per batch by consuming ${cost(b.recipe.input)}.`;if(b.yield)return `Production scales with level${['farm','mine','quarry','lumber','ranch'].includes(id)?' and deposit quality':''}. ${cost(b.yield)} base.`;const unlock=Object.values(UNITS).filter(u=>u.requires[id]===level&&!u.legacy).map(u=>u.name);return esc(unlock.length?`Unlocks ${unlock.join(', ')}.`:id==='storehouse'?`+${level*400} storage per resource.`:id==='fort'||id==='wall'?'Protects defending troops in proportion to remaining integrity. Assault now or bombard to reduce protection.':id==='road'?'Faster travel; contiguous roads increase trade capacity and remove transport fees.':id==='greatGranary'?'2,400 extra food storage; halves famine attrition.':id==='greatStable'?'Horse production and a morale boost when recruiting mounted troops.':id==='siegeFoundry'?'Reduces advanced siege recruitment material costs by 20%.':id==='envoyOffice'?`Shared dispatches and ambassadors; upper tiers add ${(level-1)*2} envoy movement.`:id==='watchtower'?`Reveals ${5+level} surrounding hexes continuously and adds ${level*15}% tower defense.`:b.description);}
export function musterBrowser(s,t){s=knowledgeView(s,localHouseId(s));t=s.tiles[t.id];if(t.fog!=='visible')return '';
 const owner=localHouseId(s),city=cityBenefits(t),options=Object.entries(UNITS).filter(([id,u])=>!u.legacy&&!recruitCheck(s,owner,t.id,id));
 return `${systemTitle('army')}${city?`<p class="fine">City level ${city.level} · +${city.orders} kingdom build/recruit orders per turn (8 maximum). Each muster uses one order and its normal population and materials.</p>`:''}${options.length?`<div class="build-list">${options.map(([id,u])=>{const bonus=u.family==='infantry'?Math.max(0,Math.min(kingdom(s,owner).population-u.count-20,buildingLevel(t,'barracks')-1)):0;return `<button class="build-card" data-recruit="${id}">${troopPortrait(id)}<span class="build-title">${u.count+bonus} ${u.name}</span><span class="build-cost">${cost(recruitmentCost(t,id,null,s,owner))}</span><span class="build-desc">${esc(u.description)}</span></button>`;}).join('')}</div>`:'<p class="fine">No troops can be recruited here right now.</p>'}`;
}
export function formationControl(a){return `<label>Formation<select data-formation="${a.id}">${Object.entries(FORMATIONS).map(([id,f])=>`<option value="${id}" ${a.formation===id?'selected':''}>${f.name}</option>`).join('')}</select></label><p class="fine">${esc(FORMATIONS[a.formation]?.description)} Morale ${Math.round(a.morale*100)}% · Retreats ${a.retreats||0}</p>`;}
export function tradePanel(s,selected=null){s=knowledgeView(s,localHouseId(s));
  const pending=s.commerce.offers.filter(o=>(o.to||'ashen')===localHouseId(s)&&o.status==='pending'&&o.expires>=s.turn),infra=tradeInfrastructure(s,localHouseId(s));
  let html=`${systemTitle('trade')}<p class="fine">${s.treaties.filter(t=>t.type==='recurring'&&t.parties.includes(localHouseId(s))&&t.expires>s.turn).length}/${infra.capacity} contracts. Outpost level ${infra.level}. Exact foreign stores remain private.</p>`;
  html+=pending.map(o=>merchantOffer(s,o,tradeRoute(s,localHouseId(s),o.from),kingdom(s,o.from).relations[localHouseId(s)].trust)).join('');
  const contracts=s.treaties.filter(t=>t.type==='recurring'&&t.parties.includes(localHouseId(s))&&t.expires>s.turn);
  html+=contracts.map(t=>{const other=t.parties.find(id=>id!==localHouseId(s)),route=tradeRoute(s,localHouseId(s),other),i=t.intent,relation=economicRelationship(s,localHouseId(s),other),from=route.path.length?s.tiles[route.path[0]]?.name:'No connection',to=route.path.length?s.tiles[route.path.at(-1)]?.name:kingdom(s,other).name;return `<div class="realm-card"><strong>${esc(from||'Outpost')} ↔ ${esc(to||kingdom(s,other).name)}</strong><p>Exports ${esc(itemText(tradeItems(i,t.payer===localHouseId(s)?'give':'receive')))} → Imports ${esc(itemText(tradeItems(i,t.payer===localHouseId(s)?'receive':'give')))} / turn</p><p class="fine">${esc(t.routeStatus||route.status)} · ${t.expires-s.turn} turns left · Transport ${i.tradeKind==='preferential'?0:route.fee||0} gold/turn · Supplier dependence ${relation.dependency}%</p>${t.disrupted?'<p class="negative">Disrupted. After three missed turns this contract ends.</p>':''}</div>`;}).join('');
  if(!pending.length&&!contracts.length)html+='<p class="fine">No incoming proposals or active supply contracts. Markets and outposts attract useful trade as shortages develop.</p>';
  return html;
}
export function commercialConnections(s,t){s=knowledgeView(s,localHouseId(s));t=s.tiles[t.id];if(t.fog!=='visible')return '';
 if(t.owner!==localHouseId(s)||!['city','town','tradeOutpost'].includes(t.building))return '';
 const base=['city','town'].includes(t.building)?t:settlements(s,localHouseId(s))[0];if(!base)return '';
 return `<div class="section-label">COMMERCIAL CONNECTIONS</div>`+settlements(s).filter(other=>other.id!==base.id&&(other.owner===localHouseId(s)||treaty(s,localHouseId(s),other.owner,'trade'))).map(other=>{
   const path=findPath(s,base.id,other.id,localHouseId(s),true);if(!path.length)return '';
   const level=Math.min(buildingLevel(base,'road'),...path.map(id=>buildingLevel(s.tiles[id],'road'))),income=(other.owner===localHouseId(s)?6:10)+buildingLevel(base,'market')*2+buildingLevel(base,'merchantGuild')*3+(level-1)*4;
   return `<article class="realm-card"><strong>${esc(base.name)} ↔ ${esc(other.name)}</strong><p class="fine">${level===3?'Royal Highway':'Connected road'} · ${income} gold / turn · ${path.length} hexes</p>${other.owner===localHouseId(s)&&level<3?`<button data-highway-from="${base.id}" data-highway-to="${other.id}">Review Royal Highway project</button>`:''}</article>`;
 }).join('');
}
export function economySummary(s){s=knowledgeView(s,localHouseId(s));const p=economyProjection(s,localHouseId(s));return `${systemTitle('treasury')}${p.food?`<article class="realm-card"><strong>Food Security: ${esc(p.food.status)}</strong><div class="stat-grid"><span>Production</span><b>+${p.food.production}</b><span>Consumption</span><b>−${p.food.consumption}</b><span>Net food / turn</span><b>${p.food.net>=0?'+':''}${p.food.net}</b><span>Population</span><b>−${p.food.population}</b><span>Armies</span><b>−${p.food.armies}</b><span>Settlements</span><b>−${p.food.settlements}</b><span>Ship crews</span><b>−${p.food.crews}</b></div><p class="fine">Surplus supports growth. Strained supplies slow growth; shortages stop it. Exhausted reserves cause famine.</p></article>`:''}<div class="stat-grid">${RESOURCES.map(r=>`<span>${r} storage</span><b>${kingdom(s,localHouseId(s)).resources[r]} / ${storageCapacity(s,localHouseId(s),r)}</b>`).join('')}</div>${p.stalls.length?`<p class="negative">${p.stalls.length} production sites are paused by missing inputs or blockades.</p>`:''}`;}
export function foreignEconomy(s,id){s=knowledgeView(s,localHouseId(s));if(kingdom(s,id).resourcesUnknown){const r=s.intelligence.reports.filter(r=>r.house===id&&r.mission==='economy').at(-1);return r?`<p class="fine">T${r.turn}: ${esc(r.text)}</p>`:'<p class="fine">Economy unknown · Gather intelligence or negotiate supplies.</p>';}const e=publicEconomy(s,id);return `<p class="fine">${esc(e.specialty)}<br>Seeking: ${e.imports.join(', ')||'No major shortages'} · Offering: ${e.exports.join(', ')||'No major surplus'}</p>`;}
export function rivalTurnReports(s){s=knowledgeView(s,localHouseId(s));
 const rounds=(s.strategy?.history||[]).slice().reverse();
 const place=id=>esc(s.tiles[id]?.name||id),action=a=>{
  if(a.kind==='build'||a.kind==='complete')return `${a.kind==='build'?'Started':'Completed'} ${esc(buildingSpec(a.building,a.level).name)} at ${place(a.tile)}.`;
  if(a.kind==='recruit')return `Recruited ${a.count} ${esc(UNITS[a.unit].name)} at ${place(a.tile)}.`;
  if(a.kind==='march')return a.arrivedAt===null?`An army ordered toward ${place(a.tile)} was lost.`:a.arrivedAt&&a.arrivedAt!==a.from?`Marched from ${place(a.from)} to ${place(a.arrivedAt)}${a.arrivedAt===a.tile?'':`, toward ${place(a.tile)}`}.`:`Ordered toward ${place(a.tile)}; the army held or fought at ${place(a.from)}.`;
  if(a.kind==='hold')return `Held position at ${place(a.tile)}.`;
  if(a.kind==='merge')return `Combined armies at ${place(a.tile)}.`;
  if(a.kind==='spy')return 'Recruited an intelligence agent.';
  if(a.kind==='tax')return `Set ${esc(a.policy)} taxes.`;
  return `${a.kind==='war'?'Declared war on':'Agreed to peace with'} ${esc(kingdom(s,a.house).name)}.`;
 };
 return `<section aria-label="Rival turns"><div class="section-label">RIVAL TURNS</div><p class="fine">End Turn gives every surviving rival one turn. Houses pay for their own projects and troops, then all armies move and every realm collects production.</p>${rounds.length?rounds.map((round,i)=>`<details class="battle-report" ${i===0?'open':''}><summary>Round ${round.turn} · ${round.houses.filter(h=>h.goal!=='ELIMINATED').length} rival councils acted</summary>${round.houses.map(h=>`<details class="realm-card" data-rival-turn="${h.owner}"><summary>${esc(kingdom(s,h.owner).name)} · ${h.goal==='ELIMINATED'?'House defeated':'Council activity'}</summary><p class="fine">Private priorities and unobserved orders require intelligence.</p>${h.actions.filter(a=>['complete','build','war','peace'].includes(a.kind)).length?`<ul>${h.actions.filter(a=>['complete','build','war','peace'].includes(a.kind)).map(a=>`<li>${action(a)}</li>`).join('')}</ul>`:''}${h.omitted?'<p class="fine">Additional army activity is visible on the map.</p>':''}</details>`).join('')}</details>`).join(''):'<p class="fine">The first rival turn report appears after you end round 1.</p>'}</section>`;
}
export function battleReports(s){s=knowledgeView(s,localHouseId(s));
 const events=s.militaryEvents.filter(e=>[e.attacker,e.defender].includes(localHouseId(s))).slice(-12).reverse();
 return `${systemTitle('battle')}${events.length?events.map(e=>`<details class="battle-report"><summary>T${e.turn} · ${esc(s.tiles[e.tile]?.name||e.tile)} · ${e.ranged?'Ranged exchange':e.winner?esc(kingdom(s,e.winner).name)+' victory':e.action==='structure'?(e.destroyed?'Structure destroyed':'Structure damaged'):e.breach?'Breach opened':'Siege'}</summary>${e.action==='naval'?`<p>${e.ranged?'Ranged naval exchange':'Naval clash'}${e.boarding?' and boarding battle':''} · vessels sunk: ${(e.sunk||[]).join(' / ')} · troop losses: ${(e.troopLosses||[]).join(' / ')}</p>`:''}${e.composition?`<div class="report-scroll"><table><thead><tr><th>Troops</th><th>${esc(e.attackerArmyName||kingdom(s,e.attacker).name)}</th><th>${esc(e.defenderArmyName||kingdom(s,e.defender).name)}</th></tr></thead><tbody>${Object.entries(UNITS).filter(([id])=>e.composition.some(a=>a[id])).map(([id,u])=>`<tr><td>${u.name}</td>${[0,1].map(i=>`<td>${e.composition[i][id]||0} · lost ${e.casualties[i][id]||0}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`:''}${(e.phases||[]).map(p=>`<p><strong>${esc(p.name)}</strong><br>${p.notes.map(esc).join(' ')}${p.loss?` <small>Losses: ${p.loss.join(' / ')}</small>`:''}</p>`).join('')}${e.retreat?`<p>Retreat: ${esc(kingdom(s,e.retreatOwner||e.defender).name)} to ${esc(e.retreat)}.</p>`:''}</details>`).join(''):'<p class="fine">Battle phases and casualties will appear here after a clash.</p>'}`;
}
