import * as C from './core.mjs';
import {mantle} from './crests.mjs';
import {portrait} from './art.mjs';
import {enamel,formTexture,paintURL} from './paint.mjs';

const ids=Object.keys(C.SPECIES).sort((a,b)=>C.SPECIES[a].number-C.SPECIES[b].number);
const elements=Object.keys(C.ELEMENTS);
const stages=['Base','Awakened','Elder','Ascendant'];
const levels=[1,3,6,10];
const motion={back:'North',front:'South',walk:'East',west:'West',idle:'Idle',strike:'Strike',cast:'Special',react:'Guard'};
const enc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const choose=(available,id)=>available.includes(id)?id:available[0];
const stats=[['hp','HP'],['atk','Attack'],['def','Defense'],['speed','Speed'],['maxEnergy','Energy']];

// Use the real eligibility and form rules. The gallery has no references to a
// player's inventory, party, learned abilities, unlocks or combat random stream.
export function lineup(species,options={}){
  if(!ids.includes(species))throw Error('Choose a species in the field guide.');
  const types=[...(C.SPECIES[species].types||[])];
  const base={id:'preview',species,types,level:1,stage:0,learned:[],discovered:[]};
  const models=[{unit:base,name:stages[0],level:1,choice:null,choices:[]}];
  for(let step=1;step<=3;step++){
    const last=models.at(-1).unit,mock={collection:{preview:last}};
    const choices=elements.filter(t=>C.evolutionCost(mock,t,'preview'));
    const choice=choose(choices,options['step'+step]||(step===2?last.types[0]:null));
    const offer=C.evolutionCost(mock,choice,'preview');
    const unit={...base,types:offer.types,level:offer.level,stage:step,...(step===3?{mastery:choice}:{})};
    models.push({unit,name:stages[step],level:offer.level,choice,choices,cost:offer.cost});
  }
  return models;
}
export function initialStudio(s,id){
  const candidate=s.collection?.[id]||Object.values(s.collection||{}).find(p=>p.species===id);
  const species=candidate?.species||choose(ids,id),stage=candidate?.stage||0;
  return {species,stage,pose:'idle',step1:candidate?.types[0],step2:candidate?.types[1],step3:candidate?.mastery};
}
export function studioSelect(s,current,field,value){
  if(field==='species')return {...initialStudio(s,value),stage:current.stage,pose:current.pose};
  if(field==='offset')return studioSelect(s,current,'species',ids[(ids.indexOf(current.species)+ids.length+Number(value))%ids.length]);
  if(field==='stage'&&Number.isInteger(Number(value))&&levels[value])return {...current,stage:Number(value)};
  if(field==='pose'&&Object.hasOwn(motion,value))return {...current,pose:value};
  if(['step1','step2','step3'].includes(field)&&elements.includes(value)){
    const next={...current,[field]:value,stage:Math.max(current.stage,Number(field.at(-1)))};
    if(field==='step1')next.step2=null;
    if(field!=='step3')next.step3=null;
    return next;
  }
  return current;
}
function thumbnail(unit){
  const t=formTexture(unit.species,unit.stage);
  if(!t)return portrait(unit,{state:'idle',reducedMotion:true});
  return `<svg class="pt-form-thumb" viewBox="${t.box.join(' ')}" aria-hidden="true" preserveAspectRatio="xMidYMax meet" overflow="hidden"><image href="${paintURL(t.key)}" width="${t.width}" height="${t.height}"/></svg>`;
}
function branch(models,step){
  const m=models[step];
  if(m.choices.length<2||(m.unit.types.length>1&&step<3&&(models[step-1].unit.types.length>1)))return '';
  const label=step===1?'First element':step===2?'Elder element':'Mastery';
  return `<label>${label}<select data-studio-field="step${step}">${m.choices.map(t=>`<option value="${t}" ${m.choice===t?'selected':''}>${enc(C.ELEMENTS[t].name)}${step===2&&t===models[1].choice?' · Pure':''}</option>`).join('')}</select></label>`;
}
export function studioView(s,settings){
  const {species,stage,pose}=settings,sp=C.SPECIES[species],models=lineup(species,settings);
  const current=models[stage],p=current.unit,e=p.mastery||p.types.at(-1),accent=C.ELEMENTS[e]?.color||'#ffd86e';
  const second=C.ELEMENTS[p.types.find(t=>t!==e)]?.color||accent;
  const shown=Object.values(s.collection).some(x=>x.species===species),st=C.stats(p);
  const moves=C.unlocked(p),mastery=p.mastery&&C.CONFIG.masteries[p.mastery];
  return `<section class="pt-book pt-studio" style="--affinity:${accent};--secondary:${second}">
    <span class="eyebrow">FORMS · ${shown?'COLLECTED':'FIELD GUIDE'} · ${sp.number} / ${ids.length}</span>
    <div class="pt-changer">
      <button data-action="studio-change" data-key="offset" data-id="-1" aria-label="Previous species">‹</button>
      <select data-studio-field="species" aria-label="Species">${ids.map(id=>`<option value="${id}" ${species===id?'selected':''}>${enc(C.SPECIES[id].name.split(',')[0])}</option>`).join('')}</select>
      <button data-action="studio-change" data-key="offset" data-id="1" aria-label="Next species">›</button>
    </div>
    <div class="pt-model pt-dais" data-motion="${pose}" data-form="${stage}">
      <span class="pt-rings" aria-hidden="true"></span>${mantle(p)}
      ${portrait(p,{state:'idle',label:sp.name+' · '+current.name+' '+motion[pose]})}
      <b>${enc(C.formName(p))}</b>
    </div>
    <div class="pt-form-strip">${models.map(({unit,name,level},i)=>`<button data-action="studio-change" data-key="stage" data-id="${i}" aria-pressed="${stage===i}">${thumbnail(unit)}<span>${name}</span><small>Lv ${level}</small></button>`).join('')}</div>
    <div class="pt-motion-strip">${Object.entries(motion).map(([k,label])=>`<button data-action="studio-change" data-key="pose" data-id="${k}" aria-pressed="${k===pose}">${label}</button>`).join('')}</div>
    <div class="pt-branches">${[1,2,3].map(step=>branch(models,step)).join('')}</div>
    <div class="pt-figures">${stats.map(([k,label])=>`<span><b>${st[k]}</b>${label}</span>`).join('')}</div>
    <p>${stage?'Requires level '+current.level+' and '+Object.entries(current.cost).map(([type,n])=>n+' '+C.ELEMENTS[type].name+' essence').join(' + ')+'. ':'Base form. '}${mastery?enc(mastery.name)+' · '+enc(mastery.desc):enc(C.progressionPassive(p)?.name||sp.trait)}</p>
    <details><summary>${moves.length} techniques at level ${p.level}</summary><p>${moves.map(id=>enc(C.MOVES[id]?.name||id)).join(' · ')}</p></details>
    <p class="pt-note">Preview only. Stats use the minimum level without equipment. Choose a collected companion for training and evolution.</p>
  </section>`;
}
export const galleryButton=p=>`<button data-action="studio" data-id="${enc(p.id||p.species)}" class="pt-gallery-button">${enamel('legacy')} Forms & moves</button>`;
