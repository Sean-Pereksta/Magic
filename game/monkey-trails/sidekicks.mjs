// The sidekick room is a preview until a player explicitly confirms a pair.
// Test combinations have no connection to the save's party or resources.
import * as C from './core.mjs';
import {hosts} from './deep-roster.mjs';
import {attach,rider} from './deep-journal.mjs';
import {lineup} from './field-studio.mjs';

// Recommend only combinations whose conditions match deep-combat.mjs.
export function bonus(move,ability){
 if(!move||!ability)return '';
 if(move.deep==='bridgeback'&&(ability.guard||ability.shield||ability.teamShield||ability.evasion||ability.counter))return 'Pair shield';
 if(move.deep==='nacreon'&&ability.power)return 'Echo hit';
 if(move.deep==='orrakai'&&ability.power&&ability.type!==move.type)return 'Pair shield';
 return '';
}
export const label=p=>p?.nickname||C.SPECIES[p?.species]?.name||'Companion';
export const speciesIds=Object.keys(C.SPECIES).sort((a,b)=>C.SPECIES[a].number-C.SPECIES[b].number);
export const setup=s=>s.run.phase==='camp'||s.run.phase==='trail'&&s.run.distance===0;
export const carriers=s=>s.run.party.map(id=>s.collection[id]).filter(p=>p&&hosts.includes(p.species));
const assignment=(s,p)=>Object.keys(s.meta.deep?.pairs||{}).find(k=>s.meta.deep.pairs[k]===p?.id&&s.collection[k]);
export const reserve=s=>Object.values(s.collection).filter(p=>p.hp>0&&!s.run.party.includes(p.id));
export const slotCount=6;
export const carrierHint={
 bridgeback:'Pair Frost Cable with a defensive move for a 25% shield.',
 nacreon:'Soak the rival with King Tide, then hit again with your sidekick for an echo.',
 orrakai:'Follow Crownfall with a different element for a 25% shield.'
};
const previews=new Map();
export function previewMonkey(species,stage=0){
 if(!speciesIds.includes(species)||![0,1,2,3].includes(stage))throw Error('Choose a form from the guide.');
 const key=species+'-'+stage;
 if(!previews.has(key)){
  const p={...lineup(species)[stage].unit,id:species,equipment:{},status:{},uses:{},cooldowns:{},bond:0};
  const max=C.stats(p);p.hp=max.hp;p.energy=max.maxEnergy;
  p.loadout=C.unlocked(p).slice(0,4);previews.set(key,p);
 }
 return structuredClone(previews.get(key));
}
export function pairStats(s,p,preview=false){
 return C.stats(p,preview?{}:C.equipped(s,p));
}
export function combinedHealth(s,h,r,preview=false){
 return {now:h.hp+(r?.hp||0),max:pairStats(s,h,preview).hp+(r?pairStats(s,r,preview).hp:0)};
}
export function initialPair(s,prefer,preview=false){
 const home=carriers(s),host=home.find(p=>p.id===prefer)||home[0];
 const demo=preview||!host;
 const h=demo?(hosts.includes(prefer)?prefer:host?.species||hosts[0]):host.id;
 const selected=demo?(s.run.monkey.species===h?'capuchin':s.run.monkey.species):rider(s,host)?.id||reserve(s)[0]?.id||'';
 return {demo,host:h,selected,query:'',filter:'all',sort:'guide',stage:0,page:0,pose:'idle'};
}
export function pairData(s,view){
 const h=view.demo?previewMonkey(view.host,view.stage):carriers(s).find(p=>p.id===view.host);
 if(!h)throw Error('Choose a carrier in your current lineup.');
 const available=view.demo?null:reserve(s);
 const selected=view.demo?previewMonkey(view.selected,view.stage):available.find(p=>p.id===view.selected);
 const current=view.demo?null:rider(s,h);
 const parent=!view.demo&&selected?assignment(s,selected):null;
 const from=parent&&parent!==h.id?parent:'';
 const locked=view.demo?'Explore every pairing here. Your crew stays as it is.':
   !setup(s)?'Save pair changes at camp or before your first step.':
   h.hp<=0?'Revive this carrier first.':!available.length?'Recruit or revive a monkey outside the active three.':
   !selected?'Choose a sidekick below.':'';
 const old=s.meta.deep?.pairs?.[h.id]||'';
 return {h,selected,current,available,old,from,locked,canSave:!locked&&selected?.id!==current?.id,
  health:combinedHealth(s,h,selected,view.demo),baseline:combinedHealth(s,h,current,view.demo)};
}
export function candidates(s,view){
 const q=view.query.trim().toLowerCase();
 const rows=(view.demo?speciesIds.map(id=>({id,species:id,types:C.SPECIES[id].types||[]})):reserve(s))
  .filter(p=>{
   const def=C.SPECIES[p.species],words=[p.nickname,def.name,p.species,def.rarity,...p.types].join(' ').toLowerCase();
   return (!q||words.includes(q))&&(view.filter==='all'||p.types.includes(view.filter));
  }).map(p=>view.demo?previewMonkey(p.species,view.stage):p);
 const order=(p)=>C.SPECIES[p.species].number;
 const key=p=>view.sort==='hp'?p.hp:view.sort==='level'?p.level:view.sort==='power'?pairStats(s,p,view.demo).atk:0;
 const sorted=rows.map(p=>({p,score:key(p)})).sort((a,b)=>b.score-a.score||order(a.p)-order(b.p)||label(a.p).localeCompare(label(b.p))).map(x=>x.p);
 const pages=Math.max(1,Math.ceil(sorted.length/slotCount)),page=Math.max(0,Math.min(pages-1,view.page));
 return {page,pages,total:sorted.length,rows:sorted.slice(page*slotCount,(page+1)*slotCount)};
}
export function changePair(s,view,field,value){
 if(field==='mode')return initialPair(s,view.demo?undefined:s.collection[view.host]?.species,value==='demo');
 if(field==='host'){
  if(view.demo&&hosts.includes(value))return {...view,host:value};
  if(!view.demo&&carriers(s).some(h=>h.id===value))return initialPair(s,value);
 }
 if(field==='rider'&&(view.demo?speciesIds.includes(value):reserve(s).some(r=>r.id===value)))return {...view,selected:value};
 if(field==='query')return {...view,query:String(value).slice(0,40),page:0};
 if(field==='filter'&&(value==='all'||Object.hasOwn(C.ELEMENTS,value)))return {...view,filter:value,page:0};
 if(field==='sort'&&['guide','hp','level','power'].includes(value))return {...view,sort:value,page:0};
 if(field==='page'&&Number.isSafeInteger(+value))return {...view,page:Math.min(candidates(s,view).pages-1,Math.max(0,+value))};
 if(field==='stage'&&view.demo&&[0,1,2,3].includes(+value))return {...view,stage:+value};
 if(field==='pose'&&['idle','walk','battle'].includes(value))return {...view,pose:value};
 throw Error('This pairing option is unavailable.');
}
// Reject stale previews and transfers before touching either assignment.
export function applyPair(s,view,{old='',from='',remove=false}={}){
 if(view.demo)throw Error('This is a preview. Use your own crew to save a pair.');
 const d=pairData(s,view);
 if(old!==d.old||!remove&&from!==d.from)throw Error('Your pairing changed. Check both monkeys again.');
 if(remove){
   if(!d.old)throw Error('This carrier has no sidekick.');
   return attach(s,d.h.id,null);
 }
 if(!d.canSave)throw Error(d.locked||'That pair is already together.');
 attach(s,d.h.id,d.selected.id,{from:from||undefined});
 return d.selected;
}
