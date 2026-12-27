// Region keepsakes and trail recipes. Only the encrypted workshop owns a
// relic. The small object on each equipped monkey is a derived stat cache.
import {ELEMENTS,ITEMS} from './data.mjs';
import {LANDS} from './lands.mjs';
import {journeyBook} from './journeys.mjs';
import {recordTrail} from './trail-ledger.mjs';

const names=["Sunleaf Locket","Dawnstone Buckle","Cavern Compass","Marshlight Lantern","Frostpeak Boots","Cloudrunner Kite","Ember Gauntlet","Moonpetal Tiara","Star Chart","Royal Drum","Coral Harp","Silkglider Cape","Saltglass Hourglass"];
const pair=['ds','ad','sd','ds','sd','sa','as','sa','as','ad','da','sd','da'];
const stat={a:'atk',d:'def',s:'speed'};
export const statNames={atk:'Attack',def:'Defense',speed:'Speed'};
export const MAX_RELIC=5;
export const RELICS=names.map((name,i)=>({
  id:'relic'+i,index:i,region:LANDS[i].id,name,element:LANDS[i].types[0],
  primary:stat[pair[i][0]],secondary:stat[pair[i][1]]
}));
// A primary material can be substituted by another region with the same recipe.
// These costs are separate from the old essence mixer and consume no gear.
export const SUPPLIES=[
  ['berry',1,0,2],['tonic',1,1,1],['salve',1,1,1],['bondCharm',2,3,1],
  ['trailRibbon',2,2,1],['treasureScent',2,2,1],['scoutFeather',2,2,1],
  ['campfireSeed',2,4,1],['revive',4,6,1],['ingot',5,8,1]
].map(([id,stock,fruit,quantity])=>({id,name:ITEMS[id].name,stock,fruit,quantity}));
const valid=id=>RELICS.find(x=>x.id===id);
const supply=id=>SUPPLIES.find(x=>x.id===id);
const safeLevel=n=>Number.isSafeInteger(n)&&n>0?Math.min(MAX_RELIC,n):0;
const ready=s=>['trail','camp'].includes(s.run?.phase)&&!s.run?.battle;
const owns=(s,id)=>typeof id==='string'&&!!s.collection&&Object.hasOwn(s.collection,id)&&s.collection[id]?.id===id;

export function normalizeWorkshop(s){
  if(!s?.meta||!s.collection)return;
  const source=s.meta.workshop||{},entries={};
  for(const p of Object.values(s.collection))if(p)delete p.trailRelic;
  for(const def of RELICS){
    const copy=source.entries?.[def.id],level=safeLevel(copy?.level);
    if(!level)continue;
    const owner=owns(s,copy.owner)&&!s.collection[copy.owner].trailRelic?copy.owner:null;
    entries[def.id]={level,owner};
    if(owner)s.collection[owner].trailRelic={id:def.id,level};
  }
  const pinned=valid(source.pinned)||supply(source.pinned);
  const station=LANDS.find(x=>x.id===source.station)?.id||null;
  const sequence=Number.isSafeInteger(source.sequence)&&source.sequence>=0?source.sequence:0;
  return s.meta.workshop={entries,station,pinned:pinned?.id||null,sequence};
}

export function relicBoost(relic,types=[]){
  const def=valid(relic?.id),level=safeLevel(relic?.level);
  if(!def||!level)return {};
  const values={[def.primary]:level+1+(types.includes(def.element)?1:0)};
  if(level>=2)values[def.secondary]=Math.floor(level/2);
  return values;
}
export function relicLabel(relic,types=[]){
  return Object.entries(relicBoost(relic,types)).map(([k,v])=>'+'+v+' '+statNames[k]).join(' · ');
}
export function recipe(s,id,station,book=journeyBook(s)){
  const def=valid(id)||supply(id);
  if(!def)throw Error('Choose a workshop recipe.');
  const w=s.meta.workshop,entry=w?.entries?.[id],level=safeLevel(entry?.level);
  const row=book.find(x=>x.id===(def.region||station||s.world?.activeLand))||book[0];
  const gear=!!def.region,element=gear?def.element:LANDS[row.index].types[0];
  const stock=gear?[2,3,5,7,10][level]||0:def.stock,fruit=gear?[0,2,4,7,12][level]||0:def.fruit;
  const essence=gear?[0,1,3,6,10][level]||0:0;
  const maxed=gear&&level>=MAX_RELIC,rank=gear?Math.min(MAX_RELIC,level+1):0;
  const haveFruit=s.run?.fruit||0,haveEssence=s.run?.essence?.[element]||0;
  const ingredients=[{id:'material',name:row.material,index:row.index,need:stock,have:row.stock}];
  if(fruit)ingredients.push({id:'fruit',name:'Fruit',need:fruit,have:haveFruit});
  if(essence)ingredients.push({id:'essence',name:ELEMENTS[element].name+' essence',need:essence,have:haveEssence});
  const canMake=maxed?0:Math.max(0,Math.min(gear?1:10,...ingredients.map(x=>Math.floor(x.have/x.need))));
  const reason=maxed?'Fully refined':!ready(s)?'Finish this encounter first':!canMake?'Gather '+ingredients.filter(x=>x.have<x.need).map(x=>(x.need-x.have)+' '+x.name).join(' and '):'';
  return {id,def,row,gear,rank,level,maxed,owner:entry?.owner||null,ingredients,element,stock,fruit,essence,quantity:def.quantity||1,
    sequence:w?.sequence||0,ready:!reason,canMake,reason,pinned:w?.pinned===id&&!!(gear||w.station===row.id)};
}
export function pinRecipe(s,id,station){
  const target=recipe(s,id,station),w=normalizeWorkshop(s);
  w.pinned=target.maxed||target.pinned?null:id;
  w.station=w.pinned?target.row.id:null;
  return !!w.pinned;
}
export function pinnedRecipe(s){
  const w=s.meta.workshop;
  return w?.pinned?recipe(s,w.pinned,w.station):null;
}
export function fitRelic(s,id,monkeyId,from=null){
  if(!ready(s))throw Error('Change relics between encounters.');
  if(!owns(s,monkeyId))throw Error('Choose a companion.');
  const w=normalizeWorkshop(s),entry=w.entries[id];
  if(!valid(id)||!entry)throw Error('Craft this relic first.');
  if(entry.owner&&entry.owner!==monkeyId&&from!==entry.owner)throw Error('Confirm the transfer from your teammate first.');
  for(const other of Object.values(w.entries))if(other.owner===monkeyId)other.owner=null;
  entry.owner=monkeyId;normalizeWorkshop(s);
  return s.collection[monkeyId].trailRelic;
}
export function removeRelic(s,monkeyId){
  if(!ready(s)||!owns(s,monkeyId))throw Error('Choose a companion between encounters.');
  const w=normalizeWorkshop(s);
  for(const entry of Object.values(w.entries))if(entry.owner===monkeyId)entry.owner=null;
  normalizeWorkshop(s);
}

export function makeRecipe(s,{id,station,count=1,sequence,wear=null}){
  const plan=recipe(s,id,station);
  if(!plan.ready)throw Error(plan.reason);
  if(sequence!==plan.sequence)throw Error('This recipe has changed. Review the new cost.');
  if(!Number.isInteger(count)||count<1||count>plan.canMake)throw Error('Choose an available quantity.');
  if(wear!==null&&(!plan.gear||!owns(s,wear)||plan.owner&&plan.owner!==wear))throw Error('Choose a free relic before equipping.');
  const {row,element}=plan,w=normalizeWorkshop(s);
  const available=s.run.items[id]||0;
  if(!plan.gear&&(!Number.isSafeInteger(available)||available+count*plan.quantity>1e8))throw Error('There is no space for these supplies.');
  s.meta.journeys[row.id].stock=row.stock-plan.stock*count;
  s.run.fruit-=plan.fruit*count;
  if(plan.essence)s.run.essence[element]-=plan.essence;
  if(plan.gear)w.entries[id]={level:plan.rank,owner:plan.owner};
  else s.run.items[id]=available+count*plan.quantity;
  if(plan.pinned&&plan.rank===MAX_RELIC){w.pinned=null;w.station=null;}
  w.sequence++;
  if(wear)fitRelic(s,id,wear);
  else if(plan.gear)normalizeWorkshop(s);
  recordTrail(s,'crafts',count);
  return {id,name:plan.def.name,rank:plan.rank,quantity:count*plan.quantity,owner:wear||plan.owner,gear:plan.gear};
}
