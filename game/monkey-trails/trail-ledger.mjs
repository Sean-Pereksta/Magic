// A small, bounded career ledger. Contracts rotate on completion, not when a
// clock rolls over. Time away from the game never loses a player's progress.
const FEET=.3048;
const int=n=>Number.isSafeInteger(n)&&n>=0?n:0;
const finite=n=>Number.isFinite(n)&&n>=0?Math.min(n,Number.MAX_SAFE_INTEGER):0;
const goals={
  metres:'Walk',finds:'Find trail pickups',visits:'Collect destination gifts',
  wins:'Win encounters',captures:'Befriend companions',blocks:'Use Brace',
  swaps:'Switch fighters',attacks:'Land attacks',elements:'Land elemental hits',
  crafts:'Craft recipes',training:'Train a companion',evolutions:'Evolve a companion',
  events:'Complete local events',pins:'Collect new stamps',perfect:'Time a perfect hit'
};
const group=(title,icon,items)=>({title,icon,items:items.map(([name,needs,reward])=>({name,needs,reward}))});
export const CONTRACTS=[
  group('Scout','boot',[
    ['A bend in the trail',{metres:250*FEET},2],
    ['Picnic basket',{finds:3},2],
    ['Postcard home',{visits:1},3],
    ['A long shortcut',{metres:1250*FEET,finds:3},4],
    ['Local knowledge',{events:1},3],
    ['The grand tour',{visits:3,metres:1750*FEET},6],
    ['In curious company',{metres:500*FEET,events:1},3],
    ['A week of treasures',{finds:7,visits:1},4],
    ['Trail marathon',{metres:3000*FEET},6]
  ]),
  group('Fighter','punch',[
    ['Opening moves',{attacks:2},2],
    ['Stand your ground',{blocks:1,wins:1},3],
    ['Spark a rivalry',{elements:3},3],
    ['Tag team',{swaps:1,attacks:2},3],
    ['Best of three',{wins:3},5],
    ['Patient palms',{blocks:3,attacks:4},4],
    ['Perfect rhythm',{perfect:1},3],
    ['The traveling dojo',{metres:1000*FEET,wins:2},4],
    ['Storm of paws',{attacks:12,elements:3},5]
  ]),
  group('Keeper','album',[
    ['First commission',{crafts:1},3],
    ['A new face',{captures:1},3],
    ['Learning curve',{training:1},3],
    ['Market day',{crafts:3,finds:4},4],
    ['A brighter crest',{evolutions:1},4],
    ['Welcome party',{events:1,captures:1},4],
    ['Workshop apprentice',{visits:2,crafts:2},4],
    ['Growing together',{training:3,captures:1},5],
    ['The festival crew',{events:2,crafts:3,evolutions:1},6]
  ])
];
export const ROOTS=[
  {id:'orchard',name:'Orchard',icon:'fruit',label:'fruit at departure',scale:3},
  {id:'curiosity',name:'Curiosity',icon:'album',label:'% walking XP',scale:5},
  {id:'artisans',name:'Artisans',icon:'forge',label:'extra materials per 10 visits',scale:2},
  {id:'rest',name:'Forest spring',icon:'tonic',label:'% faster walking recovery',scale:7}
];
const ranksFor=source=>Object.fromEntries(ROOTS.map(({id})=>[id,int(source?.[id])]));
const totalsFor=source=>Object.fromEntries(Object.keys(goals).map(k=>[k,finite(source?.[k])]));
const newSlot=(step=0,totals={})=>({step,start:{...totals}});
function cleanSlot(src){
  const start=totalsFor(src?.start);
  return {step:int(src?.step),start};
}
export function normalizeTrail(s){
  const source=s.meta.trailLedger||{};
  const state={orchardCarry:finite(source.orchardCarry)%1,materialCarry:finite(source.materialCarry)%1,
    seeds:int(source.seeds),earned:int(source.earned),claimed:int(source.claimed),
    totals:totalsFor(source.totals),ranks:ranksFor(source.ranks),
    slots:CONTRACTS.map((_,i)=>cleanSlot(source.slots?.[i]))};
  s.meta.trailLedger=state;
  if(s.run?.roots)s.run.roots={ranks:ranksFor(s.run.roots.ranks),visits:int(s.run.roots.visits)};
  return state;
}
function ledger(s){return s.meta.trailLedger||normalizeTrail(s);}
export function earnSeeds(s,n){
  const d=ledger(s),value=int(n);
  d.seeds+=value;d.earned+=value;
}
export function recordTrail(s,key,amount=1){
  if(!s?.meta||!Object.hasOwn(goals,key)||!(amount>0)||!Number.isFinite(amount))return;
  const d=ledger(s);
  d.totals[key]=finite((d.totals[key]||0)+amount);
  if(key==='wins'||key==='visits')earnSeeds(s,1);
}
export function contracts(s){
  const data=ledger(s);
  return CONTRACTS.map(({title,icon,items},i)=>{
    const {step,start}=data.slots[i],card=items[step%items.length];
    const objectives=Object.entries(card.needs).map(([key,need])=>{
      const n=Math.min(need,Math.max(0,(data.totals[key]||0)-(start[key]||0)));
      const complete=n+1e-6>=need,dist=key==='metres';
      return {key,label:goals[key],count:dist?Math.floor(n/FEET+1e-6):n,
        target:dist?Math.round(need/FEET):need,suffix:dist?' ft':'',complete};
    });
    return {...card,title,icon,index:i,step,objectives,complete:objectives.every(x=>x.complete)};
  });
}
export function resolveContract(s,index,step,skip=false){
  const card=contracts(s)[index];
  if(!card||step!==card.step||!['trail','camp','dead'].includes(s.run.phase))throw Error('Check the current challenge first.');
  if(!card.complete&&!skip)throw Error('Complete the challenge first.');
  const data=ledger(s),reward=card.complete?card.reward:0;
  if(reward){data.claimed++;earnSeeds(s,reward);}
  data.slots[card.index]=newSlot(step+1,data.totals);
  return reward;
}
function effect(id,rank){
  const root=ROOTS.find(r=>r.id===id);
  return root?Math.log2(1+int(rank))*root.scale:0;
}
export function rootEffects(s){
  const ranks=s.run?.roots?.ranks;
  return {
    xp:1+effect('curiosity',ranks?.curiosity)/100,
    recovery:1+effect('rest',ranks?.rest)/100,
    materials:effect('artisans',ranks?.artisans)/10,
    fruit:Math.floor(effect('orchard',ranks?.orchard))
  };
}
export function startRoots(s){
  const d=ledger(s);
  s.run.roots={ranks:{...d.ranks},visits:0};
  const fruit=effect('orchard',d.ranks.orchard)+(d.orchardCarry||0);
  s.run.fruit+=Math.floor(fruit);
  d.orchardCarry=fruit%1;
}
export function workshopYieldPreview(s){
  return s.run?.roots?Math.floor(rootEffects(s).materials+(s.meta?.trailLedger?.materialCarry||0)+1e-9):0;
}
export function workshopYield(s){
  if(!s.run.roots)return 0;
  s.run.roots.visits++;
  const d=ledger(s),value=rootEffects(s).materials+(d.materialCarry||0);
  const whole=workshopYieldPreview(s);
  d.materialCarry=Math.max(0,value-whole);
  return whole;
}
export function career(s){
  const data=ledger(s);
  const roots=ROOTS.map(root=>{
    const id=root.id,rank=data.ranks[id],cost=2+Math.floor(2*Math.log2(1+rank));
    const value=r=>Number(effect(id,r).toFixed(3));
    return {...root,rank,cost,active:s.run.roots?.ranks?.[id]||0,current:value(rank),next:value(rank+1)};
  });
  return {seeds:data.seeds,earned:data.earned,claimed:data.claimed,roots,rank:roots.reduce((n,r)=>n+r.rank,0),cards:contracts(s)};
}
export function purchaseRoot(s,id,rank){
  if(!['trail','camp','dead'].includes(s.run.phase))throw Error('Finish the encounter first.');
  const next=career(s).roots.find(r=>r.id===id),d=ledger(s);
  if(!next||next.rank!==rank||!Number.isSafeInteger(rank+1))throw Error('Review the current rank.');
  if(next.cost>d.seeds)throw Error('Collect more sun seeds.');
  d.seeds-=next.cost;d.ranks[id]++;
  return d.ranks[id];
}
