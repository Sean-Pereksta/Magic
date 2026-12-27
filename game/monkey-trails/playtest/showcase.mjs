// Included only in the downloadable offline build, never imported by app.mjs.
// Showcase entry points initialize a new in-memory Practice vault. Encounters,
// decisions, menus and rewards then run through the normal game actions.
import * as C from '../core.mjs';
import {attach} from '../deep-journal.mjs';
import * as J from '../journeys.mjs';
import * as R from '../regional-adventures.mjs';
import * as E from '../local-events.mjs';
import {awardGearCopy} from '../equipment-inventory.mjs';
import {earnSeeds} from '../trail-ledger.mjs';
import {Vault} from '../storage.mjs';
import {enamel} from '../paint.mjs';
import {vignette} from '../vignettes.mjs';

const tours=[
  ['vote','The nursery roll','Claim Nera’s quest. Decide how families find each other.','album'],
  ['bridge','Aurora Summit','Walk the last 250 feet across the lantern bridge.','boot'],
  ['pair','Ride into battle','Team up with Macaque and try King Tide.','punch'],
  ['hall','The training bell','Face 25 guardians or duel your clockwork double.','shield'],
  ['evolve','Choose a form','Try three evolutions with a fully trained starter.','sun'],
  ['make','Sunleaf Locket','Craft, refine and equip a relic in the workshop.','forge'],
  ['mural','Warm rooms','Swap the pieces. Keep the restored winter painting.','pearl'],
  ['world','Open the atlas','All regions, saved visits, equipment and sun seeds.','map']
];
const frost='frostpeak-mountains';
function scratch(){
  const storage=new Map();
  return {
    getItem:key=>storage.get(key)??null,
    setItem:(key,value)=>storage.set(key,String(value)),
    removeItem:key=>storage.delete(key)
  };
}
function companion(s,species,stage=0){
  const own=s.run.monkey.species===species,p=own?s.run.monkey:structuredClone(s.run.monkey);
  Object.assign(p,{species,stage,types:[...(C.SPECIES[species].types||[])],learned:[],
    loadout:['strike','brace','breathe'],level:12,training:15000});
  if(!own)p.id='guest-'+species;
  C.syncProgression(p);
  const available=C.unlocked(p).filter(id=>!['strike','brace','breathe'].includes(id));
  p.loadout=['strike',...available.slice(0,2),'brace'];
  p.hp=C.stats(p).hp;
  p.energy=C.stats(p).maxEnergy;
  s.collection[p.id]=p;
  return p;
}

export function prepare(s,id){
  if(s.mode!=='practice'||!tours.some(x=>x[0]===id))throw Error('Choose a practice scene.');
  s.world.totalDistance=310000;
  C.landProgress(s);
  s.run.fruit=260;
  for(const t of Object.keys(s.run.essence))s.run.essence[t]=160;
  const main=companion(s,s.run.monkey.species);
  for(const species of [...C.STARTERS,'nacreon','bridgeback','orrakai','solkar','cryomane','vitreus']){
    if(species!==main.species)companion(s,species,C.STARTERS.includes(species)?0:2);
  }
  for(const key of ['bambooKnuckles','mossVest','fang','shell','heart','wind','satchel','pearlCord','staticWrist','springheart']){
    awardGearCopy(s,key);
  }
  earnSeeds(s,90);
  const paired=id==='pair';
  C.setParty(s,paired?['guest-nacreon','guest-bridgeback','guest-orrakai']:[main.id,'guest-nacreon','guest-bridgeback']);
  const rider=main.species==='macaque'?'guest-howler':'guest-macaque';
  attach(s,'guest-nacreon',rider);
  const host=s.collection['guest-nacreon'];
  host.loadout=['strike','KingTide','spark','brace'];
  if(rider==='guest-macaque')s.collection[rider].loadout=['strike','guardBreak','heavyPalm','brace'];
  for(const {id:region} of C.LANDS){
    const bridge=region===frost&&id==='bridge',ice=region===frost&&id==='mural';
    const round=bridge?Array.from({length:24},(_,i)=>i+6).find(n=>J.itinerary(4,n).arrival===0):6;
    const meters=bridge?J.STAGE*2+1.3:id==='world'?J.JOURNEY+56:0;
    J.recordJourney(s,region,J.JOURNEY*round+meters);
    for(let n=0;n<round;n++)J.claimDestination(s,region,n,n%3);
    if(ice){
      const row=s.meta.journeys[frost];
      for(let i=0;i<6;i++){
        row.played=i;
        if(E.startEvent(s,frost).kind==='p')break;
      }
    }
  }
  if(['bridge','mural'].includes(id))C.selectLand(s,frost);
  if(id==='bridge')s.run.nextEncounter=1600;
  if(id==='vote'){
    s.run.nextEncounter=1600;
    // Only the first decision is ready. The next town has a letter that
    // changes according to that choice and can be found through the journal.
    const book=R.normalizeAdventures(s);
    for(const [i,region] of R.REGION_ADVENTURES.slice(0,2).entries()){
      const row=book.regions[region.id];
      row.claimed=region.steps.slice(0,3).map(t=>t.id);
      row.stepId=region.steps[3].id;
      if(i===0){row.current=1;row.seen=['capuchin'];}
    }
  }
  if(paired){
    C.selectLand(s,'bellreef-atolls');
    // Match a trained pair with a real reef encounter instead of the
    // first-walk tutorial. A fixed encounter lets the player retry a tactic.
    s.run.startingDepth=36450*.3048;
    s.run.ordinaryWins=5;
    s.rng=184739;
    C.beginLocationBattle(s,{landId:s.world.activeLand,species:'keelknuckle',guardian:true,id:'clockwork-reef'});
  }
  if(id==='hall'||id==='evolve')s.meta.interface={tab:id==='hall'?'social':'team',selectedId:main.id};
  return C.validate(s);
}

export async function scene(id,species,notify){
  const v=new Vault(notify,scratch(),async()=>{throw Error('This scene is offline.');});
  v.isShowcase=true;
  const starter=id==='bridge'?'macaque':id==='pair'?'capuchin':species;
  const s=await v.open('Showcase','practice-only-not-ranked',{mode:'practice',species:starter,create:true});
  const next=prepare(s,id);
  await v.checkpoint(next,true);
  return {vault:v,next};
}
export function scenePicker(){
  return `<section class="pt-book offline-scenes">
    ${vignette('journal-explorer','<span class="eyebrow">PLAYTEST</span><h1>Try a scene</h1>')}
    <p>Try any moment with a visiting crew. Leave with the back arrow to reset it. Your main trail stays saved separately.</p>
    <div class="scene-options">${tours.map(([id,title,tip,icon])=>`<button type="button" data-tour="${id}">
      ${enamel(icon)}<span><b>${title}</b><small>${tip}</small></span>
      <em aria-hidden="true">›</em></button>`).join('')}</div>
  </section>`;
}
