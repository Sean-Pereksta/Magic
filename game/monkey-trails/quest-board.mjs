// A common projection of the existing quest ledgers. No second set of
// counters or reward receipts is stored. Only explicit claims mutate rewards.
import {ITEMS,ELEMENTS,GEAR,validate} from './core.mjs';
import {LANDS,landProgress} from './lands.mjs';
import {regionChallenges,claimChallenge,trackChallenge} from './challenges.mjs';
import {adventureView,claimAdventure,trackAdventure} from './regional-adventures.mjs';
import {journalView,claimJournalGoal,trackJournalGoal} from './adventure-life.mjs';
import {contracts,resolveContract} from './trail-ledger.mjs';
import * as World from './living-world.mjs';
import * as Deep from './deep-journal.mjs';
import {fruitBasketView,claimFruitBasket} from './fruit-baskets.mjs';
import {journeyView} from './journeys.mjs';
import {localEvents} from './local-events.mjs';

const groupName={chapter:'Story',challenge:'Challenge',side:'Side quest',milestone:'Milestone',contract:'Trail challenge',journal:'Journal',basket:'Fruit basket'};
export const actionPhase=s=>['trail','camp'].includes(s.run?.phase);
export function describePrize(reward={}){
  const gear=Array.isArray(reward.gear)?reward.gear:reward.gear?[reward.gear]:[];
  const parts=[
    reward.seeds?reward.seeds+' sun seed'+(reward.seeds===1?'':'s'):'',
    reward.fruit?reward.fruit+' fruit':'',
    ...Object.entries(reward.items||{}).filter(([,n])=>n>0).map(([k,n])=>n+' '+(ITEMS[k]?.name||k)),
    ...Object.entries(reward.essence||{}).filter(([,n])=>n>0).map(([k,n])=>n+' '+(ELEMENTS[k]?.name||k)+' essence'),
    ...gear.map(id=>GEAR[id]?.name||id),
    reward.gearRarity?reward.gearRarity+' gear':'',
    reward.cosmetic?'Regional keepsake':''
  ];
  return parts.filter(Boolean).join(' · ');
}
function objective(kind,data,extra={}){
  const goal=data.goal??data.target??1;
  const current=Math.min(goal,Math.max(0,data.current||0));
  const count=Math.floor(current+1e-6),suffix=data.unit==='m'?' m':data.unit?' '+data.unit:'';
  const claimed=!!data.claimed,complete=!!data.complete;
  return {kind,tag:groupName[kind],id:data.id,key:kind+':'+data.id,
    title:data.title||data.name,detail:data.description||data.text||'',
    claimed,complete,ready:complete&&!claimed&&data.unlocked!==false,tracked:!!(data.tracked||data.pinned),
    value:current,goal,percent:Math.min(100,current*100/goal),
    progress:count.toLocaleString('en-US')+' / '+goal.toLocaleString('en-US')+suffix,
    reward:data.rewardText||describePrize(data.reward),...extra};
}
export function questBoard(source,landId=source.world.activeLand){
  // Several legacy projections normalize their ledgers on first access.
  // Keep those writes off the live save while browsing another region.
  const s={...source,meta:{...source.meta},run:{...source.run},world:{...source.world}};
  const progress=landProgress(s),land=LANDS.find(l=>l.id===landId);
  if(!land)throw Error('Choose a region.');
  const open=progress.unlocked.some(l=>l.id===landId),here=landId===progress.activeId;
  const story=adventureView(s,landId),chapter=story.steps.find(x=>x.active&&!x.claimed);
  const tasks=[];
  if(chapter)tasks.push(objective('chapter',chapter,{tag:'Story '+(chapter.index+1)+' / '+story.steps.length,guardian:chapter.kind==='guardian'}));
  for(const challenge of regionChallenges(s,landId))tasks.push(objective('challenge',challenge));
  for(const quest of World.rotatingSideQuests(s,landId))tasks.push(objective('side',quest));
  const milestone=World.regionalAchievement(s,landId);
  tasks.push(objective('milestone',{...milestone,id:landId,unit:'quests',description:'Finish and claim side quests in this region.'},{key:'milestone:'+landId+':'+milestone.stage}));
  const basket=fruitBasketView(s,landId);
  if(basket)tasks.push(objective('basket',{...basket,title:'Collect the fruit basket',current:basket.progressFeet,goal:basket.goalFeet,unit:'ft',
    description:'Walk after finding this basket, then collect it here.',complete:basket.ready},{ready:here&&basket.canClaim,reward:basket.fruit+' fruit'}));
  const trail=[];
  for(const card of contracts(s)){
    const progress=card.objectives.map(o=>o.label+' '+Math.floor(o.count)+' / '+o.target+(o.suffix||'')).join(' · ');
    const percent=card.objectives.reduce((sum,o)=>sum+Math.min(1,o.count/o.target),0)*100/card.objectives.length;
    trail.push(objective('contract',{id:String(card.index),title:card.name,complete:card.complete,reward:{seeds:card.reward}},
      {key:'contract:'+card.index+':'+card.step,step:card.step,progress,percent,detail:'Earn sun seeds for permanent upgrades.'}));
  }
  for(const goal of journalView(s).goals)trail.push(objective('journal',goal));
  const rows=[...tasks,...trail];
  const ready=open?rows.filter(t=>t.ready):[];
  const journey=journeyView(s,landId),event=localEvents(s).find(e=>e.id===landId);
  const places=World.specialLocations(s,landId);
  const stories=Deep.quests.filter(q=>q.land===landId).map(q=>{
    const p=s.meta.deep?.quests?.[q.id]||{stage:0,count:0};return {...q,stage:p.stage,step:q.steps[p.stage],count:p.count,done:Deep.done(s,q.id),unlocked:Deep.unlockedQuest(s,q),pinned:s.meta.deep?.pinned===q.id};
  });
  return {land,here,open,story,rows,tasks,trail,ready,stories,journey,event,places,
    available:actionPhase(s)&&open,unlocked:progress.unlocked,remaining:Math.max(0,land.unlock-progress.totalDistance)};
}
function collect(s,row){
  const id=row.id;
  switch(row.kind){
    case 'chapter':return claimAdventure(s,id);
    case 'challenge':return claimChallenge(s,id);
    case 'side':return World.claimSideQuest(s,id).reward;
    case 'milestone':return World.claimRegionalAchievement(s,id).reward;
    case 'contract':return {seeds:resolveContract(s,Number(id),row.step)};
    case 'journal':return claimJournalGoal(s,id);
    case 'basket':return {fruit:claimFruitBasket(s,id).fruit};
    default:throw Error('Choose a reward.');
  }
}
// The caller supplies the exact keys shown on the board. A stale tap cannot
// collect the next quest in a rotating slot, and a failure pays nothing.
// Offers, visit gifts, and paid destinations always use their own choice UI.
export function collectBoard(s,landId,keys){
  if(!Array.isArray(keys)||!keys.length||new Set(keys).size!==keys.length)throw Error('Choose an unclaimed reward.');
  if(!actionPhase(s))throw Error('Claim rewards on the trail or at camp.');
  const draft=structuredClone(s),board=questBoard(draft,landId);
  if(!board.available)throw Error('Unlock this region first.');
  const list=keys.map(key=>board.ready.find(t=>t.key===key));
  if(list.some(t=>!t))throw Error('A reward changed. Check your quest board.');
  const receipts=list.map(t=>{
    const grant=collect(draft,t);
    return {key:t.key,title:t.title,reward:describePrize(grant)||t.reward,grant};
  });
  validate(draft);
  Object.assign(s,draft);
  return receipts;
}

export function trackOnBoard(s,landId,key){
  const b=questBoard(s,landId);
  const t=b.rows.find(x=>x.key===key);
  if(!b.open||!t||t.claimed||t.ready)throw Error('Choose an open quest.');
  const set=!t.tracked;
  if(t.kind==='chapter'){
    if(set)trackAdventure(s,t.id);else s.meta.pinnedGoal=null;
  }else if(t.kind==='challenge'){
    trackChallenge(s,set?t.id:null);
    if(set)s.meta.pinnedGoal=null;
  }else if(t.kind==='side'){
    World.pinLivingWorldGoal(s,set?t.id:null);
  }else if(t.kind==='journal'){
    trackJournalGoal(s,set?t.id:null);
  }else throw Error('This goal progresses automatically.');
  return set;
}
