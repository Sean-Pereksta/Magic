import { armiesOf, atWar, distance, findPath, kingdom, neighbors, relation, settlements, sizeOf, strength, treaty } from './core.mjs';
import { tileProduction } from './economy.mjs';
import { activePlan, assaultAssessment, militaryPlan } from './plans.mjs';
import { economicNeeds } from './trade-economy.mjs';
import { personalWillingness } from './emotions.mjs';
import { marriageSupport } from './marriage.mjs';
import { memberOperation } from './cooperation-state.mjs';
import { pairKey } from './court-post.mjs';

const due=p=>p.resolvedTurn??p.deadline;
const open=p=>p.status==='broken'&&!p.repairOf&&!['settled','agreed','forgiven'].includes(p.repair?.status);
const foodPledge=p=>p.intent.type==='PROMISE'&&p.intent.giveResource==='food'&&p.intent.giveAmount>=30;
const fieldLoss=(v,army,turn,place)=>v.militaryEvents.some(e=>e.defender===army&&
  e.turn>=turn-2&&e.turn<=turn+1&&e.winner!==army&&(!place||e.tile===place));

// Only the creditor can bring this grievance. A repair, a private remark,
// several penalties from the same incident or a single debt are not causes.
export function grievance(v,actor,target,ids=null){
  const missed=v.pledges.filter(p=>p.creditor===actor&&p.debtor===target&&open(p)&&
    (!ids||ids.includes(p.id))&&due(p)<=v.turn&&v.turn-due(p)<=10).sort((a,b)=>due(b)-due(a));
  const dates=new Set(),incidents=new Set(),food=[];
  for(const p of missed){
    const turn=due(p);
    const defense=['PLEDGE_DEFEND','DEFEND'].includes(p.intent.type)&&fieldLoss(v,actor,turn,p.intent.targetId);
    const guarantee=p.intent.type==='GUARANTEE'&&p.triggered&&fieldLoss(v,actor,turn);
    if(defense||guarantee)return {ids:[p.id],reason:`A defense pledge failed on turn ${turn} when our forces suffered a loss.`};
    if(!foodPledge(p)||dates.has(turn)||incidents.has(p.operationId||p.id))continue;
    dates.add(turn);incidents.add(p.operationId||p.id);food.push(p);
    if(food.length===2)return {ids:food.map(item=>item.id),
      reason:`Grain promised for turns ${due(food[1])} and ${due(food[0])} never arrived.`};
  }
  return null;
}

function committed(v,actor,target){
  if(v.treaties.some(t=>t.type==='vassalage'&&t.expires>v.turn&&t.parties.includes(actor)))return true;
  if(['peace','non-aggression'].some(type=>treaty(v,actor,target,type)))return true;
  if(memberOperation(v,actor)||v.cooperation.vassalOrders?.some(o=>o.vassal===actor&&o.status==='active'))return true;
  if(v.intrigue?.plans.some(p=>p.actor===actor&&activePlan(p)&&militaryPlan(p)))return true;
  return v.pledges.some(p=>p.debtor===actor&&p.status==='pending'&&!p.breached&&
    (p.creditor===target||p.intent.type!=='PROMISE'));
}

export function foodBalance(v,actor){
  return economicNeeds(v,actor,{tradeReserves:true}).find(n=>n.resource==='food');
}

// Only a currently observed harvest within one march can be a remedy.
// Remembered formations raise the cost, they cannot establish a target.
function granary(v,k,target,required){
  const owner=k.id;
  const soldiers=armiesOf(v,owner).filter(a=>!a.scout&&!a.regroupTarget&&a.morale>=.75&&
    !a.embarkOrder&&!a.commandId&&sizeOf(a)>=18&&v.tiles[a.tile]?.owner===owner);
  if(!soldiers.length)return null;
  const rival=armiesOf(v,target);
  const war={...v,wars:[...v.wars,pairKey(owner,target)]};
  const choices=[];
  for(const tile of settlements(v,target)){
    if(tile.fog!=='visible'||tile.inferredOwner||tile.capital||tile.siege||required&&tile.id!==required)continue;
    const grain=tileProduction(tile,owner).food+neighbors(v,tile).filter(t=>t.fog==='visible'&&
      t.owner===target&&['farm','fishingDock'].includes(t.building)).reduce((n,t)=>n+tileProduction(t,owner).food,0);
    if(grain<8)continue;
    const danger=rival.filter(a=>a.tile!==tile.id&&distance(v.tiles[a.tile],tile)<=3)
      .reduce((n,a)=>n+strength(a)*(a.remembered?Math.max(.25,a.confidence):1),0);
    for(const a of soldiers){
      if(distance(v.tiles[a.tile],tile)>2||danger>strength(a)*.65)continue;
      const path=findPath(war,a.tile,tile.id,owner);
      if(!path.length||path.length>2||path.some(id=>v.tiles[id]?.fog!=='visible'))continue;
      const fight=assaultAssessment(v,k,a,tile);
      if(!fight.assault||fight.uncertain||fight.lossFraction>.27)continue;
      const power=strength(a),risk=100*fight.lossFraction+38*danger/Math.max(1,power);
      const value=Math.min(30,grain*1.5)-risk-3*(path.length-1);
      choices.push({tile:tile.id,army:a.id,grain,value});
    }
  }
  return choices.sort((a,b)=>b.value-a.value||a.tile.localeCompare(b.tile)||a.army.localeCompare(b.army))[0];
}

// Compare distinct lawful courses every time. A tie always honours the pact.
// This module takes only planningView data, never a second House's treasury.
export function weighPact(v,actor,target,pact,request=null,food=null){
  if(!v.knowledgeView||v.planningHouse!==actor||atWar(v,actor,target))return null;
  const cause=grievance(v,actor,target,request?.causes);
  if(!cause||committed(v,actor,target))return null;
  const k=kingdom(v,actor),r=relation(v,actor,target);
  if(k.resources.food>=30||r.grievance<32||r.trust>28||r.opinion>=25)return null;
  const balance=food||foodBalance(v,actor);
  if(balance.state!=='Critical'||balance.production>0)return null;
  const left=pact.expires-v.turn;
  if(left<=(request?1:5))return null;
  const home=settlements(v,actor).find(t=>t.capital===actor);
  if(!home||v.armies.some(a=>atWar(v,actor,a.owner)&&!a.remembered&&distance(v.tiles[a.tile],home)<=3))return null;
  const place=granary(v,k,target,request?.place);
  if(!place)return null;
  const support=v.pledges.filter(p=>p.creditor===actor&&p.debtor===target&&
    p.status==='fulfilled'&&v.turn-due(p)<=20).length;
  const kin=Math.max(0,marriageSupport(v,actor,target));
  const gratitude=Math.max(0,personalWillingness(v,actor,target));
  const help=Math.min(4,(r.gifts||[]).filter(g=>v.turn-g.turn<=16&&g.amount>=25).length+support);
  const commerce=['recurring','trade'].reduce((n,kind)=>n+(treaty(v,actor,target,kind)?9:0),0);
  const reprisals=v.treaties.filter(t=>t.type==='alliance'&&t.parties.includes(target)&&
    !t.parties.includes(actor)&&t.expires>v.turn).length*6;
  const cost=18+k.honor*(36+40*k.honor)+kin*2+gratitude+help*9+r.dependency*.42+commerce+reprisals;
  const survival=30-Math.max(0,k.resources.food)+Math.min(12,-balance.production);
  const motive=survival+place.value+Math.min(30,r.grievance*.35)+k.ambition*12;
  const keep=6+Math.max(0,r.trust)*.55+Math.max(0,r.reliability-45)*.18;
  const bargain=8+Math.max(0,r.opinion+24)*.42+(request?.warned?0:7);
  const wait=Math.max(0,35-left*4);
  const lawful=Math.max(keep,bargain,wait);
  const alternative=lawful===wait?'Wait for the alliance to expire':lawful===keep?'Keep the alliance and ration our grain':'Ask for a replacement delivery';
  const margin=motive-cost-lawful;
  return {...cause,...place,margin,alternative,solo:margin>=39&&k.resources.food<=8&&place.grain>=15&&k.honor<.32};
}
