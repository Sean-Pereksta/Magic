// Transient presentation data, kept outside encrypted saves and the combat RNG.
// One round of small snapshots is enough for playback, even after a knockout.
import {rider} from './deep-journal.mjs';
const history=new WeakMap();
const limits=new WeakMap();
function copyUnit(p){
  if(!p)return null;
  return {id:p.id,species:p.species,stage:p.stage||0,level:p.level||1,types:[...(p.types||[])],
    mastery:p.mastery||null,nickname:p.nickname||'',hp:p.hp,energy:p.energy,
    shield:p.shield||0,charging:p.charging?.id||null,guard:!!p.guard};
}
function pair(s){
  const gauges=limits.get(s);
  return [s.run.monkey,s.run.battle?.enemy].map((p,i)=>{
    if(!p)return null;
    const partner=i===0&&rider(s,p);
    return {...copyUnit(p),...gauges?.get(p.id),...(partner?{rider:copyUnit(partner)}:{})};
  });
}
export function startRoundTrace(s,metrics=[]){
  const b=s.run.battle;
  // Pooling and turn equipment are still active here. Capture both values
  // before a knockout, reward or switch changes the post-round roster.
  limits.set(s,new Map(metrics));
  history.set(s,{id:b.id,round:b.round,before:pair(s),actions:[]});
}
export function lastRound(s){return history.get(s)||null;}

export function recordMove(s,actor,target,id,side,apply){
  const trace=history.get(s),b=s.run.battle;
  if(!trace||trace.id!==b?.id||trace.round!==b.round)return apply();
  const action={kind:'move',id,side,before:pair(s),actor:copyUnit(actor),target:copyUnit(target)};
  const offset=b.hitFeedback?.length||0;
  trace.actions.push(action);
  const outcome=apply();
  const hit=b.hitFeedback?.slice(offset).find(h=>h.actorId===actor.id&&h.moveId===id);
  action.hit=hit&&{...hit};
  action.after=pair(s);
  action.user=copyUnit(actor);
  action.receiver=copyUnit(target);
  if(actor.charging?.id===id)action.kind='charge';
  else if(!hit&&(actor.guard||actor.shield>action.actor.shield))action.kind='guard';
  else if(!hit&&actor.hp>action.actor.hp)action.kind='heal';
  else if(!hit)action.kind='skill';
  return outcome;
}

export function recordSwitch(s,side,apply){
  const trace=history.get(s),b=s.run.battle;
  if(!trace||trace.id!==b?.id||trace.round!==b.round||trace.done)return apply();
  const before=pair(s),result=apply(),after=pair(s);
  const index=side==='player'?0:1;
  if(before[index]?.id!==after[index]?.id)trace.actions.push({kind:'switch',side,before,after});
  return result;
}

export function finishRoundTrace(s){
  const trace=history.get(s);
  if(trace){trace.done=true;trace.after=pair(s);}
  limits.delete(s);
  return trace;
}
