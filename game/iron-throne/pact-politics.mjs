import { alive, armiesOf, atWar, declareWar, kingdom, log, relation, sizeOf, treaty } from './core.mjs';
import { beginThread, latest, pairKey, trimPost, writeLetter } from './court-post.mjs';
import { isHumanHouse } from './house-control.mjs';
import { appendConversation, contact, recordPoliticalMemory, tradeBlocked } from './living.mjs';
import { planningView } from './ai-knowledge.mjs';
import { evaluateDeal, commitDeal } from './diplomacy.mjs';
import { marriageSupport } from './marriage.mjs';
import { witnessApproach } from './court-intelligence.mjs';
import { GRAIN, grainSent, pactId } from './pact-records.mjs';
import { foodBalance, grievance, weighPact } from './pact-judgment.mjs';

const aid=n=>({type:'AID',giveAmount:n,giveResource:'food',duration:2});
const name=(s,id)=>kingdom(s,id).name;
const active=p=>p.closed===null;
const letters=(s,p)=>s.cooperation.mail.threads.find(t=>t.id===p.thread);
const directed=(s,p,text)=>log(s,text,'diplomacy',{audience:[p.actor,p.target],public:false});
const willing=(s,h)=>!isHumanHouse(s,h)&&alive(s,h);
const inTime=(s,p)=>s.turn-p.started<=7;
function available(s,a,b){
  const pair=pairKey(a,b);
  return !s.cooperation.mail.schemes.some(p=>{
    if(active(p))return p.actor===a||p.target===b;
    const ago=s.turn-p.closed;
    return ago<30&&pairKey(p.actor,p.target)===pair||ago<20&&p.actor===a||ago<12&&p.target===b;
  });
}
function serve(s,p,warning){
  const {actor,target}=p;
  const amount=Math.max(10,GRAIN-grainSent(s,p));
  const demand=warning?`Our alliance is at risk. Send ${amount} food before turn ${s.turn+2} or we may break the pact.`:
    `Our stores are failing. Can you send ${amount} food to keep the alliance secure?`;
  const text=p.reason+' '+demand;
  directed(s,p,name(s,actor)+' — '+text);
  if(isHumanHouse(s,target)){
    // A dispatch already includes its permanent, unvoiced court record.
    const kind=warning?'pact-warning':'pact-appeal';
    if(!contact(s,actor,kind,text,12,target))
      appendConversation(s,actor,'council',text,{kind,actorHouseId:target,unread:true});
  }
}
function finish(s,p,stage,text,publicText,signer=p.actor){
  const t=letters(s,p);
  if(t&&!t.closed){
    writeLetter(s,t,signer,stage,text,{evidence:p.causes,place:p.place,close:true,
      role:p.partner?'ruler':'chancellor'});
    t.closed=true;
  }
  p.stage=stage;p.closed=p.updated=s.turn;
  if(!publicText)return;
  directed(s,p,publicText);
  if(isHumanHouse(s,p.target))appendConversation(s,p.actor,'council',publicText,
    {kind:'pact-'+stage,actorHouseId:p.target,unread:true});
}
function withdraw(s,p){
  finish(s,p,'withdrawn','Stand down. Taking the town would no longer save our people.',
    name(s,p.actor)+' has withdrawn the warning. The alliance stands.');
}
function start(s,v,actor,target,pact,choice){
  const city=v.tiles[choice.tile],location=city.name||city.id;
  const remedy=`Secure the granaries at ${location} and their approaches to relieve the shortage.`.slice(0,170);
  const text=`${name(v,target)} owes us an answer. ${choice.reason} Ask for ${GRAIN} food before we consider a march on ${location}.`;
  const thread=beginThread(s,actor,actor,'counsel',choice.reason,text,
    {role:'chancellor',intent:'appeal',place:choice.tile,evidence:choice.ids});
  if(!thread)return;
  const p={actor,target,partner:null,pact:pactId(pact),thread:thread.id,
    causes:choice.ids,reason:choice.reason,place:city.id,remedy,alternative:choice.alternative,
    started:s.turn,updated:s.turn,warned:null,stage:'appeal',closed:null,support:0};
  s.cooperation.mail.schemes.push(p);serve(s,p,false);
}
function partnerFor(v,p){
  const {actor,target}=p;
  return v.kingdoms.filter(k=>![actor,target].includes(k.id)&&willing(v,k.id)&&
    atWar(v,k.id,target)&&!atWar(v,actor,k.id)&&!tradeBlocked(v,actor,k.id)&&
    relation(v,actor,k.id).trust>=5&&!treaty(v,k.id,target,'alliance'))
    .sort((a,b)=>relation(v,actor,b.id).trust-relation(v,actor,a.id).trust||a.id.localeCompare(b.id))[0]?.id;
}
// The proposed supplier makes a separate decision during its own activation.
// It may decline even when it has enough grain to fulfill the request.
function supplies(v,p){
  const {actor,target,partner}=p;
  if(v.planningHouse!==partner||!willing(v,partner)||!atWar(v,partner,target)||atWar(v,partner,actor)||
    tradeBlocked(v,partner,actor)||marriageSupport(v,partner,target)>0||
    ['vassalage','alliance','peace','non-aggression'].some(t=>treaty(v,partner,target,t)))return 0;
  const k=kingdom(v,partner),r=relation(v,partner,actor);
  if(r.trust<0||k.honor>.79||r.grievance>=40||
    armiesOf(v,partner).reduce((n,a)=>n+sizeOf(a),0)<14)return 0;
  const n=foodBalance(v,partner).surplus;
  return n>=GRAIN?GRAIN:n>=30?30:0;
}

function offer(s,v,p,choice){
  const other=partnerFor(v,p),record=letters(s,p);
  if(!other){
    if(!choice.solo)return withdraw(s,p);
    const letter=writeLetter(s,record,p.actor,'pledged',
      `No ally can reach us. Our own troops could secure ${v.tiles[p.place].name||p.place}. Check the watch once more before we march.`,
      {role:'marshal',place:p.place,evidence:p.causes});
    if(letter){p.stage='agreed';p.updated=s.turn;}
    return;
  }
  const mail=s.cooperation.mail;
  if(mail.threads.some(t=>pairKey(t.from,t.to)===pairKey(p.actor,other)&&t.updated===s.turn)||
    mail.schemes.some(o=>active(o)&&o.partner===other))return;
  const words=`Would you send ${GRAIN} food if we break with ${name(v,p.target)} and march on ${v.tiles[p.place].name||p.place}? Our court has made no commitment.`;
  const t=beginThread(s,p.actor,other,'rescue',p.reason,words,{place:p.place,evidence:p.causes});
  if(!t)return;
  record.closed=true;p.partner=other;p.stage='bargaining';p.updated=s.turn;p.thread=t.id;
  witnessApproach(s,latest(t),p.target);
}
function answer(s,v,p){
  const t=letters(s,p);
  if(!t||latest(t).from!==p.actor||p.updated>=s.turn)return;
  // A better harvest cannot enlarge a counteroffer the other ruler accepted.
  // If the promised quantity is no longer available, decline the bargain.
  const capacity=supplies(v,p),amount=p.support||capacity;
  if(!amount||capacity<amount||!inTime(s,p)){
    return finish(s,p,'refused','We will send no grain for an attack on your ally. Keep your oath.',
      name(s,p.actor)+' has withdrawn the warning. The alliance stands.',p.partner);
  }
  const revise=amount<GRAIN&&!p.support;
  const text=revise?'Forty would leave too little in reserve. Will thirty feed your soldiers?':
    `Agreed. I will release ${amount} food if your army marches. My stores must still suffice when the hour comes.`;
  if(writeLetter(s,t,p.partner,revise?'counter':'pledged',text,{place:p.place})){
    p.support=amount;p.updated=s.turn;
    if(!revise)p.stage='agreed';
  }
}
function replyAsAlly(s,v,p){
  // No human House (including one under temporary AI control) ever pays
  // automatically. Other allies decide against their own reserves.
  if(p.updated>=s.turn||p.target!==v.planningHouse||!willing(s,p.target))return;
  const k=kingdom(v,p.target),r=relation(v,p.target,p.actor);
  if(k.honor*60+r.trust+r.opinion*.5<45||!treaty(v,p.actor,p.target,'alliance'))return;
  const amount=Math.max(10,GRAIN-grainSent(s,p));
  if(grainSent(s,p)<GRAIN&&foodBalance(v,p.target).surplus>=amount)
    commitDeal(s,p.actor,aid(amount),p.target);
}
function resume(s,v,p,c){
  if(p.updated>=s.turn)return;
  const {actor,target,partner}=p,pact=treaty(v,actor,target,'alliance');
  if(!pact||pactId(pact)!==p.pact||!willing(s,actor)||!alive(v,target)||atWar(v,actor,target))
    return finish(s,p,'expired','The old compact no longer binds us. Cancel the plan.',null);
  const need=c.needs?.find(r=>r.resource==='food');
  const delivered=grainSent(s,p)>=GRAIN;
  if(delivered||!grievance(v,actor,target,p.causes)||need&&need.state!=='Critical'){
    const line=delivered?'The grain arrived. Stand down.':'We have settled the dispute. Stand down.';
    return finish(s,p,'repaired',line,name(v,actor)+(delivered?' received the grain.':' ended the dispute.')+' The alliance stands.');
  }
  const choice=weighPact(v,actor,target,pact,p,need);
  if(!choice||!inTime(s,p)||choice.margin<8||partner&&!willing(s,partner))return withdraw(s,p);
  const t=letters(s,p);
  if(!t||t.closed)return withdraw(s,p);
  p.alternative=choice.alternative;
  if(p.stage==='appeal'){
    if(writeLetter(s,t,actor,'warning',`${name(v,target)} has yet to supply the grain. Send a formal warning and give them time to answer.`,
      {evidence:p.causes,place:p.place})){
      p.warned=p.updated=s.turn;p.stage='warning';serve(s,p,true);
    }
    return;
  }
  if(p.stage==='warning')return offer(s,v,p,choice);
  if(p.stage==='bargaining'){
    if(latest(t).intent!=='counter')return;
    if(choice.grain<12)return withdraw(s,p);
    if(writeLetter(s,t,actor,'reply','Thirty will cover the march. Confirm that your wagons are ready.',{place:p.place}))p.updated=s.turn;
    return;
  }
  if(p.stage!=='agreed'||latest(t).intent!=='pledged'||!p.warned||s.turn<p.warned+2)return;
  if(partner){
    const help=aid(p.support);
    if(choice.margin+p.support*.32<29||!p.support||supplies(planningView(s,partner),p)<p.support||
      evaluateDeal(s,actor,help,partner).status!=='accept')return withdraw(s,p);
    // The same synchronous game commands apply the transfer and war once.
    // All refusal paths are checked before a single grain leaves a store.
    if(!commitDeal(s,actor,help,partner).ok)return withdraw(s,p);
  }else if(!choice.solo)return withdraw(s,p);
  if(!declareWar(s,actor,target))return withdraw(s,p);
  const account=`${name(s,actor)} broke the alliance to secure a grain supply. ${p.reason} An appeal on turn ${p.started} and a warning on turn ${p.warned} went unanswered.`;
  finish(s,p,'breach',`Our orders are sealed. March on ${v.tiles[p.place].name||p.place}.`,account);
  recordPoliticalMemory(s,target,actor,'war',account,10);
  return {army:choice.army,tile:choice.tile,target};
}

export function advancePactPolitics(s,actor,c){
  const v=c.view,mail=s.cooperation?.mail;
  if(!mail||s.knowledgeView||s.outcome||v.planningHouse!==actor||!willing(s,actor))return;
  for(const p of mail.schemes.filter(active)){
    if(p.target===actor)replyAsAlly(s,v,p);
    if(p.partner===actor&&p.stage==='bargaining')answer(s,v,p);
  }
  const underway=mail.schemes.find(p=>active(p)&&p.actor===actor);
  if(underway)return resume(s,v,underway,c);
  // This path is cold during ordinary turns, even in a twelve-House game.
  if(!v.pledges.some(p=>p.creditor===actor&&p.status==='broken'))return;
  trimPost(s);
  const rivals=[];
  for(const pact of v.treaties.filter(t=>t.type==='alliance'&&t.expires>v.turn&&t.parties.includes(actor))){
    const target=pact.parties.find(h=>h!==actor);
    if(!alive(v,target)||!available(s,actor,target))continue;
    const choice=weighPact(v,actor,target,pact,null,c.needs?.find(n=>n.resource==='food'));
    if(choice&&choice.margin>=8)rivals.push({target,pact,choice});
  }
  rivals.sort((a,b)=>b.choice.margin-a.choice.margin||a.target.localeCompare(b.target));
  const best=rivals[0];
  if(best)start(s,v,actor,best.target,best.pact,best.choice);
}
