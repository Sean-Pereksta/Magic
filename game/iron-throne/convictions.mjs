import { atWar, kingdom, relation } from './core.mjs';
import { storyById } from './stories.mjs';
import { isHumanHouse } from './house-control.mjs';
import { borderThreat } from './living.mjs';

// A disposition is specific to a listener, speaker and decision. We store
// evidence codes rather than text supplied by either participant or the model.
const topics = {
  ALLIANCE: ['Alliance', /\b(?:alliance|allies|ally with|join our houses|unite our houses)\b/],
  DEFEND: ['Defense', /\b(?:defend|defending|defen[cs]e|reinforce|reinforcements|hold the)\b/],
  ACCESS: ['Passage', /\b(?:passage|open borders|military access|march through|let us pass)\b/],
  PEACE: ['Peace', /\b(?:peace|ceasefire|truce|end (?:the|this|our) war)\b/],
  NON_AGGRESSION: ['Non-aggression', /\b(?:non[ -]aggression|neutrality pact)\b/],
  JOINT_WAR: ['Joint war', /\b(?:join (?:our|the|us in) war|war (?:against|on|with)|attack|attacking|invade|invading|go to war with|joint war|strike (?:at|against))\b/]
};
const reasons = {
  oath: 'You cited a pledge you fulfilled.',
  gift: 'You reminded them of supplies you sent.',
  danger: 'You appealed to a shared enemy.',
  withdrawal: 'Their scouts saw the withdrawal you mentioned.',
  refusal: 'You argued against this course.',
  threat: 'Your ultimatum made them wary.',
  breach: 'A broken oath undercuts your appeal.',
  unsupported: 'They need evidence before they will reconsider.'
};
const negative = /\b(?:oppose|reject|refuse|against attacking|against invading|against (?:an? |the |this |our )?(?:alliance|war|attack|peace|truce|passage|defen[cs]e)|no (?:more )?(?:war|alliance|attack|peace|truce|passage)|(?:do not|don’t|don't|never|should not|shouldn’t|shouldn't|won't|will not|cannot|can't) (?:want|support|agree|seek|join|allow|make|attack|defend|grant|invade|ally|go to war))\b/;
const coercion = /\b(?:or (?:else|we will|i will|die|face)|destroy you|burn your|crush you|force you|pay or|kneel or)\b/;
const deeds = /\b(?:kept|honou?red|fulfilled|delivered|upheld|promise|word|oath|pledge|swore)\b/;
const supplies = /\b(?:aid|supplies|food|grain|gold|gift|helped|relief|sent you)\b/;
const danger = /\b(?:common|shared|mutual|both|enemy|enemies|threat)\b/;
const withdrawal = /\b(?:withdrew|withdrawn|withdrawal|pulled back|moved away|stood down)\b/;
const target = (s, ids, text) => s.kingdoms.filter(k=>!ids.includes(k.id)&&new RegExp('\\b'+k.id+'\\b','i').test(text));
const keyOf = (topic,id) => id ? topic+':'+id : topic;
const duration = 5;

function evidence(s,listener,speaker,text,foe,incident) {
  const r=relation(s,listener,speaker);
  if(coercion.test(text))return 'threat';
  if(negative.test(text))return 'refusal';
  if(/\b(?:never|not|no|haven't|didn't|hardly) (?:sent|kept|delivered|withdrew|helped|honou?red|fulfilled|aid|supplies)\b/.test(text))return 'unsupported';
  if(withdrawal.test(text)&&borderThreat(s,listener,speaker).withdrawalObserved)return 'withdrawal';
  if(danger.test(text)&&s.kingdoms.some(k=>(!foe||foe===k.id)&&![speaker,listener].includes(k.id)&&atWar(s,speaker,k.id)&&atWar(s,listener,k.id)))return 'danger';
  const shipment=text.match(/\b(\d+)\s+(food|gold|wood|iron|stone|horses|tools|arms)\b/);
  if(supplies.test(text)&&/\b(?:sent|gave|helped|delivered|shared|supplied|our aid|my aid|our gift|my gift|remember the)\b/.test(text)&&
      r.gifts?.some(g=>g.amount>=10&&s.turn-g.turn<12&&(!shipment||(g.resource===shipment[2]&&g.amount===Number(shipment[1])))&&
        (!incident||(['gift','relief'].includes(incident.kind)&&incident.turn===g.turn&&incident.parties[0]===speaker))))return 'gift';
  if(deeds.test(text)&&/\b(?:kept|honou?red|fulfilled|upheld|delivered|broken|broke|remember)\b/.test(text)){
    const p=s.pledges.filter(p=>(!incident||incident.pledgeId===p.id)&&(!shipment||(p.intent.giveResource===shipment[2]&&p.intent.giveAmount===Number(shipment[1])))&&p.debtor===speaker&&p.creditor===listener&&!p.operationId&&['fulfilled','broken'].includes(p.status)).at(-1);
    if(p)return p.status==='fulfilled'?'oath':'breach';
  }
  return 'unsupported';
}

export function noteArgument(s,listener,speaker,message,storyId=null) {
  if(isHumanHouse(s,listener)||speaker===listener||s.outcome)return;
  let text=message.toLowerCase().trim();
  const subjects=phrase=>Object.entries(topics).filter(([,entry])=>entry[1].test(phrase));
  let matches=subjects(text);
  // A refusal can be followed by a different suggestion. Scope the refusal
  // to its own sentence, never to that alternative.
  if(matches.length>1){
    const opposed=text.split(/[.!?]+/).filter(s=>negative.test(s)&&subjects(s).length===1);
    if(opposed.length===1){text=opposed[0];matches=subjects(text);}
  }
  if(matches.length!==1||/\b(?:heard|rumou?r|said that|allegedly|what if|suppose|hypothetically)\b/.test(text))return;
  const topic=matches[0][0], others=target(s,[listener,speaker],text);
  if(topic==='JOINT_WAR'&&others.length!==1)return;
  if(![negative,coercion,deeds,supplies,danger,withdrawal].some(re=>re.test(text)))return;
  const foe=topic==='JOINT_WAR'?others[0].id:null, key=keyOf(topic,foe);
  const r=relation(s,listener,speaker), book=r.convictions??={}, previous=book[key];
  const incident=storyId&&storyById(s,speaker,listener,storyId);
  if(storyId&&!incident)return;
  const reason=evidence(s,listener,speaker,text,foe,incident);
  // Repetition cannot stack, extend an active effect or erase opposition with
  // an unsupported claim. Fresh contrary evidence can matter on a later turn.
  if(previous&&s.turn-previous.turn<duration&&(reason===previous.reason||reason==='unsupported'||previous.turn===s.turn&&previous.reason!=='unsupported'))return;
  book[key]={turn:s.turn,reason};
  r.convictions=book;
}

function explain(s,listener,key,entry) {
  const [topic,foe]=key.split(':'), k=kingdom(s,listener), {reason,turn}=entry;
  const age=s.turn-turn;
  if(age>=duration||age<0||!Object.hasOwn(topics,topic))return null;
  const factor={oath:k.honor,gift:k.greed,danger:k.ambition,withdrawal:k.paranoia,
    refusal:-.5,threat:-k.paranoia,breach:-k.honor,unsupported:0}[reason];
  const weight=Math.sign(factor)*Math.ceil((7+Math.abs(factor)*11)*(duration-age)/duration);
  const title=topics[topic][0]+(foe?' against '+kingdom(s,foe).name:'');
  const leaning=weight>0?'More receptive':weight<0?'Opposed':'Unconvinced';
  const next=weight>0?'Put specific terms before the court.':reason==='threat'||topic==='PEACE'||topic==='ACCESS'
    ?'Withdraw troops in sight of their scouts, then raise it again.':'Honor a pledge or send aid, then make your case again.';
  return {title,leaning,weight,turn,through:turn+duration-1,reason:reasons[reason],next,explanation:title+' · '+leaning.toLowerCase()+'. '+reasons[reason]};
}
export function stanceFor(s,listener,speaker,intent) {
  const key=keyOf(intent.type,intent.type==='JOINT_WAR'?intent.targetId:null);
  const entry=relation(s,listener,speaker)?.convictions?.[key];
  return entry?explain(s,listener,key,entry):null;
}
export function convictionView(s,listener,speaker) {
  return Object.entries(relation(s,listener,speaker)?.convictions||{}).map(([k,v])=>explain(s,listener,k,v))
    .filter(Boolean).reverse().sort((a,b)=>b.turn-a.turn);
}
export function validateConvictions(s) {
  const fail=()=>{throw new Error('Damaged diplomatic positions.');};
  for(const k of s.kingdoms)for(const [speaker,r] of Object.entries(k.relations)){
    const rows=r.convictions;
    if(rows===undefined)continue;
    if(!rows||typeof rows!=='object'||Array.isArray(rows)||Object.keys(rows).length>s.kingdoms.length+3)fail();
    for(const [key,v] of Object.entries(rows)){
      const [topic,foe]=key.split(':');
      if(!Object.hasOwn(topics,topic)||key!==keyOf(topic,foe)||
        (topic==='JOINT_WAR'?(!kingdom(s,foe)||[speaker,k.id].includes(foe)):!!foe)||
        !v||Object.keys(v).length!==2||!Number.isInteger(v.turn)||v.turn<0||v.turn>s.turn||
        typeof v.reason!=='string'||!Object.hasOwn(reasons,v.reason))fail();
    }
  }
}
