import { atWar, kingdom } from './core.mjs';
import { marriageDiscussionFor } from './marriage-discussion-state.mjs';
import { reliefRequest } from './pact-records.mjs';

// Read only from the actor's projected view. A House occupies one inbox row,
// even when it has sent multiple letters and several offers are still open.
const between=(entry,a,b)=>entry.parties.includes(a)&&entry.parties.includes(b);
const name=(s,id)=>s.kingdoms.find(k=>k.id===id)?.name||'another House';
export function courtBrief(s,actor,id){
  const unread=kingdom(s,id).relations[actor].unread||0;
  const choices=[];
  const add=(action,title,turn,target=null)=>choices.push({action,title,turn,target});
  const plea=reliefRequest(s,actor,id);
  if(plea)add('aid',plea.warned?'Alliance at risk':'Grain requested',plea.warned?plea.warned+1:plea.started+1,Math.max(10,plea.remaining));
  for(const p of s.pledges)if(p.status==='pending'&&p.debtor===actor&&p.creditor===id)
    add('records',p.marriageId?'Family defense called':'Your promise is due',p.deadline);
  for(const t of s.treaties)if(t.expires>s.turn&&t.expires-s.turn<=2&&between(t,actor,id))
    add('renew',t.type.charAt(0).toUpperCase()+t.type.slice(1)+' expires',t.expires,t.type);
  for(const p of s.cooperation?.formalProposals||[]){
    if(p.councilId||p.status==='dismissed'||p.expires<s.turn)continue;
    const own=p.proposer===actor,r=p.responses?.[own?id:actor];
    if(own&&p.requestedHouses.includes(id)&&p.status==='draft')add('formal','Review your unsent terms',p.expires,p.id);
    else if(own&&['counter','alternative'].includes(r?.status)&&!r.offerAnswered)add('formal',r.status==='counter'?'Counteroffer':'Offer of support',p.expires,p.id);
    else if(!own&&p.proposer===id&&r?.status==='awaiting-human')add('formal','Proposal awaiting you',p.expires,p.id);
  }
  for(const o of s.commerce?.offers||[])if(o.from===id&&(o.to||'ashen')===actor&&o.status==='pending'&&o.expires>=s.turn)
    add('trade','Trade offer',o.expires,o.id);
  const n=marriageDiscussionFor(s,actor,id);
  if(n&&s.turn-n.lastDiscussed>=9&&s.turn-n.lastDiscussed<=12)add('family','Marriage talks lapse after',n.lastDiscussed+12);
  const invite=s.royalBonds?.invitations?.find(i=>i.from===id&&i.to===actor&&i.status==='open'&&i.expires>=s.turn);
  if(invite)add('family','Invitation to discuss marriage',invite.expires);
  choices.sort((a,b)=>a.turn-b.turn);
  const first=choices[0],due=first?.turn??Infinity,urgent=due<=s.turn+2;
  return {id,first,due,urgent,unread,rank:urgent?0:first?1:unread?2:3,count:choices.length,
    text:first?first.title+' · T'+first.turn+(choices.length>1?'  +'+(choices.length-1):''):''};
}
export function compareBriefs(a,b){
  return a.rank-b.rank||a.due-b.due||b.unread-a.unread;
}

// Mirror the visible effects of core.declareWar, without evaluating any
// private attitude or inferring who belongs to an undiscovered coalition.
export function pressureWarnings(s,actor,id){
  if(atWar(s,actor,id))return [];
  const broken=s.treaties.filter(t=>t.expires>s.turn&&between(t,actor,id));
  const rows=broken.map(t=>`Break ${t.type==='access'?'military access':t.type} with ${name(s,id)} (through turn ${t.expires-1}).`);
  for(const p of s.pledges)if(p.status==='pending'&&p.debtor===actor&&p.creditor===id)
    rows.push(`Breach your ${p.marriageId?'family defense':(p.intent?.type||'promise').toLowerCase().replace(/^pledge_/,'').replaceAll('_',' ')} pledge to ${name(s,id)} due on turn ${p.deadline}.`);
  for(const m of s.royalBonds?.marriages||[])if(m.status!=='broken'&&m.parties.includes(id)){
    if(m.parties.includes(actor))rows.push(`Break the family bond with ${name(s,id)}, even if its peace term has ended.`);
    else rows.push(`Anger ${name(s,m.parties.find(x=>x!==id))}, a relative of ${name(s,id)}.`);
  }
  for(const t of s.treaties)if(t.type==='alliance'&&t.expires>s.turn&&t.parties.includes(id)&&!t.parties.includes(actor))
    rows.push(`Anger their ally, ${name(s,t.parties.find(x=>x!==id))}.`);
  if(broken.length)rows.push('Every other House will lose trust in you.');
  return [...new Set(rows)];
}
