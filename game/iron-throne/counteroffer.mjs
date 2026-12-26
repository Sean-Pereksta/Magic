import { kingdom } from './core.mjs';
import { portrait } from './court-portraits.mjs';
import { esc, icon, settlementChanges } from './family-audience.mjs';
import { formalDescription } from './formal-proposals.mjs';
import { tradeCardModel } from './trade-card.mjs';

const resourceIcon=resource=>`<i class="trade-resource resource-${esc(resource)}" aria-hidden="true"></i>`;
const quantity=(amount,resource)=>`<span class="receipt-item">${resourceIcon(resource)}<b>${amount} ${esc(resource)}</b></span>`;
const name=(s,id)=>esc(kingdom(s,id).name.replace(/^House /,''));

function tradeTerms(s,p,i){
  // For a request, the requested party's goods are on the stored give side.
  const local=k=>tradeCardModel(k,kingdom(s,p.proposer).resources,{reverse:p.direction==='request'});
  const current=local(i),original=local(p.intent);
  if(!current||!original)return '';
  const leg=side=>{
    const was=new Map(original[side].map(r=>[r.resource,r.amount]));
    const now=new Map(current[side].map(r=>[r.resource,r.amount]));
    const goods=[...new Set([...now.keys(),...was.keys()])];
    const rows=goods.map(resource=>{
      const old=was.get(resource)||0,value=now.get(resource)||0,diff=old!==value;
      const balance=current[side].find(r=>r.resource===resource)?.balance;
      return `<div class="receipt-item${diff?' altered':''}">${resourceIcon(resource)}<div>
        <b>${diff?`<del>${old}</del> → `:''}${value} ${esc(resource)}</b>
        ${balance?`<small>${esc(balance)}</small>`:'<small>Removed</small>'}</div></div>`;
    }).join('');
    return `<section><h4>${side==='give'?'You give':'You receive'}</h4>${rows||'<p>Nothing</p>'}</section>`;
  };
  const timing=i.type==='RECURRING'?`Each turn for ${i.duration} turns · Balances show the first delivery.`:'One exchange on acceptance';
  return `<div class="receipt-table">${leg('give')}${leg('receive')}</div><p class="receipt-timing">${timing}</p>`;
}
function marriageTerms(s,p,h,i){
  const changes=settlementChanges(p.intent,i);
  return `<div class="settled-match">
    <h4>${icon('rings')}${name(s,p.proposer)} · ${esc(i.actorMember)} &amp; ${name(s,h)} · ${esc(i.rulerMember)}</h4>
    <p>${quantity(i.giveAmount,i.giveResource)} upfront${i.shipmentAmount?` and ${i.shipmentAmount} ${esc(i.shipmentResource)} per turn for ${i.shipmentTurns} turns`:''}.</p>
    <p>Peace for ${i.duration} turns. ${i.defense?'Answer attacks within three turns.':'No defense pledge.'} ${i.trade?'Trade included.':'No trade pact.'}</p>
    ${changes.length?`<ul class="settlement-diff">${changes.map(v=>`<li>${esc(v)}</li>`).join('')}</ul>`:''}</div>`;
}
function alternativeTerms(p,r){
  return r.alternativeIntents.map(i=>i.type==='AID'?
    `<div class="support-list"><b>You receive</b>${(i.giveItems||[{resource:i.giveResource,amount:i.giveAmount}]).map(x=>quantity(x.amount,x.resource)).join('')}</div>`:
    `<p>${esc(formalDescription({...p,direction:'request',intent:i,operationId:null}))}</p>`).join('');
}
function otherTerms(p,i){
  const changes=[];
  if(i.giveAmount!==p.intent.giveAmount||i.giveResource!==p.intent.giveResource)
    changes.push(`${p.intent.giveAmount} ${p.intent.giveResource} → ${i.giveAmount} ${i.giveResource}`);
  if(i.receiveAmount!==p.intent.receiveAmount||i.receiveResource!==p.intent.receiveResource)
    changes.push(`${p.intent.receiveAmount} ${p.intent.receiveResource} → ${i.receiveAmount} ${i.receiveResource}`);
  if(i.duration!==p.intent.duration)changes.push(`${p.intent.duration} turns → ${i.duration} turns`);
  return `<p>${esc(formalDescription({...p,intent:i}))}</p>${changes.length?`<p class="terms-change">${esc(changes.join(' · '))}</p>`:''}`;
}

export function responseSheet(s,p,h,{actionable,voice=''}={}){
  const r=p.responses[h],i=r.counterIntent,alternative=r.status==='alternative',done=r.offerAnswered;
  const expired=s.turn>p.expires;
  const title=alternative?'Alternative support':'Counteroffer';
  const timing=done?done==='modified'?'Revised offer sent':done==='accepted'?'Accepted':'Declined':
    expired?'Expired on turn '+p.expires:'Reply by turn '+p.expires;
  const headline=`<header class="counter-title">${portrait(s,h)}<div><b>${p.councilId&&!done?'<span class="formal-indicator" aria-hidden="true">◐</span> ':''}${title}</b>
    <small>${esc(kingdom(s,h).name)} · ${timing}</small></div>${icon(done==='accepted'?'seal':expired?'time':'letter')}</header>`;
  const terms=alternative?alternativeTerms(p,r):i?.type==='MARRIAGE'?marriageTerms(s,p,h,i):
    ['EXCHANGE','RECURRING'].includes(i?.type)?tradeTerms(s,p,i)||otherTerms(p,i):otherTerms(p,i);
  const old=tradeCardModel(p.intent,kingdom(s,p.proposer).resources,{reverse:p.direction==='request'});
  const list=leg=>leg.map(x=>x.amount+' '+esc(x.resource)).join(' + ')||'nothing';
  const original=`<details class="original-offer"><summary>Original offer</summary><p>${old?
    `You give ${list(old.give)}. You receive ${list(old.receive)}. ${esc(old.note)}`:esc(formalDescription(p))}</p></details>`;
  const answer=done?`<p class="formal-offer-result">${done==='modified'?'Revised offer sent. The earlier terms are closed.':`${alternative?'Support offer':i?.type==='MARRIAGE'?'Marriage counteroffer':i?.type==='EXCHANGE'||i?.type==='RECURRING'?'Trade counteroffer':'Your counteroffer'} ${esc(done)}.`}</p>`:
    actionable?`<div class="button-row formal-offer-actions">
      <button type="button" class="primary" data-formal-answer="${esc(p.id)}" data-house="${esc(h)}" data-decision="accept" aria-label="Accept ${alternative?'Support Offer':'Counteroffer'}">Accept ${alternative?'support':'counteroffer'}</button>
      <button type="button" data-formal-modify="${esc(p.id)}" data-house="${esc(h)}" aria-label="Modify / New Offer">Revise</button>
      <button type="button" data-formal-answer="${esc(p.id)}" data-house="${esc(h)}" data-decision="decline">Decline</button></div>`:
      `<p class="formal-offer-result">${expired?'This offer has expired.':'These terms are no longer available.'}</p>`;
  const body=done||expired?`<details class="original-offer"><summary>View recorded terms</summary><p>${esc(alternative?r.alternativeIntents.map(intent=>formalDescription({...p,operationId:null,intent,direction:'request'})).join(' · '):formalDescription({...p,intent:i}))}</p></details>`:terms+original;
  return `<section class="formal-response counter-sheet" data-formal-house="${esc(h)}" data-formal-status="${esc(r.status)}">${headline}${voice}${body}${answer}</section>`;
}
