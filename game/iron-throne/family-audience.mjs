import { CAMPAIGN_HOUSES } from './data.mjs';
import { kingdom, atWar } from './core.mjs';
import { FAMILY_ROLES, marriageContext, marriageBetween, openMarriageInvitation } from './marriage.mjs';
import { portrait } from './court-portraits.mjs';

export const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
export const icon=type=>`<i class="court-icon ${type}" aria-hidden="true"></i>`;
const roleNames={ruler:'Ruler',daughter:'Daughter',son:'Son'};
const goods=['gold','food','iron','horses'];
const house=(s,id)=>esc(kingdom(s,id).name);
const heading=(title,back='chat')=>`<header><button type="button" data-audience="${back}">‹ ${back==='chat'?'Back':'Family'}</button><h3>${title}</h3></header>`;
export function adultPortrait(s,id,role){
  if(role==='ruler')return portrait(s,id,'kin-face');
  const n=CAMPAIGN_HOUSES.findIndex(k=>k.id===id)*2+Number(role==='son');
  return `<span class="kin-face relative" aria-hidden="true" style="--kin-x:${n%4*100/3}%;--kin-y:${Math.floor(n/4)*20}%"></span>`;
}
export function matchFor(s,actor,id,selection={}){
  const {discussion:n,readiness,available}=marriageContext(s,id,actor);
  const pick=(key,roles,fallback)=>[selection[key],n?.[key],fallback,roles[0]].find(r=>roles.includes(r))||'';
  const a=pick('actorMember',available.speaker,'ruler'),b=pick('rulerMember',available.ruler,'daughter');
  const same=!!n&&a===n.actorMember&&b===n.rulerMember&&s.turn-n.lastDiscussed<=12;
  const blocked=!a||!b||atWar(s,actor,id)||!!s.outcome;
  const valid=same&&!blocked&&readiness.status==='ready';
  const later=same&&n.lastDiscussed===s.turn;
  const text=blocked?readiness.reason:!same?(n?'Changing either adult starts a new discussion.':'Introduce the two adults. The court needs time to consider the match.'):
    valid?'Both courts can now review an exact settlement.':later&&n.rounds===1?'Your introduction is on record. Return next turn.':
    n.rounds<2?'Continue the discussion on this turn.':readiness.reason;
  return {a,b,same,valid,blocked,later,text,readiness,n,available};
}
export function matchLetter(a,b,again=false){
  const pair=`marriage between ${a==='ruler'?'me':'my '+a} and ${b==='ruler'?'you':'your '+b}`;
  return again?`May we return to the ${pair}? What terms would your House consider?`:
    `Would you consider a ${pair}? Let us hear both families before we settle any terms.`;
}
function familyRecord(s,actor,id,m){
  const i=m.terms,last=m.turn+i.duration,remaining=i.shipmentTurns-m.shipmentsPaid;
  const calls=s.pledges.filter(p=>p.status==='pending'&&p.marriageId===m.id&&p.debtor===actor);
  const statuses={active:'United',strained:'Strained',broken:'Broken'};
  const allies=calls.map(p=>s.treaties.find(t=>t.expires>s.turn&&t.parties.includes(actor)&&t.parties.includes(p.intent.targetId)));
  return heading('Family record')+`<div class="bond-pair">${m.members.map(x=>`<div>${adultPortrait(s,x.house,x.role)}<b>${roleNames[x.role]}</b>${house(s,x.house)}</div>`).join(icon('rings'))}</div>
    <h4>${statuses[m.status]} · Married on turn ${m.turn}</h4><p>Kinship remains on record after the settlement expires.</p>
    <div class="settlement-facts"><p>${i.giveAmount} ${i.giveResource} paid when the Houses married.</p>
    <p>${m.status==='broken'?'The family bond was broken.':last>s.turn?`Peace${i.trade?' and trade':''} through turn ${last-1}.`:'The peace term has expired.'}</p>
    ${i.defense&&m.status!=='broken'?`<p>${last>=s.turn?'Mutual defense through turn '+last+'. Answer calls within three turns.':'The defense obligation has ended.'}</p>`:''}
    ${i.shipmentTurns?`<p>${m.status==='broken'?'Shipments halted.':remaining>0?`${house(s,m.parties[0])} owes ${i.shipmentAmount} ${i.shipmentResource} each turn. Next due on turn ${Math.max(s.turn,m.lastPaid+1)} · ${remaining} left.`:'Shipment schedule ended.'}</p>`:''}</div>
    ${m.status==='strained'?`<div class="court-advice">${m.missed?'A shipment or other obligation was missed. ':''}Rebuild trust by making good on your promises.<button data-audience="relief">Offer relief</button></div>`:''}
    ${calls.map((p,n)=>`<p>Answer the call against ${house(s,p.intent.targetId)} by turn ${p.deadline}. ${allies[n]?'This conflicts with your '+esc(allies[n].type)+' agreement.':''}</p>`).join('')}
    <button class="paper-action" data-audience="records">Review obligations</button>`;
}
export function familyPage(s,actor,id,selection,preview=false){
  const bond=marriageBetween(s,actor,id);
  if(bond)return familyRecord(s,actor,id,bond);
  const {a,b,same,valid,blocked,later,text,readiness,n,available}=matchFor(s,actor,id,selection);
  const invitation=openMarriageInvitation(s,actor,id);
  const row=(h,key,roles,chosen)=>`<fieldset class="kin-row"><legend>${house(s,h)}</legend>
    ${FAMILY_ROLES.map(role=>{
      const free=roles.includes(role),name=roleNames[role];
      return `<button type="button" data-member="${key}" data-role="${role}" aria-pressed="${role===chosen}" ${free?'':'disabled'}>
        ${adultPortrait(s,h,role)}<span>${name}${free?'':'<small>Already bound</small>'}</span></button>`;
    }).join('')}</fieldset>`;
  const ending=same&&s.turn-n.lastDiscussed>=9?`<p class="renew-by">Talk again by turn ${n.lastDiscussed+12} to keep this match open.</p>`:'';
  const button=valid?'Review settlement':later?'Return next turn':same?'Continue talks':'Raise the match';
  return heading('A royal marriage')+`${invitation&&!preview?`<div class="invitation"><div>${icon('letter')}<span><b>${esc(kingdom(s,id).ruler)} invites talks</b><br>Reply by turn ${invitation.expires}.</span></div><button type="button" data-audience="decline-invitation" data-turn="${invitation.turn}" aria-label="Decline invitation">Decline</button></div>`:'<p class="family-caption">Choose one adult from each House.</p>'}
    ${row(actor,'actorMember',available.speaker,a)}${row(id,'rulerMember',available.ruler,b)}
    <div class="court-advice">${icon(valid?'rings':later?'time':'scroll')}<div>${esc(text)}${ending}</div></div>
    ${preview&&!valid&&!blocked&&!later?`<blockquote class="match-intro">“${esc(matchLetter(a,b,same))}”</blockquote>
      <div class="match-buttons"><button type="button" data-audience="family">Cancel</button><button type="button" data-audience="send-match" class="paper-action" data-pair="${a}-${b}">Send introduction</button></div>`:
    `<button type="button" data-audience="${valid?'settlement':'intro'}" class="paper-action" ${blocked||later&&!valid?'disabled':''}>${button}</button>`}
    <details class="match-conditions"><summary>What does the court require?</summary>
      <ul>${(readiness.requirements||[]).map((r,k)=>`<li class="${r.met&&(![2,3].includes(k)||same)?'met':''}">${esc(r.label)}</li>`).join('')}</ul>
      <p>Both Houses must agree to the exact settlement. Letters alone cannot seal a marriage.</p>
    </details>`;
}
export function defaultSettlement(a,b){
  return {type:'MARRIAGE',actorMember:a,rulerMember:b,giveResource:'gold',giveAmount:20,
    receiveAmount:0,receiveResource:'food',targetId:'',shipmentAmount:0,shipmentResource:'food',
    shipmentTurns:0,defense:false,trade:false,duration:12};
}
export function settlementPage(s,actor,id,i){
  const resource=key=>`<select name="${key}" aria-label="${key==='giveResource'?'Upfront':'Shipment'} resource">${goods.map(r=>`<option ${i[key]===r?'selected':''} value="${r}">${r}</option>`).join('')}</select>`;
  const number=(key,label,min,max)=>`<label>${label}<input type="number" inputmode="numeric" step="1" name="${key}" required min="${min}" max="${max}" value="${i[key]}"></label>`;
  return heading('Marriage settlement','family')+`<p class="family-caption">${house(s,actor)} · ${roleNames[i.actorMember]} &amp; ${house(s,id)} · ${roleNames[i.rulerMember]}</p>
    <form id="settlement-form">
      <div>${number('giveAmount','Pay now',0,1000)}${resource('giveResource')}${number('duration','Peace in turns',10,20)}</div>
      <div>${number('shipmentAmount','Each turn',0,100)}${resource('shipmentResource')}${number('shipmentTurns','Deliveries',0,20)}</div>
      <div class="settlement-toggles"><label><input type="checkbox" name="defense" ${i.defense?'checked':''}>Mutual defense</label>
        <label><input type="checkbox" name="trade" ${i.trade?'checked':''}>Trade pact</label></div>
      <output id="settlement-summary" aria-live="polite"></output>
      <button type="submit" class="paper-action">Send binding offer</button>
    </form>`;
}
export function settlementSummary(s,actor,i){
  const wallet=kingdom(s,actor).resources,immediate=wallet[i.giveResource],cost=i.shipmentAmount*i.shipmentTurns;
  const total=i.giveResource===i.shipmentResource?`${i.giveAmount+cost} ${i.giveResource}`:
    `${i.giveAmount} ${i.giveResource}${cost?' and '+cost+' '+i.shipmentResource:''}`;
  const issue=i.giveAmount>immediate?'You cannot afford the initial payment.':!!i.shipmentAmount!==!!i.shipmentTurns?
    'Choose both an amount and a delivery count, or set both to zero.':i.shipmentTurns>i.duration?'All deliveries must fit inside the peace term.':'';
  const next=wallet[i.shipmentResource]-(i.giveResource===i.shipmentResource?i.giveAmount:0);
  return {issue,html:`<b>Total of ${total}</b> · ${immediate} ${i.giveResource} on hand.
    ${cost?`<p>First shipment on turn ${s.turn+1} if accepted now. ${next<i.shipmentAmount?'Current stores fall short of the next payment.':''}</p>`:''}
    <p>${i.duration} turns of peace. ${i.defense?'Answer attacks within three turns.':'No defense pact.'} ${i.trade?'Trade included.':'No trade pact.'}</p>
    <p class="settlement-note">${issue||'Acceptance binds both Houses immediately.'}</p>`};
}
export function settlementChanges(before,after){
  if(before?.type!=='MARRIAGE'||after?.type!=='MARRIAGE')return [];
  const result=[],payment=i=>i.giveAmount+' '+i.giveResource,shipment=i=>i.shipmentAmount?i.shipmentAmount+' '+i.shipmentResource+' × '+i.shipmentTurns:'None';
  if(payment(before)!==payment(after))result.push('Upfront · '+payment(before)+' → '+payment(after));
  if(shipment(before)!==shipment(after))result.push('Shipments · '+shipment(before)+' → '+shipment(after));
  if(before.duration!==after.duration)result.push(`Peace · ${before.duration} → ${after.duration} turns`);
  if(before.defense!==after.defense)result.push(after.defense?'Adds mutual defense':'Removes mutual defense');
  if(before.trade!==after.trade)result.push(after.trade?'Adds a trade pact':'Removes the trade pact');
  return result;
}
