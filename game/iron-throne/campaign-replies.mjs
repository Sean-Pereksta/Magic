// Narrow cards for the War Room and the trade ledger. These controls submit
// the existing operation, cooperation and trade commands with their original IDs.
import {portrait} from './court-portraits.mjs';
import {OPERATION_ROLES} from './cooperation-state.mjs';
import {OBJECTIVE_TYPES} from './strategic-locations.mjs';
import {tradeItems} from './trade-package.mjs';

const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const house=(s,id)=>esc(s.kingdoms.find(k=>k.id===id)?.name||id);
const party=(s,id)=>house(s,id).replace(/^House /,'');
const negotiationName={trade:'Trade pact',alliance:'Alliance',embargo:'Embargo'};
const responsible=p=>p.status==='counter'?p.from:p.to;

export function warQuestions(s,viewer){
  const rows=[];
  for(const p of s.cooperation?.proposals||[]){
    if(!['pending','counter'].includes(p.status)||s.turn>p.expires||responsible(p)!==viewer)continue;
    const face=viewer===p.from?p.to:p.from;
    rows.push({face,id:p.id,until:p.expires,label:negotiationName[p.kind]+(p.status==='counter'?' counteroffer':' offer'),detail:p.duration+' turns'});
  }
  for(const o of s.cooperation?.operations||[]){
    if(o.status!=='Preparing'||s.turn>o.attackEnd)continue;
    for(const p of o.participants){
      const counter=p.status==='counter'&&o.owner===viewer;
      if(!counter&&!(p.status==='invited'&&p.house===viewer))continue;
      rows.push({face:counter?p.house:o.owner,id:o.id+'-'+p.house,until:o.attackEnd,
        label:counter?'Troop counteroffer':'Operation invitation',detail:counter?p.requiredTroops+' → '+p.counterTroops+' troops':o.name});
    }
  }
  return rows.sort((a,b)=>a.until-b.until||a.id.localeCompare(b.id));
}

function heading(s,person,title,deadline,awaiting){
  return `<header>${portrait(s,person)}<div><small>${house(s,person)}</small><h3>${esc(title)}</h3></div>
    <i aria-hidden="true" class="court-icon letter"></i></header>
    <div class="dispatch-deadline">${awaiting?'Awaiting a reply':deadline===s.turn?'Reply this turn':'Reply by turn '+deadline}</div>`;
}
function tally(label,old,amount,unit){
  return `<div class="dispatch-tally${old?' changed':''}"><span>${esc(label)}</span><b>${old?`<del>${old}</del> → `:''}${amount} ${unit}</b></div>`;
}
function replies(id,attr,member,counter){
  const choice=(name,text)=>`<button type="button" data-${attr}="${esc(id)}" data-decision="${name}" ${member?`data-member="${esc(member)}"`:''}>${text}</button>`;
  return `<div class="dispatch-choices">${choice('accept','Accept')}${counter?choice('counter',counter):''}${choice('decline','Decline')}</div>`;
}

export function strategicOffer(s,p,viewer){
  const counter=p.status==='counter',other=p.from===viewer?p.to:p.from,active=viewer===responsible(p)&&p.expires>=s.turn;
  const title=negotiationName[p.kind];
  const result=p.kind==='embargo'?`Trade with ${house(s,p.target)} ends for both signers.`:
    p.kind==='alliance'?'The alliance grants both armies passage.':'The pact opens trade routes between the two realms.';
  return `<article class="royal-dispatch" data-war-reply="${esc(p.id)}">
    ${heading(s,other,counter?'Counteroffer':title, p.expires,!active)}
    ${tally(title,counter?12:null,p.duration,'turns')}
    <p>${result}</p>
    ${counter?`<p class="dispatch-note">${p.from===viewer?party(s,other)+' proposes':'You proposed'} a six-turn agreement.</p>`:''}
    ${p.reason?`<details><summary>Original proposal</summary><p>${esc(p.reason)}</p></details>`:''}
    ${active?replies(p.id,'cooperation-answer','',counter?null:'Offer 6 turns'):''}
  </article>`;
}

export function operationOffer(s,o,p,viewer,place){
  if(o.status!=='Preparing'||s.turn>o.attackEnd)return '';
  const counter=p.status==='counter',invited=p.status==='invited'&&p.house===viewer;
  if(!invited&&(!counter||![p.house,o.owner].includes(viewer)))return '';
  const awaiting=counter&&p.house===viewer,other=viewer===o.owner?p.house:o.owner;
  const short=p.requiredTroops>=2&&p.role!=='supply'?Math.floor(p.requiredTroops/2):0;
  const terms=[p.requiredSiege?`${p.requiredSiege} new siege engine${p.requiredSiege===1?'':'s'}`:'',p.food?`${p.food} food`:''].filter(Boolean);
  return `<article class="royal-dispatch" data-war-reply="${esc(o.id+'-'+p.house)}">
    ${heading(s,other,counter?'Counteroffer':'War invitation',o.attackEnd,awaiting)}
    <h4>${esc(o.name)}</h4>
    <p>${esc(OBJECTIVE_TYPES[o.objectiveType||'attack'])} · ${place(s,o.targetTile)} · T${o.attackStart}–${o.attackEnd}</p>
    ${tally(OPERATION_ROLES[p.role],counter?p.requiredTroops:null,counter?p.counterTroops:p.requiredTroops,'troops')}
    <p>Rally at ${place(s,p.rally)}${terms.length?' · '+terms.join(' · '):''}</p>
    <p class="dispatch-note">${counter?'Only the troop commitment changes.':'Acceptance binds your House to this role.'}</p>
    ${awaiting?'':replies(o.id,'operation-answer',counter?p.house:'',!counter&&short?'Offer '+short+' instead':null)}
  </article>`;
}

export function merchantOffer(s,o,route,trust){
  const i=o.intent;
  const goods=side=>tradeItems(i,side).map(({resource,amount})=>`<span><i class="trade-resource resource-${esc(resource)}" aria-hidden="true"></i>${amount} ${esc(resource)}</span>`).join('');
  return `<article class="trade-dispatch royal-dispatch">
    ${heading(s,o.from,'Trade dispatch',o.expires,false)}
    <div class="merchant-goods"><div><b>You send</b>${goods('give')}</div><div><b>You receive</b>${goods('receive')}</div></div>
    <p class="dispatch-note">${i.type==='RECURRING'?`Each turn for ${i.duration} turns`:'One exchange'} · ${esc(route.status)} · Trust ${trust}</p>
    <details><summary>From ${party(s,o.from)}</summary><p>${esc(o.reason)}</p><button data-talk="${esc(o.from)}">Open negotiation</button></details>
    <div class="dispatch-choices"><button data-trade-review="${o.id}">Review terms</button><button data-trade-counter="${o.id}">Counter</button><button data-trade-decline="${o.id}">Decline</button></div>
  </article>`;
}
