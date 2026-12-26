import { recoveredThreads, COURIER_RISK, QUOTE_RISK } from './intercepts.mjs';
import { portrait } from './court-portraits.mjs';
import { localHouseId } from './house-control.mjs';

const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const house=(s,id)=>s.kingdoms.find(h=>h.id===id);
const seal=name=>`<i aria-hidden="true" class="court-icon ${name}"></i>`;
const known=(s,id)=>id&&s.tiles[id]&&s.tiles[id].fog!=='unknown'&&!s.tiles[id].inferredOwner;
const agentFor=(s,m)=>s.intelligence.agents.find(a=>a.owner===m.owner&&a.assignedHouse===m.host&&a.status==='Embedded'&&a.mission==='diplomacy');
function titleFor(s,m){
  return m.role==='ruler'?house(s,m.from).ruler:(m.role==='marshal'?'Marshal':'Chancellor')+' of '+house(s,m.from).name.replace('House ','');
}
function paper(s,m){
  return `<article class="ink-letter">${m.role==='ruler'?portrait(s,m.from):seal(m.role==='marshal'?'blades':'scroll')}
    <div><strong>${esc(titleFor(s,m))}</strong><small>Written T${m.turn} · ${m.agent?'Intercepted':'Disclosed'} T${m.seen}</small>
    <blockquote>“${esc(m.text)}”</blockquote></div></article>`;
}
function button(s,g){
  const {id,last:m,messages,stale}=g;
  return `<button class="docket" data-read-post="${esc(id)}">${m.casual?seal('letter'):portrait(s,m.host)}<span>
    <b>${esc(house(s,m.host).name)}</b>
    <small>${messages.length} ${messages.length===1?'letter':'letters'} · T${m.turn}${stale?' · Older report':''}</small>
    ${m.casual?'':esc(g.assessment)}</span><i aria-hidden="true">›</i></button>`;
}

export function postIndex(s){
  const groups=recoveredThreads(s,localHouseId(s));
  if(!groups.length)return '';
  const news=groups.filter(g=>g.last.casual),matters=groups.filter(g=>!g.last.casual);
  return `<section class="post-index">${matters.length?`<h2>Intercepted letters</h2>${matters.map(g=>button(s,g)).join('')}`:''}
    ${news.length?`<details><summary>Court gossip · ${news.length}</summary>${news.map(g=>button(s,g)).join('')}</details>`:''}</section>`;
}

export function installPost(doc,{getState,track,act,send,canAct}){
  const dialog=doc.createElement('dialog');
  dialog.id='letters';dialog.setAttribute('aria-labelledby','letters-title');doc.body.append(dialog);
  let active=null,owner=null;
  const current=s=>localHouseId(s)===owner&&recoveredThreads(s,owner).find(g=>g.id===active);
  function read(id){
    const s=getState();owner=localHouseId(s);active=id;
    const g=current(s);if(!g)return;
    const {messages,last:m,seen,stale,missing}=g,agent=agentFor(s,m);
    const place=known(s,m.place)?s.tiles[m.place]:null;
    const folio=messages.length>2?`<details class="earlier"><summary>Earlier letters · ${messages.length-2}</summary>
      ${messages.slice(0,-2).map(x=>paper(s,x)).join('')}</details>`:'';
    const tracking=agent?.followThread===id;
    const canTrack=!!agent&&s.turn-seen<=12&&canAct();
    dialog.innerHTML=`<div class="letter-paper">
      <button type="button" data-finish-post aria-label="Close letters">×</button>
      <header>${seal('seal')}<h2 id="letters-title">${m.casual?'Court gossip':m.agent?'Intercepted letters':'A court disclosure'}</h2>
      <p>${esc(house(s,m.host).name.replace('House ',''))} · Turn ${seen}</p></header>
      ${folio}${messages.slice(-2).map(x=>paper(s,x)).join('')}
      ${missing?'<p class="incomplete">Part of this exchange is missing.</p>':''}
      <p class="assessment">${seal('spy')}<span>${esc(g.assessment)}${stale?`<small>Last written on turn ${m.turn}. Events may have changed.</small>`:''}</span></p>
      <div class="discovery-actions">
        ${!m.casual?`${canTrack?`<button type="button" class="paper-gold" data-trace>${tracking?'Stop following':'Follow the courier'}</button>`:
         '<p class="incomplete">A recent lead and an embedded diplomacy spy are needed to follow a courier.</p>'}
        <button type="button" data-challenge>Confront ${esc(house(s,m.host).ruler.replace(/^(Queen|King|Lord|Lady|Prince|Princess) /,''))}</button>`:''}
        <button type="button" data-quiet>${m.casual?'Return to the map':'Act quietly'}${place?.name?' · '+esc(place.name):''}</button>
      </div></div>`;
    if(!dialog.open)dialog.showModal();
    dialog.scrollTop=0;
  }
  doc.addEventListener('click',e=>{
    const b=e.target.closest('[data-read-post]');
    if(b)read(b.dataset.readPost);
  });
  dialog.addEventListener('click',e=>{
    const btn=e.target.closest('button');if(!btn)return;
    const s=getState(),g=current(s);
    if(!g||btn.hasAttribute('data-finish-post'))return dialog.close();
    const m=g.last,a=agentFor(s,m),box=dialog.querySelector('.discovery-actions'),d=btn.dataset;
    if('quiet' in d){dialog.close();act(known(s,m.place)?m.place:null);return;}
    if('back' in d)return read(g.id);
    if('trace' in d&&a){
      const following=a.followThread===g.id;
      box.innerHTML=`<p class="report-risk">${following?'Return to normal diplomatic investigations?':
        `${esc(a.name)} will prioritize this exchange on the next eligible investigation, no earlier than turn ${Math.max(s.turn,a.lastReportTurn+3)}. Detection risk rises by ${COURIER_RISK*100} percentage points for that attempt. The courier may escape.${a.followThread?' This replaces the current lead.':''}`}</p>
        <button class="paper-gold" data-confirm-trace>${following?'Stop following':'Confirm pursuit'}</button><button data-back>Back</button>`;
    }else if('confirmTrace' in d&&a){
      if(track(a.id,g.id))dialog.close();
      return;
    }else if('challenge' in d){
      box.innerHTML=`<h3>Write to ${esc(house(s,m.host).ruler)}</h3>
      <div class="evidence-choice"><button type="button" data-draft="vague">Ask discreetly</button><button type="button" data-draft="quote">Quote the letter</button></div>
      <label for="evidence-draft">Your letter</label>
      <textarea id="evidence-draft" maxlength="600" rows="4"></textarea>
      <p class="report-risk" role="status"></p>
      <button type="button" class="paper-gold" data-send-evidence ${!canAct()?'disabled':''}>Send envoy</button>
      <button type="button" data-back>Back</button>`;
      const compose=box.querySelector('textarea'),risk=box.querySelector('.report-risk');
      compose.oninput=()=>{
        const quote=compose.value.includes(m.text);
        risk.textContent=quote&&m.agent&&m.cited===undefined&&a?.id===m.agent?
          `An exact quote may expose ${a.name}. Detection risk rises by ${QUOTE_RISK*100} percentage points on the next investigation.`:
          quote?'This reveals the recovered wording to the court.':'Your other draft stays private.';
        box.querySelector('[data-send-evidence]').disabled=!canAct()||!compose.value.trim();
      };
      box.querySelector('[data-draft=vague]').click();return;
    }else if(d.draft){
      const text=box.querySelector('textarea');
      text.value=d.draft==='quote'?`I have read these words from turn ${m.turn}. “${m.text}” What was agreed?`:
        'I hear that couriers have been busy at your court. Is there anything our Houses should discuss?';
      text.oninput();text.focus({preventScroll:true});
    }else if('sendEvidence' in d){
      const text=box.querySelector('textarea').value.trim();
      if(!text||!canAct())return;
      dialog.close();send(m.host,text);return;
    }
    dialog.scrollTop=dialog.scrollHeight;
  });
  return {read,close:()=>dialog.close()};
}
