import { alive, atWar, kingdom } from './core.mjs';
import { storyHistory, storyById } from './stories.mjs';
import { convictionView } from './convictions.mjs';
import { isHumanHouse } from './house-control.mjs';
import { repairOptions } from './reparations.mjs';
import { dispatchTitle } from './conversation-context.mjs';
import { portrait } from './court-portraits.mjs';
import { castProfile } from './cast.mjs';

const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const label=(s,id)=>s.controllers?.[id]?.kind==='human'?s.controllers[id].name:kingdom(s,id).ruler;
const turnOf=m=>Number.isInteger(m.turn)?'Turn '+m.turn:'Earlier';
const ask=(id,event)=>`<button type="button" data-court-ask="${esc(event.id)}" data-court-id="${esc(id)}">Ask about this</button>`;
const review=(p,o)=>`<button type="button" data-review-debt="${esc(p)}" data-payment="${o.choice}">${esc(o.label)}</button>`;

function appeal(s,actor,id,e){
  if(!alive(s,id)||isHumanHouse(s,id))return '';
  const topic=atWar(s,actor,id)?'a lasting peace':'an alliance';
  if(e.pledgeId&&s.pledges.some(p=>p.id===e.pledgeId&&p.debtor===actor&&p.status==='fulfilled'&&!p.operationId))
    return 'I kept my word to you. Would you now consider '+topic+'?';
  if(['gift','relief'].includes(e.kind)&&e.parties[0]===actor&&
    kingdom(s,id).relations[actor].gifts?.some(g=>g.turn===e.turn&&g.amount>=10&&s.turn-g.turn<12))
    return 'Remember the aid I sent you on turn '+e.turn+'. Can we build on it with '+topic+'?';
  return '';
}
function storyRow(s,actor,id,e){
  const argument=appeal(s,actor,id,e);
  const options=e.pledgeId?repairOptions(s,actor,e.pledgeId):[];
  return `<article class="oath-row"><small>${turnOf(e)} · ${esc(e.repairStatus||e.status||e.kind.replaceAll('-',' '))}</small>
    <p>${esc(e.text)}</p><div class="court-actions">${alive(s,id)?ask(id,e):''}${argument?`<button type="button" data-court-ask="${esc(e.id)}" data-court-id="${esc(id)}" data-appeal>Make a case</button>`:''}${options.map(o=>review(e.pledgeId,o)).join('')}</div></article>`;
}

export function chronicle(s,actor) {
  const pairs=s.kingdoms.filter(k=>k.id!==actor).map(k=>({k,events:storyHistory(s,actor,k.id)}))
    .filter(pair=>pair.events.length).sort((a,b)=>b.events[0].turn-a.events[0].turn);
  if(!pairs.length)return '';
  return '<section class="court-chronicle"><h3>Shared history</h3>'+pairs.map(({k,events})=>
    `<details><summary>${portrait(s,k.id)}${esc(label(s,k.id))} · ${esc(k.name)}</summary>${events.map(e=>storyRow(s,actor,k.id,e)).join('')}</details>`).join('')+'</section><h3>Realm events</h3>';
}

function dispatchRecord(s,actor,id,m,heard){
  const linked=m.storyId&&storyById(s,actor,id,m.storyId);
  const title=dispatchTitle(m.kind||m.dispatch.reason);
  const detail=linked?.text||m.fact||m.dispatch.text||m.text;
  const info=linked&&m.tile?detail+' · Hex '+m.tile:detail;
  if(['pact-warning','pact-appeal'].includes(m.kind)){
    const newest=s.conversations?.[id]?.filter(row=>row.kind?.startsWith('pact-')).at(-1);
    const folded=newest&&newest.turn>m.turn;
    return `<details class="pact-dispatch ${m.kind==='pact-warning'?'pact-alarm':''}" ${folded||heard?'':'open'}>
      <summary><b>${esc(title)}</b><small>Turn ${esc(m.turn)}</small></summary>
      <div><i aria-hidden="true"></i><p>${esc(info)}</p></div></details>`;
  }
  // A report remains visible when the service is offline. Never present it
  // as a quotation or append it to the model's delivered dialogue window.
  return `<details class="court-notice" ${heard?'':'open'}><summary><span class="dispatch-divider">NEW DISPATCH · TURN ${esc(m.turn)} · ${esc(title)}</span> <span>${heard?'Why now?':'Court report'}</span></summary>
    <p>${esc(info)}</p>${linked?ask(id,linked):''}</details>`;
}

function storyLink(actor,e){
  const own=e.parties?.[0]===actor;
  let caption=e.kind.replaceAll('-',' ');
  if(e.kind==='pledge'){
    caption=e.status==='fulfilled'?(own?'Kept your word':'Oath fulfilled'):
      e.status==='broken'?'Broken oath':e.status==='released'?'Released oath':'Promise';
  }else if(['gift','relief','war-aid'].includes(e.kind))caption=own?'Aid sent':'Aid received';
  else caption=caption.charAt(0).toUpperCase()+caption.slice(1);
  return '<button type="button" class="story-ref" data-court-history="'+esc(e.id)+'">'+turnOf(e)+' · '+esc(caption)+'</button>';
}

function letter(s,actor,k,m) {
  const human=isHumanHouse(s,k.id), heard=m.source==='gemini'||m.voiced===true||human;
  const fact=m.dispatch?dispatchRecord(s,actor,k.id,m,heard):'';
  if(m.role==='ruler'&&!heard)return fact;
  if(m.kind==='relationship')return '<div class="ledger-note relationship-notice">'+esc(m.text)+'</div>';
  if(m.formalProposalId&&m.role==='player'){
    const offer=s.cooperation?.formalProposals?.find(p=>p.id===m.formalProposalId&&p.proposer===actor&&p.requestedHouses.includes(k.id));
    if(offer&&offer.status!=='dismissed')return `<div class="ledger-note sent-terms">${turnOf(m)} · ${offer.intent?.type==='MARRIAGE'?'Marriage settlement':'Terms'} sent to ${esc(k.name)}</div>`;
  }
  const who=m.role==='player'?'You · '+kingdom(s,actor).name:m.role==='council'?'Council ruling':label(s,k.id);
  const linked=m.storyId&&!m.dispatch&&storyById(s,actor,k.id,m.storyId);
  return fact+`<div class="message ${esc(m.role)} ${m.kind==='relationship'?'relationship-notice':''}"><small>${esc(who.toUpperCase())}</small><span class="message-turn">${turnOf(m)}</span><br>${esc(m.text)}${linked?storyLink(actor,linked):""}</div>`;
}

function correspondence(s,actor,k,messages){
  // Collapse consecutive updates only in the view. The underlying log and
  // intervening player, dispatch and proposal entries keep their original order.
  const rendered=[];
  for(let i=0;i<messages.length;){
    const start=i,m=messages[i++];
    if(m.kind!=='relationship'){rendered.push(letter(s,actor,k,m));continue;}
    while(messages[i]?.kind==='relationship')i++;
    if(i===start+1){rendered.push(letter(s,actor,k,m));continue;}
    const updates=messages.slice(start,i),last=updates.at(-1);
    const turns=m.turn===last.turn?turnOf(m):'Turns '+m.turn+'–'+last.turn;
    rendered.push(`<details class="relationship-digest"><summary>${esc(turns)} · ${updates.length} changes in standing</summary>${updates.map(u=>'<div class="ledger-note relationship-notice">'+turnOf(u)+' · '+esc(u.text)+'</div>').join('')}</details>`);
  }
  return rendered.join('');
}

function opening(s,actor,k,profile){
  const war=atWar(s,actor,k.id);
  const ideas=war?['What would it take to make peace?','How can we end this war?']:
    ['Would you consider an alliance?','What goods does your House need?','What worries you most about our borders?'];
  const icons=war?['clasp','letter']:['clasp','scales','spy'];
  const agreement=s.treaties.find(t=>t.expires>s.turn&&t.type==='alliance'&&t.parties.includes(actor)&&t.parties.includes(k.id));
  if(agreement)ideas[0]='How should we defend our alliance?';
  return `<div class="audience"><p>“${esc(profile.principle)}”</p><h3>${war?'Seek a truce':'Open the conversation'}</h3>
    <div class="court-actions">${ideas.map((idea,index)=>`<button type="button" data-court-draft="${esc(idea)}"><i aria-hidden="true" class="court-icon ${icons[index]}"></i><span>${esc(idea)}</span><b aria-hidden="true">›</b></button>`).join('')}</div></div>`;
}
function positionCard(item) {
  return `<details class="stance-card" data-tone="${item.weight>0?'for':item.weight<0?'against':'unsure'}">
    <summary><strong>${esc(item.title)}</strong><span>${item.leaning}</span></summary>
    <p>${esc(item.reason)} ${esc(item.next)}</p><small>Influence fades through turn ${item.through}</small></details>`;
}

export function installCourts({getView,getActor,getRuler,openRuler,settle,toast}){
  const el=id=>document.getElementById(id), input=el('chat-message');
  const shelf=document.createElement('div');shelf.id='court-shelf';
  el('chat-form').before(shelf);
  const dialog=document.createElement('dialog');dialog.id='court-record';dialog.className='small-dialog';
  dialog.setAttribute('aria-labelledby','record-title');
  dialog.innerHTML='<header class="dialog-header"><h2 id="record-title"></h2><button type="button" class="close" aria-label="Close record">×</button></header><section class="dialog-body"></section>';
  document.body.append(dialog);dialog.querySelector('button').onclick=()=>dialog.close();
  const drafts=new Map();
  let owner=null, pin=null, pending=null;
  const viewport=el('messages').parentElement;
  let bottom=true;
  viewport.addEventListener('scroll',()=>{bottom=viewport.scrollHeight-viewport.clientHeight-viewport.scrollTop<48;},{passive:true});
  new ResizeObserver(()=>{if(bottom&&el('diplomacy').open)viewport.scrollTop=viewport.scrollHeight;}).observe(viewport);
  function present(title,content){
    el('record-title').textContent=title;
    const body=dialog.querySelector('section');body.innerHTML=content;body.scrollTop=0;
    if(!dialog.open)dialog.showModal();
  }
  function setDraft(value){
    input.value=value;input.dispatchEvent(new Event('input',{bubbles:true}));
  }
  function switchTo(id){
    if(owner===id)return;
    if(owner)drafts.set(owner,{text:input.value,pin});
    owner=id;pin=drafts.get(id)?.pin||null;setDraft(drafts.get(id)?.text||'');
  }
  function reset(){drafts.clear();owner=null;pin=null;setDraft('');if(dialog.open)dialog.close();}
  function draw(s,actor,k){
    const human=isHumanHouse(s,k.id),profile=castProfile(k.id,s.cast?.byHouse?.[k.id]);
    const messages=s.conversations[k.id]||[],positions=human?[]:convictionView(s,k.id,actor);
    const history=storyHistory(s,actor,k.id);
    const debt=history.find(e=>e.pledgeId&&repairOptions(s,actor,e.pledgeId).length);
    const linked=pin&&storyById(s,actor,k.id,pin);
    if(!linked)pin=null;
    const log=correspondence(s,actor,k,messages);
    el('messages').innerHTML=(log||(!human?opening(s,actor,k,profile):''))+
      (debt?`<div class="debt-callout"><span>Unsettled oath · ${turnOf(debt)}</span><button type="button" data-court-history>Review terms</button></div>`:'');
    shelf.innerHTML=`<div class="court-tools">${positions.length?positionCard(positions[0]):''}
      <button type="button" data-court-history>Shared history${history.length?' · '+history.length:''}</button></div>`+
      (linked?`<div class="pinned-oath"><span>Regarding ${turnOf(linked)} · ${esc(linked.text)}</span><button type="button" data-unpin aria-label="Remove linked event">×</button></div>`:'');
  }
  function draft(text){
    if(!input.value.trim())setDraft(text);
    else if(input.value!==text)toast('Your draft was kept. Edit it before sending.');
    input.focus();
  }
  document.addEventListener('click',event=>{
    const button=event.target.closest('button');
    if(!button||!button.matches('[data-court-history],[data-court-draft],[data-court-ask],[data-unpin],[data-review-debt],[data-confirm-debt]'))return;
    const d=button.dataset,actor=getActor(),s=getView(),id=d.courtId||getRuler(),k=kingdom(s,id);
    if(d.courtDraft){draft(d.courtDraft);return;}
    if('unpin' in d){pin=null;draw(s,actor,k);return;}
    if('courtHistory' in d){
      if(d.courtHistory){
        const record=storyById(s,actor,id,d.courtHistory);
        if(!record)return toast('This event is no longer in your shared history.');
        present('Shared history · '+label(s,id),storyRow(s,actor,id,record));
        return;
      }
      const rows=storyHistory(s,actor,id).sort((a,b)=>Number(!!b.open)-Number(!!a.open));
      const positions=convictionView(s,id,actor);
      present(label(s,id),positions.map(positionCard).join('')+'<h3>Shared history</h3>'+
        (rows.map(row=>storyRow(s,actor,id,row)).join('')||'<p>Agreements, relief and broken promises will appear here.</p>'));return;
    }
    if(d.courtAsk){
      const e=storyById(s,actor,id,d.courtAsk);
      if(!e||!alive(s,id))return toast('That record is no longer available.');
      dialog.close();el('chronicle-dialog').close();
      if(!el('diplomacy').open||getRuler()!==id)openRuler(id);
      pin=e.id;draw(s,actor,k);
      draft('appeal' in d?appeal(s,actor,id,e):e.open?'How do you propose we resolve this outstanding oath?':'How does what happened on turn '+e.turn+' affect your decision now?');return;
    }
    if(d.reviewDebt){
      const o=repairOptions(s,actor,d.reviewDebt).find(o=>o.choice===d.payment);
      if(!o)return toast('Those terms are no longer available.');
      const p=s.pledges.find(p=>p.id===d.reviewDebt);
      pending={actor,id:p.id,choice:o.choice,turn:s.turn,label:o.label};
      present('Review settlement',`<h3>${esc(kingdom(s,p.debtor).name)}</h3><p>${esc(o.label)}.</p><p>The original breach stays on record. ${o.choice==='forgive'?'The debt will be released permanently.':o.choice==='split'?'The balance becomes a new obligation.':'This settles the debt in full.'}</p><button type="button" class="primary" data-confirm-debt>Confirm ${o.choice==='forgive'?'forgiveness':'settlement'}</button>`);return;
    }
    if(pending&&'confirmDebt' in d){
      const p=pending;pending=null;dialog.close();
      if(p.actor!==actor||p.turn!==s.turn||!repairOptions(s,actor,p.id).some(o=>o.choice===p.choice&&o.label===p.label))return toast('Terms changed. Review the latest offer.');
      settle(p.id,p.choice);
    }
  });
  return {draw,switchTo,reset,storyId:()=>pin,clear:id=>{if(owner===id){pin=null;setDraft('');}drafts.delete(id);}};
}
