import { courtBrief } from './court-brief.mjs';
import { esc, icon, familyPage, matchFor, matchLetter, defaultSettlement, settlementPage, settlementSummary } from './family-audience.mjs';

const treatyType={'non-aggression':'NON_AGGRESSION',trade:'TRADE',alliance:'ALLIANCE',access:'ACCESS',peace:'PEACE',vassalage:'VASSALAGE'};
function relationshipPage(s,actor,id,descriptions){
  const treaties=s.treaties.filter(t=>t.expires>s.turn&&t.parties.includes(actor)&&t.parties.includes(id));
  const pledges=s.pledges.filter(p=>p.status==='pending'&&[p.debtor,p.creditor].includes(actor)&&[p.debtor,p.creditor].includes(id));
  return `<header><button type="button" data-audience="chat">‹ Back</button><h3>Relations &amp; promises</h3></header>
    <div class="treaty-facts">${treaties.map(t=>`<p>${icon('clasp')}${esc(t.type)} · ${t.expires-s.turn} turns left</p>`).join('')}
    ${pledges.map(p=>`<p>${icon('scroll')}${p.debtor===actor?'Your promise':'Their promise'} · ${esc(p.intent.type.toLowerCase().replaceAll('_',' '))} · Due turn ${p.deadline}</p>`).join('')}
    ${!pledges.length&&!treaties.length?'<p>No current treaties or promises between these Houses.</p>':''}</div>
    <div class="match-buttons"><button type="button" data-court-history>Shared history</button><button type="button" data-audience="records">Review obligations</button></div>
    <section class="standing">${descriptions}</section>`;
}

export function installAudience(doc,{getState,getActor,getRuler,sendLetter,declineInvitation,formal,toast}){
  const el=id=>doc.getElementById(id),dialog=el('diplomacy'),log=dialog.querySelector('.correspondence-scroll');
  const bar=doc.createElement('nav'),page=doc.createElement('section'),priority=doc.createElement('button');
  bar.id='audience-actions';bar.setAttribute('aria-label','Ruler actions');
  bar.innerHTML=`<button type="button" data-audience="family" aria-controls="audience-page">${icon('rings')}Family</button>
    <button type="button" data-audience="pressure" aria-haspopup="dialog">${icon('blades')}Pressure</button>`;
  const offer=el('private-offer-request');
  offer.innerHTML=icon('clasp')+'Negotiate';offer.title='Offer / Request';bar.prepend(offer);
  priority.id='audience-priority';priority.type='button';priority.hidden=true;
  page.id='audience-page';page.hidden=true;page.setAttribute('aria-label','Court business');page.tabIndex=-1;
  log.before(bar,priority,page);
  const ask=doc.createElement('button');
  ask.type='button';ask.id='ask-intel';ask.title='Ask about threats';ask.setAttribute('aria-label','Ask about threats');
  ask.innerHTML=icon('spy')+'<span>Ask about threats</span>';el('private-chat-options').after(ask);
  ask.onclick=()=>el('court-intelligence').click();
  const relation=el('ruler-relation'),family=bar.querySelector('[data-audience=family]');
  const backFocus=()=>mode==='relations'?relation:family;
  let mode='chat',house=null,lastTop=0,selection={},settlement=null,replyTo=null,focusFrom=null,pending=false;
  function reset(){
    mode='chat';house=null;lastTop=0;selection={};settlement=null;replyTo=null;focusFrom=null;
    page.hidden=true;log.hidden=false;page.replaceChildren();page._source=null;dialog.removeAttribute('data-business');
    family.setAttribute('aria-expanded','false');relation.setAttribute('aria-expanded','false');
  }
  function updateCosts(s=getState()){
    const form=el('settlement-form');if(!form)return;
    for(const field of form.elements)if(field.name&&Object.hasOwn(settlement,field.name)){
      settlement[field.name]=field.type==='number'?Number(field.value):field.type==='checkbox'?field.checked:field.value;
    }
    const {issue,html}=settlementSummary(s,getActor(),settlement);
    el('settlement-summary').innerHTML=html;
    form.querySelector('[type=submit]').disabled=!!issue||pending||!!s.outcome;
  }
  function refresh(s=getState()){
    const id=getRuler(),actor=getActor();
    if(house!==id){reset();house=id;}
    const brief=courtBrief(s,actor,id);
    const latest=el('private-formal-proposals')?.lastElementChild;
    const onCard=brief.count===1&&brief.first.action==='formal'&&latest?.dataset.formalCard===brief.first.target&&latest.classList.contains('has-revision');
    priority.hidden=mode!=='chat'||!brief.first||onCard;
    if(brief.first){
      const review=brief.first.action==='aid'?'Offer '+brief.first.target+' food ›':'Review ›';
      priority.innerHTML=icon(brief.urgent?'time':'letter')+esc(brief.text)+'<b>'+esc(review)+'</b>';
    }
    relation.setAttribute('aria-expanded',String(mode==='relations'));
    family.setAttribute('aria-expanded',String(['family','intro','settlement'].includes(mode)));
    family.disabled=!!s.outcome&&!s.royalBonds?.marriages.some(m=>m.parties.includes(actor)&&m.parties.includes(id));
    if(mode==='chat')return;
    const top=page.scrollTop;
    if(mode==='settlement'){
      const match=matchFor(s,actor,id,selection);
      if(!match.valid||match.a!==settlement.actorMember||match.b!==settlement.rulerMember)mode='family';
    }
    const content=mode==='relations'?relationshipPage(s,actor,id,el('relations-summary').innerHTML):
      mode==='settlement'?settlementPage(s,actor,id,settlement):familyPage(s,actor,id,selection,mode==='intro');
    if(page._source!==content){page.innerHTML=content;page._source=content;page.scrollTop=top;}
    if(mode==='settlement')updateCosts(s);
    const send=page.querySelector('[data-audience="send-match"]');
    if(send)send.disabled=el('send-chat').disabled||pending;
  }
  function show(next,refocus=true){
    const was=mode;
    if(was==='chat'&&next!=='chat'){lastTop=log.scrollTop;focusFrom=doc.activeElement;}
    const previous=backFocus();mode=next;log.hidden=mode!=='chat';page.hidden=mode==='chat';
    if(mode==='chat'){
      dialog.removeAttribute('data-business');refresh();log.scrollTop=lastTop;
      if(refocus)(focusFrom?.isConnected&&focusFrom.offsetWidth?focusFrom:previous)?.focus({preventScroll:true});
      return;
    }
    dialog.dataset.business=next;refresh();
    if(was!==next)page.scrollTop=0;
    if(refocus)page.querySelector('header button')?.focus({preventScroll:true});
    if(next==='intro')page.querySelector('.match-buttons')?.scrollIntoView({block:'nearest'});
  }
  function reviewSettlement(intent=null,reference=null){
    const s=getState(),actor=getActor(),id=getRuler();
    const pair=intent||selection,match=matchFor(s,actor,id,pair);
    if(!match.valid||intent&&(match.a!==intent.actorMember||match.b!==intent.rulerMember)){
      toast(match.text);show('family');return;
    }
    selection={actorMember:match.a,rulerMember:match.b};replyTo=reference;
    settlement=intent?{...intent}:defaultSettlement(match.a,match.b);
    show('settlement');
  }
  priority.onclick=()=>{
    const s=getState(),id=getRuler(),item=courtBrief(s,getActor(),id).first;
    if(!item)return refresh(s);
    if(item.action==='aid')return formal.open({ruler:id,direction:'offer',intent:{type:'AID',giveAmount:item.target,giveResource:'food',duration:2}});
    if(item.action==='family')return show('family');
    if(item.action==='records')return show('relations');
    if(item.action==='renew'){
      const type=treatyType[item.target];return formal.open({ruler:id,intent:type?{type,duration:10}:null});
    }
    const card=item.action==='formal'?[...dialog.querySelectorAll('[data-formal-card]')].find(n=>n.dataset.formalCard===item.target):
      dialog.querySelector('.correspondence-proposal');
    if(card){card.tabIndex=-1;card.focus({preventScroll:true});card.scrollIntoView({block:'center'});}
    else if(item.action==='trade')el('quick-offer').click();
    else refresh();
  };
  relation.onclick=()=>show(mode==='relations'?'chat':'relations');
  dialog.addEventListener('click',event=>{
    if(event.target.closest('#court-marriage')){event.preventDefault();event.stopPropagation();el('private-chat-options').open=false;show('family');}
  },true);
  dialog.addEventListener('keydown',e=>{
    if(e.key!=='Escape'||e.defaultPrevented||mode==='chat'||dialog.classList.contains('treaty-open'))return;
    e.preventDefault();e.stopPropagation();show(['intro','settlement'].includes(mode)?'family':'chat');
  });
  dialog.addEventListener('click',async e=>{
    const button=e.target.closest('[data-audience],[data-member]');
    if(!button||button.disabled)return;
    const action=button.dataset.audience,s=getState(),actor=getActor(),id=getRuler();
    if(button.dataset.member){
      selection[button.dataset.member]=button.dataset.role;
      show('family',false);
      page.querySelector(`[data-member="${button.dataset.member}"][data-role="${button.dataset.role}"]`)?.focus({preventScroll:true});return;
    }
    if(action==='decline-invitation'){
      if(await declineInvitation(id,Number(button.dataset.turn)))show('chat');
      return;
    }
    if(action==='pressure')return formal.open({ruler:id,pressure:true});
    if(action==='relief')return formal.open({ruler:id,intent:{type:'AID',giveAmount:20,giveResource:'food'}});
    if(action==='records'){show('chat');el('quick-promises').click();return;}
    if(action==='settlement')return reviewSettlement();
    if(action==='send-match'){
      const m=matchFor(s,actor,id,selection);
      if(pending||m.blocked||m.later||el('send-chat').disabled||button.dataset.pair!==m.a+'-'+m.b)return refresh(s);
      pending=true;button.disabled=true;
      try{await sendLetter(matchLetter(m.a,m.b,m.same));}
      finally{pending=false;if(house===id&&mode==='intro')show('family',false);}
      return;
    }
    show(action==='family'&&button===family&&mode!=='chat'&&mode!=='relations'?'chat':action);
  });
  page.addEventListener('input',()=>updateCosts());
  page.addEventListener('submit',async event=>{
    event.preventDefault();if(pending||mode!=='settlement')return;
    const s=getState(),actor=getActor(),id=getRuler(),m=matchFor(s,actor,id,selection);
    if(!m.valid||m.a!==settlement.actorMember||m.b!==settlement.rulerMember){show('family');toast('The proposed match changed. Review the adults again.');return;}
    updateCosts(s);if(event.target.querySelector('[type=submit]').disabled)return;
    pending=true;updateCosts(s);
    try{
      const result=await formal.submit({intent:{...settlement},direction:'offer',councilId:null,requestedHouses:[id],...(replyTo?{replyTo}:{})});
      if(result?.ok&&house===id&&mode==='settlement'){show('chat');log.scrollTop=log.scrollHeight;}
    }finally{pending=false;updateCosts();}
  });
  dialog.addEventListener('close',()=>{if(!dialog.open)reset();});
  return {refresh,reset,family:()=>show('family'),reviewSettlement};
}
