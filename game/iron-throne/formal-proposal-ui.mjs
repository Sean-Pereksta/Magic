import { LABELS, describeIntent } from './diplomacy.mjs';
import { responseSheet } from './counteroffer.mjs';
import { pressureWarnings } from './court-brief.mjs';
import { RESOURCES } from './data.mjs';
import { alive, atWar, treaty } from './core.mjs';
import { isAiHouse } from './house-control.mjs';
import { defaultProposalDirection, isFactionPeace, formalDescription, formalConversationCurrent, formalReplyAvailable, runFormalResponseQueue } from './formal-proposals.mjs';
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const tileTypes=new Set(['PLEDGE_ATTACK','DEFEND','PLEDGE_DEFEND','POSITION','BUILD_DEFENSES','PLEDGE_BUILD','TERRITORY']);
const houseTypes=new Set(['JOINT_WAR','PLEDGE_WAR','EMBARGO','GUARANTEE','PLEDGE_PEACE','MAKE_PEACE']);
const statuses={waiting:'Waiting',considering:'Considering…','awaiting-human':'Awaiting ruler',accepted:'Accepted · Active',declined:'Declined',counter:'Counteroffer',alternative:'Alternative Support',invalid:'Circumstances changed'};
const indicators={waiting:'○',considering:'…','awaiting-human':'○',accepted:'✓',declined:'✕',counter:'◐',alternative:'◐',invalid:'⚠'};
export function installFormalProposalUI(doc,options){
  const dialog=doc.createElement('dialog');dialog.id='formal-proposal-builder';dialog.setAttribute('aria-labelledby','formal-builder-title');doc.body.append(dialog);
  const privatePanel=doc.createElement('section');privatePanel.id='private-formal-proposals';doc.getElementById('messages').after(privatePanel);
  const button=doc.createElement('button');button.type='button';button.textContent='Offer / Request';button.id='private-offer-request';doc.getElementById('chat-form').before(button);button.onclick=()=>open({ruler:options.getRuler()});
  let scope=null,signature='',modifyId=null;
  const processors=new Map();
  const rows=()=>options.getState().cooperation?.formalProposals||[];
  const active=()=>options.getActor();
  function form(){return dialog.querySelector('form');}
  function open({councilId=null,ruler=null,proposal=null,intent=null,direction=null,replyTo=null,requestedHouses=null,pressure=false}={}){
    const s=options.getState(),actor=active(),c=councilId&&s.allianceCouncils?.find(c=>c.id===councilId),members=replyTo?[replyTo.house]:c?c.participants.filter(h=>h!==actor):[ruler||options.getRuler()];
    if(councilId&&options.isCouncilBusy?.(councilId)){options.error('Wait for the current council conversation to finish.');return;}
    scope={councilId,members,replyTo,actor,turn:s.turn,campaign:options.getCampaignIdentity?.()};modifyId=proposal?.status==='draft'?proposal.id:null;
    const i=intent||proposal?.intent||{type:'EXCHANGE',giveResource:'gold',receiveResource:'food',duration:10};
    const actionType=isFactionPeace(i)?'MAKE_PEACE':!intent&&proposal?.operationId?'OPERATION':i.type;
    const name=h=>s.kingdoms.find(k=>k.id===h)?.name||h;
    const recipient=members.length===1?name(members[0]):'Alliance Council';
    scope.stock=s.kingdoms.find(k=>k.id===actor)?.resources||{};
    const labels={...LABELS,MAKE_PEACE:'Make peace with a faction',OPERATION:'Join a coordinated operation',
      PLEDGE_ATTACK:'Attack a specific location',PLEDGE_DEFEND:'Promise defense of a location'};
    const groups=[
      ['Resources',['EXCHANGE','AID','RECURRING','LOAN','TRADE','TRIBUTE']],
      ['Treaties',['ALLIANCE','NON_AGGRESSION','ACCESS','GUARANTEE','PEACE','MAKE_PEACE','TERRITORY','VASSALAGE']],
      ['Military',['DEFEND','POSITION','WITHDRAW','BUILD_DEFENSES','JOINT_WAR','OPERATION','EMBARGO','WAR','BETRAY']],
      ['Promises',Object.keys(labels).filter(key=>key==='PROMISE'||key.startsWith('PLEDGE_'))]
    ];
    const presets=[['trade','Trade'],['give','Give aid'],['request','Request aid'],['treaty','Treaty']];
    if(!c&&!replyTo)presets.push(['aggression','Aggression']);
    const actions=groups.map(([group,keys])=>`<optgroup label="${group}">${keys.filter(key=>!(replyTo&&['WAR','BETRAY'].includes(key))&&(!c||!['WAR','BETRAY','VASSALAGE'].includes(key)))
      .map(key=>`<option value="${key}" ${key===actionType?'selected':''}>${esc(labels[key])}</option>`).join('')}</optgroup>`).join('');
    if(replyTo&&['EXCHANGE','RECURRING'].includes(i.type)){
      // Keep the received quantities to compare against edits, even after
      // switching resources. Proposal ownership stays in the original order.
      scope.received={};
      for(const side of ['give','receive']){
        const items=i[side+'Items']||[{resource:i[side+'Resource'],amount:i[side+'Amount']}];
        scope.received[side]=new Map(items.map(row=>[row.resource,row.amount]));
      }
    }
    const goods=(side,items)=>{
      const give=side==='give';
      return `<div class="${give?'formal-resources':'formal-receive'}">
        <h3></h3>${RESOURCES.map((_,n)=>{
          const item=items?.[n],suffix=n||'',first=!give&&!n;
          return `<div class="form-row" data-resource-side="${side}" ${n&&!item?'hidden':''}>
            <i class="trade-resource" aria-hidden="true"></i>
            <label><span ${first?'data-formal-return-resource':''}>Resource</span>
              <select name="${give?'resource'+n:'receiveResource'+suffix}">${RESOURCES.map(r=>`<option value="${r}" ${r===item?.resource?'selected':''}>${r[0].toUpperCase()+r.slice(1)}</option>`).join('')}</select></label>
            <label><span ${first?'data-formal-return-amount':''}>Amount</span>
              <input name="${give?'amount'+n:'receiveAmount'+suffix}" type="number" inputmode="numeric" min="0" max="1000" placeholder="0" value="${item?.amount||''}"></label>
            <small class="formal-balance"></small>
            ${n?'<button type="button" data-drop-resource aria-label="Remove resource">Remove</button>':''}
          </div>`;
        }).join('')}<button type="button" data-add-formal-resource="${side}">+ Add resource</button>
      </div>`;
    };
    dialog.innerHTML=`<header class="dialog-header">
      <div><span class="eyebrow">${esc(recipient)}</span><h2 id="formal-builder-title">${replyTo?'Modify counteroffer':'Offer / Request'}</h2></div>
      <button type="button" data-formal-close aria-label="Close proposal">×</button></header>
      <form>
        ${replyTo?'<p class="fine">Review both sides. Sending replaces the earlier terms.</p>':''}
        <div class="proposal-presets" role="group" aria-label="Quick proposals">
          ${presets.map(([key,label])=>`<button type="button" data-preset="${key}">${label}</button>`).join('')}
        </div>
        ${c||replyTo?'':`<section class="pressure-panel" hidden>
          <button type="button" data-aggression="war">
            <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 3l4 1 12 13-3 3L4 7zM14 20l6-6M17 17l5 5M15 7l3-3 4-1-1 4-4 4M10 15l-5 5-2-2 4-5M4 14l6 6M6 18l-4 4"/></svg>
            <span><strong>Declare war</strong><small data-war-context></small></span>
          </button>
          <button type="button" data-aggression="threat">
            <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 5h18v14H3zM3 5l9 7 9-7M3 19l7-8m11 8-7-8"/></svg>
            <span><strong>Threaten</strong><small>Draft a warning. Edit it before you send.</small></span>
          </button>
          <button type="button" data-aggression="vassalage">
            <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 6l5 5 4-7 4 7 5-5-2 11H5zM5 20h14"/></svg>
            <span><strong>Demand vassalage</strong><small data-vassal-context></small></span>
          </button>
          <div class="pressure-review" aria-live="polite" hidden>
            <h3></h3><p></p><ul class="war-effects" hidden></ul><button type="button" data-confirm-war></button>
            <button type="button" data-demand-vassalage>Send demand</button>
          </div>
          <p class="pressure-error" role="alert"></p>
          <button type="button" data-formal-close>Cancel</button>
        </section>`}
        <fieldset class="proposal-body">
        <div class="proposal-terms">
          <label>Agreement<select name="type">${actions}</select></label>
          <label>Commitment<select name="direction"><option value="offer">I offer</option><option value="request">I request</option></select></label>
          <label class="formal-duration"><span data-formal-duration-label>Duration (turns)</span><input name="duration" type="number" min="2" max="20" value="${i.duration||10}"></label>
        </div>
        <label class="formal-target">Target<select name="target"></select><button type="button" data-select-map="Choose proposal location">Select on Map</button></label>
        <label class="formal-operation" hidden>Operation<select name="operation">${(s.cooperation?.operations||[]).filter(o=>o.owner===actor&&o.status==='Preparing').map(o=>`<option value="${esc(o.id)}" ${o.id===proposal?.operationId?'selected':''}>${esc(o.name)} · Hex ${esc(o.targetTile)}</option>`).join('')}</select></label>
        <p class="fine formal-peace-help" hidden>Both warring Houses must agree. Acceptance ends their war immediately. No resources change hands. A human ruler must agree through direct diplomacy.</p>
        <div class="formal-goods">
          ${goods('give',i.giveItems||[{resource:i.giveResource||'gold',amount:i.giveAmount}])}
          ${goods('receive',i.receiveItems||[{resource:i.receiveResource||'food',amount:i.receiveAmount}])}
        </div>
        <fieldset ${members.length===1?'hidden':''}><legend>Send to</legend>${members.map(h=>`<label><input type="checkbox" name="house" value="${esc(h)}" ${!proposal||proposal.requestedHouses.includes(h)?'checked':''}> ${esc(name(h))}</label>`).join('')}</fieldset>
        <div class="formal-confirm">
          <p class="formal-error" role="alert"></p>
          <p class="fine formal-summary" aria-live="polite"></p>
          <div class="button-row"><button type="button" data-formal-close>Cancel</button><button type="submit" class="primary">${replyTo?'Send revised offer':c?'Send to Council':'Send Proposal'}</button></div>
        </div>
        </fieldset>
      </form>`;
    const f=form();
    f.elements.direction.value=direction||proposal?.direction||defaultProposalDirection(i);
    if(requestedHouses)for(const box of f.querySelectorAll('[name=house]'))box.checked=requestedHouses.includes(box.value);
    updateTargets(i.targetId||proposal?.targetTile);
    if(!dialog.open)dialog.showModal();
    dialog.scrollTop=0;
    if(pressure)showPressure();
    else if(['WAR','BETRAY'].includes(actionType))showPressure('war');
    else f.elements.type.focus({preventScroll:true});
  }
  function pressureFacts(){
    const s=options.getState(),id=scope.members[0],actor=active();
    const other=s.kingdoms.find(k=>k.id===id);
    const valid=!scope.councilId&&scope.members.length===1&&scope.actor===actor&&scope.turn===s.turn&&
      scope.campaign===options.getCampaignIdentity?.()&&options.getRuler()===id&&alive(s,actor)&&alive(s,id)&&id!==actor&&!s.outcome;
    const treaties=s.treaties.filter(t=>t.expires>s.turn&&t.parties.includes(actor)&&t.parties.includes(id));
    return {valid,id,warnings:valid?pressureWarnings(s,actor,id):[],name:other?.name||id,atWar:atWar(s,actor,id),bond:treaty(s,actor,id,'vassalage'),
      ties:treaties.map(t=>t.type==='access'?'military access':t.type).sort().join(', ')};
  }
  function showPressure(choice=''){
    const f=form(),panel=f.querySelector('.pressure-panel');
    if(!panel)return;
    f.querySelector('.proposal-body').disabled=f.querySelector('.proposal-body').hidden=true;
    panel.hidden=false;
    for(const b of f.querySelectorAll('[data-preset]'))b.setAttribute('aria-pressed',String(b.dataset.preset==='aggression'));
    const facts=pressureFacts(),{name,ties,atWar:war,bond}=facts;
    scope.pressure=facts;
    panel.querySelector('[data-aggression=war]').disabled=war;
    panel.querySelector('[data-aggression=vassalage]').disabled=!!bond;
    panel.querySelector('[data-war-context]').textContent=war?'Already at war.':ties?'Break your signed agreements.':'Begin hostilities immediately.';
    panel.querySelector('[data-vassal-context]').textContent=bond?'An oath of allegiance is already in force.':war?'Demand surrender and an end to the war.':'Ask this House to swear allegiance to you.';
    for(const b of panel.querySelectorAll('[data-aggression]'))b.setAttribute('aria-pressed',String(choice===b.dataset.aggression));
    const help=panel.querySelector('.pressure-review');
    help.hidden=!choice;
    const effects=help.querySelector('.war-effects');
    effects.hidden=choice!=='war'||!facts.warnings.length;
    effects.innerHTML=facts.warnings.map(text=>'<li>'+esc(text)+'</li>').join('');
    const title=help.querySelector('h3'),detail=help.querySelector('p');
    const declaration=help.querySelector('[data-confirm-war]'),demand=help.querySelector('[data-demand-vassalage]');
    declaration.hidden=choice!=='war'||war;
    demand.hidden=choice!=='vassalage'||!!bond;
    panel.querySelector('.pressure-error').textContent='';
    if(choice==='war'){
      title.textContent=war?'Already at war with '+name:'Declare war on '+name+'?';
      detail.textContent=war?'Your Houses are already at war.':'Hostilities begin immediately. Your armies still need orders.';
      declaration.textContent=ties?'Break treaties and declare war':'Confirm declaration';
    }else if(choice==='vassalage'){
      title.textContent='Demand allegiance from '+name+'?';
      detail.textContent=bond?'An oath of allegiance is already in force.':'If accepted, you become their liege for 10 turns. '+(war?'Surrender ends this war. ':'')+'No payment is offered. They can refuse.';
    }
    if(choice)help.scrollIntoView({block:'nearest'});
  }
  async function pressureAction(action){
    const f=form(),panel=f.querySelector('.pressure-panel'),error=panel.querySelector('.pressure-error');
    const previous=scope.pressure,facts=pressureFacts();
    if(!previous||!facts.valid){error.textContent='The audience has changed. Reopen this House to continue.';return;}
    if(action==='threat'){
      const field=doc.getElementById('chat-message');
      if(field.value.trim()){
        error.textContent='Your unsent letter is still here. Finish or clear it before drafting a threat.';
        return;
      }
      dialog.close();
      field.value='Keep your soldiers off my land. Cross my border and I will crush you.';
      field.dispatchEvent(new Event('input',{bubbles:true}));field.focus();
      return;
    }
    if(action==='war'||action==='vassalage'){showPressure(action);return;}
    if(!options.canAct()){error.textContent='Wait for your active House turn.';return;}
    const war=action==='confirm-war';
    if(JSON.stringify(facts.warnings)!==JSON.stringify(previous.warnings)||facts.ties!==previous.ties||facts.atWar!==previous.atWar||war&&facts.atWar||!war&&facts.bond){
      showPressure();error.textContent='Diplomatic relations changed. Review the latest terms.';return;
    }
    if(scope.acting)return;
    scope.acting=true;
    const control=panel.querySelector(war?'[data-confirm-war]':'[data-demand-vassalage]');
    control.disabled=true;
    try{
      const result=war?await options.declareWar(facts.id,!!facts.ties):
        await submit({requestedHouses:[facts.id],direction:'offer',intent:{type:'VASSALAGE',duration:10,giveAmount:0}});
      if(!f.isConnected)return;
      if(result?.ok)dialog.close();
      else error.textContent=result?.error||'This action is no longer available.';
    }finally{if(f.isConnected){scope.acting=false;control.disabled=false;}}
  }
  function reviewTerms(){
    const f=form(),type=f.elements.type.value,request=f.elements.direction.value==='request';
    const count=f.querySelectorAll('[name=house]:checked').length;
    const multi=count>1,net=new Map();
    const activeRows=[...f.querySelectorAll('[data-resource-side]')].filter(row=>!row.closest('[hidden]'));
    for(const row of activeRows){
      const resource=row.querySelector('select').value,amount=Number(row.querySelector('input').value);
      const outgoing=(row.dataset.resourceSide==='give')!==request;
      row.querySelector('i').className='trade-resource resource-'+resource;
      net.set(resource,(net.get(resource)||0)+amount*(outgoing?-1:1));
    }
    const immediate=['AID','EXCHANGE','RECURRING'].includes(type);
    for(const row of activeRows){
      const resource=row.querySelector('select').value,before=scope.stock[resource];
      const change=net.get(resource);
      const after=immediate&&change&&!multi&&count?' → '+Math.round((before+change)*10)/10:'';
      const note=row.querySelector('small');
      note.textContent=Number.isFinite(before)?'In stores  '+Math.round(before*10)/10+after:'';
      note.classList.toggle('shortfall',!!after&&before+change<0);
      const values=scope.received?.[row.dataset.resourceSide],was=values?.get(resource)??0;
      const changed=!!values&&['EXCHANGE','RECURRING'].includes(type)&&Number(row.querySelector('input').value)!==was;
      row.classList.toggle('amount-revised',changed);
      if(changed)note.textContent+=(was?' · Was '+was:' · New');
    }
    const timing=type==='RECURRING'?'Balances show the first delivery. ':'';
    f.querySelector('.formal-summary').textContent=!count?'Choose at least one House.':timing+
      (multi?'Amounts are per House. Each acceptance takes effect immediately.':'Accepted terms take effect immediately.');
    for(const b of f.querySelectorAll('[data-preset]')){
      const active=type==='EXCHANGE'?'trade':type==='AID'?request?'request':'give':['ALLIANCE','PEACE','NON_AGGRESSION','ACCESS','GUARANTEE','MAKE_PEACE'].includes(type)?'treaty':'';
      b.setAttribute('aria-pressed',String(b.dataset.preset===active));
    }
  }
  function updateTargets(chosen){
    const s=options.getState(),f=form(),type=f.elements.type.value,tile=tileTypes.has(type),house=houseTypes.has(type),peace=type==='MAKE_PEACE';
    f.elements.direction.disabled=peace;
    if(peace)f.elements.direction.value='request';
    const exchange=['EXCHANGE','RECURRING'].includes(type),gift=type==='AID',loan=type==='LOAN';
    const flex=gift||loan||type==='PROMISE'||type.startsWith('PLEDGE_')||['DEFEND','POSITION','BUILD_DEFENSES','WITHDRAW','EMBARGO'].includes(type);
    f.elements.direction.closest('label').hidden=!flex;
    f.elements.duration.closest('label').hidden=['AID','EXCHANGE','WAR','BETRAY','OPERATION'].includes(type);
    f.elements.duration.disabled=f.elements.duration.closest('label').hidden;
    dialog.querySelector('.formal-peace-help').hidden=!peace;
    dialog.querySelector('[data-formal-duration-label]').textContent=peace||type==='PEACE'?'Peace term (turns)':type.startsWith('PLEDGE_')||type==='PROMISE'||loan?'Due in turns':'Duration (turns)';
    dialog.querySelector('.formal-target').hidden=!tile&&!house;dialog.querySelector('[data-select-map]').hidden=!tile;dialog.querySelector('.formal-operation').hidden=type!=='OPERATION';
    const give=f.querySelector('.formal-resources'),receive=f.querySelector('.formal-receive');
    give.hidden=type==='OPERATION'||peace||['WAR','BETRAY','WITHDRAW','PLEDGE_WAR','PLEDGE_ATTACK','PLEDGE_DEFEND','PLEDGE_BUILD','PLEDGE_PEACE','GUARANTEE'].includes(type);
    receive.hidden=!exchange&&type!=='TRIBUTE'&&!loan;
    f.querySelector('.formal-goods').hidden=give.hidden&&receive.hidden;
    const request=f.elements.direction.value==='request'&&(exchange||flex);
    const goods=f.querySelector('.formal-goods'),first=exchange&&request?receive:give;
    if(goods.firstElementChild!==first)goods.prepend(first);
    give.querySelector('h3').textContent=loan?(request?'You borrow':'You lend'):(request?'You receive':'You give');
    receive.querySelector('h3').textContent=loan?(request?'You repay':'You get back'):(request?'You give':'You receive');
    for(const group of [give,receive]){
      const many=exchange||gift&&group===give;
      for(const row of [...group.querySelectorAll('[data-resource-side]')].slice(1))row.hidden=!many||!Number(row.querySelector('input').value);
      group.querySelector('[data-add-formal-resource]').hidden=!many||!group.querySelector('[data-resource-side][hidden]');
      for(const row of group.querySelectorAll('[data-resource-side]')){
        const input=row.querySelector('input');
        input.disabled=group.hidden||row.hidden;
        input.required=!input.disabled&&(exchange||gift||loan)&&row===group.querySelector('[data-resource-side]');
        input.min=input.required?'1':'0';
      }
    }
    const choices=tile?Object.values(s.tiles).filter(t=>t.fog!=='unknown'||t.knownCapital||t.id===chosen).map(t=>[t.id,t.fog==='unknown'?`Unexplored — Hex ${t.id}`:`${t.name||t.terrain} · Hex ${t.id}`]):s.kingdoms.filter(k=>k.id!==active()&&(!peace||alive(s,k.id)&&(scope.councilId||!scope.members.includes(k.id)))).map(k=>[k.id,k.name]);
    f.elements.target.innerHTML=choices.map(([id,label])=>`<option value="${id}">${esc(label)}</option>`).join('');if(choices.some(([id])=>id===chosen))f.elements.target.value=chosen;
    for(const box of f.querySelectorAll('[name=house]')){box.disabled=peace&&box.value===f.elements.target.value;if(box.disabled)box.checked=false;}
    f.querySelector('[type=submit]').disabled=peace&&!choices.length;
    reviewTerms();
  }
  dialog.addEventListener('change',e=>{
    const f=form(),type=f.elements.type.value;
    if(e.target.name==='type'){
      if(['WAR','BETRAY'].includes(type)){showPressure('war');return;}
      for(const field of f.querySelectorAll('[data-resource-side] input'))field.value='';
      f.elements.direction.value=type==='MAKE_PEACE'?'request':defaultProposalDirection({type});
    }
    if(['type','direction'].includes(e.target.name)||e.target.name==='target'&&type==='MAKE_PEACE')updateTargets(f.elements.target.value);
    else reviewTerms();
  });
  dialog.addEventListener('input',()=>{form().querySelector('.formal-error').textContent='';reviewTerms();});
  dialog.addEventListener('click',e=>{
    if(e.target.closest('[data-formal-close]'))return dialog.close();
    const shortcut=e.target.closest('[data-preset]'),f=form();
    if(scope.acting)return;
    const pressure=e.target.closest('[data-aggression],[data-confirm-war],[data-demand-vassalage]');
    if(pressure)return pressureAction(pressure.dataset.aggression||(pressure.hasAttribute('data-confirm-war')?'confirm-war':'demand'));
    const remove=e.target.closest('[data-drop-resource]');
    if(remove){
      const row=remove.closest('[data-resource-side]'),input=row.querySelector('input'),add=row.parentElement.querySelector('[data-add-formal-resource]');
      input.value='';input.disabled=true;row.hidden=true;add.hidden=false;add.focus();reviewTerms();return;
    }
    if(shortcut){
      const preset=shortcut.dataset.preset;
      if(preset==='aggression'){showPressure();return;}
      const panel=f.querySelector('.pressure-panel');
      if(panel)panel.hidden=true;
      f.querySelector('.proposal-body').disabled=f.querySelector('.proposal-body').hidden=false;
      scope.pressure=null;
      const type={trade:'EXCHANGE',give:'AID',request:'AID',treaty:'ALLIANCE'}[preset];
      if(f.elements.type.value!==type){
        // Switching from a priced deal to aid must not silently offer payment.
        for(const field of f.querySelectorAll('[data-resource-side] input'))field.value='';
        f.elements.resource0.value=type==='AID'?'food':'gold';f.elements.receiveResource.value='food';
      }
      f.elements.type.value=type;
      f.elements.direction.value=preset==='request'?'request':'offer';
      f.querySelector('.formal-error').textContent='';
      updateTargets();
    }
    const add=e.target.closest('[data-add-formal-resource]');
    if(add){
      const selector=`[data-resource-side=${add.dataset.addFormalResource}][hidden]`;
      const row=dialog.querySelector(selector);
      if(row){
        row.hidden=false;row.querySelector('input').disabled=false;
        const used=[...row.parentElement.querySelectorAll('[data-resource-side]:not([hidden])')].filter(other=>other!==row).map(other=>other.querySelector('select').value);
        const select=row.querySelector('select');select.value=RESOURCES.find(r=>!used.includes(r))||'food';select.focus();
      }
      if(!dialog.querySelector(selector))add.hidden=true;
      reviewTerms();
    }
  });
  async function submit(raw){const result=await options.action('formalSubmit',raw);if(!result?.ok){options.error(result?.error||'Proposal could not be submitted.');return result;}render();pump();return result;}
  dialog.addEventListener('submit',async e=>{
    e.preventDefault();const f=form(),type=f.elements.type.value,houses=[...f.querySelectorAll('[name=house]:checked')].map(x=>x.value),intent={type:type==='MAKE_PEACE'?'PEACE':type,duration:f.elements.duration.disabled?10:Number(f.elements.duration.value),targetId:tileTypes.has(type)||houseTypes.has(type)?f.elements.target.value:''};
    if(scope.pressure||scope.acting)return;
    if(['WAR','BETRAY'].includes(type)){showPressure('war');return;}
    const readItems=side=>[...f.querySelectorAll('[data-resource-side='+side+']')]
      .filter(row=>!row.closest('[hidden]')&&!row.querySelector('input').disabled)
      .map(row=>({resource:row.querySelector('select').value,amount:Number(row.querySelector('input').value)}))
      .filter(x=>x.amount>0);
    const items=readItems('give');
    if(!dialog.querySelector('.formal-resources').hidden){intent.giveResource=items[0]?.resource||'gold';intent.giveAmount=items[0]?.amount||0;if(type==='AID'&&items.length)intent.giveItems=items;if(['EXCHANGE','RECURRING'].includes(type)&&items.length)intent.giveItems=items;}
    if(!dialog.querySelector('.formal-receive').hidden){intent.receiveResource=f.elements.receiveResource.value;intent.receiveAmount=Number(f.elements.receiveAmount.value);if(['EXCHANGE','RECURRING'].includes(type)){intent.receiveItems=readItems('receive');}}
    const raw={...(scope.replyTo?{replyTo:scope.replyTo}:{}),councilId:scope.councilId,requestedHouses:houses,direction:f.elements.direction.value,...(type==='OPERATION'?{operationId:f.elements.operation.value}:{intent})};
    const button=f.querySelector('[type=submit]');if(button.disabled)return;button.disabled=true;
    try{const result=await submit(raw);if(result?.ok){if(modifyId)await options.action('formalDismiss',{id:modifyId});dialog.close();}else dialog.querySelector('.formal-error').textContent=result?.error||'Review the terms.';}finally{button.disabled=false;}
  });

  function responseRow(p,h,s){
    const r=p.responses[h],state=r.status,own=p.proposer===active(),expired=s.turn>p.expires;
    const actionable=formalReplyAvailable(s,p,active(),h)||!expired&&r.status==='awaiting-human'&&h===active();
    const failed=r.voiceComplete&&r.source==='failed'||r.source==='scripted'&&r.spoken;
    const retry=failed&&own&&r.source==='failed'&&formalConversationCurrent(s,p);
    const voice=failed&&options.hasVoice?.()!==false?`<div class="formal-delivery"><small class="formal-voice-unavailable">Gemini reply unavailable</small>
      ${retry?`<button type="button" data-formal-retry="${p.id}" data-house="${h}" ${processors.has(conversation(p))?'disabled':''}>Retry Gemini reply</button>`:''}</div>`:
      !p.councilId&&r.source==='gemini'&&r.voice?`<blockquote>${esc(r.voice)}</blockquote>`:'';
    if(own&&(r.counterIntent&&state==='counter'||r.alternativeIntents?.length&&state==='alternative')){
      return responseSheet(s,p,h,{actionable,voice});
    }
    const answer=actionable?`<div class="button-row formal-offer-actions">
      <button type="button" class="primary" data-formal-answer="${p.id}" data-house="${h}" data-decision="accept">Accept</button>
      <button type="button" data-formal-answer="${p.id}" data-house="${h}" data-decision="decline">Decline</button></div>`:'';
    const decision=state==='awaiting-human'&&expired?'Expired':statuses[state];
    return `<section class="formal-response" data-formal-house="${h}" data-formal-status="${state}">
      <strong><span class="formal-indicator" aria-hidden="true">${indicators[state]}</span> ${esc(s.kingdoms.find(k=>k.id===h)?.name)} — <span class="formal-status ${state}">${esc(decision)}</span></strong>
      ${voice}${answer}</section>`;
  }
  function card(p,s,offersOnly=false){
    if(p.status==='dismissed')return '';
    const own=p.proposer===active(),expired=s.turn>p.expires,compact=!!p.councilId;
    if(p.status==='draft')return own?`<article class="formal-card" data-formal-card="${p.id}"><span class="eyebrow">INTERPRETED REQUEST · NOT SENT</span><h3>${esc(formalDescription(p))}</h3><p class="fine">${p.intent?.type==='PEACE'?'Peace treaty for':'Within'} ${p.intent?.duration||0} turns · ${p.requestedHouses.map(h=>esc(s.kingdoms.find(k=>k.id===h)?.name)).join(', ')}</p><div class="button-row"><button data-formal-ratify="${p.id}" ${expired?'disabled':''}>Ratify & Send</button><button data-formal-modify="${p.id}">Modify</button><button data-formal-dismiss="${p.id}">Dismiss</button></div></article>`:'';
    const houses=offersOnly?p.requestedHouses.filter(h=>formalReplyAvailable(s,p,active(),h)):p.requestedHouses;
    const response=houses.length===1&&p.responses[houses[0]];
    if(own&&(response?.counterIntent&&response.status==='counter'||response?.alternativeIntents?.length&&response.status==='alternative'))
      return `<article class="formal-card has-revision ${compact&&!offersOnly?'formal-tracker':''}" data-formal-card="${p.id}" aria-label="${offersOnly?'Unanswered offer':'Council Decision Tracker'}">${responseRow(p,houses[0],s)}</article>`;
    return `<article class="formal-card ${compact&&!offersOnly?'formal-tracker':''}" data-formal-card="${p.id}" aria-label="${offersOnly?'Unanswered offer':'Council Decision Tracker'}"><span class="eyebrow">${offersOnly?'UNANSWERED OFFER':compact?'COUNCIL DECISION TRACKER':'FORMAL PROPOSAL'} · TURN ${p.created}${p.intent?.duration?p.intent.type==='PEACE'?` · PEACE TERM ${p.intent.duration} TURNS`:` · DEADLINE T${(p.sentTurn||p.created)+p.intent.duration}`:''}</span><h3>${esc(formalDescription(p))}</h3>${compact?'':`<p class="fine">${esc(s.kingdoms.find(k=>k.id===p.proposer)?.name)} approved these terms. Each accepted commitment stands independently.</p>`}${houses.map(h=>responseRow(p,h,s)).join('')}</article>`;
  }
  function updateCards(holder,proposals,s,offersOnly=false){
    if(!holder)return;
    const keep=new Set();
    for(const p of proposals){
      const html=card(p,s,offersOnly);if(!html)continue;
      keep.add(p.id);const template=doc.createElement('template');template.innerHTML=html;
      const next=template.content.firstElementChild,existing=[...holder.children].find(e=>e.dataset.formalCard===p.id);
      if(existing){if(existing.innerHTML!==next.innerHTML)existing.innerHTML=next.innerHTML;existing.className=next.className;holder.append(existing);}else holder.append(next);
    }
    for(const node of [...holder.children])if(!keep.has(node.dataset.formalCard))node.remove();
  }
  function renderWithoutPump(){
    const s=options.getState(),all=rows(),id=doc.getElementById('alliance-council')?.dataset.councilId;
    const next=JSON.stringify([all,active(),options.getRuler(),id,s.turn]);
    if(signature===next)return;signature=next;
    updateCards(privatePanel,all.filter(p=>!p.councilId&&p.audience.includes(active())&&p.audience.includes(options.getRuler())),s);
    const councilRows=all.filter(p=>p.councilId===id),latest=councilRows.findLast(p=>p.approved&&p.status!=='dismissed');
    const history=doc.querySelector('.alliance-history'),pinned=history&&history.scrollHeight-history.clientHeight-history.scrollTop<48;
    updateCards(doc.querySelector('.alliance-formal-proposals'),councilRows.filter(p=>p===latest||p.status==='draft'),s);
    const outstanding=councilRows.filter(p=>p!==latest&&p.requestedHouses.some(h=>formalReplyAvailable(s,p,active(),h)));
    updateCards(doc.querySelector('.alliance-pending-offers'),outstanding,s,true);
    if(pinned)history.scrollTop=history.scrollHeight;
  }
  function render(){renderWithoutPump();queueMicrotask(pump);}
  const pendingHouse=p=>p.requestedHouses.find(h=>{const r=p.responses[h];return isAiHouse(options.getState(),h)&&r&&(['waiting','considering'].includes(r.status)||r.status!=='awaiting-human'&&!r.spoken&&!r.voiceComplete);});
  const conversation=p=>p.councilId||`private:${p.requestedHouses[0]}`;
  async function pump(){
    if(!options.canAct())return;
    const identity=options.getCampaignIdentity?.();
    const initial=rows().find(p=>(!processors.has(conversation(p))||processors.get(conversation(p)).identity!==identity)&&p.proposer===active()&&formalConversationCurrent(options.getState(),p)&&pendingHouse(p)&&(!p.councilId||!options.isCouncilBusy?.(p.councilId)));
    if(!initial)return;
    const key=conversation(initial),owner={identity};processors.set(key,owner);queueMicrotask(pump);
    const id=initial.id,actor=active(),turn=options.getState().turn,current=()=>rows().find(p=>p.id===id);
    const isCurrent=()=>options.canAct()&&active()===actor&&options.getState().turn===turn&&(!options.getCampaignIdentity||options.getCampaignIdentity()===identity)&&formalConversationCurrent(options.getState(),current());
    let result;
    try{
      result=await runFormalResponseQueue({
        isCurrent,gapMs:initial.councilId&&!options.getState().presentation?.reducedEffects?options.responseGapMs:0,
        next:()=>{if(!isCurrent())return null;const p=current(),house=pendingHouse(p);return house?{id,house,manualRetry:!!p.responses[house].retryRequested,resumeVoice:!['waiting','considering'].includes(p.responses[house].status)&&!p.responses[house].retryRequested}:null;},
        resolve:item=>{if(['waiting','considering'].includes(current().responses[item.house].status))return options.action('formalResolve',item);if(!item.manualRetry)item.resumeVoice=true;return {ok:true};},
        voice:item=>options.voice(current(),item.house),
        fallback:(item,error)=>({message:'',source:'failed',diagnostic:error?.diagnostic}),
        record:(item,reply)=>options.action('formalVoice',{...item,...(typeof reply==='string'?{message:'',source:'failed'}:{message:reply.message,source:reply.source,diagnostic:reply.diagnostic})}),
        onStatus:async(item,status)=>{
          let started;
          if(status==='considering'&&isCurrent()&&(['waiting','considering'].includes(current().responses[item.house].status)||current().responses[item.house].retryRequested))started=await options.action('formalConsider',item);
          renderWithoutPump();options.changed?.();return started;
        }
      });
    }catch(error){if(isCurrent())options.error(error.message||'The response could not be recorded.');}
    finally{if(processors.get(key)===owner)processors.delete(key);signature='';renderWithoutPump();if(result?.ok)queueMicrotask(pump);}
  }
  doc.addEventListener('click',async e=>{
    const b=e.target.closest('[data-formal-ratify],[data-formal-dismiss],[data-formal-answer],[data-formal-modify],[data-formal-retry]');if(!b||b.disabled)return;
    const id=b.dataset.formalRatify||b.dataset.formalDismiss||b.dataset.formalAnswer||b.dataset.formalModify||b.dataset.formalRetry,p=rows().find(p=>p.id===id);if(!p)return;
    if(b.dataset.formalModify){const house=b.dataset.house,r=p.responses[house];if(r&&!formalReplyAvailable(options.getState(),p,active(),house)){options.error('This offer has already been answered or expired.');return;}if(r?.counterIntent?.type==='MARRIAGE'&&options.reviewMarriage)return options.reviewMarriage(r.counterIntent,{proposalId:p.id,house});
      open({councilId:p.councilId,ruler:house||p.requestedHouses[0],proposal:r?{...p,requestedHouses:[house]}:p,intent:r?.counterIntent||r?.alternativeIntents?.[0],direction:r?.alternativeIntents?'request':p.direction,replyTo:r?{proposalId:p.id,house}:null});return;}
    const type=b.dataset.formalRetry?'formalRetryVoice':b.dataset.formalRatify?'formalRatify':b.dataset.formalDismiss?'formalDismiss':'formalAnswer',result=await options.action(type,{id,house:b.dataset.house,decision:b.dataset.decision});if(!result?.ok)options.error(result?.error||'Terms could not be applied.');render();
  });
  return {open,submit,render};
}
