import {warQuestions} from './campaign-replies.mjs';
import { portrait as courtPortrait } from './court-portraits.mjs';
import { kingdom, sizeOf, commandLimit, findPath, alive, projectedBattleLosses } from './core.mjs';
import { firstClash, lossCard } from './field-report.mjs';
import { deviceIcon,deviceId } from './armorial.mjs';
import { leadUnit } from './miniatures.mjs';
import { openingActive, ROYAL_DECREES } from './opening.mjs';
import { armyArrivalTurns } from './movement-timing.mjs';
import { armyName } from './army-organization.mjs';
import { TERRAINS } from './data.mjs';
import { cityStyle } from './atlas.mjs';
import { foundingCheck } from './founding.mjs';

const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const el=id=>document.getElementById(id);
const label=t=>t.name||TERRAINS[t.terrain].name+' · '+t.id;

export function decisions(s,owner){
  const list=[],k=kingdom(s,owner);
  if(s.phase==='founding'||s.outcome)return list;
  const row=(priority,title,detail,kind,target,face='')=>list.push({priority,title,detail,kind,target,face});
  for(const p of s.pledges||[])if(p.debtor===owner&&p.status==='pending'&&p.deadline<=s.turn+2){
    row(0,'Promise to '+kingdom(s,p.creditor).name,'Due turn '+p.deadline,'tab','ledger',p.creditor);
  }
  for(const reply of warQuestions(s,owner)){
    row(0,reply.label,kingdom(s,reply.face).name+' · '+reply.detail+' · By T'+reply.until,'review',reply.id,reply.face);
  }
  for(const h of s.kingdoms){
    if(h.id===owner||!alive(s,h.id))continue;
    const trade=s.commerce?.offers?.find(o=>o.from===h.id&&o.status==='pending'&&o.expires>=s.turn);
    const human=s.humanProposals?.find(o=>o.from===h.id&&o.to===owner&&o.status==='pending'&&o.expires>=s.turn);
    const unread=h.relations[owner]?.unread;
    if(trade||human)row(1,h.name+' · '+(trade?'Trade offer':'Proposal'),'Review by turn '+(trade||human).expires,'talk',h.id,h.id);
    else if(unread)row(2,h.ruler,'New correspondence','talk',h.id,h.id);
  }
  if(k.opening&&!k.opening.decree&&openingActive(s,owner))row(1,'Choose a royal decree','Free action · through turn 6','decree','open');
  for(const a of s.armies)if(a.owner===owner&&!a.path?.length&&!a.embarkOrder&&!a.structureTarget&&(!a.order||a.order==='hold')&&!a.commandId){
    row(3,armyName(a),sizeOf(a)+' troops · Holding at '+label(s.tiles[a.tile]),'army',a.id);
  }
  return list.sort((a,b)=>a.priority-b.priority);
}
export function routePreview(s,owner,id,to,order){
  const a=s.armies.find(x=>x.id===id&&x.owner===owner),t=s.tiles[to];
  if(!a||!t||a.tile===to||!['move','attack'].includes(order))return null;
  const path=findPath(s,a.tile,to,owner);
  if(!path.length)return null;
  const turns=armyArrivalTurns(s,{...a,target:to},path);
  const origin=s.tiles[a.tile];
  const clash=s.knowledgeView&&firstClash(s,owner,path);
  const alone=['city','town','fort'].includes(origin.building)&&origin.owner===owner&&!s.armies.some(x=>x.owner===owner&&x.id!==id&&x.tile===a.tile);
  return {id,owner,turn:s.turn,from:a.tile,to,order,path:[a.tile,...path],
    title:armyName(a),count:sizeOf(a),destination:label(t),
    terrain:t.fog==='unknown'?'Unscouted':t.river?'River crossing':TERRAINS[t.terrain].name,
    eta:turns===null?'Uncertain':turns===0?'This turn':turns+' turn'+(turns===1?'':'s')+' · Turn '+(s.turn+turns),
    clash,warning:alone?label(origin)+' will be undefended.':''};
}
function marchCard(r,s){
  const action=r.order==='attack'?'attack':'march';
  const forecast=r.clash&&projectedBattleLosses(s,r.id,r.clash);
  const leader=leadUnit(s.armies.find(a=>a.id===r.id)?.units||{});
  const image=['cavalry','knight','scout','lightCavalry'].includes(leader)?'riders':
    ['siege','ram','catapult','trebuchet'].includes(leader)?'siege':'foot';
  const target=r.to===r.clash&&forecast?.kind==='battle'?
    kingdom(s,forecast.enemyOwner)?.name||r.destination:r.destination;
  const title=(action==='attack'?'Attack ':'March to ')+target;
  return `<article class="march-card${forecast?' contested':''}">
    <header><span>Army <i>•</i> ${r.count} troops</span><h2>${esc(r.title)}</h2></header>
    <div class="etching ${image}" aria-hidden="true">${image==='siege'?'':deviceIcon(kingdom(s,r.owner))}</div>
    <h3><i aria-hidden="true">${action==='attack'?'⚔':'➜'}</i> ${esc(title)}</h3>
    <dl><dt>Arrival</dt><dd>${esc(r.eta)}</dd><dt>Terrain</dt><dd>${esc(r.terrain)}</dd>
    <dt>Build orders</dt><dd>Free</dd></dl>
    ${forecast&&r.to!==r.clash?'<p>First contact at '+esc(label(s.tiles[r.clash]))+'</p>':''}
    ${lossCard(s,forecast,{brief:true})}
    ${r.warning?'<p class="risk"><i aria-hidden="true">⚠</i> '+esc(r.warning)+'</p>':''}
    <footer><button class="primary full" data-board="commit">Confirm ${action}</button>
    <button class="full" data-board="reroute">Change route</button></footer></article>`;
}
export function installTable({map,state,owner,select,talk,issue,commit,cancel,refresh,notify}){
  const main=document.querySelector('main'),panel=el('panel'),dock=el('dock'),decree=el('decree');
  let mode='',choice='',route=null,siteStyle='';
  const tools=el('map-tools'),compass=el('compass');
  const expanded=()=>compass.getAttribute('aria-expanded')==='true';
  const setTools=open=>compass.setAttribute('aria-expanded',String(open));
  compass.onclick=()=>setTools(!expanded());
  document.addEventListener('pointerdown',event=>{
    if(expanded()&&!tools.contains(event.target))setTools(false);
  },true);
  tools.addEventListener('focusout',event=>{
    if(event.relatedTarget&&!tools.contains(event.relatedTarget))setTools(false);
  });
  tools.addEventListener('click',event=>{
    if(event.target.closest('#home,#fit-map')&&expanded()){
      setTools(false);
      compass.focus({preventScroll:true});
    }
  });
  document.addEventListener('keydown',event=>{
    if(event.key==='Escape'&&expanded()){
      event.stopPropagation();
      setTools(false);
      compass.focus({preventScroll:true});
    }
  },true);
  const tuck=el('fold-route');
  function foldOrder(hide){
    main.classList.toggle('route-folded',hide);
    tuck.textContent=hide?'Show orders':'Hide orders';
    tuck.setAttribute('aria-expanded',String(!hide));
  }
  tuck.onclick=()=>foldOrder(!main.classList.contains('route-folded'));
  panel.addEventListener('change',event=>{
    if(event.target.id==='site-style')siteStyle=event.target.value;
  });
  function open(next=''){
    mode=next;main.classList.remove('folded');
    if(mode!=='route')clearRoute();
    panel.scrollTop=0;
  }
  function clearRoute(){route=null;map.previewPath=null;map.previewOrder=null;if(mode==='route')mode='';map.draw();}
  function showDecree(){
    choice='';el('issue').disabled=true;el('issue').textContent='Choose a decree';
    el('choices').innerHTML=Object.values(ROYAL_DECREES).map(d=>'<button data-choice="'+d.id+'" aria-pressed="false"><i></i><strong>'+esc(d.name.replace(' Decree',''))+'</strong>'+d.benefits.map(x=>'<span>'+esc(x)+'</span>').join('')+'</button>').join('');
    decree.showModal();
  }
  decree.onclick=e=>{
    const id=e.target.closest('[data-choice]')?.dataset.choice;
    if(!id)return;
    choice=id;
    for(const b of decree.querySelectorAll('[data-choice]'))b.setAttribute('aria-pressed',String(b.dataset.choice===choice));
    el('issue').textContent='Issue '+ROYAL_DECREES[id].name;el('issue').disabled=false;
  };
  el('issue').onclick=()=>{if(choice&&issue(choice))decree.close();};
  function handle(e){
    const b=e.target.closest('[data-board]');if(!b)return;
    const {board:action,value}=b.dataset;
    if(action==='commit'&&route){
      const r=route;
      if(r.turn!==state().turn||r.owner!==owner()||!state().armies.some(a=>a.id===r.id&&a.tile===r.from)){
        clearRoute();refresh();notify('The position changed. Check the route again.');return;
      }
      clearRoute();commit(r);return;
    }
    if(action==='reroute'){clearRoute();main.classList.add('folded');refresh();return;}
    if(action==='close'){cancel();clearRoute();mode='';main.classList.add('folded');refresh();el('map').focus();return;}
    if(action==='decree'){showDecree();return;}
    if(action==='talk'){talk(value,true);return;}
    if(action==='army'){
      const a=state().armies.find(x=>x.id===value&&x.owner===owner());
      if(a){cancel();open();select(a.tile,a.id);}
      return;
    }
    if(action==='review'){
      document.querySelector('[data-tab="war-room"]').click();
      const card=Array.from(panel.querySelectorAll('[data-war-reply]')).find(el=>el.dataset.warReply===value);
      if(card){card.tabIndex=-1;card.focus({preventScroll:true});card.scrollIntoView({block:'nearest'});}
      return;
    }
    if(action==='tab'){document.querySelector('[data-tab="'+value+'"]').click();return;}
    if(action==='chronicle'){el('chronicle-button').click();return;}
    if(action==='news'){el('developments-button').click();return;}
    if(action==='help'){el('help').click();return;}
    if(action==='suggest'){
      const s=state(),h=owner(),cur=s.tiles[map.selected];
      const dist=t=>Math.max(Math.abs(t.q-cur.q),Math.abs(t.r-cur.r),Math.abs(t.q+t.r-cur.q-cur.r));
      const style=el('site-style').value;
      const best=Object.values(s.tiles).filter(t=>t.id!==cur.id&&(!style||cityStyle(s.tiles,t)===style)).sort((a,b)=>dist(a)-dist(b)).find(t=>!foundingCheck(s,h,t.id,{checkRemaining:false}));
      if(best){select(best.id);map.setZoom(1.45);el('site-style').value=style;}else notify('No other available site of this type.');
      return;
    }
    if(action==='queue'||action==='people'){
      cancel();open(action);refresh();
    }
  }
  for(const node of [dock,document.querySelector('.side-panel'),el('utilities')])node.addEventListener('click',handle);
  function stores(on){
    document.body.classList.toggle('show-stores',on);
    el('stores').setAttribute('aria-expanded',String(on));
  }
  el('stores').onclick=()=>stores(!document.body.classList.contains('show-stores'));
  document.addEventListener('click',e=>{
    if(document.body.classList.contains('show-stores')&&!e.target.closest('#stores,#resources')&&
      (e.target.closest('#dock,.tabs,#menu-button')||matchMedia('(max-width:760px)').matches))stores(false);
  });
  document.addEventListener('keydown',e=>{if(e.key==='Escape'&&document.body.classList.contains('show-stores'))stores(false);});
  el('layers').onclick=e=>{
    const b=e.target.closest('[data-layer]');if(!b)return;
    map.layer=b.dataset.layer;
    for(const z of el('layers').children)z.setAttribute('aria-pressed',String(b===z));
    map.draw();
  };
  return {open,clearRoute,
    preview(r){
      open('route');foldOrder(false);route=r;map.previewPath=r.path;map.previewOrder=r;
      el('toast').hidden=true;refresh();
      requestAnimationFrame(()=>{if(route===r)map.frameOrder(r);});
    },
    fold(){main.classList.add('folded');},
    draw(s,tab){
      const h=owner(),k=kingdom(s,h),founding=s.phase==='founding';
      if(!k)return;
      const list=decisions(s,h);
      const title=el('house-title');
      if(title.textContent!==k.name){
        title.textContent=k.name.replace(/^House /,'');
        if(k.name.startsWith('House ')){
          const prefix=document.createElement('span');prefix.textContent='House ';title.prepend(prefix);
        }
        title.setAttribute('aria-label',k.name);
      }
      const emblem=el('house-emblem');
      if(emblem.dataset.house!==deviceId(k)){
        emblem.dataset.house=deviceId(k)||'';
        emblem.innerHTML=deviceId(k)==='ashen'?'':deviceIcon(k);
      }
      el('order-count').textContent=founding?'Founding':'Orders '+k.commands+'/'+commandLimit(s,h);
      el('queue-count').textContent=list.length||'';
      el('mail-count').textContent=list.filter(x=>x.kind==='talk').length||'';
      const dispatch=el('dispatch-bar');
      main.classList.toggle('founding',founding);
      dock.hidden=founding;
      if(founding){
        mode='';clearRoute();
        if(!s.founding.houses[h].founded){
          const t=s.tiles[map.selected];
          if(t)panel.querySelector('h2')?.insertAdjacentHTML('afterend','<div class="site"><label>Find a site<select id="site-style"><option value="">Any terrain</option>'+['lowland','woodland','highland','harbor','sandstone'].map(id=>'<option value="'+id+'">'+id[0].toUpperCase()+id.slice(1)+'</option>').join('')+'</select></label><button data-board="suggest">Find nearby site</button></div><strong class="architecture">'+cityStyle(s.tiles,t)+' architecture</strong>');
        }
      }
      if(founding&&el('site-style'))el('site-style').value=siteStyle;
      if(!founding)siteStyle='';
      if(route&&(route.turn!==s.turn||route.owner!==h))clearRoute();
      const custom=!!mode&&!founding;
      main.classList.toggle('custom-panel',custom);
      main.classList.toggle('reading-panel',!founding&&!route&&(custom||tab!=='land'));
      panel.dataset.view=mode||tab;
      main.classList.toggle('with-route',!!route);
      if(!route)foldOrder(false);
      tuck.hidden=!route;
      dispatch.hidden=mode!=='people';
      if(mode==='people'){
        panel.innerHTML='<h2>Royal council</h2><p><span class="inbox-hint">Choose a ruler for a private audience.</span></p><div class="inbox-links"><button data-board="tab" data-value="council"><i class="court-icon scales"></i>Houses &amp; trade</button><button data-board="tab" data-value="ledger"><i class="court-icon scroll"></i>Pledges</button><button data-board="tab" data-value="intelligence"><i class="court-icon spy"></i>Intelligence</button><button data-board="tab" data-value="realm"><i class="court-icon blades"></i>Generals</button></div>';
        panel.style.flex='0 0 auto';
      }else {
        panel.style.flex='';
        if(mode==='queue'){
          panel.innerHTML='<h2>Your decisions</h2>'+ (list.map(row=>'<button class="task" data-board="'+row.kind+'" data-value="'+esc(row.target)+'">'+(row.face?courtPortrait(s,row.face,'medallion'):'<i class="medallion '+row.kind+'"></i>')+'<span><b>'+esc(row.title)+'</b><small>'+esc(row.detail)+'</small></span>›</button>').join('')||'<p>No pending decisions.</p>')+
          '<div class="button-row"><button data-board="news">Developments</button><button data-board="tab" data-value="war-room">War Room</button><button data-board="tab" data-value="intelligence">Intel</button></div>';
        }else if(route){panel.innerHTML=marchCard(route,s);el('order-hint').hidden=true;}
        else if(tab==='land'&&!founding&&list.some(r=>r.kind==='decree'))panel.insertAdjacentHTML('beforeend','<button class="full" data-board="decree">Compare royal decrees</button>');
      }
      for(const b of dock.children)b.classList.toggle('lit',!main.classList.contains('folded')&&(mode?b.dataset.board===mode:tab===b.dataset.value));
    }
  };
}
