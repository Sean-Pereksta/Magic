import { kingdom, sizeOf, commandLimit, findPath, alive } from './core.mjs';
import { openingActive, ROYAL_DECREES } from './opening.mjs';
import { armyArrivalTurns } from './movement-timing.mjs';
import { armyName } from './army-organization.mjs';
import { TERRAINS } from './data.mjs';
import { cityStyle } from './atlas.mjs';
import { foundingCheck } from './founding.mjs';

const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const el=id=>document.getElementById(id);
const faces=['wintermere','thornwall','sunspire','vesper','redharbor','ashen'];
const portrait=id=>'<i aria-hidden="true" class="medallion face-'+esc(id)+'"></i>';
const label=t=>t.name||TERRAINS[t.terrain].name+' · '+t.id;

export function decisions(s,owner){
  const list=[],k=kingdom(s,owner);
  if(s.phase==='founding'||s.outcome)return list;
  const row=(priority,title,detail,kind,target,face='')=>list.push({priority,title,detail,kind,target,face});
  for(const p of s.pledges||[])if(p.debtor===owner&&p.status==='pending'&&p.deadline<=s.turn+2){
    row(0,'Promise to '+kingdom(s,p.creditor).name,'Due turn '+p.deadline,'tab','ledger',p.creditor);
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
  const alone=['city','town','fort'].includes(origin.building)&&origin.owner===owner&&!s.armies.some(x=>x.owner===owner&&x.id!==id&&x.tile===a.tile);
  return {id,owner,turn:s.turn,from:a.tile,to,order,path:[a.tile,...path],
    title:armyName(a),count:sizeOf(a),destination:label(t),terrain:t.fog==='unknown'?'Unscouted':TERRAINS[t.terrain].name+(t.river?' · River':''),
    eta:turns===null?'Uncertain':turns===0?'This turn':'Turn '+(s.turn+turns),
    warning:alone?label(origin)+' will have no field army if you leave.':''};
}
function marchCard(r){
  const action=r.order==='attack'?'attack':'march';
  return '<span class="eyebrow">Army · '+r.count+' troops</span><h2>'+esc(r.title)+'</h2><h3>'+ (action==='attack'?'Attack ':'March to ')+esc(r.destination)+'</h3>'+
    '<div class="stat-grid"><span>Expected arrival</span><b>'+esc(r.eta)+'</b><span>Terrain</span><b>'+esc(r.terrain)+'</b><span>Build orders</span><b>Free</b></div>'+
    (r.warning?'<p class="risk">'+esc(r.warning)+'</p>':'')+
    '<button class="primary full" data-board="commit">Confirm '+action+'</button><button class="full" data-board="reroute">Change route</button>';
}
export function installTable({map,state,owner,select,talk,issue,commit,cancel,refresh,notify}){
  const main=document.querySelector('main'),panel=el('panel'),dock=el('dock'),decree=el('decree');
  let mode='',choice='',route=null,siteStyle='';
  panel.addEventListener('change',event=>{
    if(event.target.id==='site-style')siteStyle=event.target.value;
  });
  function open(next=''){
    mode=next;main.classList.remove('folded');
    if(mode!=='route')clearRoute();
    panel.scrollTop=0;
  }
  function clearRoute(){route=null;map.previewPath=null;if(mode==='route')mode='';map.draw();}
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
  el('stores').onclick=()=>{const on=document.body.classList.toggle('show-stores');el('stores').setAttribute('aria-expanded',String(on));};
  el('layers').onclick=e=>{
    const b=e.target.closest('[data-layer]');if(!b)return;
    map.layer=b.dataset.layer;
    for(const z of el('layers').children)z.setAttribute('aria-pressed',String(b===z));
    map.draw();
  };
  return {open,clearRoute,
    preview(r){open('route');route=r;map.previewPath=r.path;el('toast').hidden=true;refresh();},
    fold(){main.classList.add('folded');},
    draw(s,tab){
      const h=owner(),k=kingdom(s,h),founding=s.phase==='founding';
      if(!k)return;
      const list=decisions(s,h);
      el('house-title').textContent=k.name;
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
      dispatch.hidden=mode!=='people';
      if(mode==='people'){
        panel.innerHTML='<h2>Royal council</h2><p>Choose a ruler to open their correspondence.</p><div class="button-row"><button data-board="tab" data-value="council">All Houses &amp; trade</button><button data-board="tab" data-value="ledger">Pledges</button></div>';
        panel.style.flex='0 0 auto';
      }else {
        panel.style.flex='';
        if(mode==='queue'){
          panel.innerHTML='<h2>Your decisions</h2>'+ (list.map(row=>'<button class="task" data-board="'+row.kind+'" data-value="'+esc(row.target)+'">'+(row.face?portrait(row.face):'<i class="medallion '+row.kind+'"></i>')+'<span><b>'+esc(row.title)+'</b><small>'+esc(row.detail)+'</small></span>›</button>').join('')||'<p>No pending decisions.</p>')+
          '<div class="button-row"><button data-board="news">Developments</button><button data-board="tab" data-value="war-room">War Room</button><button data-board="tab" data-value="intelligence">Intel</button></div>';
        }else if(route){panel.innerHTML=marchCard(route);el('order-hint').hidden=true;}
        else if(tab==='land'&&!founding&&list.some(r=>r.kind==='decree'))panel.insertAdjacentHTML('beforeend','<button class="full" data-board="decree">Compare royal decrees</button>');
      }
      for(const b of dock.children)b.classList.toggle('lit',!main.classList.contains('folded')&&(mode?b.dataset.board===mode:tab===b.dataset.value));
    },
    portrait(id){el('ruler-mark').dataset.face=faces.includes(id)?id:'';}
  };
}
