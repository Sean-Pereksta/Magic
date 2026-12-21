/* The same controls are available in the main hut and remote village overview. */
(()=>{
'use strict';
const orders=ATSVillageOrders,trade=ATSTrade,tabs=['Stockpile','Network','Raids'],goods=Object.keys(trade.goods);
const el=(tag,text,cls)=>{const x=document.createElement(tag);if(text!=null)x.textContent=text;if(cls)x.className=cls;return x};
const num=n=>Math.floor(n||0).toLocaleString('en-US');
function emblem(index){
 const e=el('span',null,'vo-icon');e.setAttribute('aria-hidden','true');
 e.style.backgroundPosition=(index%4*100/3)+'% '+(Math.floor(index/4)*50)+'%';return e;
}
function button(name,fn,primary=false){
 const b=el('button',name,'button'+(primary?' vc-go':''));b.type='button';b.onclick=fn;return b;
}
function select(title,options,value){
 const label=el('label',title),input=el('select');
 for(const [v,name] of Object.entries(options)){
  const o=el('option',name);o.value=v;o.selected=v===value;input.append(o);
 }
 label.append(input);return {label,input};
}
function check(title,value){
 const label=el('label',null,'vo-check'),input=el('input');input.type='checkbox';input.checked=!!value;
 label.append(input,el('span',title));return {label,input};
}
function number(title,value,min,max){
 const e=el('input');e.type='number';e.inputMode='numeric';e.step='1';e.min=min;e.max=max;e.value=value;
 e.setAttribute('aria-label',title);return e;
}
function group(name='vo-actions'){return el('div',null,name)}
function panel(tab,g,s,refresh,choose){
 const root=el('section',null,'vo-panel'),head=group('vo-head'),copy=group('vo-copy');
 const note=el('div',null,'vo-status');note.setAttribute('role','status');
 const show=(r,save=true)=>{
  if(r.ok&&save){
   refresh();
   const result=document.querySelector('.screen:not([hidden]) .vo-status');
   if(result){result.textContent=r.reason;result.tabIndex=-1;result.focus({preventScroll:true});result.scrollIntoView({block:'nearest'})}
  }else{note.textContent=r.reason;note.scrollIntoView({block:'nearest'})}
 };
 const title=(index,name,why)=>{
  copy.append(el('h3',name),el('p',why));head.append(emblem(index),copy);root.append(head,note);
 };
 if(tab==='Stockpile'){
  title(7,'Stockpile orders','Set the minimum to keep here. Gatherers and linked villages work toward these amounts. Set a goal to zero to release it.');
  const inputs={},grid=group('vo-inventory'),due=trade.incoming(g,s),presets=group(),actions=group();
  for(const [i,k] of goods.entries()){
   const label=el('label',null,'vo-good'),cap=trade.cap(g,s,k),target=s.stockpile?.[k]||0,n=trade.read(s,k);
   const name=trade.goods[k],input=number(name+' stockpile',Math.min(target,cap),0,cap);
   input.dataset.good=k;inputs[k]=input;
   const level=el('progress'),amount=el('span',num(n)+' / '+num(cap)+' stored'),remaining=el('span');
   level.setAttribute('aria-label',name+' reserve filled');
   const update=()=>{
    const need=input.valueAsNumber;level.max=Math.max(1,need||cap);level.value=n;
    remaining.textContent=!input.validity.valid?'Maximum '+num(cap):!need?'Usual reserve':need<=n?'Goal reached':num(need-n)+' needed';
    if(due[k])remaining.textContent+=' · '+num(due[k])+' inbound';
   };
   input.oninput=update;update();
   label.append(emblem(i),el('strong',name),amount,level,input,remaining);grid.append(label);
  }
  for(const [label,portion] of [['Half capacity',.5],['Three quarters',.75],['Fill stores',1],['Clear goals',0]]){
   presets.append(button(label,()=>{for(const k of goods){inputs[k].value=Math.floor(portion*trade.cap(g,s,k));inputs[k].oninput()}}));
  }
  actions.append(button('Save stockpile',()=>show(orders.stock(g,s,Object.fromEntries(goods.map(k=>[k,inputs[k].valueAsNumber])))),true),
   button('Manage network',()=>choose('Network')),button('Trade routes',()=>choose('Trade')));
  root.append(presets,grid,actions,el('p','Automatic building, training, forging and exports respect your reserve. Meals, family care, emergency repairs and direct orders can use it. Workshops gather local materials. Trade for the rest.'));
 }else if(tab==='Network'){
  const towns=g.settlements.filter(t=>t.population>0&&t.hp!==0),team=orders.scope(g,s);
  const partners=team?towns.filter(t=>orders.scope(g,t)===team):[],province=orders.province(g,s);
  title(8,'Village network','Link villages to share surpluses. Carriers serve urgent food needs first, then stockpiles and everyday requests. Your trade routes stay separate.');
  const controls=group(),status=group('vo-statline');
  status.append(el('strong',num(partners.length)+' linked here'),el('span',num(towns.length)+' inhabited'),
   el('span',num(towns.filter(t=>orders.trip(t)).length)+' caravans traveling'));
  function link(label,mode,primary=false){const b=button(label,()=>show(orders.network(g,s,mode)),primary);controls.append(b);return b}
  link('Link all villages','realm',true);
  const local=link('Link province ('+province.length+')','province');local.disabled=!province.includes(s);
  if(s.supplyScope){
   link(s.supplyPaused?'Resume deliveries':'Pause deliveries',s.supplyPaused?'resume':'pause');link('Leave network','leave');
  }else link('Join kingdom network','join');
  root.append(status,controls,el('p',s.supplyPaused?'Deliveries are paused here. Carriers already on the road will finish.':s.supplyScope==='province'&&!team?'Restore the regional seat to resume deliveries.':!s.supplyScope?'Link all includes every inhabited village, even a new outpost. Link a province through its Arch Governor.':s.supplyStatus||'Carriers check supply requests when play resumes.'));
  const rows=group('vo-roster');
  for(const t of [s,...towns.filter(t=>t!==s).sort((a,b)=>Math.hypot(a.x-s.x,a.y-s.y)-Math.hypot(b.x-s.x,b.y-s.y))]){
   const row=group('vo-town'),name=group('vo-copy'),ordersText=group('vo-copy'),m=orders.trip(t);
   const tag=t.supplyPaused?'Paused':orders.scope(g,t)==='realm'?'Kingdom':orders.scope(g,t)?'Province':'Independent';
   name.append(el('strong',t.name+(t===s?' · Here':'')),el('small',tag+' · '+num(t.population)+' residents'));
   const needs=trade.needs(g,t),requests=goods.filter(k=>needs[k]).map(k=>num(needs[k])+' '+trade.goods[k].toLowerCase());
   ordersText.append(el('span',requests.length?'Needs '+requests.join(' · '):'Stores supplied'),
    el('small',m?(m.returning?'Returning home':m.manifest+' to '+(g.settlement(m.targetId)?.name||'destination')):t.supplyRoute?.last||t.supplyStatus||''));
   row.append(emblem(11),name,ordersText);
   if(m&&!m.returning)row.append(button('Recall carriers',()=>show(orders.recall(g,t))));
   else if(!m&&t===s&&partners.length>1)row.append(button('Send surplus',()=>show(orders.distribute(g,s))));
   rows.append(row);
  }
  root.append(el('p','Link six villages of 100 residents each for 2,250 capacity. Each additional mature village adds 250 up to 3,000.'),rows,button('Set stockpile',()=>choose('Stockpile')));
 }else{
  const chief=g.apesById.get(s.governorId),m=orders.settings(s);
  title(9,'Governor authority','Your governor can plan local works and lead raids against scouted targets. Every party takes real residents and supplies.');
  if(!chief){root.append(button('Choose governor',()=>choose('Governor'),true));return root}
  const info=group('vo-statline'),pool=ATSFrontierGovernance.levy(g,s,m.allies,undefined,m.lead);
  info.append(el('strong',window.ATSLineage?.name?.(chief)||chief.name||'Governor'),el('span',pool.available+' available'),
   el('span',pool.local.guardsHome+' guards · '+pool.local.reserve+' required'),el('span',num(chief.ledVictories)+' raids won'));
  const mode=select('Raid authority',orders.modes,m.mode),aim=select('Preferred objective',orders.aims,m.aim);
  const limit=number('Raider limit',m.limit,4,m.allies?48:24),size=el('label','Raider limit'),fields=group('vo-fields');
  const lead=check('Governor leads in person (+1)',m.lead),allies=check('Muster chartered villages',m.allies),works=check('Plan public works',m.works);
  const region=pool.regionalAvailable;
  allies.input.disabled=!region&&!m.allies;
  allies.input.onchange=()=>{limit.max=allies.input.checked?48:24;limit.value=Math.min(+limit.value,+limit.max)};
  size.append(limit);fields.append(mode.label,aim.label,size,lead.label,allies.label,works.label);
  const help=el('p'),describe=()=>{
   help.textContent=({
    manual:'You approve every raid. The governor recommends a target.',
    cautious:'The governor may raid nearby outposts. Avoids cities and alarms, retreats at 62% readiness.',
    bold:'The governor may take greater risks, including fortified targets. Retreats at 40% readiness.'
   })[mode.input.value]+' Keep at least half the guards home. Public works allow farms, workshops, stores, cooking fires and lookouts.';
  };mode.input.onchange=describe;describe();
  const actions=group(),save=button('Save authority',()=>show(orders.empower(g,s,{mode:mode.input.value,aim:aim.input.value,
   limit:limit.valueAsNumber,lead:lead.input.checked,allies:allies.input.checked,works:works.input.checked})),true);
  actions.append(save,button('Choose a target',()=>choose('Frontier')));
  root.append(info,fields,help,actions);
  const plan=orders.recommend(g,s),outlook=group('vo-report');
  outlook.append(el('strong','Current orders'),el('p',plan.ok?plan.reason+' · '+num(plan.distance)+' away':plan.reason));
  if(s.publicWork&&m.works)outlook.append(el('p',s.publicWork));
  if(plan.ok)outlook.append(button('Dispatch recommended raid',()=>show(orders.dispatch(g,s)),true));
  if(s.raidDecision&&m.mode!=='manual')outlook.append(el('small','Last decision · '+s.raidDecision));
  root.append(outlook);
  for(const p of ATSFrontierGovernance.options(g,s).missions){
   const row=group('vo-report');row.append(el('strong',p.label),el('p',p.captain+' · '+p.phase+' · '+p.alive+' / '+p.total+' apes'));
   if(window.ATSRuler?.ready(g)&&window.ATS?.watchParty)row.append(button('Watch raid',()=>ATS.watchParty(p.id),true));
   row.append(button('Recall party',()=>show(ATSFrontierGovernance.recall(g,s,p.id))));root.append(row);
  }
  for(const p of (s.frontierPartyHistory||[]).slice(0,3))root.append(el('p',[p.label,p.captain,p.reason].filter(Boolean).join(' · ')));
 }
 return root;
}
window.ATSVillageOrderUI={tabs,panel,emblem};
})();
