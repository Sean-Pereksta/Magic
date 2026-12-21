/* Paused village orders, shared by the map overview and the local lodge. */
(() => {
 'use strict';
 const states = new WeakMap();
 const policyNames = { balanced:'Balanced watch', shelter:'Shelter first', reserve:'Strong reserve' };
 const phases = { warning:'Warning', assembly:'Assembling', march:'On the march', contest:'Contesting',
   return:'Returning home', returning:'Returning home', interlude:'Between chapters' };
 const sections = { defense:'Campaign & defense', parties:'Raids & expeditions', life:'Village life' };
 const membersPerPage = 6;
 function node(tag, text, className) {
  const e = document.createElement(tag);
  if (text != null) e.textContent = text;
  if (className) e.className = className;
  return e;
 }
 function click(label, action, className) {
  const b = node('button', label, className || 'button');
  b.type = 'button'; b.onclick = action;
  return b;
 }
 function select(title, rows, id, onChange) {
  const label = node('label',title), menu = node('select');
  menu.setAttribute('aria-label',title);
  for (const item of rows) {
   const option = node('option',item.label);
   option.value = String(item.id);
   menu.append(option);
  }
  if (id != null) menu.value = String(id);
  menu.disabled = !rows.length;
  menu.onchange = () => {
   const row = rows.find(item => String(item.id) === menu.value);
   if (row) onChange(row.id);
  };
  label.append(menu); return label;
 }
 function integerField(title, value, min, max, onChange) {
  const label = node('label',title), input = node('input');
  input.setAttribute('aria-label',title);
  input.type='number'; input.min=String(min); input.max=String(max); input.step='1'; input.value=String(value);
  input.onchange=()=>onChange(input.value === '' ? NaN : Number(input.value));
  label.append(input); return label;
 }
 function card(title) {
  const e=node('section',null,'fc-card'); e.append(node('h4',title)); return e;
 }
 function metric(box, title, value) {
  const e=node('div'); e.append(node('strong',String(value ?? 0)),node('span',title)); box.append(e);
 }
 function actionTime(seconds) {
  const n=Math.max(0,Math.ceil(seconds));
  return n<60?n+'s':Math.floor(n/60)+'m '+n%60+'s';
 }
 function title(value) {
  return String(value || '').replace(/[-_]/g,' ').replace(/^./,c=>c.toUpperCase());
 }
 function style() {
  if(document.getElementById('frontier-ui-style'))return;
  const css=node('style'); css.id='frontier-ui-style';
  css.textContent=`
   .fc{color:#eef4df;font:15px/1.45 system-ui;text-align:left;letter-spacing:normal}
   .fc *{box-sizing:border-box;min-width:0}
   .fc .fc-head{border-left:4px solid #ebc778;padding:3px 12px;margin:8px 0 14px}
   .fc h3,.fc h4,#build .fc h3,#build .fc h4{color:#ffe1a0;font:700 21px/1.25 Georgia,serif;text-transform:none;letter-spacing:normal;margin:0 0 9px}
   .fc h4,#build .fc h4{font-size:18px}
   .fc small,.fc .fc-sub{color:#b9d0c0;display:block;font:13px/1.4 system-ui}
   .fc nav,.fc .fc-row{display:flex;flex-wrap:wrap;align-items:center;gap:8px}
   .fc nav{margin:12px 0}
   .fc .button{min-height:42px;font:600 14px/1.2 system-ui;letter-spacing:0;text-transform:none}
   .fc button[aria-pressed=true],.fc .fc-primary{background:#f0ce81;color:#19271f}
   .fc .fc-card{border:1px solid #4a6556;background:#112924;border-radius:10px;padding:14px;margin:10px 0}
   .fc .fc-card p,#build .fc .fc-card p{margin:6px 0 10px;color:#d2dfd1}
   .fc .fc-fields{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(168px,100%),1fr));gap:6px 12px;align-items:end}
   .fc label{display:block}.fc select,.fc input:not([type=checkbox]){min-height:42px;width:100%}
   .fc .fc-metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(88px,1fr));gap:5px;margin:8px 0 14px}
   .fc .fc-metrics>div{background:#1c392f;border-radius:5px;padding:8px 10px}
   .fc .fc-metrics strong,.fc .fc-metrics span{display:block}
   .fc .fc-metrics strong{font-size:20px;color:#ffdd93}.fc .fc-metrics span{font:13px/1.3 system-ui}
   .fc progress{width:100%;height:12px;accent-color:#e2bc6a}
   .fc .fc-person{display:flex;align-items:center;gap:8px;padding:4px 0}
   .fc .fc-person input{width:20px;height:20px;min-height:0;margin:0}
   .fc .fc-person span{flex:1}.fc details{margin:10px 0}.fc summary{cursor:pointer;padding:5px 0;color:#f1d69d}
   .fc .fc-mission{padding:9px 0;border-top:1px solid #3c594c;display:flex;flex-wrap:wrap;align-items:center;gap:8px}
   .fc .fc-mission>div{flex:1 1 150px}.fc .fc-msg{color:#ffdc94;font-weight:600}
   .fc .fc-msg:empty{display:none}.fc .fc-msg:focus{outline:none}
  `; document.head.append(css);
 }
 function choice(st, property, items) {
  const current=items.find(item=>String(item.id)===String(st[property]));
  st[property]=current?.id ?? items[0]?.id ?? null;
  return st[property];
 }
 function approved(n,min,max){return Number.isSafeInteger(n)&&n>=min&&n<=max;}
 function partyPanel(g,s,st,draw,commit,choose,root) {
  const api=window.ATSFrontierGovernance, o=api.options(g,s,{includeAllies:!!st.allies,lead:!!st.lead});
  const regional=!!(o.regionalAvailable && st.allies);
  const people=o.candidates||[], targets=o.targets||[];
  if(o.missions?.length) {
   const active=card('Parties in the field');
   for(const m of o.missions) {
    const row=node('div',null,'fc-mission'), copy=node('div');
    copy.append(node('strong',m.label),node('small',[title(m.phase),m.alive+' / '+m.total+' members',m.captain].filter(Boolean).join(' · ')));
    const recall=click('Recall party',()=>commit(()=>api.recall(g,s,m.id),'Party recalled.'));
    recall.disabled=['return','returning','debrief','Returning home','Reporting at the gate'].includes(m.phase);
    row.append(copy,recall); active.append(row);
   }
   root.append(active);
  }
  if(s.governorId==null) {
   const box=card('Governor appointment');
   box.append(node('p','Appoint a governor to assemble and dispatch a party.'),click('Choose governor',()=>choose('Governor')));
   root.append(box);
  } else {
   const box=card('Dispatch a party'), fields=node('div',null,'fc-fields');
   if(o.regionalAvailable){
    const scope=node('label',null,'fc-person'), checkbox=node('input');
    checkbox.type='checkbox';checkbox.checked=regional;
    checkbox.onchange=()=>{st.allies=checkbox.checked;st.members.clear();st.captain=null;draw()};
    scope.append(checkbox,node('span','Include chartered villages'));box.append(scope);
   }
   const objectives=(o.objectives||[]).filter(item=>targets.some(t=>t.kinds.includes(item.id)));
   choice(st,'kind',objectives);
   const destinations=targets.filter(t=>t.kinds.includes(st.kind));
   choice(st,'target',destinations);
   const auto=st.pickMode!=='named';
   const filtered=people.filter(p=>st.members.has(p.id));
   const eligibleCaptains=auto?people:filtered;
   choice(st,'captain',eligibleCaptains);
   const max=Math.max(0,Math.min(regional?48:24,Number(o.available)||0,people.length));
   if(st.count===undefined)st.count=Math.max(1,Math.min(4,max));
   fields.append(select('Objective',objectives,st.kind,value=>{st.kind=value;draw()}),
    select('Destination',destinations,st.target,value=>{st.target=value}),
    select('Party selection',[{id:'auto',label:'Choose by availability'},{id:'named',label:'Select individual apes'}],auto?'auto':'named',v=>{st.pickMode=v;draw()}));
   box.append(fields);
   const membersBox=node('div');
   if(!auto) {
    const roster=card('Choose members');
    const search=node('input'); search.type='search';search.value=st.query||'';search.placeholder='Search names';search.setAttribute('aria-label','Search eligible apes');
    const rows=node('div'), pagination=node('div',null,'fc-row');
    const list=()=>{
     const q=(st.query||'').toLowerCase();
     const matches=people.filter(p=>String(p.label).toLowerCase().includes(q));
     const pages=Math.max(1,Math.ceil(matches.length/membersPerPage));
     st.page=Math.max(0,Math.min(st.page||0,pages-1));
     rows.replaceChildren();pagination.replaceChildren();
     if(!matches.length)rows.append(node('small','No matching apes available.'));
     for(const p of matches.slice(st.page*membersPerPage,(st.page+1)*membersPerPage)) {
      const label=node('label',null,'fc-person'), check=node('input');
      check.type='checkbox';check.checked=st.members.has(p.id);
      check.onchange=()=>{if(check.checked)st.members.add(p.id);else st.members.delete(p.id);draw()};
      label.append(check,node('span',p.label+(p.guard?' · Guard':'')));rows.append(label);
     }
     if(pages>1) {
      const prev=click('Previous',()=>{st.page--;list()}), next=click('Next',()=>{st.page++;list()});
      prev.disabled=!st.page;next.disabled=st.page===pages-1;pagination.append(prev,node('small',(st.page+1)+' / '+pages),next);
     }
    };
    search.oninput=()=>{st.query=search.value;st.page=0;list()};
    roster.append(search,rows,pagination);list();membersBox.append(roster);
   }
   box.append(membersBox);
   const leadRow=node('label',null,'fc-person'),lead=node('input');
   lead.type='checkbox';lead.checked=!!st.lead;lead.onchange=()=>{st.lead=lead.checked;draw()};
   leadRow.append(lead,node('span','Governor leads in person · adds one member and travel rations'));box.append(leadRow);
   const assignment=node('div',null,'fc-fields');
   if(auto) assignment.append(integerField('Party size',st.count,1,Math.max(1,max),n=>{st.count=n;update()}));
   assignment.append(select(st.lead?'Second in command':'Captain',eligibleCaptains,st.captain,v=>{st.captain=v;update()}));box.append(assignment);
   const reserve=Number(o.reserve)||0, guards=Number(o.guardsHome)||0;
   const details=node('details'), rules=node('div',null,'fc-fields');
   details.open=!!st.rules; details.ontoggle=()=>{st.rules=details.open};
   const durations=[1,2,5,10,20,30,60].map(n=>({id:n*60,label:n+' minute'+(n===1?'':'s')}));
   const readiness=[.25,.4,.5,.7,.85].map(v=>({id:v,label:Math.round(v*100)+'% readiness'}));
   rules.append(select('Maximum time away',durations,st.maxAway??600,v=>{st.maxAway=v}),
    select('Return at or below',readiness,st.readiness??.4,v=>{st.readiness=v}));
   details.append(node('summary','Return conditions'),rules);
   const note=node('p'), send=click('Dispatch party',()=>{
    const chosen=people.filter(p=>st.members.has(p.id));
    const order={kind:st.kind,targetId:st.target,captainId:st.captain,count:auto?st.count:chosen.length,
     maxAway:st.maxAway??600,readiness:st.readiness??.4};
    if(!auto)order.memberIds=chosen.map(p=>p.id);
    if(st.lead)order.lead=true;
    if(regional)order.includeAllies=true;
    commit(()=>api.send(g,s,order),'Governor called the party to muster.');
   },'button fc-primary');
   function update(){
    const count=auto?st.count:filtered.length,selectedGuards=filtered.filter(p=>p.guard).length;
    const donorIssue=!auto&&regional&&(o.guardLimits||[]).some(limit=>{
     const selected=filtered.filter(p=>p.villageId===limit.villageId);
     return selected.length>limit.maxMembers||selected.filter(p=>p.guard).length>limit.spare;
    });
    send.disabled=st.kind==null||st.target==null||st.captain==null||!approved(count,1,max)||
      donorIssue||(!auto&&!regional&&selectedGuards>Math.max(0,guards-reserve));
    const stat=auto?(approved(count,1,max)?count:0):count;
    note.textContent=stat+' selected · '+max+' available for dispatch · '+guards+' guards home · '+reserve+' required at home.';
    if(!objectives.length)note.textContent='No destinations currently qualify for a new objective.';
    else if(!auto&&!regional&&selectedGuards>Math.max(0,guards-reserve))note.textContent+=' Keep more guards at home.';
    if(regional)note.textContent+=' Each contributing village keeps its own guard reserve.';
    if(donorIssue)note.textContent+=' Reduce the number selected from the same village.';
   }
   box.append(details,note,send);update();root.append(box);
  }
  if(o.history?.length){
   const box=card('Recent returns');
   for(const entry of o.history.slice(0,4))box.append(node('p',entry.label+(entry.reason?' · '+title(entry.reason):'')));
   root.append(box);
  }
 }

 function defensePanel(g,s,st,draw,commit,choose,root) {
  const war=window.ATSFrontierWar, gov=window.ATSFrontierGovernance;
  const data=war.summary(g,s), c=data.campaign;
  const forecast=card('Human campaign');
  if(c){
   forecast.append(node('strong',c.city+' · '+c.banner),node('p',(phases[c.phase]||title(c.phase))+' · Chapter '+c.chapter+' of '+c.chapters));
   forecast.append(node('p',[c.objective,c.target].filter(Boolean).join(' — ')));
   if(c.progress!=null && ['contest','contesting'].includes(c.phase)){
    const meter=node('progress');meter.max=1;meter.value=c.progress;meter.setAttribute('aria-label','Human control of the objective');
    forecast.append(meter,node('small',Math.round(c.progress*100)+'% human control'));
   }
   const extra=[];
   if(typeof c.active==='number')extra.push(c.active+' human marchers');
   if(Number.isFinite(c.seconds))extra.push(actionTime(c.seconds)+' remaining');
   if(extra.length)forecast.append(node('small',extra.join(' · ')));
  }else forecast.append(node('p','No human campaign reported against this village.'));
  root.append(forecast);
  const watch=card('Village defense'), counts=node('div',null,'fc-metrics');
  for(const [key,label] of [['gate','At the gate'],['reserve','Plaza reserve'],['shelter','Shelter escort'],['aid','Allied aid']])metric(counts,label,data.defense?.[key]);
  if(data.defense?.reinforce)metric(counts,'At the objective',data.defense.reinforce);
  watch.append(counts);
  watch.append(select('Defense policy',(data.policies||Object.keys(policyNames)).map(id=>({id,label:policyNames[id]||title(id)})),data.policy,
   v=>commit(()=>war.policy(g,s,v),'Defense policy updated.')));
  const actions=node('div',null,'fc-row');
  if(data.canReinforce)actions.append(click('Send plaza reserve',()=>commit(()=>war.reinforce(g,s),'Reserve ordered to the objective.')));
  if(data.canAid)actions.append(click('Request regional aid',()=>commit(()=>war.requestAid(g,s),'Aid requested from linked villages.')));
  if(actions.childNodes.length)watch.append(actions);
  if(data.claims?.length) {
   watch.append(node('p','Claimed objectives · '+data.claims.map(a=>title(a.objective)).join(', ')));
   if(data.canReclaim)watch.append(click('Raise village standard',()=>commit(()=>war.reclaim(g,s),'Village standard restored.')));
   else watch.append(node('small','Clear and hold the claimed marker to raise the village standard.'));
  }
  root.append(watch);
  const o=gov.options(g,s), limits=card('Home guard');
  let requested=o.reserve;
  const minimum=Number(o.minReserve)||0, ceiling=Math.max(minimum,Number(o.guardsHome)||0,Number(o.reserve)||0);
  const save=click('Set home reserve',()=>commit(()=>gov.setReserve(g,s,requested),'Home reserve updated.'));
  const input=integerField('Guards to retain',o.reserve??minimum,minimum,ceiling,n=>{requested=n;save.disabled=!approved(n,minimum,ceiling)||n===o.reserve});
  save.disabled=true;
  limits.append(node('p',minimum+' minimum · '+(o.guardsHome||0)+' guards currently at home.'),input,save);
  root.append(limits);
 }

 function lifePanel(g,s,root) {
  const region=window.ATSFrontierLand.at(g.world,s.x,s.y);
  const home=card(region?.name || window.ATSHabitats?.label(g.world,s.x,s.y) || 'Local habitat');
  if(region)home.append(node('p',[region.specialty&&'Local material · '+title(region.specialty),region.adventure].filter(Boolean).join('. ')));
  const life=window.ATSFrontierLife.overview(g,s);
  if(life.alarm)home.append(node('strong','Leisure paused during the alarm.'));
  else {
   const counts=node('div',null,'fc-metrics');metric(counts,'At leisure',life.resting);metric(counts,'Going to rest',life.heading);
   home.append(counts,node('p',life.activity || region?.leisure || 'Village leisure'),
    node('small',actionTime(life.secondsLeft||0)+' until the next shift.'));
  }
  root.append(home);
  const cities=card('Discovered human cities');
  const cell=g.world.revealCellSize||192;
  const discovered=Array.from(g.world.sites.values()).filter(site=>site.city && (site.known||site.cleared||
   g.world.discovered?.has(Math.floor(site.x/cell)+','+Math.floor(site.y/cell))));
  discovered.sort((a,b)=>Math.hypot(s.x-a.x,s.y-a.y)-Math.hypot(s.x-b.x,s.y-b.y));
  if(!discovered.length)cities.append(node('p','Explore a human city to reveal its districts.'));
  for(const site of discovered) {
   const details=node('details'), districts=site.districts||[];
   details.append(node('summary',site.name+' · '+districts.length+' districts'));
   const theme=window.ATSFrontierLand.themes[site.frontierKey];
   if(theme)details.append(node('p',[theme.name,title(site.frontierSize),site.frontierBanner].filter(Boolean).join(' · ')));
   const defenses=window.ATSCityIntel?.defenseReport?.(g,site);
   if(defenses)details.append(node('p',defenses));
   details.append(node('small',districts.map(d=>d.name).join(' · ')));cities.append(details);
  }
  root.append(cities);
 }

 function panel(g,s,refresh,choose) {
  style();
  let st=states.get(s);
  if(!st){st={section:'defense',members:new Set()};states.set(s,st)}
  const root=node('section',null,'fc');root.setAttribute('aria-label',s.name+' frontier orders');
  const feedback=node('p',null,'fc-msg');feedback.setAttribute('role','status');feedback.tabIndex=-1;
  function commit(action,fallback) {
   const result=action();
   st.message=result?.reason||fallback;
   feedback.textContent=st.message;
   if(result?.ok===false){feedback.focus({preventScroll:true});return}
   refresh();
  }
  const tabs=node('nav');tabs.setAttribute('aria-label','Frontier sections');
  const head=node('div',null,'fc-head');
  head.append(node('h3','Frontier orders'),node('span',s.name,'fc-sub'));
  const body=node('div');
  const draw=()=>{
   tabs.replaceChildren();body.replaceChildren();feedback.textContent=st.message||'';
   for(const [key,label] of Object.entries(sections)){
    const b=click(label,()=>{st.section=key;st.message='';draw();tabs.querySelector('[aria-pressed=true]')?.focus({preventScroll:true})});
    b.setAttribute('aria-pressed',String(key===st.section));tabs.append(b);
   }
   if(st.section==='parties')partyPanel(g,s,st,draw,commit,choose,body);
   else if(st.section==='life')lifePanel(g,s,body);
   else defensePanel(g,s,st,draw,commit,choose,body);
  };
  root.append(head,tabs,feedback,body);draw();return root;
 }
 window.ATSFrontierUI={panel};
})();
