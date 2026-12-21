/* Both village screens use the same decisions and saved settlement orders. */
(()=>{
'use strict';
const priorities = [
 ['auto','Adaptive','Balance housing, supplies and guards.'],
 ['growth','Growth','Plan homes early and feed new families.'],
 ['supply','Supply','Send more residents to gather food.'],
 ['defense','Defense','Favor guards and collect timber.'],
 ['industry','Industry','Gather timber and establish a workshop.']
];
const name = a => window.ATSLineage?.name(a) || a.name || a.species;
const rank = a => a.champion ? 'Champion' : a.general ? 'General' : a.veteran ? 'Veteran' : 'Training level '+a.trainingLevel;
const leader = (g,s) => g.apesById.get(s.governorId);
function el(tag,cls='',text=''){
 const node=document.createElement(tag);
 node.className=cls;
 node.textContent=text;
 return node;
}
function button(label,action,cls=''){
 const b=el('button',cls,label);
 b.type='button';
 b.onclick=action;
 return b;
}
function picture(id){
 const image=el('img','gov-art');
 image.alt='';
 image.src=ATSVisualAssets.get('governor-'+id).src;
 return image;
}
function portrait(a){
 if(!a)return picture('auto');
 const canvas=el('canvas','gov-art');
 canvas.width=canvas.height=128;
 canvas.setAttribute('aria-hidden','true');
 const sheet=ATSOutfitArt.marchFor(a);
 if(!sheet.startsWith('armor-')&&window.ATSProvinceArt?.portrait(canvas.getContext('2d'),a.species,64,64,60))return canvas;
 const frame=ATSVisualAssets.manifest.characters.frames[sheet]['0:0'];
 const paint=image=>{
  if(!image)return;
  const c=canvas.getContext('2d');
  c.clearRect(0,0,128,128);
  c.drawImage(image,frame.x,frame.y,frame.w,frame.h,-21,-6,170,170);
 };
 const id='characters-'+sheet,image=ATSVisualAssets.get(id);
 if(image)paint(image);
 else ATSVisualAssets.preload([id]).then(([im])=>paint(im));
 return canvas;
}
function summary(g,s,open){
 const a=leader(g,s),status=ATSCities.governorStatus(g,s);
 const b=button('',open,'gov-summary');
 const copy=el('span');
 copy.append(el('strong','',a?(s.archGovernorId===a.id?'Arch Governor ':'Governor ')+name(a):'Appoint a governor'),
  el('span','',a?status.title:'Delegate village work, defenses and armor production.'));
 b.append(portrait(a),copy,el('b','','Manage ›'));
 return b;
}
function select(label,items,current,change){
 const field=el('label','',label),menu=el('select');
 for(const [id,title] of items)menu.add(new Option(title,id,false,String(current)===String(id)));
 menu.onchange=()=>change(menu.value);
 field.append(menu);
 return field;
}
function candidates(g,s,a,appoint){
 const box=el('section','gov-candidates');
 const people=ATSCities.eligible(g,s).filter(p=>p!==a);
 box.append(el('h3','','Choose a resident'));
 if(!people.length){
  box.append(el('p','','Train a resident to level 2 or settle a veteran, general or champion. Candidates must be home and free of company orders.'));
  return box;
 }
 const search=el('input');
 search.type='search';search.placeholder='Find by name, species or rank';
 search.setAttribute('aria-label','Find a governor');
 const grid=el('div','gov-people'),pages=el('div','gov-pages');
 let start=0;
 function draw(){
  const query=search.value.trim().toLowerCase();
  const matches=people.filter(p=>[name(p),p.species,rank(p)].join(' ').toLowerCase().includes(query));
  grid.replaceChildren();pages.replaceChildren();
  if(!matches.length)grid.append(el('span','','No matching residents.'));
  for(const p of matches.slice(start,start+6)){
   const card=button('',()=>appoint(p.id),'gov-person'),copy=el('span');
   copy.append(el('strong','',name(p)),el('small','',p.species+' · '+rank(p)),el('b','','Appoint'));
   card.append(portrait(p),copy);grid.append(card);
  }
  if(matches.length>6){
   const prev=button('Previous',()=>{start-=6;draw()}),next=button('Next',()=>{start+=6;draw()});
   prev.disabled=start===0;next.disabled=start+6>=matches.length;
   pages.append(prev,el('span','',(start+1)+'–'+Math.min(start+6,matches.length)+' of '+matches.length),next);
  }
 }
 search.oninput=()=>{start=0;draw()};
 if(people.length>6)box.append(search);
 box.append(grid,pages);draw();
 return box;
}
function workforce(g,s){
 const roles=new Map(),people=g.settlementMembers.get(s.id)||[];
 for(const a of people){
  if(a.hp<=0)continue;
  const role=a.state==='young'?'Young':a.kingdomMission?'Traveling':a.job||'Unassigned';
  roles.set(role,(roles.get(role)||0)+1);
 }
 const box=el('section','gov-work'),bar=el('div','gov-bar'),key=el('div','gov-key');
 const colors=['#82cfa1','#edbd68','#78bce4','#db9080','#bbb0ee','#d2da83','#79cecc'];
 box.append(el('h3','','Resident assignments'),bar,key);
 let index=0;
 for(const [job,count] of [...roles].sort((a,b)=>b[1]-a[1])){
  const color=colors[index++%colors.length],part=el('span'),label=el('span','',job+' · '+count);
  part.style.flex=String(count);part.style.background=color;label.style.borderColor=color;
  bar.append(part);key.append(label);
 }
 if(!roles.size)box.append(el('span','','No residents here.'));
 return box;
}
function orders(g,s,a,change,open){
 const grid=el('div','gov-orders');
 function card(id,title,tab){
  const box=el('section','gov-order'),head=el('div','gov-row');
  head.append(picture(id),el('strong','',title),button('Details ›',()=>open(tab)));
  head.lastChild.setAttribute('aria-label',title+' details');
  box.append(head);grid.append(box);return box;
 }
 const walls=card('defense','Walls and guards','Defense'),policy=g.colonies.wallPolicy(s);
 walls.append(select('Wall plan',[['manual','Village planning'],['maintain','Maintain walls'],['ring','Complete one perimeter'],['expand','Expand with the village']],policy.mode,
  mode=>change(g.colonies.setWallPolicy(s,{mode}))),
  select('Minimum guard share',[[0,'Village default'],[.25,'25% of adults'],[.4,'40% of adults']],s.realmGuard||0,value=>{
   s.realmGuard=Number(value);s._jobsAt=s._garrisonAt=0;change();
  }),el('small','',g.colonies.wallStatus(s)+' Guard minimums apply from eight adults.'));
 const forge=card('industry','Armor forge','Forge'),plans=ATSRegalia.production;
 forge.append(select('Governor production',[['','Manual orders only'],...Object.entries(plans).map(([id,p])=>[id,p.name])],s.forge?.policy||'',id=>{
  ATSRegalia.setPolicy(s,id);change();
 }));
 const f=s.forge,plan=plans[f?.order?.id||f?.policy];
 if(plan){
  const progress=el('progress');progress.max=plan.seconds;progress.value=f.active===(f.order?.id||f.policy)?f.progress:0;
  progress.setAttribute('aria-label',plan.name+' fitting');
  forge.append(el('small','',plan.name+(f.order?' · '+f.order.left+' ordered':'')),progress);
 }
 forge.append(el('small','',!a&&f?.policy?'Appoint a governor to automate fittings.':f?.status||'Staff a workshop to gather regional materials. Fitting unlocks at Warlord.'));
 const trade=card('supply','Trade and reserves','Trade');
 trade.append(select('Regular deliveries',[['','Off'],...g.settlements.filter(t=>t!==s&&t.population).map(t=>[t.id,t.name])],s.routeTo??'',id=>{
  s.routeTo=g.settlements.find(t=>String(t.id)===id)?.id??null;
  s.routeStatus=s.routeTo?'Preparing route':'';s.nextTrade=0;change();
 }),select('Food kept per resident for trade',[1.5,3,5].map(n=>[n,n+' food']),s.realmReserve||1.5,value=>{
  s.realmReserve=Number(value);change();
 }),el('small','',s.routeStatus||'Regular deliveries send surplus supplies every 90 seconds when safe.'));
 return grid;
}
// Reuse the same charter editor in the village lodge and on the strategic map.
function provincePanel(g,s,refresh,local=false,regions=ATSRegions.overview(g)){
 const R=ATSRegions,F=ATSRegionalForces,seat=R.capital(g,s);
 const root=el('div','province-council'),box=el('div',local?'':'rv-card');
 const error=el('small','gov-error');
 error.setAttribute('role','status');
 const label=t=>t.name+' · '+t.population;
 const note=text=>el('small','rv-note',text);
 const describe=p=>p.name+' · '+p.policy;
 function run(fn){
  const result=fn();
  if(!result.ok){error.textContent=result.reason;return}
  refresh(result.reason);
 }
 function action(parent,title,fn,cls=''){
  const b=button(title,()=>run(fn),cls);parent.append(b);return b;
 }
 function choice(parent,title,options,verb,fn){
  if(!options.length)return;
  const field=select(title,options,options[0][0],()=>{});
  parent.append(field);
  action(parent,verb,()=>fn(field.querySelector('select').value),'primary');
 }
 function group(parent,title){
  const d=el('details');d.append(el('summary','',title));parent.append(d);return d;
 }
 function hallStatus(t){
  const hall=R.hall(g,t);
  if(hall.built){box.append(note('Government Hall complete'));return true}
  if(hall.queued)box.append(note('Government Hall under construction'));
  else{
   const b=action(box,'Build Government Hall · 180 timber and 160 food',()=>R.build(g,t));
   b.disabled=!hall.available;
   if(hall.reason)box.append(note(hall.reason));
  }
  return false;
 }
 root.append(box,error);
 if(!seat){
  const chief=leader(g,s);
  box.append(el('strong','',s.name+' · Independent'),
   note('Each province needs a governor, a Government Hall and two villages of at least 100 residents each.'));
  if(!local&&!chief){
   const people=ATSCities.eligible(g,s);
   if(people.length)choice(box,'Local governor',people.map(a=>[a.id,name(a)+' · '+rank(a)]),'Appoint governor',id=>ATSCities.appoint(g,s,id));
   else if(s.leadershipCourse)box.append(note('Leadership training · '+Math.ceil(s.leadershipCourse.remaining)+'s remaining'));
   else{
    const residents=R.candidates(g,s);
    if(residents.length)choice(box,'Train a governor · 90s',residents.map(a=>[a.id,name(a)]),
     'Train · 150 timber and 200 food',id=>R.train(g,s,id));
    else box.append(note('A qualified adult must be available at home.'));
   }
  }
  if(chief)box.append(note('Governor '+name(chief)));
  if(s.population<100)box.append(note(s.population+' / 100 residents'));
  else{
   if(hallStatus(s)&&chief){
    const options=R.choices(g,s);
    if(!options.length)box.append(note('A second independent village needs 100 residents to join.'));
    choice(box,'First member village',options.map(t=>[t.id,label(t)]),'Promote to Arch Governor',id=>R.promote(g,s,id));
   }
   const choices=regions.filter(p=>R.ready(g,p.seat));
   choice(box,'Existing province',choices.map(p=>[p.seat.id,describe(p)]),'Join province',
    id=>R.attach(g,choices.find(p=>String(p.seat.id)===id).seat,s.id));
  }
  return root;
 }
 const p=regions.find(x=>x.seat===seat),role=R.mandate(seat);
 const heading=el('strong','',p.name);
 heading.style.color=p.color;
 box.append(heading,note('Arch Governor '+(p.governor?name(p.governor):'unavailable')+' · '+seat.name),
  note(p.status+' · '+p.active.length+' of '+p.members.length+' towns active'));
 if(!p.active.length)box.append(note('Active provinces require a leader, a hall and two towns of 100 or more.'));
 if(!R.standing(seat))hallStatus(seat);
 box.append(select('Arch Governor role',Object.entries(R.policies).map(([id,v])=>[id,v.label]),role,
  id=>run(()=>R.setPolicy(g,seat,id))),note(R.policies[role].detail),
  note('Active towns also gain 20% faster production and construction.'));
 const roster=group(box,'Member villages · '+p.members.length);
 for(const town of p.members){
  const row=el('div','gov-member');
  row.append(el('span','',label(town)+(town===seat?' · Seat':'')+(p.active.includes(town)?'':' · Paused')));
  if(town!==seat){
   const others=regions.filter(q=>q!==p&&town.population>=100&&R.ready(g,q.seat));
   choice(row,'Move '+town.name+' to',others.map(q=>[q.seat.id,describe(q)]),'Transfer village',id=>R.transfer(g,seat,town.id,id));
   if(p.active.length===2&&p.active.includes(town))row.append(note('Removing this town pauses the province.'));
   action(row,'Release '+town.name,()=>R.detach(g,seat,town.id));
  }
  roster.append(row);
 }
 choice(roster,'Independent village',R.choices(g,seat).map(t=>[t.id,label(t)]),'Add village',id=>R.attach(g,seat,id));
 const charter=group(box,'Succession and charter'),people=R.deputies(g,seat);
 const deputy=seat.archDeputyId;
 const options=[['','No deputy'],...people.map(a=>[a.id,name(a)+' · '+rank(a)])];
 if(deputy!=null&&!people.some(a=>a.id===deputy))options.push([deputy,'Deputy unavailable']);
 charter.append(select('Deputy',options,deputy??'',id=>run(()=>R.nominate(g,seat,id))),
  note('If the Arch Governor falls, an available deputy at home inherits the province. Otherwise the villages become independent.'));
 const title=el('label','','Province name'),input=el('input');
 input.type='text';input.maxLength=28;input.value=p.name;
 title.append(input);charter.append(title);
 action(charter,'Rename province',()=>R.rename(g,seat,input.value));
 action(group(charter,'End regional rule'),'Confirm dissolution',()=>R.dissolve(g,seat));
 if(!local){
  const forces=group(box,'Regional expedition');
  forces.append(note(F.status(g,seat)));
  if(seat.regionalExpedition)action(forces,'Recall expedition',()=>F.recall(g,seat));
  else if(p.active.length)choice(forces,'Destination',F.targets(g,seat).map(t=>[t.id,t.label]),'Send Arch Governor',id=>F.send(g,seat,id));
 }
 return root;
}
ATSRegions.panel=function(g,s,refresh,context={}){
 const regions=ATSRegions.overview(g),root=provincePanel(g,s,refresh,false,regions),others=regions.filter(p=>p.seat!==s);
 if(others.length&&context.seat){
  const list=el('section','rv-list');
  for(const p of others){
   const b=button('',()=>context.seat(p.seat),'rv-entry');
   const title=el('strong','',p.name+' · '+p.policy);
   title.style.color=p.color;
   const status=p.active.length?p.active.length+' active towns':p.status;
   b.append(title,el('span','',p.seat.name+' · '+status));
   list.append(b);
  }
  root.append(el('h4','','Regional seats'),list);
 }
 return root;
};
function leadership(g,s,change){
 const R=ATSRegions,F=ATSRegionalForces,seat=R.capital(g,s);
 const grid=el('div','gov-orders gov-leadership');
 function section(title,art){
  const box=el('section','gov-order'),head=el('div','gov-row');
  head.append(picture(art),el('strong','',title));
  box.append(head);grid.append(box);return box;
 }
 function action(box,label,fn){
  const message=el('small','gov-error');
  message.setAttribute('role','status');
  box.append(button(label,()=>{
   const result=fn();
   if(result?.ok===false){message.textContent=result.reason;return}
   change(result);
  }),message);
 }
 function choose(box,label,items,verb,fn){
  if(!items.length)return;
  const field=select(label,items,items[0][0],()=>{});
  box.append(field);
  action(box,verb,()=>fn(items[field.querySelector('select').selectedIndex][0]));
 }
 const school=section('Governor training','growth');
 if(s.leadershipCourse){
  const trainee=g.apesById.get(s.leadershipCourse.id);
  school.append(el('strong','',trainee?name(trainee):'Resident in training'),
   el('small','',Math.ceil(s.leadershipCourse.remaining)+' seconds left. Appoint the graduate from the resident list.'));
 }else{
  const people=R.candidates(g,s);
  school.append(el('small','','Train one adult to level 2 for 150 timber and 200 food. After 90 seconds they qualify for appointment.'));
  if(!people.length)school.append(el('small','','No unqualified adults are available at home.'));
  choose(school,'Resident',people.map(p=>[p.id,name(p)+' · '+rank(p)]),'Start training',id=>R.train(g,s,id));
 }
 const council=section('Regional government','auto');
 council.append(provincePanel(g,s,()=>change(),true));
 const command=section('Defense and expeditions','defense');
 command.append(el('small','','Governors rally defenders when attacked. Large attacks can draw reinforcements from active member villages.'),
  el('strong','',F.status(g,s)));
 if(seat===s){
  if(s.regionalExpedition)action(command,'Recall expedition',()=>F.recall(g,s));
  else choose(command,'Expedition destination',F.targets(g,s).map(t=>[t.id,t.label]),'Send Arch Governor',id=>F.send(g,s,id));
 }
 return grid;
}
function panel(g,s,refresh,open){
 const root=el('section','gov'),a=leader(g,s),status=ATSCities.governorStatus(g,s);
 root.setAttribute('aria-label','Governor of '+s.name);
 const notice=el('div','gov-message');notice.setAttribute('role','status');
 function change(result){
  if(result?.ok===false){notice.textContent=result.reason;return}
  const screen=root.closest('#overview,#build');
  const active=document.activeElement;
  const index=[...root.querySelectorAll('select')].indexOf(active);
  refresh();
  const next=screen?.querySelector('.gov');
  if(!next)return;
  const target=index>=0?next.querySelectorAll('select')[index]:next.querySelector('.gov-choice[aria-pressed=true]');
  target?.focus({preventScroll:true});
 }
 const hero=el('div','gov-hero'),copy=el('div','gov-copy'),actions=el('div','gov-actions');
 const picker=candidates(g,s,a,id=>change(ATSCities.appoint(g,s,id)));
 picker.hidden=!!a;
 copy.append(el('small','gov-kicker',s.name+(a&&s.archGovernorId===a.id?'  /  Arch Governor':'  /  Governor')),el('strong','',a?name(a):'Choose a governor'),
  el('span','',a?rank(a)+' · Construction runs 10% faster':'A governor stays home, plans work and speeds construction by 10%.'));
 if(a){
  if(s.archGovernorId===a.id)copy.append(el('small','','Replacing or dismissing the Arch Governor ends regional rule.'));
  const swap=button('Change governor',()=>{picker.hidden=!picker.hidden;swap.setAttribute('aria-expanded',String(!picker.hidden))});
  swap.setAttribute('aria-expanded','false');
  actions.append(swap,button('Return to manual rule',()=>change(ATSCities.appoint(g,s,null))));
  copy.append(actions);
 }
 hero.append(picture('banner'),portrait(a),copy);
 const stocks=el('div','gov-stocks');
 for(const [label,value] of [['Residents',s.population],['Beds',s.housing],['Food',s.food],['Timber',s.wood]]){
  const item=el('span');
  item.append(el('b','',Math.floor(value||0).toLocaleString()),' '+label.toLowerCase());
  stocks.append(item);
 }
 root.append(hero,stocks,notice,picker);
 root.append(el('h3','','Leadership'),leadership(g,s,change));
 const choices=el('div','gov-choices');
 for(const [id,title,detail] of priorities){
  const b=button('',()=>change(ATSCities.setFocus(g,s,id)),'gov-choice');
  const selected=status.focus===id;
  b.setAttribute('aria-pressed',String(selected));b.dataset.focus=id;
  b.append(picture(id),el('strong','',title),el('small','',detail));
  if(selected)b.append(el('span','gov-check','✓'));
  choices.append(b);
 }
 const reason=el('div','gov-reason');
 const focusName=priorities.find(([id])=>id===status.focus)[1];
 reason.append(el('strong','',a?focusName+' · '+status.title:focusName+' selected for the next governor'),el('span','',a?status.reason:'Appoint a resident above to put this priority into effect.'));
 root.append(reason,el('h3','','Village priority'),choices,el('h3','','Standing orders'),el('small','','Changes save immediately. Resume play for villagers to act.'),orders(g,s,a,change,open),workforce(g,s));
 const events=(s.kingdomEvents||[]).slice(-3).reverse();
 if(events.length){
  const log=el('section','gov-log');log.append(el('h3','','Recent village reports'));
  for(const event of events)log.append(el('div','',event.text));
  root.append(log);
 }
 return root;
}
window.ATSGovernor={panel,summary};
})();
