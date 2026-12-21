/* The live atlas shares the field clock and can pause for planning. Only an explicit
   order may change a force. Browsing the atlas never changes field scope. */
(() => {
'use strict';
const $=id=>document.getElementById(id);
const tabs=[
 ['realm','Lands','M3 19V5l6-2 6 2 6-2v14l-6 2-6-2z M9 3v14 M15 5v14'],
 ['build','Build','M3 11l9-8 9 8 M5 10v11h14V10 M10 21v-6h4v6'],
 ['trade','Trade','M3 7h17l-4-4 M21 17H4l4 4 M3 7l4 4 M21 17l-4-4'],
 ['provinces','Leaders','M3 6l4 4 5-6 5 6 4-4-2 11H5z M6 20h12'],
 ['hosts','Forces','M5 21V3 M5 4c5-4 8 5 15 0v10c-7 5-10-4-15 0'],
 ['threats','Threats','M12 3L2 20h20z M12 9v4 M12 16v.5']
];
const verbs={move:'March',defend:'Guard',attackArea:'Secure area',target:'Attack'};
function node(tag,text,cls){
 const n=document.createElement(tag);
 if(text!=null)n.textContent=text;
 if(cls)n.className=cls;
 return n;
}
function button(text,action,cls){
 const b=node('button',text,cls);b.type='button';b.onclick=action;return b;
}
function picker(label,items,current,change){
 const select=node('select');select.setAttribute('aria-label',label);
 for(const [value,name] of items){
  const option=node('option',name);option.value=value;option.selected=value===current;select.append(option);
 }
 select.onchange=()=>change(items[select.selectedIndex][0]);
 return select;
}
function ready(g){
 return !!g&&(g.stats.peakCities>0||g.settlements.some(s=>s.population>=100||s.facilities?.some(b=>b.kind==='governmentHall'&&b.hp>0)));
}
const locationName=p=>p.name||'Settlement';
const forces=g=>ATSFieldArmies.list(g).concat(window.ATSVillageOrders?.forces(g)||[]);
function snapshot(game){
 const threats=ATSHumanFronts.threats(game);
 const sites=ATSHumanFronts.sites(game);
 const towns=game.settlements.slice().sort((a,b)=>Number(!!b.attack)-Number(!!a.attack)||b.population-a.population);
 return {game,towns,sites,threats,hosts:forces(game),routes:ATSTrade.routes(game,true),provinces:ATSRegions.overview(game)};
}
// Resolve a raid from real orders. A common objective can have several
// banners, but tracking and dispatch always address one selected force.
function raidReport(data,army){
 const at=army?.target;
 if(!at||!['Attacking','Securing area'].includes(army.order))return null;
 if(army.party){
  const site=data.sites.find(t=>t.id===army.party.targetId);
  return {site,title:site?.name||army.party.label.split(' · ').at(-1),at,bands:1,count:army.count};
 }
 const bands=data.hosts.filter(a=>a.target&&a.order===army.order&&Math.hypot(a.target.x-at.x,a.target.y-at.y)<1);
 let title=army.order==='Attacking'?'Assault':'Area patrol',site=null;
 for(const s of data.sites){
  if(s.cleared||Math.hypot(s.x-at.x,s.y-at.y)>Math.max(1400,s.radius||0))continue;
  const goal=ATSHumanFronts.objectives(data.game,s).find(o=>Math.hypot(o.x-at.x,o.y-at.y)<2);
  if(!goal)continue;
  site=s;title=goal.name;
  if(goal.kind==='gate'){
   const dx=goal.x-s.x,dy=goal.y-s.y;
   const side=Math.abs(dx)>Math.abs(dy)?dx<0?'West':'East':dy<0?'North':'South';
   title=(goal.facing?goal.facing[0].toUpperCase()+goal.facing.slice(1):side)+' Gate';
  }
  break;
 }
 return {site,title,at,bands:bands.length,count:bands.reduce((n,a)=>n+a.count,0)};
}
function install({getGame,show,save,setLive}){
 const screen=$('ruler'),panel=$('rvPanel'),nav=$('rvNav'),status=$('rvNotice');
 const atlas=new ATSRulerAtlas($('rvMap'),selectPin,()=>watch(null));
 let playing=false,tracked=null,lastPaint=0,lastRead=0,lastPanel=0,lastHealth=0,stamp='';
 const pressed=(btn,state,title)=>{
  btn.setAttribute('aria-pressed',String(state));btn.title=title;btn.setAttribute('aria-label',title);
 };
 function clock(enabled){
  playing=!!enabled&&!document.hidden&&!getGame()?.ended;
  pressed($('rvClock'),playing,playing?'Pause live map':'Start live map');
  $('rvTimeState').textContent=playing?'Live':'Paused';
  lastHealth=getGame()?.king.hp;setLive(playing);
 }
 function pause(){
  if(playing){clock(false);if(data)readMap(true)}
 }
 function toggleClock(){
  if(playing)pause();else clock(true);
 }
 function watch(army){
  tracked=army?.id??null;
  const button=$('rvWatch'),badge=$('rvTracking');
  if(button){
   const follows=!!army&&army.id===forceId;
   button.setAttribute('aria-pressed',String(follows));button.textContent=follows?'Unfollow':'Follow';
  }
  badge.hidden=!army;
  if(army){
   badge.textContent='Following '+army.name+'  ×';badge.setAttribute('aria-label','Stop following '+army.name);
   atlas.locate(army);
  }
 }
 let report=null;
 const brief=()=>screen.classList.contains('rv-brief');
 function layout(mode){
  screen.classList.toggle('rv-brief',mode==='brief');
  screen.classList.toggle('rv-full',mode==='full');
  pressed($('rvExpand'),mode==='full',mode==='full'?'Show orders':'Expand map');
  if(data){updateBrief();atlas.set(mapData())}
 }
 function updateBrief(){
  if(!brief()||!data)return;
  const g=data.game;
  const army=tab==='hosts'?current():tab==='realm'&&!kingSelected?data.hosts.find(a=>a.target&&a.order==='Attacking'):null;
  const site=tab==='threats'?current():null;
  const town=!army&&!site&&tab!=='hosts'&&!kingSelected?current():null;
  const leader=town&&g.apesById.get(town.governorId);
  const actor=army?ATSProvinceArt.actor(g,army):leader||g.king;
  const raid=raidReport(data,army);
  const subject=army||site||town||g.king;
  const action=army?'hosts':site?'threats':town&&tab!=='realm'?tab:'realm';
  report={army,subject,action,raid};
  const text=(id,str)=>{const el=$(id);if(el.textContent!==str){el.textContent=str;el.title=str}};
  const active=army&&tracked===army.id;
  const commander=army?.party?(army.party.led?(army.home.archGovernorId===actor.id?'Arch Governor':'Governor'):'Captain')+' · '+army.name:
   army?'Field force · '+army.name:site?(site.cleared?'Liberated':'Human territory'):
   leader?(town.archGovernorId===leader.id?'Arch Governor':'Governor')+' · '+ATSLineage.name(leader):
   window.ATSTribes?.[g.tribe?.id]?.name||'Ape kingdom';
  const mission=raid?raid.title+(army.order==='Attacking'?' Raid':''):army?army.order:
   site?site.name:town?locationName(town):'The King';
  text('rvCommander',commander);
  text('rvMission',mission);
  text('rvCount',raid?raid.bands+(raid.bands===1?' band':' bands')+' · '+raid.count+' apes':
   army?army.count+' apes · '+army.health+'% health':site?site.cleared?'Secured':site.city?'Fortified city':'Outpost':
   town?town.population+' residents · '+(town.attack?'Under attack':Math.floor(town.food||0)+' food'):
   data.towns.length+(data.towns.length===1?' village':' villages')+' · '+g.population+' apes');
  text('rvFollow',active?'Stop watching':raid?'Watch Raid':army?'Follow':'Locate');
  const portrait=$('rvPortrait'),key=actor.species||'gorilla';
  if(portrait.dataset.species!==key){
   const c=portrait.getContext('2d');c.clearRect(0,0,312,312);
   if(ATSProvinceArt.portrait(c,key,156,156,145))portrait.dataset.species=key;
  }
 }
 function census(g){
  $('rvCensus').textContent='Night '+g.day+'  ·  '+g.population.toLocaleString()+' / '+g.populationLimit.toLocaleString()+' apes';
 }
 function mapData(){
  return {...data,tab,id:tab==='realm'?null:current()?.id,goal,live:playing,brief:brief(),raid:brief()?report?.raid:null};
 }
 function summaryKey(){
  return [data.hosts.map(a=>a.id+'-'+a.blocked),data.towns.map(a=>a.id+'-'+a.population+'-'+!!a.attack),
    data.provinces.length,data.routes.map(r=>r.route.risk),data.threats.map(t=>t.phase+'-'+t.seconds)].join('|');
 }
 // Update moving pieces independently from the order forms. A live roster
 // must never replace an unfinished name, an open selector or a slider.
 function readMap(force=false){
  const game=getGame(),now=performance.now();
  if(!data||!game)return;
  data=snapshot(game);census(game);updateBrief();
  nav.querySelector('[data-tab="threats"]').classList.toggle('rv-warning',!!data.threats.length||data.towns.some(t=>t.attack));
  const army=data.hosts.find(t=>t.id===forceId);
  if(tracked!=null&&!data.hosts.some(t=>t.id===tracked))watch(null);
  if(picking&&!data.hosts.some(t=>t.id===picking.id)){
   cancelOrder();notify('This force is no longer available.');return;
  }
  if(tab==='hosts'&&army){
   if($('rvStrength'))$('rvStrength').textContent=army.count+' apes · '+army.health+'% health · '+army.losses+' lost';
   if($('rvActivity'))$('rvActivity').textContent=army.party?army.order:army.blocked?'Route blocked. Choose a new approach.':army.order+' · '+army.formation+' formation';
   const options=panel.querySelector('select[aria-label="Field force"]')?.options;
   if(options)for(const host of data.hosts){
    const option=Array.from(options).find(o=>o.value===String(host.id));
    if(option&&option.textContent!==host.name+' · '+host.count)option.textContent=host.name+' · '+host.count;
   }
  }
  const key=summaryKey();
  const lostSelection=(tab==='hosts'&&forceId!=null&&!army)||(tab!=='realm'&&tab!=='hosts'&&!current()&&!!panel.querySelector('.rv-choice'));
  if(!picking&&(lostSelection||tab==='realm'&&stamp!==key&&(force||now-lastPanel>1600)&&!panel.matches(':focus-within,:active'))){
   const scroll=panel.scrollTop;
   if(lostSelection)clear();
   render();panel.scrollTop=scroll;lastPanel=now;
   if(lostSelection)notify('Selection is no longer available.');
  }else if(force)atlas.set(mapData());
 }
 function tick(now){
  if(!playing||!data)return;
  const g=data.game;
  if(g.king.hp<lastHealth){
   pause();notify('King under attack · Map paused. Return to the field to defend.');return;
  }
  lastHealth=g.king.hp;
  if(now-lastPaint<32)return;
  lastPaint=now;
  if(now-lastRead>=320){lastRead=now;readMap()}
  else data.hosts=forces(g);
  if(tracked!=null){
   const a=data.hosts.find(t=>t.id===tracked);
   if(!a)watch(null);
   else if(!atlas.pointers.size){
    atlas.camera.x=a.x;atlas.camera.y=a.y;
   }
  }
  atlas.animate(mapData());
 }
 let data,tab='realm',townId,siteId,forceId,goal,picking,timer,scopeStamp,kingSelected=false;
 const current=()=>tab==='hosts'?data.hosts.find(a=>a.id===forceId):
   tab==='threats'?data.sites.find(s=>s.id===siteId):data.towns.find(s=>s.id===townId);
 const clear=()=>{
  picking=null;goal=null;
  screen.classList.remove('rv-picking');$('rvOrder').hidden=true;
  clearTimeout(timer);status.hidden=true;
 };
 const notify=message=>{
  clearTimeout(timer);status.textContent=message;status.hidden=false;
  timer=setTimeout(()=>status.hidden=true,4300);
 };
 function navigate(key,p,locate=false){
  clear();
  if(key!=='hosts'||p?.id!==tracked)watch(null);
  tab=key;kingSelected=key==='realm'&&p===data.game.king;
  if(key==='hosts')forceId=p?.id;
  else if(key==='threats')siteId=p?.id;
  else if(p&&!kingSelected)townId=p.id;
  render();
  if(locate&&p)atlas.locate(p);
 }
 function refresh(message){
  const scroll=panel.scrollTop;
  clear();save();render();
  panel.scrollTop=scroll;
  if(typeof message==='string'&&message)notify(message);
 }
 function beginOrder(cmd,id){
  clear();
  const army=data.hosts.find(a=>a.id===id);
  if(!army||army.party||!verbs[cmd])return notify('Select a field force first.');
  watch(null);picking={cmd,id};
  screen.classList.add('rv-picking');
  $('rvOrder').hidden=false;
  $('rvInstruction').textContent=verbs[cmd]+' · '+army.name+' · Tap a destination';
  requestAnimationFrame(()=>atlas.resize());
 }
 function pickTarget(p,s){
  clear();goal=p;tab='threats';siteId=s.id;render();atlas.locate(p);
 }
 function selectPin(pin,ground){
  if(picking){
   const {cmd,id}=picking;
   const target=pin?.p||ground;
   const ok=ATSFieldArmies.order(data.game,id,cmd,target);
   if(!ok)return notify('No route there. Choose explored, open ground or cancel.');
   const name=data.hosts.find(a=>a.id===id)?.name||'Force';
   forceId=id;refresh(name+' · '+verbs[cmd]+' order given.');
   requestAnimationFrame(()=>atlas.resize());return;
  }
  if(!pin)return;
  if(screen.classList.contains('rv-full'))layout('brief');
  const p=pin.target;
  switch(pin.kind){
   case 'town':return navigate(['trade','provinces','build'].includes(tab)?tab:'build',p);
   case 'host':return navigate('hosts',p);
   case 'site':return navigate('threats',p);
   case 'convoy':return navigate('trade',p);
   case 'danger':return navigate('threats',data.sites.find(s=>s.id===p.siteId));
   case 'king':navigate('realm',data.game.king);return atlas.locate(data.game.king);
  }
 }
 const context={
  seat:s=>navigate('provinces',s,true),pick:beginOrder,onTarget:pickTarget,
  focus(army){
   const message=status.hidden?null:status.textContent;
   navigate('hosts',army,true);
   if(message)notify(message);
  }
 };
 function cancelOrder(){
  clear();render();requestAnimationFrame(()=>atlas.resize());
 }
 function dispatch(g,s){
  const card=node('div',null,'rv-card');
  card.append(node('h3',goal.name),node('p',s.name),node('p',goal.effect,'rv-note'));
  const options=data.hosts.filter(a=>!a.party).map(a=>[a.id,a.name+' · '+a.count]);
  const reserve=ATSFieldArmies.reserve(g).length;
  if(reserve)options.push(['reserve','Form from reserve · '+reserve]);
  if(options.length){
   let id=options.find(row=>row[0]===g.fieldArmies?.scope)?.[0]||options[0][0];
   card.append(picker('Dispatch force',options,id,value=>id=value));
   const breach=goal.kind==='wall';
   if(goal.kind==='gate'||goal.kind==='cityTurret')card.append(node('p','The band will circle the perimeter and attack from the '+(goal.facing||'nearest')+' side.','rv-note'));
   if(breach&&goal.climb)card.append(button('Scale this wall',()=>{
    if(!ATSFieldArmies.order(g,id,'scale',goal))return notify('Select a force with gibbons, capuchins or chimpanzees and a clear climb.');
    refresh('Climbers sent to '+goal.name+'. Other apes keep their orders.');
   },'primary'));
   card.append(button(breach?'Breach this wall':'Dispatch to objective',()=>{
    if(!ATSFieldArmies.order(g,id,breach?'breach':'target',goal))return notify('Target or force unavailable. Check the site and try again.');
    const message=options.find(row=>row[0]===id)[1]+' → '+goal.name;
    refresh(message);
   },goal.climb?'':'primary'));
  }else{
   card.append(node('p','No independent field apes available.'),button('Raise a force',()=>navigate('hosts')));
  }
  card.append(button('Back to site',cancelOrder));panel.append(card);
 }
 function realm(g){
  const urgent=node('section',null,'rv-list');
  for(const t of data.threats){
   const b=button(null,()=>navigate('threats',data.sites.find(s=>s.id===t.siteId),true),'rv-entry danger');
   b.append(node('strong',t.label),node('span',[t.phase,t.count?t.count+' marching':'',t.seconds!=null?t.seconds+'s':''].filter(Boolean).join(' · ')));
   urgent.append(b);
  }
  for(const a of data.hosts.filter(a=>a.blocked))urgent.append(button(a.name+' needs a new route',()=>navigate('hosts',a,true),'rv-entry danger'));
  for(const {source,target,route} of data.routes.filter(r=>r.route.risk)){
   urgent.append(button(source.name+' → '+target.name+' · '+route.status,()=>navigate('trade',source,true),'rv-entry danger'));
  }
  if(urgent.childElementCount)panel.append(node('h4','Needs attention'),urgent);
  const summary=node('div',null,'rv-summary');
  for(const [key,n,label] of [['provinces',data.provinces.length,'Provinces'],['trade',data.routes.length,'Routes'],['hosts',data.hosts.length,'Forces']]){
   const b=button(null,()=>navigate(key));b.append(node('strong',n),node('span',label));summary.append(b);
  }
  panel.append(summary,node('h4','Settlements · '+data.towns.length));
  const list=node('div',null,'rv-list');
  for(const s of data.towns){
   const card=node('div',null,'rv-card'),district=ATSDistricts.summary(g,s);
   const b=button(null,()=>navigate('build',s,true),'rv-entry'+(s.attack?' danger':''));
   b.append(node('strong',locationName(s)+(s.attack?' · Under attack':'')),node('span',district.name+' · '+s.population+' residents · '+district.active+' districts'));
   const deficits=Object.entries(ATSTrade.needs(g,s)).filter(([,n])=>n>0).map(([key,n])=>Math.ceil(n)+' '+(key==='wood'?'timber':key));
   const links=node('div',null,'rv-row');
   links.append(button('Supply',()=>navigate('trade',s,true)),button('Govern',()=>navigate('provinces',s,true)),button('Locate',()=>atlas.locate(s)));
   card.append(b,node('p',deficits.length?'Needs '+deficits.join(', '):'Reserves covered','rv-note'),links);
   list.append(card);
  }
  if(!data.towns.length)list.append(node('p','Found a settlement to rebuild your kingdom.'));
  panel.append(list,node('p','The first five mature villages raise capacity to 2,000. Link six to nine villages of 100 residents each to reach 3,000. Your highest capacity lasts for the reign.','rv-note'));
  panel.append(button('Open world map and council',()=>show('overview')));
 }
 function render(){
  const g=getGame();data=snapshot(g);
  const {towns,sites,hosts,threats}=data;
  if(!towns.some(s=>s.id===townId))townId=towns[0]?.id;
  if(!sites.some(s=>s.id===siteId))siteId=threats[0]?.siteId??sites[0]?.id;
  if(!hosts.some(a=>a.id===forceId))forceId=g.fieldArmies?.scope??hosts[0]?.id;
  const p=current();
  for(const b of nav.children){
   b.setAttribute('aria-pressed',String(tab===b.dataset.tab));
   if(b.dataset.tab==='threats')b.classList.toggle('rv-warning',!!threats.length||towns.some(t=>t.attack));
  }
  census(g);stamp=summaryKey();updateBrief();
  panel.replaceChildren();panel.scrollTop=0;
  if(tab==='realm')realm(g);
  else if(goal)dispatch(g,p);
  else{
   const army=tab==='hosts',front=tab==='threats';
   const group=army?hosts:front?sites:towns;
   if(group.length){
    const names=group.map(t=>[t.id,locationName(t)+(army?' · '+t.count:front?t.cleared?' · Liberated':'':' · '+t.population)]);
    const choose=node('div',null,'rv-choice');
    choose.append(picker(army?'Field force':front?'Human site':'Settlement',names,p?.id,id=>navigate(tab,group.find(t=>t.id===id),true)),
      button('Locate',()=>{watch(null);atlas.locate(current())}));
    if(army&&p){
     choose.classList.add('rv-force-choice');
     const follow=button(tracked===p.id?'Unfollow':'Follow',()=>watch(tracked===p.id?null:current()));
     follow.id='rvWatch';follow.setAttribute('aria-pressed',String(tracked===p.id));follow.title='Follow this force on the map';
     choose.append(follow);
    }
    panel.append(choose);
   }
   if(army&&p?.party){
    const card=node('div',null,'rv-card');
    const strength=node('p',p.count+' apes · '+p.health+'% health');strength.id='rvStrength';
    const phase=node('p',p.order);phase.id='rvActivity';
    card.append(node('h3',p.party.label),node('p',p.home.name+' · '+p.name),strength,phase);
    if(p.party.phase!=='return')card.append(button('Recall party',()=>refresh(ATSFrontierGovernance.recall(g,p.home,p.id).reason)));
    panel.append(card);
   }else if(army||p){
    const service={build:ATSDistricts,provinces:ATSRegions,trade:ATSTrade,hosts:ATSFieldArmies,threats:ATSHumanFronts}[tab];
    panel.append(service.panel(g,p,refresh,context));
   }else panel.append(node('p',front?'Scout a human base or city to reveal its defenses and campaign plans.':'Found a village to get started.'));
  }
  atlas.set(mapData());
 }
 function open(startLive=true){
  clear();townId=siteId=forceId=null;tab='realm';kingSelected=false;watch(null);layout('brief');
  lastPaint=lastRead=lastPanel=0;clock(startLive);render();
  atlas.resize(true);atlas.frameProvince();
 }
 for(const [key,title,path] of tabs){
  const b=button(null,()=>navigate(key,key==='hosts'?data.hosts.find(a=>a.id===forceId):key==='threats'?data.sites.find(s=>s.id===siteId):null));
  b.dataset.tab=key;
  const icon=document.createElementNS('http://www.w3.org/2000/svg','svg');
  icon.setAttribute('viewBox','0 0 24 24');icon.setAttribute('aria-hidden','true');
  const line=document.createElementNS(icon.namespaceURI,'path');line.setAttribute('d',path);icon.append(line);
  b.append(icon,node('span',title));nav.append(b);
 }
 $('rvClock').onclick=toggleClock;
 $('rvTracking').onclick=()=>{watch(null);updateBrief()};
 $('rvFold').onclick=()=>{clear();layout('brief');render();$('rvMap').focus()};
 $('rvFollow').onclick=()=>{
  if(!report)return;
  const {army,subject,raid}=report;
  if(!army){watch(null);atlas.locate(subject);return}
  if(tracked===army.id){watch(null);updateBrief();return}
  navigate('hosts',army);watch(army);
  atlas.camera.z=Math.max(.76,atlas.camera.z);
  if(raid&&!playing)clock(true);
  updateBrief();atlas.redraw();
 };
 $('rvOrders').onclick=()=>{
  const focus=report;
  layout('desk');
  if(focus)navigate(focus.action,focus.subject);
  nav.querySelector('[aria-pressed="true"]')?.focus();
 };
 $('rvMap').addEventListener('keydown',e=>{
  if(e.code==='Space'){e.preventDefault();if(!e.repeat)toggleClock()}
 });
 $('rvExpand').onclick=()=>layout(screen.classList.contains('rv-full')?'desk':'full');
 $('rvLabels').onclick=()=>{
  atlas.labels=!atlas.labels;
  pressed($('rvLabels'),atlas.labels,atlas.labels?'Hide map labels':'Show map labels');
  atlas.redraw();
 };
 $('rvFit').onclick=()=>{watch(null);atlas.fit()};
 $('rvNorth').onclick=()=>{
  const north=atlas.toggleNorth();
  pressed($('rvNorth'),north,north?'Restore province angle':'Face north');
 };
 $('rvZoomIn').onclick=()=>atlas.zoom(1.5);
 $('rvZoomOut').onclick=()=>atlas.zoom(1/1.5);
 $('rvCancel').onclick=cancelOrder;
 $('rvLeave').onclick=()=>show('play');
 $('rvLegacy').onclick=()=>show('overview');
 $('rvEnter').onclick=()=>show('ruler');
 $('rvCrown').onclick=()=>show(ready(getGame())?'ruler':'overview');
 $('rvScope').onclick=()=>{
  const g=getGame();
  if(!g||g.ended)return;
  const active=ATSFieldArmies.active(g);
  const choices=ATSFieldArmies.list(g);
  const next=choices[choices.findIndex(a=>a.id===active?.id)+1];
  ATSFieldArmies.scope(g,next?.id??null);updateHud(g);
 };
 function updateHud(g){
  const unlocked=ready(g),button=$('rvCrown');
  if(button.dataset.unlocked!==String(unlocked)){
   button.dataset.unlocked=String(unlocked);
   button.title=unlocked?'Ruler View (Shift+M)':'World map (M) · Ruler View at 100 residents';
   button.setAttribute('aria-label',button.title);$('rvCrownLabel').textContent=unlocked?'Ruler':'Map';
  }
  button.classList.toggle('rv-warning',g.settlements.some(s=>s.attack));
  const scope=$('rvScope'),hasForces=!!g.fieldArmies?.forces?.length;
  scope.hidden=!hasForces;
  const active=hasForces&&g.fieldArmies.scope?ATSFieldArmies.active(g):null;
  const stamp=active?active.name+' · '+active.count:'All field';
  if(scopeStamp!==stamp){
   scopeStamp=stamp;scope.textContent=stamp;
   scope.style.borderColor=active?.color||'';
   scope.title='Quick orders · '+stamp+' · Tap to switch';
   scope.setAttribute('aria-label',scope.title);
   $('mobileRecallButton').setAttribute('aria-label',active?'Recall '+active.name:'Recall all field apes');
  }
 }
 function overview(g){
  const n=g.settlements.reduce((max,s)=>Math.max(max,s.population||0),0);
  const enter=$('rvEnter');enter.disabled=!ready(g);
  enter.textContent=enter.disabled?'Ruler View · Grow one village to 100 residents ('+n+'/100)':'Open Ruler View';
 }
 function close(){
  clear();playing=false;watch(null);panel.replaceChildren();data=report=null;
  atlas.release();pressed($('rvLabels'),true,'Hide map labels');
 }
 const resize=()=>{if(!screen.hidden&&data){atlas.resize(tracked==null);if(brief()&&tracked==null)atlas.frameProvince()}};
 window.addEventListener('resize',resize);
 function trackParty(id){
  const p=data?.hosts.find(a=>a.id===id&&a.party);
  if(!p)return false;
  navigate('hosts',p);watch(p);atlas.camera.z=Math.max(.76,atlas.camera.z);
  clock(true);updateBrief();atlas.redraw();return true;
 }
 return {open,close,tick,pause,trackParty,live:()=>playing,overview,updateHud,ready,back(){
  if(picking||goal)cancelOrder();else if(tracked!=null){watch(null);updateBrief()}
  else if(!brief())layout('brief');else show('play');
 }};
}
window.ATSRuler={install,ready,snapshot,raidReport};
})();
