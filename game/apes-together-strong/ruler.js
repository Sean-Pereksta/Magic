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
function snapshot(game){
 const threats=ATSHumanFronts.threats(game);
 const sites=ATSHumanFronts.sites(game);
 const towns=game.settlements.slice().sort((a,b)=>Number(!!b.attack)-Number(!!a.attack)||b.population-a.population);
 return {game,towns,sites,threats,hosts:ATSFieldArmies.list(game),routes:ATSTrade.routes(game),provinces:ATSRegions.overview(game)};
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
 function full(expanded){
  screen.classList.toggle('rv-full',expanded);
  pressed($('rvExpand'),expanded,expanded?'Show orders':'Expand map');
  if(data)atlas.resize();
 }
 function census(g){
  $('rvCensus').textContent='Night '+g.day+'  ·  '+g.population.toLocaleString()+' / '+g.populationLimit.toLocaleString()+' apes';
 }
 function mapData(){
  return {...data,tab,id:tab==='realm'?null:current()?.id,goal,live:playing};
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
  data=snapshot(game);census(game);
  nav.querySelector('[data-tab="threats"]').classList.toggle('rv-warning',!!data.threats.length||data.towns.some(t=>t.attack));
  const army=data.hosts.find(t=>t.id===forceId);
  if(tracked!=null&&!data.hosts.some(t=>t.id===tracked))watch(null);
  if(picking&&!data.hosts.some(t=>t.id===picking.id)){
   cancelOrder();notify('This force is no longer available.');return;
  }
  if(tab==='hosts'&&army){
   if($('rvStrength'))$('rvStrength').textContent=army.count+' apes · '+army.health+'% health · '+army.losses+' lost';
   if($('rvActivity'))$('rvActivity').textContent=army.blocked?'Route blocked. Choose a new approach.':army.order+' · '+army.formation+' formation';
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
  else data.hosts=ATSFieldArmies.list(g);
  if(tracked!=null){
   const a=data.hosts.find(t=>t.id===tracked);
   if(!a)watch(null);
   else if(!atlas.pointers.size){
    atlas.camera.x=a.x;atlas.camera.y=a.y;
   }
  }
  atlas.animate(mapData());
 }
 let data,tab='realm',townId,siteId,forceId,goal,picking,timer,scopeStamp;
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
  tab=key;
  if(key==='hosts')forceId=p?.id;
  else if(key==='threats')siteId=p?.id;
  else if(p)townId=p.id;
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
  if(!army||!verbs[cmd])return notify('Select a field force first.');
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
  if(screen.classList.contains('rv-full'))full(false);
  const p=pin.target;
  switch(pin.kind){
   case 'town':return navigate(['trade','provinces','build'].includes(tab)?tab:'build',p);
   case 'host':return navigate('hosts',p);
   case 'site':return navigate('threats',p);
   case 'convoy':return navigate('trade',p);
   case 'danger':return navigate('threats',data.sites.find(s=>s.id===p.siteId));
   case 'king':navigate('realm');return atlas.locate(data.game.king);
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
  const options=data.hosts.map(a=>[a.id,a.name+' · '+a.count]);
  const reserve=ATSFieldArmies.reserve(g).length;
  if(reserve)options.push(['reserve','Form from reserve · '+reserve]);
  if(options.length){
   let id=options.find(row=>row[0]===g.fieldArmies?.scope)?.[0]||options[0][0];
   card.append(picker('Dispatch force',options,id,value=>id=value));
   card.append(button('Dispatch to objective',()=>{
    if(!ATSFieldArmies.order(g,id,'target',goal))return notify('Target or force unavailable. Check the site and try again.');
    const message=options.find(row=>row[0]===id)[1]+' → '+goal.name;
    refresh(message);
   },'primary'));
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
  panel.append(list,node('p','Each additional village with 100 residents adds 250 to your population limit, up to 2,000. Your largest network sets the limit for this reign.','rv-note'));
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
  census(g);stamp=summaryKey();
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
   if(army||p){
    const service={build:ATSDistricts,provinces:ATSRegions,trade:ATSTrade,hosts:ATSFieldArmies,threats:ATSHumanFronts}[tab];
    panel.append(service.panel(g,p,refresh,context));
   }else panel.append(node('p',front?'Scout a human base or city to reveal its defenses and campaign plans.':'Found a village to get started.'));
  }
  atlas.set(mapData());
 }
 function open(startLive=true){
  clear();townId=siteId=forceId=null;tab='realm';watch(null);full(false);
  lastPaint=lastRead=lastPanel=0;clock(startLive);render();
  atlas.resize(true);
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
 $('rvTracking').onclick=()=>watch(null);
 $('rvMap').addEventListener('keydown',e=>{
  if(e.code==='Space'){e.preventDefault();if(!e.repeat)toggleClock()}
 });
 $('rvExpand').onclick=()=>full(!screen.classList.contains('rv-full'));
 $('rvLabels').onclick=()=>{
  atlas.labels=!atlas.labels;
  pressed($('rvLabels'),atlas.labels,atlas.labels?'Hide map labels':'Show map labels');
  atlas.redraw();
 };
 $('rvFit').onclick=()=>{watch(null);atlas.fit()};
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
  clear();playing=false;watch(null);panel.replaceChildren();data=null;
  atlas.release();pressed($('rvLabels'),true,'Hide map labels');
 }
 const resize=()=>{if(!screen.hidden&&data)atlas.resize(tracked==null)};
 window.addEventListener('resize',resize);
 return {open,close,tick,pause,live:()=>playing,overview,updateHud,ready,back(){
  if(picking||goal)cancelOrder();else if(screen.classList.contains('rv-full'))full(false);else show('play');
 }};
}
window.ATSRuler={install,ready,snapshot};
})();
