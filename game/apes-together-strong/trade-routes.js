/* Recurring shipments are real Kingdom journeys. The source keeps contracts,
   the mission keeps the manifest, and only the surviving carriers unload it. */
(()=>{
'use strict';
const goods={food:'Food',wood:'Timber',iron:'Iron',resin:'Resin',crystal:'Crystal'};
const modes={needs:'Most needed',...goods,provisions:'Food and timber surplus'};
const keys=Object.keys(goods),materials=keys.slice(2);
const active=m=>m.kind==='supply'&&m.status==='traveling';
const same=(a,b)=>String(a)===String(b);
const valid=s=>s?.population>0&&s.hp!==0;
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const amount=n=>Math.max(0,Math.floor(Number(n)||0));
const describe=list=>keys.filter(k=>list[k]>0).map(k=>amount(list[k])+' '+goods[k].toLowerCase()).join(' · ');
const fail=reason=>({ok:false,reason});
const ok=reason=>({ok:true,reason});
const policy=(g,s)=>window.ATSRegions?.policy?.(g,s)==='trade';
const read=(s,k)=>amount(materials.includes(k)?s.forge?.stock?.[k]:s[k]);
const cap=(g,s,k)=>materials.includes(k)?120:amount(k==='food'?g.colonies.foodCapacity(s):g.colonies.woodCapacity(s));
const values=fn=>Object.fromEntries(keys.map(k=>[k,fn(k)]));
function reserves(g,s){
 const req=s.districtRequest?.cost;
 const plan=window.ATSRegalia?.plans[s.forge?.order?.id||s.forge?.policy];
 const held={
  food:Math.max(Math.ceil((s.realmReserve||1.5)*s.population),req?.food||0),
  wood:Math.max(s.tradeTimber||20,s.essentialWoodReserve||0,req?.wood||0)
 };
 for(const k of materials)held[k]=Math.max(3,(plan?.cost[k]||0)*2);
 for(const k of keys)held[k]=Math.max(held[k],amount(s.tradeGoals?.[k]),amount(s.stockpile?.[k]));
 return held;
}
function goals(g,s){
 const target=reserves(g,s);
 const recipe=window.ATSRegalia?.plans[s.forge?.order?.id||s.forge?.policy];
 for(const k of keys){
  const standard=k==='food'?Math.max(30,s.population*3):k==='wood'?60:(recipe?.cost[k]||0)*3;
  // Keep spare local material without ordering three of every mineral
  // for a founding lodge. Only a recipe or explicit goal requests imports.
  if(materials.includes(k))target[k]=Math.max(s.tradeGoals?.[k]||0,s.stockpile?.[k]||0,standard);
  else if(s.tradeGoals?.[k]==null)target[k]=Math.max(target[k],standard);
  target[k]=Math.min(target[k],cap(g,s,k));
 }
 return target;
}
function setGoals(g,s,entries,perResident=1.5,timber=20){
 if(![1.5,3,5].includes(perResident)||![20,60,120].includes(timber))return fail('Choose a listed reserve.');
 const goals={};
 for(const k of keys){
  const n=entries[k];if(n==null||n==='')continue;
  if(!Number.isSafeInteger(n)||n<0||n>cap(g,s,k))return fail('Set '+goods[k].toLowerCase()+' between 0 and '+cap(g,s,k)+'.');
  goals[k]=n;
 }
 s.realmReserve=perResident;s.tradeTimber=timber;s.tradeGoals=goals;
 return ok('Village requests and reserves saved.');
}
function incoming(g,s){
 const inbound=values(()=>0);
 for(const other of g.settlements)for(const m of other.kingdomMissions||[]){
  if(!active(m)||m.returning||m.targetId!==s.id)continue;
  inbound.food+=m.cargo?.food||0;inbound.wood+=m.cargo?.wood||0;
  if(m.regaliaCargo)inbound[m.regaliaCargo.material]+=m.regaliaCargo.amount;
 }
 return inbound;
}
function needs(g,s){
 const due=incoming(g,s),target=goals(g,s);
 return values(k=>Math.max(0,target[k]-read(s,k)-due[k]));
}
// Older saves and the Governor's quick selector keep their original 90 s
// provisions run. If a custom route covers that destination it takes priority.
function links(s){
 const list=s.tradeRoutes||[];
 if(s.routeTo==null||list.some(r=>r.targetId===s.routeTo))return list;
 if(s.regularTrade?.targetId!==s.routeTo)s.regularTrade={
  id:'regular/'+s.id+'/'+s.routeTo,targetId:s.routeTo,mode:'provisions',
  interval:90,next:s.nextTrade||0,status:'Preparing route',regular:true
 };
 return [...list,s.regularTrade];
}
function trip(s,r){return s.kingdomMissions?.find(m=>active(m)&&m.routeId===r.id)}
function routes(g,includeNetwork=false){
 const out=[];
 const list=source=>includeNetwork&&source.supplyRoute&&trip(source,source.supplyRoute)?[...links(source),source.supplyRoute]:links(source);
 for(const source of g.settlements)for(const route of list(source)){
  const target=g.settlement(route.targetId);if(!target)continue;
  const mission=trip(source,route),carrier=mission?.members.map(id=>g.apesById.get(id)).find(a=>a?.hp>0&&a.kingdomMission?.id===mission.id);
  out.push({source,target,route,mission,carrier});
 }
 return out;
}
function connect(g,s,targetId,mode='needs',interval=90){
 const target=g.settlements.find(t=>same(t.id,targetId));
 if(!valid(s)||!g.settlements.includes(s)||!valid(target)||target===s)return fail('Choose two inhabited villages.');
 if(!Object.hasOwn(modes,mode)||![45,90,180].includes(interval))return fail('Choose valid cargo and frequency.');
 const prior=links(s).find(r=>r.targetId===target.id);
 const r=prior||{id:'route-'+g.nextId++,targetId:target.id,next:0};
 if(!prior||prior.regular)(s.tradeRoutes??=[]).push(r);
 if(target.id===s.routeTo){s.routeTo=null;s.routeStatus='';delete s.regularTrade;delete r.regular}
 Object.assign(r,{mode,interval,paused:false});
 if(!trip(s,r)){r.status='Ready to depart';r.next=0}
 return ok((prior?'Updated':'Opened')+' route to '+target.name+'.');
}
function remove(s,r){
 if(trip(s,r))return fail('Wait for the carriers to return. Pause to prevent another trip.');
 s.tradeRoutes=(s.tradeRoutes||[]).filter(x=>x!==r);
 if(s.routeTo===r.targetId){s.routeTo=null;s.routeStatus='';delete s.regularTrade}
 return ok('Route closed.');
}
function cargo(g,s,t,r){
 const base=reserves(g,s),due=incoming(g,t),want=goals(g,t),factor=policy(g,s)?1.25:1;
 const limit={food:s.specialization==='supply'?60:40,wood:24,iron:12,resin:12,crystal:12};
 // Opposing automatic routes must never shuttle the same goods back and forth.
 const reciprocal=links(t).some(other=>!other.paused&&other.targetId===s.id);
 const keep=reciprocal||r.network?goals(g,s):base;
 const load={};
 let best=-1;
 for(const k of keys){
  if(r.mode!=='needs'&&r.mode!==k&&!(r.mode==='provisions'&&(k==='food'||k==='wood')))continue;
  if(materials.includes(k)&&s.forge?.share===false)continue;
  const desired=r.mode==='provisions'?Math.floor(cap(g,t,k)*.9):want[k];
  const deficit=desired-read(t,k)-due[k];
  const n=Math.min(read(s,k)-Math.max(base[k],keep[k]),deficit,Math.floor((r.mode==='provisions'&&k==='wood'?12:limit[k])*factor));
  if(n<=0)continue;
  const score=deficit/Math.max(1,desired)+(k==='food'&&t.food<t.population?2:0);
  if(r.mode==='needs'){
   if(score<=best)continue;
   best=score;
   for(const key in load)delete load[key];
  }
  load[k]=n;
 }
 return load;
}
function available(g,s){
 return g.kingdom.available(s).filter(a=>a.state==='settled'&&!a.armyOrder&&!a.towerId&&!a.trainingFacilityId&&!a.expeditionCargo&&
  !a.carrying&&!a.captive&&!a.infiltration&&!a.prisonEscort&&!a.blastReaction&&a.id!==s.governorId&&a.id!==s.archDeputyId&&
  a.id!==s.leadershipCourse?.id&&!['guardian','workshop','caretaker','cook','gardener'].includes(a.job)&&distance(a,s)<(s.radius||140)+120);
}
function threatened(g,p){
 const hostile=a=>a.hp>0&&!a.civilian&&!a.dead;
 return !!(g.humanGrid.nearest(p.x,p.y,180,1,hostile).length||g.vehicleGrid?.nearest(p.x,p.y,210,1,hostile).length);
}
function escort(g,m){
 return Object.values(g.champions.divisions).find(d=>d.escort===m.id&&!d.suspended&&!d.fallingBack&&g.apesById.get(d.commanderId)?.hp>0);
}
function send(g,s,r,divisionId){
 const t=g.settlement(r.targetId);
 if(!valid(t)||!valid(s)||s===t)return fail('Destination unavailable');
 if(r.paused||trip(s,r))return fail(r.paused?'Paused':'Already underway');
 if(g.time<r.next)return fail('Next run in '+Math.ceil(r.next-g.time)+'s');
 const d=divisionId&&g.champions.divisions[divisionId];
 if(divisionId&&(!d||d.escort||!(g.apesById.get(d.commanderId)?.hp>0)))return fail('Choose an available Champion division.');
 r.risk=!!(s.attack||t.attack);
 if(r.risk)return fail('Village under attack');
 const load=cargo(g,s,t,r),manifest=describe(load);
 if(!manifest)return fail('Needs met or no surplus');
 // Sample a bounded number of points, never load the map or route every tile.
 const span=Math.min(6,Math.ceil(distance(s,t)/300));
 for(let i=0;i<=span;i++){
  const f=i/(span||1);
  const p={x:s.x+(t.x-s.x)*f,y:s.y+(t.y-s.y)*f};
  if(i!==0&&i!==span&&!ATSRealm.explored(g.world,p))continue;
  if(threatened(g,p)){r.risk=true;break}
 }
 if(r.risk&&!d)return fail('Danger on the route. Send an escort or clear the path.');
 const carriers=available(g,s).slice(0,3);
 if(carriers.length<2||g.kingdom.available(s).length<5)return fail('Need five adults including two free carriers');
 const result=g.kingdom.startMission(s,t,carriers,'supply',{food:load.food||0,wood:load.wood||0});
 if(!result.ok)return result;
 const m=result.mission;
 for(const [k,n] of Object.entries(load)){
  if(materials.includes(k)){s.forge.stock[k]-=n;m.regaliaCargo={material:k,amount:n}}
  else s[k]-=n;
 }
 m.routeId=r.id;m.manifest=manifest;m.progressAt=g.time;
 for(const a of carriers)a.kingdomMission.pack=Object.keys(load)[0];
 if(d&&ATSRealm.escort(g,d.id,m.id)&&distance(g.apesById.get(d.commanderId),carriers[0])>210){
  m.waitForEscort=g.time+Math.min(180,30+distance(s,g.apesById.get(d.commanderId))/50);
 }
 r.next=g.time+r.interval*(policy(g,s)?.75:1);
 if(r.regular)s.nextTrade=r.next;
 r.status=m.waitForEscort?'Waiting for '+d.name:manifest+' outbound';
 g.kingdom.event(s,'trade-departure',manifest+' bound for '+t.name+'.','green',45);
 return ok(r.status);
}
function service(g,s){
 const list=links(s);
 if(!list.length)return;
 // The existing five-second council update checks at most one eligible departure.
 let checked=false;
 for(let i=0,start=(s.tradeCursor||0)%list.length;i<list.length;i++){
  const idx=(start+i)%list.length,r=list[idx];
  if(trip(s,r))continue;
  if(r.paused)r.status='Paused';
  else if(g.time<r.next)r.status='Next run in '+Math.ceil(r.next-g.time)+'s';
  else if(!checked){
   checked=true;s.tradeCursor=idx+1;
   r.status=send(g,s,r).reason;
  }
  if(r.targetId===s.routeTo)s.routeStatus=r.status;
 }
}
function turn(g,m,actors,reason){
 m.returning=true;m.recalled=reason;delete m.leg;delete m.waitForEscort;
 for(const a of actors){
  a.kingdomMission.returning=true;
  delete a._activityTarget;delete a._activityAt;
  g.navigation.resetActor?.(a);
 }
}
function missionRoute(s,m){return s.supplyRoute?.id===m.routeId?s.supplyRoute:links(s).find(x=>x.id===m.routeId)}
function inspect(g,s,m,actors){
 const r=missionRoute(s,m);
 if(!actors.length){
  if(r){r.last='Carriers lost or recalled';r.status=r.last;r.risk=true}
  return;
 }
 if(m.returning)return;
 const leader=actors[0],t=g.settlement(m.targetId),d=escort(g,m);
 const guarded=d&&distance(g.apesById.get(d.commanderId),leader)<245;
 const danger=actors.some(a=>threatened(g,a));
 if(m.waitForEscort){
  if(!guarded&&d&&g.time<m.waitForEscort&&valid(t)&&!t.attack&&!s.attack)return;
  if(!guarded){
   turn(g,m,actors,'Escort unavailable');
   if(r)r.status='Escort unavailable';
   return;
  }
  delete m.waitForEscort;
  for(const a of actors)delete a._activityTarget;
 }
 if(!m.progressPoint||distance(leader,m.progressPoint)>48){
  m.progressPoint={x:leader.x,y:leader.y};m.progressAt=g.time;
 }
 let reason='';
 if(!valid(t))reason='Destination lost';
 else if(t.attack)reason='Destination under attack';
 else if(danger&&!guarded)reason='Ambushed';
 else if(g.time-m.progressAt>45)reason='Route blocked';
 if(reason)turn(g,m,actors,reason);
 if(r){
  r.risk=!!reason||danger;
  r.status=reason?reason+' · bringing cargo home':m.manifest+(guarded?' · escorted':d?' · escort approaching':' · outbound');
  if(r.regular)s.routeStatus=r.status;
 }
}
// Native mission handling changes the destination to home after unloading.
// Aborted trips use that same leg, and credit nothing until they reach home.
function unload(g,s,m,actors,t){
 const r=missionRoute(s,m),ratio=actors.length/(m.loadedCount||m.members.length);
 const load={...m.cargo},delivered={},left={};
 if(m.regaliaCargo){load[m.regaliaCargo.material]=m.regaliaCargo.amount;delete m.regaliaCargo}
 for(const [k,n] of Object.entries(load)){
  if(!n)continue;
  const surviving=amount(n*ratio);
  const take=Math.min(surviving,Math.max(0,cap(g,t,k)-Math.ceil(materials.includes(k)?read(t,k):(t[k]||0))));
  if(materials.includes(k))ATSRegalia.forge(t).stock[k]+=take;
  else t[k]=(t[k]||0)+take;
  if(take)delivered[k]=take;
  if(surviving>take)left[k]=surviving-take;
 }
 m.cargo=m.returning?{}:left;m.loadedCount=actors.length;
 const text=describe(delivered)||'No cargo';
 if(r){
  r.last=text+(m.returning?' recovered':' delivered');
  r.status=m.returning?'Home':describe(left)?'Returning excess cargo':'Returning home';
 }
 return text;
}
function panel(g,s,refresh){
 const node=(tag,text='',cls='')=>{const e=document.createElement(tag);e.textContent=text;e.className=cls;return e};
 const note=text=>node('p',text,'rv-note');
 const section=()=>node('section','','rv-card vc-box');
 const button=(text,click,cls='')=>{
  const b=node('button',text,'button '+cls);b.type='button';b.onclick=click;return b;
 };
 function menu(root,title,entries,value){
  const label=node('label',title),select=node('select');select.setAttribute('aria-label',title);
  for(const [id,name] of entries){
   const o=node('option',name);o.value=id;o.selected=same(id,value);select.append(o);
  }
  label.append(select);root.append(label);return select;
 }
 const root=node('div'),top=section(),want=goals(g,s),due=incoming(g,s),missing=needs(g,s);
 top.append(node('h3',s.name+' · Trade'),node('strong',describe(missing)?'Needs '+describe(missing):'All requested stores covered'));
 if(describe(due))top.append(note('On the way · '+describe(due)));
 if(policy(g,s))top.append(note('Trade policy · 25% larger loads and 25% shorter intervals.'));
 const detail=node('details'),stock=node('div','','rv-grid vc-grid'),inputs={};
 detail.append(node('summary','Requests and reserves'),note('Set the total stock you want. Leave a box empty for automatic requests. Trade protects these amounts, building funds and the reserves below.'));
 for(const key of keys){
  const label=node('label',goods[key]+' · '+read(s,key)+' in store'),input=node('input');
  input.type='number';input.inputMode='numeric';input.min=0;input.max=cap(g,s,key);
  input.setAttribute('aria-label',goods[key]+' target');input.placeholder='Auto · '+want[key];input.value=s.tradeGoals?.[key]??'';
  inputs[key]=input;label.append(input);stock.append(label);
 }
 const ration=menu(stock,'Food per resident',[1.5,3,5].map(n=>[n,n+' food']),s.realmReserve||1.5);
 const wood=menu(stock,'Keep timber',[20,60,120].map(n=>[n,n+' timber']),s.tradeTimber||20);
 const err=note('');err.setAttribute('role','status');
 detail.append(stock,err,button('Save requests',()=>{
  const entries=values(k=>inputs[k].value===''?null:inputs[k].valueAsNumber);
  const result=setGoals(g,s,entries,Number(ration.value),Number(wood.value));
  if(result.ok)refresh(result.reason);else err.textContent=result.reason;
 },'primary'));
 top.append(detail);root.append(top);
 const others=g.settlements.filter(t=>valid(t)&&t!==s);
 if(others.length){
  const builder=section(),pair=node('div','','rv-grid vc-grid'),options=node('div','','rv-grid vc-grid');
  builder.append(node('h4','Recurring route'));
  const direction=menu(pair,'Direction',[['out','Send to'],['in','Receive from']],'out');
  const partner=menu(pair,'Village',others.map(t=>[t.id,t.name]),others[0].id);
  const mode=menu(options,'Cargo',Object.entries(modes),'needs');
  const interval=menu(options,'Interval',[[45,'45 sec'],[90,'90 sec'],[180,'3 min']],90);
  const info=note(''),save=button('Open route',()=>{
   const [a,b]=ends(),res=connect(g,a,b.id,mode.value,Number(interval.value));
   if(res.ok)refresh(res.reason);else info.textContent=res.reason;
  },'primary');
  function ends(){
   const other=others.find(t=>same(t.id,partner.value));
   return direction.value==='out'?[s,other]:[other,s];
  }
  function update(reset){
   const [a,b]=ends(),prior=links(a).find(r=>r.targetId===b.id);
   if(reset){mode.value=prior?.mode||'needs';interval.value=prior?.interval||90}
   save.textContent=prior?'Update route':'Open route';
   const next=describe(cargo(g,a,b,{mode:mode.value}));
   info.textContent=a.name+' → '+b.name+' · '+Math.round(distance(a,b))+' paces. '+
    (next?'Next load · '+next+'.':materials.includes(mode.value)&&a.forge?.share===false?'Material sharing is off at the forge.':'Waiting for surplus or a request.');
  }
  direction.onchange=partner.onchange=()=>update(true);mode.onchange=()=>update(false);update(true);
  builder.append(pair,options,info,save);root.append(builder);
 }else top.append(note('Settle another village to open a route.'));
 const all=routes(g),outgoing=links(s);
 if(outgoing.length)root.append(node('h4','Outgoing · '+outgoing.length));
 for(const r of outgoing){
  const t=g.settlement(r.targetId),m=trip(s,r),row=section(),actions=node('div','','rv-row');
  const cadence=r.interval*(policy(g,s)?.75:1);
  row.append(node('strong','→ '+(t?.name||'Lost village')),note(modes[r.mode]+' · '+cadence+'s · '+(r.regular?'Quick route':'Recurring')));
  const status=node('p',(r.risk?'⚠ ':'')+(r.paused&&!m?'Paused':r.status));status.setAttribute('role','status');row.append(status);
  if(r.last)row.append(note('Last trip · '+r.last));
  if(m){
   const carrier=all.find(x=>x.route===r)?.carrier,target=m.returning?s:t;
   if(carrier&&target)row.append(note(Math.round(distance(carrier,target))+' paces to '+target.name));
  }
  if(!r.paused&&valid(t)){
   const d=m&&escort(g,m);
   if(d)row.append(note(d.name+' escorting'));
   else{
    const groups=Object.values(g.champions.divisions).filter(x=>!x.escort&&g.apesById.get(x.commanderId)?.hp>0);
    if(groups.length&&(m||g.time>=r.next)){
     const pick=menu(row,'Champion division',groups.map(x=>[x.id,x.name]),groups[0].id);
     actions.append(button(m?'Escort trip':'Send escorted',()=>{
      if(m){
       if(ATSRealm.escort(g,pick.value,m.id))refresh('Escort assigned until the carriers return.');
       else status.textContent='Carriers unavailable.';
      }else{
       const result=send(g,s,r,pick.value);
       if(result.ok)refresh(result.reason);else status.textContent=result.reason;
      }
     }));
    }else if(r.risk)row.append(note('Clear the route or form a Champion division to escort a shipment.'));
   }
  }
  actions.append(button(r.paused?'Resume':m?'Pause after trip':'Pause',()=>{
   r.paused=!r.paused;if(!m)r.status=r.paused?'Paused':'Ready to depart';
   refresh(r.paused?'Future departures paused.':'Departures resumed.');
  }));
  if(m&&!m.returning)actions.append(button('Bring home',()=>{
   const actors=m.members.map(id=>g.apesById.get(id)).filter(a=>a?.hp>0&&a.kingdomMission?.id===m.id);
   if(active(m)&&!m.returning)turn(g,m,actors,'Recalled');
   r.status='Bringing cargo home';r.paused=true;refresh('Carriers recalled and route paused.');
  }));
  if(!m)actions.append(button('Close route',()=>refresh(remove(s,r).reason)));
  row.append(actions);root.append(row);
 }
 const inbound=all.filter(x=>x.target===s);
 if(inbound.length){
  const inboundBox=section();inboundBox.append(node('h4','Incoming · '+inbound.length));
  for(const x of inbound)inboundBox.append(note(x.source.name+' · '+modes[x.route.mode]+' · '+x.route.status));
  root.append(inboundBox);
 }
 return root;
}
// Tiny pennants distinguish supplies from ordinary foragers at field zoom.
// Draw over the existing animated carrier and respect reduced motion.
if(window.ATSRenderer){
 const draw=ATSRenderer.prototype.drawApe;
 const colors={food:'#e7af53',wood:'#b88461',iron:'#9fbbd3',resin:'#8bce80',crystal:'#76e6df'};
 ATSRenderer.prototype.drawApe=function(c,a,...args){
  const result=draw.call(this,c,a,...args),pack=a.kingdomMission?.pack;
  if(!pack||a.hp<=0||this.camera?.zoom<.62)return result;
  const drift=this.reducedMotion?0:Math.sin((this.time||0)*5+(a.phase||0))*1.5;
  c.save();c.translate(-10,-24);
  c.fillStyle='#3e2c1e';c.fillRect(-1,-14,2,21);
  c.beginPath();c.moveTo(0,-14);c.lineTo(14,-13+drift);c.lineTo(10,-9+drift);
  c.lineTo(14,-5+drift);c.lineTo(0,-6);c.closePath();
  c.fillStyle=a.kingdomMission.returning?'#fff3c8':colors[pack];c.fill();
  c.strokeStyle='#53371e';c.lineWidth=1;c.stroke();
  c.fillStyle='#2d5549';c.fillRect(3,-12,4,4);c.restore();
  return result;
 };
}
window.ATSTrade={panel,needs,routes,goals,setGoals,reserves,connect,remove,service,send,inspect,unload,read,cap,incoming,turn,goods};
})();
