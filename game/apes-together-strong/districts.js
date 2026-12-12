/* Village charters use the ordinary building ledger, plot survey and workers.
   No residents, duplicate buildings or resources are created by a charter. */
(()=>{
'use strict';
const C=ATSSettlements.prototype,K=ATSKingdom.prototype;
const plans={
 homes:{name:'Canopy homes',min:6,color:'#ecb86f',stone:1,sector:6,icon:1,
  benefit:'Homes for 20, 44, then 84. Each completed phase adds 8% family growth.',
  waves:[['hut','hut'],['longhouse','nursery'],['canopyHut','rallyGrove']]},
 farms:{name:'Fruit terraces',min:6,color:'#97cb77',stone:3,sector:3,icon:19,
  benefit:'Gardens and orchards feed residents. Each phase adds 8% food production.',
  waves:[['garden','garden'],['orchard','garden'],['orchard','orchard']]},
 works:{name:'Timber works',min:16,color:'#d98561',stone:0,sector:4,icon:2,
  benefit:'Staff workshops with adults. Each phase adds 15% timber output and 5% building speed.',
  waves:[['workshop','store'],['workshop','workshop'],['workshop','store','workshop']]},
 market:{name:'Caravan market',min:24,color:'#7edad6',stone:2,sector:1,icon:24,
  benefit:'Stores hold trade cargo. Each phase adds space for 250 more food and 150 timber.',
  waves:[['store','garden'],['store','workshop'],['store','store','orchard']]},
 aid:{name:'Healing grove',min:40,color:'#d8a9e8',stone:3,sector:5,icon:21,
  benefit:'Every 3 seconds, spend 1 food per wounded resident within 200 paces of the nursery. Heal 4 health for up to 2 residents per phase, even during a raid.',
  waves:[['nursery','store'],['garden','nursery'],['rallyGrove','orchard']]},
 watch:{name:'Gate watch',min:24,color:'#8abada',stone:1,sector:7,icon:4,
  benefit:'Crew the tower with an adult. Each phase adds 10% training speed and scouting range.',
  waves:[['spearTower','training'],['spearBattery','training'],['spearBallista','spearTower']]},
 bastion:{name:'High bastion',min:100,color:'#f17e69',stone:0,sector:2,icon:14,
  benefit:'Staff both towers to cover this approach. Each phase reduces damage to residents inside the village by 5%.',
  waves:[['spearBattery','spearTower'],['spearBallista','training'],['spearBallista','spearBattery']]}
};
const phases=['Found','Expand','Crown'];
// Screen directions follow the field camera, whose world X axis points southeast.
const sectors=['North','Northeast','East','Southeast','South','Southwest','West','Northwest'];
const priorities={near:'Nearest first',armor:'Vehicles first',breach:'Protect lodge',raiders:'Raiders first'};
const alive=o=>o?.hp>0&&!o.dead&&(o.stage??4)===4;
const tower=o=>o.kind==='spearTower'||o.kind==='spearBattery'||o.kind==='spearBallista';
const fail=reason=>({ok:false,reason}),success=reason=>({ok:true,reason});
const known=(list,key)=>Object.hasOwn(list,key);
const data=new WeakMap(),selections=new WeakMap();
function sites(s){
 const residents=s.population||0,early=[6,16,40,60,80,100,125,150,175,200];
 const capacity=early.filter(n=>residents>=n).length+Math.max(0,Math.floor((residents-200)/40));
 return {capacity,next:early.find(n=>n>residents)??(200+40*(1+Math.floor((residents-200)/40)))};
}
function census(g,s){
 const cached=data.get(s);
 if(cached&&cached.time<=g.time&&cached.time+1>g.time)return cached;
 const byId=new Map(),bonus={};
 for(const d of s.districts||[])if(known(plans,d.kind)){
  byId.set(d.id,{d,standing:[0,0,0],level:0,buildings:[],pending:[],offline:[],damaged:[],crew:0,towers:0});
 }
 for(const list of [s.huts,s.structures,s.facilities])for(const building of list||[]){
  if(!building.districtId)continue;
  const state=byId.get(building.districtId);
  if(!state)continue;
  state.buildings.push(building);
  if(!alive(building)){state.offline.push(building);continue}
  state.standing[building.districtWave]++;
  if(tower(building)){
   state.towers++;
   const a=g.apesById?.get(building.staffedBy),station=building.station||building;
   if(a?.hp>0&&a.settlementId===s.id&&!a.kingdomMission&&Math.hypot(a.x-station.x,a.y-station.y)<=42)state.crew++;
  }
  if(building.districtHub)state.hub=building;
  if(building.hp<building.maxHp)state.damaged.push(building);
 }
 for(const p of s.projects||[])if(p.districtId&&!p.done)byId.get(p.districtId)?.pending.push(p);
 for(const state of byId.values()){
  const {d}=state,waves=plans[d.kind].waves;
  while(state.level<d.phase&&state.level<waves.length&&state.standing[state.level]===waves[state.level].length)state.level++;
  bonus[d.kind]=(bonus[d.kind]||0)+state.level;
 }
 const result={byId,bonus,time:g.time};
 data.set(s,result);
 return result;
}
function summary(g,s){
 const count=s.districts?.length||0;
 const active=count?[...census(g,s).byId.values()].filter(row=>row.level>0).length:0;
 const city=window.ATSMetropolis?.info(s);
 const name=active>=16?'Grand capital':active>=10?'Crown city':city?.tier>=3?city.name:
  active>=6?'Provincial city':city?.tier>=2?city.name:active>=3?'Market town':city?.name||'Village';
 return {name,count,active,...sites(s),request:s.districtRequest?.cost||{wood:0,food:0}};
}
function quote(g,s,kind,id){
 const plan=known(plans,kind)&&plans[kind];
 if(!plan)return fail('Choose a district.');
 const state=id?census(g,s).byId.get(id):null;
 if(id&&(!state||state.d.kind!==kind))return fail('District no longer available.');
 const phase=state?.d.phase||0;
 if(phase>=plan.waves.length)return fail('All three phases are complete.');
 const keys=plan.waves[phase],specs=keys.map(key=>g.colonies.buildingSpec(key));
 const cost=specs.reduce((sum,b)=>({wood:sum.wood+b.wood,food:sum.food+b.food}),{wood:0,food:0});
 const min=Math.max(plan.min,[0,60,150][phase]),slots=sites(s);
 const hold=s.population<min?'Requires '+min+' residents.':
  !state&&(s.districts?.length||0)>=slots.capacity?'Another plot opens at '+slots.next+' residents.':
  state?.pending.length?'Finish current construction first.':
  state&&state.level<phase?'Restore the damaged buildings first.':'';
 const missing={wood:Math.max(0,Math.ceil(cost.wood-s.wood)),food:Math.max(0,Math.ceil(cost.food-s.food))};
 const reason=hold||[missing.wood&&missing.wood+' timber',missing.food&&missing.food+' food'].filter(Boolean).join(' and ');
 return {ok:!reason,reason:hold||(reason?'Need '+reason+' more.':''),hold,kind,id,keys,specs,phase,min,cost,missing};
}
function queue(g,s,item,sector){
 const c=g.colonies,plan=plans[item.kind];
 s.districts??=[];
 let d=s.districts.find(d=>d.id===item.id);
 if(!d){
  const startRing=Math.max(1,Math.floor((s.developedRadius-102)/126));
  d={id:s.id+'-district-'+(s.districts.length+1),kind:item.kind,sector,startRing,phase:0};
  s.districts.push(d);
 }
 const bearing=(d.sector-3)*Math.PI/4;
 for(const [i,b] of item.specs.entries()){
  // Reserve supplies now, survey one site per colony tick using the normal
  // retry cursor. Each building stays in the standard queue across saves.
  const survey={ring:d.startRing,startRing:d.startRing,slot:0,bearing};
  const p=c.queue(s,b.kind,null,{commissioned:true,survey});
  const cost={wood:b.wood,food:b.food};
  Object.assign(p,{commissioned:true,commissionKind:item.keys[i],totalWork:b.work,paidCost:cost,
   timber:0,waiting:true,districtId:d.id,districtKind:d.kind,districtWave:d.phase,districtHub:!d.phase&&!i});
  s.commissions.push({id:p.id,projectId:p.id,kind:item.keys[i],status:'queued',cost:{...cost},createdAt:g.time});
 }
 s.wood-=item.cost.wood;s.food-=item.cost.food;
 d.phase++;
 c.trimCommissions(s);s._staffAt=0;c.invalidate(s);data.delete(s);
 if(s.districtRequest?.kind===d.kind&&(s.districtRequest.id??null)===(item.id??null))delete s.districtRequest;
 return {...success(plan.name+' · Phase '+d.phase+' queued. Resume play for builders to start.'),id:d.id};
}
function repair(g,s,row){
 const assigned=new Set(s.projects.filter(p=>!p.done).map(p=>p.structureId));
 const target=[...row.offline,...row.damaged].find(o=>!assigned.has(o.id));
 if(!target)return fail('No further repairs needed.');
 const home=s.huts.includes(target),kind=home?(alive(target)?'repairHut':'rebuildHut'):'repairFacility';
 const cost=kind==='rebuildHut'?6:4;
 if(s.wood<cost)return fail('Repairs need '+cost+' timber.');
 const p=g.colonies.queue(s,kind,target);
 if(!p)return fail('Repair already assigned.');
 s.wood-=cost;p.paidCost={wood:cost,food:0};p.timber=0;
 return success('Repair crew assigned for '+cost+' timber.');
}
function act(g,s,action){
 if(!s||!s.population||g.settlement(s.id)!==s)return fail('Choose an inhabited village.');
 g.colonies.init(s);
 const {type,kind,id,sector,value}=action;
 if(type==='clearRequest'){delete s.districtRequest;return success('Supply request cleared.')}
 if(type==='priority'){
  if(!known(priorities,value))return fail('Choose a tower priority.');
  s.towerPriority=value;return success('Towers · '+priorities[value]);
 }
 if(type==='build'||type==='request'){
  const q=quote(g,s,kind,id);
  if(!q.cost||q.hold)return fail(q.reason);
  if(!id&&(!Number.isInteger(sector)||!sectors[sector]))return fail('Choose a side of the village.');
  if(type==='build')return q.ok?queue(g,s,q,sector):fail(q.reason);
  s.districtRequest={kind,sector,id,cost:q.cost};
  return success('Supply goal saved. Confirm construction once the supplies arrive.');
 }
 const row=census(g,s).byId.get(id);
 if(type==='guard'){
  if(id&&!row?.hub)return fail('Finish or restore the district center first.');
  s.guardDistrict=id||null;s._garrisonAt=0;
  return success(id?'Reserves will guard '+plans[row.d.kind].name+'.':'Reserves will guard the lodge.');
 }
 if(type==='repair'&&row)return repair(g,s,row);
 return fail('No available order.');
}
// Hook the real ledger once the worker completes a project. Do not retain
// object references from the old world after a load.
const finish=C.complete;
C.complete=function(s,p){
 const first=!p.done&&p.completedAt===undefined;
 const result=finish.call(this,s,p);
 if(!first||!p.done||!s.districts?.length)return result;
 data.delete(s);
 if(p.districtId){
  const built=p.structureId?s.huts.find(h=>h.id===p.structureId):this.structure(s,p.id+'-built');
  if(built){
   Object.assign(built,{districtId:p.districtId,districtKind:p.districtKind,districtStone:plans[p.districtKind].stone,
     districtHub:p.districtHub,districtWave:p.districtWave});
   if(built.districtHub)s._garrisonAt=0;
  }
 }
 return result;
};
for(const method of ['damageHut','damageFacility','damageNearby']){
 const underlying=C[method];
 C[method]=function(...args){
  const result=underlying.apply(this,args);
  if(method==='damageNearby'){for(const home of this.game.settlements)if(home.districts?.length)data.delete(home)}
  else if(args[0].districts?.length)data.delete(args[0]);
  return result;
 };
}
const modify=K.modifiers;
K.modifiers=function(s){
 const current=modify.call(this,s);
 if(!s.districts?.length)return current;
 const b=census(this.game,s).bonus;
 // Bonuses stop stacking after three phases per specialty. Extra
 // districts still contribute every building, tower and bed.
 const n=kind=>Math.min(3,b[kind]||0);
 return {...current,growth:current.growth*(1+n('homes')*.08),food:current.food*(1+n('farms')*.08),
  construction:current.construction*(1+n('works')*.05),workshop:(current.workshop||1)*(1+n('works')*.15),
  training:current.training*(1+n('watch')*.1),scout:current.scout*(1+n('watch')*.1),
  defense:current.defense*(1-n('bastion')*.05)};
};
for(const [key,extra] of [['foodCapacity',250],['woodCapacity',150]]){
 const capacity=C[key];
 C[key]=function(s){
  const base=capacity.call(this,s);
  return s.districts?.length?base+extra*Math.min(3,census(this.game,s).bonus.market||0):base;
 };
}
function priority(s,tower,candidates){
 if(s.towerPriority==='armor')return candidates.find(t=>t.vehicleClass||['tank','truck','jeep','apc','ifv'].includes(t.kind));
 if(s.towerPriority==='raiders')return candidates.find(t=>t.raidTarget===s.id||t.structureTarget);
 if(s.towerPriority==='breach')return candidates.reduce((best,t)=>!best||(t.x-s.x)**2+(t.y-s.y)**2<(best.x-s.x)**2+(best.y-s.y)**2?t:best,null);
}
function reservePost(g,s){
 if(!s.guardDistrict)return;
 const o=census(g,s).byId.get(s.guardDistrict)?.hub;
 if(!o)return;
 const a=Math.atan2(o.y-s.y,o.x-s.x);
 for(let i=0;i<4;i++){
  const x=o.x+Math.cos(a+i*Math.PI/2)*64,y=o.y+Math.sin(a+i*Math.PI/2)*64;
  if(!g.world.blocked?.(x,y,14)&&!g.world.waterBlocked?.(x,y,14))return {x,y};
 }
}
const tick=C.tick;
C.tick=function(s,...rest){
 const result=tick.call(this,s,...rest),g=this.game;
 if(!s.population||!s.districts?.length||s.food<=s.population||g.time<(s.nextTreatment||0))return result;
 const board=census(g,s);
 if(!board.bonus.aid)return result;
 s.nextTreatment=g.time+3;
 const treated=new Set();
 for(const row of board.byId.values()){
  if(row.d.kind!=='aid'||!row.level||!row.hub)continue;
  const o=row.hub;
  const targets=g.apeGrid.nearest(o.x,o.y,200,2*row.level,a=>a.settlementId===s.id&&a.hp>0&&a.hp<a.maxHp&&!a.kingdomMission&&!treated.has(a));
  for(const a of targets){
   if(s.food-1<s.population)break;
   a.hp=Math.min(a.maxHp,a.hp+4);s.food-=1;treated.add(a.id);
   o.treatedAt=g.time;
  }
 }
 return result;
};
// Management is paused. Keep the selected charter while supplies, guard
// orders or the construction ledger change and never write UI state to saves.
function node(tag,text,className){
 const el=document.createElement(tag);
 if(text!=null)el.textContent=text;
 if(className)el.className=className;
 return el;
}
function menu(label,values,current,onchange){
 const el=node('label',label),select=node('select');
 select.style.cssText='display:block;width:100%;min-height:42px;margin:4px 0 9px';
 select.setAttribute('aria-label',label);
 for(const [key,title] of values){
  const option=node('option',title);option.value=key;select.append(option);
 }
 select.value=current;select.onchange=()=>onchange(select.value);el.append(select);
 return el;
}
function button(label,fn,primary=false){
 const b=node('button',label,primary?'button primary vc-go':'button');
 b.type='button';b.onclick=fn;
 return b;
}
function overview(s,row,bearing,tint,choose){
 const canvas=node('canvas');canvas.width=620;canvas.height=330;
 canvas.style.cssText='display:block;width:100%;max-width:410px;aspect-ratio:620/330;border-radius:9px;background:#0a211f;margin:7px auto;cursor:pointer;touch-action:manipulation';
 canvas.setAttribute('role','img');
 canvas.setAttribute('aria-label','Village map. '+sectors[bearing]+' sector highlighted. Gold marks the lodge. Green marks standing walls. Coral marks breaches.');
 const c=canvas.getContext('2d');
 const r=Math.max(230,s.radius||0,s.developedRadius||0);
 const scale=134/r;
 const point=o=>[310+(o.x-s.x-o.y+s.y)*scale*1.21,166+(o.y-s.y+o.x-s.x)*scale*.61];
 const dot=(o,size,color)=>{
  const [x,y]=point(o);
  c.fillStyle=color;c.beginPath();c.arc(x,y,size,0,2*Math.PI);c.fill();
 };
 c.save();c.translate(310,166);c.scale(1.96,1);
 const angle=bearing*Math.PI/4-Math.PI/2;
 c.beginPath();c.moveTo(0,0);c.arc(0,0,139,angle-Math.PI/8,angle+Math.PI/8);c.closePath();c.fillStyle=tint+'45';c.fill();
 for(const size of [65,133]){
  c.strokeStyle='#426058';c.lineWidth=1.5;c.beginPath();c.arc(0,0,size,0,2*Math.PI);c.stroke();
 }
 c.restore();
 for(const b of s.barriers||[]){
  const [x,y]=point(b),dx=(b.w||64)>(b.h||16)?(b.w||64)/2:0,dy=dx?0:(b.h||64)/2;
  c.beginPath();c.moveTo(x-(dx-dy)*scale*1.21,y-(dx+dy)*scale*.61);c.lineTo(x+(dx-dy)*scale*1.21,y+(dx+dy)*scale*.61);
  c.strokeStyle=alive(b)?'#7ab49c':'#fd886e';c.lineWidth=b.gate?9:4;c.stroke();
 }
 for(const list of [s.huts,s.facilities,s.structures])for(const b of list||[]){
  if(b.activityZone)continue;
  const active=!!b.districtId&&b.districtId===row?.d.id;
  dot(b,active?10:tower(b)?7:4,b.hp<=0?'#fd886e':active?tint:tower(b)?'#addafb':'#799087');
 }
 for(const p of s.projects||[])if(!p.awaitingPlot&&!p.done&&p.districtId)dot(p,5,'#ffe7bf');
 dot(s,12,'#ffc668');
 c.font='bold 19px system-ui';c.fillStyle='#acc8ba';c.textAlign='center';
 for(const [direction,x,y] of [['N',310,23],['S',310,321],['W',19,172],['E',600,172]])c.fillText(direction,x,y);
 if(choose)canvas.onclick=e=>{
  const rect=canvas.getBoundingClientRect(),x=(e.clientX-rect.left)/rect.width-.5,y=(e.clientY-rect.top)/rect.height-.5;
  if(Math.hypot(x,y)>.05)choose((Math.round(Math.atan2(y,x)*4/Math.PI)+10)%8);
 };
 else canvas.style.cursor='default';
 return canvas;
}
function panel(g,s,refresh){
 const root=node('section',null,'rv-card');
 const ui=selections.get(s)||{kind:s.districtRequest?.kind||'homes',id:s.districtRequest?.id||'',note:''};
 selections.set(s,ui);
 function perform(action){
  const r=act(g,s,action);ui.note=r.reason;
  if(r.id)ui.id=r.id;
  if(r.ok&&refresh)refresh(r.reason);
  else render();
 }
 function render(){
  const stats=summary(g,s),rows=census(g,s).byId;
  const row=rows.get(ui.id),kind=row?.d.kind||ui.kind,plan=plans[kind];
  const sector=row?.d.sector??ui.sector??s.districtRequest?.sector??plan.sector;
  const q=quote(g,s,kind,row?.d.id),order={kind,id:row?.d.id,sector};
  const change=next=>{Object.assign(ui,{note:''},next);render()};
  root.replaceChildren(node('h3',stats.name+' · '+stats.active+' active'));
  root.append(node('p',stats.count+' of '+stats.capacity+' districts · Next plot at '+stats.next+' residents.','rv-note'));
  const note=node('p',ui.note,'vc-note');note.setAttribute('role','status');
  if(ui.note)root.append(note);
  ui.note='';
  if(rows.size){
   const options=[['','Plan a new district']];
   let index=0;
   for(const [id,r] of rows)options.push([id,++index+' · '+plans[r.d.kind].name+' · '+(r.offline.length?'Repair':r.pending.length?'Building':'Phase '+r.level)]);
   root.append(menu('District',options,ui.id,id=>change({id})));
  }
  if(!row){
   const choices=Object.entries(plans).map(([k,p])=>[k,p.name+(s.population<p.min?' · '+p.min+' residents':'')]);
   root.append(menu('District type',choices,kind,k=>change({kind:k,sector:plans[k].sector})));
  }
  const card=node('div'),icon=window.ATSPainted?.icon(plan.icon);
  if(icon){
   const img=node('img');img.alt='';img.width=54;img.height=54;img.src=icon;
   img.style.cssText='float:right;object-fit:contain;margin-left:8px';card.append(img);
  }
  card.append(node('h4',plan.name+(row?' · '+sectors[sector]:'')),node('p',plan.benefit));
  if(row){
   const n=row.standing.reduce((a,b)=>a+b,0),total=plan.waves.slice(0,row.d.phase).flat().length;
   const bar=node('progress');bar.value=n;bar.max=total;bar.setAttribute('aria-label','Buildings standing');
   bar.style.cssText='accent-color:'+plan.color+';width:100%';
   card.append(bar,node('p',n+' / '+total+' standing · '+row.level+' / 3 phases active'+(row.towers?' · '+row.crew+' / '+row.towers+' crews in place':'')));
   for(const job of row.pending){
    card.append(node('p',g.colonies.buildingSpec(job.commissionKind).label+' · '+(job.awaitingPlot?'Surveying':job.treeIds.length?'Clearing':job.waiting?'Queued':Math.floor(job.progress*100)+'%'),'rv-note'));
   }
   const target=[...row.offline,...row.damaged].find(o=>!s.projects.some(p=>p.structureId===o.id&&!p.done));
   if(target)card.append(button('Repair for '+(!alive(target)&&s.huts.includes(target)?6:4)+' timber',()=>perform({type:'repair',id:ui.id})));
   else if(row.offline.length||row.damaged.length)card.append(node('p','Repairs queued.'));
   if(row.hub||s.guardDistrict===ui.id)card.append(button(s.guardDistrict===ui.id?'Return reserves to lodge':'Guard this district',()=>perform({type:'guard',id:s.guardDistrict===ui.id?null:ui.id})));
  }
  root.append(card,overview(s,row,sector,plan.color,row?null:sector=>change({sector})));
  if(!row){
   root.append(menu('Prefer a side',sectors.map((name,i)=>[i,name]),sector,n=>change({sector:Number(n)})));
   root.append(node('p','Tap the map to choose a side. Builders search farther out if blocked.','rv-note'));
  }
  if(q.cost){
   const names=q.specs.map(b=>b.label);
   root.append(node('h4',phases[q.phase]+' · '+q.cost.wood+' timber · '+q.cost.food+' food'));
   root.append(node('p',names.join(' + ')));
   if(q.reason)root.append(node('p',q.reason,'rv-note'));
   if(q.ok)root.append(button(phases[q.phase]+' district',()=>perform({...order,type:'build'}),true));
   else if(!q.hold)root.append(button('Request supplies',()=>perform({...order,type:'request'})));
  }
  const req=s.districtRequest;
  if(req){
   root.append(node('p','Supply goal · '+plans[req.kind].name+' · '+req.cost.wood+' timber and '+req.cost.food+' food. Use Trade to arrange deliveries.','rv-note'));
   root.append(button('Clear request',()=>perform({type:'clearRequest'})));
  }
  root.append(node('h4','Village defense'));
  root.append(menu('Tower priority',Object.entries(priorities),s.towerPriority||'near',value=>perform({type:'priority',value})));
  const focus=rows.get(s.guardDistrict);
  const reserveCount=s.garrison?.reserve||0;
  root.append(node('p','Reserve post · '+(focus?.hub?plans[focus.d.kind].name+' · '+sectors[focus.d.sector]:'Lodge')+' · '+reserveCount+' assigned. Breaches take priority.','rv-note'));
  if(s.guardDistrict&&ui.id!==s.guardDistrict)root.append(button('Guard lodge',()=>perform({type:'guard',id:null})));
  root.append(node('p','A full phase needs every building standing. Village bonuses stack to three phases per type. Extra buildings keep working.','rv-note'));
 }
 render();return root;
}
window.ATSDistricts={summary,panel,act,quote,priority,reservePost,plans,census};
})();
