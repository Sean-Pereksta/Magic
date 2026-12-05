/* Realm orders reuse champion divisions. A convoy escort follows a living
   carrier on both legs and holds its last position when the trip ends. */
(()=>{
'use strict';
const point=p=>({x:p.x,y:p.y});
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const title=a=>a?.champion?.name||a?.veteran?.name||a?.species||'Captain unavailable';
function explored(world,p){
 const size=world.revealCellSize||192;
 return world.discovered?.has(Math.floor(p.x/size)+','+Math.floor(p.y/size));
}
function caravans(g){
 const trips=[];
 for(const source of g.settlements)for(const mission of source.kingdomMissions||[]){
  if(mission.status!=='traveling'||mission.kind!=='supply')continue;
  const carrier=mission.members.map(id=>g.apesById.get(id)).find(a=>a?.hp>0&&a.kingdomMission?.id===mission.id);
  if(!carrier)continue;
  const target=mission.targetId==='king'?g.king:g.settlement(mission.targetId);
  const cargo=mission.regaliaCargo?.material||'supplies';
  const label=source.name+' → '+(target?.name||'King')+' · '+(mission.returning?'returning':cargo);
  trips.push({source,mission,carrier,target,label});
 }
 return trips;
}
const C=ATSChampions.prototype;
const configure=C.configure;
C.configure=function(id,options={}){
 const ok=configure.call(this,id,options);
 if(ok&&(options.stance||options.destination||options.settlementId))delete this.divisions[id].escort;
 return ok;
};
function escort(g,id,missionId){
 const trip=caravans(g).find(t=>t.mission.id===missionId);
 if(!trip||!g.champions.configure(id,{stance:'hold',destination:point(trip.carrier)}))return false;
 g.champions.divisions[id].escort=missionId;
 return true;
}
const plan=C.plan;
C.plan=function(){
 let trips;
 for(const d of Object.values(this.divisions)){
  if(!d.escort||d.suspended)continue;
  trips??=caravans(this.g);
  const trip=trips.find(t=>t.mission.id===d.escort);
  if(trip)d.destination=point(trip.carrier);
  else{
   delete d.escort;
   this.status=d.name+' · Escort ended. Holding the last rendezvous.';
  }
 }
 return plan.call(this);
};
const serialize=C.serialize,restore=C.restore;
C.serialize=function(){
 const data=serialize.call(this);
 for(const row of data.divisions){
  const id=this.divisions[row.id].escort;
  if(id)row.escort=id;
 }
 return data;
};
C.restore=function(data){
 restore.call(this,data);
 if(data?.version!==1||!Array.isArray(data.divisions))return;
 for(const row of data.divisions.slice(0,6)){
  const d=this.divisions[row?.id];
  if(d?.stance==='hold'&&typeof row.escort==='string'&&row.escort.length<=80)d.escort=row.escort;
 }
};
function install({bar,tray,map,getGame,project,center,arm}){
 function el(tag,parent,label){
  const node=document.createElement(tag);
  if(label!=null)node.textContent=label;
  parent.append(node);
  return node;
 }
 function button(parent,label,action){
  const b=el('button',parent,label);
  b.type='button';b.onclick=action;return b;
 }
 function select(parent,label,options,value,change){
  const field=el('label',parent,label),input=el('select',field);
  for(const [id,name] of options)el('option',input,name).value=id;
  if(options.some(([id])=>String(id)===String(value)))input.value=value;
  if(change)input.onchange=()=>change(input.value);
  return input;
 }
 el('style',document.head,`
 #realmPanel{position:absolute;left:50%;transform:translateX(-50%);width:min(370px,90vw);box-sizing:border-box;max-height:calc(100dvh - 155px);overflow:auto;overscroll-behavior:contain;text-align:left;padding:12px;background:#102b27fa;border:1px solid #c1a463;border-radius:12px;box-shadow:0 8px 30px #0009}
 #realmPanel label{display:grid;gap:3px;margin-top:9px;color:#bde8d2}
 #realmPanel select{width:100%;min-width:0}
 #fieldTools #realmPanel :is(button,select),#fieldTools #realmToggle{min-height:44px}
 #realmPanel section{margin-top:12px;padding-top:9px;border-top:1px solid #577366}
 #realmPanel p{margin:7px 2px;line-height:1.45}
 #realmPanel strong{font-size:16px;color:#f7d387}
 @media(max-height:470px){#realmPanel{max-height:calc(100dvh - 108px)}}
 `);
 let owner,divisionId,villageId,site,materials=false;
 const deposits=new Map();
 const shades={iron:'#906658',resin:'#40764d',crystal:'#47648d'};
 function tint(g,key,x,y){
  if(!materials||!window.ATSRegalia)return null;
  if(!deposits.has(key)){
   if(deposits.size>=16384)deposits.clear();
   deposits.set(key,shades[window.ATSRegalia.survey(g.world,x,y).material]);
  }
  return deposits.get(key);
 }
 const open=button(bar,'Realm',()=>{if(panel.hidden)show();else panel.hidden=true});
 open.id='realmToggle';open.hidden=true;
 const panel=el('div',bar);panel.id='realmPanel';panel.hidden=true;
 const selected=g=>g.champions.divisions[divisionId];
 function refresh(){
  const g=getGame();
  if(owner!==g){owner=g;divisionId=villageId=site=null;deposits.clear();panel.hidden=true}
  open.hidden=map.hidden;
  if(map.hidden||!tray.hidden)panel.hidden=true;
  open.setAttribute('aria-expanded',String(!panel.hidden));
 }
 function show(message=''){
  const g=getGame(),c=g.champions;
  tray.hidden=true;panel.hidden=false;open.setAttribute('aria-expanded','true');
  panel.replaceChildren();
  const close=button(panel,'Close',()=>{panel.hidden=true;refresh()});
  close.style.float='right';
  el('strong',panel,'Realm orders');
  const status=el('p',panel,message||'Tap a banner or village. Tap explored ground to survey it.');
  status.setAttribute('role','status');
  if(window.ATSRegalia){
   const toggle=button(panel,materials?'Show terrain':'Show regional materials',()=>{
    materials=!materials;panel.hidden=true;refresh();
   });
   toggle.setAttribute('aria-pressed',String(materials));
  }
  if(site){
   const report=window.ATSRegalia?.survey(g.world,site.x,site.y);
   el('p',panel,[report?.label,Math.round(site.x)+', '+Math.round(site.y)].filter(Boolean).join(' · '));
  }
  const companies=el('section',panel);
  divisionId??=Object.keys(c.divisions)[0]||ATSDivisions[0].id;
  select(companies,'Company banner',ATSDivisions.map(t=>{
   const d=c.divisions[t.id];
   return [t.id,t.name+(d?' · '+d.memberIds.length+' apes':' · unassigned')];
  }),divisionId,id=>{divisionId=id;show()});
  const d=selected(g),trips=caravans(g);
  const villages=g.settlements.filter(s=>s.population>0);
  if(!d){
   const captains=c.roster().filter(a=>c.eligible(a)&&!a.divisionId);
   if(!captains.length)el('p',companies,'Bring an unassigned champion, veteran or level-two trained ape into your field army to lead this company.');
   else{
    const leader=select(companies,'Captain',captains.map(a=>[a.id,title(a)+' · '+a.id]));
    const size=select(companies,'Recruit nearby unassigned followers',[[16,'Up to 16'],[32,'Up to 32'],[64,'Up to 64'],[128,'Up to 128'],[256,'Up to 256']]);
    button(companies,'Raise company',()=>{
     const a=g.apesById.get(leader.value);
     if(!c.eligible(a)||a.divisionId||selected(g))return show('The roster changed. Choose a free captain.');
     const ids=g.followers.filter(b=>b!==a&&!b.divisionId&&!b.recoveryRemaining)
      .sort((b,e)=>distance(a,b)-distance(a,e)).slice(0,Number(size.value)-1).map(b=>b.id);
     if(c.assign(divisionId,a.id,ids))c.configure(divisionId,{stance:'hold',destination:point(a)});
     show(c.status);
    });
   }
  }else{
   const captain=g.apesById.get(d.commanderId);
   const trip=trips.find(t=>t.mission.id===d.escort);
   const order=trip?'Escort '+trip.label:ATSDivisionOptions.stances[d.stance];
   el('p',companies,title(captain)+' · '+(d.suspended?'Standing by':d.fallingBack?'Returning to King':order));
   if(captain?.hp>0)button(companies,'Find banner',()=>{center(captain);panel.hidden=true});
   button(companies,'Hold on map…',()=>{panel.hidden=true;arm('Hold here')});
   button(companies,'Guard King',()=>{c.configure(d.id,{stance:'defendKing'});show(c.status)});
   if(trips.length){
    const convoy=select(companies,'Trade convoy',trips.map(t=>[t.mission.id,t.label]),d.escort);
    button(companies,'Escort round trip',()=>show(escort(g,d.id,convoy.value)?'The company follows the carriers, then holds at the last rendezvous.':'That convoy has finished.'));
   }else el('p',companies,'Dispatch a trade delivery to assign an escort.');
   button(companies,'Release company',()=>{c.disband(d.id);show('Followers return to the King.')});
  }
  if(villages.length){
   const section=el('section',panel);
   const s=villages.find(v=>v.id===villageId)||villages[0];villageId=s.id;
   select(section,'Village orders',villages.map(v=>[v.id,v.name+(v.attack?' · under attack':'')]),s.id,id=>{villageId=id;show()});
   const survey=window.ATSRegalia?.survey(g.world,s.x,s.y);
   el('p',section,[s.population+' residents',Math.floor(s.food)+' food',survey?.label].filter(Boolean).join(' · '));
   if(s.forge?.stock)el('p',section,Object.keys(shades).map(key=>(s.forge.stock[key]||0)+' '+key).join(' · '));
   button(section,'Find village',()=>{center(s);panel.hidden=true});
   if(d)button(section,'Reinforce village',()=>{
    if(!g.settlement(s.id)?.population)return show('Choose an inhabited village.');
    c.configure(d.id,{stance:'defendSettlement',settlementId:s.id,destination:point(s)});
    show(d.name+' ordered to defend '+s.name+'.');
   });
   select(section,'Keep food at home before trade',[[1.5,'1.5 per resident'],[3,'3 per resident'],[5,'5 per resident']],s.realmReserve||1.5,v=>{s.realmReserve=Number(v);show('Trade reserve updated.')});
   select(section,'Minimum guard share · eight or more adults',[[0,'Village default'],[.25,'At least 25%'],[.4,'At least 40%']],s.realmGuard||0,v=>{
    s.realmGuard=Number(v);s._jobsAt=s._garrisonAt=0;show('Guard assignment updated.');
   });
  }
 }
 function tap(action,p,screen){
  const g=getGame(),d=selected(g);
  if(action==='Hold here'){
   if(!d)return show('Select a company.');
   if(!explored(g.world,p))return show('Choose explored ground.');
   g.champions.configure(d.id,{stance:'hold',destination:p});
   return show(d.name+' ordered to hold the marked ground.');
  }
  let nearest=25,hit=null;
  for(const unit of Object.values(g.champions.divisions)){
   const a=g.apesById.get(unit.commanderId);if(!a?.hp)continue;
   const q=project(a),delta=distance(screen,{x:q.x+9,y:q.y-20});
   if(delta<nearest){nearest=delta;hit={unit}}
  }
  for(const s of g.settlements){
   const delta=distance(screen,project(s));
   if(s.population&&delta<nearest){nearest=delta;hit={s}}
  }
  site=explored(g.world,p)?p:null;
  if(hit?.unit)divisionId=hit.unit.id;
  if(hit?.s)villageId=hit.s.id;
  show(hit||site?'':'Explore this ground before surveying it.');
 }
 function paint(ctx,g){
  ctx.save();ctx.font='bold 12px system-ui';ctx.lineWidth=2;
  function route(from,to,color){
   if(!to)return;
   const p=project(from),q=project(to);
   ctx.strokeStyle=color;ctx.setLineDash([5,6]);ctx.beginPath();ctx.moveTo(p.x,p.y);ctx.lineTo(q.x,q.y);ctx.stroke();ctx.setLineDash([]);
  }
  for(const t of caravans(g)){
   route(t.source,t.target,'#d7b77eaa');
   const p=project(t.carrier);
   ctx.fillStyle='#ffba59';ctx.fillRect(p.x-5,p.y-5,10,10);ctx.strokeStyle='#37291e';ctx.strokeRect(p.x-5,p.y-5,10,10);
  }
  for(const s of g.settlements)if(s.attack){
   const p=project(s);ctx.strokeStyle='#ff6558';ctx.beginPath();ctx.arc(p.x,p.y,12,0,Math.PI*2);ctx.stroke();
  }
  for(const t of ATSDivisions){
   const d=g.champions.divisions[t.id],a=d&&g.apesById.get(d.commanderId);
   if(!a?.hp)continue;
   if(!d.suspended)route(a,g.champions.anchor(d),t.color);
   const p=project(a),x=p.x,y=p.y;
   ctx.strokeStyle='#201e17';ctx.fillStyle=d.suspended?'#a9aaa4':t.color;
   ctx.beginPath();ctx.moveTo(x,y);ctx.lineTo(x,y-32);ctx.lineTo(x+25,y-32);ctx.lineTo(x+19,y-23);ctx.lineTo(x+25,y-14);ctx.lineTo(x,y-14);ctx.fill();ctx.stroke();
   const label=t.name+' · '+d.memberIds.length;
   ctx.lineWidth=4;ctx.strokeText(label,x+28,y-18);ctx.fillText(label,x+28,y-18);ctx.lineWidth=2;
  }
  if(materials){
   const y=ctx.canvas.height-58;
   ctx.fillStyle='#091e20';ctx.fillRect(10,y-14,246,26);
   Object.entries(shades).forEach(([name,color],i)=>{
    const x=17+i*80;
    ctx.fillStyle=color;ctx.fillRect(x,y-8,15,15);
    ctx.fillStyle='#fff4c9';ctx.fillText(name,x+21,y+4);
   });
  }
  ctx.restore();
 }
 return {refresh,tap,paint,tint};
}
window.ATSRealm={install,escort,caravans,explored};
})();
