/* A charter belongs to a particular governor. Only IDs live in campaign saves.
   A damaged hall or a population dip suspends benefits without losing orders. */
(()=>{
'use strict';
const minimum=100, bonus=1.2, food=150, wood=120;
const fail=reason=>({ok:false,reason});
const success=reason=>({ok:true,reason});
const crowned=s=>s?.archGovernorId!=null && s.archGovernorId===s.governorId;
function charter(g,s){
 if(!s)return null;
 const home=crowned(s)?s:s.regionalSeatId!=null?g.settlement(s.regionalSeatId):null;
 if(!crowned(home)||!(g.apesById.get(home.governorId)?.hp>0))return null;
 return home;
}
function seat(g,s){
 if(!s||s.population<minimum)return null;
 const home=charter(g,s);
 if(!home||home.population<minimum||!g.colonies.governmentHall(home))return null;
 // Most villages have no charter. Avoid building a member list in combat modifiers.
 return g.settlements.some(t=>t!==home&&t.regionalSeatId===home.id&&t.population>=minimum&&!crowned(t))?home:null;
}
function members(g,home){
 if(!home||seat(g,home)!==home)return [];
 return [home,...g.settlements.filter(t=>t!==home&&t.population>=minimum&&charter(g,t)===home)];
}
const factor=(g,s)=>seat(g,s)?bonus:1;
function disband(g,home){
 if(home.archGovernorId==null)return fail('There is no regional appointment here.');
 delete home.archGovernorId;
 for(const t of g.settlements)if(t.regionalSeatId===home.id)delete t.regionalSeatId;
 g.kingdom.event(home,'charter-ended','Regional command ended. Villages keep their local orders.');
 return success('Regional command ended.');
}
function available(g,home,t){
 return !!t&&t!==home&&g.settlements.includes(t)&&t.population>=minimum&&!charter(g,t);
}
function blocked(g,s,t){
 if(charter(g,s))return 'This village already belongs to a region.';
 if(!(s.population>=minimum))return 'Grow this village to 100 residents.';
 if(!g.colonies.governmentHall(s))return 'Complete a Government Hall here.';
 const a=g.apesById.get(s.governorId);
 if(!a||a.hp<=0||a.kingdomMission||a.divisionId)return 'Appoint an available governor here.';
 if(!available(g,s,t))return 'Choose a second unassigned village with at least 100 residents.';
 if(!(s.food>=food&&s.wood>=wood))return 'Stock '+food+' food and '+wood+' timber for the appointment.';
 return '';
}
function promote(g,s,t){
 const reason=blocked(g,s,t);
 if(reason)return fail(reason);
 const a=g.apesById.get(s.governorId);
 if(!ATSArchArmor.equip(g,s,a))return fail('The governor could not receive ceremonial armor.');
 s.food-=food;s.wood-=wood;
 delete s.regionalSeatId;
 s.archGovernorId=a.id;t.regionalSeatId=s.id;
 g.kingdom.event(s,'charter','An Arch Governor now leads '+s.name+' and '+t.name+'.');
 return success('Arch Governor appointed.');
}
function assign(g,home,t,join){
 if(!t||t===home||charter(g,home)!==home)return fail('Select a regional seat and another village.');
 if(join){
  if(!available(g,home,t)||home.population<minimum||!g.colonies.governmentHall(home))return fail('Both villages need 100 residents and the seat needs an operating Government Hall.');
  t.regionalSeatId=home.id;
 }else{
  if(charter(g,t)!==home)return fail('This village belongs to another command.');
  delete t.regionalSeatId;
 }
 g.kingdom.event(home,'region-change',t.name+(join?' joined':' left')+' the region.');
 return success('Region updated.');
}
function panel(g,s,change,{el,button,select,priorities}){
 const box=el('section','gov-region'),home=charter(g,s),active=seat(g,s);
 const note=text=>box.appendChild(el('p','',text));
 box.append(el('h3','',home?'Regional command · '+home.name:'Regional government'));
 if(active)note('Regional bonus active · 20% faster food production, construction, training and armor forging.');
 if(home&&home!==s){
  if(!active)note('Regional orders are suspended. The seat needs a working hall and at least two villages must qualify, including the seat.');
  note('Manage regional orders from '+home.name+'.');
  box.append(button('Leave region',()=>change(assign(g,home,s,false))));
  return box;
 }
 const choices=g.settlements.filter(t=>available(g,s,t));
 if(!home){
  note('At 100 residents, build a Government Hall and promote a governor to lead two or more villages. Each village needs 100 residents. Only the seat needs a hall.');
  if(s.population<minimum){note(s.population+' / 100 residents');return box}
  if(!g.colonies.governmentHall(s)){
   const entry=g.colonies.catalog(s).find(i=>i.kind==='governmentHall');
   if(entry){
    const b=button('Commission Government Hall · '+entry.cost.wood+' timber, '+entry.cost.food+' food',()=>change(g.colonies.commission(s.id,'governmentHall')));
    b.disabled=!entry.available;box.append(b);if(entry.reason)note(entry.reason);
   }
   return box;
  }
  note('Promotion equips the Arch Governor with heavy armor. Replacing the leader ends the region.');
 }else{
  if(!active)note('Command suspended. Restore the hall and maintain 100 residents at the seat and at least one other member village.');
  for(const t of g.settlements.filter(t=>charter(g,t)===s)){
   const row=el('div','gov-member');
   row.append(el('strong','',t.name+' · '+t.population+(t===s?' · Seat':'')+(t.population<minimum?' · Suspended':'')));
   if(active&&t.population>=minimum&&t!==s){
    if(t.governorId!=null)row.append(select('Local priority',priorities.map(([k,n])=>[k,n]),t.governorFocus||'auto',v=>change(ATSCities.setFocus(g,t,v))));
    else row.append(el('small','','Appoint a local governor to delegate village priorities.'));
   }
   if(t!==s)row.append(button('Release '+t.name,()=>change(assign(g,s,t,false))));
   box.append(row);
  }
 }
 let target=choices[0];
 if(target)box.append(select(home?'Add another village':'Second village',choices.map(t=>[t.id,t.name+' · '+t.population]),target.id,id=>{target=choices.find(t=>String(t.id)===id)}));
 if(!home){
  const reason=blocked(g,s,target);
  const b=button('Promote to Arch Governor · '+food+' food, '+wood+' timber',()=>change(promote(g,s,target)));
  b.disabled=!!reason;box.append(b);if(reason)note(reason);
 }else{
  if(target)box.append(button('Add village',()=>change(assign(g,s,target,true))));
  if(active||window.ATSRegionalForces?.status(g,s)?.count)box.append(ATSRegionalForces.panel(g,s,change));
  const end=button('End regional command',()=>{
   end.replaceWith(button('Confirm disbanding this region',()=>change(disband(g,s))),button('Cancel',()=>change()));
  });
  box.append(end);
 }
 return box;
}
window.ATSRegions={seat,members,factor,charter,promote,assign,disband,panel};
})();
