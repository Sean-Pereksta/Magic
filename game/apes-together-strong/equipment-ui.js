/* Mobile-sized camp/workshop management. Production belongs to outfitting.js. */
(() => {
'use strict';
const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n};
const button=(text,fn)=>{const b=el('button',text,'button');b.type='button';b.addEventListener('click',fn);return b};
const species=['gorilla','chimpanzee','orangutan','gibbon','mandrill','capuchin'];
class EquipmentUI{
 constructor(root,options){this.root=root;this.getGame=options.getGame;this.onChange=options.onChange||(()=>{});this.selected=null;this.section='weapon';this.scope='selected';this.quantity='1';this.custom={};root.classList.add('equipment-panel');
  if(!document.getElementById('equipmentStyles')){const s=el('style');s.id='equipmentStyles';s.textContent='.equipment-panel{margin-top:24px;border-top:1px solid #405b51;padding-top:20px}.equipment-panel h3{color:#e7c47e}.equipment-panel p,.equipment-panel small{font-size:12px;line-height:1.6;color:#b7c9b8}.equipment-toolbar,.equipment-tabs{display:flex;gap:9px;flex-wrap:wrap;margin:12px 0}.equipment-toolbar label{flex:1;min-width:140px;font-size:12px}.equipment-panel select,.equipment-panel input{display:block;box-sizing:border-box;width:100%;margin-top:5px;border:1px solid #516b58;border-radius:4px;background:#102d2c;color:#ead8ae;padding:10px;min-height:44px}.equipment-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,235px),1fr));gap:12px}.equipment-card{background:#112b29;border:1px solid #456047;border-radius:7px;padding:14px;min-width:0}.equipment-card strong{display:block;color:#e5c68b}.equipment-card small{display:block;margin:8px 0}.equipment-panel .button{font-size:12px;min-height:44px;margin:3px}.equipment-panel .button:disabled{opacity:.45}.equipment-tabs [aria-pressed=true]{background:#b79c60;color:#132f29}.equipment-queue{display:grid;gap:8px;margin:16px 0}.equipment-job{border:1px solid #4d5a43;border-radius:5px;padding:10px;font-size:12px;color:#d5dcb9}.equipment-job progress{width:100%;height:8px;accent-color:#d8b769;display:block;margin:8px 0}.equipment-notice{color:#edc982!important}.equipment-presets{margin:18px 0;padding:12px;border:1px solid #456047}.equipment-presets summary{cursor:pointer;min-height:32px;color:#e5c68b}';document.head.append(s)}
 }
 static mount(root,options){return new EquipmentUI(root,options)}
 changed(){this.onChange();this.update()}
 preview(card,g,it){
  if(!it.standardArmor&&!it.royalSet)return;
  const a=it.king?{...g.king,outfit:{royal:it.id}}:{species:this.scope.startsWith('species:')?this.scope.split(':')[1]:'gorilla',outfit:{body:it.id}};
  const options={king:!!it.king,tribeId:g.tribe?.id||g.king.tribeId},art=window.ATSOutfitArt;
  const atlas=art?.marchFor?.(a,options),base=art?.marchBase?.(a,options);
  if(!atlas)return;const canvas=el('canvas');canvas.width=240;canvas.height=180;canvas.style.cssText='display:block;max-width:100%;height:112px;margin:8px auto';canvas.setAttribute('aria-label',it.label+' illustrated appearance');card.append(canvas);
  const asset=window.ATSVisualAssets;
  const draw=name=>{
   const im=asset?.get('characters-'+name),f=asset?.manifest?.characters?.frames?.[name]?.['0:0'];
   if(!im||!f)return false;
   const c=canvas.getContext('2d'),scale=Math.min(210/f.w,166/f.h);
   c.clearRect(0,0,240,180);c.imageSmoothingEnabled=false;
   c.drawImage(im,f.x,f.y,f.w,f.h,(240-f.w*scale)/2,174-f.h*scale,f.w*scale,f.h*scale);
   return true;
  };
  if(!draw(atlas)){
   draw(asset?.compactFor?.(atlas)||base);
   asset?.preload?.(['characters-'+atlas]).then(()=>{if(canvas.isConnected)draw(atlas)});
  }
 }
 commission(g,e,current,it,ids){
  if(it.path){this.pendingPath=it.id;this.update();return}
  e.orderBatch(current.s.id,current.w.id,it.id,ids,it.king?1:this.quantity);this.changed();
 }
 select(label,values,value,change){const wrap=el('label',label),s=el('select');s.setAttribute('aria-label',label);for(const [id,name] of values){const o=el('option',name);o.value=id;o.selected=id===value;s.append(o)}s.addEventListener('change',()=>change(s.value));wrap.append(s);return wrap}
 recipients(e,s){if(this.scope==='residents')return (e.g.settlementMembers.get(s?.id)||[]).filter(a=>a.hp>0&&a.state!=='young'&&!a.recoveryRemaining&&!a.kingdomMission&&!a.expeditionCargo).map(a=>a.id);const [scope,value]=this.scope.split(':');return e.outfitRecipients(scope,s,value).map(a=>a.id)}
 update(){
  const g=this.getGame();if(!g)return;const e=g.equipment;e.initOutfitting();const stations=e.stations();if(!stations.some(p=>p.w.id===this.selected))this.selected=stations.slice().sort((a,b)=>Math.hypot(g.king.x-a.w.x,g.king.y-a.w.y)-Math.hypot(g.king.x-b.w.x,g.king.y-b.w.y))[0]?.w.id||null;
  const current=stations.find(p=>p.w.id===this.selected),root=this.root;root.replaceChildren();window.ATSOrderGallery?.setup(root,current,e,current?this.recipients(e,current.s).length:0);
  const toolbar=el('div',null,'equipment-toolbar');toolbar.append(this.select('Crafting station',stations.map(p=>[p.w.id,p.s.name+' · '+(p.camp?'Camp':'Workshop')+' · '+Math.round(Math.hypot(g.king.x-p.w.x,g.king.y-p.w.y))+' paces']),this.selected,v=>{this.selected=v;this.update()}));
  const scopes=[['selected','Selected apes'],['residents','Village adults'],['defenders','Village defenders'],['king','King'],...species.map(s=>['species:'+s,s]),...Object.entries(g.champions.divisions||{}).map(([id,d])=>['division:'+id,d.name||id])];
  toolbar.append(this.select('Recipients',scopes,this.scope,v=>{this.scope=v;this.update()}),this.select('Quantity',[['1','Equip 1'],['5','Equip 5'],['10','Equip 10'],['all','All eligible']],this.quantity,v=>{this.quantity=v;this.update()}));root.append(toolbar);

  if(!current)root.append(el('p','Found your first settlement to open camp crafting.'));
  const tabs=el('div',null,'equipment-tabs');for(const [id,name] of [['body','Armor'],['weapon','Weapons'],['shield','Shields'],['utility','Utility']]){const b=button(name,()=>{this.section=id;this.update()});b.setAttribute('aria-pressed',String(this.section===id));tabs.append(b)}window.ATSOrderGallery?.tabs(tabs);root.append(tabs);
  if(window.ATSRegalia){
   const forge=button('Regional armor',()=>{this.section='regalia';this.update()});
   forge.setAttribute('aria-pressed',String(this.section==='regalia'));tabs.append(forge);
   if(this.section==='regalia'){
    for(const label of [...toolbar.children].slice(1))label.hidden=true;
    if(current&&g.settlements.includes(current.s))root.append(window.ATSRegalia.panel(g,current.s,()=>this.changed()));
    else root.append(el('p','Select a village crafting station to open its regional forge.'));
    return;
   }
  }
  if(this.section==='body')root.append(el('p',this.scope==='king'?(e.armorPath()?'Warlord path: '+e.armorPath()+'. This choice is permanent for this run.':'Age 1 and Age 2 armor lead to one permanent Warlord path. Compare command, power and shadow before choosing.'):'Three armor tiers for every species. Each tier increases maximum health and protection; heavy armor trades speed for durability.'));
  const grid=el('div',null,'equipment-grid');for(const it of e.outfitCatalog(current?.s.id,current?.w.id).filter(i=>this.section==='body'?(this.scope==='king'?i.royalSet:i.standardArmor):i.slot===this.section)){
   const card=el('div',null,'equipment-card');card.dataset.armorId=it.id;card.append(el('strong',it.label));this.preview(card,g,it);const effects=[];if(it.health)effects.push('+'+Math.round(it.health*100)+'% maximum health');if(it.speed>1)effects.push('+'+Math.round((it.speed-1)*100)+'% King speed');if(it.auraSpeed)effects.push('Nearby troops +'+Math.round((it.auraSpeed-1)*100)+'% speed');if(it.commandSpeed)effects.push(Math.round((1-it.commandSpeed)*100)+'% shorter command recovery');if(it.suspicion)effects.push(Math.round((1-it.suspicion)*100)+'% less alarm buildup');if(it.maxHp)effects.push(it.maxHp+' King HP');if(it.reduction)effects.push(Math.round(it.reduction*100)+'% protection');if(it.damage>1)effects.push(Math.round((it.damage-1)*100)+'% melee damage');if(it.shieldHp)effects.push(it.shieldHp+' frontal shield durability');if(it.speed<1)effects.push(Math.round((1-it.speed)*100)+'% slower');if(it.stealth!==undefined&&it.stealth!==1)effects.push(Math.round(Math.abs(it.stealth-1)*100)+'% '+(it.stealth<1?'less':'more')+' detectable');for(const [key,label] of [['climb','climbing'],['sabotage','sabotage'],['breach','gate damage'],['build','construction'],['lumber','chopping'],['ranged','ranged damage']])if(it[key]&&it[key]!==1)effects.push(Math.round((it[key]-1)*100)+'% '+label);if(it.carry)effects.push('Carry '+it.carry+' gathered supplies');if(it.medical)effects.push('4 safe-area healing for 1 food every 4s');if(it.rally)effects.push('+2s rally');if(it.guard)effects.push(Math.round(it.guard*100)+'% additional protection (33% total cap)');if(it.legacy)effects.push({cuffs:'35% stronger punches',spear:'Stronger thrown spears',torch:'65% building damage; visible flame'}[it.id]);
   card.append(el('small',effects.join(' · ')),el('small',it.king?'King only':it.species.join(', ')),el('small',it.wood+' timber + '+it.food+' food'+(it.rare?' + '+it.rare+' heartwood':'')+' · '+it.seconds+'s per recipient'),el('small',it.equipped+' equipped · '+it.queued+' queued'));
   const ids=it.king?['king']:this.recipients(e,current?.s),eligible=ids.filter(id=>e.outfitEligible(id==='king'?g.king:g.apesById.get(id),it)&&!e.queue.some(j=>j.actorId===id)&&!e.batches.some(b=>ATSOutfitItems[b.item]?.slot===it.slot&&b.ids.slice(b.index).includes(id))).length,reason=it.reason||(!eligible?'No eligible recipients, or this equipment slot is already queued.':'Ready · '+eligible+' eligible');card.append(el('small',reason));
   const cap=g.populationLimit||1000;
   const available=current&&!it.reason?Math.max(0,Math.min(eligible,it.king?1:this.quantity==='all'?cap:Number(this.quantity),Math.floor(current.s.wood/Math.max(1,it.wood)),Math.floor(current.s.food/Math.max(1,it.food)),it.rare?Math.floor(e.rareMaterials/it.rare):cap,it.id==='torch'?24-e.torchIds.size-e.queue.filter(j=>j.kind==='torch').length-e.batches.filter(b=>b.item==='torch').reduce((n,b)=>n+b.ids.length-b.index,0):cap)):0;
   if(available)card.append(el('small','Order total · '+available*it.wood+' timber · '+available*it.food+' food'+(it.rare?' · '+available*it.rare+' heartwood':'')+' · '+available*it.seconds+'s of work'));
   else if(!it.reason&&eligible)card.append(el('small','Insufficient supplies or no capacity for this order.'));
   const buy=button(it.king?'Fit King armor':available?'Order for '+available:'Unavailable',()=>this.commission(g,e,current,it,ids));buy.disabled=!available||e.batches.length>=16;card.append(buy);
   if(!it.king){const pick=button(this.custom[it.slot]===it.id?'✓ In custom loadout':'Add to custom loadout',()=>{this.custom[it.slot]=it.id;this.update()});pick.setAttribute('aria-pressed',String(this.custom[it.slot]===it.id));card.append(pick)}window.ATSOrderGallery?.decorate(card,it,effects,eligible,available,reason,buy,it.king?null:card.lastElementChild);grid.append(card);
  }
  const filter=el('label'),check=el('input');check.type='checkbox';check.style.cssText='width:auto;display:inline;min-height:auto;margin:8px';check.checked=!!this.readyOnly;
  const empty=el('p','No matching orders. Change recipients, choose another station or turn off the ready filter.');const apply=()=>{this.readyOnly=check.checked;for(const card of grid.children)card.hidden=this.readyOnly&&card.querySelector('button')?.disabled;empty.hidden=[...grid.children].some(c=>!c.hidden)};
  check.onchange=apply;filter.append(check,'Show only orders I can place now');apply();root.append(filter,grid,empty);
  if(this.pendingPath){const it=ATSOutfitItems[this.pendingPath],box=el('div',null,'equipment-card'),title=el('strong','Choose '+it.label+'?');box.setAttribute('role','dialog');box.setAttribute('aria-label','Confirm permanent Warlord path');box.append(title,el('p','This path becomes permanent when fitting completes. You can cancel the queued fitting before completion. The other two paths will then be unavailable for this run.'),button('Choose '+it.path+' path',()=>{if(current)e.orderBatch(current.s.id,current.w.id,it.id,['king'],1);this.pendingPath=null;this.changed()}),button('Keep comparing',()=>{this.pendingPath=null;this.update()}));root.append(box)}
  if(e.armor)root.append(el('p','King: '+e.armor.label+' · '+Math.ceil(g.king.hp)+' / '+g.king.maxHp+' HP.'));
  const presets=el('details',null,'equipment-presets');presets.append(el('summary','Army loadouts & custom presets'));for(const [id,p] of Object.entries({...ATSLoadouts,...e.loadouts})){const row=el('div');row.append(el('small',p.name+': '+p.items.map(i=>ATSOutfitItems[i].label).join(' · ')));const b=button('Equip '+p.name,()=>{e.orderLoadout(current.s.id,current.w.id,id,this.recipients(e,current.s),this.quantity);this.changed()});b.disabled=!current||this.scope==='king';row.append(b);presets.append(row)}
  const name=el('input');name.placeholder='Custom loadout name';name.maxLength=36;name.setAttribute('aria-label','Custom loadout name');presets.append(el('p','Custom selection: '+Object.values(this.custom).map(id=>ATSOutfitItems[id].label).join(', ')),name,button('Save custom loadout',()=>{if(e.saveLoadout(name.value,Object.values(this.custom)))this.changed()}));root.append(presets);
  const queue=el('div',null,'equipment-queue');queue.append(el('strong','Production · '+e.batches.length+' / 16 batches · '+e.queue.length+' legacy orders'));
  for(const b of e.batches){const it=ATSOutfitItems[b.item],row=el('div',null,'equipment-job');row.append(el('strong',it.label+' · '+b.completed+' equipped · '+(b.ids.length-b.index)+' assigned'),el('p',e.batchState(b)));const p=el('progress');p.max=it.seconds;p.value=b.progress;p.setAttribute('aria-label',it.label+' fitting progress');row.append(p,button('Cancel batch',()=>{e.cancelBatch(b.id);this.changed()}));queue.append(row)}
  for(const j of e.queue){const it=j.kind==='armor'?ATSKingArmor[j.armorLevel-1]:ATSEquipmentGear[j.kind],row=el('div',null,'equipment-job');row.append(el('strong',it.label),el('p',e.state(j)));const p=el('progress');p.max=j.duration;p.value=j.progress;row.append(p,button('Cancel',()=>{e.cancel(j.id);this.changed()}));queue.append(row)}
  if(!e.queue.length&&!e.batches.length)queue.append(el('p','No equipment in production. Continue playing to complete fitting.'));const details=el('details',null,'equipment-presets');details.append(el('summary','Manage production · '+(e.batches.length+e.queue.length)+' active orders'),queue);toolbar.before(details);const status=el('p',e.status,'equipment-notice');status.setAttribute('role','status');if(e.status)toolbar.before(status);
 }
}
window.ATSEquipmentUI=EquipmentUI;
})();

