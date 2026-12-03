/* Named households, six one-time encounters and field promotions.
   Durable records live on the King and individual apes, including parent
   snapshots so children retain their history after a parent dies. */
(()=>{
'use strict';
const P=ATSGame.prototype,H=s=>ATSUtil.hash(String(s))>>>0;
const first='Kiri Nuru Beka Asha Ivo Tala Moro Zuri Rumi Nia Tavi Suri Yara Zola Paku Koa'.split(' ');
const houses='Fern Rain Reed Birch Moon Dawn River Pine Sun Mist Ash Fig Moss Jade Cloud Flint'.split(' ');
const alive=a=>a&&a.hp>0, distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const house=a=>a.kin?.house||houses[H(a.id+'house')%houses.length];
const name=a=>a.legendName||a.champion?.name||a.veteran?.name||first[H(a.id)%first.length]+' '+house(a);
const legends=[
 ['Oru the Silverback','gorilla','bulwark','Shelters nearby companions',1150,'#dcecff'],
 ['Ivory Willow','orangutan','masterBuilder','Builds faster when stationed',2200,'#fff1cc'],
 ['Saffron Echo','gibbon','scoutMaster','Discovers more terrain',3150,'#ffc974'],
 ['Indigo Rain','mandrill','pursuitLeader','Quickens nearby followers',4050,'#cda9ff'],
 ['Copper Reed','capuchin','slingerAce','Expert stone thrower',4900,'#ff9973'],
 ['Jade Runner','chimpanzee','climberCaptain','Helps climbers ascend',5900,'#8af2cc']
];
function trails(g){
 const offset=H(g.seed+'trail')/4294967296*Math.PI*2;
 return legends.map(([title,species,archetype,gift,r,color],i)=>{
  const angle=offset+i*2.4;
  return {title,species,archetype,gift,color,x:Math.round(Math.cos(angle)*r),y:Math.round(Math.sin(angle)*r)};
 });
}
function encounter(g){
 const book=g.king.legendBook??={};
 for(const t of trails(g)){
  if(book[t.archetype]||distance(g.king,t)>260||g.population>=MAX_APE_POPULATION)continue;
  const p=g.findOpen(g.king.x+32,g.king.y+18,16);
  if(g.world.blocked(p.x,p.y,14))continue;
  const a=g.makeApe(p.x,p.y,'follow');if(!a)continue;
  a.species=t.species;a.legendName=t.title;a.legendColor=t.color;a.bodyScale=t.species==='gorilla'?1.45:1.18;
  g.siege.balance(a,true);
  // A full ordinary champion roster must not strip a unique encounter's gift.
  g.champions.promote(a,{archetype:t.archetype,name:t.title,sourceId:'legend-'+t.archetype});
  g.champions.veteran(a,{name:t.title});
  book[t.archetype]=a.id;
  g.notify(t.title+' has found your band. '+(a.champion?t.gift:'Veteran · champion roster full')+'.','gold');
  g.effect('wave',a.x,a.y,{range:155,color:t.color,life:2});
 }
}
function adopt(g,child){
 const adults=g.apes.filter(a=>alive(a)&&a.state!=='young'&&a.settlementId===child.settlementId&&!a.kingdomMission);
 if(!adults.length)return;
 const start=H(child.id)%adults.length,one=adults[start];
 const two=adults.find(a=>a!==one&&a.kin?.house===house(one))||adults[(start+1)%adults.length];
 const parents=[...new Set([one,two])];
 child.kin={house:house(one),generation:1+Math.max(...parents.map(a=>a.kin?.generation||1)),
  home:g.settlement(child.settlementId)?.name||'Village',parents:parents.map(a=>({id:a.id,name:name(a)}))};
 child.species=parents[H(child.id+'species')%parents.length].species;
 child.coatVariant=one.coatVariant;
}
const make=P.makeApe;
P.makeApe=function(...args){
 const a=make.apply(this,args);if(a?.state==='young'&&a.settlementId)adopt(this,a);return a;
};
function teach(g){
 for(const a of g.apes){
  if(!alive(a)||!a.kin||a.kin.graduated||a.state==='young')continue;
  a.kin.graduated=true;
  if(a.kin.parents.some(p=>{const b=g.apesById.get(p.id);return alive(b)&&b.settlementId&&b.settlementId===a.settlementId&&(b.trainingLevel||b.veteran||b.champion)})){
   g.applyTraining(a,Math.max(1,a.trainingLevel||0));a.kin.mentored=true;
  }
 }
}
const tick=P.tickSecond;
P.tickSecond=function(...args){
 const out=tick.apply(this,args);teach(this);encounter(this);
 // A general tends wounded members of their own active division.
 for(const d of Object.values(this.champions.divisions)){
  const leader=this.apesById.get(d.commanderId);
  if(!leader?.general||!alive(leader)||leader.recoveryRemaining||d.suspended||d.fallingBack)continue;
  for(const id of d.memberIds){const a=this.apesById.get(id);if(alive(a)&&a.hp<a.maxHp&&distance(a,leader)<210)a.hp=Math.min(a.maxHp,a.hp+1)}
 }
 return out;
};
function general(g,id,ids,slot){
 const a=g.apesById.get(id);
 if(!g.champions.eligible(a)||!g.ownsApe(a)||!ids.includes(id))return false;
 const team=ids.filter(n=>g.ownsApe(g.apesById.get(n)));
 if(team.length>256)return false;
 const d=g.champions.assign(slot,id,team);if(!d)return false;
 for(const n of d.memberIds){const b=g.apesById.get(n);if(b.armyOrder)g.siege.clearActor(b)}
 a.general??={since:g.time};g.champions.veteran(a,{name:name(a)});
 g.notify('General '+name(a)+' leads '+d.name+'.','gold');return d;
}
window.ATSLineage={name,general,trails,encounter,teach};
if(window.ATSRenderer){
 const r=ATSRenderer.prototype,draw=r.drawApe;
 r.drawApe=function(c,a,...args){
  const result=draw.call(this,c,a,...args);
  if(alive(a)&&(a.legendName||a.general)){
   c.save();c.translate(0,-62-(a.elevation||0));c.textAlign='center';c.font='bold 11px system-ui';
   const label=(a.general?'★ ':'')+name(a),w=c.measureText(label).width+12;
   c.fillStyle='rgba(13,29,26,.88)';c.fillRect(-w/2,-13,w,18);
   c.fillStyle=a.legendColor||'#ffda84';c.fillText(label,0,0);c.fillRect(-w/2,4,w,1.5);c.restore();
  }
  return result;
 };
}
if(!window.ATSChampionsUI)return;
const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n};
const btn=(text,fn)=>{const n=el('button',text,'button');n.type='button';n.onclick=fn;return n};
function choice(title,entries,current){
 const n=el('select');n.setAttribute('aria-label',title);n.style.maxWidth='100%';
 for(const [id,label] of entries){const o=el('option',label);o.value=id;o.selected=id===current;n.append(o)}
 return n;
}
function bearing(a,b){
 const i=Math.round(Math.atan2(b.y-a.y,b.x-a.x)*4/Math.PI);
 return ['E','SE','S','SW','W','NW','N','NE'][(i+8)%8]+' · '+Math.round(distance(a,b))+' away';
}
function panel(ui,g){
 let root=ui.familyRoot;
 if(!root){
  root=ui.familyRoot=el('section',null,'champions-panel');ui.root.before(root);
 }
 if(ui.familyGame!==g){ui.familyGame=g;ui.familyState={};}
 const state=ui.familyState;
 if(root.contains(document.activeElement)&&document.activeElement?.tagName==='SELECT')return;
 root.replaceChildren(el('h3','Generals, legends & families'));
 const chosen=g.siege.selected.length?g.siege.selectedMembers().filter(a=>g.ownsApe(a)&&!a.recoveryRemaining):[];
 const leaders=chosen.filter(a=>g.champions.eligible(a));
 root.append(el('p','Select a band in the field, then appoint a champion, veteran or level 2 trainee. A general restores 1 health each second to nearby members of their active division. Set destinations, formations and standing orders below.'));
 const line=el('div',null,'champion-form');
 if(leaders.length&&chosen.length<=256){
  const lead=choice('Promote a leader',leaders.map(a=>[a.id,name(a)+' · '+a.species+' '+a.id]),state.lead);
  const slot=choice('Division',ATSDivisions.map(t=>[t.id,t.name+(g.champions.divisions[t.id]?' (occupied)':'')]),state.slot||ATSDivisions.find(t=>!g.champions.divisions[t.id])?.id);
  lead.onchange=()=>state.lead=lead.value;slot.onchange=()=>state.slot=slot.value;
  line.append(lead,slot,btn('Appoint · '+chosen.length+' selected',()=>{
   if(g.champions.divisions[slot.value]&&!confirm('Replace the existing division and release its previous members?'))return;
   if(general(g,lead.value,chosen.map(a=>a.id),slot.value))ui.changed();
  }));
 }else line.append(el('p',chosen.length>256?'Select up to 256 apes.':chosen.length?'No eligible leader in this selection.':'Select a group to form a division.'));
 for(const d of Object.values(g.champions.divisions)){
  const a=g.apesById.get(d.commanderId);if(!alive(a)||!a.general)continue;
  line.append(btn('Select '+name(a)+' · '+d.memberIds.length,()=>{g.siege.selectUnits(d.memberIds);ui.changed()}));
 }
 root.append(line);
 function section(key,title){
  const n=el('details',null,'champion-roster');n.open=!!state[key];n.ontoggle=()=>{if(n.isConnected)state[key]=n.open};n.append(el('summary',title));root.append(n);return n;
 }
 const book=g.king.legendBook||{},log=section('trail','Legend trails · '+Object.keys(book).length+' / 6 discovered');
 log.append(el('p','Bring the King within 260 steps with room in the population. Each legend joins once per reign. Bearings follow the King.'));
 for(const t of trails(g)){
  const id=book[t.archetype],a=g.apesById.get(id);
  const row=el('p',t.title+' · '+t.species+' · '+(id?(alive(a)?'Joined · '+a.state:'Remembered'):bearing(g.king,t))+' · '+t.gift);
  row.style.color=t.color;log.append(row);
 }
 const kin=g.apes.filter(a=>alive(a)&&a.kin),tree=section('tree','Family records · '+kin.length+' living descendants');
 tree.append(el('p','Children inherit a household and a parent’s species. A trained parent living in the same village at maturity gives the child a first level of training.'));
 if(tree.open){
  const start=Math.max(0,Math.min(state.page||0,Math.ceil(kin.length/20)-1));
  for(const a of kin.slice(start*20,start*20+20))tree.append(el('p',name(a)+' · '+a.species+' · generation '+a.kin.generation+' · '+a.kin.home+' · '+(a.state==='young'?Math.max(0,Math.ceil(35-a.age))+'s to adulthood':a.state)+(a.kin.mentored?' · mentored':'')+' · Raised by '+a.kin.parents.map(p=>p.name).join(' & ')));
  if(start)tree.append(btn('Previous',()=>{state.page=start-1;panel(ui,g)}));
  if((start+1)*20<kin.length)tree.append(btn('Next',()=>{state.page=start+1;panel(ui,g)}));
 }
 tree.ontoggle=()=>{if(tree.isConnected&&state.tree!==tree.open){state.tree=tree.open;if(tree.open)panel(ui,g)}};
}
const update=ATSChampionsUI.prototype.update;
ATSChampionsUI.prototype.update=function(...args){const result=update.apply(this,args),g=this.getGame();if(g)panel(this,g);return result};
})();
