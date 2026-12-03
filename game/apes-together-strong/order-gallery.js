/* The order gallery shares the simulation's eligibility and pricing decisions. */
(()=>{
 const ids='club sling knuckles cuffs warSpear spear maul staff torch cutters hook gauntlets siegeGauntlets buckler log ironShield ancientShield eliteShield camo scout silent rope medical builder lumber drum sabotage climbGear mantle royalMantle eliteShoulders'.split(' ');
 const node=(tag,cls,text)=>{const n=document.createElement(tag);n.className=cls;if(text!=null)n.textContent=text;return n};
 const art=()=>window.ATS_ORDER_ART||{};
 function image(src,alt=''){const i=node('img','');i.src=src;i.alt=alt;i.draggable=false;return i}
 function item(id){return image(art().icons?.[id]||window.ATSPainted?.icon(12)||'')}
 function resource(idx,n,label){
  const b=node('span','og-cost');b.append(image(window.ATSPainted?.icon(idx)||''),document.createTextNode(n+' '+label));return b
 }
 function setup(root,current,e,count){
  if(!document.getElementById('orderGalleryStyles')){
   const style=node('style','');style.id='orderGalleryStyles';style.textContent=art().css||'';document.head.append(style)
  }
  root.classList.add('og');
  const hero=node('header','og-hero');hero.style.backgroundImage='linear-gradient(90deg,#0c201cf7 0%,#0b201ad1 32%,transparent 75%),url("'+art().banner+'")';
  hero.append(node('span','og-kicker','VILLAGE WORKSHOP'),node('h3','',current?.s.name||'Equipment'),node('p','','Choose your apes and gear. Resume play to begin fitting.'));
  root.append(hero);
  if(current){
   const stock=node('div','og-stock');stock.append(resource(15,Math.floor(current.s.wood),'timber'),resource(16,Math.floor(current.s.food),'food'),resource(20,e.rareMaterials,'heartwood'),node('span','og-count',count+' recipients'));root.append(stock)
  }
 }
 function decorate(card,it,effects,eligible,available,reason,buy,pick){
  const title=card.querySelector('strong'),canvas=card.querySelector('canvas');
  const top=node('div','og-art'),badge=node('span','og-badge',buy.disabled?(it.reason?'Locked':'On hold'):'Ready');
  top.append(canvas||item(it.id),badge);
  const body=node('div','og-body'),benefit=node('p','og-effect',effects.join(' · ')||'Specialist equipment');
  const detail=node('details','og-detail'),species=it.king?'King only':it.species.length===6?'All species':it.species.join(', ');
  detail.append(node('summary','',eligible+' eligible · Fitting details'),node('p','','Fits '+species+'. '+it.equipped+' equipped, '+it.queued+' queued.'),node('p','',it.wood+' timber, '+it.food+' food'+(it.rare?', '+it.rare+' heartwood':'')+', '+it.seconds+' seconds per ape.'),node('p','','Supplies are reserved when ordered. Raids and new army assignments can pause fitting.'));
  const n=available||1,cost=node('div','og-price');
  cost.append(resource(15,n*it.wood,'timber'),resource(16,n*it.food,'food'));
  if(it.rare)cost.append(resource(20,n*it.rare,'heartwood'));
  const note=node('div','og-note',buy.disabled?(available?'Production queue full':it.reason||(!eligible?reason:'Insufficient supplies or order capacity.')):'Batch of '+n+'  ·  '+n*it.seconds+'s fitting time');
  buy.classList.add('og-order');body.append(title,benefit,detail,node('div','og-label',available?'ORDER TOTAL':'PER APE'),cost,note,buy);
  if(pick){pick.classList.add('og-save');body.append(pick)}
  card.classList.toggle('og-locked',buy.disabled);card.replaceChildren(top,body)
 }
 function tabs(row){[null,'maul','ancientShield','scout'].forEach((id,i)=>row.children[i].prepend(id?item(id):item('eliteShoulders')))}
 window.ATSOrderGallery={setup,decorate,tabs,ids};
})();
