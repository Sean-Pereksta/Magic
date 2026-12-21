/* Regional foundries use the existing workshop crews, supply journeys and
   fitting rules. Saved orders carry time only. Charge and fit together. */
(() => {
'use strict';
const materials = ['iron', 'resin', 'crystal'];
const plans = {
  ironwood: {name:'Ironwood Guard', rank:1, cost:{iron:2,resin:3}, seconds:14, guard:.16, attack:.10, pace:1.20,
    color:'#94dfae', role:'Fast escorts'},
  glacier: {name:'Glacier Plate', rank:1, cost:{iron:3,crystal:2}, seconds:16, guard:.32, attack:.16, pace:1,
    color:'#9edcff', role:'Front-line defenders'},
  sovereign: {name:'Sovereign Mantle', rank:2, cost:{iron:4,resin:3,crystal:3}, seconds:25, guard:.38, attack:.35, pace:1.16,
    color:'#ffd57c', role:'Elite companies'},
  reedrunner: {name:'Reedrunner',frontier:true,rank:1,cost:{resin:3,crystal:1},seconds:14,guard:.13,attack:.08,pace:1.27,
    color:'#afc672',role:'Scouts and expedition couriers'},
  'basalt-warden': {name:'Basalt Warden',frontier:true,rank:1,cost:{iron:3,resin:2},seconds:20,guard:.36,attack:.14,pace:1,
    color:'#9fa9c0',role:'Village guards and shelter escorts'},
  'suncrest-marshal': {name:'Suncrest Marshal',frontier:true,rank:2,cost:{iron:3,crystal:2,resin:1},seconds:25,guard:.30,attack:.25,pace:1.14,
    color:'#e6b659',role:'Governors and field captains'}
};
// Standard orders use the same prices, unlocks and fitting effects as the
// equipment screen. Never consume rare materials or replace custom weapons.
const production={};
for(const id of ['basicArmor','reinforcedArmor','heavyArmor','club','sling','warSpear','gauntlets','buckler','log','ironShield','medical','builder']){
  const item=window.ATSOutfitItems?.[id];
  if(item)production[id]={item,name:item.label,seconds:item.seconds,cost:{}};
}
Object.assign(production,plans);
const distance = (a,b) => Math.hypot(a.x-b.x,a.y-b.y);
const percent = v => Math.round(v*100)+'%';
const describe = cost => Object.entries(cost).map(([key,n])=>n+' '+key).join(' · ');
const regions = {
  Rainforest:['resin',3], 'Bamboo groves':['resin',4], 'Orchard meadows':['resin',2],
  'Mountain valley':['iron',4], 'Lost city':['iron',3],
  'Flooded marsh':['crystal',2], 'Snow country':['crystal',4],
  'Tidemill Delta':['resin',4], 'Emberglass Caldera':['iron',4], 'Lantern Karst':['crystal',4], 'Orchard Viaduct':['iron',3]
};
function survey(world,x,y){
  const habitat=ATSHabitats.label(world,x,y);
  const [material,rate]=regions[habitat]||regions.Rainforest;
  return {material,habitat,yield:rate,label:habitat+' · '+rate+' '+material+' / 15s'};
}
function forge(s){
  return s.forge ??= {stock:{iron:0,resin:0,crystal:0},harvest:0,progress:0,order:null,policy:'',scope:'all',status:''};
}
function setPolicy(s,id){
  const f=forge(s);
  f.policy=id;
  f.nextImport=0;
  if(!f.order)f.status=id?'Resume play to check workshop staffing and supplies.':'Manual orders only.';
}
function crew(g,s){
  return s.structures.find(w=>{
    if(w.kind!=='workShelter'||w.dead||w.hp<=0||(w.stage??4)!==4)return false;
    const worker=g.apesById.get(w.staffedBy);
    return worker?.hp>0&&!worker.kingdomMission&&worker.job==='workshop'&&distance(worker,w)<85;
  });
}
function send(g,source,target,material,amount){
  if(!source||!target||source===target||!source.population||!target.population||source.attack||target.attack)
    return 'Choose two inhabited villages outside combat.';
  const stock=forge(source).stock;
  if(!materials.includes(material)||!Number.isInteger(amount)||amount<1||amount>18||stock[material]<amount)
    return 'Check the available stock.';
  const carriers=g.kingdom.available(source).filter(a=>a.job!=='workshop'&&!a.towerId&&!a.expeditionCargo).slice(0,2);
  if(carriers.length<2)return 'Two available carriers are needed.';
  const result=g.kingdom.startMission(source,target,carriers,'supply',{food:0,wood:0});
  if(!result.ok)return result.reason;
  stock[material]-=amount;
  result.mission.regaliaCargo={material,amount};
  const message=amount+' '+material+' dispatched to '+target.name+'.';
  g.kingdom.event(source,'forge-departure',message,'green',0);
  return message;
}
function deliver(target,mission,ratio){
  const {material,amount}=mission.regaliaCargo;
  delete mission.regaliaCargo;
  const received=Math.floor(amount*ratio);
  forge(target).stock[material]+=received;
  return received+' '+material;
}
function inbound(g,s){
  const incoming={iron:0,resin:0,crystal:0};
  for(const village of g.settlements){
    for(const m of village.kingdomMissions||[]){
      if(m.status==='traveling'&&m.targetId===s.id&&m.regaliaCargo)
        incoming[m.regaliaCargo.material]+=m.regaliaCargo.amount;
    }
  }
  return incoming;
}
// Request only the producing village's local surplus. Keep two local recipes
// in reserve so two governors can exchange materials without starving either.
function imports(g,s,plan){
  const incoming=inbound(g,s);
  for(const [material,needed] of Object.entries(plan.cost)){
    const shortage=needed*3-forge(s).stock[material]-incoming[material];
    if(shortage<=0)continue;
    let best,quantity=0;
    for(const other of g.settlements){
      if(other===s||other.attack||!other.population||other.forge?.share===false||!other.forge?.stock[material])continue;
      if(survey(g.world,other.x,other.y).material!==material)continue;
      const f=other.forge,local=plans[f.order?.id||f.policy];
      const spare=f.stock[material]-Math.max(3,(local?.cost[material]||0)*2,other.tradeGoals?.[material]||0,other.stockpile?.[material]||0);
      const amount=Math.min(18,shortage,spare);
      if(amount<=0||best&&distance(other,s)>=distance(best,s))continue;
      if(g.kingdom.available(other).filter(a=>a.job!=='workshop'&&!a.towerId&&!a.expeditionCargo).length<2)continue;
      best=other;quantity=amount;
    }
    if(best)send(g,best,s,material,quantity);
  }
}
function needsItem(g,a,item){
  if(!g.equipment.outfitEligible(a,item))return false;
  if(item.slot==='body')return true;
  if(item.slot==='shield')return !(a.shield?.hp>0)||a.shield.maxHp<item.shieldHp;
  if(item.slot==='weapon'&&(a.equipment?.cuffs||a.equipment?.torch||a.equipment?.spear))return false;
  return !a.outfit?.[item.slot];
}
function recipient(g,s,plan,governor){
  const f=forge(s),busy=new Set((g.equipment.queue||[]).map(j=>j.actorId));
  for(const batch of g.equipment.batches||[]){
    for(let i=batch.index;i<batch.ids.length;i++)busy.add(batch.ids[i]);
  }
  let choice,score=-Infinity;
  for(const a of g.apes){
    if(a.id==='king'||a.hp<=0||['free','idle','young'].includes(a.state)||a.kingdomMission||a.expeditionCargo||
      a.recoveryRemaining||a.wallClimb||a.siegeTransition||busy.has(a.id)||g.time-(a.lastHit??-100)<3)continue;
    const named=f.order?.recipientId!=null;
    if(named&&a.id!==f.order.recipientId)continue;
    if(plan.item){
      if(!needsItem(g,a,plan.item))continue;
    }else if(plans[a.regalia]===plan||(!named&&(plans[a.regalia]?.rank||0)>=plan.rank))continue;
    const local=a.settlementId===s.id,field=!local&&a.state!=='settled'&&a.state!=='scout';
    if(!local&&!field||!named&&(f.scope==='field'&&!field||f.scope==='residents'&&!local||f.scope==='governor'&&s.governorId!==a.id))continue;
    // Deliver to working residents across their territory. Leave distant
    // field units and deployed parties on their existing orders.
    if(distance(a,s)>Math.max(160,(s.radius||0)+45)&&!(governor&&local&&a.state==='settled'))continue;
    const priority=(field?100:0)+(a.champion||a.general?30:0)+(a.job==='guardian'?15:0)+(a.trainingLevel||0);
    if(priority>score){choice=a;score=priority}
  }
  return choice;
}
function price(a){
  return a.outfit?.body==='heavyArmor'?{wood:8,food:5}:{wood:46,food:30};
}
function tick(g,s){
  const f=forge(s),now=g.time;
  if(now<(f.last??-Infinity)+1)return;
  const dt=Math.max(0,Math.min(5,now-(f.last??now)));
  f.last=now;
  if(!s.population||s.attack){f.status='Work pauses while the village is empty or under attack.';return}
  const governor=s.governorId!=null&&g.apesById.get(s.governorId)?.hp>0;
  if(!crew(g,s)){
    if(governor&&f.policy&&s.wood>=8&&s.food>=s.population*1.5&&
       !s.structures.some(w=>w.kind==='workShelter'&&!w.dead&&w.hp>0)&&
       !s.projects?.some(p=>p.kind==='workShelter'&&!p.done)&&now>=(f.nextBuild||0)){
      g.colonies?.queue(s,'workShelter');f.nextBuild=now+10;
    }
    f.status=s.projects?.some(p=>p.kind==='workShelter'&&!p.done)?'Workshop under construction.':'A completed workshop needs a resident woodworker.';return;
  }
  const deposit=survey(g.world,s.x,s.y);
  f.harvest+=dt;
  if(f.harvest>=15){
    f.harvest-=15;
    const key=deposit.material;
    f.stock[key]+=Math.min(deposit.yield,Math.max(0,120-f.stock[key]));
  }
  const id=f.order?.id||(governor&&f.policy),plan=production[id];
  if(f.order?.recipientId!=null){
    const actor=g.apesById.get(f.order.recipientId);
    if(!actor||actor.hp<=0||actor.regalia===id){
      f.order=null;f.progress=0;f.status='Named fitting closed. Materials remain in storage.';return;
    }
  }
  if(!id&&f.policy){f.status='Appoint a governor to resume automatic orders.';return}
  if(f.active!==id){f.progress=0;f.active=id}
  if(!plan){f.status=f.policy?'Appoint a governor in Council to resume automatic orders.':'Gathering local materials.';return}
  if(plan.item?g.population<plan.item.population:g.population<200&&!(g.progression?.tier>=2)){
    f.status='Reach '+(plan.item?.population??200)+' living apes to make '+plan.name+'.';return
  }
  const ape=recipient(g,s,plan,governor);
  if(!ape&&!governor){f.status='Waiting for an eligible adult in the village.';return}
  if(governor&&f.policy&&!plan.item&&now>=(f.nextImport||0)){
    imports(g,s,plan);f.nextImport=now+20;
  }
  const cost=plan.item||price(ape||{}),automatic=!f.order;
  const missing=[];
  for(const [key,n] of Object.entries(plan.cost)){
    const need=n+(automatic?s.stockpile?.[key]||0:0)-f.stock[key];
    if(need>0)missing.push(need+' '+key);
  }
  const woodReserve=automatic?Math.max(20,s.essentialWoodReserve||0,s.stockpile?.wood||0):0;
  const foodReserve=automatic?Math.max(s.population*(s.realmReserve||1.5),s.stockpile?.food||0):0;
  if(s.wood<cost.wood+woodReserve)missing.push('timber');
  if(s.food<cost.food+foodReserve)missing.push('food');
  if(missing.length){f.status='Waiting for '+missing.join(', ')+'.';return}
  // Hold one ready fitting when nobody qualifies. No inventory is debited
  // until a live recipient accepts it, even after a save or reassignment.
  f.progress=Math.min(plan.seconds,f.progress+dt*(window.ATSRegions?.bonus(g,s)||1));
  f.status=plan.name+' · '+Math.max(0,Math.ceil(plan.seconds-f.progress))+'s remaining';
  if(f.progress<plan.seconds)return;
  if(!ape){f.status=plan.name+' ready. Waiting for an eligible adult in the selected group. Supplies are charged on delivery.';return}
  if(plan.item){
    if(!g.equipment.fitItem(ape,id))return;
  }else{
    if(ape.outfit?.body!=='heavyArmor'&&!g.equipment.fitItem(ape,'heavyArmor'))return;
    ape.regalia=id;
  }
  window.ATSOutfitArt?.warm(ape);
  s.wood-=cost.wood;s.food-=cost.food;
  for(const [key,n] of Object.entries(plan.cost))f.stock[key]-=n;
  f.progress=0;
  if(f.order&&--f.order.left===0)f.order=null;
  f.status=plan.name+' fitted to '+(window.ATSLineage?.name?.(ape)||ape.species)+'.';
  g.kingdom.event(s,'forge-fit',f.status,'green',5);
}
const kingdomTick=ATSKingdom.prototype.tick;
ATSKingdom.prototype.tick=function(s){
  const result=kingdomTick.call(this,s);
  tick(this.game,s);
  return result;
};
const game=ATSGame.prototype;
const hurt=game.hurt,damage=game.apeDamage,move=game.move;
game.hurt=function(a,n,...args){
  return hurt.call(this,a,n*(1-(plans[a.regalia]?.guard||0)),...args);
};
game.apeDamage=function(a,n){
  return damage.call(this,a,n)*(1+(plans[a.regalia]?.attack||0));
};
game.move=function(a,x,y,speed,dt,...args){
  return move.call(this,a,x,y,speed*(plans[a.regalia]?.pace||1),dt,...args);
};

function element(tag,label,cls){
  const node=document.createElement(tag);
  if(label!=null)node.textContent=label;
  if(cls)node.className=cls;
  return node;
}
function button(label,click){
  const node=element('button',label,'button');
  node.type='button';node.onclick=click;
  return node;
}
function choice(label,values,current,change){
  const wrap=element('label',label),menu=element('select');
  for(const [id,title] of values){
    const option=element('option',title);
    option.value=id;option.selected=String(current)===String(id);menu.append(option);
  }
  menu.onchange=()=>change(menu.value);
  wrap.append(menu);
  return wrap;
}
function portrait(id){
  const assets=window.ATSVisualAssets;
  const atlas=window.ATSOutfitArt?.marchFor({species:'gorilla',regalia:id});
  const frame=assets?.manifest.characters.frames[atlas]?.['0:0'];
  if(!frame)return null;
  const canvas=element('canvas');
  canvas.width=canvas.height=144;
  canvas.setAttribute('aria-label',plans[id].name+' on a gorilla');
  function draw(image,frame){
    if(!image||!frame)return false;
    const c=canvas.getContext('2d');
    c.imageSmoothingEnabled=false;
    c.clearRect(0,0,canvas.width,canvas.height);
    c.drawImage(image,frame.x,frame.y,frame.w,frame.h,0,0,canvas.width,canvas.height);
    return true;
  }
  const small=assets.compactFor?.(atlas);
  if(small)draw(assets.get('characters-'+small),assets.manifest.characters.frames[small]?.['0:0']);
  assets.preload(['characters-'+atlas]).then(([image])=>{draw(image,frame)});
  return canvas;
}
function panel(g,s,refresh){
  const root=element('section',null,'vc-box'),f=forge(s),here=survey(g.world,s.x,s.y);
  root.append(element('h3','Regional forge'),element('strong',here.label),
    element('p','A staffed workshop gathers up to 120 local units. Mountains and lost cities supply iron. Forests, orchards and bamboo supply resin. Marshes and snow country supply crystal.'),
    element('strong','Stores · '+describe(f.stock)));
  const incoming=inbound(g,s);
  if(Object.values(incoming).some(Boolean))root.append(element('p','On the road · '+describe(incoming)));
  root.append(element('p',f.status||'Resume play to update workshop status.','vc-note'));
  root.append(choice('Recipients',[
    ['all','Field troops first, then residents'],['field','Field troops only'],['residents','Residents only'],['governor','Village governor']
  ],f.scope,value=>{f.scope=value;refresh()}));
  root.append(choice('Governor production', [['','Manual orders only'],...Object.entries(production).map(([id,p])=>[id,p.name])],
    f.policy,value=>{setPolicy(s,value);refresh()}));
  root.append(element('p',(s.governorId==null?'Appoint a leader under Governor for automatic production. ':'')+
    'Governors arrange a workshop, import regional materials, equip nearby troops or deliver to working residents. They finish manual forge orders first, protect reserves and hold one fitting ready when nobody qualifies. Manual orders use the full stores.'));
  const item=production[f.policy]?.item;
  if(item)root.append(element('p',item.label+' costs '+item.wood+' timber and '+item.food+' food per fitting. Governors upgrade armor and shields and fill empty weapon and utility slots.'));
  if(f.order){
    root.append(element('strong',plans[f.order.id].name+' · '+f.order.left+' remaining'),
      button('Cancel order',()=>{f.order=null;f.progress=0;refresh()}));
  }
  root.append(element('p','Fitting unlocks at Warlord. Each suit includes heavy armor for 46 timber and 30 food. Upgrading an existing heavy suit costs 8 timber and 5 food. Materials are spent on completion. Bonuses below apply on top of heavy armor.'));
  const roster=(g.settlementMembers?.get(s.id)||[]).filter(a=>a.hp>0&&a.state==='settled');
  let selected=null;
  root.append(choice('Single fitting', [['','Next eligible ape'],...roster.map(a=>[a.id,(window.ATSLineage?.name?.(a)||a.species)+' · '+(a.id===s.governorId?'Governor':a.job||'Resident')])],
    '',id=>{selected=roster.find(a=>String(a.id)===id)||null}));
  const grid=element('div',null,'vc-grid');
  for(const [id,p] of Object.entries(plans)){
    const card=element('article',null,'vc-box');
    card.style.margin='0';
    card.style.borderTop='3px solid '+p.color;
    const picture=portrait(id);
    if(picture){picture.style.cssText='display:block;width:100%;height:132px;object-fit:contain';card.append(picture)}
    const name=element('h3',p.name);
    name.style.color=p.color;
    const count=g.apes.filter(a=>a.hp>0&&a.regalia===id).length;
    card.append(name,element('strong',p.role),element('p',percent(p.guard)+' less incoming damage · +'+percent(p.attack)+' damage'+
      (p.pace>1?' · +'+percent(p.pace-1)+' speed':'')),
      element('strong',describe(p.cost)),element('p',p.seconds+'s per suit · '+count+' equipped across the realm'));
    const actions=element('div',null,'vc-nav');
    for(const n of [1,10]){
      const order=button('Order '+n,()=>{
        if(f.order&&f.order.id!==id)return;
        if(selected&&n===1){
          if(f.order||selected.regalia===id)return;
          f.order={id,left:1,recipientId:selected.id};refresh();return;
        }
        if(f.order?.recipientId!=null)return;
        f.order??={id,left:0};f.order.left+=n;refresh();
      });
      order.disabled=!!f.order&&f.order.id!==id;actions.append(order);
    }
    card.append(actions);grid.append(card);
  }
  root.append(grid,element('p','Automatic orders fit upgrades. Choose a resident under Single fitting and order one frontier suit to change that ape’s role, including a governor who already wears regalia.'));
  root.append(element('h3','Material caravans'));
  root.append(choice('Share local surplus with other governors',[['yes','Allow requests'],['no','Keep local production']],f.share===false?'no':'yes',
    value=>{f.share=value==='yes';refresh()}));
  const others=g.settlements.filter(t=>t!==s&&t.population);
  if(!others.length){root.append(element('p','Establish a second village in a different habitat to exchange materials.'));return root}
  let target=others[0],material=here.material;
  root.append(choice('Destination',others.map(t=>[t.id,t.name+' · '+survey(g.world,t.x,t.y).label]),target.id,
    id=>{target=others.find(t=>String(t.id)===id)}),
    choice('Send up to 18 units with two carriers',materials.map(key=>[key,key+' · '+f.stock[key]+' available']),material,key=>{material=key}),
    button('Dispatch caravan',()=>{f.notice=send(g,s,target,material,Math.min(18,f.stock[material]));refresh()}));
  if(f.notice)root.append(element('p',f.notice));
  return root;
}
window.ATSRegalia={survey,panel,send,deliver,plans,production,setPolicy,forge};
})();

