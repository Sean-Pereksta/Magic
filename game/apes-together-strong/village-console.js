/* Paused village management. Keep the existing simulation, fitting, government
   and construction controls as the single source of truth for all orders. */
(()=>{
'use strict';
const $=id=>document.getElementById(id),num=x=>Math.floor(x||0).toLocaleString();
function limits(g,s,t){
 return {food:Math.max(0,Math.min(s.specialization==='supply'?60:40,Math.floor(s.food-s.population*1.5))),wood:t?Math.max(0,Math.min(12,Math.floor(s.wood-20))):0,actors:g.kingdom.available(s).slice(0,3)};
}
function send(g,s,id,food,wood){
 const t=id==='king'?null:g.settlement(id);
 if(!g.settlements.includes(s)||id!=='king'&&(!t||t===s||!t.population))return {ok:false,reason:'Choose another inhabited village.'};
 const cap=limits(g,s,t);
 if(!Number.isInteger(food)||!Number.isInteger(wood)||food<0||wood<0||food>cap.food||wood>cap.wood||food+wood===0)return {ok:false,reason:'Choose cargo within the available surplus.'};
 if(cap.actors.length<2)return {ok:false,reason:'Two available adults are needed.'};
 const r=g.kingdom.startMission(s,t,cap.actors,'supply',{food,wood});
 if(r.ok){s.food-=food;s.wood-=wood;g.kingdom.event(s,'supply-departure',food+' food and '+wood+' timber dispatched to '+(t?.name||'the King')+'.','green',0)}
 return r;
}
const el=(tag,text,cls)=>{const e=document.createElement(tag);if(text!=null)e.textContent=text;if(cls)e.className=cls;return e};
const button=(text,fn)=>{const b=el('button',text,'button');b.type='button';b.onclick=fn;return b};
function icon(i){
 const img=el('img',null,'vc-icon');img.alt='';img.hidden=true;
 const load=()=>{const url=window.ATSPainted?.icon(i);if(url){img.src=url;img.hidden=false;return true}};
 if(!load()){let n=0;const timer=setInterval(()=>{if(!img.isConnected||load()||++n>30)clearInterval(timer)},250)}
 return img;
}
function style(){
 if($('vc-style'))return;
 const e=el('style');e.id='vc-style';e.textContent=`
 #overview .dialog.wide,#build .dialog.wide{width:min(1060px,100%);scrollbar-gutter:stable}
 #overview .overview-layout{grid-template-columns:minmax(0,1fr) minmax(0,1fr);align-items:start}
 #overview #mapCanvas{max-height:290px}
 #overview #settlementList{max-height:none;overflow:visible}
 #overview .settlement-row{margin:0;border:0;padding:0}
 .vc{color:#e9f1dd;font:14px/1.45 system-ui;text-align:left;margin:12px 0;letter-spacing:normal}
 .vc *{box-sizing:border-box;min-width:0}
 .vc [hidden],#build [data-vc-hide],#overview [data-vc-hide]{display:none!important}
 .vc h3,#build .vc h3{font:700 19px/1.35 Georgia,serif;color:#ffe1a0;margin:4px 0 9px;letter-spacing:0;text-transform:none}
 .vc p,#build .vc p{color:#c4d5c9;margin:6px 0 12px;font:14px/1.45 system-ui;max-width:none}
 .vc .button,#build .button{font:600 13px/1.2 system-ui;letter-spacing:0;text-transform:none;min-height:42px;padding:10px 14px;border-radius:8px}
 .vc button:disabled,#build button:disabled{opacity:.53}
 .vc select,.vc input{background:#102b29;border:1px solid #647d6c;color:#fff4cc;width:100%;max-width:100%;padding:9px;border-radius:7px;min-height:42px;font-size:15px}
 .vc label,.vc .kingdom-controls label{display:block;font:600 13px/1.6 system-ui;color:#c7dac8;margin:6px 0}
 .vc-hero{display:flex;align-items:center;gap:18px;padding:18px;background:radial-gradient(ellipse at left top,#365648,#122d2a 70%);border:1px solid #68846b;border-radius:15px 15px 0 0}
 .vc-hero strong{font:700 27px/1.15 Georgia;color:#ffdf9e}
 .vc-hero small{display:block;color:#ade3b5;font-weight:650;margin-bottom:4px}
 .vc-icon{width:47px;height:47px;object-fit:contain}
 .vc-hero>.vc-icon{width:136px;height:115px}
 .vc-stock,.vc-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(190px,100%),1fr));gap:12px}
 .vc-stock{grid-template-columns:repeat(4,1fr);gap:1px;background:#40594a;border:1px solid #40594a;border-radius:0 0 12px 12px;overflow:hidden}
 .vc-stock>div{display:flex;gap:8px;align-items:center;background:#112a27;padding:10px}
 .vc-stock b{display:block;font-size:19px;color:#ffdf9e}
 .vc-nav{display:flex;gap:6px;flex-wrap:wrap;margin:14px 0}
 .vc-nav .button{flex:1;background:#142f2e;color:#dbe9d9;border:1px solid #476455}
 .vc .button[aria-pressed=true],.vc .vc-go{background:#ebc779;color:#14231f;border-color:#f5d895}
 .vc-box,.vc .kingdom-controls,#build .build-card{padding:16px;border:1px solid #415e51;background:#112824;border-radius:12px}
 .vc-box+.vc-box{margin-top:12px}
 .vc .kingdom-controls{margin:10px 0}
 .vc .kingdom-controls button{margin:3px}
 .vc-note{color:#ffce81;padding:8px 0;font-weight:650}
 #build .build-card .vc-icon{width:86px;height:74px;float:right}
 #build #buildCatalog{gap:14px}
 #build .equipment-job,#build .equipment-card{border-radius:12px;background:#142e29}
 #build .equipment-notice{position:sticky;bottom:0;background:#163b33;padding:10px;border-radius:8px;z-index:3}
 @media(max-width:650px){#overview .overview-layout{grid-template-columns:1fr}.vc-hero{padding:12px;gap:10px}.vc-hero>.vc-icon{width:78px;height:84px}.vc-hero strong{font-size:22px}.vc-stock{grid-template-columns:1fr 1fr}.vc-stock>div{padding:6px}.vc-nav .button{flex:1 1 29%;padding:7px}.vc-icon{width:35px;height:35px}.vc-box{padding:11px}}
 `;document.head.append(e)
}
const hide=(e,v)=>e?.toggleAttribute('data-vc-hide',!!v);
let owner,selected,overviewTab='Village',buildTab='Build',lastBuild,notice='',destination='king';
function header(g,s){
 const info=window.ATSMetropolis?.info(s),d=g.colonies.development(s),region=window.ATSFrontiers?.at(g.world,s.x,s.y);
 const tier=Math.max(0,(info?.tier||1)-1)*5,root=el('div'),hero=el('div',null,'vc-hero'),copy=el('div');
 copy.append(el('small',(info?.name||d.name)+'   /   '+(region?.habitat||g.world.districtAt(s.x,s.y).name)),el('strong',s.name));
 if(info?.bonus)copy.append(el('p',info.bonus));
 if(info?.next)copy.append(el('div',info.next.name+' at '+info.next.population+' residents · '+Math.max(0,info.next.population-s.population)+' to go'));
 hero.append(icon(tier),copy);
 const stock=el('div',null,'vc-stock');
 for(const [i,k,v] of [[tier+1,'Residents',num(s.population)+' / '+num(s.housing)],[16,'Food',num(s.food)],[15,'Timber',num(s.wood)],[tier+2,'Builders',num(s.builders)]]){
  const n=el('div'),t=el('div');t.append(el('b',v),k);n.append(icon(i),t);stock.append(n)
 }
 root.append(hero,stock);
 const note=s.attack?'Under attack. Construction pauses until the village is safe.':s.food<s.population*1.5?'Low food. Prioritize gathering or send supplies from another village.':s.population>=s.housing?'Housing is full. Add homes to keep growing.':g.colonies.growthLabel(s);
 root.append(el('div',note,'vc-note'));
 if(region){const detail=el('details');detail.append(el('summary',region.name+' · '+region.perk),el('p',region.behavior));root.append(detail)}
 return root
}
function navigation(names,current,fn){
 const nav=el('nav',null,'vc-nav');nav.setAttribute('aria-label','Village sections');
 for(const name of names){const b=button(name,()=>fn(name));b.setAttribute('aria-pressed',String(name===current));nav.append(b)}
 return nav
}
function trade(g,s,refresh){
 const root=el('section',null,'vc-box'),targets=[{id:'king',name:'Traveling army'},...g.settlements.filter(t=>t!==s&&t.population)];
 if(!targets.some(t=>t.id===destination))destination=targets[1]?.id||'king';
 const t=destination==='king'?null:g.settlement(destination),cap=limits(g,s,t);
 const grid=el('div',null,'vc-grid'),label=el('label','Deliver to'),select=el('select');
 for(const x of targets){const o=el('option',x.name);o.value=x.id;o.selected=x.id===destination;select.append(o)}
 select.onchange=()=>{destination=targets.find(x=>String(x.id)===select.value).id;notice='';root.replaceWith(trade(g,s,refresh))};
 label.append(select);grid.append(label);
 const fields=['food','wood'].map(k=>{const l=el('label',(k==='wood'?'Timber':'Food')+' · up to '+cap[k]),i=el('input');i.type='number';i.min=0;i.max=cap[k];i.value=cap[k];i.disabled=!cap[k];l.append(i);grid.append(l);return i});
 const status=el('div',notice,'vc-note');status.setAttribute('role','status');
 const submit=button('Send carriers',()=>{const r=send(g,s,destination,...fields.map(i=>Number(i.value)));if(!r.ok){status.textContent=r.reason;return}notice='Delivery queued for '+(t?.name||'the traveling army')+'. Resume play to move carriers.';refresh()});
 submit.classList.add('vc-go');submit.disabled=cap.actors.length<2||!(cap.food||cap.wood);
 root.append(el('h3','Send a delivery'),grid,el('p',(t?num(t.food)+' food and '+num(t.wood)+' timber at destination. ':'The traveling army accepts food only. ')+cap.actors.length+' carriers ready. Each trip needs two or three. Keep 1.5 food per resident and 20 timber at home.'),submit,status);
 for(const m of s.kingdomMissions.filter(m=>m.status==='traveling'&&m.kind==='supply'))root.append(el('p',m.returning?'Carriers returning home':num(m.cargo.food)+' food and '+num(m.cargo.wood)+' timber traveling to '+(g.settlement(m.targetId)?.name||'the King')));
 return root
}
function overview(g,refresh,open){
 style();const list=$('settlementList'),layout=$('overview').querySelector('.overview-layout');
 if(list.parentElement!==layout.parentElement){list.previousElementSibling.hidden=true;layout.before(list)}
 if(owner!==g){owner=g;selected=null;overviewTab='Village';notice='';lastBuild=null}
 if(!g.settlements.length)return;
 const s=g.settlement(selected)||g.settlements[0];selected=s.id;
 const rows=[...list.children],row=rows[g.settlements.indexOf(s)];
 for(const n of rows)n.hidden=n!==row;
 const [head,detail,project,priority,actions,kingdom,council]=row.children;
 if(!council)return;
 list.classList.add('vc');
 const pick=el('select');pick.setAttribute('aria-label','Manage village');
 for(const x of g.settlements){const o=el('option',x.name+' · '+num(x.population)+' residents'+(x.attack?' · Under attack':''));o.value=x.id;o.selected=x===s;pick.append(o)}
 pick.onchange=()=>{selected=g.settlements.find(x=>String(x.id)===pick.value).id;destination='';notice='';refresh()};
 const nav=navigation(['Village','Orders','Trade','Council','Defense'],overviewTab,n=>{overviewTab=n;notice='';refresh()});
 const top=el('section');if(g.settlements.length>1)top.append(pick);top.append(header(g,s),nav);list.prepend(top);
 const panels=Object.fromEntries(['Village','Orders','Trade','Council','Defense'].map(k=>[k,el('section',null,'vc-box')]));
 for(const [k,p] of Object.entries(panels)){p.hidden=k!==overviewTab;row.append(p)}
 head.hidden=true;
 panels.Village.append(el('h3','Village health'),detail,project,priority,actions);
 panels.Orders.append(el('h3','Place an order'));
 const local=g.colonies.lodgeAt(g.king)?.id===s.id||g.equipment.workshopAt?.()?.settlement?.id===s.id;
 panels.Orders.append(el('p',local?'Choose a department. Work starts when you resume play.':'Visit this village’s main hut or workshop to place orders. Trade and council decisions are available from anywhere.'));
 const links=el('div',null,'vc-nav');
 for(const [label,tab] of [['Buildings','Build'],['Weapons & armor','Equipment'],['Gather supplies','Gather'],['View queue','Queue']]){
  const b=button(label,()=>{lastBuild=s;buildTab=tab;open(s,tab)});b.disabled=!local;links.append(b)
 }
 panels.Orders.append(links,el('p',s.projects?.length+' construction projects · '+(g.equipment.batches||[]).filter(b=>b.settlementId===s.id).length+' equipment batches'));
 panels.Trade.append(trade(g,s,refresh),el('h3','Automatic trade'));
 const regular=[...council.querySelectorAll('label')].find(l=>l.textContent.startsWith('Regular deliveries'));
 if(regular)panels.Trade.append(regular,regular.nextElementSibling);
 const spec=kingdom.querySelector('label'),desc=kingdom.querySelector('.kingdom-detail');
 panels.Council.append(el('h3','Village role'),spec,desc,council);
 kingdom.querySelector('select[aria-label$="supply destination"]')?.closest('.kingdom-actions')?.remove();
 const events=kingdom.querySelector('.kingdom-events');if(events)panels.Village.append(el('h3','Recent events'),events);
 panels.Defense.append(el('h3','Protection and reinforcements'),kingdom);
 const close=button('Back to the forest',()=>$('closeOverview').click());close.style.marginTop='10px';list.append(close);
}
function build(g,s,refresh){
 style();g.kingdom.ensure(s);
 const resources=$('buildResources'),dialog=resources.closest('.dialog');
 if(lastBuild!==s){lastBuild=s;buildTab='Build';notice='';destination=''}
 $('buildTitle').textContent='Village orders';
 const intro=dialog.querySelector('.build-heading')?.nextElementSibling;if(intro)intro.textContent='Orders use local supplies. Resume play to start work.';
 const tier=Math.max(0,(window.ATSMetropolis?.info(s)?.tier||1)-1)*5;
 resources.classList.add('vc');resources.replaceChildren(header(g,s));
 const choose=name=>{buildTab=name;notice='';build(g,s,refresh)};
 resources.append(navigation(['Build','Equipment','Trade','Gather','Queue','Tribe'],buildTab,choose));
 const orders=$('equipmentCouncil'),progress=dialog.querySelector('.build-progress');
 for(const [tab,items] of Object.entries({Build:[$('buildCatalog'),$('buildFeedback')],Equipment:[orders],Gather:[$('resourceExpeditions')],Queue:[progress],Tribe:[$('tribalBuild'),$('buildTraining')]}))for(const e of items)hide(e,tab!==buildTab);
 if(buildTab==='Trade'){
  resources.append(trade(g,s,refresh));
  const box=el('section',null,'vc-box'),label=el('label','Regular deliveries'),menu=el('select');
  for(const t of [null,...g.settlements.filter(t=>t!==s&&t.population)]){const o=el('option',t?.name||'Off');o.value=t?.id??'';o.selected=s.routeTo===t?.id;menu.append(o)}
  menu.onchange=()=>{s.routeTo=g.settlements.find(t=>String(t.id)===menu.value)?.id??null;s.nextTrade=0;s.routeStatus=s.routeTo?'Preparing route':'';refresh()};
  label.append(menu);box.append(el('h3','Automatic trade'),label,el('p',(s.routeStatus?s.routeStatus+'. ':'')+'Send surplus food and timber every 90 seconds when safe. Set a return route at the other village for two-way trade.'));resources.append(box)
 }
 if(buildTab==='Gather'&&$('resourceExpeditions').hidden)resources.append(el('p','Visit the main hut to change collection ranges and dispatch gathering parties.'));
 if(buildTab==='Queue'){
  const jobs=(g.equipment.batches||[]).filter(b=>b.settlementId===s.id);
  resources.append(el('h3','Equipment orders'));
  if(!jobs.length)resources.append(el('p','No equipment batches waiting here.'));
  for(const b of jobs){const p=el('p',ATSOutfitItems[b.item].label+' · '+b.completed+' fitted · '+g.equipment.batchState(b));resources.append(p)}
  resources.append(button('Manage fittings',()=>choose('Equipment')))
 }
 for(const card of $('buildCatalog').children){
  if(card.querySelector('.vc-icon'))continue;
  const k=card.querySelector('[data-structure]')?.dataset.structure||'';
  card.prepend(icon(tier+(/tower|watch|guard|wall|barrier|palisade/i.test(k)?4:/storage|food|farm|garden/i.test(k)?3:/work|train|forge|mill/i.test(k)?2:/hut|home|house|nursery/i.test(k)?1:0)));
 }
}
window.ATSVillageConsole={overview,build,send,limits};
})();
