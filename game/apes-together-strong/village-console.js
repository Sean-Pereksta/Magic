/* Paused village management. Keep the existing simulation, fitting, government
   and construction controls as the single source of truth for all orders. */
(()=>{
'use strict';
const $=id=>document.getElementById(id),num=x=>Math.floor(x||0).toLocaleString();
function limits(g,s,t){
 const keep=window.ATSTrade?.reserves(g,s);
 return {food:Math.max(0,Math.min(s.specialization==='supply'?60:40,Math.floor(s.food-(keep?.food??s.population*(s.realmReserve||1.5))))),wood:t?Math.max(0,Math.min(12,Math.floor(s.wood-(keep?.wood??20)))):0,actors:g.kingdom.available(s).slice(0,3)};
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
// A commission's thumbnail uses the same building and tier as the field.
const buildingIcons=new Map();
function buildingIcon(kind,tier,fallback){
 // Commission IDs predate the corresponding field object names.
 kind=({defense:'barrier',store:'storage',workshop:'workShelter'})[kind]||kind;
 const defense={spearTower:'tower1',spearBattery:'tower2',spearBallista:'tower3',barrier:'wall1',perimeter:'gate1'}[kind];
 if(defense&&window.ATSWallArt){
  const c=defenseIcon(defense);
  c.className='vc-icon';c.style.cssText='';
  return c;
 }
 const art=window.ATSProvinceArt,frame=kind==='royalExpansion'?'treehall':
   kind==='warlordExpansion'?'solarPalace':art?.homeSprite?.(kind,Math.min(3,tier/5));
 if(!frame)return icon(fallback);
 if(!buildingIcons.has(frame)){
  const tile=art.sprite(frame,180);
  if(!tile)return icon(fallback);
  buildingIcons.set(frame,tile.toDataURL());
 }
 const img=el('img',null,'vc-icon');img.alt='';img.src=buildingIcons.get(frame);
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
 .vc-nav{display:flex;gap:6px;flex-wrap:wrap;margin:14px 0;scroll-margin-top:74px}
 .vc .vc-quick-appointment summary{cursor:pointer;padding:12px 0;color:#ffe1a0}
 .vc .vc-quick-appointment{margin:10px 0}
 .vc-nav .button{flex:1;background:#142f2e;color:#dbe9d9;border:1px solid #476455}
 .vc .button[aria-pressed=true],.vc .vc-go{background:#ebc779;color:#14231f;border-color:#f5d895}
 .vc-box,.vc .kingdom-controls,#build .build-card{padding:16px;border:1px solid #415e51;background:#112824;border-radius:12px}
 .vc-box+.vc-box{margin-top:12px}
 .vc .kingdom-controls{margin:10px 0}
 .vc .kingdom-controls button{margin:3px}
 .vc-note{color:#ffce81;padding:8px 0;font-weight:650}
 #build .build-card{
  position:relative;isolation:isolate;
  background:radial-gradient(ellipse 120px 95px at calc(100% - 74px) 58px,#7f87375c,#101d1700),
             linear-gradient(120deg,#18362c,#11231f 80%);
  border:1px solid #4d6650;border-top-color:#7b7f55;box-shadow:0 4px 12px #030c0b45;
 }
 #build .build-card .vc-icon{position:absolute;top:9px;right:12px;width:108px;height:94px;object-fit:contain;filter:drop-shadow(0 4px 3px #08090485)}
 #build .build-card h3,#build .build-card p{width:calc(100% - 108px)}
 #build .build-card h3{font:600 19px/1.17 Georgia,serif;color:#ffe5a8}
 #build .build-card p{min-height:60px;line-height:1.48;color:#cbdbcb}
 #build .build-card .build-cost{color:#f6d596}
 #build .build-card .button:not(:disabled){border-color:#798a5a;background:linear-gradient(#335a3e,#24412f)}
 #build .build-card .button:not(:disabled):hover{background:#466942;border-color:#e2c480}
 @media(max-width:470px){
  #build .build-card .vc-icon{top:12px;right:9px;width:86px;height:82px}
  #build .build-card h3,#build .build-card p{width:calc(100% - 81px)}
  #build .build-card h3{font-size:17px}
 }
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
 hero.append(buildingIcon('centre',tier,tier),copy);
 const stock=el('div',null,'vc-stock');
 for(const [i,k,v] of [[tier+1,'Residents',num(s.population)+' / '+num(s.housing)],[16,'Food',num(s.food)],[15,'Timber',num(s.wood)],[tier+2,'Builders',num(s.builders)]]){
  const n=el('div'),t=el('div');t.append(el('b',v),k);n.append(window.ATSVillageOrderUI?.emblem(({Residents:6,Food:0,Timber:1,Builders:5})[k])||icon(i),t);stock.append(n)
 }
 root.append(hero,stock);
 const note=s.attack?'Under attack. Construction pauses until the village is safe.':s.food<s.population*1.5?'Low food. Prioritize gathering or send supplies from another village.':s.population>=s.housing?'Housing is full. Add homes to keep growing.':g.colonies.growthLabel(s);
 root.append(el('div',note,'vc-note'));
 if(region){const detail=el('details');detail.append(el('summary',region.name+' · '+region.perk),el('p',region.behavior));root.append(detail)}
 return root
}
// Engraved symbols keep the section names as real text for controllers
// and screen readers, even when the navigation wraps on a phone.
const marks={
 Build:'M2 11 12 3l10 8-10-3zM5 12v8h14v-8M10 20v-6h4v6',
 Governor:'M3 7l5 4 4-7 4 7 5-4-2 10H5ZM6 20h12',
 Raids:'M4 20 18 6m-4 0 7-3-3 7M5 13l6 6M7 17l2 2',
 Stockpile:'M5 6 12 3l7 3-7 3ZM5 6v12l7 3 7-3V6M12 9v12M5 11l7 3 7-3',
 Network:'M6 16l5-9m2 0 5 9M8 18h8M9 5a3 3 0 1 0 6 0 3 3 0 1 0-6 0M2 18a3 3 0 1 0 6 0 3 3 0 1 0-6 0M16 18a3 3 0 1 0 6 0 3 3 0 1 0-6 0',
 Frontier:'M5 21V3l14 4-14 5M2 21h7',
 Trade:'M3 8h17l-4-4m4 12H3l4 4',
 Districts:'M3 4h7v7H3zM14 4h7v7h-7zM3 15h7v6H3zM14 15h7v6h-7z',
 Walls:'M3 5h4v4h3V5h4v4h3V5h4v15h-7v-4a2 2 0 0 0-4 0v4H3z',
 Equipment:'M12 3 4 6v5q0 6 8 10 8-4 8-10V6ZM12 7v9',
 Forge:'M3 7h18l-2 5h-5v5l4 3H6l4-3v-5H7z',
 Gather:'M3 21 16 8M5 17C2 5 13 6 21 3q-1 19-16 14Z',
 Queue:'M6 4h12M6 20h12M8 4v4l4 4-4 4v4m8 0v-4l-4-4 4-4V4',
 Tribe:'M3 10Q1 3 9 5q3-3 6 0 8-2 6 5h-2C23 24 1 24 5 10ZM8 10l2 1m6-1-2 1M8 16q4-3 8 0'
};
function mark(name){
 const path=marks[name];if(!path)return null;
 const ns='http://www.w3.org/2000/svg',svg=document.createElementNS(ns,'svg'),p=document.createElementNS(ns,'path');
 svg.setAttribute('viewBox','0 0 24 24');svg.setAttribute('aria-hidden','true');
 p.setAttribute('d',path);svg.append(p);return svg;
}
function navigation(names,current,fn){
 const nav=el('nav',null,'vc-nav');nav.setAttribute('aria-label','Village sections');
 for(const name of names){const b=button(name,()=>fn(name));b.setAttribute('aria-pressed',String(name===current));const pic=mark(name);if(pic)b.prepend(pic);nav.append(b)}
 return nav
}
// Both menus rebuild their contents after saving. Keep the governor's current
// position on edits, and bring the destination into view on section changes.
function governorRefresh(root,refresh){
 return ()=>{
  const dialog=root.closest('.dialog'),top=dialog.scrollTop;
  refresh();
  dialog.scrollTop=top;
 };
}
function revealSection(root){
 const nav=root.querySelector('.vc-nav');
 nav?.querySelector('[aria-pressed=true]')?.focus({preventScroll:true});
 nav?.scrollIntoView({block:window.innerWidth<=650?'start':'nearest'});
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
 root.append(el('h3','Send a delivery'),grid,el('p',(t?num(t.food)+' food and '+num(t.wood)+' timber at destination. ':'The traveling army accepts food only. ')+cap.actors.length+' carriers ready. Each trip needs two or three. Trade reserves stay at home.'),submit,status);
 for(const m of s.kingdomMissions.filter(m=>m.status==='traveling'&&m.kind==='supply'))root.append(el('p',m.returning?'Carriers returning home':(m.manifest||(m.regaliaCargo?num(m.regaliaCargo.amount)+' '+m.regaliaCargo.material:num(m.cargo.food)+' food and '+num(m.cargo.wood)+' timber'))+' traveling to '+(g.settlement(m.targetId)?.name||'the King')));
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
 const choose=name=>{
  overviewTab=({Walls:'Defense',Build:'Orders'})[name]||name;
  notice='';refresh();revealSection(list);
 };
 choose.tabs=['Village','Governor','Raids','Frontier','Stockpile','Network','Trade','Districts','Orders','Forge','Council','Defense'];
 const nav=navigation(choose.tabs,overviewTab,choose);
 const top=el('section');if(g.settlements.length>1)top.append(pick);
 top.append(['Governor','Raids','Stockpile','Network'].includes(overviewTab)?el('h3',s.name):header(g,s),nav);list.prepend(top);
 const panels=Object.fromEntries(choose.tabs.map(k=>[k,el('section',null,k==='Governor'?'':'vc-box')]));
 for(const [k,p] of Object.entries(panels)){p.hidden=k!==overviewTab;row.append(p)}
 head.hidden=true;
 if(window.ATSVillageOrderUI?.tabs.includes(overviewTab))panels[overviewTab].append(ATSVillageOrderUI.panel(overviewTab,g,s,governorRefresh(list,refresh),choose,icon));
 const openGovernor=()=>choose('Governor');
 if(overviewTab==='Village')panels.Village.append(ATSGovernor.summary(g,s,openGovernor));
 if(overviewTab==='Governor')panels.Governor.append(button('Raid authority',()=>choose('Raids')),button('Open frontier orders',()=>choose('Frontier')),ATSGovernor.panel(g,s,governorRefresh(list,refresh),choose));
 if(overviewTab==='Districts')panels.Districts.append(ATSDistricts.panel(g,s,governorRefresh(list,refresh)));
 if(overviewTab==='Frontier')panels.Frontier.append(ATSFrontierUI.panel(g,s,governorRefresh(list,refresh),choose));
 if(s.governorId!=null){
  priority.querySelector('select').disabled=true;
  priority.append(el('small','The governor sets work priorities. Choose a focus under Governor.'));
 }
 panels.Village.append(el('h3','Village health'),detail,project,priority,actions);
 panels.Orders.append(el('h3','Place an order'));
 const local=g.colonies.lodgeAt(g.king)?.id===s.id||g.equipment.workshopAt?.()?.settlement?.id===s.id;
 panels.Orders.append(el('p',local?'Choose a department. Work starts when you resume play.':'Visit this village’s main hut or workshop to place orders. Trade and council decisions are available from anywhere.'));
 const links=el('div',null,'vc-nav');
 for(const [label,tab] of [['Buildings','Build'],['Village walls','Walls'],['Weapons & armor','Equipment'],['Gather supplies','Gather'],['View queue','Queue']]){
  const b=button(label,()=>{lastBuild=s;buildTab=tab;open(s,tab)});b.disabled=!local;links.append(b)
 }
 panels.Orders.append(links,el('p',s.projects?.length+' construction projects · '+(g.equipment.batches||[]).filter(b=>b.settlementId===s.id).length+' equipment batches'));
 if(overviewTab==='Forge'&&window.ATSRegalia)panels.Forge.append(window.ATSRegalia.panel(g,s,refresh));
 if(overviewTab==='Trade'&&window.ATSTrade)panels.Trade.append(ATSTrade.panel(g,s,governorRefresh(list,refresh)));
 panels.Trade.append(trade(g,s,refresh),el('h3','Quick route'));
 const regular=[...council.querySelectorAll('label')].find(l=>l.textContent.startsWith('Regular deliveries'));
 if(regular)panels.Trade.append(regular,regular.nextElementSibling);
 const spec=kingdom.querySelector('label'),desc=kingdom.querySelector('.kingdom-detail');
 const appointment=council.querySelector('label');
 if(appointment){
  const details=el('details',null,'vc-quick-appointment'),note=appointment.nextElementSibling;
  appointment.before(button('Manage governor',openGovernor),details);
  details.append(el('summary','Quick appointment'),appointment);
  if(note?.matches('.kingdom-detail'))details.append(note);
 }
 panels.Council.append(el('h3','Village role'),spec,desc,council);
 kingdom.querySelector('select[aria-label$="supply destination"]')?.closest('.kingdom-actions')?.remove();
 const events=kingdom.querySelector('.kingdom-events');if(events)panels.Village.append(el('h3','Recent events'),events);
 if(overviewTab==='Defense'){const walls=wallPanel(g,s,refresh,false),manage=button('Manage walls',()=>{lastBuild=s;buildTab='Walls';notice='';open(s,'Walls')});manage.disabled=!local;walls.append(manage);if(!local)walls.append(el('p','Visit the main hut to order walls.'));panels.Defense.append(walls)}
 panels.Defense.append(el('h3','Protection and reinforcements'),kingdom);
 const close=button('Back to the forest',()=>$('closeOverview').click());close.style.marginTop='10px';list.append(close);
}
function defenseIcon(id){
 const c=el('canvas');c.width=192;c.height=160;c.style.cssText='display:block;width:96px;height:80px;margin:0 auto 6px';
 c.setAttribute('aria-hidden','true');
 const draw=()=>{const f=window.ATSWallArt?.get(id);if(!f)return;const z=Math.min(c.width/f.w,c.height/f.h);c.getContext('2d').drawImage(f.image,f.x,f.y,f.w,f.h,(192-f.w*z)/2,160-f.h*z,f.w*z,f.h*z)};
 draw();window.ATSWallArt?.ready?.then(draw);return c;
}
function defenseOrders(g,s,refresh,local){
 const root=el('div'),policy=g.colonies.wallPolicy(s),names=['','Timber','Reinforced timber','Ironbound'];
 const field=(parent,title,options,value)=>{
  const label=el('label',title),select=el('select');
  for(const [id,text] of options){const opt=el('option',text);opt.value=id;opt.selected=String(id)===String(value);select.append(opt)}
  label.append(select);parent.append(label);return select;
 };
 const form=el('div',null,'vc-grid'),status=el('div',notice,'vc-note');status.setAttribute('role','status');
 if(notice)status.style.cssText='position:sticky;top:0;z-index:2;padding:10px;background:#19392e;border-radius:8px';
 root.append(status,el('h3','Governor orders'),el('p',s.governorId==null?'Appoint a leader under Governor to carry out automatic wall orders. You can save instructions now.':'These orders apply to '+s.name+' only.'),form);
 const mode=field(form,'Wall construction',[['manual','Standard village planning'],['maintain','Maintain existing walls'],['ring','Complete one perimeter'],['expand','Expand when the village outgrows its walls']],policy.mode);
 const tier=field(form,'Automatic upgrade target',[[1,'Keep current tiers'],[2,names[2]],[3,names[3]]],policy.tier);
 const repairs=field(form,'Automatic repairs',[[1,'Repair damaged sections'],[0,'Do not order repairs']],policy.repairs?1:0);
 const label=el('label','Timber to keep in reserve'),reserve=el('input');reserve.type='number';reserve.min='0';reserve.step='1';reserve.value=policy.reserve;label.append(reserve);form.append(label);
 const apply=button('Save governor orders',()=>{
  if(!reserve.value||!reserve.checkValidity()){status.textContent='Enter a whole number of timber to keep.';return}
  const r=g.colonies.setWallPolicy(s,{mode:mode.value,tier:+tier.value,repairs:!!+repairs.value,reserve:+reserve.value});
  if(!r.ok){status.textContent=r.reason;return}
  notice='Governor orders saved for '+s.name+'.';refresh();
 });
 root.append(el('p','Standard planning keeps the village’s usual building decisions. Choose a maintenance or perimeter order to automate upgrades. Lowering the target keeps existing upgrades. An approved ring continues construction. The reserve applies to unpaid wall work. Other village spending can still use that timber.'),apply,el('p',g.colonies.wallStatus(s)));
 if(!local)return root;
 root.append(el('h3','Upgrade walls and gates'),el('p','Builders improve existing sections in place. Costs are per section and apply one tier at a time.'));
 const cards=el('div',null,'vc-grid');root.append(cards);
 for(const t of [1,2,3]){
  const card=el('div',null,'vc-box'),count=(s.barriers||[]).filter(b=>(b.wallTier||1)===t).length;
  const art=el('div');art.style.cssText='display:flex;flex-wrap:wrap;justify-content:center';art.append(defenseIcon('wall'+t),defenseIcon('gate'+t));card.append(art,el('strong',names[t]),el('p',num(count)+' sections'));
  if(t>1){
   card.append(el('p',t===2?'10 timber adds 180 durability.':'18 timber adds another 260 durability after reinforcement.'));
   const cost=(s.barriers||[]).reduce((n,b)=>{
    const from=Math.max(b.wallTier||1,b.orderedWallTier||1);
    return n+(from<2?10:0)+(t===3&&from<3?18:0);
   },0);
   const b=button('Upgrade to '+names[t].toLowerCase(),()=>{const r=g.colonies.upgradeWalls(s,t);notice=r.reason||'Upgrade ordered.';refresh()});
   b.disabled=!cost||g.colonies.lodgeAt(g.king)!==s;
   if(cost)card.append(el('p',num(cost)+' additional timber for this order.'));
   card.append(b);
  }
  cards.append(card);
 }
 root.append(el('h3','Village towers'));
 const towers=window.ATSVillageTowers.list(g,s),grid=el('div',null,'vc-grid');
 const catalog=el('div',null,'vc-grid');
 for(const item of g.colonies.catalog(s).filter(o=>['spearTower','spearBattery','spearBallista'].includes(o.kind))){
  const card=el('div',null,'vc-box'),b=button('Build '+item.label.toLowerCase(),()=>{
   const r=g.colonies.commission(s.id,item.kind);notice=r.reason||item.label+' ordered.';refresh();
  });
  b.disabled=!item.available;card.append(el('strong',item.label),el('p',item.description),
    el('p',num(item.cost.wood)+' timber · '+num(item.cost.food)+' food · '+num(item.queued)+' queued'),b);
  if(item.reason)card.append(el('p',item.reason));catalog.append(card);
 }
 root.append(catalog);
 if(towers.length)root.append(el('h3','Tower upgrades'));
 root.append(grid);
 for(const t of towers){
  const card=el('div',null,'vc-box'),n=t.next;
  card.append(defenseIcon('tower'+t.tier),el('strong',t.label+' · Tier '+t.tier),
   el('p',(t.staffed?'Staffed':'Needs a defender')+' · '+num(t.hp)+' / '+num(t.maxHp)+' durability'),
   el('p','Range '+num(t.range)+' · Damage '+num(t.damage)+' · Reload '+Number(t.reload).toFixed(1)+' s'));
  if(t.hp<t.maxHp){
   const b=button(t.repairing?'Repair queued':'Repair for 4 timber',()=>{const r=ATSVillageTowers.repair(g,s,t.id);notice=r.reason;refresh()});
   b.disabled=!t.canRepair;card.append(b);
  }
  if(t.queued)card.append(el('p','Upgrade queued · '+Math.round((t.progress||0)*100)+'%'));
  else if(n){
   card.append(el('p','Next tier gives '+num(n.maxHp)+' durability, '+num(n.range)+' range, '+num(n.damage)+' damage and a '+Number(n.reload).toFixed(1)+' s reload.'));
   const b=button('Upgrade for '+num(n.wood)+' timber and '+num(n.food)+' food',()=>{const r=ATSVillageTowers.upgrade(g,s,t.id);notice=r.reason||'Tower upgrade ordered.';refresh()});
   b.disabled=!t.available;card.append(b);if(!t.available&&t.reason)card.append(el('p',t.reason));
  }else card.append(el('p','Fully upgraded'));
  grid.append(card);
 }
 return root;
}

function wallPanel(g,s,refresh,order){
 const root=el('section',null,'vc-box'),p=s.perimeter,all=s.barriers||[],jobs=(s.projects||[]).filter(j=>!j.done&&j.kind==='barrier');
 const live=all.filter(b=>b.hp>0&&!b.dead),damaged=all.filter(b=>b.dead||b.hp<b.maxHp);
 const grid=el('div',null,'vc-grid'),info=el('div');
 root.append(el('h3','Village walls'),grid);
 // Project the actual planned and installed sections in the same orientation as the field.
 // This runs only when the paused management panel opens or an order changes.
 const parts=new Map(),colors={Planned:'#839896',Queued:'#ffd177',Built:'#75dfaa',Damaged:'#ff907d'};
 const add=(id,o,state)=>parts.set(id,{o,state});
 for(const o of p?.plots||[])add(o.existingId||o.projectId+'-barrier',o,'Planned');
 for(const j of jobs)if(!j.awaitingPlot)add(j.id+'-barrier',j,'Queued');
 for(const b of all)add(b.id,b,b.dead||b.hp<b.maxHp?'Damaged':'Built');
 if(parts.size){
  const box=el('div'),map=el('canvas');map.width=720;map.height=440;
  map.style.cssText='display:block;width:100%;height:auto;max-width:480px;margin:auto;background:#091e1d;border-radius:10px';
  map.setAttribute('role','img');map.setAttribute('aria-label','Village wall layout around the main hut. Diamonds mark gates.');
  const ctx=map.getContext('2d'),project=(x,y)=>[(x-s.x-y+s.y)*.8,(x-s.x+y-s.y)*.42];
  let scale=2;
  const lines=[];
  for(const {o,state} of parts.values()){
   const vertical=o.barrierDir!=null?Math.abs(Math.sin(o.barrierDir))>.707:o.h>o.w;
   const half=(o.barrierWidth||Math.max(o.w||0,o.h||0)||64)/2,dx=vertical?0:half,dy=vertical?half:0;
   const a=project(o.x-dx,o.y-dy),b=project(o.x+dx,o.y+dy);
   for(const [x,y] of [a,b])scale=Math.min(scale,326/Math.max(1,Math.abs(x)),186/Math.max(1,Math.abs(y)));
   lines.push({a,b,state,gate:o.gate});
  }
  ctx.translate(360,220);ctx.lineWidth=9;
  for(const {a,b,state} of lines){
   ctx.strokeStyle=colors[state];ctx.beginPath();ctx.moveTo(a[0]*scale,a[1]*scale);ctx.lineTo(b[0]*scale,b[1]*scale);ctx.stroke();
  }
  for(const {a,b,state,gate} of lines)if(gate){
   ctx.save();ctx.translate((a[0]+b[0])*scale/2,(a[1]+b[1])*scale/2);ctx.rotate(Math.PI/4);
   ctx.fillStyle='#091e1d';ctx.fillRect(-12,-12,24,24);ctx.strokeStyle=colors[state];ctx.lineWidth=5;ctx.strokeRect(-12,-12,24,24);ctx.restore();
  }
  ctx.fillStyle='#fff0c9';ctx.textAlign='center';ctx.font='bold 26px system-ui';ctx.fillText('Main hut',0,8);
  box.append(map);
  const key=el('div');key.style.cssText='display:flex;gap:5px 14px;flex-wrap:wrap;margin-top:8px';
  for(const [name,color] of Object.entries(colors)){const label=el('span','■ '+name);label.style.color=color;key.append(label)}
  key.append(el('span','◇ Gate'));box.append(key);grid.append(box);
 }
 grid.append(info);
 info.append(el('strong',num(live.length)+' standing  ·  '+num(live.filter(b=>b.gate).length)+' gates  ·  '+num(damaged.length)+' need repair'));
 if(p){
  const n=g.colonies.perimeterCoverage(s),bar=el('progress');
  bar.max=Math.max(1,n.total);bar.value=n.complete;bar.style.cssText='width:100%;accent-color:#75dfaa;margin-top:12px';
  bar.setAttribute('aria-label','Completed sections of current perimeter');
  info.append(bar,el('p',g.colonies.perimeterStatus(s)));
  if(p.stage==='building'){
   const installed=new Set(all.map(b=>b.id)),paid=new Set(jobs.filter(j=>j.paidCost).map(j=>j.id));
   const remaining=p.plots.reduce((sum,o)=>sum+(installed.has(o.existingId)||installed.has(o.projectId+'-barrier')||paid.has(o.projectId)?0:o.gate?12:8),0);
   info.append(el('p',num(remaining)+' timber left for new sections, excluding repairs.'));
  }
 }else info.append(el('p','Survey a ring around the village with a gate on each side. Builders spend timber one section at a time.'));
 const repairs=(s.projects||[]).filter(j=>!j.done&&j.kind==='repairBarrier').length;
 if(jobs.length||repairs)info.append(el('p',num(jobs.length)+' sections queued or underway  ·  '+num(repairs)+' repairs queued'));
 if(order){
  const item=g.colonies.catalog(s).find(i=>i.kind==='perimeter');
  if(item){
   if(item.available)info.append(el('p','Estimated construction cost is '+num(item.cost.wood)+' timber. The final cost depends on the terrain.'));
   const b=button(p?.stage==='blocked'?'Retry wall survey':p?.stage==='complete'&&item.available?'Plan an outer wall':p?'Wall plan active':'Plan village walls',()=>{
    const result=g.colonies.commission(s.id,'perimeter');notice=result.ok?'Wall order placed.':result.reason||'';refresh();
   });
   b.disabled=!item.available;b.classList.add('vc-go');info.append(b);
   if(!item.available&&item.reason&&item.reason!==g.colonies.perimeterStatus(s))info.append(el('p',item.reason));
  }
  info.append(el('p','Resume play to survey, gather timber and build.'));
 }
 root.append(defenseOrders(g,s,refresh,order));
 root.append(el('h3','Crossing your walls'),el('p','Keep moving toward a friendly wall to climb over it. Followers climb automatically. Leave room to land on both sides, or use a gate.'));
 return root;
}

function build(g,s,refresh){
 style();g.kingdom.ensure(s);
 const resources=$('buildResources'),dialog=resources.closest('.dialog');
 if(lastBuild!==s){lastBuild=s;buildTab='Build';notice='';destination=''}
 $('buildTitle').textContent=buildTab==='Build'?'Village orders':s.name+' · '+buildTab;
 const heading=dialog.querySelector('.build-heading'),intro=heading?.nextElementSibling;
 if(intro)intro.hidden=true;
 if(heading&&!heading.querySelector('.vc-paused'))$('closeBuild').before(el('span','Forest paused · Resume to start work','vc-paused'));
 const tier=Math.max(0,(window.ATSMetropolis?.info(s)?.tier||1)-1)*5;
 resources.classList.add('vc');dialog.dataset.council=buildTab;
 resources.replaceChildren(buildTab==='Build'?header(g,s):el('h3',s.name,'vc-location'));
 const choose=name=>{
  buildTab=({Defense:'Walls',Orders:'Build'})[name]||name;
  notice='';build(g,s,refresh);revealSection(resources);
 };
 choose.tabs=['Build','Governor','Raids','Frontier','Stockpile','Network','Trade','Districts','Walls','Equipment','Forge','Gather','Queue','Tribe'];
 resources.append(navigation(choose.tabs,buildTab,choose));
 if(window.ATSVillageOrderUI?.tabs.includes(buildTab))resources.append(ATSVillageOrderUI.panel(buildTab,g,s,governorRefresh(resources,refresh),choose,icon));
 if(buildTab==='Build'){
  const head=el('div',null,'vc-blueprints'),heading=el('div');
  heading.append(el('h3','Construction'),el('span',g.colonies.settlementSummary(s)));
  head.append(heading);
  const pending=g.colonies.commissioningSlots(s).active;
  if(pending)head.append(button(num(pending)+(pending===1?' queued commission':' queued commissions'),()=>choose('Queue')));
  head.append(ATSGovernor.summary(g,s,()=>choose('Governor')));resources.append(head);
 }
 if(buildTab==='Governor')resources.append(button('Raid authority',()=>choose('Raids')),button('Open frontier orders',()=>choose('Frontier')),ATSGovernor.panel(g,s,governorRefresh(resources,refresh),choose));
 if(buildTab==='Districts')resources.append(ATSDistricts.panel(g,s,governorRefresh(resources,refresh)));
 if(buildTab==='Frontier')resources.append(ATSFrontierUI.panel(g,s,governorRefresh(resources,refresh),choose));
 const gathering=$('expeditionPriority');
 gathering.disabled=s.governorId!=null;
 gathering.title=gathering.disabled?'The governor sets gathering priorities. Choose a focus under Governor.':'';
 const orders=$('equipmentCouncil'),progress=dialog.querySelector('.build-progress');
 for(const [tab,items] of Object.entries({Build:[$('buildCatalog'),$('buildFeedback')],Equipment:[orders],Gather:[$('resourceExpeditions')],Queue:[progress],Tribe:[$('tribalBuild'),$('buildTraining')]}))for(const e of items)hide(e,tab!==buildTab);
 if(buildTab==='Forge'&&window.ATSRegalia)resources.append(window.ATSRegalia.panel(g,s,refresh));
 if(buildTab==='Walls')resources.append(wallPanel(g,s,refresh,true));
 if(buildTab==='Trade'){
  if(window.ATSTrade)resources.append(ATSTrade.panel(g,s,governorRefresh(resources,refresh)));
  resources.append(trade(g,s,refresh));
  const box=el('section',null,'vc-box'),label=el('label','Regular deliveries'),menu=el('select');
  for(const t of [null,...g.settlements.filter(t=>t!==s&&t.population)]){const o=el('option',t?.name||'Off');o.value=t?.id??'';o.selected=s.routeTo===t?.id;menu.append(o)}
  menu.onchange=()=>{s.routeTo=g.settlements.find(t=>String(t.id)===menu.value)?.id??null;s.nextTrade=0;s.routeStatus=s.routeTo?'Preparing route':'';refresh()};
  label.append(menu);box.append(el('h3','Automatic trade'),label,el('p',(s.routeStatus?s.routeStatus+'. ':'')+'Send surplus food and timber every 90 seconds when safe. Set a return route at the other village for two-way trade.'));resources.append(box)
 }
 if(buildTab==='Gather'&&$('resourceExpeditions').hidden)resources.append(el('p','Visit the main hut to change collection ranges and dispatch gathering parties.'));
 if(buildTab==='Gather'&&!$('resourceExpeditions').hidden&&gathering.disabled)resources.append(el('p',gathering.title));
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
  const cost=card.querySelector('.build-cost');
  if(cost&&window.ATSVillageOrderUI)cost.prepend(ATSVillageOrderUI.emblem(1));
  card.prepend(buildingIcon(k,tier,tier+(/tower|watch|guard|wall|barrier|palisade|perimeter/i.test(k)?4:/storage|food|farm|garden/i.test(k)?3:/work|train|forge|mill/i.test(k)?2:/hut|home|house|nursery/i.test(k)?1:0)));
 }
}
window.ATSVillageConsole={overview,build,send,limits};
})();

