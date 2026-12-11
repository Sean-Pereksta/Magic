/* Exact-unit field commands. Selection and map gestures own only armed pointers. */
(()=>{
'use strict';
const clamp=(x,a,b)=>Math.max(a,Math.min(b,x));
function picked(list,project,a,b){
 const tap=Math.hypot(a.x-b.x,a.y-b.y)<9,ids=[];let nearest=32;
 for(const u of list){
  const p=project(u),d=Math.hypot(p.x-b.x,p.y-b.y);
  if(tap){if(d<nearest){ids[0]=u.id;nearest=d}}
  else if(p.x>=Math.min(a.x,b.x)-5&&p.x<=Math.max(a.x,b.x)+5&&p.y>=Math.min(a.y,b.y)-5&&p.y<=Math.max(a.y,b.y)+5)ids.push(u.id);
 }
 return ids;
}
function march(s,p,shape){
 const units=s.selected.length?s.selectedMembers():[];
 if(!units.length)return false;
 const center=s.center(),theta=Math.atan2(p.y-center.y,p.x-center.x),x=Math.cos(theta),y=Math.sin(theta);
 const cols=shape==='Column'?Math.min(4,Math.ceil(Math.sqrt(units.length))):Math.ceil(Math.sqrt(units.length)*(shape==='Line'?2:1));
 const gap=shape==='Loose'?46:31;
 // Keep neighbors together across species, with the closest rank leading.
 units.sort((a,b)=>(b.x-a.x)*x+(b.y-a.y)*y);
 if(!s.immediate('move',p))return false;
 if(shape==='Bands'&&window.ATSFrontierLife){
  window.ATSFrontierLife.arrangeMarch(units,x,y);
  return true;
 }
 for(let i=0;i<units.length;i+=cols){
  const row=units.slice(i,i+cols).sort((a,b)=>(a.y-b.y)*x-(a.x-b.x)*y);
  row.forEach((a,j)=>{
   const side=(j-(row.length-1)/2)*gap,back=i/cols*gap;
   if(a.armyOrder)a.armyOrder.offset={x:-y*side-x*back,y:x*side-y*back};
  });
 }
 return true;
}
function install({army,renderer,getGame,playing,reset}){
 const hud=document.getElementById('hud'),world=renderer.canvas;
 const el=(tag,parent,txt)=>{const n=document.createElement(tag);parent.append(n);if(txt)n.textContent=txt;return n};
 el('style',document.head,`
 #fieldTools{position:absolute;left:50%;top:82px;transform:translateX(-50%);z-index:18;pointer-events:auto;text-align:center;color:#fff0be;font:13px system-ui}
 #fieldTools button,#fieldTools select{min-height:39px;padding:5px 10px;margin:2px;border:1px solid #778663;border-radius:7px;background:#112c26;color:#fff1c2;font:600 13px system-ui;letter-spacing:0}
 #fieldTools button[aria-pressed=true]{background:#486d51;border-color:#f0ca70}
 #fieldTools button:disabled{opacity:.45}
 #fieldTray{position:absolute;left:50%;transform:translateX(-50%);width:min(360px,90vw);max-height:calc(100dvh - 145px);overflow:auto;background:#0d2725fa;border:1px solid #aa965f;padding:9px;border-radius:12px;box-shadow:0 6px 26px #0009}
 #fieldMap{position:fixed;inset:0;width:100%;height:100%;touch-action:none;pointer-events:auto;z-index:17}
 #fieldBox{position:fixed;pointer-events:none;border:2px solid #ffe28d;background:#86ffd42b;z-index:100}
 #fieldTools [hidden],#fieldMap[hidden],#fieldBox[hidden]{display:none!important}
 @media(max-height:470px){#fieldTools{top:48px}#fieldTray{max-height:calc(100dvh - 106px)}}
 `);
 const map=el('canvas',hud),box=el('div',hud),bar=el('div',hud);
 map.id='fieldMap';box.id='fieldBox';bar.id='fieldTools';map.hidden=box.hidden=true;
 let mode='',drag=null,add=false,saving=false,cam=null,last=0,owner=null;
 const button=(parent,label,action)=>{const b=el('button',parent,label);b.type='button';b.onclick=()=>{action();refresh()};return b};
 const active=()=>getGame()?.siege,members=()=>active()?.selected.length?active().selectedMembers():[];
 const toggle=button(bar,'Squads',()=>{tray.hidden=!tray.hidden;mode='';if(!tray.hidden&&intel.open)updateIntel()});
 const exit=button(bar,'Exit map',()=>{map.hidden=true;mode='';tray.hidden=true});
 const tray=el('div',bar);tray.id='fieldTray';tray.hidden=exit.hidden=true;
 const note=el('div',tray,'Drag a box or tap one field ape. Shift-drag also works anywhere in play.');
 function arm(m){reset();army.cancel();mode=m;tray.hidden=true}
 const line=el('div',tray);
 button(line,'Drag select',()=>arm('Select'));
 const plus=button(line,'Add',()=>add=!add);
 button(line,'All',()=>{active().selectUnits(active().members(ATSSiegeSpecies).map(a=>a.id));army.update(true)});
 button(line,'Clear',()=>army.cancelPlanning());
 const row=el('div',tray),shape=el('select',row);shape.setAttribute('aria-label','March formation');
 for(const v of ['Bands','Block','Line','Column','Loose'])el('option',shape,v);
 const move=button(row,'Move here…',()=>arm('Move'));
 const guard=button(row,'Guard…',()=>arm('Guard'));
 const hold=button(row,'Stop',()=>{const s=active();for(const a of members()){s.g.champions?.removeMember(a.id);s.g.tactics?.clearOrder(a);s.clearActor(a);a.state='hold';a.target={x:a.x,y:a.y}}});
 const follow=button(row,'Follow King',()=>{const s=active();for(const a of members()){s.g.champions?.removeMember(a.id);s.g.tactics?.clearOrder(a);s.clearActor(a);a.state='follow'}});
 const slots=el('div',tray),save=button(slots,'Save to…',()=>saving=!saving);
 function slot(i,write){
  const s=active();s.squads??=[[],[],[],[]];
  if(write){const ids=members().map(a=>a.id);if(ids.length)s.squads[i]=ids;saving=false}
  else if(s.squads[i]?.length){s.selectUnits(s.squads[i]);army.mode='route';army.update(true)}
 }
 const buttons=Array.from({length:4},(_,i)=>button(slots,String(i+1),()=>slot(i,saving)));
 el('div',tray,'Alt + 1–4 selects a squad. Add Shift to save it.');
 const maps=el('div',tray);
 button(maps,'Kingdom map',()=>{cam={x:getGame().king.x,y:getGame().king.y,z:.08};map.hidden=false;tray.hidden=true;mode='';last=0});
 const intel=el('details',maps);intel.style.cssText='margin:10px 0;padding:10px;background:#17352d;border-radius:9px';
 const summary=el('summary',intel,'Human cities');summary.style.cssText='cursor:pointer;font-weight:bold;padding:6px';
 const reports=el('div',intel);
 const updateIntel=()=>window.ATSCityIntel?.report(reports,getGame(),s=>{
   cam={x:s.x,y:s.y,z:clamp(Math.min(innerWidth,innerHeight)/((s.radius||470)*2.8),.05,.65)};
   map.hidden=false;tray.hidden=true;mode='';last=0;refresh();
 });
 intel.ontoggle=()=>{if(intel.open)updateIntel()};
 const controls=el('span',maps);
 button(controls,'−',()=>zoom(.65));button(controls,'+',()=>zoom(1.5));
 button(controls,'Center',()=>Object.assign(cam,members().length?active().center():{x:getGame().king.x,y:getGame().king.y}));
 el('div',controls,'Drag to pan. Gold marks the King, mint marks selected apes. Use Drag select or Move here to command on the map.');
 const zoom=k=>cam.z=clamp(cam.z*k,.002,1.2);
 map.onwheel=e=>{e.preventDefault();zoom(e.deltaY>0?.8:1.25)};
 function cancel(){mode='';drag=null;box.hidden=true}
 function refresh(){
  const s=active();if(!s)return;
  if(owner!==s){owner=s;cancel();tray.hidden=map.hidden=true;saving=add=false}
  const n=members().length;
  realm?.refresh();
  toggle.textContent=mode?mode+' · Cancel':'Squads'+(n?' · '+n:'');
  toggle.setAttribute('aria-expanded',String(!tray.hidden));exit.hidden=controls.hidden=map.hidden;
  plus.setAttribute('aria-pressed',String(add));save.setAttribute('aria-pressed',String(saving));
  for(const b of [move,guard,hold,follow,save])b.disabled=!n;
  buttons.forEach((b,i)=>{const ids=s.squads?.[i]||[];b.textContent=(i+1)+' · '+ids.filter(id=>s.eligible(s.g.apesById.get(id)||{})).length;b.disabled=saving?!n:!ids.length});
 }
 const project=u=>map.hidden?renderer.project(u.x,u.y,(u.elevation||0)+18):{x:innerWidth/2+(u.x-cam.x)*cam.z,y:innerHeight/2+(u.y-cam.y)*cam.z};
 const target=p=>map.hidden?renderer.unproject(p.x,p.y):{x:cam.x+(p.x-innerWidth/2)/cam.z,y:cam.y+(p.y-innerHeight/2)/cam.z};
 const realm=window.ATSRealm?.install({bar,tray,map,getGame,project,arm,center:p=>{cam.x=p.x;cam.y=p.y}});
 const stop=e=>{e.preventDefault();e.stopImmediatePropagation()};
 window.addEventListener('pointerdown',e=>{
  if(!playing()||![world,map].includes(e.target)||e.button!==0)return;
  const action=mode||(e.shiftKey?'Select':e.target===map?'Pan':'');if(!action)return;
  stop(e);if(drag)return;reset();army.cancel();tray.hidden=true;
  drag={id:e.pointerId,x:e.clientX,y:e.clientY,action,add:add||e.ctrlKey||e.metaKey,cx:cam?.x,cy:cam?.y};
  e.target.setPointerCapture(e.pointerId);
 },true);
 window.addEventListener('pointermove',e=>{
  if(drag?.id!==e.pointerId)return;stop(e);
  const dx=e.clientX-drag.x,dy=e.clientY-drag.y;
  if(drag.action==='Pan'){cam.x=drag.cx-dx/cam.z;cam.y=drag.cy-dy/cam.z}
  if(drag.action==='Select'){box.hidden=false;Object.assign(box.style,{left:Math.min(e.clientX,drag.x)+'px',top:Math.min(e.clientY,drag.y)+'px',width:Math.abs(dx)+'px',height:Math.abs(dy)+'px'})}
 },true);
 window.addEventListener('pointerup',e=>{
  if(drag?.id!==e.pointerId)return;stop(e);
  const d=drag,b={x:e.clientX,y:e.clientY};cancel();if(!playing())return;
  const s=active();
  if(d.action==='Hold here'||(d.action==='Pan'&&Math.hypot(d.x-b.x,d.y-b.y)<9))realm?.tap(d.action,target(b),b);
  else if(d.action==='Select'){
   const ids=picked(s.members(ATSSiegeSpecies).filter(a=>!map.hidden||Math.hypot(a.x-s.g.king.x,a.y-s.g.king.y)<(s.g.viewRadius||760)+95),project,d,b);
   s.selectUnits([...(d.add?members().map(a=>a.id):[]),...ids]);army.mode='route';s.status=s.unitIds.length+' field apes selected';
  }else if(d.action==='Move')march(s,target(b),shape.value);
  else if(d.action==='Guard'&&members().length)s.immediate('defend',target(b));
  army.update(true);refresh();
 },true);
 for(const event of ['pointercancel','lostpointercapture'])window.addEventListener(event,e=>{if(drag?.id===e.pointerId)cancel()},true);
 window.addEventListener('blur',cancel);
 window.addEventListener('keydown',e=>{
  if(!playing())return;
  if(e.key==='Escape'&&(mode||!tray.hidden||!map.hidden)){stop(e);cancel();tray.hidden=map.hidden=true;refresh()}
  if(e.altKey&&/^Digit[1-4]$/.test(e.code)){stop(e);slot(+e.code.at(-1)-1,e.shiftKey);refresh()}
 },true);
 function paint(){
  const g=getGame(),w=innerWidth,h=innerHeight;
  if(map.width!==w||map.height!==h){map.width=w;map.height=h}
  const c=map.getContext('2d');c.fillStyle='#081d23';c.fillRect(0,0,w,h);
  const size=g.world.revealCellSize||192;
  for(const key of g.world.discovered||[]){
   const [x,y]=key.split(',').map(n=>Number(n)*size),p=project({x,y}),d=size*cam.z;
   if(p.x+d<0||p.x>w||p.y+d<0||p.y>h)continue;
   const t=g.world.terrain(x+size/2,y+size/2);
   c.fillStyle=t.water?'#216076':realm?.tint(g,key,x+size/2,y+size/2)||(t.road?'#726a53':'#264838');
   c.fillRect(p.x,p.y,d+.5,d+.5);
  }
  window.ATSCityIntel?.paint(c,g,project,cam.z);
  function dot(u,color,r,label){const p=project(u);c.fillStyle=color;c.beginPath();c.arc(p.x,p.y,r,0,7);c.fill();if(label){c.font='bold 13px system-ui';c.fillText(label,p.x+9,p.y+5)}}
  for(const s of g.settlements||[])dot(s,'#ffca88',6,s.name||'Village');
  const selected=new Set(members());
  for(const a of active().members(ATSSiegeSpecies))if(!selected.has(a))dot(a,'#eee4bc',2);
  for(const a of selected)dot(a,'#57ffd1',4);
  realm?.paint(c,g);
  dot(g.king,'#ffcd48',7,'King');
  c.fillStyle='#fff4c9';c.font='14px system-ui';c.fillText('Kingdom   /   Drag to pan   ·   Tap to survey   ·   Realm for orders',14,h-22);
 }
 return {refresh,tick(t){if(!playing()){cancel();tray.hidden=map.hidden=exit.hidden=true;realm?.refresh();return}window.ATSCityIntel?.tick(getGame(),renderer);if(!map.hidden&&t-last>80){last=t;paint()}}};
}
window.ATSSquads={install,picked,march};
})();

