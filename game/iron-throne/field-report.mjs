import { atWar, kingdom, projectedBattleLosses, sizeOf } from './core.mjs';
import { localHouseId } from './house-control.mjs';
import { armyName } from './army-organization.mjs';

const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));

// Only the first observed engagement on this route. Never estimate a scout
// marker, an allied army, an unobserved garrison or a peaceful border.
export function firstClash(view,owner,path){
  const enemies=new Set(view.armies.filter(a=>!a.remembered&&a.owner!==owner&&
    view.tiles[a.tile]?.fog==='visible'&&atWar(view,owner,a.owner)&&sizeOf(a)>0).map(a=>a.tile));
  return path.find(id=>enemies.has(id));
}

export function lossCard(view,forecast,{brief=false}={}){
  if(forecast?.kind!=='battle')return '';
  const {yours,theirs,command,before,support}=forecast;
  const ourArmy=view.armies.find(a=>a.id===forecast.attackerId);
  const enemy=kingdom(view,forecast.enemyOwner);
  const row=(label,title,range,count)=>`<div class="loss-side"><small>${label} · ${count} troops</small><b>${range.low}–${range.high}</b><span>${esc(title)}</span></div>`;
  const lead=command.name?esc(command.name)+' · '+esc(command.grade):'No general';
  const precision=['Very broad','Broad','Moderate','Good','High','Very high'][command.quality+1];
  return `<section class="field-report" aria-label="Estimated troop losses">
    <header>Estimated losses</header>
    <div class="loss-pair">${row('Yours',armyName(ourArmy),yours,before[0])}${row('Enemy',enemy?.name||'Defender',theirs,before[1])}</div>
    <div class="forecast-lead"><strong>${lead}</strong><span>${precision} ${command.quality<1?'range':'precision'}</span></div>
    <p>${support?'Includes '+support+' other visible '+(support===1?'army':'armies')+'. ':''}${forecast.multipleDefenders?'First defending army shown. ':''}${brief?'One clash. Forces may move.':'Ranges cover these two armies in one clash. Orders and reinforcements can change the outcome.'}</p>
  </section>`;
}

export function installFieldReport(map){
  const canvas=map.canvas,wrap=canvas.parentElement;
  const report=document.createElement('aside');
  report.id='field-inspection';report.hidden=true;report.setAttribute('role','status');report.setAttribute('aria-live','polite');
  wrap.append(report);
  let tile=null,timer=null;
  const hide=()=>{clearTimeout(timer);tile=null;report.hidden=true;};
  const inspect=e=>{
    if(e.pointerType==='touch'||e.buttons||map.pointers.size||!map.armyId||map.previewOrder)return hide();
    const view=map.getState(),id=map.tileAt(e.clientX,e.clientY);
    if(id===tile)return;
    hide();
    const owner=localHouseId(view),army=view.armies.find(a=>a.id===map.armyId&&a.owner===owner);
    if(!army||!view.knowledgeView||view.outcome||!firstClash(view,owner,[id]))return;
    tile=id;
    // Delay only the transient hover. A tap or route preview is immediate.
    timer=setTimeout(()=>{
      if(tile!==id||view!==map.getState()||map.armyId!==army.id||map.pointers.size)return;
      const forecast=projectedBattleLosses(view,army.id,id);
      if(!forecast)return;
      report.innerHTML=lossCard(view,forecast,{brief:true});
      report.hidden=false;
      const rect=wrap.getBoundingClientRect(),x=e.clientX-rect.left,y=e.clientY-rect.top;
      const gap=Math.min(112,Math.max(36,map.zoom*23)),w=report.offsetWidth,h=report.offsetHeight;
      // Prefer clear ground below the soldiers. Keep the space between
      // the two armies readable for orders and bridge approaches.
      const under=y+gap*.93+h<rect.height-16,above=y-gap*1.5-h>10;
      const left=under||above?x-w*.5:x+gap+w<rect.width-8?x+gap:x-gap-w;
      const top=under?y+gap*.93:above?y-gap*1.5-h:y-h*.54;
      report.style.left=Math.max(8,Math.min(left,rect.width-w-8))+'px';
      report.style.top=Math.max(8,Math.min(top,rect.height-h-12))+'px';
    },70);
  };
  canvas.addEventListener('pointermove',inspect);
  for(const name of ['pointerdown','pointerleave','pointercancel','wheel','keydown','blur'])canvas.addEventListener(name,hide);
  window.addEventListener('resize',hide);
  window.addEventListener('blur',hide);
  document.addEventListener('visibilitychange',hide);
  return hide;
}
