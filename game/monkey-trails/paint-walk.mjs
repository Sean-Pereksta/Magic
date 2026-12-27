import {enamel,paintURL,collectIcon} from './paint.mjs';
import {journeyView,journeyBook,pathPoint} from './journeys.mjs';
import {passage} from './path-art.mjs';
import {LANDS} from './lands.mjs';
import {inventorySprite} from './item-art.mjs';
import {workshopYieldPreview} from './trail-ledger.mjs';
import {ELEMENTS} from './data.mjs';

const clamped=(n,low,high)=>Math.max(low,Math.min(high,n));
const fmt=v=>Number(v.toFixed(3));
export function headingSide(angle){
  return ['north','east','south','west'][Math.round((angle+360)/90)%4]||'north';
}

export function scenery([image,tile]){
  const grid=image==='walk'?1:2;
  return `--painting:url("${paintURL(image)}");--size:${grid*100}%;--corner:${tile%2*100}% ${Math.floor(tile/2)*100}%`;
}

export function atmosphere(p){
  const kind=['leaves','petals','glow','glow','snow','leaves','sparks','petals','glow','petals','glow','snow','sparks'][p.index];
  return `<div class="pt-weather pt-${kind}" aria-hidden="true">${Array.from({length:12},(_,i)=>`<i style="--l:${(i*37+5)%100}%;--d:${i%5+5}s;--t:-${(i*7.6)%11}s;--k:${3+i%4}px"></i>`).join('')}</div>`;
}

// Under the WebP, keep a lightweight drawn route on the same ground.
// A lost connection must never leave a traveler walking on a blank field.
const underlays=new WeakMap();
export function trailUnderlay(points){
  if(underlays.has(points))return underlays.get(points);
  const road=Array.from({length:97},(_,i)=>{
    const {x,y}=pathPoint(points,i/96);
    return fmt(x)+','+fmt(1.5*y);
  });
  const route=`M${points[0][0]},160 L`+road.join(' ');
  const art=`<svg class="pt-road-ink" aria-hidden="true" viewBox="0 0 100 150" preserveAspectRatio="none">
    <path d="M-5 32Q22 3 45 30T104 30V152H-5Z" fill="#073c34" opacity=".38"/>
    <path d="M-3 52Q10 36 35 43T75 37T105 52V151H-3Z" fill="#123c2f" opacity=".58"/>
    <path d="${route}" fill="none" stroke="#132f24" stroke-width="13" stroke-linecap="round" stroke-linejoin="round"/>
    <path d="${route}" fill="none" stroke="#dab06b" stroke-width="10" stroke-linecap="round" stroke-linejoin="round"/>
    <path d="${route}" fill="none" stroke="#fff0b4" stroke-width="1.2" stroke-dasharray="1.8 3.8" stroke-linecap="round"/>
  </svg>`;
  underlays.set(points,art);
  return art;
}

export function pathScene(state,p,progress,avatar){
  const {pose,mirrored,painting,stage,within}=p;
  const {lens,ground}=cameraFrame(pose,within);
  const destination=painting[2].at(-1);
  const uid=[p.id,p.round,stage,p.stop].join('-');
  const {east,north}=progress.position;
  return `<div class="pt-journey pt-light-${p.route.light}" data-journey="${uid}" data-within="${within}" data-plate="${p.index}" data-part="${p.stop}" data-mirrored="${mirrored}" aria-label="${p.where} · ${p.stageLeft} feet left on this stretch">
    <div class="terrain-map" data-land="${p.id}" data-map-east="${east}" data-map-north="${north}" data-map-scale="0" hidden></div>
    <div class="pt-lens" style="left:${lens.left};top:${lens.top};width:${lens.width};height:${lens.height}">
      ${trailUnderlay(painting[2])}
      <div class="pt-painting" style='${scenery(painting)};--flip:${mirrored?-1:1}'></div>
      <i class="pt-beacon" aria-hidden="true" style="left:${mirrored?100-destination[0]:destination[0]}%;top:${destination[1]}%"></i>
      <div class="pt-ground" style="left:${ground.left};top:${ground.top};width:${ground.width}">${avatar}</div>
    </div>
    ${atmosphere(p)}
    <div class="pt-post"><span>${['Approach',p.changed?'Homecoming':'Crossing','Destination'][stage]} · ${stage+1}/3</span><strong>${p.where}</strong></div>
  </div>`;
}

const geometry=node=>node&&['left','top','width','height'].reduce((o,k)=>({...o,[k]:node.style[k]}),{});
export function previousScene(root){
  const el=root?.querySelector('.pt-journey');
  if(!el)return null;
  const active=el.querySelector('.pt-ground')?.getAnimations?.().find(a=>a.playState==='running');
  const fraction=active?.effect?.getComputedTiming().progress;
  const end=Number(el.dataset.within),start=Number(el.dataset.startedAt);
  const within=Number.isFinite(fraction)&&Number.isFinite(start)?start+(end-start)*fraction:end;
  return {id:el.dataset.journey,within,lens:geometry(el.querySelector('.pt-lens')),ground:geometry(el.querySelector('.pt-ground'))};
}
export function cameraFrame(pose,within){
  const {x,y,width}=pose,scale=1+within*.37;
  const top=-clamped(y*scale*1.25-(84-43*within),0,125*scale-100);
  const left=-clamped(x*scale-50,0,100*(scale-1));
  return {lens:{left:fmt(left)+'%',top:fmt(top)+'%',width:fmt(scale*100)+'%',height:fmt(125*scale)+'%'},
          ground:{left:fmt(x)+'%',top:fmt(y)+'%',width:fmt(width)+'%'}};
}
// Stepping across a bend must follow the bends between the samples. Joining
// the endpoints by a straight line cuts across ravines and the outer rail.
export function passageFrames(points,from,to,mirrored=false){
  const count=Math.max(1,Math.ceil(Math.abs(to-from)*160));
  return Array.from({length:count+1},(_,i)=>{
    const t=from+(to-from)*i/count;
    return cameraFrame(pathPoint(points,t,mirrored),t);
  });
}
export function followScene(root,last){
  const el=root.querySelector('.pt-journey');
  if(!el?.animate||matchMedia('(prefers-reduced-motion: reduce)').matches||document.hidden||document.body.matches('.battery-saver,.reduce-motion'))return;
  if(!last||last.id!==el.dataset.journey){
    el.animate([{opacity:.65},{opacity:1}],{duration:360});return;
  }
  const to=Number(el.dataset.within);
  if(!Number.isFinite(last.within)||last.within===to)return;
  const points=passage(Number(el.dataset.plate),Number(el.dataset.part))?.[2];
  if(!points)return;
  const frames=passageFrames(points,last.within,to,el.dataset.mirrored==='true');
  el.dataset.startedAt=String(last.within);
  for(const key of ['lens','ground']){
    const node=el.querySelector('.pt-'+key);
    node?.animate(frames.map(f=>f[key]),{duration:clamped(frames.length*21,370,1200),easing:'cubic-bezier(.27,.48,.5,1)'});
  }
}

export function goalStrip(row){
  return `<button class="pt-goal" data-action="journey" data-id="${row.id}">
    ${collectIcon(row.index)}
    <span><small>${row.waiting?row.atGoal?'ARRIVED · '+row.waiting+' VISIT'+(row.waiting===1?'':'S')+' READY':row.left+' FT LEFT · '+row.waiting+' SAVED':'JOURNEY '+(row.round+1)+' · '+row.left+' FT LEFT'}</small>
    <strong>${row.atGoal?row.pending.goal:row.goal}</strong>
    <i class="pt-road-meter"><i style="width:${row.progress*100}%"></i></i></span>
    <b>${row.waiting?'Visit ›':Math.floor(row.progress*100)+'%'}</b>
  </button>`;
}

const countStamps=r=>r.tasks.filter((_,i)=>r.badges&(1<<i)).length;
export function stampBook(s){
  const book=journeyBook(s),stamps=book.reduce((a,r)=>a+countStamps(r),0);
  return `<section class="pt-book pt-passport"><span class="eyebrow">${book.length*2} DESTINATIONS</span>
    <h2>Trail stamps</h2>
    <p>${stamps} / ${book.length*6} collected · Three visits to each gate fill a page.</p>
    <div class="pt-makers"><button data-action="murals">Mural gallery</button><button data-action="trail-desk" data-id="events">Events</button></div>
    <div class="pt-stamps">${book.map(r=>`<button data-action="journey" data-id="${r.id}" class="${r.claimed?'is-owned':''} ${r.waiting?'ready':''}">
       ${collectIcon(r.index)}<span><strong>${r.region}</strong>
       ${r.gates.map((gate,k)=>`<small>${gate}<b aria-label="${[0,1,2].filter(i=>r.badges&(1<<(i+k*3))).length} stamps">${[0,1,2].map(i=>r.badges&(1<<(i+k*3))?'◆':'◇').join('')}</b></small>`).join('')}
       ${r.waiting?' <em>'+r.waiting+' ready · '+r.goal+'</em>':''}</span></button>`).join('')}</div></section>`;
}

export function visitSheet(s,id){
  const p=journeyView(s,id),element=LANDS[p.index].types[0],name=ELEMENTS[element]?.name||element;
  const fresh=p.pending&&!(p.badges&(1<<p.pending.task));
  const gate=p.pending?.gate??p.route.gate,goal=p.gates[gate];
  const prize=(fresh?3:2)+workshopYieldPreview(s);
  const stamps=k=>`<section class="pt-visit-log"><strong>${p.gates[k]}</strong>${[0,1,2].map(n=>{
    const i=3*k+n;
    return `<p class="pt-stamp-row"><b aria-label="${p.badges&(1<<i)?'Collected':'Available'}">${p.badges&(1<<i)?'◆':'◇'}</b> ${p.tasks[i]}${p.pending?.task===i?' · Ready':p.taskIndex===i&&!p.atGoal?' · En route':''}</p>`;
  }).join('')}</section>`;
  return `<article class="pt-book pt-visit">
    <div class="pt-window" style='${scenery(passage(p.index,6-gate))}'><span>${p.region}</span><h2>${goal}</h2></div>
    <div class="pt-visit-info">${collectIcon(p.index,'medals','pt-large')}<div><b>${p.pin}</b><small>${p.claimed} collected · ${p.stock} ${p.material} stored</small></div></div>
    ${p.pending?`<h3>${p.pending.name}</h3><p>${fresh?'New stamp · ':''}+${prize} ${p.material} · +1 sun seed</p>
      <strong>Choose one gift</strong>
      <div class="pt-prizes">${[['fruit','2 fruit'],['pearl','2 '+name+' essence'],['berry','1 berry']].map(([icon,reward],i)=>`<button data-action="journey-gift" data-id="${p.id}" data-round="${p.claimed}" data-choice="${i}" ${!['trail','camp'].includes(s.run.phase)?'disabled':''}>${icon==='berry'?inventorySprite('berry',38):enamel(icon)}${reward}</button>`).join('')}</div>
      <p>${p.waiting>1?p.waiting+' visits saved. ':''}You can choose later. A gift unlocks a local event.</p>`:`<p>Walk ${p.left} more feet in ${p.region} to reach ${goal}. GPS and phone steps both count. Any safe direction works.</p>`}
    <details class="pt-visit-all"><summary>Stamps · ${countStamps(p)} / 6</summary>${stamps(gate)}${stamps(1-gate)}</details>
    <div class="pt-makers"><button type="button" data-action="stamp-book">All stamps</button>
    <button type="button" data-action="quest-board" data-section="places" data-id="${p.id}">Places</button></div>
  </article>`;
}
