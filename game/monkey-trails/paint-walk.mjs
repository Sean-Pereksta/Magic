import {enamel,paintURL,collectIcon} from './paint.mjs';
import {journeyView,journeyBook} from './journeys.mjs';
import {LANDS} from './lands.mjs';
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

export function pathScene(state,p,progress,avatar){
  const {pose,mirrored,painting,stage,within}=p;
  const {x,y,width}=pose;
  const scale=1+within*.37;
  const top=-clamped(y*scale*1.25-(84-43*within),0,125*scale-100);
  const left=-clamped(x*scale-50,0,100*(scale-1));
  const destination=painting[2].at(-1);
  const uid=[p.id,p.round,stage].join('-');
  const {east,north}=progress.position;
  return `<div class="pt-journey pt-light-${p.route.light}" data-journey="${uid}" aria-label="${p.where} · ${p.stageLeft} feet left on this stretch">
    <div class="terrain-map" data-land="${p.id}" data-map-east="${east}" data-map-north="${north}" data-map-scale="0" hidden></div>
    <div class="pt-lens" style="left:${fmt(left)}%;top:${fmt(top)}%;width:${fmt(scale*100)}%;height:${fmt(125*scale)}%">
      <div class="pt-painting" style='${scenery(painting)};--flip:${mirrored?-1:1}'></div>
      <i class="pt-beacon" aria-hidden="true" style="left:${mirrored?100-destination[0]:destination[0]}%;top:${destination[1]}%"></i>
      <div class="pt-ground" style="left:${fmt(x)}%;top:${fmt(y)}%;width:${fmt(width)}%">${avatar}</div>
    </div>
    ${atmosphere(p)}
    <div class="pt-post"><span>${['Approach','Crossing','Destination'][stage]} · ${stage+1}/3</span><strong>${p.where}</strong></div>
  </div>`;
}

const geometry=node=>node&&['left','top','width','height'].reduce((o,k)=>({...o,[k]:node.style[k]}),{});
export function previousScene(root){
  const el=root?.querySelector('.pt-journey');
  return el&&{id:el.dataset.journey,lens:geometry(el.querySelector('.pt-lens')),ground:geometry(el.querySelector('.pt-ground'))};
}
export function followScene(root,last){
  const el=root.querySelector('.pt-journey');
  if(!el?.animate||matchMedia('(prefers-reduced-motion: reduce)').matches||document.hidden)return;
  if(!last||last.id!==el.dataset.journey){
    el.animate([{opacity:.65},{opacity:1}],{duration:360});return;
  }
  for(const [key,from] of Object.entries({lens:last.lens,ground:last.ground})){
    const node=el.querySelector('.pt-'+key);
    if(node&&from&&node.style.top!==from.top)node.animate([from,geometry(node)],{duration:405,easing:'cubic-bezier(.3,.6,.5,1)'});
  }
}

export function goalStrip(row){
  return `<button class="pt-goal" data-action="journey" data-id="${row.id}">
    ${collectIcon(row.index)}
    <span><small>${row.waiting?'ARRIVED · '+row.waiting+' VISIT'+(row.waiting===1?'':'S')+' READY':'JOURNEY '+(row.round+1)+' · '+row.left+' FT LEFT'}</small>
    <strong>${row.waiting?row.pending.name:row.goal}</strong>
    <i class="pt-road-meter"><i style="width:${row.progress*100}%"></i></i></span>
    <b>${row.waiting?'Visit ›':Math.floor(row.progress*100)+'%'}</b>
  </button>`;
}

export function stampBook(s){
  const book=journeyBook(s),stamps=book.reduce((a,r)=>a+r.tasks.filter((_,i)=>r.badges&(1<<i)).length,0);
  return `<h2>Trail stamps</h2><p class="fine">${stamps} of ${book.length*3} stories recorded. Revisit a destination for more materials.</p><div class="pt-stamps">${book.map(r=>`<button data-action="journey" data-id="${r.id}" class="${r.claimed?'is-owned':''}">${collectIcon(r.index)}<span><strong>${r.goal}</strong><small>${r.waiting?r.waiting+' ready':r.region}</small></span><b aria-label="${r.tasks.filter((_,i)=>r.badges&(1<<i)).length} stamps">${[0,1,2].map(i=>r.badges&(1<<i)?'◆':'◇').join('')}</b></button>`).join('')}</div>`;
}

export function visitSheet(s,id){
  const p=journeyView(s,id),element=LANDS[p.index].types[0],name=ELEMENTS[element]?.name||element;
  const fresh=p.pending&&!(p.badges&(1<<p.pending.task));
  return `<article class="pt-visit">
    <div class="pt-window" style='${scenery(p.painting)}'><span>${p.region}</span><h2>${p.goal}</h2></div>
    <div class="pt-visit-info">${collectIcon(p.index,'medals','pt-large')}<div><b>${p.pin}</b><small>${p.claimed} visits · ${p.stock} ${p.material} stored</small></div></div>
    ${p.tasks.map((task,i)=>`<p class="pt-stamp-row"><strong>${p.badges&(1<<i)?'◆':'◇'}</strong> ${task}${p.pending?.task===i?' · Ready':p.taskIndex===i?' · En route':''}</p>`).join('')}
    ${p.pending?`<h3>${p.pending.name}</h3><p>${fresh?'Earn a new stamp and 3':'Collect 2'} ${p.material}. Choose a gift for your crew.</p><div class="pt-prizes">${[['fruit','2 fruit'],['pearl','2 '+name+' essence'],['tonic','1 berry']].map(([icon,reward],i)=>`<button data-action="journey-gift" data-id="${p.id}" data-round="${p.claimed}" data-choice="${i}" ${!['trail','camp'].includes(s.run.phase)?'disabled':''}>${enamel(icon)}${reward}</button>`).join('')}</div><p class="fine">You can leave and decide later. Completed visits stay in your stamp book.</p>`:`<p>Walk ${p.left} more feet in ${p.region} to reach ${p.goal}. GPS and phone steps both count. Any safe direction works.</p>`}
    <button type="button" class="wide" data-action="stamp-book">All trail stamps</button>
  </article>`;
}
