// The registry owns save identity. Texture indices are independent of team order.
import {ELEMENTS, SPECIES} from './data.mjs';
import {sheets} from './paint-atlas.mjs';

const loaded = new Map();
const NS = 'http://www.w3.org/2000/svg';
export const paintURL = name => new URL(`./paint/${name}.webp`, import.meta.url).href;
export const emblems = ['map','album','forge','legacy','fruit','ember','leaf','pearl',
  'wraps','tide','tonic','scarf','shield','punch','boot','sun'];
export function enamel(key,cls=''){
  const i = Math.max(0,emblems.indexOf(key));
  return `<i class="pt-icon ${cls}" aria-hidden="true" style="--ix:${i%4*100/3}%;--iy:${Math.floor(i/4)*100/3}%"></i>`;
}

export function collectIcon(index,kind='medals',cls=''){
  const i=Math.max(0,Math.min(15,Math.floor(index)));
  return `<i class="pt-icon pt-${kind} ${cls}" aria-hidden="true" style="--ix:${i%4*100/3}%;--iy:${Math.floor(i/4)*100/3}%"></i>`;
}

export function texture(species, action='ready'){
  const n = SPECIES[species]?.number - 1;
  if (!Number.isInteger(n) || n < 0) return null;
  const key = action + String(1 + Math.floor(n/9)).padStart(2,'0');
  const table=sheets[key], box=table?.[2+n%9];
  if (!box) return null;
  return {key,width:table[0],height:table[1],box};
}

function picture(t, kind){
  const [x,y,w,h]=t.box;
  const scale=Math.min(232/w,222/h);
  return `<svg class="pt-cel pt-${kind}" x="${120-w*scale/2}" y="${226-h*scale}" width="${w*scale}" height="${h*scale}" viewBox="${x} ${y} ${w} ${h}" overflow="hidden" preserveAspectRatio="xMidYMax meet"><image href="${paintURL(t.key)}" width="${t.width}" height="${t.height}"/></svg>`;
}

function warm(name){
  if(!loaded.has(name)){
    const img = new Image();
    const ready = new Promise(resolve=>{
      img.onload=()=>resolve(true);
      img.onerror=()=>{loaded.delete(name);resolve(false)};
    });
    loaded.set(name,ready);
    img.src=paintURL(name);
  }
  return loaded.get(name);
}

function attach(svg){
  if (svg.dataset.paintRequested) return;
  const {species,state='idle',stage='0'}=svg.dataset;
  const root=svg.querySelector('.rig');
  let resting=texture(species,['ready','awaken','elder','ascend'][stage])||texture(species);
  if(!root||!resting)return;
  svg.dataset.paintRequested='true';
  const poses = [['ready',resting]];
  const add = (name,key=name)=>{
    const t=texture(species,key);
    if(t)poses.push([name,t]);
  };
  const facing=svg.closest('.land-traveler')?.dataset.facing || '';
  if(svg.closest('.pt-battler')){
    add('strike');add('cast');add('react');
  } else if(facing||state==='walk'){
    add('stride');add('travel');add('away');
  } else if(['attack','cast','signature'].includes(state)){
    add('strike');add('cast');
  } else if(['hit','knockout'].includes(state))add('react');
  const types=JSON.parse(svg.dataset.types||'[]');
  const tint=ELEMENTS[svg.dataset.mastery||types[0]]?.color || '#ffc857';
  const second=ELEMENTS[types[1]]?.color||tint;
  const body=document.createElementNS(NS,'g');
  body.setAttribute('class','pt-cels');
  body.style.setProperty('--pt-tint',tint);
  body.style.setProperty('--pt-second',second);
  body.setAttribute('aria-hidden','true');
  let ready=poses.map(([k,t])=>warm(t.key));
  Promise.all(ready).then(ok=>{
    if(!ok[0]||!svg.isConnected)return;
    const active=poses.filter((_,i)=>ok[i]);
    body.innerHTML=active.map(([name,t])=>picture(t,name)).join('');
    root.append(body);
    svg.dataset.painted=resting.key;
    svg.dataset.facing=facing;
    svg.dataset.poses=active.map(a=>a[0]).join(' ');
    if(stage!=='0')svg.style.setProperty('--pt-aura',tint);
  });
}

// A failed fetch leaves the original inline rig and its animations intact.
export function paintPortraits(root){
  if(!root?.querySelectorAll||typeof Image==='undefined'||globalThis.MONKEY_TRAILS_ASSET_BASE)return;
  for(const svg of root.querySelectorAll('svg.monkey-art[data-species]'))attach(svg);
}
