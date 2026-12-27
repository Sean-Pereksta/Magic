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

export const formTextures=['ready','awaken','elder','ascend'];
export function formTexture(species,stage=0,action='ready'){
  const form=formTextures[stage]||'ready';
  const variant=action==='ready'?form:form==='ready'?action:form+'-'+action;
  return texture(species,variant)||texture(species,action);
}

function picture(t, kind){
  const [x,y,w,h]=t.box;
  const scale=Math.min(232/w,222/h);
  return `<svg class="pt-cel pt-${kind}" x="${120-w*scale/2}" y="${226-h*scale}" width="${w*scale}" height="${h*scale}" viewBox="${x} ${y} ${w} ${h}" overflow="hidden" preserveAspectRatio="xMidYMax meet"><image href="${paintURL(t.key)}" width="${t.width}" height="${t.height}"/></svg>`;
}

function warm(name,priority='auto'){
  if(!loaded.has(name)){
    const img = new Image();
    img.fetchPriority=priority;
    const ready = new Promise(resolve=>{
      img.onload=()=>resolve(true);
      img.onerror=()=>{loaded.delete(name);resolve(false)};
    });
    loaded.set(name,ready);
    img.src=paintURL(name);
  }
  return loaded.get(name);
}

// A change of sensor can take several seconds. Use that time for the
// selected scene, but never delay a tracker or a button on an image.
const sceneryRetry=new Map();
export function warmScenery(name){
  const network=globalThis.navigator?.connection;
  if(!name||typeof Image==='undefined'||globalThis.navigator?.onLine===false||network?.saveData||['slow-2g','2g'].includes(network?.effectiveType))return;
  // Several motion fixes can render the same leg in one second. Only back
  // off speculative loads here. Visible art still requests its URL directly.
  if(loaded.has(name)||(sceneryRetry.get(name)??0)>Date.now())return;
  sceneryRetry.delete(name);
  void warm(name,'low').then(ok=>{if(!ok)sceneryRetry.set(name,Date.now()+30000)});
}

function attach(svg){
  if (svg.dataset.paintRequested) return;
  const {species,state='idle',stage='0'}=svg.dataset;
  const root=svg.querySelector('.rig');
  const resting=formTexture(species,stage);
  if(!root||!resting)return;
  svg.dataset.paintRequested='true';
  const poses = [['ready',resting]];
  const add = (name,key=name)=>{
    const t=formTexture(species,stage,key);
    if(t)poses.push([name,t]);
  };
  const facing=svg.closest('.land-traveler')?.dataset.facing || '';
  const passenger=svg.closest('.pt-passenger');
  if(passenger){
    if(facing==='north')add('away');
    else if(facing==='south')add('front');
    else add('ride');
    if(svg.closest('.pt-battler,.pt-pair-stage[data-mode="battle"]')){add('strike');add('cast');add('react');}
  }else if(svg.closest('.pt-pair-stage')){
    const mode=svg.closest('.pt-pair-stage').dataset.mode;
    if(mode==='walk')add('stride');
    if(mode==='battle'){add('strike');add('cast');}
  }else if(svg.closest('.pt-model')){
    for(const name of ['strike','cast','react','stride','travel','away','front','approach'])add(name);
  }else if(svg.closest('.pt-battler')){
    add('strike');add('cast');add('react');
  } else if(facing||state==='walk'){
    if(facing==='north'){add('away');add('travel');}
    else if(facing==='south'){add('front');add('approach');}
    else add('stride');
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
  // Show the standing pose as soon as its own sheet arrives. On a slow
  // trail connection no other pose or neighboring sprite blocks this one.
  const frames=poses.slice(1).map(([name,t])=>({name,t,ok:warm(t.key)}));
  warm(resting.key).then(valid=>{
    if(!valid||!svg.isConnected)return;
    const active=['ready'];
    body.innerHTML=picture(resting,'ready');
    root.append(body);
    svg.dataset.painted=resting.key;
    svg.dataset.facing=facing;
    svg.dataset.poses='ready';
    if(stage!=='0')svg.style.setProperty('--pt-aura',tint);
    for(const {name,t,ok} of frames)ok.then(loaded=>{
      if(!loaded||!body.isConnected)return;
      body.insertAdjacentHTML('beforeend',picture(t,name));
      active.push(name);
      svg.dataset.poses=active.join(' ');
    });
  });
}

// A failed fetch leaves the original inline rig and its animations intact.
export function paintPortraits(root){
  if(!root?.querySelectorAll||typeof Image==='undefined'||globalThis.MONKEY_TRAILS_ASSET_BASE)return;
  for(const svg of root.querySelectorAll('svg.monkey-art[data-species]'))attach(svg);
}
