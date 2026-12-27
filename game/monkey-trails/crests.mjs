import {ELEMENTS} from './data.mjs';

// Separate shape and colour cues keep branches identifiable at a glance.
// Put the particles in the margins so that the companion's face stays clear.
const paths={
  leaf:'M4 25 Q0 9 25 7 L30 3 Q32 32 8 27 L24 11 L4 29Z',
  fire:'M16 1 Q31 12 27 23 Q24 30 18 30 Q25 24 16 16 Q16 22 11 24 Q10 28 14 30 Q-1 26 6 10 Q6 15 11 15 Q18 8 16 1Z',
  storm:'M15 1 H29 L19 13 H28 L6 32 L13 19 H4 Z',
  water:'M16 1 Q19 7 26 16 A11.5 11.5 0 1 1 6 16 Q12 8 16 1 M8 19 Q6 26 16 27 Q11 24 8 19 Z',
  earth:'M2 16 L8 6 L17 2 L26 7 L30 17 L24 26 L14 30 L5 24 Z M6 16 L15 26 L26 16 L16 6 Z M10 16 L16 10 L22 16 L15 22 Z',
  ice:'M15 2 H17 V7 L21 4 L22 6 L17 10 V14 L21 12 L22 6 L24 6 L24 11 L29 8 L30 10 L25 13 L30 15 L29 17 L22 14 L19 16 L22 18 L29 15 L30 17 L25 19 L30 22 L29 24 L24 21 L24 26 H22 L21 20 L17 18 V22 L22 26 L21 28 L17 25 V30 H15 V25 L11 28 L10 26 L15 22 V18 L11 20 L10 26 H8 V21 L3 24 L2 22 L7 19 L2 17 L3 15 L10 18 L13 16 L10 14 L3 17 L2 15 L7 13 L2 10 L3 8 L8 11 V6 H10 L11 12 L15 14 V10 L10 6 L11 4 L15 7Z',
  light:'M16 0 L19 9 L27 5 L23 13 L32 16 L23 19 L27 27 L19 23 L16 32 L13 23 L5 27 L9 19 L0 16 L9 13 L5 5 L13 9Z M16 9 L10 16 L16 23 L22 16Z',
  shadow:'M22 2 A14.5 14.5 0 1 0 30 20 Q21 26 15 17 Q10 9 22 2 Z M24 6 L26 11 L31 13 L26 14 L24 19 L22 14 L17 13 L22 11 Z'
};
const glyph=t=>`<svg aria-hidden="true" viewBox="0 0 32 32"><path fill="currentColor" fill-rule="evenodd" d="${paths[t]}"/></svg>`;
export function crest(type,cls=''){
  if(!Object.hasOwn(paths,type))return '';
  return `<i aria-hidden="true" class="pt-crest ${cls}" data-element="${type}" style="--gem:${ELEMENTS[type].color}">${glyph(type)}</i>`;
}
const effects=Object.keys(paths);
export function halo(type){
  const index=effects.indexOf(type);
  if(index<0)return '';
  return `<i class="pt-halo" aria-hidden="true" style="--ring-x:${index%3*50}%;--ring-y:${Math.floor(index/3)*50}%"></i>`;
}
export function mantle(monkey,type,small=false){
  const dominant=type||monkey.mastery||monkey.types?.at(-1);
  if(!monkey.stage||!Object.hasOwn(paths,dominant))return '';
  const paired=monkey.types.find(t=>t!==dominant&&Object.hasOwn(paths,t));
  const icons=small?'':Array.from({length:6},(_,i)=>{
    const tone=(i%2&&paired)||dominant;
    return `<i style="--glint:${ELEMENTS[tone].color};--delay:-${(i*1.3).toFixed(1)}s">${glyph(tone)}</i>`;
  }).join('');
  return `${halo(dominant)}<div class="pt-mantle" data-element="${dominant}" aria-hidden="true">${icons}${crest(dominant,'pt-mark')}${paired&&!small?crest(paired,'pt-minor'):''}</div>`;
}
