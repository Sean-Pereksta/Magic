import {ART,displayArtURL} from './asset-manifest.mjs';
import {generalTemperament,generalTraits,generalIdentity} from './general-roster.mjs';
export const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
export function generalPortrait(g){
  const url=ART.generals[g.characterId],src=url&&displayArtURL(url),initials=g.name.split(' ').map(x=>x[0]).join('');
  const slot=(generalIdentity(g)?.slot||0)-1;
  const painting=slot<0?'':`<i aria-hidden="true" style="background-position:${(slot%4)*100/3}% ${Math.floor(slot/4)*100/3}%"></i>`;
  return `<span class="general-portrait" role="img" aria-label="${esc(g.name)} portrait"><span aria-hidden="true">${esc(initials)}</span>${painting}${src?`<img data-iron-art src="${esc(src)}" alt="">`:''}</span>`;
}
export function generalSummary(g){return `${esc(generalTemperament(g))} · ${esc(generalTraits(g))}`;}
