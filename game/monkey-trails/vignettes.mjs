import {paintURL} from './paint.mjs';

const panels=[
  ['berry-grove','ancient-ruins','misty-canopy','fruit-bloom','monkey-migration','essence-winds','guardian-stirring','traveling-merchant','camp'],
  ['meal','study','supplies','journal-explorer','journal-companions','journal-guardian','journal-crafting','bloom-relay','storm-relay']
];
const aliases={
  'camp-meal':'meal','camp-study':'study','camp-pack':'supplies','camp-merchant':'traveling-merchant',
  'journal-friends':'journal-companions','technique-canopy-relay':'bloom-relay','technique-dewfall-chorus':'bloom-relay',
  'technique-storm-relay':'storm-relay'
};
export function panelFor(key){
  const name=Object.hasOwn(aliases,key)?aliases[key]:key;
  for(const [sheet,cells] of panels.entries()){
    const i=cells.indexOf(name);
    if(i!==-1)return {atlas:'hub0'+(sheet+1),column:i%3,row:Math.floor(i/3)};
  }
  return null;
}

// Keep the accessible vector title and the inline fallback, then lay a small
// part of the event atlas over it. A failed download leaves the old art visible.
export function illustrate(key,svg){
  const t=panelFor(key),end=svg.lastIndexOf('</svg>');
  if(!t||end<0)return svg;
  const x=-4-608*t.column,y=-30-400*t.row;
  const picture=`<svg width="600" height="340" viewBox="0 0 600 340" overflow="hidden" aria-hidden="true" class="pt-panel-paint"><image href="${paintURL(t.atlas)}" x="${x}" y="${y}" width="1824" height="1200" preserveAspectRatio="none"/></svg>`;
  return svg.slice(0,end)+picture+svg.slice(end);
}
export function vignette(type,content=''){
  const t=panelFor(type);
  if(!t)return content;
  return `<div class="pt-vignette" style="--cell:${t.column*50}% ${t.row*50}%;--sheet:url('${paintURL(t.atlas)}')">${content}</div>`;
}
