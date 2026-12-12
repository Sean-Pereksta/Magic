import { atlas } from '../assets/painted.js';
import { clamp } from '../common.js';

export const PALETTES = {
  // sky, horizon, deep shadow, midtone, sunlit edge, atmosphere, near artwork opacity
  countryside:['#3286ad','#ffe4ac','#3c6057','#8f9c61','#ffe49a','#ffa641',.52],
  sea:        ['#317ab3','#fff1c5','#174665','#488da7','#fff2ca','#8cdeed',.09],
  desert:     ['#698bb6','#ffe09d','#733f48','#c5714c','#ffcf82','#f39648',.49],
  jordan:     ['#398796','#d8ffcc','#124850','#459a70','#def6a5','#7bd6b7',.2],
  city:       ['#4686bc','#ffdda1','#6a4850','#c28463','#ffe6aa','#ec9247',.52],
  catacombs:  ['#090f24','#436078','#091527','#304559','#ffbe63','#36b4ce',.16],
  mountains:  ['#36729e','#ffe6d2','#354360','#778ba6','#f6f9ff','#b4deff',.56],
  cedar:      ['#17494d','#ffe6ab','#0b3437','#3d735a','#c2d978','#e5d768',.21],
  ruins:      ['#5a968a','#fff1b9','#344e4b','#7c9472','#f5e4af','#cce475',.44],
  garden:     ['#181236','#8c80b5','#171b3c','#455175','#eef7ff','#bc92ff',.12],
  storm:      ['#1d2545','#83a9c5','#1c2743','#445b77','#cdeaff','#7aadff',.56],
  gates:      ['#508cca','#fff4ca','#79679a','#d0a16d','#fff9e9','#ffce60',.19],
};

// Each plate holds three full-width gouache panoramas. The separate crops
// exclude the painted dividers, including the neighboring WebP sample rows.
// Focus is a point on the landmark in local crop coordinates. The map and
// play camera crop around the same feature regardless of viewport shape.
export const HORIZONS = {
  // Sheet, first row, exclusive last row, focal x and y.
  countryside:[1,   4, 476, .76, .35],
  sea:        [1, 488, 958, .72, .40],
  desert:     [1, 971,1444, .81, .34],
  jordan:     [2,   4, 476, .74, .40],
  city:       [2, 488, 958, .72, .29],
  catacombs:  [2, 971,1444, .76, .36],
  mountains:  [3,   4, 476, .70, .29],
  cedar:      [3, 488, 958, .70, .37],
  ruins:      [3, 971,1444, .73, .28],
  garden:     [4,   4, 476, .72, .30],
  storm:      [4, 488, 958, .75, .38],
  gates:      [4, 971,1444, .72, .275],
};

// Terrain beyond the playable layer passes faster than the horizon. Native
// source rectangles allow plants, masonry and cloud banks to keep their
// proportions at both map and high-dpi gameplay scales.
export const EDGES = {
  countryside:[  1, 84,382,230], sea:      [385, 95,382,218],
  desert:     [769, 72,382,242], jordan:   [1153,95,382,226],
  city:       [  1,389,382,265], catacombs:[385,394,382,260],
  mountains:  [769,402,382,247], cedar:    [1153,415,382,235],
  ruins:      [  1,753,382,230], garden:   [385,721,382,262],
  storm:      [769,730,382,253], gates:    [1153,724,382,259]
};

export function paintHorizon(c,id,w,h,x,y,zoom=1) {
  const [sheet,top,bottom,focusX,focusY]=HORIZONS[id];
  const image=atlas('landscapes-'+sheet);
  if(!image)return null;
  const sw=image.naturalWidth-8, sh=bottom-top;
  const scale=Math.max(w/sw,h/sh)*zoom;
  const width=scale*sw,height=scale*sh;
  const left=clamp(x-width*focusX,w-width,0);
  const upper=clamp(y-height*focusY,h-height,0);
  c.drawImage(image,4,top,sw,sh,left,upper,width,height);
  return {left,upper,width,height,x:left+width*focusX,y:upper+height*focusY};
}

export function bank(c,id,x,y,width,mirror=false) {
  const image=atlas('landscapes-edge');
  if(!image)return;
  const [sx,sy,sw,sh]=EDGES[id],height=width*sh/sw;
  c.save();
  c.translate(x,y);
  if(mirror)c.scale(-1,1);
  c.drawImage(image,sx,sy,sw,sh,-width/2,0,width,height);
  c.restore();
}
