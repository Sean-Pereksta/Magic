// Painted sprites use the exact coordinates selected by the terrain generator.
// Each atlas contains trees, detail foliage, a rock, a shrine, a hut and a statue.
import {LANDS} from './lands.mjs';
import {objects} from './object-rects.mjs';
const palettes=Object.fromEntries(LANDS.map(({id},index)=>[id,index?'grove'+String(index).padStart(2,'0'):'props']));
export const mapTexture=id=>palettes[id]||'props';
function sprite(id,cell,size,foot){
  const key=mapTexture(id);
  const [w,h,...frames]=objects[key];
  const [x,y,tw,th]=frames[cell];
  return `<svg x="${-size/2}" y="${foot-size}" width="${size}" height="${size}" viewBox="${x+1} ${y+1} ${tw-2} ${th-2}" overflow="hidden" preserveAspectRatio="xMidYMax meet"><image href="${new URL('./paint/'+key+'.webp',import.meta.url)}" width="${w}" height="${h}"/></svg>`;
}
export function mapPaint(id,p,uid){
  const symbols=Array.from({length:9},(_,i)=>{
    const size=[47,48,52,26,26,29,69,58,47][i];
    return `<g id="${uid}-tree${i}"><ellipse cx="0" cy="5" rx="${size*.44}" ry="${size*.16}" fill="url(#${uid}-shade)"/>${sprite(id,i,size,size*.18)}</g>`;
  }).join('');
  const paints=`<defs>
    <radialGradient id="${uid}-shade"><stop stop-color="#08291b" stop-opacity=".76"/><stop offset="1" stop-color="#102e16" stop-opacity="0"/></radialGradient>
    <radialGradient id="${uid}-field" cx=".35" cy=".42" r=".75"><stop stop-color="${p.patch}"/><stop offset=".65" stop-color="${p.ground}"/><stop offset="1" stop-color="${p.dark}"/></radialGradient>
    <linearGradient id="${uid}-river" x1="0" y1="0" x2=".1" y2=".85"><stop stop-color="${p.dark}"/><stop offset=".42" stop-color="${p.water}"/><stop offset="1" stop-color="${p.foam}"/></linearGradient>
    <pattern id="${uid}-speck" width="57" height="45" patternUnits="userSpaceOnUse">
      <path d="M9 4l2 3 2-5M31 29l4 2 2-5M8 35l2-3" stroke="#fff8bb" opacity=".44" fill="none" stroke-linecap="round" stroke-width="2"/>
      <path d="M21 21q3-2 5-1M46 7h3m-25 25h5M5 14h3" stroke="${p.dark}" stroke-width="2.2" opacity=".38" fill="none" stroke-linecap="round"/>
    </pattern>
    ${symbols}
  </defs>`;
  return {
    paints,
    field:`url(#${uid}-field)`,
    water:`url(#${uid}-river)`,
    specks:(x,y)=>`<rect x="-100" y="-230" width="800" height="830" fill="url(#${uid}-speck)" opacity=".39" style="transform:translate(${x%57}px,${y%45}px)"/>`,
    temple:`<use href="#${uid}-tree6"/>`,
    prop(kind,pick){
      const i=kind==='stone'?4:kind==='detail'?(pick<.5?3:5):kind==='special'?(pick<.13?7:pick<.32?8:pick<.68?3:5):Math.min(2,Math.floor(pick*3));
      return `#${uid}-tree${i}`;
    }
  };
}
