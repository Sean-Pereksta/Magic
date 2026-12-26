import { CAMPAIGN_HOUSES } from './data.mjs';

// The saved sigil is a legacy text abbreviation. Resolve by House first, so
// loading an older campaign cannot turn a lion into a flag or an oak into ♧.
export const DEVICES=Object.freeze({
  ashen:     ['Crown',33,42,352,266,'#dd9208'],
  wintermere:['Snowflake',417,36,287,297,'#155da5'],
  thornwall: ['Thorn tower',763,29,274,310,'#2d7038'],
  sunspire:  ['Sun',1101,29,319,307,'#c54c13'],
  vesper:    ['Crescent',53,388,265,281,'#7740a0'],
  redharbor: ['Lion rampant',406,361,283,334,'#b31519'],
  stormholt: ['Winged thunderbolt',735,382,338,309,'#07777a'],
  goldmere:  ['Lozenge',1122,377,278,293,'#976311'],
  ravenfell: ['Raven',12,732,372,296,'#3c325b'],
  oakwarden: ['Oak',391,713,334,330,'#586928'],
  dawnreach: ['Morning star',747,711,310,323,'#bd4149'],
  saltwynd:  ['Three waves',1092,725,335,305,'#214b6a']
});

const byColor=new Map(CAMPAIGN_HOUSES.map(h=>[h.color,h.id]));
const byMark=new Map(CAMPAIGN_HOUSES.map(h=>[h.sigil,h.id]));
export function deviceId(h){
  return Object.hasOwn(DEVICES,h?.id)?h.id:byColor.get(h?.color)||byMark.get(h?.sigil);
}
export function livery(h){
  const id=deviceId(h);
  return DEVICES[id]?.[5]||(/^#[0-9a-f]{6}$/i.test(h?.color)?h.color:'#285d79');
}
export const rgb=color=>[1,3,5].map(i=>parseInt(color.slice(i,i+2),16));
export function deviceIcon(h,cls='house-charge'){
  const d=DEVICES[deviceId(h)];
  if(!d)return '';
  const [mark,x,y,w,height]=d;
  return `<svg class="${cls}" role="img" aria-label="${mark}" viewBox="${x} ${y} ${w} ${height}" width="34" height="34"><image width="1448" height="1086" href="./assets/paint/charges.webp"/></svg>`;
}

const caches=new WeakMap();
// Tint only deliberately keyed ultramarine fabric. The isolated 1x atlas
// crop is read once per livery, never the map or a cross-origin image.
export function dyed(source,bounds,color,key,draw){
  let cache=caches.get(source);
  if(!cache)caches.set(source,cache=new Map());
  const id=key+'/'+color;
  if(cache.has(id))return cache.get(id);
  const [x,y,w,h]=bounds,im=document.createElement('canvas');
  im.width=w;im.height=h;
  const c=im.getContext('2d',{willReadFrequently:true});
  c.drawImage(source,x,y,w,h,0,0,w,h);
  const pic=c.getImageData(0,0,w,h),data=pic.data,target=rgb(color);
  for(let j=0;j<data.length;j+=4){
    const r=data[j],g=data[j+1],b=data[j+2];
    if(data[j+3]<2||b<28||b-r<14||b-g<9)continue;
    const blend=Math.min(1,(b-r-14)/23,(b-g-9)/19);
    const luminance=Math.min(1.52,(b+g*.45)/183);
    const glow=Math.max(0,g-100)*.53;
    for(let k=0;k<3;k++)data[j+k]+=blend*(target[k]*luminance+glow-data[j+k]);
  }
  c.putImageData(pic,0,0);
  draw?.(c);
  // Bounded independently per source atlas.
  if(cache.size>=18)cache.delete(cache.keys().next().value);
  const unit=key.startsWith('rank/');
  if(unit&&im.width!==448){
    const cell=document.createElement('canvas');
    cell.width=448;cell.height=Math.round(h*448/w);
    const painter=cell.getContext('2d');painter.imageSmoothingQuality='high';
    painter.drawImage(im,0,0,cell.width,cell.height);
    cache.set(id,cell);return cell;
  }
  cache.set(id,im);return im;
}
export function charge(c,art,h,x,y,size){
  const id=deviceId(h),d=DEVICES[id];
  if(!d||!art?.charges)return false;
  let [,u,v,w,k]=d,im=art.charges;
  if(id==='ashen'&&art.banners){
    // Pale embroidery stands out on ochre better than a yellow crown.
    im=art.banners;u=683;v=132;w=505;k=321;
  }
  const width=size*Math.min(1.24,w/k),height=width*k/w;
  c.drawImage(im,u,v,w,k,x-width/2,y-height/2,width,height);
  return true;
}

// The left edge is measured from the centre of the lance. Size describes
// the illustrated width, independent of the length of the pole below it.
const mipmaps=new WeakMap();
function smaller(image,width){
  if(width>=image.width*.5)return image;
  let next=mipmaps.get(image);
  if(!next){
    next=document.createElement('canvas');
    next.width=Math.ceil(image.width*.5);next.height=Math.ceil(image.height*.5);
    const c=next.getContext('2d');c.imageSmoothingQuality='high';
    c.drawImage(image,0,0,next.width,next.height);mipmaps.set(image,next);
  }
  return smaller(next,Math.max(width,18));
}
export function battleFlag(c,art,h,x,top,size,foot){
  if(!art?.banners||!art.charges||!deviceId(h))return false;
  const image=dyed(art.banners,[52,24,558,571],livery(h),deviceId(h),b=>{
    b.save();b.translate(189,208);b.rotate(.053);
    const crown=deviceId(h)==='ashen';
    if(crown)b.filter='brightness(1.6) saturate(.36)';
    charge(b,art,h,0,0,crown?148:139);b.restore();
  });
  const left=x-.041*size,base=top+size*1.023;
  if(foot>base-.1*size){
    c.save();c.beginPath();c.moveTo(x,base-.1*size);c.lineTo(x,foot);
    c.lineWidth=size*.045;c.strokeStyle='#321c0b';c.stroke();
    c.lineWidth=size*.012;c.strokeStyle='#f1b14c';c.stroke();c.restore();
  }
  c.save();c.imageSmoothingQuality='high';c.drawImage(smaller(image,Math.abs(size*c.getTransform().a)),left,top,size,size*571/558);c.restore();
  return true;
}
