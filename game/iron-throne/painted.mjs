import { battleFlag } from './armorial.mjs';
// All boxes are in source pixels. Contact is the bottom centre unless a
// separate waterline is specified. The alpha channel is the occlusion mask.
export const FRAMES = Object.freeze({
  wheatField:['pastures',14,85,385,284],
  wheatRail:['pastures',434,85,374,282],
  harvest:['pastures',846,89,392,280],
  farmhouse:['pastures',13,444,390,356],
  vines:['pastures',430,488,380,302],
  olives:['pastures',824,446,411,355],
  shepherd:['pastures',34,909,335,277],
  hay:['pastures',427,916,363,248],
  oxen:['pastures',828,909,407,239],
  knights:['ranks',13,35,486,463],
  spears:['ranks',538,25,454,472],
  bows:['ranks',1050,40,471,458],
  swords:['ranks',14,521,458,478],
  riders:['ranks',514,567,497,431],
  base:['ranks',1051,870,462,129],
  lumber:['hamlets',10,5,501,317],
  quarry:['hamlets',523,5,514,316],
  mine:['hamlets',1051,3,477,322],
  town:['hamlets',10,330,495,332],
  fort:['hamlets',515,328,508,333],
  ranch:['hamlets',1028,367,500,300],
  millhouse:['hamlets',29,673,459,345],
  vanes:['hamlets',607,676,318,314],
  sheep:['hamlets',1061,758,410,206],
  terrace:['highcourt',0,0,637,531],
  escarpment:['limestone',14,47,396,350,.925],
  spur:['limestone',436,54,389,340,.95],
  roots:['limestone',842,110,411,282,.938],
  boulder:['limestone',47,552,296,169,.91],
  shale:['limestone',446,533,344,213,.91],
  gravel:['limestone',855,540,394,198,.91],
  scrub:['limestone',25,923,365,251],
  poplars:['limestone',447,833,354,370],
  tussock:['limestone',856,908,380,269],
  warCanoe:['arsenal',12,209,473,276,.842],
  transport:['arsenal',522,5,474,466,.98],
  warship:['arsenal',1027,3,494,473,.98],
  ram:['arsenal',9,556,523,448],
  catapult:['arsenal',538,589,455,412],
  trebuchet:['arsenal',1015,508,509,498],
  viaduct:['eastbridge',0,158,2172,410,.448],
  haven:['haven',9,10,1212,1207,0],
  northwharf:['northwharf',0,0,1774,887,0],
  sunwharf:['sunwharf',0,0,1536,1024,0],
  dawnwharf:['dawnwharf',0,0,1448,1086,0],
  frontPier:['quays',7,146,611,288,0],
  bayPier:['quays',644,93,605,392,0],
  sideport:['sideport',7,56,1186,1118,0],
  anchorage:['anchorage',10,7,1292,1178,0],
  rearPier:['quays',596,671,657,493,0],
  inletPier:['quayside',15,16,607,583,0],
  netPier:['quayside',647,88,600,511,0],
  cottages:['quayside',17,735,558,435],
  merchants:['quayside',613,698,622,496],
  fisher1:['shipwrights',30,78,443,381],
  fisher2:['shipwrights',486,91,481,353],
  fisher3:['shipwrights',987,64,531,393],
  dockyard1:['yards',22,96,550,564],
  dockyard2:['yards',583,83,701,553],
  dockyard3:['yards',1292,79,870,576],
  yard1:['shipwrights',6,578,393,402],
  yard2:['shipwrights',413,585,495,362],
  yard3:['shipwrights',922,581,609,363],
  arcade: ['westmere',9,7,2159,714,.654],
  keep: ['landmarks',22,19,715,526],
  port: ['landmarks',757,126,765,371,.73],
  bridge: ['landmarks',19,656,766,261,.94],
  cog: ['landmarks',895,561,516,406,.98],
  pine: ['country',46,18,350,375],
  oak: ['country',429,48,392,345],
  cypress: ['country',911,25,282,368],
  peak: ['country',13,450,395,333],
  ridge: ['country',425,491,403,249],
  hill: ['country',849,539,390,190],
  wheat: ['country',13,864,396,343],
  mill: ['country',430,817,383,387],
  farm: ['country',842,818,398,377],
  cliff: ['shoreline',14,78,420,246,.94],
  stones: ['shoreline',465,95,297,216,.91],
  ledge: ['shoreline',806,119,417,178,.95],
  reeds: ['shoreline',25,471,326,279,.92],
  watchtower: ['shoreline',393,369,389,417],
  pier: ['shoreline',823,454,393,313,.81],
  outpost: ['shoreline',12,877,422,287],
  slip: ['shoreline',445,852,338,307],
  quay: ['shoreline',805,912,433,234,.88]
});

export function shadow(c,x,y,w,h,ink='#251d0e86') {
  c.save();c.translate(x,y);c.scale(w,h);
  const shade=c.createRadialGradient(0,0,.08,0,0,1);
  shade.addColorStop(0,ink);shade.addColorStop(1,'#251d0e00');
  c.fillStyle=shade;c.fillRect(-1,-1,2,2);c.restore();
}

// Smaller painted sprites would otherwise resample an entire atlas for
// each tree. Keep an antialiased pyramid of just the individual crop, shared
// by all instances. Large close-ups still sample the original art directly.
const reduced=new WeakMap();
function cropFor(source,id,sx,sy,w,h,target){
  if(target>=w*.63)return null;
  let cuts=reduced.get(source);
  if(!cuts)reduced.set(source,cuts=new Map());
  const size=Math.min(w,Math.max(24,2**Math.ceil(Math.log2(Math.max(1,target)))));
  const key=id+'/'+size;
  if(cuts.has(key))return cuts.get(key);
  const cell=document.createElement('canvas');
  cell.width=size;cell.height=Math.max(1,Math.round(h*size/w));
  const brush=cell.getContext('2d');brush.imageSmoothingQuality='high';
  brush.drawImage(source,sx,sy,w,h,0,0,size,cell.height);
  if(cuts.size>=54)cuts.delete(cuts.keys().next().value);
  cuts.set(key,cell);
  return cell;
}

export function paintFrame(c,sheets,id,x,y,width,pitch=1) {
  const [sheet,sx,sy,w,h,contact=1]=FRAMES[id],image=sheets?.[sheet];
  if(!image)return false;
  const height=width*h/(w*pitch);
  const m=c.getTransform?.();
  const scaled=m&&image.naturalWidth&&cropFor(image,id,sx,sy,w,h,Math.abs(width)*Math.hypot(m.a,m.b));
  if(scaled)c.drawImage(scaled,x-width/2,y-height*contact,width,height);
  else c.drawImage(image,sx,sy,w,h,x-width/2,y-height*contact,width,height);
  return true;
}

export const standards={};
const images=new Map();
export function sheetImage(name) {
  if(!images.has(name)){
    const img=new Image();
    img.src=new URL('./assets/paint/'+name+'.webp',import.meta.url).href;
    images.set(name,img);
  }
  return images.get(name);
}
export function loadPaint(update) {
  const sheets={};
  // Only request regional keeps that the player can actually see.
  for(const name of ['foundations','alpine','groves','oasis','maritime','haven','sideport','anchorage','northwharf','sunwharf','dawnwharf','quays','quayside','shipwrights','yards','cartways','causeways','ford','mist']){
    let requested=false;
    Object.defineProperty(sheets,name,{get(){
      const image=sheetImage(name);
      if(image.complete)return image.naturalWidth?image:null;
      if(!requested){image.addEventListener('load',update,{once:true});requested=true;}
      return null;
    }});
  }
  for (const name of ['landmarks','surfaces','country','shoreline','westmere','tide','highcourt','arsenal','limestone','eastbridge','ranks','charges','banners','hamlets','guilds','districts','basin','pastures','objectives']) {
    const image=sheetImage(name);
    const ready=()=>{
      if(!image.naturalWidth)return;
      sheets[name]=image;
      if(name==='charges'||name==='banners')standards[name]=image;
      update();
    };
    if(image.complete)queueMicrotask(ready);
    else image.addEventListener('load',ready,{once:true});
  }
  return sheets;
}

// Tiny standards carry the *current* owner's colours, independently of masonry.
export function pennant(c,x,y,size,house,phase=0) {
  if(!house?.color||battleFlag(c,standards,house,x,y-size*1.08,size,y))return;
  c.save();c.translate(x,y);c.scale(size/100,size/100);
  c.lineCap='round';c.lineJoin='round';
  c.beginPath();c.moveTo(0,0);c.lineTo(0,-106);
  c.lineWidth=7;c.strokeStyle='#3c2611';c.stroke();
  c.lineWidth=2;c.strokeStyle='#ffda7d';c.stroke();
  c.beginPath();c.arc(0,-108,4.8,0,2*Math.PI);c.fillStyle='#ffca54';c.fill();
  c.lineWidth=2.5;c.strokeStyle='#563110';c.stroke();
  c.translate(1,-98);
  const cloth=c.createLinearGradient(0,0,90,0);
  const base=house.id==='ashen'?'#e79706':house.id==='redharbor'?'#b9211c':house.color;
  const metal=house.id==='ashen'?'#ffc62f':base;
  for(const [stop,color] of [[0,'#472309'],[.11,base],[.34,metal],[.62,base],[.76,'#78441f'],[.94,metal]])cloth.addColorStop(stop,color);
  c.beginPath();c.moveTo(0,0);c.bezierCurveTo(30,-12,47,18+phase,93,9+phase);
  c.lineTo(75,26+phase);c.lineTo(91,42+phase);
  c.bezierCurveTo(58,54+phase,34,23,0,39);c.closePath();
  c.fillStyle=cloth;c.fill();c.lineWidth=5;c.strokeStyle='#4a2809';c.stroke();
  c.lineWidth=1.3;c.strokeStyle='#ffdf7e';c.stroke();
  c.fillStyle='#fff4c9';c.strokeStyle='#673907';c.lineWidth=2;
  c.font='bold 31px Georgia,serif';c.textAlign='center';c.textBaseline='middle';
  c.strokeText(house.sigil||'♛',30,20,30);c.fillText(house.sigil||'♛',30,20,30);
  c.restore();
}

// Never substitute a giant placeholder castle for a signal post. Its foot
// stays within the dry hex even when the island has water on every side.
export function drawWatchtower(c,sheets,spot,level,house,pitch) {
  const w=Math.min(spot.size||26,16+level*2.8),x=spot.x,y=spot.y+4/pitch;
  c.save();c.translate(x,y);c.scale(1,1/pitch);
  shadow(c,w*.13,-w*.055,w*.64,w*.17);
  if(!paintFrame(c,sheets,'watchtower',0,0,w)){
    // Local silhouette for a missing or still decoding sheet.
    c.scale(w/20,w/20);
    c.fillStyle='#e6ce9f';c.strokeStyle='#4e3d29';c.lineWidth=.55;
    c.beginPath();c.moveTo(-5,0);c.lineTo(-4,-17);c.lineTo(4,-17);c.lineTo(5,0);c.closePath();c.fill();c.stroke();
    c.fillStyle='#9f7750';c.fillRect(1,-17,3,16);
    c.fillStyle='#462f22';c.fillRect(-2,-5,3,5);c.fillRect(-1,-13,1.2,3);
    c.beginPath();c.moveTo(-6,-16);c.lineTo(0,-21);c.lineTo(6,-16);c.closePath();c.fillStyle='#ae4f24';c.fill();c.stroke();
    c.scale(20/w,20/w);
  }
  if(level>1)pennant(c,.09*w,-1.02*w,w*.32,house);
  c.restore();
}
