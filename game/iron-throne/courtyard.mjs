import { buildingLevel } from './economy.mjs';
import { paintFrame,pennant,shadow } from './painted.mjs';
import { districts,drawDistricts,extension,project } from './districts.mjs';
import { charge,deviceId,livery } from './armorial.mjs';

// Each base was painted with an empty, three-row court. The art is
// registered on the gate so the approach road never shifts with a project.
export const courtSheets={
  lowland:'foundations',highland:'alpine',woodland:'groves',harbor:'maritime',sandstone:'oasis'
};
const frames=[
  // source, dimensions, gate, top of mast foot, centre parapet
  [3,69,612,503,309,456,112,379],
  [617,44,636,519,925,962,87,371],
  [3,576,614,660,309,372,610,1033],
  [617,568,636,668,935,935,626,1037]
];
export function courtFrame(style,level){
  const sheet=courtSheets[style]||courtSheets.lowland;
  if(level===3&&style==='lowland')
    return {sheet:'highcourt',x:0,y:0,w:637,h:531,gate:318.5,flagX:358,flagY:10,terrace:true};
  let [x,y,w,h,gate,flagX,flagY,lip]=frames[level-1]||frames[0];
  if(style==='sandstone'){
    if(level<=2){h+=level===2?11:4;lip-=3;}
    else {h+=17;lip+=6;}
    if(level===2){flagY=70;gate=920;}
    if(level===3){flagX=359;gate=309;}
    if(level===4){y+=7;h-=7;flagX=925;gate=925;flagY=612;}
  }else if(style==='harbor'){
    if(level===2){flagY=81;h+=1;}
    if(level===4){flagX=947;flagY=607;gate=942;}
  }else if(style==='woodland'){
    if(level===2)flagY=78;
    if(level===4)flagY=603;
  }else if(style==='highland'&&level===4)flagY=604;
  return {sheet,x,y,w,h,gate,flagX,flagY,lip,level};
}

// The values are architectural offsets from a single axis, never a packed
// list. The aisle lines up with the gatehouse and is continuous to the keep.
const rows=[
  [['intelligenceOffice',-135,34,72],['chancery',-74,36,82],['envoyOffice',80,72,68],['siegeWorks',150,61,59]],
  [['storehouse',-140,74,51],['merchantGuild',-70,71,66],['workshop',77,69,59],['armory',144,54,60]],
  [['stable',-139,80,53],['market',-71,73,53],['range',71,66,41],['barracks',140,81,62]]
];
export function courtyardParts(tile,frame){
  const {level,gate,lip}=frame,parts=[];
  const spacing=level===1?1.052:level===2?.922:.954;
  const rise=level<=2?1:.91;
  for(const [row,families] of rows.entries()){
    for(const [family,dx,width,height] of families){
      const spec=project(tile,family);
      if(!spec)continue;
      const x=gate+dx*spacing;
      const y=lip+5-(2-row)*40*rise-Math.abs(dx)*.091;
      const w=width*spacing,h=height*rise*spec.rise;
      parts.push({...spec,row,x,y,w,h,reverse:dx<0});
    }
  }
  return parts;
}

function curtain(c,frame){
  // Trace the inside edge of the two near towers, parapet and gatehouse.
  // This also clips the very tips of roofs that would pierce a side tower.
  const {gate,lip,level}=frame,timber=level===1;
  const side=timber?198:level===2?152:155;
  const top=level>=3?29:timber?15:11;
  const line=[[-210,-270],[210,-270],[210,-114],[side,-84],[side,-18],[73,1],
    [60,2],[60,-top],[-60,-top],[-60,2],[-72,1],[-side,-18],[-side,-84],[-210,-114]];
  c.beginPath();
  for(const [i,[x,y]] of line.entries()){
    if(!i)c.moveTo(gate+x,lip+y);
    else c.lineTo(gate+x,lip+y);
  }
  c.closePath();c.clip();
}

// A reinforced gate flies two matching guard colours. They hang from
// the gatehouse, either side of the passage without occluding its door.
function guards(c,art,house,frame,wall){
  if(!wall||!house||!art.charges)return;
  for(const side of [-1,1]){
    const {gate,lip,level}=frame;
    c.save();c.translate(gate+side*(level===1?47:48),lip+(level>2?-4:17));
    const h=30+wall.level*4;
    c.fillStyle='#39221088';c.fillRect(-8,0,22,h);
    c.beginPath();c.moveTo(-10,0);c.lineTo(10,0);c.lineTo(10,h-6);
    c.lineTo(0,h);c.lineTo(-10,h-6);c.closePath();c.fillStyle=livery(house);c.fill();
    c.strokeStyle='#e9b94c';c.lineWidth=1.5;c.stroke();
    c.fillStyle='#50351b';c.fillRect(-13,-1,26,3);
    c.fillStyle='#ecbe53';c.fillRect(-13,-1,26,1);
    charge(c,art,house,0,14,14);c.restore();
  }
}

function compose(art,frame,tile,house,parts,wall){
  const {sheet,x,y,w,h}=frame;
  const canvas=document.createElement('canvas');
  canvas.width=w;canvas.height=h;
  const c=canvas.getContext('2d');
  c.imageSmoothingQuality='high';
  c.drawImage(art[sheet],x,y,w,h,0,0,w,h);
  if(frame.terrace){
    drawDistricts(c,art,tile,house,w/2,h,w,'terrace');
    return canvas;
  }
  c.translate(-x,-y);
  if(parts.length){
    c.save();curtain(c,frame);
    for(const {x:px,y:py,w:width,h:height,name,reverse} of parts){
      c.save();c.translate(px,py);
      shadow(c,7,-4,width*.7,15,'#4c2d12e2');
      if(reverse)c.scale(-1,1);
      extension(c,art,name,house,0,0,width,height,frame.sheet);
      if(art.limestone){
        // Occlude the cut bottom corner with a shrub, giving the outcrop a
        // shared ground plane with the surrounding trees.
        paintFrame(c,art,'scrub',width*.37,-1,Math.min(24,width*.47));
        paintFrame(c,art,'tussock',-width*.33,1,Math.min(17,width*.4));
      }
      c.restore();
    }
    c.restore();
  }
  guards(c,art,house,frame,wall);
  return canvas;
}

const cache=new WeakMap();
export function drawCourtyard(c,art,tile,style,x,base,width,house){
  const level=buildingLevel(tile,'city'),frame=courtFrame(style,level);
  if(!art?.[frame.sheet])return false;
  const ready=art.districts&&art.guilds;
  const parts=!ready?[]:frame.terrace?districts(tile,'terrace'):courtyardParts(tile,frame);
  const wall=project(tile,'wall');
  const key=[frame.sheet,level,deviceId(house),livery(house),!!art.charges,!!art.banners,
    !!art.limestone,!!art.scaffolds,wall?.level,...parts.map(p=>p.name+p.level)].join(':');
  let seen=cache.get(art);
  if(!seen)cache.set(art,seen=new Map());
  let surface=seen.get(key);
  if(!surface){
    surface=compose(art,frame,tile,house,parts,wall);
    if(seen.size>=14)seen.delete(seen.keys().next().value);
  }
  else seen.delete(key);
  seen.set(key,surface);
  const k=width/frame.w,left=x-(frame.gate-frame.x)*k,top=base-frame.h*k;
  c.drawImage(surface,left,top,width,frame.h*k);
  pennant(c,left+(frame.flagX-frame.x)*k,top+(frame.flagY-frame.y)*k,width*(level===1?.193:.166),house);
  return true;
}
