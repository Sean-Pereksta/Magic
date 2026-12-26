import { charge, battleFlag, livery } from './armorial.mjs';
import { standards } from './painted.mjs';
import { citadelBanners } from './citadel-banners.mjs';
import { localBanners } from './local-banners.mjs';

// Repaint only the fabric. Bounds are in original sprite pixels, never screen
// coordinates. Exclude poles, gilt embroidery, stone and the adjacent roofs.
const regions={...citadelBanners,...localBanners};
const tinted=new WeakMap();
const tests={
  gold:(r,g,b)=>r>110&&g>68&&b<100&&r>g*1.09&&r>2.25*b&&g>1.73*b,
  blue:(r,g,b)=>b>r+16&&b>g+6&&b>34,
  green:(r,g,b)=>g>r+7&&g>b+14&&g>44,
  teal:(r,g,b)=>Math.min(g,b)>r+15,
  purple:(r,g,b)=>Math.min(r,b)>g+10&&Math.max(r,b)>40,
  red:(r,g,b)=>r>55&&r>g*1.66&&r>b*1.48
};
const midpoint={gold:235,blue:121,green:117,red:142,purple:85,teal:140};
export function tintCloth(data,hue,color){
  const rgb=parseInt(color.slice(1),16),red=rgb>>16,green=(rgb>>8)&255,blue=rgb&255;
  const matches=tests[hue];
  for(let i=0;i<data.length;i+=4){
    const r=data[i],g=data[i+1],b=data[i+2];
    if(!data[i+3]||!matches(r,g,b))continue;
    const light=Math.max(.45,Math.min(1.3,Math.max(r,g,b)/midpoint[hue]));
    data[i]=red*light;data[i+1]=green*light;data[i+2]=blue*light;
  }
}

export function houseCell(img,{sheet,index,cols,rows},house){
  const areas=regions[sheet]?.[index],color=house?.color;
  if(!areas?.length||!/^#[0-9a-f]{6}$/i.test(color)||typeof document==='undefined')return null;
  let cells=tinted.get(img);
  if(!cells){cells=new Map();tinted.set(img,cells);}
  const key=[index,color,house.id,house.sigil,!!standards.charges,!!standards.banners].join(':');
  if(cells.has(key))return cells.get(key);
  const w=img.width/cols,h=img.height/rows;
  const cell=document.createElement('canvas');
  cell.width=w;cell.height=h;
  const c=cell.getContext('2d',{willReadFrequently:true});
  c.drawImage(img,index%cols*w,Math.floor(index/cols)*h,w,h,0,0,w,h);
  for(const [x,y,width,height,hue,kind] of areas){
    const patch=c.getImageData(x,y,width,height);
    tintCloth(patch.data,hue,livery(house));
    c.putImageData(patch,x,y);
    // Replace the painted device as well as the ground of each pennant.
    if(kind==='flag'&&house.sigil){
      c.save();c.translate(x,y);c.scale(width/32,height/16);
      c.beginPath();c.moveTo(1,1.6);c.bezierCurveTo(12,-1,20,4,30,2);
      c.lineTo(25,8);c.lineTo(30,14);c.bezierCurveTo(19,16,10,11,1,14);
      c.closePath();c.fillStyle=livery(house);c.fill();c.strokeStyle='#543b21';c.lineWidth=.78;c.stroke();
      c.textAlign='center';c.textBaseline='middle';c.fillStyle='#322516';c.font='bold 12px Georgia';
      if(!charge(c,standards,house,12.9,7.8,10.5))c.fillText(house.sigil,12.3,7.8,14);
      c.restore();
    }
    // Replace the default crown on a city gate after a change of ownership.
    // The smaller devices on workshops are their own trade insignia.
    if(kind==='shield'&&sheet!=='wards'&&width>26&&house.sigil){
      c.save();c.translate(x+width*.5,y+height*.44);
      c.fillStyle=livery(house);c.fillRect(-width*.34,-height*.28,width*.68,height*.56);
      c.fillStyle='#302314';c.textAlign='center';c.textBaseline='middle';
      c.font='bold '+Math.round(height*.6)+'px Georgia';
      if(!charge(c,standards,house,0,0,Math.min(width*.66,height*.55)))c.fillText(house.sigil,0,0,width*.64);
      c.restore();
    }
  }
  // Bound the number of full-resolution variants retained after conquests.
  if(cells.size>=24)cells.delete(cells.keys().next().value);
  cells.set(key,cell);
  return cell;
}

// Poles are anchored at a roof or parapet, relative to the frame's bottom
// centre. Leave the small painted pennants on the other towers in place.
const poles={
  frontier:[[.029,.718],[.035,.729],[.236,.665],[.031,.738],[.025,.683]],
  biomes:[[.11,.918],[.223,.735],[.112,.872],[.245,.885]],
  emberkeep:[],
  citadels:[null,null,null,null,null,null,[.198,.688],[.214,.72],[.215,.766]],
  'southern-keeps':[[.195,.623],[-.301,.921],[.29,.876],[.247,.59],[.237,.7],[.29,.685]]
};
export function drawStandard(c,{sheet,index},house,x,base,size){
  const pole=poles[sheet]?.[index];
  if(!pole||!house?.color)return;
  if(battleFlag(c,standards,house,x+size*pole[0],base-size*(pole[1]+.16),size*.158,base-size*pole[1]))return;
  const scale=size/155;
  c.save();c.translate(x+size*pole[0],base-size*pole[1]);c.scale(scale,scale);
  c.strokeStyle='#523315';c.lineWidth=.95;
  c.beginPath();c.moveTo(0,1);c.lineTo(0,-20);c.stroke();
  c.beginPath();c.moveTo(0,-19);c.bezierCurveTo(6,-22,13,-16,19,-18);
  c.lineTo(16,-13);c.lineTo(19,-8);c.bezierCurveTo(12,-6,7,-12,0,-9);c.closePath();
  c.fillStyle=house.color;c.fill();c.lineWidth=.62;c.stroke();
  c.beginPath();c.arc(0,-20,1.1,0,Math.PI*2);c.fillStyle='#efc561';c.fill();c.stroke();
  c.fillStyle='#302314';c.textBaseline='middle';c.textAlign='center';c.font='bold 8px Georgia';
  c.fillText(house.sigil||'',7,-14,10);c.restore();
}

