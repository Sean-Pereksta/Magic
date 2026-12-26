import { FRAMES, paintFrame } from './painted.mjs';
import { battleFlag, charge, dyed, livery } from './armorial.mjs';
// Each transparent 448px cell includes its cast brass base. Only dyed cloth
// and enamel use the cobalt key, leaving horse, skin, steel and brass intact.
const cells={
  cavalry:0,knight:0,levy:1,spearman:1,archer:2,crossbow:2,veteranArcher:2,
  siege:3,ram:3,catapult:3,trebuchet:3,scout:4,lightCavalry:4,menAtArms:5,heavyInfantry:5
};
export function leadUnit(units){
  let leader='levy',best=0;
  for(const [type,count] of Object.entries(units)){
    const weight=count*(cells[type]===3?8:1);
    if(weight>best&&Object.hasOwn(cells,type)){leader=type;best=weight;}
  }
  return leader;
}
const rgb=color=>[1,3,5].map(i=>parseInt(color.slice(i,i+2),16));
const shade=(dye,k)=>'rgb('+dye.map(v=>Math.round(v*k)).join(',')+')';

export function dyeCloth(bytes,dye){
  for(let i=0;i<bytes.length;i+=4){
    const r=bytes[i],g=bytes[i+1],b=bytes[i+2];
    if(!bytes[i+3]||b<38||b-r<14||b-g<10)continue;
    const mix=Math.min(1,(b-r-14)/19,(b-g-10)/14);
    const light=(b+g*.56)/155,glint=Math.max(0,r-56)*.85;
    for(let j=0;j<3;j++)bytes[i+j]+=mix*(dye[j]*light+glint-bytes[i+j]);
  }
}

const sheets=new WeakMap();
function figure(sheet,cell,dye){
  if(!sheets.has(sheet))sheets.set(sheet,new Map());
  const cache=sheets.get(sheet),key=cell+':'+dye;
  if(cache.has(key))return cache.get(key);
  const pic=document.createElement('canvas'),n=pic.width=pic.height=sheet.width/3;
  const brush=pic.getContext('2d',{willReadFrequently:true});
  brush.drawImage(sheet,cell%3*n,Math.floor(cell/3)*n,n,n,0,0,n,n);
  const pixels=brush.getImageData(0,0,n,n);
  dyeCloth(pixels.data,dye);
  brush.putImageData(pixels,0,0);
  if(cache.size>=24)cache.delete(cache.keys().next().value);
  cache.set(key,pic);
  return pic;
}

function standard(c,dye,sigil,wave){
  c.save();c.translate(-28,-132);
  c.lineJoin='round';c.lineCap='round';
  c.beginPath();c.moveTo(0,98);c.lineTo(0,-2);
  c.strokeStyle='#41290e';c.lineWidth=2.8;c.stroke();
  c.strokeStyle='#f3bf54';c.lineWidth=1.1;c.stroke();
  c.beginPath();c.moveTo(0,-12);c.lineTo(3,-4);c.lineTo(0,0);c.lineTo(-3,-4);c.closePath();
  c.strokeStyle='#422608';c.lineWidth=1.35;c.stroke();c.fillStyle='#ffcf69';c.fill();
  c.transform(1,wave,0,1,0,0);
  const folds=c.createLinearGradient(0,0,58,7);
  for(const [t,v] of [[0,.65],[.14,1],[.36,.81],[.56,1.22],[.82,.8],[1,1.05]])folds.addColorStop(t,shade(dye,v));
  c.beginPath();c.moveTo(1,0);c.bezierCurveTo(19,4,24,-6,43,0);c.quadraticCurveTo(54,4,61,2);
  c.lineTo(54,18);c.lineTo(61,36);c.bezierCurveTo(30,25,26,39,1,33);c.closePath();
  c.strokeStyle='#40230c';c.lineWidth=3.8;c.stroke();c.fillStyle=folds;c.fill();
  c.strokeStyle='#f5bf55';c.lineWidth=1.8;c.stroke();
  c.font='bold 26px "Segoe UI Symbol",serif';c.textAlign='center';c.textBaseline='middle';
  c.fillStyle=dye[0]>180&&dye[1]>100?'#392310':'#ffdc7a';
  c.fillText(sigil||'♛',26,17,27);c.restore();
}

// Work in 100-unit upright coordinates regardless of the pitch of the map.
export function drawMiniature(c,sheet,leader,house,selected,phase=0,art){
  const dye=rgb(livery(house));
  const shadeUnder=c.createRadialGradient(0,0,23,0,0,51);
  shadeUnder.addColorStop(0,'#1d160cf0');shadeUnder.addColorStop(1,'#1d160c00');
  c.save();c.translate(0,-6);c.scale(1,.24);c.fillStyle=shadeUnder;c.fillRect(-52,-52,104,104);
  if(selected){
    c.beginPath();c.arc(0,0,47,0,Math.PI*2);c.lineWidth=5;c.strokeStyle='#ffec94';c.stroke();
  }
  c.restore();
  c.imageSmoothingQuality='high';
  const machine=cells[leader]===3;
  if(!battleFlag(c,art,house,-32,machine?-140:-149,81,-17))standard(c,dye,house.sigil,phase);
  if(art?.ranks&&art?.arsenal){
    const name=machine?(leader==='siege'?'catapult':leader):['knights','spears','bows',null,'riders','swords'][cells[leader]];
    const [type,...bounds]=FRAMES[name];
    const pic=dyed(art[type],bounds,livery(house),'rank/'+name+(art.charges?'/complete':''),b=>{
      if(machine&&art.charges){
        const [x,y]=({ram:[153,39],catapult:[151,54],trebuchet:[138,85]})[name];
        charge(b,art,house,x,y,22);
      }
      if(name==='spears'&&art.charges){
        for(const [x,y,d] of [[137,217,55],[273,214,72],[392,218,55]])charge(b,art,house,x,y,d);
      }
      if(name==='swords'&&art.charges){
        for(const [x,y,d] of [[114,229,52],[275,221,64],[415,228,51]])charge(b,art,house,x,y,d);
      }
    });
    if(machine)paintFrame(c,art,'base',0,4,99);
    const w=machine?91:100,h=Math.min(99,w*pic.height/pic.width);
    c.drawImage(pic,-w/2,(machine?-7:4)-h,w,h);
  }else c.drawImage(figure(sheet,cells[leader],dye),-50,-97,100,100);
  return dye;
}

export function markerWidth(count){
  return 47+Math.max(0,String(count).length-2)*12;
}

export function drawPlaque(c,dye,count,selected){
  const w=markerWidth(count);
  c.beginPath();c.roundRect(-w/2,-13,w,26,8);
  c.lineWidth=4;c.strokeStyle='#482903';c.stroke();
  const enamel=c.createLinearGradient(0,-13,0,13);
  enamel.addColorStop(0,shade(dye,.41));enamel.addColorStop(1,shade(dye,.18));
  c.fillStyle=enamel;c.fill();
  c.lineWidth=selected?2.6:1.7;c.strokeStyle=selected?'#fffee0':'#ffd271';c.stroke();
  c.fillStyle='#fffcf0';c.font='bold 24px "Times New Roman",serif';c.textAlign='center';c.textBaseline='middle';
  c.fillText(count,0,1.7,w-7);
}
