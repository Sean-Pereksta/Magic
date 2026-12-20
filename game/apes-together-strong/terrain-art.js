/* Ground cover is drawn once into each terrain chunk. Every patch, verge
   and worn line is sampled in world coordinates so it meets its neighbours. */
(()=>{
'use strict';
const art=window.ATSProvinceArt,stamps=new Map();
const regions={
 Rainforest:['clover',.18], 'Bamboo groves':['leaves',.43],
 'Snow country':['powder',.98], 'Mountain valley':['talus',.5],
 'Lost city':['pavers',.41], 'Orchard meadows':['prairie',.37],
 'Flooded marsh':['fen',.79], 'Tidemill Delta':['fen',.71],
 'Emberglass Caldera':['talus',.59], 'Lantern Karst':['pavers',.57],
 'Orchard Viaduct':['prairie',.43]
};
function noise(x,y,m=0){
 let v=Math.imul(x,2654435769)^Math.imul(y,1597334677)^Math.imul(m,2246822519);
 v=Math.imul(v^v>>>13,0x7feb352d);
 return ((v^v>>>16)>>>0)/4294967296;
}
function stamp(name){
 if(stamps.has(name))return stamps.get(name);
 const im=art.sprite(name,256);
 if(!im)return;
 const tile=document.createElement('canvas');tile.width=248;tile.height=140;
 const c=tile.getContext('2d');c.drawImage(im,0,0,248,140);
 c.globalCompositeOperation='destination-in';
 c.translate(124,70);c.scale(124,70);
 const grad=c.createRadialGradient(0,0,0,0,0,1);
 grad.addColorStop(0,'#000');grad.addColorStop(.36,'#000e');
 grad.addColorStop(.68,'#0006');grad.addColorStop(1,'#0000');
 c.fillStyle=grad;c.fillRect(-1,-1,2,2);stamps.set(name,tile);
 return tile;
}
function paint(r,c,w,bx,by,s,tiles){
 if(!art?.source('climates')||!window.ATSHabitats)return false;
 const cx=(bx+.5)*tiles*s,cy=(by+.5)*tiles*s;
 // Each diamond receives exactly the same overlapping texture samples
 // as a continuous sheet. A stable two-cell skirt hides tile boundaries.
 c.save();
 for(let i=bx*tiles-2;i<bx*tiles+tiles+2;i++)
 for(let j=by*tiles-2;j<by*tiles+tiles+2;j++){
  const u=(i+.5)*s,v=(j+.5)*s,t=r.terrain(w,u,v);
  const h=ATSHabitats.label(w,u,v,t);
  const a=noise(i,j,1),b=noise(i,j,2),n=noise(i,j);
  const x=u-cx+(a-.5)*24,y=v-cy+(b-.5)*24;
  const px=(x-y)*.8,py=(x+y)*.42;
  const [material,density]=regions[h]||regions.Rainforest;
  const sw=185+43*n,sh=sw*(.49+.09*b);
  if(Math.abs(px)>tiles*s*.8+sw*.5||Math.abs(py)>tiles*s*.42+sh*.5)continue;
  const patch=stamp(material);if(!patch)continue;
  c.globalAlpha=density*(material==='powder'?.95+.05*n:.48+.52*n);
  const flip=a>.5?-1:1;
  c.save();c.translate(px,py);c.scale(flip,b>.6?-1:1);
  c.drawImage(patch,-sw*.5,-sh*.5,sw,sh);
  c.restore();
  if((material==='fen'||h==='Emberglass Caldera'||h==='Lantern Karst')&&!t.road){
   const water=material==='fen',rough=n>.5;
   const wash=stamp(water?'shoal':h==='Emberglass Caldera'?'sand':'talus');
   c.globalAlpha=water?.21+n*.27:.24+n*.18;
   c.drawImage(wash,px-90,py-60,180,120);
   if(water&&rough&&!t.river){
    c.globalAlpha=.27+.4*a;
    c.drawImage(stamp('current'),px-78,py-39,156,78);
   }
  }
  if(n>.72&&!t.river&&!t.road){
   c.globalAlpha=.26;
   const accent=stamp(h==='Mountain valley'?'powder':h==='Orchard meadows'?'leaves':h==='Rainforest'?'leaves':h==='Snow country'?'talus':'clover');
   c.drawImage(accent,px-42,py-22,84,44);
  }
 }
 c.restore();
 return true;
}
function roads(c,w,cx,cy,span){
 if(!art?.source('climates'))return false;
 const preview=w._roadInfo(cx,cy);
 if(Math.min(preview.dx,preview.dy)>span*.6+60)return true;
 const paths=[];
 for(const vertical of [true,false]){
  if((vertical?preview.dx:preview.dy)>span*.6+60)continue;
  const center=vertical?cy:cx,points=[];
  for(let i=Math.floor((center-span/2-54)/14);i<=Math.ceil((center+span/2+54)/14);i++){
   const u=i*14,road=vertical?w._roadInfo(cx,u):w._roadInfo(u,cy);
   const x=vertical?road.x:u,y=vertical?u:road.y;
   const n=noise(i,Math.round((vertical?x:y)/384));
   const v=(x-y-cx+cy)*.8,t=(x+y-cx-cy)*.42;
   const cross=vertical?w._roadInfo(x,y).dy:w._roadInfo(x,y).dx;
   points.push({i,x,y,n,v,t,cross});
  }
  paths.push({points,d:vertical?.8:-.8});
 }
 function bank(path,width,wobble,base,name,opacity){
  c.save();c.beginPath();
  for(const sign of [-1,1]){
   for(let i=0;i<path.points.length;i++){
    const p=path.points[sign<0?i:path.points.length-1-i],offset=sign*(width+wobble*(p.n-.35));
    c.lineTo(p.v+offset*path.d,p.t+offset*.42);
   }
  }
  c.closePath();c.fillStyle=base;c.fill();
  if(name){
   c.clip();
   const rw=span*.8+5,rh=span*.42+4;
   c.translate(-rw,-rh);art.texture(c,name,rw-(cx-cy)*.8,rh-(cx+cy)*.42,rw*2,rh*2,217,opacity,.65);
  }
  c.restore();
 }
 for(const path of paths){
  bank(path,34,9,'#5d45275c');bank(path,29,5,'#92764fa8','sand',.3);
  bank(path,25,2,'#443629ac');
 }
 for(const path of paths)bank(path,23,1.8,'#625b50','asphalt',.48);
 for(const {points,d} of paths){
  c.save();c.lineCap='round';
  for(let i=1;i<points.length;i++){
   const a=points[i-1],b=points[i];
   const line=(at,w,ink)=>{
    c.lineWidth=w;c.strokeStyle=ink;c.beginPath();
    c.moveTo(a.v+d*at,a.t+.42*at);c.lineTo(b.v+d*at,b.t+.42*at);c.stroke();
   };
   if(a.cross<24||b.cross<24)continue;
   for(const sign of [-1,1]){
    line(sign*22,1.6,'#211f194d');line(sign*19.6,1.1,'#f4dfab96');
    line(sign*8,4,'#2b201612');line(sign*14,3,'#27211d14');
    if(a.n>.43){
     const x=a.v+d*sign*(30+6*a.n),y=a.t+.42*sign*(30+6*a.n),size=7+a.n*10;
     const h=ATSHabitats.label(w,a.x,a.y);
     const plant=h==='Snow country'?'glacierRock':h==='Orchard meadows'?'poppy':h==='Flooded marsh'?'rushes':a.n>.84?'slate':'ginger';
     if(!window.ATSUnderstory||plant==='slate'||plant==='glacierRock')art.draw(c,plant,x,y,size,size*.59);
    }
   }
   if(a.i%2===0&&a.cross>34)line(0,1.6,'#e9c47cad');
  }
  c.restore();
 }
 return true;
}
function rock(r,c,o,s){
 const w=r.lastWorld;if(!w||!art?.source('alpine'))return false;
 const h=ATSHabitats.label(w,o.x,o.y),n=noise(o.x|0,o.y|0,9);
 const name=h==='Snow country'?'glacierRock':h==='Mountain valley'||n>.56?'slate':'crag';
 const width=(63+n*15)*s;
 c.save();
 if(n>.61)c.scale(-1,1);
 const ok=art.draw(c,name,0,7,width,width*(name==='crag'?.67:.83),.89);
 c.restore();return ok;
}
function approach(r,c,w,s,route){
 if(s.city||route.length<2)return true;
 if(!art?.source('climates'))return false;
 const zoom=r.camera.zoom,p=r.project(s.x,s.y),last=route.at(-1);
 if(!r.visible(p,(Math.hypot(s.x-last.x,s.y-last.y)+64)*zoom))return true;
 const gate=w.objects?.get(s.gates?.find(id=>w.objects.get(id)?.y>s.y));
 const u=gate?gate.x-s.x:0,v=gate?gate.y-s.y+20:(s.extentY||s.radius*.86);
 const target=route[0].y-s.y,x=last.x-s.x,y=last.y-s.y;
 const base=s.military,width=base?47:s.type==='hunter'||s.type==='logging'?23:33;
 c.save();c.translate(p.x,p.y);c.scale(zoom,zoom);c.transform(.8,.42,-.8,.42,0,0);
 c.lineCap='round';c.lineJoin='round';
 c.beginPath();c.moveTo(u,v);
 const corner=Math.max(target,v+15),reach=Math.min(Math.abs(x-u)*.6,75);
 c.quadraticCurveTo(u,corner,u+Math.sign(x-u)*reach,target);
 for(const n of route.slice(1,-1))c.lineTo(n.x-s.x,n.y-s.y);
 c.lineTo(x,y);
 const gravel=art.sprite(base?'asphalt':'sand',144);
 const stroke=(ink,size,alpha=1)=>{
  c.strokeStyle=ink;c.globalAlpha=alpha;c.lineWidth=size;c.stroke();
 };
 stroke('#655735',width+21,.18);
 stroke('#95764e',width+12,.4);
 stroke(base?'#736454':'#a4794d',width,.82);
 if(gravel)stroke(c.createPattern(gravel,'repeat'),width*.97,base?.37:.28);
 stroke('#583c26',width*.72,.18);stroke(base?'#847665':'#b88e66',width*.54,.47);
 if(base){c.setLineDash([15,23]);stroke('#e7c789',1.78,.56)}
 c.restore();return true;
}
window.ATSTerrainArt={paint,roads,rock,approach};
})();
