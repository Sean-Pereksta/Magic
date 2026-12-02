import {WIDTH,HEIGHT,project3,random,shade,mix,path,paint,line,oval} from './board-paint.mjs';
import {makeScenery,vessel} from './scenery3d.mjs';

// Each tile is an albedo sample painted for this board set. Elevation,
// shoreline geometry, sunlight, roads, ownership and objects stay independent.
const MATERIAL_SOURCE=new URL('./art/terrain-materials.jpg',import.meta.url).href;
const THEMES={
  aegean:{grass:'#a5ad69',forest:'#65834e',dust:'#d3bc87',rock:'#bbad92',sea:'#388d9d',deep:'#17586f',wood:'#735438',field:1,land:0,compass:'#ead4a0'},
  revolution:{grass:'#88a769',forest:'#527a51',dust:'#c4af86',rock:'#8f998d',sea:'#557f94',deep:'#29465d',wood:'#684d39',field:1,land:0,compass:'#e0d6ac'},
  mediterranean:{grass:'#a2ad60',forest:'#637e43',dust:'#d0b277',rock:'#bcaf8d',sea:'#258f9a',deep:'#144263',wood:'#6a482f',field:1,land:0,compass:'#f3d58b'},
  'north-sea':{grass:'#79a279',forest:'#497b60',dust:'#af9f77',rock:'#8c9a8b',sea:'#467d94',deep:'#213e57',wood:'#50483d',field:0,land:4,compass:'#d0dac4'},
  'silk-road':{grass:'#a1a658',forest:'#849657',dust:'#d6a966',rock:'#b39d7e',sea:'#aa914f',deep:'#6c6744',wood:'#735237',field:1,land:5,compass:'#f2d291'},
  andes:{grass:'#8ba954',forest:'#527a46',dust:'#bcac73',rock:'#808f87',sea:'#468982',deep:'#304f67',wood:'#63523a',field:6,land:0,compass:'#e1cf91'},
  mexico:{grass:'#88ad50',forest:'#4a823d',dust:'#c2b075',rock:'#a3a18e',sea:'#31918b',deep:'#145459',wood:'#63503e',field:7,land:0,compass:'#e4d390'},
};
const BY_ID={'mediterranean-crossroads':'mediterranean','northern-seas':'north-sea','silk-frontier':'silk-road','andean-passes':'andes','valley-of-lakes':'mexico'};
const MARINE=new Set(['sea','canoe','ferry']);
const TERRAINS={forest:'forest',desert:'dust',ridge:'rock',port:'dust',town:'dust'};
const scale=()=>Math.min(2,Math.max(1.35,globalThis.devicePixelRatio || 1));

function canvas(w,h) {
  const c=typeof document!=='undefined'?document.createElement('canvas'):new OffscreenCanvas(w,h);
  c.width=w; c.height=h;
  return c;
}
let materials;
function materialTiles() {
  if(!materials && typeof Image!=='undefined') {
    materials=new Promise(resolve=>{
      const im=new Image();
      im.onload=()=>{
        const size=im.width/4;
        const tiles=Array.from({length:8},(_,i)=>{
          const c=canvas(128,128), ctx=c.getContext('2d');
          // Mirroring a crop into four quadrants removes repeat seams.
          const sx=i%4*size+3,sy=Math.floor(i/4)*size+3,s=size-6;
          for(const [dx,dy,mx,my] of [[0,0,1,1],[128,0,-1,1],[0,128,1,-1],[128,128,-1,-1]]) {
            ctx.save();ctx.translate(dx,dy);ctx.scale(mx,my);
            ctx.drawImage(im,sx,sy,s,s,0,0,64,64);ctx.restore();
          }
          return c;
        });
        resolve(tiles);
      };
      im.onerror=()=>resolve(null);
      im.src=MATERIAL_SOURCE;
    });
  }
  return materials || Promise.resolve(null);
}
function between(p,a,b,f) {return [a[0]+(b[0]-a[0])*f+p[0],a[1]+(b[1]-a[1])*f+p[1]];}
function inside(x,y,poly) {
  let hit=false;
  for(let i=0,j=poly.length-1;i<poly.length;j=i++) {
    const a=poly[i],b=poly[j];
    if ((a.y>y)!==(b.y>y) && x<(b.x-a.x)*(y-a.y)/(b.y-a.y)+a.x) hit=!hit;
  }
  return hit;
}
function edgeKey(a,b) { return [a.join(','),b.join(',')].sort().join('|'); }
function corners(x0,y0,x1,y1,z=0) {
  return [[x0,y0],[x1,y0],[x1,y1],[x0,y1]].map(([x,y])=>project3(x,y,z));
}
function boardFrame(ctx,c,theme) {
  ctx.fillStyle='#18282b';ctx.fillRect(0,0,WIDTH,HEIGHT);
  const sky=ctx.createRadialGradient(430,192,10,500,350,630);
  sky.addColorStop(0,'#687471');sky.addColorStop(.62,'#485755');sky.addColorStop(1,'#263738');
  ctx.fillStyle=sky;ctx.fillRect(0,0,WIDTH,HEIGHT);
  const rand=random(theme+'/Studio');
  for(let i=0;i<2100;i++) {
    const x=rand()*WIDTH,y=rand()*HEIGHT;
    ctx.fillStyle=i%2?'rgba(13,26,26,.05)':'rgba(236,222,183,.055)';
    ctx.fillRect(x,y,1+rand()*2.1,.7);
  }
  const outer=corners(18,12,982,638,-3);
  ctx.save();ctx.shadowColor='rgba(5,15,17,.72)';ctx.shadowBlur=18;ctx.shadowOffsetY=11;
  paint(ctx,corners(18,12,982,638,-14),'#25322d');ctx.restore();
  const lower=corners(18,12,982,638,-20);
  paint(ctx,[outer[2],outer[3],lower[3],lower[2]],shade(c.wood,-.12));
  paint(ctx,[outer[3],outer[0],lower[0],lower[3]],shade(c.wood,-.34));
  paint(ctx,[outer[1],outer[2],lower[2],lower[1]],shade(c.wood,-.29));
  for(const z of [-7,-9,-16,-18]) {
    const p=corners(18,12,982,638,z);
    line(ctx,[p[1],p[2],p[3]],z===-9||z===-18?'rgba(28,27,22,.7)':'rgba(235,190,118,.50)',z===-16?1.4:.75);
  }
  paint(ctx,outer,c.wood,'#c5a372',1.1);
  const rim=corners(25,19,975,631,-2);
  paint(ctx,rim,'#ac915f','#453b2f',1.2);
  const inner=corners(28,22,972,628,-2);
  paint(ctx,inner,c.deep,'#e1c38f',.85);
  ctx.save();path(ctx,inner);ctx.clip();
  const water=ctx.createLinearGradient(110,580,680,10);
  water.addColorStop(0,c.deep);water.addColorStop(.6,c.sea);water.addColorStop(1,mix(c.sea,'#d5d9af',.22));
  ctx.fillStyle=water;ctx.fillRect(0,0,WIDTH,HEIGHT);
  for(let i=0;i<100;i++) {
    const x=rand()*1000,y=rand()*650,r=35+rand()*90;
    const wash=ctx.createRadialGradient(x,y,0,x,y,r);
    wash.addColorStop(0,i%3?'rgba(19,55,58,.095)':'rgba(204,221,174,.12)');
    wash.addColorStop(1,'rgba(125,171,146,0)');ctx.fillStyle=wash;ctx.fillRect(x-r,y-r,2*r,2*r);
  }
  for(let i=0;i<3400;i++) {
    const x=rand()*WIDTH,y=rand()*HEIGHT, len=2+rand()*8+rand()**5*12;
    ctx.strokeStyle=i%3?'rgba(224,242,221,.22)':'rgba(23,66,67,.20)';
    ctx.lineWidth=.35+rand()*.55;ctx.beginPath();ctx.moveTo(x,y);
    ctx.quadraticCurveTo(x+len*.55,y+rand()*1.5-.75,x+len,y-.43);ctx.stroke();
  }
  if(theme==='silk-road') {
    for(let i=0;i<650;i++) {
      const x=rand()*WIDTH,y=rand()*HEIGHT,len=4+rand()**2*37;
      ctx.beginPath();ctx.moveTo(x,y);ctx.bezierCurveTo(x+len*.32,y-2.6,x+len*.7,y-2.7,x+len,y+.5);
      ctx.strokeStyle=i%3?'rgba(244,214,152,.43)':'rgba(100,81,53,.27)';ctx.lineWidth=.7;ctx.stroke();
    }
  } else {
    for(let i=0;i<370;i++) {
      const x=rand()*WIDTH,y=rand()*HEIGHT,len=4+rand()*16;
      ctx.beginPath();ctx.moveTo(x,y);ctx.quadraticCurveTo(x+len*.48,y-1.7,x+len,y);
      ctx.strokeStyle='rgba(214,238,219,.33)';ctx.lineWidth=.75;ctx.stroke();
    }
  }
  ctx.restore();
  for(const [x,y] of [[22,16],[978,16],[978,634],[22,634]]) {
    const p=project3(x,y,-2);
    oval(ctx,p.x,p.y,2.3,1.8,'#584b37');oval(ctx,p.x-.32,p.y-.48,1.65,1.1,'#d5b87e');
  }
  // Graduations engraved in the two rails form a scale around the diorama.
  for(let i=0;i<93;i++) {
    const x=34+i*10,p=project3(x,632,-2),q=project3(x,632+(i%5===0?3:1.5),-2);
    line(ctx,[p,q],'#64513a',.65);
  }
}
function compass(ctx,c) {
  const p=project3(57,52,1),cx=p.x,cy=p.y;
  ctx.save();ctx.globalAlpha=.84;
  ctx.beginPath();ctx.ellipse(cx,cy,14,10,-.045,0,Math.PI*2);ctx.strokeStyle=c.compass;ctx.lineWidth=.7;ctx.stroke();
  for(let i=0;i<4;i++) {
    const a=i*Math.PI/2-.1,dx=Math.sin(a),dy=-Math.cos(a),sz=i===0?15:11;
    const tip={x:cx+dx*sz,y:cy+dy*sz*.78}, left={x:cx-dy*2.2,y:cy+dx*1.7},mid={x:cx,y:cy},right={x:cx+dy*2.2,y:cy-dx*1.7};
    paint(ctx,[tip,left,mid],c.compass);paint(ctx,[tip,right,mid],c.deep,c.compass,.35);
  }
  ctx.fillStyle=c.compass;ctx.font='bold 7px Georgia,serif';ctx.textAlign='center';ctx.fillText('N',cx-1.7,cy-14);
  ctx.restore();
}
function router(route,a,b,heightAt) {
  const marine=MARINE.has(route.kind),dx=b.x-a.x,dy=b.y-a.y,len=Math.hypot(dx,dy)||1;
  const rng=random(route.from+'/'+route.to), bend=(rng()>.5?1:-1)*(marine?Math.min(16,len*.08):5+rng()*9);
  const second=marine?0:(rng()-.5)*8;
  return function at(t) {
    const k=Math.sin(Math.PI*t)*bend+Math.sin(Math.PI*2*t)*second,x=a.x+dx*t-dy/len*k,y=a.y+dy*t+dx/len*k;
    const h=heightAt(x,y);
    return project3(x,y,marine?h*(1-Math.min(1,Math.sin(Math.PI*t)*1.7))+.9:h+1.1);
  };
}
function finishRoute(ctx,route,at) {
  const marine=MARINE.has(route.kind),water=marine||route.kind==='river';
  const pts=Array.from({length:17},(_,i)=>at(i/16));
  if(water) {
    ctx.save();ctx.setLineDash(marine?[2.4,5.7]:[2,3.5]);ctx.lineCap='round';
    line(ctx,pts,marine?'rgba(224,242,212,.86)':'rgba(210,235,198,.75)',marine?1.4:1.1);
    ctx.restore();
  } else {
    line(ctx,pts,'rgba(82,66,39,.45)',2.7);
    line(ctx,pts,'rgba(226,201,140,.82)',1.45);
  }
  if(['ford','bridge','causeway'].includes(route.kind)) {
    const mid=pts[8],s=pts[7],e=pts[9],l=Math.hypot(e.x-s.x,e.y-s.y)||1;
    const tx=(e.x-s.x)/l,ty=(e.y-s.y)/l, nx=-ty,ny=tx;
    const v=(t,w,z=0)=>({x:mid.x+tx*t+nx*w,y:mid.y+ty*t+ny*w-z});
    paint(ctx,[v(-9,-2),v(9,-2),v(9,2),v(-9,2)],'#b19b71','#715f41',.7);
    for(let k=-8;k<=8;k+=2) line(ctx,[v(k,-2),v(k,2)],'#8d7653',.65);
    for(const side of [-2.5,2.5]) {
      line(ctx,[v(-9,side,2.5),v(9,side,2.5)],'#b89c68',.85);
      for(const k of [-8,0,8]) line(ctx,[v(k,side),v(k,side,3)],'#705e44',.78);
    }
  }
}

export function createTerrain(map,onTexturesReady) {
  const theme=map.theme||BY_ID[map.id]||'mediterranean',c=THEMES[theme]||THEMES.mediterranean;
  const centers=new Map(map.territories.map(r=>[r.id,r]));
  const heights=map.territories.map(r=>({
    x:r.x,y:r.y,h:({ridge:theme==='andes'?32:17,terrace:11,forest:7,grassland:3,town:2,desert:4,port:-4,riverbank:-3,marsh:-4})[r.terrain]??4
  }));
  function heightAt(x,y) {
    let h=10+2.4*Math.sin(x*.014+y*.008)+1.7*Math.cos(y*.036-x*.01);
    for(const anchor of heights){
      const a=(x-anchor.x)/66,b=(y-anchor.y)/57,q=a*a+b*b;
      if(q<3.8)h+=anchor.h*Math.exp(-q*1.48);
    }
    return Math.max(3,h);
  }
  const project=(x,y,z=heightAt(x,y))=>project3(x,y,z);
  const routes=new Map(),routeId=(a,b)=>[a,b].sort().join('|');
  for(const r of map.routes) routes.set(routeId(r.from,r.to),{r,at:router(r,centers.get(r.from),centers.get(r.to),heightAt)});
  function routePoint(from,to,t) {
    const route=routes.get(routeId(from,to));
    return route?.at(route.r.from===from?t:1-t);
  }
  const use=new Map(),edges=new Map();
  for(const r of map.territories) for(let i=0;i<r.polygon.length;i++) {
    const a=r.polygon[i],b=r.polygon[(i+1)%r.polygon.length],key=edgeKey(a,b);
    use.set(key,(use.get(key)||0)+1);
  }
  for(const r of map.territories) for(let i=0;i<r.polygon.length;i++) {
    const a=r.polygon[i],b=r.polygon[(i+1)%r.polygon.length],key=edgeKey(a,b);
    if(!edges.has(key)) {
      const rand=random(map.id+key), dx=b[0]-a[0],dy=b[1]-a[1],len=Math.hypot(dx,dy)||1;
      const coast=use.get(key)===1,delta=coast?Math.min(len*.32,18):3.6;
      const samples=coast?[.16,.34,.51,.71,.86]:[.32,.67],phase=(rand()-.5)*2;
      edges.set(key,[a,...samples.map(f=>{
        const jitter=delta*Math.sin(f*Math.PI)*((rand()-.5)*.85+Math.sin(f*Math.PI*2+phase)*.45);
        return between([-dy/len*jitter,dx/len*jitter],a,b,f);
      }),b]);
    }
  }
  const land=map.territories.map(r=>{
    const runs=r.polygon.map((a,i)=>{
      const b=r.polygon[(i+1)%r.polygon.length],key=edgeKey(a,b);
      const f=edges.get(key),ordered=f[0][0]===a[0]&&f[0][1]===a[1]?f:[...f].reverse();
      return {key,world:ordered,coast:use.get(key)===1};
    });
    const world=runs.flatMap(v=>v.world.slice(0,-1)), screen=world.map(([x,y])=>project(x,y));
    return {r,runs,world,screen,mid:project(r.x,r.y),center:project(r.x,r.y),rp:random(map.id+r.id)()};
  });
  land.sort((a,b)=>a.r.y-b.r.y-.12*(a.r.x-b.r.x));
  const regions=new Map(land.map(t=>[t.r.id,t]));
  const scenery=makeScenery(map,heightAt,theme,land);
  const voyages=map.routes.filter(r=>MARINE.has(r.kind)).sort((u,v)=>{
    const distance=r=>Math.hypot(centers.get(r.to).x-centers.get(r.from).x,centers.get(r.to).y-centers.get(r.from).y);
    return distance(v)-distance(u);
  }).slice(0,theme==='north-sea'?3:2);
  for (const route of voyages) {
    const a=centers.get(route.from),b=centers.get(route.to),dx=b.x-a.x,dy=b.y-a.y,len=Math.hypot(dx,dy)||1;
    const x=a.x+dx*.47-dy/len*14,y=a.y+dy*.47+dx/len*14;
    scenery.push(vessel(x,y,theme,1.04,Math.atan2(dy,dx)));
  }
  if(theme==='mediterranean' || theme==='aegean') {
    scenery.push(vessel(157,109,theme,1.4,-.27),vessel(182,129,theme,.84,-.22));
  }
  scenery.sort((a,b)=>a.sortKey-b.sortKey);
  let tiles,base=null,detail=null,final=null,lastOwners='',alive=true;
  const ready=materialTiles().then(images=>{
    tiles=images;
    if(alive && images){ base=null;final=null;onTexturesReady?.(); }
  });

  function paintGround(ctx) {
    boardFrame(ctx,c,theme);
    const patterns=tiles?.map(image=>ctx.createPattern(image,'repeat')),inland=theme==='silk-road';
    const rand=random(map.id+'earth');
    for(const t of land) for(const edge of t.runs.filter(e=>e.coast)) {
      const points=edge.world.map(([x,y])=>project3(x,y,-1));
      ctx.lineCap='round';
      if(!inland) {
        for(const [w,alpha] of [[31,.045],[22,.07],[15,.1],[8,.2],[3.2,.52]]) {
          line(ctx,points,'rgba(193,226,195,'+alpha+')',w);
        }
        line(ctx,points,'rgba(226,246,209,.73)',1.2);
      } else line(ctx,points,'rgba(100,77,47,.45)',9);
    }
    // Draw the exposed stratum under the top surface. Shared inland edges
    // do not have skirts, so adjoining territories remain continuous.
    for(const t of land) for(const edge of t.runs.filter(e=>e.coast)) {
      const e=edge.world;
      for(let i=1;i<e.length;i++) {
        const [x0,y0]=e[i-1],[x1,y1]=e[i],z0=heightAt(x0,y0),z1=heightAt(x1,y1);
        const top=[project3(x0,y0,z0),project3(x1,y1,z1)], foot=[project3(x1,y1,-.3),project3(x0,y0,-.3)];
        if((top[1].x-top[0].x)>0) continue;
        const tone=shade(c.rock,-.39+rand()*.29);
        paint(ctx,[...top,...foot],tone,tone,.6);
        line(ctx,[project3(x0,y0,z0*.37),project3(x1,y1,z1*.4)],shade(tone,-.14),.8);
        line(ctx,[project3(x0,y0,z0*.78),project3(x1,y1,z1*.75)],shade(tone,.15),.7);
      }
    }
    for(const t of land) {
      const {r,screen}=t, z=heightAt(r.x,r.y);
      let baseColor=c[TERRAINS[r.terrain]||'grass'];
      if(['port','town'].includes(r.terrain)) baseColor=mix(c.grass,c.dust,theme==='silk-road'?.80:(.1+t.rp*.45));
      if(theme==='mediterranean' && /Carthage|Massylii/.test(r.nation))baseColor=mix(baseColor,'#d4a65e',.3);
      if(theme==='andes' && /Chim/.test(r.nation))baseColor=mix(baseColor,'#d2af74',.37);
      const ground=shade(baseColor,(t.rp-.5)*.15);
      paint(ctx,screen,ground,ground,.8);
      ctx.save();path(ctx,screen);ctx.clip();
      let tex=({forest:3,desert:5,ridge:2,terrace:6,marsh:3})[r.terrain]??c.land;
      if(theme==='mediterranean'&&/Carthage|Massylii/.test(r.nation)&&t.rp>.35)tex=1;
      if(theme==='mexico' && (r.terrain==='riverbank'||r.terrain==='plain'&&t.rp>.4))tex=7;
      if(theme==='andes'&&r.terrain==='plain'&&t.rp>.45)tex=6;
      if(theme==='north-sea'&&r.terrain==='grassland'&&t.rp>.45)tex=0;
      if(theme==='silk-road'&&r.terrain==='grassland')tex=t.rp>.38?0:1;
      if(patterns) {
        ctx.save();const p=project3(0,0,z);
        ctx.transform(.917,-.043,.105,.799,p.x,p.y);
        ctx.translate(r.column*23+r.row*11,r.row*17);
        const density=(tex===6||tex===7)? .39:.72;
        ctx.scale(density,density);ctx.fillStyle=patterns[tex];ctx.globalAlpha=(tex===6||tex===7)?.48:.47;ctx.fillRect(-720,-570,4500,3280);ctx.restore();
      }
      // Local face normals model the changing light on each raised parcel.
      for(let i=0;i<t.world.length;i++) {
        const j=(i+1)%t.world.length,[ax,ay]=t.world[i],[bx,by]=t.world[j];
        const u=[ax-r.x,ay-r.y,heightAt(ax,ay)-z],v=[bx-r.x,by-r.y,heightAt(bx,by)-z];
        const nx=u[1]*v[2]-u[2]*v[1],ny=u[2]*v[0]-u[0]*v[2],nz=u[0]*v[1]-u[1]*v[0];
        const slope=(nx*.67+ny*.75)/(Math.abs(nz)+1), alpha=Math.min(.18,Math.abs(slope)*.48);
        if(alpha>.006) paint(ctx,[t.mid,screen[i],screen[j]],slope>0?'rgba(36,62,56,'+alpha+')':'rgba(255,241,190,'+alpha+')');
      }
      if(r.nationColor) {
        ctx.globalAlpha=.085;paint(ctx,screen,r.nationColor);ctx.globalAlpha=1;
      }
      for(let i=0;i<35;i++) {
        const x=r.x+(rand()-.5)*150,y=r.y+(rand()-.5)*116,p=project(x,y);
        ctx.fillStyle=i%3?'rgba(239,230,180,.46)':'rgba(61,67,45,.34)';
        ctx.fillRect(p.x,p.y,rand()*1.4+.45,.52);
      }
      if(r.terrain==='terrace'||(theme==='mexico'&&tex===7)||(['plain','grassland','riverbank'].includes(r.terrain)&&t.rp>.74)){
        const corner=r.polygon[5],cx=r.x+(corner[0]-r.x)*.62,cy=r.y+(corner[1]-r.y)*.62;
        for(let j=0;j<6;j++) {
          const d=j*1.7;
          line(ctx,[project(cx-8,cy+d),project(cx+2,cy-2+d),project(cx+12,cy-2.6+d)],j%2?'rgba(151,133,77,.64)':'rgba(232,208,133,.68)',1.1);
        }
      }
      ctx.restore();
      paint(ctx,screen,null,'rgba(68,76,48,.58)',1.18);
      for(const edge of t.runs.filter(e=>e.coast)) line(ctx,edge.world.map(([x,y])=>project(x,y)),shade(c.dust,.25),1.3);
    }
    compass(ctx,c);
  }
  function paintDetail(ctx) {
    ctx.lineCap='round';ctx.lineJoin='round';
    for (const b of map.barriers||[]) {
      if(b.kind!=='river'||!b.points?.length)continue;
      const points=b.points.map(([x,y])=>project(x,y)),rng=random(map.id+b.from+b.to);
      const bank=[],left=[],right=[];
      const side=points[0],end=points.at(-1),dx=end.x-side.x,dy=end.y-side.y,len=Math.hypot(dx,dy)||1,nx=-dy/len,ny=dx/len;
      for(let i=0;i<=44;i++){
        const t=i/44, u=t*(points.length-1), j=Math.min(points.length-2,Math.floor(u)), f=u-j;
        const meander=Math.sin(t*16.1)*2.2+Math.sin(t*29)*1.2;
        const x=points[j].x+(points[j+1].x-points[j].x)*f+nx*meander,y=points[j].y+(points[j+1].y-points[j].y)*f+ny*meander;
        const width=(1.8+Math.sin(t*7)*.60+rng()*.42)*Math.min(1,.12+t*8,.12+(1-t)*9);
        left.push({x:x+nx*width,y:y+ny*width});right.push({x:x-nx*width,y:y-ny*width});bank.push({x,y});
      }
      const river=theme==='silk-road'?'#639196':mix(c.sea,'#4c95a2',.45);
      paint(ctx,[...left,...right.reverse()],river,shade(river,-.26),.7);
      line(ctx,bank.slice(4,-4),'rgba(191,226,204,.67)',.85);
    }
    for(const {r,at} of routes.values()) finishRoute(ctx,r,at);
    for(const m of scenery) m.drawShadow(ctx);
    for(const m of scenery) m.draw(ctx);
    // The geometry is static for this match. The transparent detail layer
    // now owns its pixels, allowing all mesh vertices to be collected.
    scenery.length=0;
  }
  function layer(draw) {
    const s=scale(), buffer=canvas(Math.round(WIDTH*s),Math.round(HEIGHT*s));
    const ctx=buffer.getContext('2d');
    ctx.scale(s,s);ctx.lineJoin='round';draw(ctx);
    return buffer;
  }
  function swap(ctx,bitmap) {ctx.drawImage(bitmap,0,0,WIDTH,HEIGHT);}
  function draw(ctx,options={}) {
    const colors=options.colors || {};
    const colorOf=id=>colors instanceof Map? colors.get(id):colors[id];
    const sig=land.map(t=>colorOf(t.r.id)||'-').join('|');
    if(!base)base=layer(paintGround);
    if(!detail)detail=layer(paintDetail);
    if(!final||lastOwners!==sig) {
      if(!final)final=canvas(base.width,base.height);
      const target=final.getContext('2d'),s=final.width/WIDTH;
      target.setTransform(s,0,0,s,0,0);swap(target,base);
      target.lineJoin='round';
      for(const t of land) {
        const tone=colorOf(t.r.id);
        if(!tone)continue;
        target.save();path(target,t.screen);target.clip();
        target.globalAlpha=.33;paint(target,t.screen,tone);
        target.globalAlpha=.92;paint(target,t.screen,null,tone,5.2);
        target.globalAlpha=.96;paint(target,t.screen,null,'rgba(53,62,44,.7)',.8);
        target.restore();
      }
      swap(target,detail);lastOwners=sig;
    }
    swap(ctx,final);
    const reachable=options.reachable;
    const live=reachable ? new Set(reachable):new Set();
    const marked=[...live].map(id=>[id,'rgba(249,229,160,.85)',1.6]);
    for(const [id,color,w] of [[options.hover,'#f6e6b6',2],[options.origin,'#fff0a5',3],[options.selected,'#fff4af',2.8]]) if(id)marked.push([id,color,w]);
    ctx.save();ctx.lineJoin='round';
    for(const [id,color,w] of marked) {
      const t=regions.get(id);if(t) {
        paint(ctx,t.screen,null,'rgba(35,51,48,.78)',w+1.6);
        paint(ctx,t.screen,null,color,w);
      }
    }
    ctx.restore();
  }
  return {width:WIDTH,height:HEIGHT,ready,draw,project,heightAt,routePoint,
    center:id=>regions.get(id)?.center||null,
    polygon:id=>regions.get(id)?.screen.map(p=>[p.x,p.y])||[],
    hitTest(x,y) {
      for(let i=land.length-1;i>=0;i--) if(inside(x,y,land[i].screen))return land[i].r.id;
      return null;
    },
    destroy(){alive=false;base=detail=final=null;},
  };
}
