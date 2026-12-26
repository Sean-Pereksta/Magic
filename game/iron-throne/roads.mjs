import { joinStreets } from './junctions.mjs';
import { neighborId } from './geography.mjs';
import { buildingLevel } from './economy.mjs';

// World-space samples are shared by the road, bridge, planting and march passes.
// Never use campaign random numbers to draw the map.
const hash=(q,r)=>{let n=Math.imul(q+301,73856093)^Math.imul(r+593,19349663);return (n^(n>>>16))>>>0;};
export function roadNetwork(tiles,visible,anchor,clearings=null) {
  const roads=[],byTile=new Map();
  function link(id,road) {
    if(!byTile.has(id))byTile.set(id,[]);
    byTile.get(id).push(road);
  }
  for(const from of visible){
    if(!from.road||from.terrain==='water'||from.fog==='unknown')continue;
    for(let edge=0;edge<3;edge++){
      const to=tiles[neighborId(from,edge)];
      if(!to?.road||to.terrain==='water'||to.fog==='unknown')continue;
      const a=anchor(from),b=anchor(to);
      const dx=b.x-a.x,dy=b.y-a.y,len=Math.hypot(dx,dy);
      if(len<.1)continue;
      const seed=hash(from.q*3+edge,from.r);
      const gate=from.building==='city'||to.building==='city';
      const level=Math.min(buildingLevel(from,'road'),buildingLevel(to,'road'));
      const n=Math.max(8,Math.ceil(len/1.65)),points=[];
      const landing=!!(from.river||to.river);
      const bend=(gate?0:((seed%13)-6)*.53)*(level===1?1:.53);
      for(let i=0;i<=n;i++){
        const u=i/n,w=4*u*(1-u);
        const straight=landing?Math.min(1,((to.river?1-u:u)*1.92)**2):1;
        const curve=Math.min(1,len/23)*straight*w*(bend+((seed>>5)%9-4)*(.55-u)*1.3);
        const skirt=gate&&!a.quay&&!b.quay?straight*w*Math.min(len*.135,Math.abs(dx)>Math.abs(dy)?7:2.8):0;
        points.push({x:a.x+u*dx-dy*curve/len,y:a.y+u*dy+dx*curve/len+skirt});
      }
      const road={from,to,level,points,seed};
      roads.push(road);link(from.id,road);link(to.id,road);
    }
  }
  const aprons=new Map();
  const strokes=clearings?joinStreets(roads,byTile,clearings,anchor,aprons):roads;
  return {roads,byTile,strokes,aprons,verges:roadVerges(strokes)};
}

// Keep the same bend and the same road junction when marching in reverse.
export function routePoints(ids,tiles,network,anchor) {
  const points=[];
  let last;
  for(const id of ids){
    const t=tiles[id];if(!t||t===last)continue;
    const road=last&&network.byTile.get(id)?.find(r=>r.from===last||r.to===last);
    if(road){
      const line=road.points;
      if(road.from===last)for(let j=1;j<line.length;j++)points.push(line[j]);
      else for(let j=line.length-2;j>=0;j--)points.push(line[j]);
    }else points.push(network.aprons?.get(id)||anchor(t));
    last=t;
  }
  return points;
}

function track(c,roads,width,color){
  c.beginPath();
  for(const {points} of roads){
    c.moveTo(points[0].x,points[0].y);
    for(let i=1;i<points.length;i++)c.lineTo(points[i].x,points[i].y);
  }
  c.lineWidth=width;c.strokeStyle=color;c.stroke();
}

export function drawRoads(c,roads,zoom,paints) {
  if(!roads.length)return;
  c.save();c.lineJoin='round';c.lineCap='round';
  // Draw a continuous bed before surfacing it, so no hard caps cut across forks.
  const ordinary=roads.filter(r=>r.level===1),high=roads.filter(r=>r.level>1);
  for(const group of [ordinary,high]){
    if(!group.length)continue;
    const w=group===high?4.25:3.05;
    if(zoom>=1.25){
      track(c,group,w+3.41,'#704e2520');
      track(c,group,w+2.07,'#8866384c');
      track(c,group,w+1.32,'#9368388c');
    }
  }
  for(const group of [ordinary,high]){
    if(!group.length)continue;
    const w=group===high?4.25:3.05;
    track(c,group,w+.6,'#9c713e');
    track(c,group,w+.27,'#cb9b64');
  }
  if(ordinary.length)track(c,ordinary,2.8,'#e3b982');
  if(high.length)track(c,high,4.02,'#f6dbad');
  for(const {points,level} of roads){
    const a=points[0].apron?points[0]:points.at(-1),b=a.apron;
    if(!b)continue;
    const width=a.exit.width,road=level===1?3.05:4.25;
    if(!(width>road))continue;
    const length=Math.hypot(b.x-a.x,b.y-a.y)||1;
    const nx=(b.y-a.y)/length,ny=(a.x-b.x)/length;
    const slope=c.createLinearGradient(a.x,a.y,b.x,b.y);
    slope.addColorStop(0,'#ecd2a4');slope.addColorStop(1,level===1?'#e3b982':'#f6dbad');
    c.beginPath();
    const at=(t,r)=>[a.x+t*(b.x-a.x)+nx*r*.5,a.y+t*(b.y-a.y)+ny*r*.5];
    c.moveTo(...at(-.1,-width));
    c.lineTo(...at(-.1,width));
    c.bezierCurveTo(...at(.39,width*.93),...at(.57,road),...at(1,road));
    c.lineTo(...at(1,-road));
    c.bezierCurveTo(...at(.57,-road),...at(.39,-width*.93),...at(-.1,-width));
    c.closePath();c.lineWidth=.35;c.strokeStyle='#96683d';c.stroke();c.fillStyle=slope;c.fill();
    if(zoom>1&&paints?.[0]){
      c.fillStyle=paints[0];c.globalAlpha=.42;c.fill();c.globalAlpha=1;
    }
    if(zoom>2.5){
      c.save();c.clip();c.lineCap='round';c.lineWidth=.18;
      for(let i=0;i<4;i++){
        const t=.11*i;
        c.globalAlpha=.52-i*.11;
        c.beginPath();c.moveTo(...at(t,-width));c.lineTo(...at(t,width));
        for(let r=-width+(i%2)*.98;r<width;r+=2){
          c.moveTo(...at(t,r));c.lineTo(...at(t+.11,r+.14));
        }
        c.strokeStyle='#915828';c.stroke();
        c.translate(0,.14);c.strokeStyle='#ffedc8';c.stroke();c.translate(0,-.14);
      }
      c.restore();
    }
  }
  if(zoom>=1.1&&paints?.[0]){
    c.globalAlpha=.46;
    if(ordinary.length)track(c,ordinary,3.04,paints[0]);
    if(high.length)track(c,high,4.17,paints[0]);
    c.globalAlpha=1;
  }
  if(zoom>1.1){
    // Worn wheel tracks with an irregular grassy edge. Wider roads have a pale gravel bed.
    const forks=new Map();
    const key=p=>Math.round(p.x*10)+':'+Math.round(p.y*10);
    for(const {points} of roads)for(const p of [points[0],points.at(-1)]){
      forks.set(key(p),(forks.get(key(p))||0)+1);
    }
    for(const road of roads){
      const {points,level,seed}=road;
      const start=forks.get(key(points[0]))>1,end=forks.get(key(points.at(-1)))>1;
      let rand=seed;
      const roll=()=>((rand=Math.imul(1664525,rand)+1013904223>>>0)>>>8)/16777216;
      for(let i=1;i<points.length;i++){
        if(start&&i<=3||end&&i>=points.length-3)continue;
        const p=points[i-1],q=points[i],dx=q.x-p.x,dy=q.y-p.y;
        const length=Math.hypot(dx,dy)||1,x=-dy/length,y=dx/length;
        for(const side of [-1,1]){
          const d=side*((level>1?1.12:.62)+.14*roll());
          c.beginPath();c.moveTo(p.x+x*d,p.y+y*d);c.lineTo(q.x+x*d,q.y+y*d);
          c.strokeStyle=side===1?'#92562249':'#fff4ca78';c.lineWidth=.32;c.stroke();
          if(zoom<2)continue;
          const edge=side*((level>1?1.96:1.32)+roll()*.57);
          c.beginPath();c.moveTo(p.x+x*edge,p.y+y*edge);
          c.lineTo(q.x+x*(edge+roll()*.54),q.y+y*(edge+roll()*.54));
          c.strokeStyle=['#6a4b284c','#f8e1b493','#d6b17a81','#80562953'][Math.floor(roll()*4)];
          c.lineWidth=.23+roll()*.67;c.stroke();
        }
        if(zoom<2)continue;
        for(let j=0;j<4;j++){
          const side=roll()>.5?1:-1;
          const u=roll(),d=side*((level===1?.9:1.46)+1.41*roll()),r=.067+.212*roll();
          c.beginPath();c.ellipse(p.x+u*dx+x*d,p.y+u*dy+y*d,r,r*.74,0,0,Math.PI*2);
          c.fillStyle=['#82673f99','#fcdf9fc9','#7e772da8','#fff1beab'][Math.floor(4*roll())];c.fill();
        }
      }
    }
  }
  c.restore();
}

// Broad-phase in world cells, then continuous segment/ellipse distance. A
// road may bend into the next hex, so checking only the trunk's tile misses
// intersections at city approaches and under overhanging tree crowns.
export function roadVerges(strokes){
  const index=new Map(),grid=v=>Math.floor(v/24),key=(x,y)=>x*4096+y;
  for(const {level,points} of strokes){
    for(let i=1;i<points.length;i++){
      const a=points[i-1],b=points[i],r=level>1?3.3:2.52;
      const item={a,b,r};
      for(let u=grid(Math.min(a.x,b.x)-r);u<=grid(Math.max(a.x,b.x)+r);u++)
        for(let v=grid(Math.min(a.y,b.y)-r);v<=grid(Math.max(a.y,b.y)+r);v++){
          const k=key(u,v);if(!index.has(k))index.set(k,[]);
          index.get(k).push(item);
        }
    }
  }
  function overlaps(x,y,w,h){
    for(let u=grid(x-w);u<=grid(x+w);u++)for(let v=grid(y-h);v<=grid(y+h);v++){
      const entries=index.get(key(u,v));
      if(!entries)continue;
      for(const {a,b,r} of entries){
        const wx=w+r,wy=h+r,ax=(a.x-x)/wx,ay=(a.y-y)/wy;
        const dx=(b.x-a.x)/wx,dy=(b.y-a.y)/wy;
        const t=Math.min(1,Math.max(0,-(ax*dx+ay*dy)/(dx*dx+dy*dy||1)));
        if((ax+dx*t)**2+(ay+dy*t)**2<=1)return true;
      }
    }
    return false;
  }
  return {
    overlaps,
    fits(tree,pitch){
      const {x,y,size,id}=tree,h=size/pitch;
      const width=id===2?.24:id<12?.49:.38;
      return !overlaps(x,y-h*.2,size*width,h*.29)&&
        !overlaps(x,y-h*.63,size*width*.74,h*.49);
    }
  };
}
