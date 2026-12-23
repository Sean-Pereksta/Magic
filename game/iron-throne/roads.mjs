import { neighborId } from './geography.mjs';
import { buildingLevel } from './economy.mjs';

// World-space samples are shared by the road, bridge, planting and march passes.
// Never use campaign random numbers to draw the map.
const hash=(q,r)=>{let n=Math.imul(q+301,73856093)^Math.imul(r+593,19349663);return (n^(n>>>16))>>>0;};
export function roadNetwork(tiles,visible,anchor) {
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
      const n=Math.max(4,Math.ceil(len/2.8)),points=[];
      const bend=(gate?0:((seed%13)-6)*.53)*(level===1?1:.53);
      for(let i=0;i<=n;i++){
        const u=i/n,w=4*u*(1-u);
        const curve=w*(bend+((seed>>5)%9-4)*(.55-u)*1.3);
        const skirt=gate?w*(Math.abs(dx)>Math.abs(dy)?7:2.8):0;
        points.push({x:a.x+u*dx-dy*curve/len,y:a.y+u*dy+dx*curve/len+skirt});
      }
      const road={from,to,level,points,seed};
      roads.push(road);link(from.id,road);link(to.id,road);
    }
  }
  return {roads,byTile};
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
    }else points.push(anchor(t));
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

export function drawRoads(c,roads,zoom) {
  if(!roads.length)return;
  c.save();c.lineJoin='round';c.lineCap='round';
  // Draw a continuous bed before surfacing it, so no hard caps cut across forks.
  const ordinary=roads.filter(r=>r.level===1),high=roads.filter(r=>r.level>1);
  for(const group of [ordinary,high]){
    if(!group.length)continue;
    const w=group===high?4.25:3.05;
    if(zoom>=1.25){
      track(c,group,w+2.6,'#68491e27');
      track(c,group,w+1.25,'#88663876');
    }
    track(c,group,w+.45,'#a67e50');
  }
  if(ordinary.length)track(c,ordinary,2.72,'#e5c28a');
  if(high.length)track(c,high,3.86,'#d5c5a2');
  if(zoom>1.1){
    // Worn wheel tracks with an irregular grassy edge. Highways have stone joints.
    for(const road of roads){
      const {points,level,seed}=road;
      let rand=seed;
      const roll=()=>((rand=Math.imul(1664525,rand)+1013904223>>>0)>>>8)/16777216;
      for(let i=1;i<points.length;i++){
        const p=points[i-1],q=points[i],dx=q.x-p.x,dy=q.y-p.y;
        const length=Math.hypot(dx,dy)||1,x=-dy/length,y=dx/length;
        if(level>1){
          c.beginPath();c.moveTo(p.x-x*1.8,p.y-y*1.8);c.lineTo(p.x+x*1.8,p.y+y*1.8);
          c.strokeStyle='#6f583e77';c.lineWidth=.24;c.stroke();
        }else{
          for(const side of [-1,1]){
            const d=side*(.7+.15*roll());
            c.beginPath();c.moveTo(p.x+x*d,p.y+y*d);c.lineTo(q.x+x*d,q.y+y*d);
            c.strokeStyle=side===1?'#b581476e':'#fff1bd95';c.lineWidth=.38;c.stroke();
          }
        }
        if(zoom<2)continue;
        const side=roll()>.5?1:-1;
        for(let j=0;j<3;j++){
          const u=roll(),d=side*((level===1?1.1:1.9)+1.35*roll()),r=.11+.32*roll();
          c.beginPath();c.ellipse(p.x+u*dx+x*d,p.y+u*dy+y*d,r,r*.74,0,0,Math.PI*2);
          c.fillStyle=['#82673f99','#fcdf9fc9','#7e772da8','#fff1beab'][Math.floor(4*roll())];c.fill();
        }
      }
    }
  }
  c.restore();
}
