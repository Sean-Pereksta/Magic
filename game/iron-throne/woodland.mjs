import { paintFrame } from './painted.mjs';
import { inland } from './shore.mjs';

// Plant in world coordinates. Lanes are sampled in the same space as the
// roads, with a wider clearing on the near bank to allow for canopy height.
function clearance(x,y,roads,riverMask){
  let d=1e4;
  for(const road of roads){
    for(const p of road.points){
      const dx=p.x-x,dy=p.y-y;
      d=Math.min(d,dx*dx+dy*dy);
    }
  }
  if(riverMask){
    for(let side=0;side<6;side++)if(riverMask&(1<<side)){
      const a=side*Math.PI/3,s=Math.sin(a),c=Math.cos(a);
      const u=Math.max(0,x*c+y*s);
      d=Math.min(d,(x-c*u)**2+(y-s*u)**2);
    }
  }
  return Math.sqrt(d);
}

export function planting(t,p,g,roads,pitch){
  const seed=(Math.imul(t.q+57,13371337)^Math.imul(t.r+7,1597334677))>>>0;
  let state=seed;
  const random=()=>((state=Math.imul(state,1664525)+1013904223>>>0)>>>8)/16777216;
  const forest=g.ground==='forest',river=g.hasRiver&&g.riverMask;
  if(t.building||t.project||t.fog==='unknown'||g.ground==='water'||g.ground==='desert')return [];
  if(!forest&&!roads.length&&!river)return [];
  // Work locally, so planting is independent of the viewport and tile iteration order.
  const lanes=roads.map(r=>({points:r.points.map(q=>({x:q.x-p.x,y:q.y-p.y}))}));
  const result=[],broad=seed%5<2;
  const edge=lanes.length>0||river;
  // Vary the density, with a little coppice and low brush along the verges.
  const columns=forest&&edge?5:4;
  for(let row=0;row<4;row++)for(let col=0;col<columns;col++){
    const x=40*((col+.5)/columns-.5)+(random()-.5)*6,y=10*(row-1.5)+(random()-.5)*6;
    if(Math.abs(x)*.577+Math.abs(y)>22||Math.abs(x)>19)continue;
    const index=Math.floor(4*random()),style=random(),height=random(),chance=random();
    const d=clearance(x,y,lanes,river);
    if(d<(river?8.1:3.7)||!forest&&(d>10||chance>.41))continue;
    if(g.coastMask){
      let wet=false;
      for(let i=0;i<6;i++)if(g.coastMask&(1<<i)){
        const side=i*Math.PI/3;
        if(x*Math.cos(side)+y*Math.sin(side)>8)wet=true;
      }
      if(wet)continue;
    }
    const bush=chance<(forest ? .095 : .7)||d<4.8;
    const id=bush?12+index:style<(broad ? .7 : .1)?4+index:
      style>.56&&forest&&d>7?8+index:[0,2,3,3][index];
    let size=bush?5+height*3.3:forest?12+height*8:8+height*5;
    // Test the projected crown separately from its trunk. Occasional tips
    // overlap the road while the wagon track remains readable between them.
    if(!bush&&(lanes.length||river)){
      const spread=(id===2 ? .13 : id===0||id===3 ? .26 : .38)*size;
      const atCrown=clearance(x,y-size*.58/pitch,lanes,river);
      if(atCrown<spread+(river?4.9:1.4)){
        size=Math.min(size,Math.max(6,d*pitch*(chance>.76?1.27:.92)));
      }
    }
    result.push({x:p.x+x,y:p.y+y,size,id,depth:p.y+y});
  }
  return result;
}

// Place the bulk of a rocky outcrop in the gap between road approaches.
export function outcrop(t,p,g,roads) {
  if(!roads.length&&!g.hasRiver)return null;
  const offset=inland(g.coastMask||0,4);
  let best=-Infinity,spot;
  for(let i=0;i<12;i++){
    const a=i*Math.PI/6,x=11*Math.cos(a),y=11*Math.sin(a);
    const distance=clearance(p.x+x,p.y+y,roads,0);
    const bank=g.hasRiver?clearance(x,y,[],g.riverMask):100;
    const score=Math.min(18,distance,bank)+.45*(offset.x*x+offset.y*y)/11-y*.16;
    if(score>best){best=score;spot={x:p.x+x,y:p.y+y,size:Math.min(27,Math.max(10,score*1.65))};}
  }
  return spot;
}

// Cache the sun shadow and the smaller, darker contact shadow with each
// species. This keeps the woodland pass to one draw per tree while panning.
const sprites=new WeakMap();
function treeSprite(img,id){
  if(!sprites.has(img))sprites.set(img,[]);
  const sheet=sprites.get(img);
  if(sheet[id])return sheet[id];
  const tile=document.createElement('canvas');tile.width=208;tile.height=192;
  const c=tile.getContext('2d'),w=img.width/4,h=img.height/4;
  c.translate(80,152);
  const cast=(x,y,width,height,color)=>{
    c.save();c.translate(x,y);c.rotate(.19);c.scale(width,height);
    const g=c.createRadialGradient(0,0,.04,0,0,1);
    g.addColorStop(0,color);g.addColorStop(.44,color+'a0');g.addColorStop(1,color+'00');
    c.fillStyle=g;c.globalAlpha=.64;c.fillRect(-1,-1,2,2);c.restore();
  };
  const width=id===2?34:id===0||id===3?55:67;
  cast(24,0,width,21,'#3c3818');
  cast(0,0,width*.83,14,'#26281b');
  c.drawImage(img,id%4*w+1,Math.floor(id/4)*h+1,w-2,h-2,-80,-150,160,160);
  return sheet[id]=tile;
}

export function paintTree(c,img,{x,y,size,id},pitch,art){
  if(art?.country&&id<12){
    const frame=id>=4&&id<8?'oak':id===2?'cypress':'pine';
    paintFrame(c,art,frame,x,y,size*(frame==='cypress'?.5:frame==='oak'?.88:1.01),pitch);
    return;
  }
  const unit=size/160;
  c.drawImage(treeSprite(img,id),x-80*unit,y-152*unit/pitch,208*unit,192*unit/pitch);
}
