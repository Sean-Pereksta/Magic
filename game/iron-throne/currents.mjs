import { maskEdges, neighborId } from './geography.mjs';
import { streamBed } from './geography-art.mjs';

// Sample the painted channels once per shape. Local paths always start at
// the first port and run to the second port, or to the centre of a fork.
const linesByShape=new Map();
export function riverLines(mask,variant=0){
  const key=mask*4+variant;
  if(!linesByShape.has(key)){
    const lines=[];
    streamBed(mask,variant,lines);
    linesByShape.set(key,lines);
  }
  return linesByShape.get(key);
}

// A shared tile edge is one vertex. Working backwards from each sea outlet
// lets a bend, tributary and downstream channel agree on the phase of a ripple
// even when the outlet lies far beyond the current viewport.
function build(tiles,geography,pixel){
  const nodes=new Map(),channels=[],outlets=[];
  function vertex(key,point){
    if(!nodes.has(key))nodes.set(key,{key,point,links:[],distance:Infinity});
    return nodes.get(key);
  }
  for(const [id,g] of geography){
    const tile=tiles[id];
    if(!tile||!g.hasRiver||!g.riverMask||tile.terrain==='water')continue;
    const {x,y}=pixel(tile),variant=(Math.round(x)+Math.round(y*2))&3;
    const edges=maskEdges(g.riverMask);
    function port(edge,point){
      const other=neighborId(tile,edge);
      const node=vertex(id<other?id+'|'+other:other+'|'+id,point);
      if(g.mouthMask&(1<<edge)){
        node.edge=edge;
        outlets.push(node);
      }
      return node;
    }
    riverLines(g.riverMask,variant).forEach((line,i)=>{
      const points=line.map(([dx,dy])=>({x:x+dx,y:y+dy}));
      const a=port(edges[i],points[0]);
      const b=edges.length===2?port(edges[1],points.at(-1)):vertex(id,points.at(-1));
      let length=0;
      for(let j=1;j<points.length;j++){
        length+=Math.hypot(points[j].x-points[j-1].x,points[j].y-points[j-1].y);
      }
      a.links.push({next:b,length});b.links.push({next:a,length});
      channels.push({a,b,points,length,id});
    });
  }
  function measure(queue){
    for(const node of queue)node.distance=0;
    for(let i=0;i<queue.length;i++){
      const node=queue[i];
      for(const {next,length} of node.links){
        const distance=node.distance+length;
        if(distance>=next.distance)continue;
        next.distance=distance;
        queue.push(next);
      }
    }
  }
  measure(outlets);
  // Inland and partially explored streams can have no known coast. Prefer
  // the southernmost endpoint, as in the legacy outlet search.
  const inland=[...nodes.values()].filter(n=>!Number.isFinite(n.distance));
  inland.sort((a,b)=>a.links.length-b.links.length||b.point.y-a.point.y||a.point.x-b.point.x);
  for(const node of inland)if(!Number.isFinite(node.distance))measure([node]);

  const runs=new Map();
  for(const {a,b,points,length,id} of channels){
    const reverse=a.distance<b.distance||a.distance===b.distance&&a.key<b.key;
    const end=reverse?a:b;
    if(reverse)points.reverse();
    if(!runs.has(id))runs.set(id,[]);
    // With lineDashOffset = offset - elapsed * speed, the pattern flows
    // downstream and reaches phase zero at the mouth.
    runs.get(id).push({tileId:id,points,length,offset:-end.distance-length,
      mouth:end.edge!==undefined,edge:end.edge});
  }
  return runs;
}

const networks=new WeakMap();
export function riverCurrents(tiles,geography,visible,pixel){
  let network=networks.get(geography);
  if(!network||network.pixel!==pixel){
    network={pixel,runs:build(tiles,geography,pixel)};
    networks.set(geography,network);
  }
  const visibleRuns=[];
  for(const tile of visible){
    const runs=network.runs.get(tile.id);
    if(runs&&tile.fog!=='unknown'&&tile.terrain!=='water')visibleRuns.push(...runs);
  }
  return visibleRuns;
}
