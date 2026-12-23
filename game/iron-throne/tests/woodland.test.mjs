import assert from 'node:assert/strict';
import test from 'node:test';
import { HEX_DIRECTIONS, maskEdges } from '../geography.mjs';
import { roadNetwork, routePoints } from '../roads.mjs';
import { planting, outcrop } from '../woodland.mjs';

const tile=(q,r,extra={})=>({id:q+','+r,q,r,terrain:'forest',road:true,...extra});
const center=t=>({x:25*Math.sqrt(3)*(t.q+t.r/2),y:37.5*t.r});
const board=tiles=>Object.fromEntries(tiles.map(t=>[t.id,t]));
const forest={ground:'forest'};
const near=(p,q)=>assert.ok(Math.hypot(p.x-q.x,p.y-q.y)<1e-8);

test('all six approaches share one road per edge and only upgrade when both ends qualify',()=>{
  const hub=tile(0,0,{levels:{road:2}});
  const ring=HEX_DIRECTIONS.map(([q,r],i)=>tile(q,r,{levels:{road:i%2+1}}));
  const visible=[hub,...ring], tiles=board(visible), before=structuredClone(tiles);
  const {roads,byTile}=roadNetwork(tiles,visible,center);
  assert.equal(roads.length,12); // Six spokes and six sides.
  assert.equal(byTile.get(hub.id).length,6);
  assert.equal(roads.filter(r=>r.level===2).length,3);
  const links=new Set();
  for(const road of roads){
    links.add([road.from.id,road.to.id].sort().join('/'));
    for(const t of [road.from,road.to])assert.ok(byTile.get(t.id).includes(road));
    near(road.points[0],center(road.from));
    near(road.points.at(-1),center(road.to));
  }
  assert.equal(links.size,roads.length);
  assert.deepEqual(tiles,before);
});

test('roads never reveal hidden connections, link open water or extend across a missing road',()=>{
  for(const blocked of [{fog:'unknown'},{terrain:'water'},{road:false}]){
    const visible=[tile(-1,0),tile(0,0,blocked),tile(1,0)];
    const {roads,byTile}=roadNetwork(board(visible),visible,center);
    assert.deepEqual(roads,[]);
    assert.equal(byTile.size,0);
  }
});

test('marching in either direction follows the same bends and gate, then leaves the road',()=>{
  const visible=[tile(-1,2),tile(0,2,{building:'city'}),tile(1,2),tile(2,2,{road:false})];
  const tiles=board(visible), ids=visible.map(t=>t.id);
  const gate=t=>t.building?{x:center(t).x+8,y:center(t).y+14}:center(t);
  const network=roadNetwork(tiles,visible,gate);
  const forward=routePoints(ids,tiles,network,gate);
  const reverse=routePoints([...ids].reverse(),tiles,network,gate);
  const [west,east]=network.roads;
  assert.deepEqual(forward,[...west.points,...east.points.slice(1),gate(visible[3])]);
  assert.equal(forward.length,reverse.length);
  forward.forEach((p,i)=>near(p,reverse.at(-1-i)));
  assert.deepEqual(routePoints([ids[0],...ids],tiles,network,gate),forward);
});

// Check the track between samples too. A clear set of point markers alone
// would not prevent a trunk from growing across the visible wagon track.
function distanceToSegment(p,a,b){
  const dx=b.x-a.x,dy=b.y-a.y;
  const t=Math.max(0,Math.min(1,((p.x-a.x)*dx+(p.y-a.y)*dy)/(dx*dx+dy*dy)));
  return Math.hypot(p.x-a.x-dx*t,p.y-a.y-dy*t);
}

test('forests keep trunks off the carriageway without clearing the whole tile',()=>{
  for(const [dq,dr] of HEX_DIRECTIONS){
    const t=tile(8,16), p=center(t);
    const visible=[tile(8-dq,16-dr),t,tile(8+dq,16+dr)];
    const {roads}=roadNetwork(board(visible),visible,center);
    const trees=planting(t,p,forest,roads,.77);
    assert.ok(trees.some(tree=>tree.id<12),'a stand of trees remains beside the road');
    assert.deepEqual(planting(t,p,forest,[...roads].reverse(),.77),trees);
    for(const tree of trees){
      assert.equal(tree.depth,tree.y);
      for(const road of roads)for(let i=1;i<road.points.length;i++)
        assert.ok(distanceToSegment(tree,road.points[i-1],road.points[i])>3);
    }
    const rock=outcrop(t,p,{ground:'hills'},roads);
    for(const road of roads)for(let i=1;i<road.points.length;i++)
      assert.ok(distanceToSegment(rock,road.points[i-1],road.points[i])>6);
  }
});

test('planting respects every wet edge on coasts, islands and straight river banks',()=>{
  const t=tile(7,13),p=center(t);
  for(let mask=1;mask<64;mask++){
    const trees=planting(t,p,{...forest,coastMask:mask},[],.77);
    if(maskEdges(mask).length===1)assert.ok(trees.length>0,'inland trees remain');
    for(const tree of trees)for(const side of maskEdges(mask)){
      const angle=side*Math.PI/3;
      assert.ok((tree.x-p.x)*Math.cos(angle)+(tree.y-p.y)*Math.sin(angle)<=8);
    }
  }
  for(let side=0;side<3;side++){
    const angle=side*Math.PI/3;
    const trees=planting(t,p,{...forest,hasRiver:true,riverMask:9<<side},[],.77);
    assert.ok(trees.length>0);
    for(const tree of trees)
      assert.ok(Math.abs((tree.y-p.y)*Math.cos(angle)-(tree.x-p.x)*Math.sin(angle))>=6.8);
  }
});

test('hidden, submerged, developed and construction tiles do not receive woodland sprites',()=>{
  for(const extra of [{fog:'unknown'},{building:'farm'},{project:{type:'lumber'}}]){
    const t=tile(2,3,extra);
    assert.deepEqual(planting(t,center(t),forest,[],1),[]);
  }
  const t=tile(3,4,{terrain:'water'});
  assert.deepEqual(planting(t,center(t),{ground:'water',hasRiver:true,riverMask:9},[],1),[]);
});
