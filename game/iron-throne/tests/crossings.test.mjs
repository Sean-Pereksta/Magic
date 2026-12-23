import assert from 'node:assert/strict';
import test from 'node:test';
import { drawCrossings } from '../crossings.mjs';
import { edgePort } from '../geography-art.mjs';
import { riverKind } from '../geography.mjs';
import { roadNetwork } from '../roads.mjs';

const tile=(q,r)=>({id:q+','+r,q,r,terrain:'forest',road:true});
const center=tile(0,0), west=tile(-1,0), east=tile(1,0), north=tile(0,-1), south=tile(0,1);
const tiles=Object.fromEntries([center,west,east,north,south].map(t=>[t.id,t]));
const pixel=t=>({x:25*Math.sqrt(3)*(t.q+t.r/2),y:37.5*t.r});
const road=(from,to,level=1,points=[pixel(from),pixel(to)])=>({from,to,level,points});
function render(mask,roads,{zoom=4,tile=center}={}) {
  const centers=[],angles=[],inks=new Set();
  let state=0;
  const c={
    save(){state++;},restore(){state--;},
    translate(x,y){centers.push({x,y});}, rotate(angle){angles.push(angle);},
    beginPath(){},closePath(){},fill(){inks.add(this.fillStyle);},stroke(){inks.add(this.strokeStyle);},
    moveTo(x,y){assert.ok(Number.isFinite(x)&&Number.isFinite(y));},
    lineTo(x,y){this.moveTo(x,y);},fillRect(x,y,w,h){this.moveTo(x,y);this.moveTo(w,h);}
  };
  const graph=new Map([[tile.id,{hasRiver:!!mask,riverMask:mask,kind:riverKind(mask)}]]);
  drawCrossings(c,tiles,graph,[tile],pixel,roads,zoom);
  assert.equal(state,0,'balanced canvas state');
  return {centers,angles,inks};
}

test('a continuous road crossing a river at the joint between tiles gets one aligned bridge',()=>{
  const roads=[road(west,center),road(center,east)];
  const before=structuredClone(roads);
  const {centers,angles,inks}=render(18,roads);
  assert.equal(centers.length,1);
  assert.ok(Math.hypot(centers[0].x,centers[0].y)<1e-6);
  assert.ok(Math.abs(Math.sin(angles[0]))<1e-6);
  assert.ok(inks.size>=6,'visible boards, beams and post caps');
  assert.deepEqual(roads,before);
  assert.equal(render(18,[road(east,center),road(center,west)]).centers.length,1);
  assert.equal(render(18,roads,{zoom:.4}).centers.length,1);
});

test('slanted crossing follows the road bearing and stone needs upgrades on both sides',()=>{
  const wood=render(9,[road(north,center),road(center,south)]);
  const stone=render(9,[road(north,center,2),road(center,south,2)]);
  const partial=render(9,[road(north,center,2),road(center,south)]);
  assert.ok(Math.abs(Math.sin(wood.angles[0]-Math.PI/3))<1e-6);
  assert.deepEqual(wood.inks,partial.inks);
  assert.notDeepEqual(wood.inks,stone.inks);
  assert.deepEqual(stone.centers,wood.centers);
});

test('a road over the bowed channel meets its actual curved midpoint',()=>{
  const [ax,ay]=edgePort(1),[bx,by]=edgePort(2);
  const midpoint={x:(ax+bx)*.25625,y:(ay+by)*.25625};
  const route=road(center,south,1,[{x:0,y:0},{x:0,y:3},{x:0,y:6},{x:0,y:9},{x:0,y:12},{x:0,y:15},{x:0,y:18}]);
  const {centers,angles}=render(6,[route]);
  assert.equal(centers.length,1);
  assert.ok(Math.hypot(centers[0].x-midpoint.x,centers[0].y-midpoint.y)<1e-5);
  assert.ok(Math.abs(Math.cos(angles[0]))<1e-6);
});

test('a river fork gets one bridge on dry footings, never along its tributary',()=>{
  const roads=[road(north,center),road(center,south)];
  assert.equal(render(13,roads).centers.length,1);
  assert.equal(render(11,roads).centers.length,0);
});

test('actual meandering approach roads distinguish crossings from parallel travel',()=>{
  for (const [q,r] of [[0,0],[0,23],[0,34],[1,32],[2,29],[4,5]]) {
    const visible=[tile(q-1,r),tile(q,r),tile(q+1,r)];
    const board=Object.fromEntries(visible.map(t=>[t.id,t]));
    const {roads}=roadNetwork(board,visible,pixel);
    // Translate the same points back to this test's graph at the origin.
    const p=pixel(visible[1]);
    const translated=roads.map((r,i)=>road(i?center:west,i?east:center,1,
      r.points.map(v=>({x:v.x-p.x,y:v.y-p.y}))));
    assert.equal(render(18,translated).centers.length,1);
    assert.equal(render(36,translated).centers.length,1);
    assert.equal(render(9,translated).centers.length,0);
  }
});

test('dry, hidden, parallel, dead-end and river-following roads have no false spans',()=>{
  const across=[road(west,center),road(center,east)];
  assert.equal(render(0,across).centers.length,0);
  assert.equal(render(18,across,{tile:{...center,fog:'unknown'}}).centers.length,0);
  assert.equal(render(9,across).centers.length,0);
  assert.equal(render(18,[road(west,center)]).centers.length,0);
  assert.equal(render(18,[road(west,center),road(center,south)]).centers.length,0);
  assert.equal(render(6,across).centers.length,0);
  assert.equal(render(9,[road(west,east,1,[{x:-15,y:1},{x:0,y:0},{x:15,y:-1}])]).centers.length,0);
  assert.equal(render(1,[road(north,center),road(center,south)]).centers.length,0);
});
