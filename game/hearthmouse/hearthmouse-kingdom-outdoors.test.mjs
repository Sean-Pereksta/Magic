import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { buildGiantHouse, PLANS } from "./hearthmouse-giant-house.mjs";
import { buildTraversal, moveTraversingPlayer, startContextClimb, advanceTraversal } from "./hearthmouse-survival-traversal.mjs";
import { connectedByFloor } from "./hearthmouse-navigation.mjs";
import { outdoorGrassCover, outdoorGatheringSites, syncOakOutpost } from "./hearthmouse-kingdom-outdoors.mjs";

const {I,world}=bundledRuntime();
const routes=["Oak bark","Oak fork","Irrigation channel","Potting bench","Wire shelf","Porch canopy","Copper gutter"];
function move(e,state,dx,dz) {
  e.playerVelocity.set(dx,0,dz);
  e.time+=.02;
  moveTraversingPlayer(e,state,I,e.playerVelocity.clone().multiplyScalar(.02));
  startContextClimb(e,state);
  advanceTraversal(e,state,.02);
}
function overlaps(c,x,z,pad) {
  return c.minX<x+pad && c.maxX>x-pad && c.minZ<z+pad && c.maxZ>z-pad && c.active!==false;
}

test("concealment follows the grass footprint at mouse height only",()=>{
  assert.equal(outdoorGrassCover(-6.5,.06,7.92),true);
  assert.equal(outdoorGrassCover(-6.5,.36,7.92),false);
  assert.equal(outdoorGrassCover(-3.48,0,7.65),true);
  assert.equal(outdoorGrassCover(-3.48,0,10.7),false);
  assert.equal(outdoorGrassCover(4.61,0,7.92),false);
});

for(const layout of PLANS.keys()) test("outdoor climbs and goods stay accessible in house "+(layout+1),()=>{
  const e={world:world(new I.Group()),playerPosition:new I.Vector3(),playerVelocity:new I.Vector3(),
    keys:new Set(),time:1,emitNoise(){}};
  const home=buildGiantHouse(e,I,layout);
  const solids=e.world.giantSolids;
  e.__giantHouse=home;
  assert.equal(home.outpost.visible,false);
  e.kingdom={rooms:["oak"]};
  syncOakOutpost(e);
  assert.equal(home.outpost.visible,true);
  e.kingdom={rooms:[]};
  syncOakOutpost(e);
  assert.equal(home.outpost.visible,false);

  const sites=outdoorGatheringSites(layout);
  assert.equal(new Set(sites.map(s=>s.item)).size,13);
  for(const {area,x,y,z,item} of sites) {
    const near=solids.filter(c=>overlaps(c,x,z,.055));
    assert.ok(!near.some(c=>c.maxY>y+.005 && c.minY<y+.11),area+" blocked "+item);
    if(y>0) assert.ok(near.some(c=>overlaps(c,x,z,0)&&Math.abs(c.maxY-y)<.002),area+" floating "+item);
  }
  for(const label of routes){
    const r=home.routes.find(route=>route.label===label);
    assert.ok(r,label);
    const t=buildTraversal(e,I),state={traversal:t};
    e.playerPosition.copy(r.start);
    e.onGround=true;
    t.elevation=e.playerElevation=r.base;
    e.verticalVelocity=0;
    for(let i=0;i<190;i++){
      move(e,state,r.direction,r.dirZ);
      if(!t.climb && Math.abs(t.elevation-r.top.y)<.001)break;
    }
    assert.ok(e.onGround&&Math.abs(t.elevation-r.top.y)<.001,label+" climb failed at "+t.elevation);
    if(label==="Copper gutter") {
      for(let i=0;i<290;i++) {
        move(e,state,1,0);
        assert.ok(t.elevation>2.84,"gap in gutter");
      }
      assert.ok(e.playerPosition.x>-1.8,"dormer blocked");
    }
    if(label==="Irrigation channel"){
      for(let i=0;i<432;i++) {
        move(e,state,0,-1);
        assert.equal(t.elevation,4.8,"gap in channel");
      }
      assert.ok(e.playerPosition.z<-3,"irrigation walkway blocked");
    }
  }
  // Herding in from the house must not force an automatic climb through
  // the mouth of the hollow or prevent a courier from reaching any cache.
  const entrance={x:-8.55,z:6.84};
  for(const site of sites.filter(s=>!s.y)){
    assert.ok(connectedByFloor(entrance,site,.055,e.world.colliders,"mouse"),site.item+" inaccessible");
  }
  const t=buildTraversal(e,I);
  e.playerPosition.set(-1.26,.025,11.33);
  e.onGround=true;
  e.verticalVelocity=e.playerElevation=0;
  for(let i=0;i<54;i++)move(e,{traversal:t},0,1);
  assert.ok(e.playerPosition.z>12.38 && e.playerElevation===0 && !t.climb);

  // Approach both chained routes from ground level. Each climb must end
  // over a physical landing from which the next approach is possible.
  for(const [x,z,dx,dz,target] of [[-7.42,8.24,0,-1,2.85],[-.59,11.81,-1,0,.94]]) {
    const climb=buildTraversal(e,I);
    e.playerPosition.set(x,.025,z);
    e.playerElevation=0;
    e.onGround=true;
    for(let i=0;i<270&&climb.elevation!==target;i++) move(e,{traversal:climb},dx,dz);
    assert.equal(climb.elevation,target);
    if(target===.94) {
      for(let i=0;i<55&&e.playerPosition.x>-1.695;i++)move(e,{traversal:climb},-1,0);
      for(let i=0;i<110&&climb.elevation<1.9;i++) move(e,{traversal:climb},1,0);
      assert.equal(climb.elevation,1.902);
    }
  }
  const perch=solids.find(c=>c.name==="Owl perch");
  assert.ok(overlaps(perch,-1.26,11.3,0));
  assert.ok(!solids.some(c=>overlaps(c,-1.26,11.3,.145)&&c.maxY>1.91&&c.minY<2.33));
  const hollow=sites.find(s=>s.item==="acorn");
  assert.ok(I.lineClear(new I.Vector3(-1.26,.025,11.3),new I.Vector3(hollow.x,.025,hollow.z),.055,e.world.colliders,"mouse"));
  for(const name of ["kingdom-orchard","kingdom-meadows","kingdom-glasshouse"]){
    const node=home.root.getObjectByName(name);
    assert.ok(node?.isMesh);
    assert.ok(node.geometry.index.count<24000);
    assert.ok(Number.isFinite(node.geometry.boundingSphere.radius));
  }
});
