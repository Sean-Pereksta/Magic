import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { batchStaticScenery } from "./hearthmouse-static-batching.mjs";
import { dressFurnishings } from "./hearthmouse-furnishings.mjs";

const { I, world, Raycaster } = bundledRuntime();
const scene = new I.Group(), engine = { scene, world:world(scene) };
const { root, occluders, colliders } = engine.world;
const originalScope = [occluders.slice(), colliders.slice()];
// The menu may already have baked a batch before the first actual night.
batchStaticScenery(engine,I);
dressFurnishings(engine,I);
batchStaticScenery(engine,I);
const furniture = room => root.getObjectByName("heirloom-furniture-"+room);

test("a night change neither duplicates the visible furniture nor removes the original sight boxes",()=>{
  dressFurnishings(engine,I);
  batchStaticScenery(engine,I);
  assert.equal(root.children.filter(n=>n.name.startsWith("heirloom-")).length,4);
  for(const name of ["sofa-base","coffee-table-top","chair-leg","cabinet-door-east-0","pantry-box-1","refrigerator"]){
    const original=root.getObjectByName(name);
    assert.equal(original.visible,false,name);
    assert.ok(!original.userData.__staticBatched,name);
    assert.ok(occluders.includes(original),name);
  }
  for(const [i,current] of [occluders,colliders].entries()){
    assert.equal(current.length,originalScope[i].length);
    assert.ok(current.every((item,k)=>item===originalScope[i][k]));
  }
});

test("walkable upholstery and counters end at their existing landing heights",()=>{
  const ray=new Raycaster();
  for(const [room,x,z,top] of [
    ["living",-3.72,3.32,.46], ["living",-8.55,-4.82,.44], ["living",-3.20,-.30,.54],
    ["kitchen",3.8,.75,.91], ["kitchen",2.78,-2.02,.86], ["kitchen",4.5,-3.52,.985],
  ]) {
    ray.set(new I.Vector3(x,2,z),new I.Vector3(0,-1,0));
    const hit=ray.intersectObject(furniture(room),false)[0];
    assert.ok(hit && Math.abs(hit.point.y-top)<.001, [room,x,z,hit?.point.y]);
  }
});

test("furniture and soft contacts fit two indexed draws per room with tight culling bounds",()=>{
  assert.equal(furniture("living").material,furniture("kitchen").material);
  for (const room of ["living","kitchen"]) {
    const groups=engine.world.__hearthmouseRoomGroups.get(room);
    assert.equal(groups.size,2);
    let triangles=0;
    for (const mesh of groups) {
      const g=mesh.geometry;
      triangles+=g.index.count/3;
      assert.ok(g.boundingSphere.radius>0 && g.boundingSphere.radius<8);
      assert.ok(g.index.array.every(i=>i<g.attributes.position.count));
      for(const attr of Object.values(g.attributes)) assert.ok(attr.array.every(Number.isFinite));
      if (mesh===furniture(room)) {
        assert.equal(g.attributes.color.itemSize,3);
        assert.ok(g.attributes.uv.array.every(v=>v>=0&&v<=1));
      } else {
        assert.equal(g.attributes.color.itemSize,4);
        assert.equal(mesh.material.depthWrite,false);
      }
    }
    assert.ok(triangles<8000);
  }
});
