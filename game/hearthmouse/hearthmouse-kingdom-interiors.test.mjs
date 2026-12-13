import assert from "node:assert/strict";
import test from "node:test";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { installExpansionSightGuard } from "./hearthmouse-expansion-startup-guard.mjs";
import { installEnginePatches } from "./hearthmouse-expansion-core.mjs";
import { installBackroomDecor } from "./hearthmouse-backroom-decor.mjs";
import { clearExpandedDoorwayFloorboards } from "./hearthmouse-doorway-baseboard-fix.mjs";
import { buildGiantHouse, PLANS } from "./hearthmouse-giant-house.mjs";
import { ROOM_LAYOUTS } from "./hearthmouse-circulation-layout.mjs";
import { connectedByFloor } from "./hearthmouse-navigation.mjs";
import { buildTraversal, advanceTraversal, moveTraversingPlayer, startContextClimb, pointSupported, isMousePassThroughCollider } from "./hearthmouse-survival-traversal.mjs";
import { interiorGatheringSites } from "./hearthmouse-kingdom-interiors.mjs";

const { I,world }=bundledRuntime();
function house(layout) {
  const original=globalThis.window;
  globalThis.window={HearthmouseInternals:I};
  try{
    const e=Object.assign(Object.create(I.Engine.prototype),{
      scene:new I.Group(),snapshot:{night:12,population:4},time:1,
      mice:[],cats:[],foods:[],playerPosition:new I.Vector3(-4,.025,2),
      playerVelocity:new I.Vector3(),playerView:new I.Group(),playerElevation:0,
      keys:new Set(),isTouchOnlyDevice:()=>false,emitNoise(){},observePlayerHabit(){},
    });
    e.world=world(e.scene);
    installExpansionSightGuard(e,I);
    installEnginePatches(I);
    e.chooseNightEvent(1);
    e.__expansion.campaignSeed=1337;
    e.chooseNightEvent(12);
    installBackroomDecor(e,I);
    clearExpandedDoorwayFloorboards(e);
    e.home=buildGiantHouse(e,I,layout);
    return e;
  }finally{globalThis.window=original;}
}

function step(e,state,dx,dz) {
  e.playerVelocity.set(dx,0,dz);
  e.time+=.02;
  moveTraversingPlayer(e,state,I,e.playerVelocity.clone().multiplyScalar(.02));
  startContextClimb(e,state);
  advanceTraversal(e,state,.02);
}

test("indoor finds, geometry and contextual climbs in all five houses",()=>{
  const failures=new Set();
  const expected=new Set(ROOM_LAYOUTS.map(r=>r.id).filter(id=>id!=="backyard").concat("attic"));
  for(const layout of PLANS.keys()){
    const e=house(layout), {giantSolids,colliders,nestDeposit}=e.world;
    const finds=interiorGatheringSites(layout);
    assert.deepEqual(new Set(finds.map(p=>p.room)),expected);
    const floorRooms=new Set(finds.filter(s=>!s.y).map(s=>s.room));
    for(const room of expected){
      if(room!=="attic")assert.ok(floorRooms.has(room),"No dispatch point in "+room);
      const mesh=e.home.root.getObjectByName("kingdom-interior-"+room);
      assert.ok(mesh);
      const g=mesh.geometry;
      assert.ok(g.boundingSphere.radius>0&&g.boundingSphere.radius<9);
      assert.ok(g.index.count/3<6000,room+" "+g.index.count/3);
      for(const a of Object.values(g.attributes))assert.ok(a.array.every(Number.isFinite),room);
    }
    for(const p of finds) {
      const label=p.area+" · "+p.item;
      if(p.y&&!giantSolids.some(c=>pointSupported(p,c,p.y))) failures.add("Unsupported "+label);
      if(!p.y&&!connectedByFloor(nestDeposit,p,.055,colliders,"mouse"))failures.add("Unreachable "+label);
      for(const c of giantSolids){
        if(c.active===false||isMousePassThroughCollider(c))continue;
        if(c.maxY>p.y+.01 && c.minY<p.y+.106 && p.x>c.minX-.055&&p.x<c.maxX+.055&&p.z>c.minZ-.055&&p.z<c.maxZ+.055)
          failures.add(label+" in "+c.name);
      }
    }
    const t=buildTraversal(e,I),state={traversal:t};
    for(const route of e.home.routes.filter(r=>r.interior)) {
      if(!route.base&&!connectedByFloor(nestDeposit,route.start,.055,colliders,"mouse"))
        failures.add("Unreachable "+route.label+" "+route.start.x);
      e.playerPosition.copy(route.start);
      e.onGround=true;e.verticalVelocity=0;
      Object.assign(t,{elevation:route.base,nextEntry:0,climb:null,hang:null});
      for(let i=0;i<150;i++) {
        step(e,state,route.direction,route.dirZ);
        if(!t.climb) break;
      }
      if(t.elevation!==route.top.y)failures.add("Climb "+route.label+" x "+route.start.x+" z "+route.start.z+" to "+t.elevation);
    }
    // Cross the lintel, both ways. A mouse cannot fall into the cat patrol below.
    for(const side of [-1,1]){
      e.playerPosition.set(.35*side,.025,-2.46);
      t.elevation=1.42;
      for(const [steps,dx,dz] of [[123,0,1],[35,-side,0],[119,0,-1]]) {
        for(let i=0;i<steps;i++)step(e,state,dx,dz);
        assert.equal(t.elevation,1.42);
      }
      assert.ok(e.playerPosition.z< -2.35&&e.playerPosition.x*side<0);
    }
  }
  assert.deepEqual([...failures],[]);
});
