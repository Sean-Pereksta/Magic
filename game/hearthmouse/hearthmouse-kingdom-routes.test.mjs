import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { installFloorNavigation } from "./hearthmouse-navigation.mjs";
import { installEnginePatches } from "./hearthmouse-expansion-core.mjs";
import { buildGiantHouse, PLANS } from "./hearthmouse-giant-house.mjs";
import { installLivingHouse, tunnelTransitPoint } from "./hearthmouse-living-house.mjs";
import { buildTraversal, moveTraversingPlayer, startContextClimb, advanceTraversal } from "./hearthmouse-survival-traversal.mjs";
import { SITES, syncRoutes, updateRoutePreview, disposeRoutes } from "./hearthmouse-kingdom-routes.mjs";

const { I, world } = bundledRuntime();
const all = SITES.map(s=>s.id);
// Keep the real room/door factories, movement, terrain, and tunnel updates.
const p = I.Engine.prototype;
p.beginNight = function(n){this.world.setNight(n);};
installEnginePatches(I);
installFloorNavigation(I);
Object.assign(p,{ __roomSafetyGuardInstalled:true, updatePlayer(){}, updateCamera(){}, updateGame(){}, emitNoise(){} });
assert.ok(installLivingHouse(I));

function setup(layout = 0, night = 12) {
  const e = Object.assign(Object.create(p),{world:world(new I.Group()),snapshot:{night, phase:"foraging"},
    mice:[],cats:[],keys:new Set(),time:1,playerPosition:new I.Vector3(),playerVelocity:new I.Vector3(),onGround:true,verticalVelocity:0});
  globalThis.window = { HearthmouseInternals:I };
  try { e.beginNight(night); } finally { delete globalThis.window; }
  e.__giantHouse=buildGiantHouse(e,I,layout);
  e.__survival={traversal:buildTraversal(e,I)};
  return e;
}
function step(e, dx, dz) {
  e.time+=.02;
  e.playerVelocity.set(dx,0,dz);
  moveTraversingPlayer(e,e.__survival,I,e.playerVelocity.clone().multiplyScalar(.02));
  startContextClimb(e,e.__survival);
  advanceTraversal(e,e.__survival,.02);
}

test("preview is visual only, the latch opens both doors and shelter has a finite footprint",()=>{
  const e=setup(0,1);
  const doors=e.__expansion.roomDoors.filter(d=>["patio-door","dining-door"].includes(d.id));
  assert.equal(doors.length,2);
  const n=e.world.giantSolids.length;
  syncRoutes(e,[],I);
  updateRoutePreview(e,"bridge");
  const bridge=e.world.root.getObjectByName("Suspended bridge");
  assert.ok(bridge.visible && bridge.material.transparent);
  assert.equal(e.world.giantSolids.length,n);
  assert.ok(doors.every(d=>d.collider.active));
  assert.equal(e.underShelter(-2.6,0,12.9),false);
  syncRoutes(e,all,I);
  assert.ok(bridge.visible && !bridge.material.transparent);
  assert.ok(e.underShelter(-2.6,.05,12.9));
  assert.ok(!e.underShelter(-2.6,.34,12.9));
  assert.ok(!e.underShelter(-2.6,.05,12.4));
  assert.ok(doors.every(d=>!d.collider.active && !d.mesh.visible && !e.world.occluders.includes(d.mesh)));
  assert.equal(e.__expansion.performanceManager.roomUnlocked("dining"),true);
  const full=e.world.giantSolids.length;
  e.world.setNight(1);
  syncRoutes(e,all,I);
  assert.ok(doors.every(d=>!d.collider.active));
  assert.equal(e.world.giantSolids.length,full);
  syncRoutes(e,[],I);
  assert.ok(doors.every(d=>d.collider.active));
  assert.equal(e.world.giantSolids.length,n);
  disposeRoutes(e);
  assert.ok(!bridge.parent);
});

test("all climbs and two-way crossings work on every plan",()=>{
  for (const layout of PLANS.keys()) {
    const e=setup(layout);
    syncRoutes(e,all,I);
    syncRoutes(e,all,I);
    const sites = [...SITES, ...SITES.filter(s=>s.link).map(s=>s.link.b)];
    for (const s of sites) {
      const destination = new I.Vector3(s.x,.025,s.z);
      const path = I.pathfind(e.world.mouseSpawn,destination,.055,e.world.colliders,"mouse");
      assert.ok(path.reachedGoal,"inaccessible site "+s.id+" in layout "+layout);
    }
    for (const s of SITES.filter(s=>s.climb)) {
      const t=e.__survival.traversal=buildTraversal(e,I);
      const routes=t.routes.filter(r=>r.id==="made-"+s.id);
      assert.equal(routes.length,1);
      const r=routes[0];
      e.playerPosition.copy(r.start);
      // Approach the hoist from under the old loft steps. The platform
      // must centre the basket before it reaches that low overhang.
      if (r.platform) e.playerPosition.z += .28;
      e.onGround=true;e.verticalVelocity=0;
      e.carriedFood=s.id==="lift"?{value:5}:null;
      for(let i=0;i<340;i++) {
        step(e,r.direction,r.dirZ);
        if(!t.climb && t.elevation===r.top.y)break;
      }
      assert.equal(t.elevation,r.top.y,s.id+" layout "+layout);
      assert.ok(e.onGround);
      if (r.platform) assert.equal(r.platform.position.y,0);
    }
    e.carriedFood=null;
    for(const s of SITES.filter(s=>s.span)){
      const [a,b]=s.span.map(name=>e.world.giantSolids.find(c=>c.name===name));
      for(const dir of [1,-1]){
        const t=e.__survival.traversal=buildTraversal(e,I);
        t.elevation=dir===1?a.maxY:b.maxY;
        e.playerPosition.set(s.x,.025,dir===1?a.maxZ-.14:b.minZ+.14);
        e.onGround=true;e.verticalVelocity=0;
        const done=()=>dir===1?e.playerPosition.z>b.minZ+.1:e.playerPosition.z<a.maxZ-.1;
        for(let i=0;i<200&&!done();i++) {
          step(e,0,dir);
          assert.ok(t.elevation>=Math.min(a.maxY,b.maxY)-.005);
        }
        assert.ok(done(),s.id+" layout "+layout+" dir "+dir);
        assert.equal(t.elevation,dir===1?b.maxY:a.maxY);
      }
    }
    disposeRoutes(e);
  }
});

test("players can enter both ends of each built link and helpers see the same destinations",()=>{
  const e=setup();
  syncRoutes(e,all,I);
  assert.equal(e.world.kingdomLinks.length,3);
  for (const {a,b,route} of e.world.kingdomLinks) {
    for (const [from,to] of [[a,b],[b,a]]) {
      const state=e.__livingHouse;
      assert.equal(state.linksByEntrance.get(from.id).target,to);
      e.time+=10;
      e.playerPosition.set(from.x,.025,from.z);
      e.playerVelocity.set(-from.normalX,0,-from.normalZ);
      e.updateGame(.02);
      assert.equal(state.playerTunnelTransit?.route.id,route.id);
      assert.ok(state.tunnelInteriors.get(route.id).visible);
      e.time+=4;
      e.updatePlayer(.02);
      assert.equal(state.playerTunnelTransit,null);
      const exit=tunnelTransitPoint(from,to,1);
      assert.equal(e.playerPosition.x,exit.x);
      assert.equal(e.playerPosition.z,exit.z);
      assert.ok(I.lineClear(e.playerPosition,e.playerPosition,.055,e.world.colliders,"mouse"));
    }
  }
  e.beginNight(12);
  syncRoutes(e,all,I);
  assert.equal(e.__livingHouse.linksByEntrance.size,6);
  syncRoutes(e,[],I);
  assert.equal(e.__livingHouse.linksByEntrance.size,0);
  assert.equal(e.__livingHouse.tunnelInteriors.size,0);
});
