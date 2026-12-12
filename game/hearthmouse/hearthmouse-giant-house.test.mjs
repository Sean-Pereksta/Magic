import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { buildGiantHouse, PLANS, floorPanels } from "./hearthmouse-giant-house.mjs";
import { buildTraversal, moveTraversingPlayer, startContextClimb, advanceTraversal, queueJump } from "./hearthmouse-survival-traversal.mjs";

const { I, world } = bundledRuntime();
const v=(x=0,z=0,y=.025)=>new I.Vector3(x,y,z);
function player(colliders) {
  const e={world:colliders?{colliders,root:new I.Group()}:world(new I.Group()),
    keys:new Set(),time:1,playerPosition:v(),playerVelocity:v(0,0,0),onGround:true,verticalVelocity:0,emitNoise(){}};
  return e;
}
function tick(e,t,dx=0,dz=0) {
  const state={traversal:t};
  e.playerVelocity.set(dx,0,dz);
  e.time+=.02;
  moveTraversingPlayer(e,state,I,e.playerVelocity.clone().multiplyScalar(.02));
  queueJump(e,t);
  startContextClimb(e,state);
  advanceTraversal(e,state,.02);
}

test("mouse climbs both interior stairs and the garden ivy across all house plans without teleporting",()=>{
  for(const layout of PLANS.keys()) {
    const e=player();
    buildGiantHouse(e,I,layout);
    for (const [x,z,dx,dz] of [[-5.26,5.19,1,0],[.78,3.06,1,0],[-1.55,10,0,-1]]) {
      const t=buildTraversal(e,I);
      e.playerPosition.set(x,.025,z);
      const visited=new Set();
      for(let i=0;i<540;i++) {
        const old=t.elevation;
        tick(e,t,dx,dz);
        assert.ok(Math.abs(old-t.elevation)<.065);
        if(t.climb)visited.add(t.climb.route.id);
        if(t.elevation>=3.08&&!t.climb)break;
      }
      assert.equal(visited.size,5);
      assert.equal(e.playerElevation,3.08);
      tick(e,t);
      assert.ok(e.onGround && t.elevation===3.08);
    }
  }
});

test("the attic ceiling has two actual openings with a continuous floor between them",()=>{
  const panels=floorPanels();
  const count=(x,z)=>panels.filter(([a,b,u,w])=>x>a&&x<b&&z>u&&z<w).length;
  assert.equal(count(-2.7,5.19),0);
  assert.equal(count(3.4,3.06),0);
  assert.equal(count(-1.25,5.19),1);
  assert.equal(count(4.6,3.06),1);
  assert.equal(count(1.1,-1.2),1);
});

const ledge={grippable:true,minX:.4,maxX:1.25,minY:0,maxY:.5,minZ:-1,maxZ:1};
test("a leap can catch a rim, wait, pull up or drop, while a heavy meal limits reach",()=>{
  for(const choice of ["pull","drop","heavy"]){
    const e=player([ledge]),t=buildTraversal(e,I);
    if(choice==="heavy")e.carriedFood={value:6};
    e.jumpQueued=true;
    for(let i=0;i<34&&!t.hang;i++)tick(e,t,1.2);
    if(choice==="heavy"){assert.equal(t.hang,null);assert.equal(t.elevation,0);continue;}
    assert.equal(t.motion,"hang");
    for(let i=0;i<15;i++)tick(e,t);
    assert.ok(t.hang);
    for(let i=0;i<25;i++)tick(e,t,choice==="pull"?1:-1);
    assert.equal(t.elevation,choice==="pull"?.5:0);
    assert.ok(e.onGround);
  }
});

test("an overhead board blocks a leap from below and supports a falling mouse from above",()=>{
  const e=player([{...ledge,minX:-1,minY:.235,maxY:.35}]);
  const t=buildTraversal(e,I);
  e.jumpQueued=true;
  for(let i=0;i<40;i++){tick(e,t);assert.ok(t.elevation<=.128);}
  t.elevation=1;e.onGround=false;
  for(let i=0;i<35;i++)tick(e,t);
  assert.equal(t.elevation,.35);
  assert.ok(e.onGround);
});

test("inflated pathfinding cells exactly match the flat list with open and closed doors", async()=>{
  const {SpatialGrid,rebuildStaticSpatialIndexes}=await import("./hearthmouse-expansion-core.mjs");
  const e=player(),door={minX:-.1,maxX:.1,minZ:-.85,maxZ:.85,active:true};
  e.world.colliders.push(door);
  const list=e.world.colliders, plain=[...list];
  rebuildStaticSpatialIndexes(e,{spatial:{colliders:new SpatialGrid(),occluders:new SpatialGrid(),shelters:new SpatialGrid()},scratch:{occluderFallbacks:[]}});
  assert.ok(list.groundIndex);
  for(const radius of [.055,.205,.32]){
    for(let i=0;i<300;i++){
      door.active=i%3!==0;
      const x=(i*1.073)%20-10,z=(i*2.21)%12-6,p=v(x,z),target=v(x+1,z-.5);
      const who=radius===.055?"mouse":"cat";
      assert.equal(I.lineClear(p,target,radius,list,who),I.lineClear(p,target,radius,plain,who));
    }
  }
  // A caller appending an unindexed obstacle must get the slower exact path.
  list.push({...door,active:true});
  assert.equal(I.lineClear(v(-1,0),v(1,0),.055,list,"mouse"),false);
});

test("both measuring boards are walkable in either direction across every layout",()=>{
  for(const layout of PLANS.keys()) {
    const e=player(), home=buildGiantHouse(e,I,layout);
    for(const [name, north, south] of [["Tailor’s rule",.54,.46],["Pastry board",.86,.91]]) {
      const c=home.raised.find(c=>c.name===name);
      assert.ok(c && !c.catLanding);
      for(const dir of [-1,1]){
        const t=buildTraversal(e,I);
        e.onGround=true; e.verticalVelocity=0;
        e.playerPosition.set((c.minX+c.maxX)/2,.025,dir>0?c.minZ-.18:c.maxZ+.18);
        t.elevation=dir>0?north:south;
        for(let i=0;i<195 && (dir>0?e.playerPosition.z<c.maxZ+.13:e.playerPosition.z>c.minZ-.13);i++){
          tick(e,t,0,dir);
          assert.ok(t.elevation>.4,name+" fall");
        }
        assert.equal(t.elevation,dir>0?south:north,name+" layout "+layout+" dir "+dir);
      }
    }
  }
});

test("gallery ladders, shelf returns and trellis have continuous, traversable surfaces",()=>{
  for(const layout of PLANS.keys()){
    const e=player(),home=buildGiantHouse(e,I,layout);
    for(const label of ["Clock gallery","Orchid walk","Garden trellis"]){
      const route=home.routes.find(r=>r.label===label&&r.collider.name===label&&r.kind!=="cord");
      assert.ok(route);
      const t=buildTraversal(e,I);t.elevation=route.base;
      e.playerPosition.copy(route.start);e.onGround=true;
      for(let i=0;i<160;i++){
        tick(e,t,route.direction,route.dirZ);
        if(!t.climb&&t.elevation===route.top.y)break;
      }
      assert.equal(t.elevation,route.top.y,label+" layout "+layout);
    }
    for(const c of home.raised.filter(c=>c.name==="Rafter return"||c.name==="Vine span")){
      const t=buildTraversal(e,I);t.elevation=c.maxY;
      const x=(c.minX+c.maxX)/2;
      e.playerPosition.set(x,.025,c.minZ-.12);
      e.onGround=true;
      for(let i=0;i<340&&e.playerPosition.z<c.maxZ+.12;i++){
        tick(e,t,0,1);assert.equal(t.elevation,c.maxY,c.name+" layout "+layout);
      }
      assert.ok(e.playerPosition.z>=c.maxZ+.12,c.name+" is blocked in layout "+layout);
    }
  }
});

test("a cat can get to the hall directly when the pantry shortcut is shut",()=>{
  const e=player();
  buildGiantHouse(e,I,0);
  const {colliders,patrolPoints}=e.world;
  // The built-in north wall is replaced by the expansion's doorway segments.
  const active=colliders.filter(c=>!["north-wall-east","north-baseboard-east"].includes(c.name));
  const door=v(-1.3,-6.18);
  assert.ok(I.lineClear(door,v(-1.3,-3.1),.205,active,"cat"));
  assert.ok(I.pathfind(door,patrolPoints[0],.205,active,"cat").reachedGoal);
});
