import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { buildGiantHouse, PLANS } from "./hearthmouse-giant-house.mjs";
import { installFloorNavigation } from "./hearthmouse-navigation.mjs";
import { installRoomSafetyGuard } from "./hearthmouse-room-safety.mjs";
import { installMousePathingGuard } from "./hearthmouse-mouse-pathing-guard.mjs";

const { I, world } = bundledRuntime();
installFloorNavigation(I);
const v=(x,z)=>new I.Vector3(x,0,z);
const wall=(minX,maxX,minZ,maxZ)=>({minX,maxX,minZ,maxZ,active:true});

// Check all the waypoints including the attachment from the actor's actual
// position. Keep the original engine's collision test as an independent oracle.
function route(list, from, to, agent="cat") {
  const r=agent==="cat" ? .205 : .055;
  const result=I.pathfind(from,to,r,list,agent);
  assert.equal(result.reachedGoal,I.connectedByFloor(from,to,r,list,agent));
  let last=from;
  for(const point of result.path){
    assert.ok(I.lineClear(last,point,r,list,agent),`crossed a wall at ${point.x},${point.z}`);
    last=point;
  }
  if(result.reachedGoal){
    assert.deepEqual(last,to);
    assert.notEqual(last,to);
    assert.equal(result.remainingDistance,0);
  } else assert.ok(result.remainingDistance>0);
  return result;
}

test("changing a gate, its position, or its species mask invalidates floor connectivity",()=>{
  const gate=wall(-.002,.002,-1,1);
  const list=[wall(-.002,.002,-20,-1),wall(-.002,.002,1,20),gate];
  const from=v(-3,-2),to=v(3,1);
  for(const actor of ["mouse","cat"]){
    const result=route(list,from,to,actor);
    assert.equal(result.reachedGoal,false);
    assert.ok(result.path.length && result.path.every(p=>p.x<0));
    gate.active=false;
    assert.ok(route(list,from,to,actor).reachedGoal);
    gate.active=true;
  }
  gate.catOnly=true;
  assert.equal(route(list,from,to,"cat").reachedGoal,false);
  assert.ok(route(list,from,to,"mouse").reachedGoal);
  gate.minX=6;gate.maxX=6.1;
  assert.ok(route(list,from,to).reachedGoal);
  list[2]=wall(-.01,.01,-1,1);
  assert.equal(route(list,from,to).reachedGoal,false);
});

test("paths around staggered barriers keep the correct radius and do not cut diagonal corners",()=>{
  const boxes=[wall(-1,-.9,-17,2.1),wall(1,1.1,-1.2,15),wall(3,3.1,-17,2.1)];
  for(const agent of ["cat","mouse"]){
    const first=route(boxes,v(-2,0),v(4,1),agent);
    assert.ok(first.reachedGoal && first.path.length>=4);
    const back=route(boxes,v(4,1),v(-2,0),agent);
    assert.ok(back.reachedGoal);
    assert.deepEqual(first.path.at(-1),v(4,1));
    // A door cut only wide enough for a mouse.
    const slit=[wall(-.02,.02,-20,-.15),wall(-.02,.02,.15,20)];
    assert.equal(route(slit,v(-1,-1),v(1,1),agent).reachedGoal,agent==="mouse");
  }
});

test("the pantry lane past the fridge and the nest return stay reachable in every layout",()=>{
  for(const layout of PLANS.keys()){
    const w=world(new I.Group());
    buildGiantHouse({world:w},I,layout);
    w.colliders.find(c=>c.name==="locked-laundry-door").active=false;
    w.colliders.find(c=>c.name==="north-baseboard-east").active=false;
    w.colliders.find(c=>c.name==="north-wall-east").active=false;
    w.colliders.push(wall(-6.95,3.875,-6.48,-6.28),wall(5.125,10.48,-6.48,-6.28));
    assert.ok(route(w.colliders,v(10.25,4.05),w.patrolPoints[0]).reachedGoal);
    assert.ok(route(w.colliders,v(4.5,-6.02),w.patrolPoints[0]).reachedGoal);
    assert.ok(route(w.colliders,v(8.2,2.3),w.nestDeposit,"mouse").reachedGoal);
    assert.equal(route(w.colliders,v(8.2,2.3),w.nestDeposit,"cat").reachedGoal,false);
  }
});

test("periodic safety checks use reachability labels, recovering only disconnected cats",()=>{
  class Engine {
    createCats(){}
    updateCatPatrol(){}
  }
  Engine.prototype.__nightCatPressureGuardInstalled=true;
  const api={Engine,Vector3:I.Vector3,pathfind:I.pathfind};
  installRoomSafetyGuard(api);
  api.pathfind=()=>assert.fail("patrol validation must not request any A* paths");
  const engine=new Engine();
  const gate=wall(0,.01,-20,20);
  gate.active=false;
  engine.world={colliders:[gate],patrolPoints:[v(3,-3),v(3,3)]};
  const position=v(-1,0);
  const cat={rig:{root:{position}}};
  engine.cats=[cat];
  for(let i=0;i<8;i++){
    engine.time=i*3;
    engine.updateCatPatrol(cat,.016);
    assert.equal(position.x,-1);
  }
  gate.active=true;
  engine.time=30;
  engine.updateCatPatrol(cat,.016);
  assert.equal(position.x,3);
});

test("a stuck mouse probes at most two alternate starts per retry and rotates through them",()=>{
  const attempts=[];
  class Engine {
    planMousePath(m){ attempts.push(m.rig.root.position.clone());m.path=[]; }
    followMousePath(){}
  }
  Engine.prototype.__colonyExpansionInstalled=true;
  installMousePathingGuard({Engine,Vector3:I.Vector3,lineClear:()=>true});
  const engine=new Engine(), start=v(0,0);
  engine.world={colliders:[],nestDeposit:v(3,0)};
  const mouse={rig:{root:{position:start}},task:"returning"};
  for(let i=0;i<2;i++){
    engine.time=i;
    engine.planMousePath(mouse);
    assert.equal(attempts.length,(i+1)*3);
    assert.deepEqual(start,v(0,0));
  }
  assert.notDeepEqual(attempts[1],attempts[4]);
});

test("a horizontal way around the hall wall leaves clearance under interpolation",()=>{
  // With a .055 radius and .16 cell size, z=-6.225 lands exactly tangent
  // to this panel. Lerp can round such a tangent back inside the wall.
  const list=[wall(-6.95,-2,-10,-6.28)];
  const result=route(list,v(-1.75,-6.6),v(-7.2,-6.6),"mouse");
  assert.ok(result.reachedGoal);
  assert.ok(result.path.some(p=>p.z > -6.225+1e-6));
});
