import test from "node:test";
import assert from "node:assert/strict";
import { adjustEyeHeight, adjustTrailMovement, controlOptions, joystickVector, movementVector, predatorBearing,
  stickLook, swipeLook, threatEdges } from "./hearthmouse-kingdom-controls.mjs";
import { foodLoad } from "./hearthmouse-survival-core.mjs";

const makeEngine = () => ({
  snapshot:{phase:"foraging"}, yaw:0,pitch:0,playerPosition:{x:0,z:0}, cats:[],
  keys:new Set(),touch:{moveX:0,moveY:0},survivalMovement:foodLoad(null),
});
const near = (a,b) => assert.ok(Math.abs(a-b)<1e-8,a+" ≉ "+b);

test("bearings match a camera facing negative Z, clockwise turns and overhead threats",()=>{
  for (let i=0;i<8;i++) {
    const theta=i*Math.PI/4;
    assert.equal(predatorBearing(Math.sin(theta),0,-Math.cos(theta),0),i);
    assert.equal(predatorBearing(Math.sin(theta),0,-Math.cos(theta),-Math.PI/2),(i+6)&7);
  }
  assert.equal(predatorBearing(.45,2,.2,Math.PI),8);
});
test("simultaneous nearby hunters keep independent edges, nest and tunnels clear stale warnings",()=>{
  const e=makeEngine();
  const cat=(x,z)=>({rig:{root:{position:{x,z}}}});
  e.cats=[cat(-2,0),cat(7,.2),cat(0,2)];
  e.__regionalHunters={active:{x:1,z:0,phase:"strike"}};
  const out=threatEdges(e);
  assert.deepEqual([...out.keys()].filter(i=>out[i]),[2,4,6]);
  assert.equal(out[2],1);
  e.cats[0].state="chase"; e.cats[0].targetId="player";
  assert.ok(threatEdges(e,out)[6]>.6);
  e.cats[0].pouncePhase="windup";
  assert.equal(threatEdges(e,out)[6],1);
  e.cats[0].targetId="pip";
  assert.ok(threatEdges(e,out)[6]<.6);
  e.insideNest=()=>true;
  assert.ok(threatEdges(e,out).every(n=>n===0));
  e.insideNest=()=>false; e.__livingHouse={playerTunnelTransit:true};
  assert.ok(threatEdges(e,out).every(n=>n===0));
  e.__livingHouse=null;e.__giantCampaign={mode:"exploration"};
  assert.ok(threatEdges(e,out).every(n=>n===0));
});
test("settings reject corrupt values and independently scale swipe, stick and pitch",()=>{
  const o=controlOptions({horizontal:"fast",vertical:10000,still:1,ring:-5});
  assert.equal(o.horizontal,250); assert.equal(o.vertical,300);
  assert.equal(o.still,false); assert.equal(o.ring,75);
  const e=makeEngine(),s=controlOptions();
  swipeLook(e,s,390*.38,0,390);
  near(e.yaw,-Math.PI); near(e.pitch,0);
  swipeLook(e,s,0,300,390);
  near(e.pitch,-1.05);
  const e2=makeEngine();
  for(let i=0;i<60;i++) stickLook(e2,s,{x:1,y:0},1/60);
  near(e2.yaw,-2.55*2.5);
  stickLook(e2,s,{x:0,y:-1},.1);
  near(e2.pitch,.2752);
});
test("thumbstick dead zone, stealth cap, run and diagonal normalization",()=>{
  assert.deepEqual(movementVector(joystickVector(1,0,40),"Run"),{moveX:0,moveY:0});
  const small=joystickVector(4,0,40);
  assert.ok(movementVector(small,"Auto").moveX>.11);
  assert.equal(movementVector(small,"Run").moveX,1);
  const v=joystickVector(80,-80,40),d=movementVector(v,"Auto");
  near(Math.hypot(d.moveX,d.moveY),1);
  const sneak=movementVector(v,"Sneak");
  near(Math.hypot(sneak.moveX,sneak.moveY),.11+.89*.37);
});
test("running drains stamina, walking refills it, touch turns faster without mutating shared food loads",()=>{
  const e=makeEngine(),s={energy:1};
  e.keys.add("KeyW"); e.keys.add("ShiftLeft");
  for(let i=0;i<248;i++) { e.survivalMovement=foodLoad(null);adjustTrailMovement(e,s,1/30); }
  near(s.energy,0); near(e.survivalMovement.speed,.68); near(foodLoad(null).speed,1);
  e.keys.clear();s.move={};e.touch.moveY=-.55;
  for(let i=0;i<160;i++) { e.survivalMovement=foodLoad({value:5});adjustTrailMovement(e,s,1/30); }
  near(s.energy,1); near(e.survivalMovement.speed,.63);
  near(e.survivalMovement.turn*e.survivalMovement.acceleration,.55*.51*2.2);
  e.touch.moveY=1; e.__giantCampaign={mode:"exploration"};
  adjustTrailMovement(e,s,1/30); near(s.energy,1);
});
test("the camera respects a low shelf and regains full eye height after leaving a tunnel",()=>{
  const e = makeEngine(), t = {groundEye:.066, elevation:.4, candidates:[
    {minX:-1,maxX:1,minZ:-1,maxZ:1,minY:.48},
  ]};
  e.__survival={traversal:t};
  adjustEyeHeight(e,1/60);
  near(t.groundEye,.048);
  e.__livingHouse={playerTunnelTransit:true};
  t.candidates.length=0;t.groundEye=.052;
  adjustEyeHeight(e,1/60); near(t.groundEye,.052);
  e.__livingHouse.playerTunnelTransit=null;
  for(let i=0;i<8;i++) adjustEyeHeight(e,1/60);
  near(t.groundEye,.066);
});

test("sweeps and pounces warn before commitment without leaking through tunnels",()=>{
  const e=makeEngine(), out=new Float32Array(9), commits=new Uint8Array(9);
  const cat={targetId:"player",state:"chase",rig:{root:{position:{x:1,z:0}}},__pawSweep:{phase:"windup"}};
  e.cats.push(cat);
  threatEdges(e,out,commits);
  assert.equal(out[2],1); assert.equal(commits[2],0);
  cat.__pawSweep.phase="flight";
  threatEdges(e,out,commits);
  assert.equal(commits[2],1);
  cat.__pawSweep.phase="none"; cat.pouncePhase="windup"; cat.__physicalPounce={locked:true};
  threatEdges(e,out,commits);
  assert.equal(commits[2],1);
  e.__livingHouse={playerTunnelTransit:{}};
  threatEdges(e,out,commits);
  assert.ok(out.every(v=>!v) && commits.every(v=>!v));
});

test("the owl warns at lock, while stealth, search and flying silk have distinct signals",()=>{
  const e=makeEngine(), out=new Float32Array(9), commits=new Uint8Array(9);
  const h={species:"owl",x:0,y:1.9,z:0,phase:"circle",locked:false};
  e.__regionalHunters={active:h};
  threatEdges(e,out,commits);
  assert.ok(out[8]>.6 && out[8]<1); assert.equal(commits[8],0);
  h.phase="strike"; threatEdges(e,out,commits);
  assert.equal(out[8],1); assert.equal(commits[8],0);
  h.locked=true; threatEdges(e,out,commits);
  assert.equal(commits[8],1);
  Object.assign(h,{species:"spider",x:-2,y:.08,phase:"alert",sneaking:true,locked:false});
  threatEdges(e,out,commits);
  assert.ok(out[6]>0 && out[6]<.6 && !commits[8]);
  h.spool=.35;
  threatEdges(e,out,commits);
  assert.equal(out[6],1); assert.equal(commits[6],0);
  h.spool=0; h.shot={x:0,z:-1,y:.1};
  threatEdges(e,out,commits);
  assert.equal(out[0],1); assert.equal(commits[0],1);
});
