import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import {
  HUNTERS, hunterCatchMessage, hunterForRoom, hunterPressure, installRegionalHunters,
} from "./hearthmouse-regional-hunters.mjs";
import { ROOM_LAYOUTS } from "./hearthmouse-circulation-layout.mjs";
import { buildGiantHouse, PLANS } from "./hearthmouse-giant-house.mjs";

const { I, world } = bundledRuntime();
const coords = { owl: [-5, 12.9, 0], snake: [4.2, -8.9, 0], spider: [-5, 0, 3.08], ferret: [12.6, 4.1, 0] };

class Engine {
  beginNight(night) {
    this.snapshot = {night,phase:"foraging",danger:0};
  }
  updateGame() {}
  playerCaught(h) {
    this.deathCatId=h.id; this.snapshot.phase="dying";
  }
  updateDying() { this.camera.position.y=.03; }
  restartNight() { this.snapshot.phase="foraging"; }
  dispose() {}
}

installRegionalHunters({...I,Engine});

function encounter(species, night=12, mode="classic") {
  const [x,z,y]=coords[species];
  const e = Object.assign(new Engine(),{
    time:0, playerPosition:new I.Vector3(x,.025,z),playerVelocity:new I.Vector3(),
    playerElevation:y,camera:{position:new I.Vector3()},scene:new I.Group(),
    world:{colliders:[]},onGround:true,__giantCampaign:{mode},
  });
  e.beginNight(night);
  function step(n=1) {
    for(let i=0;i<n;i++) {e.time+=.02; e.updateGame(.02);}
  }
  step();
  const h=e.__regionalHunters.active;
  assert.equal(h.species,species);
  Object.assign(h,{x:x-.9,z,phase:"patrol",progress:0});
  function until(phase,frames=125) {
    for(let j=0;j<frames;j++) {
      if (h.phase===phase) return;
      step();
    }
    assert.fail(species+" did not enter "+phase+" from "+h.phase);
  }
  return {e,h,step,until};
}

test("new territory opens through night twelve, with separate difficulty and endless pressure",()=>{
  const rooms=[...ROOM_LAYOUTS.map(r=>r.id),"attic","greenhouse"];
  const count=n=>rooms.filter(r=>hunterForRoom(r,n)).length;
  assert.equal(count(1),1);
  for (let n=2;n<=12;n++)assert.ok(count(n)>count(n-1));
  assert.equal(count(12),rooms.length-2);
  assert.equal(hunterForRoom("living",100),null);
  assert.equal(hunterForRoom("kitchen",100),null);
  const pressure=(night,difficulty,mode="classic")=>hunterPressure({snapshot:{night},catDifficulty:difficulty,__giantCampaign:{mode}});
  assert.ok(pressure(1,"gentle")<pressure(1,"standard"));
  assert.ok(pressure(12,"standard")<pressure(19,"standard","endless"));
  assert.ok(pressure(12,"gentle","hardcore")>pressure(12,"hard"));
  assert.ok(pressure(12,"nightmare","builder")<pressure(12,"standard"));
  assert.equal(pressure(100,"hard"),pressure(10000,"hard"));
});

test("all hunters telegraph, strike and catch a stationary mouse at physical contact",()=>{
  for(const species of Object.keys(HUNTERS)){
    const {e,h,step,until}=encounter(species);
    step(20);
    assert.equal(h.phase,"alert");
    until("windup");
    assert.ok(h.duration>=.29);
    until("strike");
    assert.equal(e.snapshot.phase,"foraging");
    step(60);
    assert.equal(e.snapshot.phase,"dying",species);
    assert.equal(e.deathCatId,h.id);
    assert.ok(hunterCatchMessage(e).includes(h.type.name));
    e.updateDying(.2);
    assert.ok(e.camera.position.y>e.playerElevation);
    e.snapshot.phase="caught";
    e.restartNight();
    assert.equal(hunterCatchMessage(e),null);
    assert.equal(e.__regionalHunters.active,null);
    assert.ok(!h.rig.root.visible);
    e.dispose();
    assert.equal(e.scene.children.length,0);
  }
});

test("all four commit to a dodgeable heading and cannot catch through a wall",()=>{
  for(const species of Object.keys(HUNTERS)){
    for(const cover of [true,false]) {
      const {e,h,step,until}=encounter(species);
      until("windup");
      const p=e.playerPosition;
      if(cover)h.solids.push({minX:p.x-.26,maxX:p.x-.22,minZ:p.z-2,maxZ:p.z+2,minY:0,maxY:6});
      else p.z-=.85;
      until("recover");
      assert.equal(e.snapshot.phase,"foraging",species);
      if(cover)assert.ok(h.x<=p.x-.26);
      step(3);
      assert.equal(e.snapshot.phase,"foraging");
      e.dispose();
    }
  }
});

test("a low snake strike passes below a jump, a spider vault reaches a high mouse, and late ferrets double back",()=>{
  const snake=encounter("snake");
  snake.until("strike");
  snake.e.playerElevation=.28;
  snake.until("recover");
  assert.equal(snake.e.snapshot.phase,"foraging");
  const spider=encounter("spider");
  spider.e.playerElevation+=.65;
  spider.until("strike");
  spider.step(30);
  assert.equal(spider.e.snapshot.phase,"dying");
  for(const n of [5,12]){
    const {e,h,until}=encounter("ferret",n);
    until("windup"); e.playerPosition.z+=.4;
    until("recover");
    assert.equal(h.chain,n===12);
    assert.equal(h.duration<.4,n===12);
  }
});

test("exploration is nonlethal, journals pause attacks, and entering a tunnel removes the threat",()=>{
  const {e,h,step,until}=encounter("ferret",12,"exploration");
  until("windup");
  const progress=h.progress;
  e.__giantJournal={open:true}; step(80);
  assert.equal(h.progress,progress);
  e.__giantJournal.open=false;step(175);
  assert.equal(e.snapshot.phase,"foraging");
  e.__livingHouse={playerTunnelTransit:{}};
  step();
  assert.equal(e.__regionalHunters.active,null);
  assert.ok(!h.rig.root.visible);
  e.__livingHouse.playerTunnelTransit=null;step();
  assert.ok(h.grace>.5);
  e.playerPosition.set(-6.6,.025,3.75);
  step();
  assert.equal(e.__regionalHunters.active,null);
});

test("every house retains valid patrol stops and reuses four regional rigs",()=>{
  const e = Object.assign(new Engine(),{scene:new I.Group(),__giantCampaign:{}});
  for(const layout of PLANS.keys()){
    e.world=world(new I.Group());
    buildGiantHouse(e,I,layout);
    e.beginNight(12);
    const {rooms,rigs}=e.__regionalHunters;
    assert.equal(rooms.size,16);
    assert.equal(rigs.size,4);
    assert.equal(e.scene.children.length,4);
    for(const h of rooms.values()) {
      assert.ok(h.points.length>1&&h.points.length<=25);
      assert.equal(h.rig,rigs.get(h.species));
    }
  }
  e.dispose();
});

test("late predators intercept straight runs but cannot home in after the warning",()=>{
  for(const species of Object.keys(HUNTERS))for(const swerve of [false,true]){
    const {e,h,step,until}=encounter(species);
    e.playerVelocity.z=-1.31;
    until("windup");
    const {endX,endZ}=h;
    if(swerve)e.playerVelocity.z=1.31;
    for(let i=0;i<110&&e.snapshot.phase==="foraging"&&h.phase!=="recover";i++){
      e.playerPosition.z+=e.playerVelocity.z*.02;
      step();
      assert.equal(h.endX,endX);
      assert.equal(h.endZ,endZ);
    }
    assert.equal(e.snapshot.phase,swerve?"foraging":"dying",species);
    e.dispose();
  }
});
