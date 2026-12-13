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

test("slow grass crossings hide from a distant owl, running alerts it and built cover blocks a committed dive",()=>{
  const {e,h,step,until}=encounter("owl");
  e.playerPosition.set(-6.55,.025,7.97);
  Object.assign(h,{x:-3.7,z:7.97});
  step(5);
  assert.equal(h.phase,"patrol");
  assert.equal(h.rig.shadow.visible,true);
  assert.ok(h.rig.shadow.scale.x>1);
  e.playerVelocity.z=1;
  step();
  assert.equal(h.phase,"alert");
  e.playerVelocity.z=0;
  e.playerPosition.set(-5,.025,7.97);
  until("strike");
  e.underShelter=()=>true;
  until("recover");
  assert.equal(e.snapshot.phase,"foraging");
  e.dispose();
});

test("every house has reachable silk sites with a shared spider rig and distinct indoor tactics",()=>{
  const e=Object.assign(new Engine(),{scene:new I.Group(),__giantCampaign:{}});
  for(const layout of PLANS.keys()){
    e.world=world(new I.Group());
    buildGiantHouse(e,I,layout);
    e.beginNight(12);
    const {rooms}=e.__regionalHunters;
    const attic=rooms.get("attic"),study=rooms.get("study"),basement=rooms.get("basement");
    assert.equal(attic.type.name,"Jumping spider");
    assert.equal(study.type.name,"House spider");
    assert.equal(basement.type.name,"Huntsman spider");
    assert.ok(basement.type.speed>attic.type.speed);
    assert.ok(study.type.detect<attic.type.detect);
    for(const h of rooms.values()) if(h.species==="spider") {
      assert.equal(h.rig,attic.rig);
      assert.ok(h.site?.rise>=.25,h.room);
      assert.ok(!h.solids.some(b=>b.active!==false && b.maxY>h.floor && (b.minY??0)<h.floor+.11 &&
        b.minX<h.site.wx+.055 && b.maxX>h.site.wx-.055 && b.minZ<h.site.wz+.055 && b.maxZ>h.site.wz-.055));
    }
  }
  e.dispose();
});

function silkEncounter(speed) {
  const {e,step}=encounter("spider");
  e.world.colliders=[
    {minX:-5.13,maxX:-4.91,minY:0,maxY:2.95,minZ:-10.73,maxZ:-6.38},
    {minX:-6.22,maxX:-5.13,minY:.98,maxY:1.09,minZ:-10.73,maxZ:-6.38},
  ];
  e.beginNight(12);
  const h=e.__regionalHunters.rooms.get("study"),{wx,wz}=h.site;
  e.playerPosition.set(wx,.025,wz);
  e.playerElevation=0;
  e.playerVelocity.z=speed;
  e.silk=0;
  e.collectWebSilk=count=>{e.silk+=count;return true;};
  step();
  assert.equal(h,e.__regionalHunters.active);
  return {e,h,step};
}

test("webs trap and alert on a run, allow a struggle and award silk once to careful mice",()=>{
  const {e,h,step}=silkEncounter(1.2);
  assert.ok(h.stuck>0);
  assert.equal(h.phase,"alert");
  const progress=h.progress;
  e.burrowDialog={open:true};
  step(150);
  assert.equal(h.progress,progress);
  e.burrowDialog.open=false;
  h.grace=3;
  step(46);
  assert.ok(h.cleared);
  assert.equal(e.silk,0);
  assert.equal(e.__regionalHunters.web.root.parent,null);
  e.dispose();
  const quiet=silkEncounter(.32);
  const web=quiet.e.__regionalHunters.web;
  assert.ok(web.root.parent);
  const mesh=web.root.children[0];
  assert.ok(mesh.geometry.attributes.normal.array.every(Number.isFinite));
  quiet.step(24);
  assert.equal(quiet.e.silk,2);
  assert.equal(web.root.parent,null);
  quiet.e.dispose();
  assert.equal(quiet.e.scene.children.length,0);
});

test("wall patrol reaches a shelf underside and releases a drop attack from the actual climbing height",()=>{
  const {e,h,step}=silkEncounter(0);
  e.playerPosition.set(-9.82,.025,-9.4);
  Object.assign(h,{phase:"patrol",x:h.site.x,z:h.site.z,steerTime:0});
  step(88);
  assert.ok(h.site.overhang>0);
  assert.equal(h.tilt,-Math.PI);
  assert.ok(h.y>h.floor+.6);
  e.playerPosition.set(h.site.wx,.025,h.site.wz);
  step();
  assert.equal(h.phase,"windup");
  assert.equal(h.startY,h.y);
  step(60);
  assert.equal(e.snapshot.phase,"dying");
  assert.match(hunterCatchMessage(e),/House spider/);
  e.dispose();
});
