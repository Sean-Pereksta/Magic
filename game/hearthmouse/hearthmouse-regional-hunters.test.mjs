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

function encounter(species, night=12, mode="classic", catDifficulty="standard") {
  const [x,z,y]=coords[species];
  const e = Object.assign(new Engine(),{
    time:0, catDifficulty, playerPosition:new I.Vector3(x,.025,z),playerVelocity:new I.Vector3(),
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
      if(cover) {
        const x=(h.x+p.x)/2;
        h.solids.push({minX:x-.02,maxX:x+.02,minZ:p.z-2,maxZ:p.z+2,minY:0,maxY:6});
      } else {
        if(species==="owl" || species==="spider") {
          for(let i=0;i<75 && !h.locked;i++) step();
          assert.ok(h.locked);
        }
        p.x+=Math.cos(h.yaw)*.85; p.z-=Math.sin(h.yaw)*.85;
      }
      until("recover");
      assert.equal(e.snapshot.phase,"foraging",species);
      if(cover)assert.ok(h.x<=h.solids[0].minX,species);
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

test("straight runs are intercepted, late swerves beat locked aim",()=>{
  for(const species of Object.keys(HUNTERS))for(const swerve of [false,true]){
    const {e,h,step,until}=encounter(species,12,"classic","hard");
    e.playerVelocity.z=-1.31;
    until("windup");
    let lock=null;
    for(let i=0;i<160&&e.snapshot.phase==="foraging"&&h.phase!=="recover";i++){
      if(!lock && (h.locked || species==="snake" || species==="ferret")) {
        lock=[h.endX,h.endZ];
        if(swerve) e.playerVelocity.z=1.31;
      }
      e.playerPosition.z+=e.playerVelocity.z*.02;
      step();
      if(lock) assert.deepEqual([h.endX,h.endZ],lock,species);
    }
    assert.ok(lock,species);
    assert.equal(e.snapshot.phase,swerve?"foraging":"dying",species);
    e.dispose();
  }
});

test("Hard spiders and owls correct an early turn and catch a moving mouse",()=>{
  for(const species of ["owl","spider"]){
    const {e,h,step,until}=encounter(species,12,"classic","hard");
    until("windup");
    const initial=h.endZ;
    e.playerVelocity.z=-1.82;
    for(let i=0;i<100 && e.snapshot.phase==="foraging";i++) {
      e.playerPosition.z-=1.82*.02;
      step();
    }
    assert.ok(h.endZ<initial-.6,species);
    assert.equal(e.snapshot.phase,"dying",species);
    e.dispose();
  }
});

test("the owl patrols without a sighting, circles the last exposed point, and abandons the search",()=>{
  for(const hide of ["bush","roof","woven shelter"]){
    const {e,h,step,until}=encounter("owl",1,"classic","hard");
    const p=e.playerPosition;
    p.set(-5.45,.025,10.64);
    if(hide!=="bush") p.set(-4,.025,10.64);
    if(hide==="roof") h.solids.push({minX:-4.45,maxX:-3.55,minZ:10.2,maxZ:11.1,minY:1.36,maxY:1.44});
    if(hide==="woven shelter") e.underShelter=x=>x>=-4.45 && x<=-3.55;
    Object.assign(h,{x:-7,z:10,phase:"patrol",memory:0,rest:0});
    const start=h.x;
    step(100);
    assert.equal(h.phase,"patrol",hide);
    assert.ok(Math.abs(h.x-start)>.4);
    const home=p.x;
    p.x=home-.61;
    until("alert");
    p.x=home;
    until("circle");
    const last=h.targetX;
    assert.equal(last,home-.61);
    const xs=[],zs=[];
    for(let i=0;i<220;i++) {
      p.x=home+.19*Math.sin(i/10);
      step();
      assert.equal(h.targetX,last);
      xs.push(h.x);zs.push(h.z);
    }
    assert.ok(Math.max(...xs)-Math.min(...xs)>2 && Math.max(...zs)-Math.min(...zs)>1.7);
    until("patrol");
    assert.equal(e.snapshot.phase,"foraging");
    p.x=home+.9;
    until("windup");
    e.dispose();
  }
});

test("an owl can reacquire during a circle and sweep past a missed dive",()=>{
  const {e,h,step,until}=encounter("owl",1,"classic","hard");
  e.playerPosition.set(-6,.025,10);
  Object.assign(h,{x:-8,z:10});
  until("alert");
  e.underShelter=()=>true;
  until("circle");
  step(40);
  e.underShelter=()=>false;
  until("strike");
  while(!h.locked)step();
  const dx=Math.sin(h.yaw),dz=Math.cos(h.yaw);
  e.playerPosition.x=h.endX+dx*.97;
  e.playerPosition.z=h.endZ+dz*.97;
  for(let i=0;i<80 && h.attack!=="sweep";i++)step();
  assert.equal(h.attack,"sweep");
  assert.equal(e.snapshot.phase,"foraging");
  step(24);
  assert.equal(e.snapshot.phase,"dying");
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

test("the doorway shows a patrol before the owl can attack, and a roof stops mid-dive contact",()=>{
  const {e,h,step,until}=encounter("owl",1,"classic","hard");
  e.playerPosition.set(-8.55,.025,6.02);
  step(3);
  assert.equal(e.__regionalHunters.active,null);
  assert.equal(h.rig.root.visible,true);
  const {x,z}=h;
  step(40);
  assert.ok(Math.hypot(h.x-x,h.z-z)>.5);
  assert.equal(h.phase,"patrol");
  e.playerPosition.set(-5,.025,10);
  until("strike",300);
  e.underShelter=()=>true;
  until("circle",300);
  assert.equal(e.snapshot.phase,"foraging");
  const {targetX,targetZ}=h;
  e.playerPosition.set(-3.5,.025,10);
  step(100);
  assert.equal(h.phase,"circle");
  assert.deepEqual([h.targetX,h.targetZ],[targetX,targetZ]);
  e.dispose();
});

test("an exposed sprint is caught at low and high frame rates on Hard",()=>{
  for(const hz of [15,30,60]) for(const species of ["owl","spider"]) {
    const {e,h}=encounter(species,12,"classic","hard");
    e.playerVelocity.z=-1.82;
    for(let i=0;i<3*hz && e.snapshot.phase==="foraging";i++){
      e.playerPosition.z-=1.82/hz;
      e.time+=1/hz;
      e.updateGame(1/hz);
    }
    assert.equal(e.snapshot.phase,"dying",species+" at "+hz+" Hz");
    assert.ok(h.locked);
    e.dispose();
  }
});

test("a close sweep miss allows one warned ground grab, then the owl must bank",t=>{
  t.mock.method(Math,"random",()=>0);
  const {e,h,step,until}=encounter("owl",1,"classic","hard");
  e.playerPosition.set(-4,.025,9.8);
  Object.assign(h,{phase:"strike",attack:"sweep",locked:true,progress:.99,duration:1,
    x:-4.67,y:.023,z:9.8,yaw:Math.PI/2,arc:[],startX:-6,startZ:9.8,startY:1.91,endX:-5,endZ:9.8});
  step();
  assert.equal(h.phase,"recover");
  until("windup");
  assert.equal(h.attack,"grab");
  assert.equal(h.chain,true);
  until("strike");
  e.playerPosition.z+=.88;
  until("recover");
  assert.equal(h.chain,false);
  until("alert");
  assert.equal(e.snapshot.phase,"foraging");
  assert.equal(h.y,1.91);
  e.dispose();
});
