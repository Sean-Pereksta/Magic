import test from "node:test";
import assert from "node:assert/strict";
import {bundledRuntime} from "./hearthmouse-runtime-fixture.mjs";
import {installRegionalHunters, hunterProfile} from "./hearthmouse-regional-hunters.mjs";
import {restoreKingdom,craftSnips} from "./hearthmouse-kingdom-core.mjs";

const {I}=bundledRuntime();
class Engine {
  beginNight(night){this.snapshot={phase:"foraging",night,danger:0};}
  playerCaught(){this.snapshot.phase="dying";}
  moveSurvivalPlayer(motion){return motion;}
  updateGame(){}
  dispose(){}
}
installRegionalHunters({...I,Engine});
const post=(x,z,y=0)=>({minX:x-.05,maxX:x+.05,minY:y,maxY:y+1,minZ:z-.3,maxZ:z+.3});

function room(x,z,boxes=[],y=0,spawn=false){
  const e=Object.assign(new Engine(),{
    playerPosition:new I.Vector3(x,.025,z),playerElevation:y,playerVelocity:new I.Vector3(),
    time:0,scene:new I.Group(),world:{colliders:boxes},__giantCampaign:{mode:"classic"},
    catDifficulty:"hard",onGround:true,kingdom:restoreKingdom(),
  });
  const step=(frames=1)=>{for(let i=0;i<frames;i++){e.time+=.02;e.updateGame(.02);}};
  e.beginNight(12);
  step();
  const h=e.__regionalHunters.active;
  if(!spawn)Object.assign(h,{phase:"alert",grace:0,progress:0,y:h.floor,memory:3,steerTime:0});
  const until=fn=>{
    for(let i=0;i<150;i++){if(fn())return;step();}
    assert.fail("State not reached from "+h.phase+" / "+h.variant);
  };
  return {e,h,step,until};
}

test("five spider niches, with brood guards and a richer silk cache",()=>{
  const variants=["study","attic","children","bedroom","basement"].map(room=>hunterProfile(room,12).variant);
  assert.deepEqual(variants,["weaver","jumper","cellar","broodmother","huntsman"]);
  const {e,h,step}=room(.04,-12.8,[post(-.5,-14)]);
  assert.equal(e.__regionalHunters.silk.young.length,2);
  const {wx,wz}=h.site;
  e.playerPosition.set(wx,.025,wz);
  e.collectWebSilk=count=>(e.reward=count);
  h.grace=3;step(18);
  assert.equal(e.reward,3);
  assert.ok(e.__regionalHunters.silk.young.every(c=>!c.parent));
  e.dispose();
  assert.equal(e.scene.children.length,0);
});

test("silk travels through open space, stops at obstacles, and sprinting tightens the trap",()=>{
  for(const wall of [false,true]){
    const {e,h,step,until}=room(-6.1,-8.5);
    Object.assign(h,{x:-9,z:-8.5});
    until(()=>h.spool>0);
    until(()=>h.shot);
    if(wall)h.solids.push(post(-7.5,-8.5));
    until(()=>!h.shot);
    assert.equal(!!h.stuck,!wall);
    if(!wall){
      assert.equal(e.moveSurvivalPlayer(new I.Vector3(1,0,0)).x,.45);
      h.grace=3;
      e.playerVelocity.z=1.82;
      step(9);
      assert.ok(h.silkScale<.4);
      for(let i=0;i<4;i++){e.playerVelocity.z*=-1;step();}
      assert.equal(h.stuck,0);
      assert.equal(e.moveSurvivalPlayer(new I.Vector3(1,0,0)).x,1);
    }
    e.dispose();
    assert.equal(e.scene.children.length,0);
  }
});

test("snips persist, craft only once, and cut an active web immediately",()=>{
  const {e,h,step}=room(-6.1,-8.5,[post(-8,-8.5)]);
  assert.equal(craftSnips(e.kingdom,{}),false);
  Object.assign(e.kingdom.stock,{clip:2,wire:2,metal:2});
  assert.ok(craftSnips(e.kingdom,{}));
  e.kingdom=restoreKingdom(e.kingdom);
  assert.equal(craftSnips(e.kingdom,{}),false);
  assert.equal(e.kingdom.stock.clip,1);
  e.playerVelocity.x=1.5;
  e.playerPosition.set(h.site.wx,.025,h.site.wz);
  step();
  assert.equal(h.stuck,0);
  assert.ok(h.cleared);
  e.dispose();
});

test("a spider silently approaches around a blind corner, then rushes an open lane",()=>{
  const crate={minX:-6,maxX:-5,minZ:-.5,maxZ:.5,minY:3.08,maxY:4.2};
  const {e,h,step,until}=room(-3,0,[crate],3.08);
  Object.assign(h,{x:-7,z:0,targetX:-3,targetZ:0,memory:10});
  step();
  assert.ok(h.sneaking);
  assert.ok(Math.abs(h.z)>0);
  until(()=>h.phase==="windup");
  assert.equal(h.sneaking,false);
  assert.ok(h.x>crate.minX);
  assert.ok(h.z<crate.minZ || h.z>crate.maxZ || h.x>crate.maxX);
  e.dispose();
  const open=room(-2,0,[],3.08);
  Object.assign(open.h,{x:-7,z:0});
  open.e.playerVelocity.z=1.82;
  open.step();
  assert.equal(open.h.sneaking,false);
  assert.ok(open.h.speed>1.82);
  open.e.dispose();
});

test("a close spider snaps, but waits if a cat is already striking",()=>{
  const {e,h,step}=room(-5,0,[],3.08);
  Object.assign(h,{x:-5.3,z:0});
  e.cats=[{targetId:"player",pouncePhase:"windup"}];
  step(5);
  assert.equal(h.phase,"alert");
  e.cats=[];step();
  assert.equal(h.attack,"fang");
  assert.equal(h.duration,.2);
  step(20);
  assert.equal(e.snapshot.phase,"dying");
  e.dispose();
});

test("a travelled lane is snared only once the spider arrives and the player has moved clear",()=>{
  const {e,h,step}=room(-5,0,[],3.08);
  h.grace=15;
  e.playerVelocity.z=1;
  Object.assign(h,{x:-6,z:0});
  step(110);
  assert.equal(h.traps.length,0);
  e.playerPosition.x=-7;
  step(15);
  assert.equal(h.traps.length,1);
  assert.ok(h.traps[0].line.parent);
  e.playerPosition.x=-5;
  step();
  assert.ok(h.stuck);
  e.__livingHouse={playerTunnelTransit:true};
  step();
  assert.ok(!h.traps[0].line.parent);
  assert.equal(h.stuck,0);
  e.dispose();
});

test("a cellar spider waits upside down, respects entry grace, then drops from the ceiling",()=>{
  const {e,h,step,until}=room(-7.1,-11.2,[{minX:-10.4,maxX:-5,minY:0,maxY:2.95,minZ:-10.79,maxZ:-10.62}],0,true);
  assert.equal(h.tilt,-Math.PI);
  step(20);
  assert.equal(h.phase,"alert");
  assert.ok(h.y>2.7);
  until(()=>h.phase==="strike");
  assert.equal(h.startY,h.y);
  assert.equal(h.shot,undefined);
  until(()=>e.snapshot.phase==="dying");
  e.dispose();
});
