import assert from "node:assert/strict";
import test from "node:test";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { installPredatorUpgrade } from "./hearthmouse-predator-upgrade.mjs";
import { installSurvivalUpgrade } from "./hearthmouse-survival-upgrade.mjs";

const { I } = bundledRuntime();
const point = (x = 0, z = 0) => new I.Vector3(x, 0, z);
const island = {minX:-.5, maxX:.5, minY:0, maxY:.88, minZ:-.5, maxZ:.5};

// Exercise the bundled engine's actual pursuit, movement, sight timers and
// actor state machine, controlling only sight samples and pathfinding cost.
function encounter(x = 0, z = -3, difficulty = "hard") {
  class Engine extends I.Engine {
    scanCatVision() {
      if (this.hidden) return null;
      return { id:"player", position:this.playerPosition, visible:1,
        distance:this.cats[0].rig.root.position.distanceTo(this.playerPosition), moving:this.playerVelocity.length() };
    }
    targetVisibility() { return this.hidden ? 0 : 1; }
    playerCaught() { this.caught ??= this.time; }
    planCatPath(cat, goal) {
      cat.path = [goal.clone()]; cat.pathIndex = 0;
      cat.pathReachable = true; cat.pathRemainingDistance = 0;
    }
    showMessage() {}
    emitNoise() {}
  }
  const p = Engine.prototype;
  p.__catPressureHotfixInstalled = p.__livingHouseInstalled = p.__houseEvolutionInstalled = true;
  installPredatorUpgrade({...I, Engine});
  installSurvivalUpgrade({...I, Engine});
  const e = Object.create(p);
  Object.assign(e, {
    world: {catSpawn: point(), nestCenter:point(8, -4), colliders:[], shelterPoints:[], root:new I.Group()},
    snapshot: {night:1, phase:"foraging", danger:0}, time:0, playerEyeY:0.066,
    playerPosition:point(x,z), playerVelocity:point(), tempA:point(), tempB:point(), tempC:point(),
    mice:[], cats:[], catDifficulty:difficulty, startOfNightPopulation:1,
    audio:{catPaw(){}, bell(){}, setDanger(){}, alert(){}},
  });
  e.createCats();
  const cat = e.cats[0];
  Object.assign(cat,{id:"mabel", yaw:0, state:"chase", targetId:"player", visionTimer:0});
  cat.rig.root.position.set(0,0,0);
  function tick(dt = .02) {
    e.playerPosition.addScaledVector(e.playerVelocity, dt);
    e.time += dt; e.updateCats(dt);
  }
  return {e,cat,tick};
}

test("Hard catches an uninterrupted straight sprint and anticipates a crossing runner", () => {
  for (const step of [1/60, 1/30, 1/15]) {
    for (const crossing of [true, false]) {
      const {e,cat,tick} = encounter(0, crossing ? -1.42 : -3.5);
      e.playerVelocity.set(crossing ? 1.82 : 0, 0, crossing ? 0 : -1.82);
      while (!e.caught && e.time < 5) tick(step);
      assert.ok(e.caught && e.caught < 5, JSON.stringify({crossing, step, position:cat.rig.root.position}));
      assert.ok(cat.__physicalPounce.hit);
    }
  }
});

test("the moving sweep reaches past a furniture lip, never a solid leg, tunnel or nest", () => {
  for (const kind of ["open","lip","leg","tunnel","nest"]) {
    const {e,cat,tick} = encounter(.12,-.54);
    if (kind === "leg" || kind === "lip") e.world.colliders.push({...island,
      catOnly:kind === "lip", minY:kind === "lip" ? .3 : 0, minZ:-.7, maxZ:-.36});
    if (kind === "nest") e.world.nestBounds = {minX:-1,maxX:1,minZ:-1,maxZ:1};
    tick();
    if (kind === "tunnel") e.__livingHouse = {playerTunnelTransit:true};
    while (e.time < .4) tick();
    if (kind === "open") assert.ok(cat.rig.root.position.z < -.05);
    assert.equal(!!e.caught, kind === "open" || kind === "lip", kind);
  }
});

test("a late sidestep defeats a committed attack and can draw exactly one shorter leap", () => {
  const {e,cat,tick} = encounter(0,-1.3);
  while (!cat.__physicalPounce?.locked && e.time < 1) tick();
  e.playerVelocity.x = 1.82;
  while (!cat.__physicalPounce.chained && e.time < 1.1) tick();
  assert.equal(e.caught, undefined);
  assert.ok(cat.__physicalPounce.chained);
  assert.ok(cat.__physicalPounce.duration < .34);
  e.hidden = true;
  while (e.time < 1.3) tick();
  assert.equal(cat.__physicalPounce.serial,2);
});

test("cats do not start a windup over another hunter's attack", () => {
  for (const distance of [.62,1.22]) {
    const {e,cat,tick} = encounter(0,-distance);
    e.__regionalHunters = {active:{phase:"strike"}};
    for (let i=0;i<20;i++) tick();
    assert.equal(cat.pouncePhase,"none");
    assert.equal(cat.__pawSweep,undefined);
    e.__regionalHunters.active.phase = "recover";
    tick();
    assert.ok(cat.pouncePhase === "windup" || cat.__pawSweep?.phase === "windup");
  }
});

test("Hard chooses an occluded approach among furniture and sprints across open ground", () => {
  for (const clutter of [true,false]) {
    const {e,cat,tick} = encounter(2,-.78);
    cat.rig.root.position.set(-2,0,-.78);
    if (clutter) e.world.colliders.push(island);
    cat.state = "suspicious"; cat.awareness = .6; cat.targetId = null;
    tick();
    if (clutter) {
      assert.equal(cat.hunt.mode,"ambush");
      assert.equal(I.lineClear(cat.hunt.goal, e.playerPosition, .055, e.world.colliders,"mouse"), false);
      assert.equal(I.lineClear(cat.rig.root.position, cat.hunt.goal, .205, e.world.colliders,"cat"), true);
      e.playerPosition.copy(cat.rig.root.position).add(point(1));
      for (let i=0;i<7;i++) tick();
    } else assert.ok(cat.speed > 1.82);
    assert.equal(cat.state,"chase");
  }
});

test("losing sight around an island sends a cat to the opposite corner, ignoring hidden motion", () => {
  const {e,cat,tick} = encounter(.82,-.4);
  e.world.colliders.push(island);
  cat.rig.root.position.set(-.82,0,-1.4);
  e.playerVelocity.z = 1.3;
  for(let i=0;i<8;i++) tick();
  e.hidden = true;
  e.playerPosition.set(-4,0,4);
  for(let i=0;i<10;i++) tick();
  assert.equal(cat.hunt.cutoff,true);
  assert.ok(cat.hunt.goal.x < -.5 && cat.hunt.goal.z > .5);
  assert.ok(cat.hunt.seen.x > .5 && cat.hunt.seen.z < 0);
});
