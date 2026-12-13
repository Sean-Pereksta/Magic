import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { installGiantPredators, planCatAscent, catLanding } from "./hearthmouse-giant-predators.mjs";
import { ensurePerformanceManager, deferActorRigVisuals, runCharacterVisualScheduler } from "./hearthmouse-performance-manager.mjs";

const runtime = bundledRuntime(), { I } = runtime;
const vec = (x = 0, y = 0, z = 0) => new I.Vector3(x, y, z);
const box = (x, y, z, width = 1.4, depth = 1.2, base = 0) => ({
  minX: x - width / 2, maxX: x + width / 2, minY: base, maxY: y,
  minZ: z - depth / 2, maxZ: z + depth / 2, giant: true, catLanding: true,
});

function encounter(id = "mabel", steps = [box(0, 0.83, 0)]) {
  class Engine extends I.Engine {
    updateCatChase() { this.groundTicks++; return { speed: 0, pounce: 0 }; }
    scanCatVision() {
      if (this.hidden) return null;
      return { id: "player", visible: 1, position: this.playerPosition, moving: 1, distance: 1.2 };
    }
    playerCaught() { this.caught = true; }
    showMessage() {}
  }
  Engine.prototype.__survivalUpgradeInstalled = true;
  assert.equal(installGiantPredators({ ...I, Engine }), true);
  const e = Object.create(Engine.prototype);
  const top = steps.at(-1);
  const x = (top.minX + top.maxX) / 2, z = (top.minZ + top.maxZ) / 2;
  const root = new I.Group();
  Object.assign(e, {
    playerPosition: vec(x, 0.025, z), playerEyeY: top.maxY + 0.066, playerElevation: top.maxY,
    snapshot: { phase: "foraging", danger: 0, night: 1 }, time: 5, groundTicks: 0,
    world: { colliders: [steps[0]], giantSolids: steps, root, catSpawn: vec(0, 0, 1.4) },
    tempA: vec(), tempB: vec(), tempC: vec(), mice: [], cats: [], startOfNightPopulation: 1,
    audio: { catPaw() {}, bell() {}, setDanger() {}, alert() {} },
  });
  e.createCats();
  const c = e.cats[0];
  Object.assign(c, { id, targetId: "player", state: "chase", yaw: 0, hunt: { targetId: "player", vx: 1, vz: 0, seenAt: e.time } });
  function tick() { e.time += 0.02; e.updateCats(0.02); }
  function until(predicate, count = 300) {
    for (let i = 0; i < count; i++) {
      tick();
      if (predicate(c.__giantPursuit)) return;
    }
    assert.fail("No expected transition, last state " + JSON.stringify([c.__giantPursuit?.phase, c.__giantPursuit?.height]));
  }
  return { e, c, tick, until };
}

test("cat routes chain real supports, reject mouse-only shelves and low ceilings, and respect jump limits", () => {
  const a = box(0, 0.83, 0), b = box(0, 1.56, -1.65, 1.2, 0.72, 1.46);
  const { e, c } = encounter("mabel", [a, b]);
  const plan = () => planCatAscent(e.world.giantSolids, c, null, b, e.playerPosition);
  assert.deepEqual(plan().map(edge => edge.dest), [a, b]);
  a.catLanding = false;
  assert.equal(plan(), null);
  a.catLanding = true;
  const wall = box(0, 3, -0.81, 5, 0.1);
  wall.catLanding = false;
  e.world.giantSolids.push(wall);
  assert.equal(plan(), null);
  wall.active = false;
  assert.ok(plan());
  e.world.giantSolids.push({ ...box(0, 2, -1.65, 5, 1, 1.84), catLanding: false });
  assert.equal(plan(), null);
  assert.equal(catLanding(box(0, 1, 0, 0.16)), false);
  assert.equal(catLanding({ ...a, active: false }), false);
  assert.equal(catLanding({ ...a, giant: false, catLanding: undefined, name: "window-bench-base" }), true);
});

test("Mabel hauls up, Biscuit skips a hard climb and Pepper cuts off witnessed motion", () => {
  const tall = box(0, 1.25, 0);
  const { c, e } = encounter("biscuit", [tall]);
  assert.ok(planCatAscent([tall], c, null, tall, e.playerPosition));
  c.id = "mabel";
  assert.equal(planCatAscent([tall], c, null, tall, e.playerPosition), null);
  for (const id of ["mabel", "biscuit", "pepper"]) {
    const run = encounter(id);
    run.tick();
    assert.equal(run.c.__giantPursuit.aim.x > 0, id === "pepper");
    run.until(s => s.phase === "flight");
    assert.equal(run.c.__giantPursuit.kind, id === "biscuit" ? "leap" : "climb");
  }
});

test("two jumps reach a high ledge, restore root height after rig updates and require a warned paw strike", () => {
  const a = box(0, 0.83, 0), b = box(0, 1.56, -1.65, 1.2, 0.72, 1.46);
  const { e, c, until } = encounter("mabel", [a, b]);
  until(s => s.perch === a);
  assert.equal(c.rig.root.position.y, a.maxY);
  until(s => s.perch === b);
  assert.equal(c.rig.root.position.y, b.maxY);
  const m = ensurePerformanceManager(e);
  deferActorRigVisuals(e, c);
  m.beginFrame(0.02);
  c.rig.update(e.time, 0, "chase", 0, 0);
  runCharacterVisualScheduler(e, 0.02);
  m.endFrame();
  assert.equal(c.rig.root.position.y, b.maxY);
  until(s => s.kind === "strike" && s.phase === "windup");
  assert.equal(e.caught, undefined);
  assert.ok(c.pounceTimer > 0.2);
  until(() => e.caught);
});

test("locked strike can be dodged horizontally, by dropping or by entering a tunnel", () => {
  for (const action of ["side", "drop", "tunnel", "cover"]) {
    const { e, c, until } = encounter();
    until(s => s.kind === "strike" && s.phase === "windup");
    const yaw = c.yaw;
    if (action === "side") e.playerPosition.x += 0.6;
    if (action === "drop") { e.playerElevation = 0; e.playerEyeY = 0.066; }
    if (action === "tunnel") e.__livingHouse = { playerTunnelTransit: {} };
    if (action === "cover") e.world.giantSolids.push({ ...box(0, 1.5, 0.05, 0.5, 0.05, 0.83), catLanding: false });
    until(s => s.phase === "recover");
    assert.equal(c.yaw, yaw);
    assert.equal(e.caught, undefined, action);
  }
});

test("unseen mice are not tracked, lost targets trigger a physical descent and normal pursuit resumes", () => {
  const { e, c, tick, until } = encounter();
  e.hidden = true;
  for (let i = 0; i < 15; i++) tick();
  assert.equal(c.__giantPursuit, undefined);
  e.hidden = false;
  until(s => s.phase === "flight");
  e.hidden = true;
  e.playerPosition.x += 7;
  until(s => s.perch);
  assert.equal(c.__giantPursuit.seen.x, 0);
  until(s => s.kind === "drop" && s.phase === "flight" && s.height < 0.7);
  assert.ok(c.rig.root.position.y > 0);
  until(s => s.phase === "none" && !s.perch);
  const count = e.groundTicks;
  tick();
  assert.equal(e.groundTicks, count + 1);
  assert.equal(e.caught, undefined);
});

test("a moving obstacle interrupts a committed jump without teleporting the cat", () => {
  const { e, c, until } = encounter();
  until(s => s.phase === "flight" && s.progress > 0.1);
  const start = c.__giantPursuit.edge.start.clone();
  e.world.giantSolids.push({ ...box(0, 2, 0.69, 2, 0.02), catLanding: false });
  until(s => s.reverse);
  assert.ok(c.rig.root.position.y > 0);
  until(s => s.phase === "recover");
  assert.ok(c.rig.root.position.distanceTo(start) < 0.001);
});

test("Hard cats vault low cover and plunge toward a visible runner, with a committed escape window", () => {
  for (const dodge of [false, true]) {
    const seat = box(0, .39, 0, 1.8, .75);
    const { e, c, tick, until } = encounter("mabel", [seat]);
    e.catDifficulty = "hard";
    e.playerPosition.set(-.45, .025, -1.1);
    e.playerElevation = 0; e.playerEyeY = .066;
    until(s => s.perch === seat);
    until(s => {
      e.playerPosition.x += .02;
      return s.kind === "plunge" && s.phase === "windup";
    });
    assert.equal(c.pouncePhase, "windup");
    until(s => {
      e.playerPosition.x += .02;
      return s.phase === "flight";
    });
    assert.equal(c.pouncePhase, "flight");
    assert.ok(c.__giantPursuit.edge.stop.x > e.playerPosition.x);
    until(s => {
      e.playerPosition.x += dodge ? -.02 : .02;
      return s.phase === "recover";
    });
    assert.equal(!!e.caught, !dodge);
    assert.equal(c.rig.root.position.y, 0);
    assert.equal(c.__giantPursuit.trail.length, 0);
    until(s => s.phase === "none");
    tick();
    assert.ok(e.groundTicks > 0);
  }
});

test("ledge strikes wait for the other hunter and lead a crossing mouse after a sighting", () => {
  const { e, c, tick, until } = encounter("mabel", [box(0, .75, 0, 4, 1.8)]);
  e.catDifficulty = "hard";
  e.__regionalHunters = {active:{phase:"strike"}};
  until(s => s.perch && s.phase === "none");
  for (let i = 0; i < 10; i++) {
    e.playerPosition.x += .028;
    tick();
    assert.equal(c.pouncePhase, "none");
  }
  e.__regionalHunters.active.phase = "recover";
  until(s => {
    e.playerPosition.x += .028;
    return s.kind === "strike" && s.phase === "flight";
  });
  assert.ok(c.__giantPursuit.edge.stop.x > e.playerPosition.x);
  until(() => {
    e.playerPosition.x += .028;
    return e.caught;
  }, 20);
});

test("vault and plunge protect the nest, tunnels, room geometry and unseen positions", () => {
  for (const action of ["nest", "tunnel", "wall", "hidden"]) {
    const { e, c, until } = encounter("mabel", [box(0, .39, 0, 1.8, .75)]);
    e.catDifficulty = "hard";
    e.playerPosition.set(0, .025, -1.1);
    e.playerElevation = 0; e.playerEyeY = .066;
    until(s => s.perch);
    if (action === "hidden") e.hidden = true;
    else {
      until(s => s.phase === "flight" && s.kind === "plunge");
      if (action === "nest") e.world.nestBounds = { minX:-.2, maxX:.2, minZ:-1.2, maxZ:-1 };
      if (action === "tunnel") e.__livingHouse = { playerTunnelTransit:{} };
      if (action === "wall") e.world.giantSolids.push({ ...box(0, 2, -.65, 2, .04), catLanding:false });
    }
    until(s => s.phase === "recover" && (action === "hidden" ? s.kind === "drop" : s.kind === "plunge"));
    assert.equal(e.caught, undefined, action);
    if (action === "wall") assert.equal(c.rig.root.position.y, .39);
  }
});

test("both interior stairs have full ascent routes in all five authored layouts", async () => {
  const { buildGiantHouse, PLANS } = await import("./hearthmouse-giant-house.mjs");
  const cat = { id: "mabel", rig: runtime.cat() };
  for (let layout = 0; layout < PLANS.length; layout++) {
    const e = { world: runtime.world(new I.Group()) };
    const house = buildGiantHouse(e, I, layout);
    for (const label of ["Attic", "Greenhouse"]) {
      const flight = house.routes.filter(r => r.label === label);
      const first = flight[0], top = flight.at(-1);
      cat.rig.root.position.copy(first.start).setY(0);
      cat.rig.root.position.x -= 0.58;
      const route = planCatAscent(e.world.giantSolids, cat, null, top.collider, top.top);
      assert.ok(route?.length >= 3, label + " inaccessible in layout " + layout);
      assert.equal(route.at(-1).dest, top.collider);
      assert.equal(route[0].dest, first.collider);
    }
  }
});
