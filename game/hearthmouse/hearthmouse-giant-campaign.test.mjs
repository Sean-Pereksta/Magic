import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { selectNightPlan } from "./hearthmouse-expansion-core.mjs";
import {
  MODES, HOUSES, STRUCTURES, STORY_EVENTS, newCampaign, startingNight, planSeason, makeMission,
  recordDelivery, trackExploration, purchase, settleDawn,
} from "./hearthmouse-giant-campaign-core.mjs";
import { visitRoom, installGiantCampaign, saveDawn, readDawn } from "./hearthmouse-giant-campaign.mjs";

test("each authored opening waits until the needed rooms have unlocked", () => {
  assert.equal(Object.keys(MODES).length, 6);
  assert.equal(HOUSES.length, 5);
  assert.equal(STORY_EVENTS.length, 14);
  for (const event of STORY_EVENTS) {
    const c = newCampaign({ mode: "custom", openingEvent: event.id });
    const first = startingNight(c), plan = selectNightPlan(12, first);
    assert.equal(first, event.minNight);
    assert.equal(planSeason(c, plan, first, 12).id, event.id);
    assert.ok(plan.event.pulses.length);
  }
  assert.equal(startingNight(newCampaign({ mode: "exploration" })), 11);
  assert.equal(startingNight(newCampaign({ mode: "classic", openingEvent: "flood" })), 1);
});

test("story beats, weather and seasonal difficulty repeat without mutating shared data", () => {
  for (let seed = 0; seed < 20; seed++) {
    const c = newCampaign({ mode: "endless" });
    for (let i = 1; i <= 24; i++) {
      const plan = selectNightPlan(seed, i);
      const event = planSeason(c, plan, i, seed);
      assert.equal(c.season, ["Spring", "Summer", "Autumn", "Winter"][Math.floor((i - 1) % 12 / 3)]);
      assert.ok(event.minNight <= i);
      if (i % 12 === 7) assert.equal(event.id, "birthday");
      if (i % 12 === 11) assert.equal(event.id, "flood");
      if (i % 12 === 0) assert.equal(event.id, "christmas");
      if (c.season === "Winter") assert.ok(event.soundSensitivity > 1);
    }
  }
  assert.equal(STORY_EVENTS.find(e => e.id === "christmas").soundSensitivity, undefined);
});

test("missions track unique rooms, actual landings and personal food deliveries", () => {
  const c = newCampaign();
  const climb = makeMission(c, 8, []);
  trackExploration(climb, "kitchen", 0.45, false, false);
  assert.equal(climb.progress, 0);
  trackExploration(climb, "kitchen", 0.45, true, false);
  trackExploration(climb, "kitchen", 0.45, true, false);
  assert.equal(climb.progress, 1);
  trackExploration(climb, "living", 0.45, true, false);
  assert.equal(climb.progress, 2);
  const retry = makeMission(c, 8, []);
  assert.equal(retry.progress, 0);
  const variety = makeMission(c, 5, []);
  const cereal = { kind: "cereal", value: 2 };
  recordDelivery(variety, cereal, "pip");
  assert.equal(variety.progress, 0);
  recordDelivery(variety, cereal);
  recordDelivery(variety, cereal);
  assert.equal(variety.progress, 1);
  recordDelivery(variety, { kind: "cheese", value: 3 });
  assert.equal(variety.progress, 2);
  const cache = makeMission(c, 4, [{ giantCache: true }]);
  recordDelivery(cache, cereal);
  assert.equal(cache.progress, 0);
  recordDelivery(cache, { ...cereal, giantCache: true });
  assert.equal(cache.progress, 1);
});

test("builder thread, prices, one purchase per structure and victory require a fed dawn", () => {
  const c = newCampaign({ mode: "builder" });
  c.mission = makeMission(c, 1, []);
  assert.equal(purchase(c, "clock"), false);
  recordDelivery(c.mission, { kind: "cracker", value: 1 });
  c.mission.weavers.add("pip");
  const dawn = { night: 12, phase: "lost", summary: { shortage: 0, surplus: 4 } };
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "summary");
  assert.equal(c.thread, 12);
  assert.ok(purchase(c, "clock"));
  assert.equal(purchase(c, "clock"), false);
  assert.equal(purchase(c, "constructor"), false);
  c.thread = 40;
  for (const key of Object.keys(STRUCTURES)) purchase(c, key);
  dawn.summary.shortage = 1;
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "summary");
  dawn.summary.shortage = 0;
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "won");
});

test("endless spends winter stock every twelve nights, while classic retains its original result", () => {
  const c = newCampaign({ mode: "endless" });
  c.mission = makeMission(c, 12, []);
  const dawn = { night: 12, stockpile: 50, winterGoal: 42, phase: "won", summary: { shortage: 0, surplus: 1 } };
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "summary");
  assert.equal(dawn.stockpile, 8);
  assert.equal(dawn.nightsUntilWinter, 12);
  dawn.night = 13;
  dawn.phase = "lost";
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "summary");
  assert.equal(dawn.stockpile, 8);
  dawn.night = 24;
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "lost");
  c.mode = "classic";
  dawn.phase = "won";
  settleDawn(c, dawn);
  assert.equal(dawn.phase, "won");
  assert.equal(dawn.stockpile, 8);
});

function harness(options) {
  const { I } = bundledRuntime();
  class Engine extends I.Engine {
    constructor() {
      // Use the bundled simulation with real food meshes, without creating WebGL.
      return Object.assign(Object.create(new.target.prototype), {
        snapshot: { phase: "intro", stockpile: 0, night: 1 }, __giantCampaign: newCampaign(options),
        __expansion: { campaignSeed: 415, upgrades: {}, wellFedNights: 0 }, __livingHouse: { root: new I.Group(), traps: [] },
        mice: [], foods: [], colony: [], audio: {}, playerPosition: new I.Vector3(), playerVelocity: new I.Vector3(),
        hungerStrikes: 0, nurseryLevel: 0, claimedPrizeIds: new Set(), world: { setStockpile() {} },
      });
    }
    beginNight(night) {
      const plan = selectNightPlan(415, night);
      this.applyGiantNightPlan(plan, night);
      this.__expansion.currentPlan = plan;
      this.snapshot = { ...this.snapshot, night, phase: "foraging", deliveredTonight: 0 };
      this.foods = [{ room: "dining", kind: "cheese", mesh: I.makeFood("cheese"), value: 3, giantCache: true }];
    }
    start() { this.beginNight(this.snapshot.phase === "summary" ? this.snapshot.night + 1 : 1); }
    updateGame(delta) { this.snapshot.timeRemaining -= delta; }
    endNight() { this.snapshot.phase = "summary"; this.snapshot.summary = { shortage: 0, surplus: 1 }; }
    restartCampaign() { this.snapshot.phase = "intro"; this.start(); }
    followMousePath(mouse, delta, speed) { return speed; }
    publish() {}
    showMessage() {}
  }
  Engine.prototype.__survivalUpgradeInstalled = true;
  assert.ok(installGiantCampaign({ ...I, Engine }));
  return new Engine();
}

test("night seven cake meshes are attached to a collectible cache and the clock respects custom settings", () => {
  const e = harness({ mode: "custom", openingEvent: "birthday", duration: 90 });
  e.start();
  assert.equal(e.snapshot.night, 7);
  const cache = e.foods[0];
  assert.ok(cache.mesh.getObjectByName("giant-birthday-icing"));
  assert.equal(cache.value, 5);
  assert.equal(e.snapshot.timeRemaining, 90);
  recordDelivery(e.__giantCampaign.mission, cache);
  assert.equal(e.__giantCampaign.mission.progress, 1);
});

test("hardcore starts over on capture, exploration blocks catches and freezes the clock", () => {
  const hard = harness({ mode: "hardcore" });
  hard.beginNight(6);
  hard.__giantCampaign.thread = 17;
  assert.equal(hard.catDifficulty, "nightmare");
  hard.snapshot.phase = "caught";
  hard.restartNight();
  assert.equal(hard.snapshot.night, 1);
  assert.equal(hard.__giantCampaign.thread, 0);
  const explore = harness({ mode: "exploration" });
  explore.start();
  explore.playerCaught({ id: "dog" });
  assert.equal(explore.snapshot.phase, "foraging");
  explore.updateGame(1);
  const clock = explore.snapshot.timeRemaining;
  explore.updateGame(1);
  assert.equal(explore.snapshot.timeRemaining, clock);
});

test("checkpoint restores a purchased structure, house choice, known routes and a named courier", () => {
  const previous = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  let raw = null;
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: {
    setItem(key, value) { raw = value; }, getItem() { return raw; },
  } });
  try {
    const e = harness({ layout: 3, mode: "endless" });
    e.beginNight(15);
    e.__giantCampaign.thread = 6;
    e.__giantCampaign.roles.pip = "courier";
    e.__livingHouse.discoveredRoutes = new Set(["study-hole"]);
    assert.equal(saveDawn(e), false);
    e.endNight();
    purchase(e.__giantCampaign, "clock");
    assert.equal(saveDawn(e), true);
    const loaded = harness({});
    loaded.resumeGiantCampaign();
    assert.equal(loaded.snapshot.night, 16);
    assert.ok(loaded.__livingHouse.discoveredRoutes.has("study-hole"));
    assert.equal(loaded.__giantCampaign.layout, 3);
    assert.deepEqual(loaded.__giantCampaign.built, ["clock"]);
    assert.equal(loaded.followMousePath({ member: { id: "pip" }, carriedFood: {} }, 1, 1), 1.3);
    raw = "{}";
    assert.equal(readDawn(), null);
    raw = "corrupt";
    assert.equal(readDawn(), null);
  } finally {
    if (previous) Object.defineProperty(globalThis, "localStorage", previous);
    else delete globalThis.localStorage;
  }
});

test("upstairs and garden exploration count separately from the rooms below", () => {
  const m = makeMission(newCampaign(), 9, []);
  for (const [x, z, y] of [[-3, 1, 0], [3, 1, 0], [-3, 1, 3.08], [3, 1, 4.4], [-3, 9, 0]]) {
    trackExploration(m, visitRoom(x, z, y), y, true, false);
  }
  assert.deepEqual([...m.rooms], ["living", "kitchen", "attic", "greenhouse", "backyard"]);
  assert.equal(m.progress, 5);
});

test("exploration, builder and a stocked endless campaign continue to night 13", () => {
  for (const mode of ["exploration", "builder", "endless"]) {
    const e = harness({ mode });
    e.beginNight(12);
    e.snapshot.stockpile = e.snapshot.winterGoal = 32;
    e.endNight();
    assert.equal(e.snapshot.phase, "summary");
    e.start();
    assert.equal(e.snapshot.night, 13);
    assert.equal(e.__giantCampaign.season, "Spring");
  }
});
