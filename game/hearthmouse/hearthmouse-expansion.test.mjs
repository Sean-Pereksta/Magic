import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import {
  FoodCandidateCache,
  POLICY_PROFILES,
  ReusableObjectPool,
  ROOM_DEFINITIONS,
  SpatialGrid,
  activeForagerLimit,
  catCountForPopulation,
  computePounceWindup,
  ensureCatVisionResult,
  forageTarget,
  initialForagerDelay,
  placeLargeColony,
  nextColonyPolicy,
  roomUnlocked,
  scoreFoodCandidate,
  scoreShelterEscape,
  selectNightPlan,
  shouldForagersStop,
  shouldPauseNewAssignments,
  shouldRecoverMouse,
  visibilitySampleInterval,
} from "./hearthmouse-expansion.mjs";

test("cat vision results are initialized once and reused across every lifecycle scan", () => {
  const cat = {};
  const lifecycleEvents = [
    "initial-spawn", "new-night", "room-unlock", "roster-change", "enter-chase",
    "lose-target", "switch-target", "player-restart", "ally-despawn", "multi-cat-play",
  ];
  const first = ensureCatVisionResult(cat);
  assert.deepEqual(first, { id: null, position: null, moving: 0, visible: 0, distance: Infinity });
  for (const event of lifecycleEvents) {
    first.id = event;
    assert.equal(ensureCatVisionResult(cat), first, event);
    assert.equal(cat.visionResult.id, event, event);
  }
});

test("indexed and locked-chase vision share the initializer and skip rebuilt allied mice", () => {
  const core = readFileSync(new URL("./hearthmouse-expansion-core.mjs", import.meta.url), "utf8");
  const compatibility = readFileSync(new URL("./hearthmouse-expansion.mjs", import.meta.url), "utf8");
  assert.match(core, /function scanIndexedCatVision[\s\S]*?const result = ensureCatVisionResult\(cat\)/);
  assert.match(compatibility, /function keepLockedChaseTarget[\s\S]*?const result = ensureCatVisionResult\(cat\)/);
  assert.match(core, /if \(!mouse\?\.member\?\.id \|\| !mouse\?\.rig\?\.root\?\.position\) continue;/);
  assert.doesNotMatch(core, /try\s*\{\s*result\.id = targetId/);
});

test("spatial grids find adjacent-cell actors, deduplicate broad obstacles, and discard stale positions", () => {
  const grid = new SpatialGrid(2);
  const mouse = { id: "mouse" };
  const cat = { id: "cat" };
  const obstacle = { id: "wide-obstacle" };
  const results = [];

  grid.insert(mouse, 0.4, 0.4);
  grid.insert(cat, -2.2, 0.4);
  grid.insertBounds(obstacle, -1.2, -1.2, 1.2, 1.2);
  grid.queryAabb(-0.5, -0.5, 0.5, 0.5, results);
  assert.ok(results.includes(mouse));
  assert.ok(results.includes(obstacle));
  assert.equal(results.filter((item) => item === obstacle).length, 1);
  assert.ok(!results.includes(cat));

  grid.clear();
  grid.insert(mouse, 8.2, 8.2);
  grid.queryRadius(0, 0, 1, results);
  assert.ok(!results.includes(mouse));
  grid.queryRadius(8, 8, 1, results);
  assert.ok(results.includes(mouse));
});

test("food metadata remains stable until invalidation and rebuilds after a layout change", () => {
  const cache = new FoodCandidateCache();
  const food = { id: "crumb", value: 3, room: "living", depth: 0, position: { x: 3, z: 4 } };
  const nest = { x: 0, z: 0 };
  cache.rebuild([food], nest);
  const original = cache.get(food);
  assert.equal(original.nestDistance, 5);
  assert.equal(original.value, 3);
  assert.equal(original.room, "living");

  food.position.x = 6;
  food.position.z = 8;
  assert.equal(cache.get(food), original);
  cache.invalidate();
  assert.equal(cache.get(food), undefined);
  cache.rebuild([food], nest);
  assert.equal(cache.get(food).nestDistance, 10);
  assert.notEqual(cache.get(food), original);
});

test("transient pools reset and reuse marker objects instead of allocating repeatedly", () => {
  const pool = new ReusableObjectPool(() => ({ ttl: 0 }), (item) => { item.ttl = 0; });
  const first = pool.acquire();
  first.ttl = 4;
  pool.release(first);
  const second = pool.acquire();
  assert.equal(second, first);
  assert.equal(second.ttl, 0);
  assert.equal(pool.created, 1);
});

test("cat visibility sampling stays responsive while scaling by state and device", () => {
  assert.equal(visibilitySampleInterval(true, "chase"), 1 / 30);
  assert.equal(visibilitySampleInterval(true, "search"), 1 / 20);
  assert.equal(visibilitySampleInterval(false, "chase"), 1 / 45);
  assert.equal(visibilitySampleInterval(false, "relaxed"), 1 / 12);
});

test("cat sight keeps exact body probes while broad-phasing occluders and reusing scratch storage", () => {
  const source = readFileSync(new URL("./hearthmouse-expansion.mjs", import.meta.url), "utf8");
  assert.match(source, /proto\.scanCatVision = function indexedCatVision/);
  assert.match(source, /expansion\.spatial\.mice\.queryRadius/);
  assert.match(source, /probes\[4\]\.set\(targetPosition\.x, 0\.038, targetPosition\.z \+ 0\.06\)/);
  assert.match(source, /intersectObjects\(occluders, true, sight\.hits\)/);
  assert.match(source, /cat\.visibilitySamples = new Map\(\)/);
});

test("clear chase and escape routes bypass A-star without changing the direct path", () => {
  const source = readFileSync(new URL("./hearthmouse-expansion.mjs", import.meta.url), "utf8");
  assert.match(source, /if \(ILineClear\(engine, expansion, start, target, agent\)\)/);
  assert.match(source, /return \{ path: \[target\.clone\(\)\], reachedGoal: true, remainingDistance: 0 \}/);
});

test("night summaries have a compact scroll-safe landscape phone layout", () => {
  const css = readFileSync(new URL("./hearthmouse-expansion.css", import.meta.url), "utf8");
  assert.match(css, /\(pointer: coarse\).*\(orientation: landscape\)/);
  assert.match(css, /\.summary-card \{[\s\S]*?max-height: 100%;[\s\S]*?overflow-y: auto;/);
  assert.match(css, /\.summary-card \.primary-action \{[\s\S]*?margin-top: 8px;/);
});

test("the compact policy control cycles through every risk mode", () => {
  assert.equal(nextColonyPolicy("cautious"), "balanced");
  assert.equal(nextColonyPolicy("balanced"), "desperate");
  assert.equal(nextColonyPolicy("desperate"), "cautious");
  assert.equal(nextColonyPolicy("unknown"), "desperate");
});

test("balanced is the stable default while only cautious stops at the base need", () => {
  assert.equal(POLICY_PROFILES.balanced.id, "balanced");
  assert.equal(forageTarget("cautious", 10), 10);
  assert.equal(forageTarget("balanced", 10), 13);
  assert.equal(forageTarget("desperate", 10), 18);
  assert.equal(shouldForagersStop({ policy: "balanced", delivered: 10, nightlyRequirement: 10 }), false);
  assert.equal(shouldForagersStop({ policy: "desperate", delivered: 10, nightlyRequirement: 10 }), false);
  assert.equal(shouldPauseNewAssignments({ policy: "cautious", delivered: 8, committed: 2, nightlyRequirement: 10 }), true);
  assert.equal(shouldPauseNewAssignments({ policy: "balanced", delivered: 8, committed: 5, nightlyRequirement: 10 }), false);
  assert.equal(shouldPauseNewAssignments({ policy: "desperate", delivered: 8, committed: 10, nightlyRequirement: 10 }), false);
  assert.equal(shouldPauseNewAssignments({ policy: "balanced", delivered: 13, committed: 0, nightlyRequirement: 10 }), true);
});

test("foragers deploy promptly in bounded command-dependent waves", () => {
  const cautious = Array.from({ length: 24 }, (_, index) => initialForagerDelay("cautious", index, 1));
  const balanced = Array.from({ length: 24 }, (_, index) => initialForagerDelay("balanced", index, 1));
  const desperate = Array.from({ length: 24 }, (_, index) => initialForagerDelay("desperate", index, 1));
  assert.ok(Math.max(...cautious) < 2);
  assert.ok(Math.max(...balanced) < 1.3);
  assert.ok(Math.max(...desperate) < 0.8);
  assert.ok(desperate[0] < balanced[0] && balanced[0] < cautious[0]);
});

test("forager concurrency follows colony orders without allowing mass inactivity", () => {
  const cautious = activeForagerLimit("cautious", 20, 20);
  const balanced = activeForagerLimit("balanced", 20, 20);
  const desperate = activeForagerLimit("desperate", 20, 20);
  assert.ok(cautious >= 10);
  assert.ok(cautious < balanced);
  assert.ok(balanced < desperate);
  assert.equal(desperate, 20);
  assert.ok(activeForagerLimit("balanced", 20, 1) >= 17);
  assert.equal(activeForagerLimit("desperate", 20, 1), 20);
  assert.equal(activeForagerLimit("balanced", 20, 0), 0);
});

test("cat pressure scales at eight and fifteen total mice", () => {
  assert.equal(catCountForPopulation(1), 1);
  assert.equal(catCountForPopulation(7), 1);
  assert.equal(catCountForPopulation(8), 2);
  assert.equal(catCountForPopulation(14), 2);
  assert.equal(catCountForPopulation(15), 3);
  assert.equal(catCountForPopulation(24), 3);
});

test("ally escape and recovery code never drops carried food", () => {
  const source = readFileSync(new URL("./hearthmouse-expansion.mjs", import.meta.url), "utf8");
  assert.doesNotMatch(source, /dropMouseFood/);
  assert.match(source, /mouse\.resumeTask = mouse\.carriedFood \? "returning"/);
  assert.match(source, /Never discard gathered food/);
  assert.match(source, /mouse\.task === "returning" && mouse\.carriedFood/);
});

test("the movement watchdog only recovers genuinely stalled travel tasks", () => {
  assert.equal(shouldRecoverMouse({ task: "waiting", stalledFor: 20, distanceMoved: 0, distanceToGoal: 10 }), false);
  assert.equal(shouldRecoverMouse({ task: "to-food", stalledFor: 1.1, distanceMoved: 0, distanceToGoal: 2 }), true);
  assert.equal(shouldRecoverMouse({ task: "to-food", stalledFor: 1.1, distanceMoved: 0.1, distanceToGoal: 2 }), false);
  assert.equal(shouldRecoverMouse({ task: "returning", stalledFor: 1.3, distanceMoved: 0, distanceToGoal: 0.1 }), false);
});

test("pounce warning closes gradually but never beats the former maximum timing", () => {
  const hunter = Array.from({ length: 12 }, (_, index) => computePounceWindup(index + 1, "hunter"));
  const kitten = Array.from({ length: 12 }, (_, index) => computePounceWindup(index + 1, "kitten"));
  assert.ok(hunter.every((value, index) => index === 0 || value <= hunter[index - 1]));
  assert.ok(kitten.every((value, index) => index === 0 || value <= kitten[index - 1]));
  assert.equal(hunter.at(-1), 0.48);
  assert.equal(kitten.at(-1), 0.34);
  assert.ok(hunter.every((value) => value >= 0.48));
  assert.ok(kitten.every((value) => value >= 0.34));
});

test("cautious food scoring strongly prefers a safe local crumb", () => {
  const local = { nestDistance: 2, mouseDistance: 1.5, depth: 0, value: 1, exposure: 0 };
  const distant = { nestDistance: 13, mouseDistance: 8, depth: 5, value: 5, exposure: 0.15 };
  assert.ok(scoreFoodCandidate(local, "cautious", 0.8) < scoreFoodCandidate(distant, "cautious", 0.8));
  assert.ok(scoreFoodCandidate(distant, "desperate", 0.2) < scoreFoodCandidate(distant, "cautious", 0.8));
});

test("balanced and desperate distribute mice across distant scavenging sectors", () => {
  const ordinary = { nestDistance: 11, mouseDistance: 9, depth: 4, value: 3, exposure: 0.08, sectorMatch: 0 };
  const assignedSector = { ...ordinary, sectorMatch: 1 };
  assert.ok(scoreFoodCandidate(assignedSector, "balanced", 0.5) < scoreFoodCandidate(ordinary, "balanced", 0.5));
  assert.ok(scoreFoodCandidate(assignedSector, "desperate", 0.5) < scoreFoodCandidate(ordinary, "desperate", 0.5));
});

test("escape scoring prefers cat-proof shelter away from the cat's direction", () => {
  const base = { pathDistance: 2, catDistance: 3, mouseEta: 0.7, catEta: 0.9, caution: 0.6 };
  const awayAndProtected = scoreShelterEscape({ ...base, directionDot: -0.9, catReachable: false });
  const towardAndProtected = scoreShelterEscape({ ...base, directionDot: 0.9, catReachable: false });
  const awayButReachable = scoreShelterEscape({ ...base, directionDot: -0.9, catReachable: true });
  assert.ok(awayAndProtected < towardAndProtected);
  assert.ok(awayAndProtected < awayButReachable);
});

test("campaign rooms unlock on schedule or through a temporary open door", () => {
  assert.equal(roomUnlocked("hallway", 1), false);
  assert.equal(roomUnlocked("hallway", 2), true);
  assert.equal(roomUnlocked("garage", 10), false);
  assert.equal(roomUnlocked("garage", 10, "garage"), true);
  assert.equal(roomUnlocked("garage", 11), true);
});

test("the season contains a staged full-house exploration chain", () => {
  const ids = new Set(ROOM_DEFINITIONS.map((room) => room.id));
  for (const expected of ["hallway", "pantry", "dining", "bathroom", "bedroom", "children", "utility", "mudroom", "basement-access", "basement", "garage"]) {
    assert.ok(ids.has(expected), expected);
  }
  assert.ok(ROOM_DEFINITIONS.every((room) => room.unlockNight >= 2 && room.unlockNight <= 11));
});

test("night plans are deterministic, varied, and avoid an immediate repeat", () => {
  const seed = 48151623;
  const first = selectNightPlan(seed, 6);
  assert.deepEqual(selectNightPlan(seed, 6), first);
  assert.notEqual(selectNightPlan(seed, 7, first.event.id).event.id, first.event.id);
  const ids = new Set(Array.from({ length: 12 }, (_, index) => selectNightPlan(seed, index + 1).event.id));
  assert.ok(ids.size >= 6);
});

test("nest route failures expire and are discarded as soon as a door or meal moves", () => {
  const cache = new FoodCandidateCache();
  const food = { mesh: { position: { x: 3, z: 5 } } };
  assert.equal(cache.unreachable(food, 12, 0), false);
  cache.markUnreachable(food, 12, 1);
  assert.equal(cache.unreachable(food, 12, 1.5), true);
  assert.equal(cache.unreachable(food, 13, 1.5), false);
  assert.equal(cache.unreachable(food, 12, 2.3), false);
  food.mesh.position.x = 3.2;
  assert.equal(cache.unreachable(food, 12, 1.5), false);
});

test("large colonies start clear of the nest walls with distinct departure positions", () => {
  const center = { x: -6.78, z: 3.74 };
  for (const count of [22, 30, 60, 100]) {
    const points = new Set();
    for (let i = 0; i < count; i++) {
      const p = { ...center };
      placeLargeColony(p, center, i, count);
      assert.ok(p.x > -7.16 && p.x < -6.22 && p.z > 3.20 && p.z < 4.31);
      points.add(p.x + "," + p.z);
    }
    assert.equal(points.size, count);
  }
});
