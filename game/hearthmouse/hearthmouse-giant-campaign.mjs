import { roomForPoint, ROOM_LAYOUT_BY_ID } from "./hearthmouse-circulation-layout.mjs";
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";
import { triggerHouseholdEvent, resetHouseholdEvents } from "./hearthmouse-survival-events.mjs";
import { mergeBoxes } from "./hearthmouse-habitat.mjs";
import { newCampaign, planSeason, makeMission, recordDelivery, trackExploration, settleDawn,
  STRUCTURES, ROLES, startingNight } from "./hearthmouse-giant-campaign-core.mjs";
import { installRegionalHunters, hunterProfile } from "./hearthmouse-regional-hunters.mjs";
import { refreshJournal, closeJournal } from "./hearthmouse-giant-campaign-ui.mjs";

const SAVE = "hearthmouse.house-of-giants.dawn.v1";
export const campaignFor = engine => engine.__giantCampaign ??= newCampaign();

// Save only at dawn. Retrying a night rebuilds its actors, traps and navigation
// from the original seed and never awards thread for a failed attempt.
export function saveDawn(engine) {
  const c = campaignFor(engine), x = engine.__expansion, s = engine.snapshot;
  if (s.phase !== "summary" || !x || c.mode === "hardcore") return false;
  const checkpoint = {
    version: 1, kingdom: engine.kingdom, next: s.night + 1, stockpile: s.stockpile, members: engine.colony,
    hunger: engine.hungerStrikes, nursery: engine.nurseryLevel, claimed: [...engine.claimedPrizeIds],
    known: [...(engine.__livingHouse?.knownTrapAnchors ?? [])], routes: [...(engine.__livingHouse?.discoveredRoutes ?? [])],
    seed: x.campaignSeed, prior: x.previousEventId, upgrades: x.upgrades, fed: x.wellFedNights,
    mode: c.mode, layout: c.layout, duration: c.duration, firstNight: c.firstNight, openingEvent: c.openingEvent,
    thread: c.thread, built: c.built, roles: c.roles,
  };
  try {
    if (!globalThis.localStorage) return false;
    globalThis.localStorage.setItem(SAVE, JSON.stringify(checkpoint));
    return true;
  } catch { return false; }
}

export function readDawn() {
  try {
    const v = JSON.parse(globalThis.localStorage?.getItem(SAVE) ?? "null");
    if (v?.version !== 1 || v.mode === "hardcore" || v.mode !== newCampaign(v).mode ||
        !Number.isSafeInteger(v.next) || v.next < 2 || !Number.isSafeInteger(v.seed) ||
        ![v.thread, v.stockpile, v.hunger, v.nursery, v.fed].every(n => Number.isSafeInteger(n) && n >= 0) ||
        ![v.built, v.claimed, v.known, v.routes, v.members].every(Array.isArray) ||
        !v.roles || typeof v.roles !== "object" || !Object.values(v.roles).every(id => Object.hasOwn(ROLES, id)) ||
        !v.upgrades || typeof v.upgrades !== "object" || !v.built.every(k => Object.hasOwn(STRUCTURES, k)) ||
        v.built.length !== new Set(v.built).size ||
        !v.members.every(m => m && typeof m.id === "string" && typeof m.name === "string" &&
          [m.color, m.speed, m.caution, m.carrying, m.hunger].every(Number.isFinite))) return null;
    return v;
  } catch { return null; }
}

function resume(engine, v) {
  const x = engine.__expansion;
  if (!v || !x || engine.snapshot.phase !== "intro") return;
  engine.__giantCampaign = { ...newCampaign(v), thread: v.thread, built: v.built, roles: v.roles };
  engine.colony = v.members;
  engine.restoreBurrow?.(v.kingdom,true);
  engine.hungerStrikes = v.hunger;
  engine.nurseryLevel = v.nursery;
  engine.claimedPrizeIds = new Set(v.claimed);
  engine.snapshot.stockpile = v.stockpile;
  Object.assign(x, { campaignSeed: v.seed, previousEventId: v.prior, upgrades: v.upgrades, wellFedNights: v.fed });
  if (engine.__livingHouse) {
    engine.__livingHouse.knownTrapAnchors = new Set(v.known);
    engine.__livingHouse.discoveredRoutes = new Set(v.routes);
  } else engine.__giantCampaign.recovered = v;
  engine.snapshot.phase = "summary";
  engine.snapshot.night = v.next - 1;
  engine.start();
}

function prop(I, parent, name, color, boxes, extra = {}) {
  const mesh = new I.Mesh(mergeBoxes(I, boxes), new I.MeshStandardMaterial({ color, roughness: 0.75, ...extra }));
  mesh.name = name;
  parent.add(mesh);
  return mesh;
}

// The original evolving nest already has scout, passage and wool upgrades.
// Fit the three new stations against the walls to preserve the entrance.
function addNestStations(engine, c, I, group) {
  if (!engine.world.nestCenter || !c.built.length) return;
  const nest = new I.Group();
  nest.name = "giant-nest-stations";
  nest.position.copy(engine.world.nestCenter);
  group.add(nest);
  const wood = [], brass = [], yarn = [];
  if (c.built.includes("clock")) {
    const x = -0.33, z = -0.51;
    wood.push({ x, z, y: 0.11, w: 0.018, h: 0.22, d: 0.016 }, { x: x + 0.05, z, y: 0.21, w: 0.125, h: 0.015, d: 0.018 });
    for (const [y, size] of [[0.19, 0.018], [0.17, 0.048], [0.146, 0.069], [0.127, 0.019]]) {
      brass.push({ x: x + 0.077, z, y, w: size, h: 0.022, d: size, rotationY: 0.23 });
    }
  }
  if (c.built.includes("pantry")) {
    wood.push({ x: -0.08, z: 0.55, y: 0.19, w: 0.47, h: 0.018, d: 0.095 });
    for (const x of [-0.3, 0.14]) wood.push({ x, z: 0.54, y: 0.1, w: 0.016, h: 0.2, d: 0.03 });
    for (let i = 0; i < 6; i++) {
      const x = -0.25 + i * 0.067;
      (i % 2 ? brass : yarn).push({ x, z: 0.55, y: 0.218, w: 0.042, h: 0.047, d: 0.04, rotationY: i * 0.6 });
    }
  }
  if (c.built.includes("workshop")) {
    wood.push({ x: 0.315, z: 0.48, y: 0.064, w: 0.17, h: 0.012, d: 0.086 });
    for (const x of [0.26, 0.37]) wood.push({ x, z: 0.48, y: 0.03, w: 0.014, h: 0.06, d: 0.05 });
    for (const x of [0.269, 0.312, 0.355]) {
      yarn.push({ x, z: 0.48, y: 0.099, w: 0.03, h: 0.05, d: 0.031 });
      for (const y of [0.073, 0.127]) brass.push({ x, z: 0.48, y, w: 0.037, h: 0.006, d: 0.038 });
    }
  }
  if (wood.length) prop(I, nest, "nest-worktops", 0x8b5440, wood);
  if (brass.length) prop(I, nest, "nest-brass", 0xe8b24b, brass, { metalness: 0.4, emissive: 0x472503 });
  if (yarn.length) prop(I, nest, "nest-yarn", 0xd26255, yarn);
}

function decorateEvent(engine, c, I) {
  // The living house disposes this group on retry and every night transition.
  const group = engine.__livingHouse?.root;
  if (!group) return;
  addNestStations(engine, c, I, group);
  if (c.event.id === "flood") {
    prop(I, group, "giant-cellar-water", 0x3989a0,
      [{ x: 9.8, y: 0.028, z: -14.3, w: 4.98, h: 0.007, d: 4.74 }],
      { transparent: true, opacity: 0.55, depthWrite: false, roughness: 0.2, emissive: 0x0e2a36 });
  }
  const birthday = c.event.id === "birthday";
  if (!birthday && c.event.id !== "christmas") return;
  // Hanging paper bunting or tree garlands. Each band costs one draw call.
  for (let band = 0; band < 3; band++) {
    const colors = birthday ? [0xe96668, 0x5fc0d2, 0xffcc62] : [0x43846b, 0xef6457, 0xf3bf59];
    prop(I, group, "giant-garland", colors[band], Array.from({ length: 10 }, (_, i) => {
      const p = (i * 3 + band) / 29;
      return { x: (birthday ? 0.75 : -9.5) + p * (birthday ? 5.7 : 8.9),
        y: 2.1 - Math.sin(p * Math.PI) * 0.52, z: birthday ? 9 : 3.4,
        w: 0.16, h: band === 2 ? 0.22 : 0.15, d: 0.025 };
    }), { emissive: colors[band], emissiveIntensity: 0.36 });
  }
  if (!birthday) return;
  const meals = engine.foods.filter(f => !f.trapId && !f.prizeId && !f.deposited);
  const cake = meals.find(f => f.giantCache && f.room === "dining") ||
    meals.find(f => f.giantCache) || meals.find(f => f.room === "dining") || meals[0];
  if (!cake) return;
  cake.partyCake = true;
  c.cakeRoom = ROOM_LAYOUT_BY_ID.get(cake.room)?.name ?? cake.room;
  cake.value += 2;
  for (const child of cake.mesh.children) {
    if (child.userData?.giantDesign === "cache") child.visible = false;
  }
  prop(I, cake.mesh, "giant-birthday-sponge", 0xd58a49, [
    { y: 0.012, w: 0.078, h: 0.023, d: 0.071 },
    { y: 0.034, w: 0.078, h: 0.016, d: 0.071 },
  ]);
  prop(I, cake.mesh, "giant-birthday-icing", 0xffe2bb, [
    { x: 0, y: 0.049, z: 0, w: 0.086, h: 0.023, d: 0.078 },
    { x: 0, y: 0.025, z: 0, w: 0.077, h: 0.008, d: 0.07 },
  ]);
  prop(I, cake.mesh, "giant-birthday-berries", 0xe43f49, [
    { x: 0.014, y: 0.068, z: -0.017, w: 0.016, h: 0.018, d: 0.016, rotationY: 0.3 },
    { x: -0.01, y: 0.067, z: 0.01, w: 0.02, h: 0.016, d: 0.02, rotationY: 0.9 },
  ], { emissive: 0xc92632, emissiveIntensity: 0.58 });
}

function setUpNight(engine, I) {
  const c = campaignFor(engine), s = engine.snapshot;
  c.event ??= engine.__expansion.currentPlan.event;
  if (c.mode === "hardcore") engine.catDifficulty = "nightmare";
  if (c.mode === "builder") engine.catDifficulty = "gentle";
  const duration = c.mode === "hardcore" ? 150 : c.mode === "custom" ? c.duration : 210;
  const seasonalTime = c.season === "Summer" ? -15 : c.season === "Spring" ? 15 : 0;
  s.timeRemaining = duration + (c.mode === "custom" ? 0 : seasonalTime) + (c.built.includes("clock") ? 25 : 0);
  s.nightsUntilWinter = (12 - s.night % 12) % 12;
  c.location = "Nest";
  c.cakeRoom = null;
  decorateEvent(engine, c, I);
  c.mission = makeMission(c, s.night, engine.foods);
  for (const mouse of engine.mice) {
    const role = c.roles[mouse.member.id] ?? "forager";
    if (role === "scout") {
      const trap = engine.__livingHouse?.traps.find(t => !t.known);
      if (trap) {
        if (trap.visual) prop(I, trap.visual, "giant-trap-marker", 0xf69452, [
          { y: 0.185, w: 0.017, h: 0.064, d: 0.017 }, { y: 0.13, w: 0.018, h: 0.018, d: 0.018 },
        ], { emissive: 0xe75521, emissiveIntensity: 0.96 });
        trap.known = true;
        engine.__livingHouse.knownTrapAnchors.add(trap.anchor.id);
      }
    }
  }
  if (c.mode === "exploration") s.message = "Explore at your own pace. Rest at the nest to change the night.";
  if (c.cakeRoom) s.message = "Birthday Party · Find the cake in the " + c.cakeRoom + " and bring it home.";
  engine.publish(true);
}

export function visitRoom(x, z, elevation) {
  if (elevation >= 3.08 && z <= 6.4 && z >= -6.4) return x < 0 ? "attic" : "greenhouse";
  if (z > 6.4 && x < 0) return "backyard";
  return roomForPoint(x, z);
}
function storyTick(engine, c, I, delta) {
  const mission = c.mission;
  if (!mission) return;
  const room = visitRoom(engine.playerPosition.x, engine.playerPosition.z, engine.playerElevation);
  c.location = ROOM_LAYOUT_BY_ID.get(room)?.name ?? (room === "attic" ? "Attic" : room === "greenhouse" ? "Greenhouse" : "Passage");
  trackExploration(mission, room, engine.playerElevation, engine.onGround, engine.__livingHouse?.playerTunnelTransit);
  if (!mission.announced && mission.progress >= mission.count) {
    mission.announced = true;
    engine.audio?.tone?.(783, 0.2, 0.048, "sine", 1050);
    engine.showMessage("Task complete. Collect your thread at dawn.", 2.2);
  }
  if (c.event.id === "flood" && room === "basement" && engine.playerElevation < 0.04 &&
      engine.playerVelocity.lengthSq() > 0.045 && engine.time >= (mission.nextSplash ?? 0)) {
    engine.emitNoise(engine.playerPosition, 1.45);
    engine.audio?.noise?.(0.14, 0.11, 950);
    mission.nextSplash = engine.time + 0.55;
  }
  const survival = engine.__survival, pulses = c.event.pulses;
  mission.nextPulse -= delta;
  if (pulses && mission.nextPulse <= 0 && survival && !survival.event && engine.snapshot.timeRemaining > 14) {
    const kind = pulses[mission.pulseIndex++ % pulses.length];
    triggerHouseholdEvent(engine, survival, I, kind);
    mission.nextPulse = 44;
  }
}

export function installGiantCampaign(I = globalThis.window?.HearthmouseInternals) {
  const p = I?.Engine?.prototype;
  if (!p?.__survivalUpgradeInstalled) return false;
  if (p.__giantCampaignInstalled) return true;
  Object.defineProperty(p, "__giantCampaignInstalled", { value: true });
  const bindings = ["beginNight", "restartNight", "restartCampaign", "endNight", "updateGame", "mouseDeposit",
    "depositPlayerFood", "playerCaught", "mouseCaught", "followMousePath", "dispose", "start"];
  const base = Object.fromEntries(bindings.map(key => [key, p[key]]));

  p.regionalHint = function (room) {
    const hunter = hunterProfile(room, this.snapshot.night);
    return hunter ? hunter.name + " · " + hunter.tip : "";
  };
  p.applyGiantNightPlan = function (plan, night) {
    const c = campaignFor(this);
    if (c.recovered && this.__livingHouse) {
      this.__livingHouse.knownTrapAnchors = new Set(c.recovered.known);
      this.__livingHouse.discoveredRoutes = new Set(c.recovered.routes);
      delete c.recovered;
    }
    planSeason(c, plan, night, this.__expansion.campaignSeed);
  };
  p.resumeGiantCampaign = function () { resume(this, readDawn()); };
  p.start = function () {
    if (this.__giantJournal?.open || this.burrowDialog?.open) return;
    return base.start.call(this);
  };
  p.beginNight = function (night) {
    const c = campaignFor(this);
    if (night === 1 && this.snapshot.phase === "intro") night = startingNight(c);
    c.event = c.mission = null;
    for (const key of c.built) {
      if (key === "tunnel") this.__expansion.upgrades.tunnel = true;
      if (key === "insulation" || key === "scouts") this.__expansion.upgrades[key] ||= 1;
    }
    const result = base.beginNight.call(this, night);
    setUpNight(this, I);
    this.startBurrow?.(false);
    return result;
  };
  p.restartNight = function () {
    if (this.snapshot.phase !== "caught") return;
    if (campaignFor(this).mode === "hardcore") return this.restartCampaign();
    if (this.__survival) resetHouseholdEvents(this, this.__survival);
    this.retryBurrow?.();
    const result = base.restartNight.call(this);
    setUpNight(this, I);
    this.startBurrow?.(true);
    return result;
  };
  p.restartCampaign = function () {
    this.__giantCampaign = newCampaign(this.__giantNext ?? campaignFor(this));
    this.__giantNext = null;
    this.restoreBurrow?.();
    return base.restartCampaign.call(this);
  };
  p.updateGame = function (delta) {
    if (this.__giantJournal?.open || this.burrowDialog?.open) return;
    if (this.snapshot.phase === "foraging") this.tickBurrow?.(delta);
    const c = campaignFor(this);
    if (c.mode === "exploration") this.snapshot.timeRemaining = 210 + delta;
    if (this.snapshot.phase === "foraging") storyTick(this, c, I, delta);
    return base.updateGame.call(this, delta);
  };
  p.followMousePath = function (mouse, delta, speed) {
    const role = this.__giantCampaign?.roles[mouse.member.id] ?? "forager";
    const factor = role === "forager" ? 1.12 : role === "courier" && mouse.carriedFood ? 1.3 : 1;
    return base.followMousePath.call(this, mouse, delta, speed * factor);
  };
  for (const method of ["playerCaught", "mouseCaught"]) {
    p[method] = function (...args) {
      if (this.__giantCampaign?.mode === "exploration") {
        const cat = args.at(-1);
        if (cat?.rig) { cat.targetId = null; cat.pouncePhase = "none"; this.setCatState(cat, "cooldown", 4); }
        return;
      }
      return base[method].apply(this, args);
    };
  }
  p.mouseDeposit = function (mouse) {
    const food = mouse.carriedFood, c = this.__giantCampaign;
    const result = base.mouseDeposit.call(this, mouse);
    if (food?.deposited && c?.mission) {
      recordDelivery(c.mission, food, mouse.member.id);
      const worker=this.kingdom?.mice[mouse.member.id];
      if(worker)worker.xp++;
      if (c.roles[mouse.member.id] === "weaver") c.mission.weavers.add(mouse.member.id);
    }
    return result;
  };
  p.depositPlayerFood = function () {
    const food = this.carriedFood, c = this.__giantCampaign;
    const result = base.depositPlayerFood.call(this);
    if (food?.deposited && c?.mission) {
      if (c.mission.deliveries === 0 && c.built.includes("pantry")) this.snapshot.deliveredTonight++;
      recordDelivery(c.mission, food);
    }
    return result;
  };
  p.endNight = function () {
    if (this.snapshot.phase !== "foraging") return;
    const c = campaignFor(this);
    if (this.carriedFood && this.insideNest()) this.depositPlayerFood();
    if (c.mode === "exploration") this.snapshot.deliveredTonight = Math.max(this.snapshot.deliveredTonight, this.startOfNightPopulation);
    this.settleBurrow?.();
    const result = base.endNight.call(this);
    if (!c.mission || !this.snapshot.summary) return result;
    this.finishBurrow?.();
    settleDawn(c, this.snapshot);
    this.world.setStockpile(this.snapshot.stockpile);
    c.saved = saveDawn(this);
    if (["won", "lost"].includes(this.snapshot.phase) && readDawn()?.seed === this.__expansion.campaignSeed) {
      try { globalThis.localStorage?.removeItem(SAVE); } catch { /* Storage can be unavailable. */ }
    }
    this.publish(true);
    return result;
  };
  p.dispose = function (...args) {
    this.disposeBurrow?.();
    closeJournal(this);
    return base.dispose.apply(this, args);
  };
  return true;
}

function ready() {
  if (typeof window === "undefined") return;
  if (!installGiantCampaign()) return window.setTimeout(ready, 24);
  installRegionalHunters(window.HearthmouseInternals);
  registerFrameVisualStage("giant-journal", engine => {
    refreshJournal(engine, campaignFor(engine), { readDawn, saveDawn });
  }, 0.05);
}
ready();
