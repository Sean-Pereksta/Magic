import { clamp, distance, sweptPawHit } from "./hearthmouse-survival-core.mjs";
import { catDifficultyProfile } from "./hearthmouse-cat-difficulty.mjs";
import { registerCharacterVisualStage, stableHash } from "./hearthmouse-performance-manager.mjs";

export function catAttackBusy(engine, cat) {
  if (cat.targetId !== "player") return false;
  const h = engine.__regionalHunters?.active;
  if (h && (h.phase === "windup" || h.phase === "strike" || h.spool > 0 || h.shot)) return true;
  return engine.cats?.some(c => c !== cat && c.targetId === "player" &&
    (c.pouncePhase === "windup" || c.pouncePhase === "flight" ||
     c.__pawSweep?.phase === "windup" || c.__pawSweep?.phase === "flight")) ?? false;
}

const IDLE = Object.freeze({speed: 0, pounce: 0});
const CROUCH = Object.freeze({speed: 0, pounce: 0.02});

function pounceFor(cat, I) {
  return cat.__physicalPounce ??= {
    direction: new I.Vector3(), goal: new I.Vector3(), previous: new I.Vector3(),
    from: new I.Vector3(), to: new I.Vector3(), target: new I.Vector3(), motion: new I.Vector3(),
    cooldown: 0, elapsed: 0, locked: false, serial: 0, dodge: 0, lastMiss: -Infinity,
  };
}

function safe(engine, cat) {
  return cat.targetId === "player" && (engine.__livingHouse?.playerTunnelTransit ||
    engine.world.nestBounds && engine.insideNest());
}

function touch(engine, cat, p, target, I, radius) {
  if (p.hit || !target || safe(engine, cat)) return;
  p.target.copy(target);
  p.target.y = cat.targetId === "player"
    ? Math.max(engine.playerEyeY ?? 0.066, (engine.playerElevation ?? 0) + 0.065)
    : target.y + 0.05;
  if (!sweptPawHit(p.from, p.to, p.target, radius)) return;
  // A paw fits under a raised table, but cannot pass through a leg or wall.
  if (!I.lineClear(cat.rig.root.position, target, 0.038, engine.world.colliders, "mouse")) return;
  p.hit = true;
  if (cat.targetId === "player") engine.playerCaught(cat);
  else {
    const mouse = engine.mice.find(m => m.member.id === cat.targetId);
    if (mouse?.member.alive) engine.mouseCaught(mouse, cat);
  }
}

// Move in short segments even at 15 Hz. Stop on contact instead of sliding
// along a wall and continuing the attack on the other side of its corner.
function travel(engine, cat, p, I, length) {
  const root = cat.rig.root.position;
  p.previous.copy(root);
  const count = Math.max(1, Math.ceil(length / 0.085));
  p.motion.copy(p.direction).multiplyScalar(length / count);
  for (let i = 0; i < count; i++) {
    const x = root.x + p.motion.x, z = root.z + p.motion.z;
    I.moveActor(root, p.motion, 0.205, engine.world.colliders, "cat");
    if (Math.abs(root.x - x) + Math.abs(root.z - z) > 0.00001) return false;
  }
  return true;
}

function aim(engine, cat, p, target, profile) {
  const h = cat.hunt, now = engine.time;
  p.goal.copy(target);
  if (h?.targetId !== cat.targetId || now - h.seenAt > 0.26) return;
  // Predict contact, including the remaining crouch. Only a witnessed turn
  // after a miss contributes to the short-lived sideways bias.
  const accuracy = clamp(profile.track + profile.pounceLead * 2 + (h.pressure ?? 0) * 0.1, 0, 1);
  const lead = accuracy * (cat.pounceTimer + p.duration * 0.85);
  p.goal.x += h.vx * lead;
  p.goal.z += h.vz * lead;
  if (cat.targetId === "player" && Math.abs(p.dodge) >= 1.45 && now - p.lastMiss < 18) {
    const bias = clamp(p.dodge * 0.055 * profile.habitRate, -0.19, 0.19);
    p.goal.x += Math.cos(cat.yaw) * bias;
    p.goal.z -= Math.sin(cat.yaw) * bias;
  }
}

function startPounce(engine, cat, p, profile, chained = false) {
  p.chained = chained; p.locked = p.hit = false; p.serial++;
  p.duration = chained ? 0.245 : 0.34;
  const fatigue = cat.hunt?.pressure ?? 0;
  const crouch = chained ? 0.26 : (cat.personality === "kitten" ? 0.365 : 0.46) - fatigue * 0.075;
  cat.pounceWindupDuration = cat.pounceTimer = Math.max(0.20, crouch * profile.windupScale);
  cat.pouncePhase = "windup"; cat.pounceCuePlayed = false;
  p.goal.copy(cat.lastSeen);
  cat.path = []; cat.pathIndex = 0;
  engine.__expansion?.performanceManager?.promoteActor(cat, 1);
  if (cat.targetId === "player") {
    engine.audio?.noise?.(0.19, 0.115, 1700);
    engine.audio?.tone?.(96, 0.23, 0.075, "triangle", 51);
  }
  return CROUCH;
}

function landed(engine, cat, p, target, blocked, profile, I) {
  const now = engine.time;
  const visible = !p.hit && !blocked && target && !safe(engine, cat) && engine.targetVisibility(cat, cat.targetId, target) > 0;
  if (visible && cat.targetId === "player" && profile.leadTime) {
    const side = (target.z - p.goal.z) * p.direction.x - (target.x - p.goal.x) * p.direction.z;
    if (Math.abs(side) > 0.16) {
      p.dodge = (now - p.lastMiss < 18 ? p.dodge * 0.72 : 0) + Math.sign(side);
      p.lastMiss = now;
    }
  }
  if (visible && !p.chained && distance(cat.rig.root.position, target) <= profile.pounceRange * 0.81 &&
      (stableHash(`${cat.id}:${engine.snapshot.night}:${p.serial}:second`) % 1000) / 1000 < profile.followUp &&
      !catAttackBusy(engine, cat) && I.lineClear(cat.rig.root.position, target, 0.205, engine.world.colliders, "cat")) {
    cat.lastSeen.copy(target);
    return startPounce(engine, cat, p, profile, true);
  }
  cat.pouncePhase = "recover"; cat.pounceTimer = profile.recovery + (blocked ? 0.24 : p.chained ? 0.14 : 0);
  cat.path = []; cat.pathIndex = 0;
  engine.emitNoise(cat.rig.root.position, blocked ? 0.65 : 0.32);
  return IDLE;
}

export function updatePhysicalPounce(engine, cat, delta, I, followChase) {
  const p = pounceFor(cat, I), profile = catDifficultyProfile(engine), root = cat.rig.root.position;
  if (cat.pouncePhase === "recover") {
    cat.pounceTimer -= delta;
    if (cat.pounceTimer <= 0) {
      cat.pouncePhase = "none"; p.cooldown = engine.time + profile.recovery * 0.55; cat.pathTimer = 0;
    }
    return IDLE;
  }
  const target = engine.targetPosition(cat.targetId);
  if (cat.pouncePhase === "windup") {
    p.duration ??= 0.34;
    if (!p.locked && target && !safe(engine, cat) && engine.targetVisibility(cat, cat.targetId, target) > 0) {
      aim(engine, cat, p, target, profile);
    }
    cat.pounceTimer -= delta;
    if (cat.pounceTimer <= (cat.pounceWindupDuration ?? 0.4) * (1 - profile.track)) p.locked = true;
    cat.yaw = engine.yawToward(root, p.goal); cat.rig.root.rotation.y = cat.yaw;
    if (cat.pounceTimer <= 0) {
      p.direction.copy(p.goal).sub(root).setY(0).normalize();
      // A shorter second leap cannot cover another full sprint.
      const cap = (profile.pounceRange + 1.18) * (p.chained ? 0.73 : 1);
      p.travel = clamp(distance(root, p.goal) + 0.12, 0.32, cap);
      p.elapsed = 0; cat.pouncePhase = "flight"; cat.pounceTimer = p.duration;
    }
    return CROUCH;
  }
  if (cat.pouncePhase !== "flight") return followChase();
  const dt = Math.min(delta, cat.pounceTimer);
  const speed = p.travel / p.duration;
  const clear = travel(engine, cat, p, I, speed * dt);
  p.elapsed += dt; cat.pounceTimer -= delta; cat.pounceVisual = clamp(p.elapsed / p.duration, 0, 1);
  for (const side of [-0.097, 0.097]) {
    const x = p.direction.x * 0.31 + p.direction.z * side;
    const z = p.direction.z * 0.31 - p.direction.x * side;
    p.from.set(p.previous.x + x, 0.09, p.previous.z + z);
    p.to.set(root.x + x, 0.09, root.z + z);
    touch(engine, cat, p, target, I, 0.139);
  }
  if (cat.pouncePhase !== "flight") return IDLE;
  if (cat.pounceTimer <= 0 || !clear) {
    p.locked = false; cat.pounceVisual = 0;
    return landed(engine, cat, p, target, !clear, profile, I);
  }
  return { speed, pounce: cat.pounceVisual };
}

function sweepPoint(point, root, p, side, t) {
  const arc = side * (1.1 - t * 1.55);
  const forward = 0.465 * Math.cos(arc), across = 0.425 * Math.sin(arc);
  return point.set(root.x + p.direction.x * forward - p.direction.z * across, 0.084,
    root.z + p.direction.z * forward + p.direction.x * across);
}

function startSweep(engine, cat, p, target, profile) {
  const s = cat.__pawSweep ??= {};
  const root = cat.rig.root.position;
  p.hit = false;
  const yaw = cat.yaw, dx = target.x - root.x, dz = target.z - root.z;
  const across = dx * Math.cos(yaw) - dz * Math.sin(yaw);
  s.side = Math.sign(across) || 1;
  s.phase = "windup"; s.progress = 0; s.duration = 0.205 * profile.windupScale;
  const angle = Math.atan2(across, -Math.sin(yaw) * dx - Math.cos(yaw) * dz);
  cat.yaw = yaw - clamp(angle, -0.52, 0.52);
  cat.rig.root.rotation.y = cat.yaw;
  p.direction.set(-Math.sin(cat.yaw), 0, -Math.cos(cat.yaw));
  // Carry momentum through passing mice. Slow for a grab by the lip of cover.
  const h = cat.hunt;
  const closing = h && engine.time - h.seenAt < 0.26 ? h.vx * p.direction.x + h.vz * p.direction.z : 0;
  s.speed = clamp((distance(root, target) - 0.43) / (s.duration + 0.105) + closing, 0.08, 3.15);
  engine.__expansion?.performanceManager?.promoteActor(cat, 0.75);
}

function advanceSweep(engine, cat, p, delta, target, profile, I) {
  const s = cat.__pawSweep;
  const old = s.progress;
  s.progress = Math.min(1, old + delta / s.duration);
  const moved = travel(engine, cat, p, I, delta * s.speed);
  if (s.phase === "flight") {
    sweepPoint(p.from, p.previous, p, s.side, old);
    sweepPoint(p.to, cat.rig.root.position, p, s.side, s.progress);
    touch(engine, cat, p, target, I, 0.155);
  }
  if (s.progress === 1) {
    if (s.phase === "windup") { s.phase = "flight"; s.progress = 0; s.duration = 0.17; }
    else {
      s.phase = "none"; cat.pathTimer = 0;
      p.cooldown = engine.time + profile.recovery * 0.62;
    }
  }
  return { speed: moved ? s.speed : 0, pounce: 0 };
}

// Retain the game's path planner and sight timers. Its old automatic windup
// is intercepted here so even close-range attacks have a visible commitment.
export function updateGroundChase(engine, cat, dt, I, base) {
  const p = pounceFor(cat, I), profile = catDifficultyProfile(engine);
  const target = engine.targetPosition(cat.targetId), root = cat.rig.root.position;
  if (cat.pouncePhase !== "none") return updatePhysicalPounce(engine, cat, dt, I, () => IDLE);
  if (cat.__pawSweep?.phase === "windup" || cat.__pawSweep?.phase === "flight") {
    return advanceSweep(engine, cat, p, dt, target, profile, I);
  }
  const ready = target && engine.time >= p.cooldown && !safe(engine, cat) && !catAttackBusy(engine, cat);
  if (ready && cat.lostSightTimer <= 0 && distance(root, target) < 0.88 &&
      engine.targetVisibility(cat, cat.targetId, target) > 0 &&
      I.lineClear(root, target, 0.038, engine.world.colliders, "mouse")) {
    startSweep(engine, cat, p, target, profile);
    return advanceSweep(engine, cat, p, dt, target, profile, I);
  }
  const result = base.call(engine, cat, dt);
  if (cat.state !== "chase") return result;
  if (cat.pouncePhase === "windup") { cat.pouncePhase = "none"; cat.pathTimer = 0; }
  if (!ready || cat.lostSightTimer > 0 || distance(root, target) >= profile.pounceRange ||
      !I.lineClear(root, target, 0.205, engine.world.colliders, "cat")) return result;
  return startPounce(engine, cat, p, profile);
}

registerCharacterVisualStage("running-paw-sweep", (cat, context) => {
  if (context.kind !== "cat" || !cat.__pawSweep) return;
  const s = cat.__pawSweep;
  const leg = cat.rig.legs[s.side < 0 ? 0 : 1];
  if (s.phase === "none") { leg.rotation.z = 0; return; }
  const windup = s.phase === "windup";
  const t = windup ? s.progress : 1;
  leg.rotation.x = 0.92 * t;
  leg.rotation.z = s.side * (windup ? 1.05 * t : 1.05 - 1.8 * s.progress);
  cat.rig.body.rotation.z -= s.side * 0.11 * t;
}, 26);
