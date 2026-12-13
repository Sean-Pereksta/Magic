// Only a sight sample can start a pursuit. Ground routing, tunnels and the
// shared sight budget remain in the existing engine. Airborne movement uses
// foot height in metres, independent of the procedural rig's local bounce.
import { catDifficultyProfile } from "./hearthmouse-cat-difficulty.mjs";
import { catAttackBusy } from "./hearthmouse-cat-attacks.mjs";
import { registerCharacterVisualStage } from "./hearthmouse-performance-manager.mjs";
import { clamp, distance, sweptPawHit } from "./hearthmouse-survival-core.mjs";

const TACTICS = {
  // Mabel checks the last ledge for longer. Biscuit can skip a step but needs
  // longer to regain balance. Pepper moves to cut off the witnessed heading.
  mabel:   { rise: 1.12, span: 1.85, memory: 3.3, spring: 0.36, speed: 1.65, balance: 0.23, lead: 0 },
  biscuit: { rise: 1.38, span: 2.22, memory: 1.9, spring: 0.25, speed: 2.25, balance: 0.48, lead: 0 },
  pepper:  { rise: 1.04, span: 1.95, memory: 2.8, spring: 0.4, speed: 1.9, balance: 0.26, lead: 0.34 },
};
const tactics = cat => TACTICS[cat.id] ?? TACTICS.mabel;
const solids = engine => engine.world.giantSolids ?? engine.world.colliders;
const PAD = 0.218;
const IDLE = Object.freeze({ speed: 0, pounce: 0 });
const floorOf = box => box?.maxY ?? 0;
const attacking = kind => kind === "strike" || kind === "plunge";
const attackWindup = profile => Math.max(.22, .33 * profile.windupScale);
const usesCover = engine => engine.catDifficulty === "hard" || engine.catDifficulty === "nightmare";
const protectedMouse = engine => engine.__livingHouse?.playerTunnelTransit ||
  (engine.world.nestBounds && engine.insideNest?.());

export function catLanding(box) {
  if (box.active === false || box.maxY < 0.15 || box.maxX - box.minX < 0.46 || box.maxZ - box.minZ < 0.46) return false;
  if (box.giant || box.catLanding !== undefined) return box.catLanding === true;
  if (box.grippable) return true;
  return /(?:-base|-top|-desk|-trunk|-cabinet[s]?|-carcass|-basket-\d|-machine-\d|-hamper|tv-console|bath-tub)$/.test(box.name);
}

function onTop(box, point, out = point.clone()) {
  return out.set(clamp(point.x, box.minX + PAD, box.maxX - PAD), box.maxY,
    clamp(point.z, box.minZ + PAD, box.maxZ - PAD));
}

// A swept body box, including headroom. A ray alone would let the cat pass
// through railings and tunnels. A floor touching the paws isn't a blockage.
function blocked(boxes, a, b, radius = 0.185, height = 0.38) {
  const minX = Math.min(a.x, b.x) - radius, maxX = Math.max(a.x, b.x) + radius;
  const minZ = Math.min(a.z, b.z) - radius, maxZ = Math.max(a.z, b.z) + radius;
  const minY = Math.min(a.y, b.y) + 0.002, maxY = Math.max(a.y, b.y) + height;
  for (const c of boxes) {
    if (c.active === false || c.minX >= maxX || c.maxX <= minX || c.minZ >= maxZ || c.maxZ <= minZ ||
      c.maxY <= minY || (c.minY ?? 0) >= maxY) continue;
    let enter = 0, exit = 1;
    if (a.x !== b.x) {
      const x1 = (c.minX - radius - a.x) / (b.x - a.x), x2 = (c.maxX + radius - a.x) / (b.x - a.x);
      enter = Math.max(enter, Math.min(x1, x2)); exit = Math.min(exit, Math.max(x1, x2));
    }
    if (a.z !== b.z) {
      const z1 = (c.minZ - radius - a.z) / (b.z - a.z), z2 = (c.maxZ + radius - a.z) / (b.z - a.z);
      enter = Math.max(enter, Math.min(z1, z2)); exit = Math.min(exit, Math.max(z1, z2));
    }
    if (a.y !== b.y) {
      const y1 = ((c.minY ?? 0) - height - a.y) / (b.y - a.y), y2 = (c.maxY - 0.002 - a.y) / (b.y - a.y);
      enter = Math.max(enter, Math.min(y1, y2)); exit = Math.min(exit, Math.max(y1, y2));
    }
    if (enter <= exit) return true;
  }
  return false;
}

// Spring upward before moving the hips over the lip. Running the same curve
// backwards yields a drop with a clear departure from the edge.
function arc(from, to, t, out) {
  if (from.y > to.y) return arc(to, from, 1 - t, out);
  const rise = to.y - from.y;
  const lift = Math.min(0.46, rise * 1.6);
  const u = clamp((t - lift) / (1 - lift), 0, 1);
  const h = lift ? Math.max(0, 1 - t / lift) : 0;
  out.lerpVectors(from, to, u * u * (3 - 2 * u));
  out.y = to.y - rise * h * h + Math.sin(t * Math.PI) * 0.15;
  return out;
}

function clearArc(boxes, from, to) {
  // Reuse a small broad phase over all subdivisions, even in a full house.
  if (boxes.length > 32) {
    const minX = Math.min(from.x, to.x) - 0.2, maxX = Math.max(from.x, to.x) + 0.2;
    const minZ = Math.min(from.z, to.z) - 0.2, maxZ = Math.max(from.z, to.z) + 0.2;
    const low = Math.min(from.y, to.y), high = Math.max(from.y, to.y) + 0.55;
    boxes = boxes.filter(c => c.minX < maxX && c.maxX > minX && c.minZ < maxZ && c.maxZ > minZ &&
      c.maxY > low && (c.minY ?? 0) < high);
  }
  const a = from.clone(), b = to.clone();
  for (let step = 1; step <= 14; step++) {
    arc(from, to, step / 14, b);
    if (blocked(boxes, a, b)) return false;
    a.copy(b);
  }
  return true;
}

function floorApproaches(box, origin, aim) {
  const near = onTop(box, origin), far = onTop(box, aim);
  const points = [];
  for (const p of [near, far]) {
    points.push(p.clone().set(box.minX - 0.45, 0, p.z), p.clone().set(box.maxX + 0.45, 0, p.z),
      p.clone().set(p.x, 0, box.minZ - 0.45), p.clone().set(p.x, 0, box.maxZ + 0.45));
    if (distance(near, far) < 0.12) break;
  }
  points.sort((a, b) => distance(a, origin) - distance(b, origin));
  return points;
}

// Reverse breadth-first search over usable surfaces near the sighting. Each
// edge includes the run-up, launch and landing. Check actual geometry instead
// of inferring connectivity from centre-to-centre distance or room labels.
export function planCatAscent(boxes, cat, perch, goal, aim, avoid = null) {
  if (!goal || !catLanding(goal)) return null;
  const origin = cat.rig.root.position, style = tactics(cat);
  const platforms = boxes.filter(b => catLanding(b) && b.minX < aim.x + 5 && b.maxX > aim.x - 5 &&
    b.minZ < aim.z + 5 && b.maxZ > aim.z - 5);
  const queue = [{ box: goal, end: onTop(goal, aim), steps: [] }], visited = new Set([goal]);
  let choice = null, lowestCost = Infinity;
  for (let i = 0; i < queue.length && i < 24; i++) {
    const { box, end, steps } = queue[i];
    if (box === perch && !blocked(boxes, origin, end)) return steps;
    if (steps.length >= 7) continue;
    if (!perch && box.maxY <= style.rise) {
      for (const start of floorApproaches(box, origin, end)) {
        if (avoid && distance(avoid, start) < 0.2) continue;
        // Prefer the nearby staircase to a shorter chain in another room.
        const cost = distance(start, origin) + steps.length * 0.9;
        if (cost >= lowestCost) break;
        const stop = onTop(box, start);
        if (!blocked(boxes, stop, end) && clearArc(boxes, start, stop)) {
          choice = [{ start, stop, source: null, dest: box }, ...steps];
          lowestCost = cost;
          break;
        }
      }
    }
    if ((steps.length + 1) * 0.9 >= lowestCost) continue;
    for (const source of platforms) {
      if (visited.has(source) || Math.abs(source.maxY - box.maxY) > style.rise) continue;
      const start = onTop(source, end), stop = onTop(box, start);
      if (distance(start, stop) > style.span || blocked(boxes, stop, end) || !clearArc(boxes, start, stop)) continue;
      if (source === perch && blocked(boxes, origin, start)) continue;
      visited.add(source);
      queue.push({ box: source, end: start, steps: [{ source, dest: box, start, stop }, ...steps] });
    }
  }
  return choice;
}

function pursuitFor(cat) {
  const make = () => cat.rig.root.position.clone().set(0, 0, 0);
  return cat.__giantPursuit ??= {
    phase: "none", kind: null, height: 0, goal: null, perch: null, path: null, trail: [],
    seenAt: -Infinity, nextPlan: 0, seen: make(), aim: make(), previous: make(), next: make(), approach: make(),
    pawStart: make(), pawEnd: make(), target: make(), velocity: make(), nextVault: 0,
    result: { speed: 0, pounce: 0 },
  };
}

function witness(engine, cat, target) {
  if (target?.id !== "player" || !(target.visible > 0) || !target.position || protectedMouse(engine)) return;
  const y = Math.max(0, (engine.playerEyeY ?? 0.066) - 0.066, engine.playerElevation ?? 0);
  if (y < 0.12 && !cat.__giantPursuit && (!usesCover(engine) || cat.state !== "chase")) return;
  const s = pursuitFor(cat);
  // Measure across consecutive sightings. A tunnel exit or a missed sample
  // cannot drag a committed attack across a room.
  const dt = engine.time - s.seenAt;
  if (dt > 0 && dt < .25 && distance(target.position, s.seen) < dt * 2.4) {
    s.velocity.copy(target.position).sub(s.seen).setY(0).multiplyScalar(1 / dt);
  } else s.velocity.set(0, 0, 0);
  s.seen.copy(target.position).setY(y);
  s.seenAt = engine.time;
  // Only extrapolate a recently witnessed velocity, never the live input.
  const lead = tactics(cat).lead * catDifficultyProfile(engine).leadTime / 0.4;
  s.aim.copy(s.seen);
  if (lead && cat.hunt?.targetId === "player" && engine.time - cat.hunt.seenAt < 0.25) {
    s.aim.x += cat.hunt.vx * lead; s.aim.z += cat.hunt.vz * lead;
  }
  let goal = null, best = Infinity;
  if (y > 0.12) {
    const t = engine.__survival?.traversal;
    const climb = t?.climb?.route ?? t?.hang;
    // When the mouse is visibly on a ladder, use the far lip instead of
    // dropping pursuit halfway between its lower and upper landings.
    const near = engine.world.giantGrid?.queryAabb(s.seen.x - 0.4, s.seen.z - 0.4,
      s.seen.x + 0.4, s.seen.z + 0.4, s.candidates ??= []) ?? solids(engine);
    for (const b of near) {
      if (!catLanding(b)) continue;
      const gap = Math.hypot(Math.max(0, b.minX - s.seen.x, s.seen.x - b.maxX), Math.max(0, b.minZ - s.seen.z, s.seen.z - b.maxZ));
      const dy = b.maxY - y;
      if (climb?.collider === b && gap <= 0.39 && dy <= 1.35) { goal = b; break; }
      if (gap > 0.1 || dy > 0.13 || dy < -0.43) continue;
      const score = gap * 3 + Math.abs(dy);
      if (score < best) { best = score; goal = b; }
    }
  }
  if (s.goal !== goal) {
    s.path = s.avoid = null;
    s.goal = goal;
    s.nextPlan = 0;
  }
}

function face(engine, cat, point) {
  if (distance(point, cat.rig.root.position) > 0.001) cat.yaw = engine.yawToward(cat.rig.root.position, point);
  cat.rig.root.rotation.y = cat.yaw;
}

function walkTop(engine, cat, s, point, dt) {
  const p = cat.rig.root.position, d = distance(p, point);
  face(engine, cat, point);
  const step = Math.min(d, dt * tactics(cat).speed);
  if (step <= 0) return IDLE;
  s.next.lerpVectors(p, point, step / d);
  if (blocked(solids(engine), p, s.next)) return IDLE;
  p.copy(s.next);
  s.result.speed = step / dt;
  return s.result;
}

function spring(engine, cat, s, edge, kind) {
  const style = tactics(cat), attack = attacking(kind), profile = catDifficultyProfile(engine);
  s.phase = "windup"; s.kind = kind; s.edge = edge; s.progress = 0;
  s.remaining = attack ? attackWindup(profile) : Math.max(.22, style.spring * profile.windupScale);
  s.duration = kind === "strike" ? .27 : kind === "plunge" ? .39 :
    kind === "climb" ? 0.64 : 0.31 + distance(edge.start, edge.stop) / 8;
  s.reverse = s.hit = false;
  face(engine, cat, attack ? s.target : edge.stop);
  if (attack) {
    cat.pouncePhase = "windup";
    cat.pounceWindupDuration = cat.pounceTimer = s.remaining;
    engine.showMessage?.(kind === "plunge" ? "Cat above! Dodge sideways." : "Paws up! Dodge sideways.", 0.7);
  }
  engine.__expansion?.performanceManager?.promoteActor(cat, 1.2);
}

function strikeContact(engine, cat, s, prevT, t) {
  if (s.hit || cat.state !== "chase" || cat.targetId !== "player" || protectedMouse(engine)) return;
  const target = engine.targetPosition("player");
  if (!target) return;
  s.target.copy(target).setY(Math.max(engine.playerEyeY ?? 0.066, (engine.playerElevation ?? 0) + 0.066));
  const x = -Math.sin(cat.yaw), z = -Math.cos(cat.yaw);
  for (const side of [-0.072, 0.072]) {
    const a = 0.025 + prevT * 0.28, b = 0.025 + t * 0.28;
    s.pawStart.set(s.previous.x + x * a + z * side, s.previous.y + 0.075, s.previous.z + z * a - x * side);
    s.pawEnd.set(s.next.x + x * b + z * side, s.next.y + 0.075, s.next.z + z * b - x * side);
    if (sweptPawHit(s.pawStart, s.pawEnd, s.target) && !blocked(solids(engine), s.next, s.target, 0.03, 0.09)) {
      s.hit = true;
      engine.playerCaught(cat);
      return;
    }
  }
}

function recover(engine, cat, s, failed) {
  if (attacking(s.kind)) cat.pouncePhase = "recover";
  s.phase = "recover";
  s.remaining = attacking(s.kind) ? catDifficultyProfile(engine).recovery : tactics(cat).balance;
  if (failed) { s.remaining += 0.32; s.path = null; }
  cat.path = []; cat.pathIndex = 0; cat.pathTimer = 0;
  s.nextPlan = engine.time + s.remaining;
}

function advanceSpring(engine, cat, s, dt) {
  const { edge, kind } = s, attack = attacking(kind);
  if (s.phase === "recover") {
    s.remaining -= dt;
    if (attack) cat.pounceTimer = s.remaining;
    if (s.remaining <= 0) { s.phase = "none"; s.kind = null; cat.pouncePhase = "none"; }
    return IDLE;
  }
  if (s.phase === "windup") {
    s.remaining -= dt;
    if (attack) {
      cat.pounceTimer = s.remaining;
      // Reconsider once per new sighting, only in the early crouch. A sharp
      // reversal or changing floors leaves the first trajectory intact.
      if (s.remaining > .11 && s.aimAt !== s.seenAt && s.velocity.lengthSq() > .01 &&
          (kind === "plunge" ? s.seen.y < .12 : s.goal === s.perch)) {
        if (aimStrike(engine, cat, s, kind, s.remaining)) {
          edge.stop.copy(s.approach);
          face(engine, cat, s.target);
        }
      }
    }
    if (s.remaining > 0) return IDLE;
    if (edge.dest?.active === false || !clearArc(solids(engine), edge.start, edge.stop)) {
      recover(engine, cat, s, true);
      return IDLE;
    }
    s.phase = "flight";
    if (attack) cat.pouncePhase = "flight";
  }
  const p = cat.rig.root.position;
  const previous = s.progress;
  const t = clamp(previous + (s.reverse ? -dt : dt) / s.duration, 0, 1);
  s.previous.copy(p);
  if (kind === "strike") {
    s.next.lerpVectors(edge.start, edge.stop, t);
    s.next.y += Math.sin(Math.PI * t) * 0.055;
  } else arc(edge.start, edge.stop, t, s.next);
  // Re-check live geometry during flight. A closing door or a shifted prop
  // sends the cat back along its clear arc, never through the obstruction.
  if (blocked(solids(engine), p, s.next) || (!s.reverse && edge.dest?.active === false)) {
    if (kind === "strike") {
      s.height = p.y = floorOf(s.perch);
      recover(engine, cat, s, true);
    }
    else s.reverse = true;
    return IDLE;
  }
  s.progress = t;
  p.copy(s.next); s.height = p.y;
  if (attack && !s.reverse) strikeContact(engine, cat, s, previous, t);
  if (t === 1 || (s.reverse && t === 0)) {
    if (!s.reverse && kind !== "strike") {
      if (kind === "plunge") { s.trail.length = 0; s.path = null; }
      else if (kind === "drop") s.trail.pop();
      else { s.trail.push(edge); s.path?.shift(); }
      s.perch = edge.dest;
    }
    s.height = p.y = floorOf(s.perch);
    recover(engine, cat, s, s.reverse);
  }
  return IDLE;
}

function retreat(engine, cat, s, dt) {
  const edge = s.trail.at(-1);
  if (!edge) return IDLE;
  const p = cat.rig.root.position;
  if (distance(p, edge.stop) > 0.02) return walkTop(engine, cat, s, edge.stop, dt);
  spring(engine, cat, s, { start: p.clone(), stop: edge.start, source: edge.dest, dest: edge.source }, "drop");
  return IDLE;
}

// Vault a chest or bench as the runner rounds its corner. Forecast from the
// last witnessed heading and demand a clear jump from here to the far lip.
function tryVault(engine, cat, s) {
  const p = cat.rig.root.position, style = tactics(cat);
  if (!usesCover(engine) || s.seen.y >= .12 || engine.time < s.nextVault ||
      distance(p, s.seen) > 3.5 || catAttackBusy(engine, cat)) return false;
  s.nextVault = engine.time + .6;
  const crossing = s.target.copy(s.seen).addScaledVector(s.velocity, .55);
  const near = engine.world.giantGrid?.queryAabb(p.x - 2, p.z - 2, p.x + 2, p.z + 2,
    s.candidates ??= []) ?? solids(engine);
  for (const b of near) {
    if (!catLanding(b) || b.maxY > style.rise || !blocked([b], p, crossing)) continue;
    const lip = onTop(b, crossing, s.approach);
    if (distance(p, lip) > style.span || distance(lip, crossing) > style.span ||
        !clearArc(solids(engine), p, lip)) continue;
    s.nextVault = engine.time + 5;
    spring(engine, cat, s, { start: p.clone(), stop: lip.clone(), source: null, dest: b }, "leap");
    return true;
  }
  return false;
}

// The paws land ahead of the chest. Stop short so that the contact arc,
// not the centre of the body, crosses the runner's predicted path.
function aimStrike(engine, cat, s, kind, windup) {
  const p = cat.rig.root.position, drop = kind === "plunge", profile = catDifficultyProfile(engine);
  s.aimAt = s.seenAt;
  const horizon = windup + (drop ? .39 : .24) + engine.time - s.seenAt;
  const lead = horizon * Math.min(1, profile.leadTime * 2);
  s.target.copy(s.seen).addScaledVector(s.velocity, lead);
  const d = distance(p, s.target);
  if (d > tactics(cat).span + .22) return false;
  if (s.phase === "windup" && d > .1 &&
      (p.x - s.target.x) * Math.sin(cat.yaw) + (p.z - s.target.z) * Math.cos(cat.yaw) < .6 * d) return false;
  const stop = s.approach.copy(s.target).lerp(p, Math.min(1, (drop ? .28 : .2) / Math.max(.01, d)));
  if (drop) {
    stop.y = 0;
    return clearArc(solids(engine), p, stop);
  }
  onTop(s.perch, stop, stop);
  return !blocked(solids(engine), p, stop);
}

function pursue(engine, cat, s, dt) {
  if (s.phase !== "none") return advanceSpring(engine, cat, s, dt);
  const p = cat.rig.root.position;
  const age = engine.time - s.seenAt;
  const canStrike = cat.targetId === "player" && cat.state === "chase" && age <= .17 &&
    !protectedMouse(engine) && !catAttackBusy(engine, cat);
  if (canStrike && s.perch && !s.goal && s.seen.y < .12 &&
      s.perch.maxY <= tactics(cat).rise && engine.time >= (s.nextDrop ?? 0)) {
    s.nextDrop = engine.time + .13;
    if (aimStrike(engine, cat, s, "plunge", attackWindup(catDifficultyProfile(engine)))) {
      spring(engine, cat, s, { start: p.clone(), stop: s.approach.clone(), source: s.perch, dest: null }, "plunge");
      return IDLE;
    }
  }
  if (cat.targetId !== "player" || cat.state !== "chase" || age > tactics(cat).memory || !s.goal || s.goal.active === false) {
    s.path = null;
    if (s.perch) return retreat(engine, cat, s, dt);
    return null;
  }
  cat.lostSightTimer = age > 0.18 ? age : 0;
  if (s.perch === s.goal) {
    s.path = null;
    const d = distance(p, s.seen);
    const profile = catDifficultyProfile(engine);
    if (canStrike && d <= profile.pounceRange && Math.abs(s.seen.y - p.y) < 0.16 &&
        aimStrike(engine, cat, s, "strike", attackWindup(profile))) {
      spring(engine, cat, s, { start: p.clone(), stop: s.approach.clone(), source: s.perch, dest: s.perch }, "strike");
      return IDLE;
    }
    const approach = onTop(s.perch, s.aim, s.approach);
    if (distance(p, approach) <= 0.02) {
      // A mouse at the rim can be behind the cat's landing point. Turn to
      // check the last sighting instead of staring into the empty tabletop.
      face(engine, cat, s.seen);
      return IDLE;
    }
    return walkTop(engine, cat, s, approach, dt);
  }
  if (s.trail.length >= 7 || s.trail.some(edge => edge.source === s.goal)) return retreat(engine, cat, s, dt);
  if (!s.path && engine.time >= s.nextPlan) {
    s.nextPlan = engine.time + 0.65;
    s.path = planCatAscent(solids(engine), cat, s.perch, s.goal, s.aim, s.avoid);
    s.avoid = null;
    if (s.path?.length && !s.perch) {
      const start = s.path[0].start;
      engine.planCatPath(cat, start);
      if (cat.pathReachable === false) { s.path = null; s.avoid = start; }
    }
  }
  const edge = s.path?.[0];
  if (!edge) return s.perch ? retreat(engine, cat, s, dt) : null;
  if (distance(p, edge.start) > (s.perch ? 0.025 : 0.15)) {
    if (s.perch) return walkTop(engine, cat, s, edge.start, dt);
    s.result.speed = engine.followCatPath(cat, dt, 2.65);
    if (cat.stuckTimer > 0.3 || cat.pathIndex >= cat.path.length) { s.avoid = edge.start; s.path = null; }
    return s.result;
  }
  const kind = edge.stop.y - p.y > 0.69 && cat.id !== "biscuit" ? "climb" : "leap";
  spring(engine, cat, s, { ...edge, start: p.clone() }, kind);
  return IDLE;
}

export function installGiantPredators(I = globalThis.window?.HearthmouseInternals) {
  const p = I?.Engine?.prototype;
  if (!p?.__survivalUpgradeInstalled) return false;
  if (p.__giantPredatorsInstalled) return true;
  Object.defineProperty(p, "__giantPredatorsInstalled", { value: true });
  const vision = p.processCatVision, chase = p.updateCatChase, updateCats = p.updateCats;
  const scan = p.scanCatVision;
  p.scanCatVision = function sampleHeightChange(cat) {
    // The older chase fast path only knows the timer. Let the inner indexed
    // sample validate both heights and any newly closed door on ascent.
    if (cat.state === "chase" && (this.playerElevation > 0.04 || cat.__giantPursuit?.height > 0.04)) {
      cat.__chaseVisibilitySamples?.delete("player");
    }
    return scan.call(this, cat);
  };
  p.processCatVision = function verticalSighting(cat, target, interval) {
    const result = vision.call(this, cat, target, interval);
    witness(this, cat, target);
    return result;
  };
  p.updateCatChase = function verticalChase(cat, dt) {
    const s = cat.__giantPursuit;
    const free = cat.pouncePhase === "none" && cat.__pawSweep?.phase !== "windup" && cat.__pawSweep?.phase !== "flight";
    if (s && (s.phase !== "none" || s.perch || (s.goal && free))) {
      const result = pursue(this, cat, s, dt);
      if (result) return result;
    } else if (s && free && cat.targetId === "player" && this.time - s.seenAt < .35 &&
               !protectedMouse(this) && tryVault(this, cat, s)) {
      return IDLE;
    }
    return chase.call(this, cat, dt);
  };
  // An interrupted chase (for example, a mouse entering a tunnel) still has
  // to land and descend before the 2D patrol controller may take over.
  for (const key of ["updateCatPatrol", "updateCatSearchMotion", "followCatPath"]) {
    const base = p[key];
    p[key] = function holdPatrolUntilLanding(cat, ...args) {
      const s = cat.__giantPursuit;
      if (s && (s.perch || s.phase !== "none")) return 0;
      return base.call(this, cat, ...args);
    };
  }
  p.updateCats = function finishInterruptedLeap(dt) {
    const result = updateCats.call(this, dt);
    for (const cat of this.cats) {
      const s = cat.__giantPursuit;
      if (!s || (!s.perch && s.phase === "none")) continue;
      cat.rig.root.position.y = s.height;
      if (cat.state !== "chase") pursue(this, cat, s, dt);
    }
    return result;
  };
  return true;
}

// The bundled rig sets root.y to its local pounce bob during animation.
// Restore the physical feet before skinning and add a reaching/hauling pose.
registerCharacterVisualStage("vertical-cat-footing", (cat, context) => {
  if (context.kind !== "cat") return;
  const s = cat.__giantPursuit;
  if (s && (s.perch || s.phase !== "none")) cat.rig.root.position.y = s.height;
}, -5);

registerCharacterVisualStage("vertical-cat-reach", (cat, context) => {
  if (context.kind !== "cat") return;
  const s = cat.__giantPursuit;
  if (!s || (!s.perch && s.phase === "none")) return;
  const { rig } = cat;
  if (s.phase === "windup" && !attacking(s.kind)) {
    rig.chest.position.y -= 0.065;
    rig.headPivot.rotation.x -= 0.28;
    for (let i = 2; i < rig.legs.length; i++) rig.legs[i].rotation.x = 0.65;
  } else if (s.phase === "flight") {
    const wave = Math.sin(Math.PI * s.progress), reach = s.kind === "climb" ? 1.4 : 0.94;
    rig.body.rotation.x = (s.kind === "drop" || s.kind === "plunge" ? -0.45 : 0.46) * wave;
    rig.headPivot.rotation.x -= 0.28 * wave;
    for (let i = 0; i < rig.legs.length; i++) {
      rig.legs[i].rotation.x = i < 2 ? -reach * wave : 0.68 * wave;
      if (s.kind === "climb") rig.legs[i].rotation.x += Math.sin(s.progress * 14 + i * Math.PI) * 0.25 * wave;
    }
    if (rig.tail[0]) rig.tail[0].rotation.x -= 0.5 * wave;
  }
}, 32);
