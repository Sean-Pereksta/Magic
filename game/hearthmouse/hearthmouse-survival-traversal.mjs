import { foodLoad, clamp, distance } from "./hearthmouse-survival-core.mjs";
import { isFoodPositionClear } from "./hearthmouse-habitat.mjs";

// Ground-level cat-only volumes are exclusion zones, not mouse geometry (the
// nest entrance is one). Raised cat-only furniture still becomes solid when
// the mouse climbs to its height. Use the same floor tolerance as movement.
export function isMousePassThroughCollider(collider) {
  return Boolean(collider.catOnly) && (collider.minY ?? 0) <= 0.018;
}

export function pointSupported(point, collider, elevation) {
  return collider.active !== false && !isMousePassThroughCollider(collider) && Math.abs(collider.maxY - elevation) < 0.035 &&
    point.x >= collider.minX && point.x <= collider.maxX && point.z >= collider.minZ && point.z <= collider.maxZ;
}

// Build climbable fabric/cords on actual furniture, never on arbitrary walls.
// Endpoints are tested against the live house and routes do not pierce geometry.
export function buildTraversal(engine, I) {
  const routes = [], root = engine.world.root;
  const group = new I.Group(); group.name = "mouse-traversal-fabric"; root.add(group);
  const cloth = new I.MeshStandardMaterial({ color: 0x8f6955, roughness: 0.98 });
  const cord = new I.MeshStandardMaterial({ color: 0x4b4338, roughness: 0.85 });
  for (const [name, kind] of [["coffee-table-top", "fabric"], ["window-bench-base", "fabric"], ["tv-console", "cord"], ["study-desk", "cord"]]) {
    const box = engine.world.colliders.find(c => c.name === name);
    if (!box || box.maxY < 0.15 || box.maxY > 1.1) continue;
    for (const side of [1, -1]) {
      const x = side > 0 ? box.maxX : box.minX, z = (box.minZ + box.maxZ) / 2;
      const start = new I.Vector3(x + side * 0.16, 0.025, z);
      if (!isFoodPositionClear(start, engine.world.colliders.filter(c => !c.catOnly), 0.06)) continue;
      const top = new I.Vector3(x - side * 0.12, box.maxY, z);
      const mesh = new I.Mesh(new I.BoxGeometry(kind === "cord" ? 0.024 : 0.038, box.maxY, kind === "cord" ? 0.024 : 0.26), kind === "cord" ? cord : cloth);
      mesh.name = `climb-${kind}-${name}`; mesh.position.set(x + side * 0.045, box.maxY / 2, z);
      mesh.castShadow = false; mesh.updateMatrix(); mesh.matrixAutoUpdate = false; group.add(mesh);
      routes.push({ id: name, kind, start, top, collider: box, direction: -side });
      break;
    }
  }
  routes.push(...(engine.world.giantRoutes ?? []));
  return { routes, group, climb: null, jumpUntil: -1, graceUntil: -1, hang: null, surface: "wood", nextEntry: 0, landingUntil: 0, elevation: 0, groundEye: 0.066,
    colliders: [], candidates: [], solidCopies: new WeakMap(), scratch: new I.Vector3(), previous: new I.Vector3(), motion: "scurry" };
}

export function moveTraversingPlayer(engine, state, I, motion) {
  const t = state.traversal, p = engine.playerPosition;
  if (!t || t.climb || t.hang) return;
  const floor = t.elevation;
  // Horizontal collision at the mouse's current height. Overhead furniture
  // leaves a real scurry space; walls still block at every elevation.
  t.colliders.length = 0;
  const candidates = (engine.world.giantGrid ?? engine.__expansion?.spatial?.colliders)?.queryAabb(
    p.x - 0.35, p.z - 0.35, p.x + 0.35, p.z + 0.35, t.candidates) ?? engine.world.colliders;
  for (const c of candidates) {
    if (c.active === false || isMousePassThroughCollider(c) || c.catOnly && floor < (c.minY ?? 0) - 0.07) continue;
    if (c.maxY <= floor + 0.018 || (c.minY ?? 0) > floor + 0.11) continue;
    if (c.catOnly) {
      let solid = t.solidCopies.get(c); if (!solid) { solid = { ...c, catOnly: false }; t.solidCopies.set(c, solid); }
      solid.active = c.active; t.colliders.push(solid);
    } else t.colliders.push(c);
  }
  t.previous.copy(p);
  I.moveActor(p, motion, 0.055, t.colliders, "mouse");
  const travelled = distance(p, t.previous), attempted = motion.length();
  // Scramble onto low solid objects by pressing toward them.
  if (engine.onGround && attempted > 0.001 && travelled < attempted * 0.35 && foodLoad(engine.carriedFood).bulk < 0.2) {
    t.scratch.copy(t.previous).addScaledVector(motion, Math.max(1, 0.15 / attempted));
    const step = t.colliders.find(c => c.maxY > floor && c.maxY <= floor + 0.13 &&
      t.scratch.x > c.minX && t.scratch.x < c.maxX && t.scratch.z > c.minZ && t.scratch.z < c.maxZ);
    if (step && clearAt(candidates, t.scratch.x, step.maxY, t.scratch.z)) {
      p.copy(t.scratch); t.elevation = step.maxY; t.motion = "scramble"; t.landingUntil = engine.time + 0.25;
    }
  }
  p.y = 0.025;
}

const inside = (c, x, z, pad = 0) => x >= c.minX - pad && x <= c.maxX + pad && z >= c.minZ - pad && z <= c.maxZ + pad;
const toward = (v, r) => v.x * r.direction + v.z * (r.dirZ ?? 0);
const solid = c => c.active !== false && !isMousePassThroughCollider(c);

function clearAt(candidates, x, y, z) {
  return !candidates.some(c => solid(c) && c.maxY > y + 0.005 && (c.minY ?? 0) < y + 0.108 && inside(c, x, z, 0.055));
}
function near(engine, t) {
  const { x, z } = engine.playerPosition;
  return engine.world.giantGrid?.queryAabb(x - .5, z - .5, x + .5, z + .5, t.candidates) ?? engine.world.colliders;
}

export function queueJump(engine, t) {
  const held = engine.keys.has("Space");
  if (engine.jumpQueued || (held && !t.held)) t.jumpUntil = engine.time + .14;
  t.held = held;
  engine.jumpQueued = false;
}

export function startContextClimb(engine, state) {
  const t = state.traversal;
  if (t.climb || t.hang || engine.onGround === false || engine.time < t.nextEntry || engine.playerVelocity.length() < 0.09) return;
  for (const route of t.routes) {
    if (route.collider.active === false || Math.abs((route.base ?? 0) - t.elevation) > .055 ||
        distance(engine.playerPosition, route.start) > (route.radius ?? 0.23) || toward(engine.playerVelocity, route) < 0.085) continue;
    const load = foodLoad(engine.carriedFood);
    if (route.kind !== "lift" && load.bulk > (route.kind === "cord" ? 0.09 : 0.15)) {
      if (engine.time >= (state.nextLoadHint ?? 0)) { engine.showMessage?.("Too bulky to climb. Drop the food first.", 1.8); state.nextLoadHint = engine.time + 4; }
      return;
    }
    const from = engine.playerPosition.clone();
    const candidates = near(engine, t);
    if (!clearAt(candidates,route.top.x,route.top.y,route.top.z)) continue;
    t.climb = { route, from, base: t.elevation, started: engine.time,
      duration: (.24 + (route.top.y - t.elevation) * (route.kind === "cord" ? 1.3 : route.kind === "ladder" ? .74 : .96)) / load.speed };
    t.motion = "climb";
    t.jumpUntil = -1;
    engine.emitNoise(engine.playerPosition, route.kind === "fabric" ? .09 : .24);
    engine.observePlayerHabit?.(`furniture:${route.id}`, route.start);
    return;
  }
}

function release(engine, t) {
  if (t.climb?.route.platform) t.climb.route.platform.position.y = 0;
  t.climb = t.hang = null;
  t.nextEntry = engine.time + .36;
  t.motion = "drop";
  engine.onGround = false;
  engine.verticalVelocity = 0;
}

function land(engine, t, height, surface) {
  if (!engine.onGround || t.climb) {
    t.motion = "land";
    t.landingUntil = engine.time + .23;
    if (engine.verticalVelocity < -1.5) engine.emitNoise(engine.playerPosition, Math.min(1.45, -engine.verticalVelocity * .21) * (surface === "carpet" ? .45 : 1));
  } else if (engine.time > t.landingUntil) t.motion = "scurry";
  t.surface = surface;
  t.climb = null;
  t.elevation = height;
  engine.verticalVelocity = 0;
  engine.onGround = true;
  t.graceUntil = engine.time + .095;
}

// A rim can catch the front paws only when the mouse is actually reaching
// toward it. No snapping across gaps, closed doors or the underside of a shelf.
function tryGrab(engine, t, boxes) {
  if (engine.time < t.nextEntry || foodLoad(engine.carriedFood).bulk >= .2) return false;
  const p = engine.playerPosition, v = engine.playerVelocity;
  for (const c of boxes) {
    if (!c.grippable || !solid(c) || c.maxY < t.elevation + .005 || c.maxY > t.elevation + .156) continue;
    const dx = clamp(p.x,c.minX,c.maxX) - p.x, dz = clamp(p.z,c.minZ,c.maxZ) - p.z;
    const d = Math.hypot(dx,dz);
    if (d < .001 || d > .102 || (dx*v.x+dz*v.z)/d < .08) continue;
    const top = p.clone().set(clamp(p.x,c.minX+.09,c.maxX-.09),c.maxY,clamp(p.z,c.minZ+.09,c.maxZ-.09));
    if (!clearAt(boxes,top.x,top.y,top.z)) continue;
    t.hang = { id: c.name, collider: c, kind: "wood", direction: dx/d, dirZ: dz/d, top, since: engine.time };
    t.motion = "hang"; engine.verticalVelocity = 0; engine.playerVelocity.set(0,0,0);
    return true;
  }
  return false;
}

export function advanceTraversal(engine, state, delta) {
  const t = state.traversal, p = engine.playerPosition, now = engine.time, v = engine.playerVelocity;
  const boxes = near(engine, t);
  if (t.hang) {
    const rim = t.hang;
    if (toward(v, rim) < -.1 || now - rim.since > 1.6 || !solid(rim.collider)) release(engine,t);
    else if (now <= t.jumpUntil || (now - rim.since > .13 && toward(v,rim) > .08)) {
      t.climb = { route: rim, from: p.clone(), base: t.elevation, started: now, duration: .25 };
      t.hang = null; t.jumpUntil = -1; t.motion = "climb";
    }
  }
  if (t.climb) {
    const {route, from, started, base, duration} = t.climb;
    const f = clamp((now-started)/duration,0,1);
    if (toward(v,route) < -.105 || !solid(route.collider)) release(engine,t);
    else {
      const rise = Math.min(1,f / .71), over = clamp((f-.71)/.29,0,1);
      const y = base + (route.top.y-base)*rise;
      // A rider enters on the edge of the basket. Slide toward its centre
      // before passing through the hatch, then step across onto the deck.
      if (route.platform && rise < 1) from.lerp(route.start, Math.min(1, delta * 14));
      const x = from.x+(route.top.x-from.x)*over, z = from.z+(route.top.z-from.z)*over;
      if (!clearAt(boxes,x,y,z)) release(engine,t);
      else {
        p.set(x,.025,z); t.elevation = y; v.set(0,0,0);
        if (route.platform) route.platform.position.y = f >= 1 ? 0 : y;
        if (f >= 1) {
          land(engine,t,route.top.y,route.collider.surface ?? "wood");
          t.nextEntry = now + .09;
        }
      }
    }
  } else if (!t.hang) {
    if (now <= t.jumpUntil && (engine.onGround || now < t.graceUntil)) {
      t.jumpUntil = t.graceUntil = -1;
      engine.verticalVelocity = 2.53 * foodLoad(engine.carriedFood).jump;
      engine.onGround = false; t.motion = "leap";
      engine.audio?.squeak?.(); engine.emitNoise(p,.34);
    }
    let floor = 0, roof = Infinity, surface = engine.world.surfaceAt?.(p.x,p.z) ?? "wood";
    for (const c of boxes) {
      if (!solid(c) || !inside(c,p.x,p.z,.012)) continue;
      if (c.maxY > floor && c.maxY <= t.elevation + .019) {
        floor = c.maxY; surface = c.surface ?? "wood";
      } else if (c.minY >= t.elevation + .095) roof = Math.min(roof, c.minY - .108);
    }
    const speed = engine.verticalVelocity || 0;
    const next = t.elevation + speed * delta - 4.1 * delta * delta;
    if (next <= floor) land(engine,t,floor,surface);
    else {
      engine.onGround = false;
      engine.verticalVelocity = next > roof ? 0 : speed - 8.2 * delta;
      t.elevation = Math.min(next, roof);
      if (engine.verticalVelocity <= 0) {
        t.motion = "drop";
        tryGrab(engine,t,boxes);
      }
    }
  }
  engine.playerElevation = t.elevation;
}
