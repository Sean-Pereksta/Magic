import { ROOM_LAYOUT_BY_ID, roomForPoint } from "./hearthmouse-circulation-layout.mjs";
import { makeHunter } from "./hearthmouse-hunter-models.mjs";

// Dimensions are in world metres, measured at the feet and forward of the rig.
// Each hunter has a different reliable escape, even at the fastest settings.
export const HUNTERS = {
  owl: {
    name: "Barn owl", tip: "Duck under the trellis or turn as it dives.",
    detect: 8.3, speed: 2.24, range: 4.5, windup: .76, recovery: 1.86, lead: .71,
    height: .41, width: .145, reach: .21, bite: .12, rise: 1.76, sound: 462,
  },
  snake: {
    name: "Rat snake", tip: "Creep past it. Jump over the low strike.",
    detect: 4.8, speed: 1.09, range: 2.05, windup: .52, recovery: 1.27, lead: .64,
    height: .15, width: .076, reach: .2, bite: .13, rise: .14, sound: 3100,
  },
  spider: {
    name: "Jumping spider", tip: "Sidestep when it springs. Low shelves are within reach.",
    detect: 5.3, speed: 1.38, range: 2.8, windup: .61, recovery: 1.47, lead: .75,
    height: .157, width: .089, reach: .23, bite: .15, rise: 1.08, sound: 1180,
  },
  ferret: {
    name: "Ferret", tip: "Drop food to break its scent trail. Dodge twice on later nights.",
    detect: 5.4, speed: 1.98, range: 1.56, windup: .44, recovery: 1.04, lead: .79,
    height: .235, width: .11, reach: .29, bite: .21, rise: .25, sound: 225,
  },
};

// Unlock order is separate from room unlocks. A familiar room can turn
// dangerous on a return trip. The inner two rooms stay in the cats' territory.
const grounds = {
  backyard: ["owl", 1], attic: ["spider", 2], greenhouse: ["snake", 3],
  pantry: ["snake", 4], laundry: ["ferret", 5], study: ["spider", 6],
  bathroom: ["snake", 7], dining: ["ferret", 8], children: ["spider", 8],
  mudroom: ["snake", 9], utility: ["ferret", 9], "basement-access": ["snake", 10],
  basement: ["spider", 11], garage: ["ferret", 11], bedroom: ["spider", 12],
  hallway: ["ferret", 12],
};

export function hunterForRoom(room, night) {
  const site = grounds[room];
  return site && night >= site[1] ? site[0] : null;
}

export function hunterCatchMessage(engine) {
  const species = engine.__regionalHunters?.caught;
  if (!species) return null;
  const hunter = HUNTERS[species];
  const end = engine.__giantCampaign?.mode === "hardcore" ? " Your run ended on night " + engine.snapshot.night + "." : "";
  return hunter.name + " caught you. " + hunter.tip + end;
}

const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));
const DECK = 3.08;
const upper = {
  attic: { minX: -10.36, maxX: 0, minZ: -6.28, maxZ: 6.28 },
  greenhouse: { minX: 0, maxX: 10.36, minZ: -6.28, maxZ: 6.28 },
};

// The pressure curve continues into endless winters, but always leaves time
// for the player to hear the cue and change direction.
export function hunterPressure(engine) {
  const night = engine.snapshot.night;
  const mode = engine.__giantCampaign?.mode;
  const difficulty = mode === "hardcore" ? "nightmare" : mode === "builder" ? "gentle" : engine.catDifficulty;
  const offset = difficulty === "nightmare" ? .48 : difficulty === "hard" ? .24 : difficulty === "gentle" ? -.45 : 0;
  return offset + Math.min(night - 1, 11) / 11 + clamp((night - 12) / 36, 0, .38);
}

// Intersect the whole swept body with a room's solids. The same calculation,
// with zero radius, gives an unobstructed ray to the mouse. No scene raycasts,
// ground-plane path searches, or temporary vectors during the hunt.
function blocked(h, x, y, z, tx, ty, tz, pad, height) {
  const dx = tx - x, dy = ty - y, dz = tz - z;
  const loX = Math.min(x, tx) - pad, hiX = Math.max(x, tx) + pad;
  const loZ = Math.min(z, tz) - pad, hiZ = Math.max(z, tz) + pad;
  const loY = Math.min(y, ty) + .001, hiY = Math.max(y, ty) + height;
  for (let i = 0; i < h.solids.length; i++) {
    const b = h.solids[i];
    if (b.active === false || loX >= b.maxX || hiX <= b.minX || loZ >= b.maxZ || hiZ <= b.minZ ||
        loY >= b.maxY || hiY <= (b.minY ?? 0)) continue;
    let enter = 0, exit = 1;
    if (dx) {
      const a = (b.minX - pad - x) / dx, c = (b.maxX + pad - x) / dx;
      enter = Math.max(enter, Math.min(a,c)); exit = Math.min(exit, Math.max(a,c));
    }
    if (dz) {
      const a = (b.minZ - pad - z) / dz, c = (b.maxZ + pad - z) / dz;
      enter = Math.max(enter, Math.min(a,c)); exit = Math.min(exit, Math.max(a,c));
    }
    if (dy) {
      const a = ((b.minY ?? 0) - height - y) / dy, c = (b.maxY - .001 - y) / dy;
      enter = Math.max(enter, Math.min(a,c)); exit = Math.min(exit, Math.max(a,c));
    }
    if (enter <= exit) return true;
  }
  return false;
}

function walkable(h, x, z, tx, tz) {
  return !blocked(h, x, h.y, z, tx, h.y, tz, h.type.width, h.type.height);
}

function territory(engine, room, rig, pressure) {
  const species = grounds[room][0], type = HUNTERS[species];
  const floor = upper[room] ? DECK : 0, b = upper[room] ?? ROOM_LAYOUT_BY_ID.get(room);
  const all = engine.world.giantSolids ?? engine.world.colliders;
  const solids = all.filter(c => c.maxX >= b.minX && c.minX <= b.maxX && c.maxZ >= b.minZ &&
    c.minZ <= b.maxZ && c.maxY > floor && (c.minY ?? 0) < floor + 3);
  if (floor) {
    // Do not let a ground hunter cross an open stair well on thin air.
    const half = room === "attic" ? 0 : 4;
    const left = all.find(c => c.name === "loft-board-" + (half + 2));
    const right = all.find(c => c.name === "loft-board-" + (half + 3));
    if (left && right) solids.push({minX: left.maxX,maxX: right.minX,minZ: left.minZ,maxZ: left.maxZ,
      minY: floor, maxY: floor + .14});
  }
  const h = {
    room, rig, type, species, floor, solids, pressure, id: "hunter-" + species,
    x: 0, z: 0, y: floor + (species === "owl" ? 1.91 : 0), yaw: 0,
    minX: b.minX + .2, maxX: b.maxX - .2, minZ: b.minZ + .2, maxZ: b.maxZ - .2,
    points: [], next: 0, initialized: false, phase: "patrol", progress: 0, duration: 1,
    distance: Infinity, danger: 0, memory: 0, chain: false, grace: .58,
    targetX: 0, targetZ: 0, startX: 0, startZ: 0, endX: 0, endZ: 0, endY: 0,
    lastClear: 0, speed: 0, steerTime: 0, via: null, cue: 0,
  };
  // Sample a small set of clear patrol stops in each room at night setup.
  // Actors reuse a rig per species but keep independent positions and memory.
  for (let j = 0; j < 5; j++) for (let i = 0; i < 5; i++) {
    const x = b.minX + (i + .5) / 5 * (b.maxX - b.minX);
    const z = b.minZ + (j + .5) / 5 * (b.maxZ - b.minZ);
    if (walkable(h, x, z, x, z)) h.points.push({x,z});
  }
  return h;
}

function go(h, phase, duration) {
  h.phase = phase; h.duration = duration; h.progress = 0; h.speed = 0;
}

function nextPatrol(h) {
  const n = h.points.length;
  // No wandering into inaccessible corners, even after a furniture shift.
  for (let i = 0; i < n; i++) {
    const index = (h.next + Math.ceil(n / 3) + i) % n, p = h.points[index];
    if (Math.abs(h.x - p.x) + Math.abs(h.z - p.z) > .34 && walkable(h,h.x,h.z,p.x,p.z)) {
      h.next = index;
      return;
    }
  }
}

function steer(h, x, z, speed, dt) {
  // A single visible waypoint can carry a hunter round a corner after losing
  // sight. The choice is throttled and bounded by the 25 patrol stops.
  if ((h.steerTime -= dt) <= 0) {
    h.steerTime = .24; h.via = null;
    if (!walkable(h,h.x,h.z,x,z)) {
      let best = Infinity;
      for (let i = 0; i < h.points.length; i++) {
        const p = h.points[i];
        const score = Math.hypot(p.x - x,p.z - z) + .38 * Math.hypot(p.x - h.x,p.z - h.z);
        if (score >= best || !walkable(h,h.x,h.z,p.x,p.z)) continue;
        best = score; h.via = p;
      }
    }
  }
  if (h.via) { x = h.via.x; z = h.via.z; }
  const dx = x - h.x, dz = z - h.z, d = Math.hypot(dx,dz);
  h.speed = 0;
  if (d < .02) return;
  const a = Math.atan2(dx,dz) - h.yaw;
  h.yaw += Math.atan2(Math.sin(a),Math.cos(a)) * Math.min(1, dt * 12);
  const f = Math.min(1, speed * dt / d), tx = h.x + dx * f, tz = h.z + dz * f;
  if (walkable(h,h.x,h.z,tx,tz)) {
    h.x = tx; h.z = tz; h.speed = speed;
  }
}

function flightSeconds(h, d) {
  const time = h.species === "owl" ? .5 + d*.047 : h.species === "spider" ? .36 + d*.058 : .14 + d*.078;
  return time / (1 + .16*h.pressure);
}

function prepare(engine, h) {
  const p = engine.playerPosition, v = engine.playerVelocity, type = h.type;
  const overrun = h.species === "snake" ? .59 : h.species === "ferret" ? .32 : 0;
  go(h, "windup", Math.max(.29,type.windup * (1 - .22*h.pressure) * (h.chain ? .82 : 1)));
  // Estimate where a runner will be at impact, then commit at the FIRST
  // warning. A late swerve remains effective, even on Nightmare.
  const accuracy = clamp(type.lead + .24*h.pressure, .48, 1);
  let x = p.x, z = p.z;
  for (let i = 0; i < 2; i++) {
    const d = Math.hypot(x - h.x, z - h.z);
    const contact = overrun ? d / (d + overrun) : .98;
    const lead = accuracy * (h.duration + contact * flightSeconds(h,d + overrun));
    x = p.x + v.x * lead; z = p.z + v.z * lead;
  }
  h.yaw = Math.atan2(x - h.x,z - h.z);
  h.startX = h.x; h.startZ = h.z;
  h.endX = clamp(x + Math.sin(h.yaw)*overrun,h.minX,h.maxX);
  h.endZ = clamp(z + Math.cos(h.yaw)*overrun,h.minZ,h.maxZ);
  h.endY = h.species === "spider" || h.species === "owl" ? Math.max(0, (engine.playerElevation ?? 0) - h.floor) : 0;
  h.lastClear = 0;
  engine.audio?.noise?.(.14, .12, type.sound);
  if (h.species !== "snake") engine.audio?.tone?.(type.sound,.18,.06,"triangle",type.sound*.56);
}

function release(h) {
  const d = Math.hypot(h.endX - h.startX,h.endZ - h.startZ);
  go(h, "strike", flightSeconds(h,d));
}

function strikeHeight(h, t) {
  if (h.species === "owl") return h.floor + 1.91 + (h.endY - 1.91 + .022) * t*t;
  if (h.species === "spider") return h.floor + h.endY*t + .79 * Math.sin(t*Math.PI);
  if (h.species === "ferret") return h.floor + .074 * Math.sin(t*Math.PI);
  return h.floor;
}

function strike(engine, state, h) {
  const t = h.progress, x = h.startX + (h.endX - h.startX)*t, z = h.startZ + (h.endZ - h.startZ)*t;
  const type = h.type, y = strikeHeight(h,t);
  const p = engine.playerPosition, py = engine.playerElevation ?? 0;
  const stopped = blocked(h,h.x,h.y,h.z,x,y,z,type.width,type.height);
  if (!stopped) {
    // Closest point of the swept bite or talon path. A last short sight
    // segment prevents a catch through the lip of cover or a closed door.
    const dx = x - h.x, dz = z - h.z, length2 = dx*dx + dz*dz;
    const u = length2 > 0 ? clamp(((p.x-h.x)*dx + (p.z-h.z)*dz)/length2,0,1) : 1;
    const cx = h.x + dx*u, cz = h.z + dz*u;
    const hit = Math.hypot(p.x-cx,p.z-cz) < type.reach &&
      py <= Math.max(y,h.y) + type.bite && py + .10 >= Math.min(y,h.y) &&
      !blocked(h,cx,y+.055,cz,p.x,py+.05,p.z,.008,.01);
    h.x = x; h.y = y; h.z = z; h.lastClear = t;
    if (hit && engine.__giantCampaign?.mode !== "exploration") {
      engine.playerCaught(h);
      if (engine.snapshot.phase === "dying") {
        state.caught = h.species;
        state.deathFloor = py;
        return;
      }
    }
    if (t < 1 && !hit) return;
  }
  // Late ferrets chain one short, separately telegraphed snap after a miss.
  h.chain = !stopped && !h.chain && h.species === "ferret" && engine.snapshot.night >= 8;
  go(h, "recover", h.chain ? .25 : type.recovery / (1 + .34*h.pressure));
}

function recover(h) {
  // Rebound along the clear portion of a vault. Never return through a
  // shelf or descend through a roof after a blocked strike.
  if (h.species === "owl" || h.species === "spider") {
    const t = h.lastClear * (1 - Math.min(1,h.progress*1.83));
    h.x = h.startX + (h.endX-h.startX)*t;
    h.y = strikeHeight(h,t);
    h.z = h.startZ + (h.endZ-h.startZ)*t;
  } else h.y = h.floor;
  if (h.progress >= 1) {
    h.steerTime = 0;
    go(h, "alert", .3);
  }
}

function hunt(engine, h, dt) {
  const p = engine.playerPosition, py = engine.playerElevation ?? 0, v = engine.playerVelocity;
  const type = h.type, motion = Math.hypot(v.x,v.z), height = py - h.floor;
  const snake = h.species === "snake", spider = h.species === "spider";
  const scent = h.species === "ferret" && engine.carriedFood;
  const detectable = snake && motion < .64 ? 1.02 : spider && motion < .53 ? 2.1 : type.detect;
  const range = type.range * (1 + .13*h.pressure);
  const inReach = height >= -.075 && height <= type.rise;
  const eye = h.y + type.height*.71;
  const canSee = h.distance <= detectable * (1 + .24*h.pressure) &&
    !blocked(h,h.x,eye,h.z,p.x,py+.063,p.z,.004,.007);
  // A spider can vault onto low ledges when it feels the landing vibration.
  // Its actual arc, including the tall part of a wall, is checked every step.
  const vibration = spider && inReach && engine.onGround && motion > .65 && h.distance <= range &&
    !blocked(h,h.x,h.y+.83,h.z,p.x,py+.12,p.z,.03,.02);
  if (canSee || vibration || scent) {
    h.memory = 1.05 + .64*h.pressure;
    h.targetX = p.x; h.targetZ = p.z;
    if (h.phase === "patrol") {
      go(h,"alert",.26); h.steerTime = 0;
      if (h.cue <= 0) {
        engine.audio?.tone?.(type.sound*.6,.16,.046,"triangle",type.sound*.8);
        h.cue = 3;
      }
    }
  } else h.memory -= dt;
  if (h.phase === "alert" && h.memory <= 0) {
    h.chain = false;
    go(h,"patrol",1); h.steerTime = 0; nextPatrol(h);
  }
  if (h.phase === "patrol") {
    const p = h.points[h.next];
    if (Math.hypot(p.x-h.x,p.z-h.z)<.04) { nextPatrol(h); h.steerTime = 0; }
    steer(h,p.x,p.z,snake ? .16 : type.speed*.43,dt);
    return;
  }
  if (h.grace <= 0 && (canSee || vibration) && inReach && h.distance <= range) {
    prepare(engine,h); return;
  }
  if (h.distance > .46 || !canSee) {
    const burst = spider ? (h.progress < .54 ? 1.39 : .91) : 1;
    steer(h,h.targetX,h.targetZ,type.speed * burst * (1 + .27*h.pressure),dt);
  } else h.speed = 0;
}

function render(h, time) {
  const {root,shadow} = h.rig;
  root.position.set(h.x,h.y,h.z);
  root.rotation.y = h.yaw;
  root.visible = true;
  if (shadow) {
    shadow.position.y = .003 - (h.y - h.floor);
    shadow.visible = h.y < h.floor + .27;
  }
  h.rig.animate(time,h.phase,h.progress,h.speed);
}

function activate(engine,state,h) {
  const old = state.active;
  if (old) {
    old.rig.root.visible = false;
    // Finish retreat when leaving the room, not on re-entry.
    if (old.phase === "strike" || old.phase === "recover") {
      old.progress = 1; recover(old);
    }
    old.chain = false;
    go(old,"patrol",1);
  }
  state.active = h;
  if (!h) return;
  h.grace = .58;
  h.steerTime = 0;
  if (!h.initialized) {
    // Never spawn a threat on top of a stair landing or a tunnel exit.
    const p = engine.playerPosition, n = h.points.length;
    const seed = (engine.snapshot.night*11 + (engine.__giantCampaign?.layout ?? 0)*7) % n;
    let best = Infinity;
    for (let i = 0; i < n; i++) {
      const at = (seed+i)%n, q = h.points[at], d = Math.hypot(q.x-p.x,q.z-p.z);
      const score = Math.abs(d - h.type.range*1.18) + (d < 1.39 ? 10 : 0) +
        (blocked(h,q.x,h.y+.11,q.z,p.x,(engine.playerElevation ?? 0)+.05,p.z,.01,.01) ? 4 : 0);
      if (score >= best) continue;
      best = score; h.next = at;
    }
    h.x = h.points[h.next].x; h.z = h.points[h.next].z;
    h.yaw = Math.atan2(p.x-h.x,p.z-h.z);
    h.initialized = true;
    nextPatrol(h);
  }
}

export function updateRegionalHunters(engine, delta) {
  const state = engine.__regionalHunters;
  if (!state || engine.paused || engine.__giantJournal?.open || engine.snapshot.phase !== "foraging") return;
  const p = engine.playerPosition, y = engine.playerElevation ?? 0;
  const room = y >= DECK-.004 && Math.abs(p.z) < 6.4 ? (p.x<0?"attic":"greenhouse") :
    p.z > 6.4 && p.x < 0 ? "backyard" : roomForPoint(p.x,p.z);
  const h = engine.__livingHouse?.playerTunnelTransit || engine.insideNest?.() ? null : state.rooms.get(room) ?? null;
  if (state.active !== h) activate(engine,state,h);
  if (!h) return;
  const dt = clamp(delta,0,.075);
  h.grace -= dt; h.cue -= dt;
  h.distance = Math.hypot(p.x-h.x,p.z-h.z);
  h.progress = Math.min(1,h.progress + dt/h.duration);
  if (h.phase === "strike") strike(engine,state,h);
  else if (h.phase === "recover") recover(h);
  else if (h.phase === "windup") {
    if (h.progress >= 1) release(h);
  } else hunt(engine,h,dt);
  h.danger = h.phase === "windup" || h.phase === "strike" ? .94 : h.phase === "alert" ? .55 : 0;
  if (h.danger) engine.snapshot.danger = Math.max(engine.snapshot.danger ?? 0,h.danger);
  render(h,engine.time);
}

function reset(engine,I) {
  const state = engine.__regionalHunters ??= {rigs:new Map(),rooms:new Map()};
  state.active = null;
  state.caught = null;
  state.rooms.clear();
  for (const rig of state.rigs.values()) rig.root.visible = false;
  const pressure = hunterPressure(engine);
  for (const room of Object.keys(grounds)) {
    const species = hunterForRoom(room,engine.snapshot.night);
    if (!species) continue;
    let rig = state.rigs.get(species);
    if (!rig) {
      rig = makeHunter(I,species);
      rig.root.visible = false;
      state.rigs.set(species,rig);
      engine.scene.add(rig.root);
    }
    const h = territory(engine,room,rig,pressure);
    if (h.points.length) state.rooms.set(room,h);
  }
}

export function installRegionalHunters(I) {
  const p = I.Engine.prototype;
  if (p.__regionalHuntersInstalled) return true;
  Object.defineProperty(p,"__regionalHuntersInstalled",{value:true});
  const {beginNight,restartNight,updateGame,updateDying,dispose} = p;
  p.beginNight = function (night) {
    const result = beginNight.call(this,night);
    reset(this,I);
    return result;
  };
  p.restartNight = function () {
    const retry = this.snapshot.phase === "caught" && this.__giantCampaign?.mode !== "hardcore";
    const result = restartNight.call(this);
    if (retry) reset(this,I);
    return result;
  };
  p.updateGame = function(delta) {
    const result = updateGame.call(this,delta);
    updateRegionalHunters(this,delta);
    return result;
  };
  p.updateDying = function(delta) {
    const result = updateDying.call(this,delta);
    const state = this.__regionalHunters;
    if (state?.caught) {
      // The original death camera sinks to ground zero, even upstairs.
      this.camera.position.y = Math.max(this.camera.position.y,state.deathFloor+.022);
    }
    return result;
  };
  p.dispose = function(...args) {
    for (const rig of this.__regionalHunters?.rigs.values() ?? []) {
      rig.root.removeFromParent();
      rig.dispose();
    }
    this.__regionalHunters = null;
    return dispose.apply(this,args);
  };
  return true;
}
