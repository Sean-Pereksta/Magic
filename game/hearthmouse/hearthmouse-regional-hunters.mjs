import { ROOM_LAYOUT_BY_ID, roomForPoint } from "./hearthmouse-circulation-layout.mjs";
import { outdoorGrassCover } from "./hearthmouse-kingdom-outdoors.mjs";
import { makeHunter, makeSilkWeb } from "./hearthmouse-hunter-models.mjs";

// Dimensions are in world metres, measured at the feet and forward of the rig.
// Each hunter has a different reliable escape, even at the fastest settings.
export const HUNTERS = {
  owl: {
    name: "Barn owl", tip: "Creep through tall grass, shelter under a roof or turn as it dives.",
    detect: 8.3, speed: 2.24, range: 4.5, windup: .76, recovery: 1.86, lead: .71,
    height: .41, width: .145, reach: .21, bite: .12, rise: 1.76, sound: 462,
  },
  snake: {
    name: "Rat snake", tip: "Creep past it. Jump over the low strike.",
    detect: 4.8, speed: 1.09, range: 2.05, windup: .52, recovery: 1.27, lead: .64,
    height: .15, width: .076, reach: .2, bite: .13, rise: .14, sound: 3100,
  },
  spider: {
    name: "Jumping spider", tip: "Sidestep its leap. Creep up to gather silk without alerting it.",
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

// One spider rig changes markings and proportions when crossing a doorway.
// These variants have separate senses, ambush ranges and strike timings.
const houseSpider = {
  ...HUNTERS.spider, name:"House spider", variant:"weaver", speed:1.55,
  detect:2.3, range:1.8, windup:.55, recovery:1.25, lead:.56,
  tip:"Edge up to the silk slowly to gather it. Run through and the web alerts its owner.",
};
const huntsman = {
  ...HUNTERS.spider, name:"Huntsman spider", variant:"huntsman", speed:2.25,
  detect:6.1, range:1.39, windup:.46, recovery:.79, lead:.87, rise:1.24,
  tip:"It clings to walls and sprints after you. Break sight, then double back during its leap.",
};
export function hunterProfile(room, night) {
  const species = hunterForRoom(room,night);
  if (species!=="spider") return HUNTERS[species];
  if (room==="basement" || room==="children" && night>=11) return huntsman;
  if (room==="study" || room==="bedroom") return houseSpider;
  return HUNTERS.spider;
}

export function hunterCatchMessage(engine) {
  const species = engine.__regionalHunters?.caught;
  if (!species) return null;
  const hunter = engine.__regionalHunters.active?.type ?? HUNTERS[species];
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
  const species = grounds[room][0], type = hunterProfile(room,engine.snapshot.night);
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
    variant:type.variant, stuck:0, gather:0, cleared:false, climbDir:0, climb:0, tilt:0, nextClimb:0,
    orbit:0, rest:0, perched:0, bank:0, look:0, scentTime:0,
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
  if(species==="spider") h.site=silkSite(h);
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

// Look for a floor-to-wall seam, preferring an overhanging shelf where
// the spider can turn upside down. Use actual furniture and room boundaries
// instead of assuming the same wall positions in each house.
function silkSite(h) {
  let best=null,score=-Infinity;
  const {minX,maxX,minZ,maxZ,floor}=h;
  for (const b of h.solids) {
    if (b.active===false || b.maxY-floor<.55 || (b.minY??0)>floor+.08) continue;
    for (const [nx,nz] of [[1,0],[-1,0],[0,1],[0,-1]]) {
      const lo=nx?Math.max(minZ,b.minZ):Math.max(minX,b.minX);
      const hi=nx?Math.min(maxZ,b.maxZ):Math.min(maxX,b.maxX);
      if (hi-lo<.42) continue;
      const face=nx===1?b.maxX:nx===-1?b.minX:nz===1?b.maxZ:b.minZ;
      for(const f of [.5,.25,.75]) {
        const mid=lo+(hi-lo)*f;
        const x=nx?face+nx*.12:mid, z=nz?face+nz*.12:mid;
        const wx=x+nx*.48,wz=z+nz*.48;
        if(wx<minX||wx>maxX||wz<minZ||wz>maxZ) continue;
        if(!walkable(h,x,z,wx,wz)||!walkable(h,wx-.34*nz,wz+.34*nx,wx+.34*nz,wz-.34*nx)) continue;
        let rise=Math.min(1.64,b.maxY-floor-.14),overhang=0;
        for (const top of h.solids) {
          if(top===b||top.active===false||top.minY<floor+.4||top.minY>floor+rise+.22||
            x<top.minX||x>top.maxX||z<top.minZ||z>top.maxZ) continue;
          rise=top.minY-floor-.18;
          overhang=Math.min(.79,nx===1?top.maxX-x:nx===-1?x-top.minX:nz===1?top.maxZ-z:z-top.minZ);
        }
        if(rise<.25||blocked(h,x,floor,z,x,floor+rise,z,.085,.158)) continue;
        if(overhang<.24||blocked(h,x,floor+rise,z,x+nx*overhang,floor+rise,z+nz*overhang,.08,.158)) overhang=0;
        const rank=(overhang?4:0)+rise-.15*Math.hypot(wx-(minX+maxX)/2,wz-(minZ+maxZ)/2);
        if(rank>score) {
          score=rank;
          best={x,z,nx,nz,wx,wz,rise,overhang};
        }
      }
    }
  }
  return best;
}

function mountWeb(engine,state,h) {
  if(!h.site||h.cleared) return;
  const {wx,wz,nx,nz}=h.site;
  const web=state.web??=makeSilkWeb(state.I);
  web.root.position.set(wx,h.floor,wz);
  web.root.rotation.y=Math.atan2(nx,nz);
  web.root.scale.setScalar(1);
  web.material.emissiveIntensity=.64;
  engine.scene.add(web.root);
}

function touchWeb(engine,state,h,dt) {
  const {site}=h;
  if(!site||h.cleared) return;
  const {wx,wz,nx,nz}=site, p=engine.playerPosition;
  const dx=p.x-wx,dz=p.z-wz;
  const along=dx*nx+dz*nz, across=dx*nz-dz*nx;
  const close=(engine.playerElevation??0)-h.floor<.2 && Math.abs(across)<.4 && Math.abs(along-.09)<.27;
  if(!close) {
    h.stuck=0;
    h.gather=0;
    h.full=false;
    state.web.material.emissiveIntensity=.64;
    return;
  }
  const speed=Math.hypot(engine.playerVelocity.x,engine.playerVelocity.z);
  if(h.stuck>0 || speed>.62 && engine.__giantCampaign?.mode!=="exploration") {
    if(!h.stuck) {
      engine.audio?.noise?.(.09,.21,2800);
      engine.showMessage?.("Snagged! Keep moving to tear the silk.",1.1);
    }
    h.stuck+=dt;
    // The vibration locates the web, never a hidden mouse beyond it.
    h.targetX=wx; h.targetZ=wz;
    h.memory=2.35;
    if(h.phase==="patrol") {go(h,"alert",.21);h.steerTime=0;}
    state.web.material.emissiveIntensity=1.35+.55*Math.sin(20*h.stuck);
    state.web.root.scale.y=1+.07*Math.sin(39*h.stuck);
    if(speed>.17) h.gather+=dt;
    if(h.gather<.86 && h.stuck<2.35) return;
  } else {
    state.web.material.emissiveIntensity=1.28;
    if(h.full || (h.gather+=dt)<.29) return;
  }
  if(!h.stuck && !engine.collectWebSilk?.(h.variant==="weaver"?2:1)) {
    h.full=true;
    return;
  }
  h.stuck=0; h.cleared=true;
  state.web.root.removeFromParent();
  engine.audio?.tone?.(1160,.12,.042,"triangle",650);
}

// Advance along a measured L-shaped path from floor to wall to underside.
// A startled climber can launch directly from its current attachment point.
function climbSeam(h,dt) {
  const {x,z,nx,nz,rise,overhang}=h.site;
  const span=rise+overhang;
  h.climb=clamp(h.climb+h.climbDir*dt*h.type.speed*.64,0,span);
  const run=Math.max(0,h.climb-rise);
  h.x=x+nx*run;h.z=z+nz*run;
  h.y=h.floor+Math.min(rise,h.climb);
  h.yaw=Math.atan2(-nx,-nz);
  h.speed=h.type.speed*.7;
  h.tilt=-Math.PI*.5*(Math.min(1,h.climb/.16)+Math.min(1,run/.17));
  if (h.climb===span) {
    h.speed=0;
    h.hold-=dt;
    if(h.hold<=0) h.climbDir=-1;
  }
  if(!h.climb) {
    h.climbDir=0;
    h.nextClimb=h.variant==="weaver"?1.1:3.9;
    h.steerTime=0;
    nextPatrol(h);
  }
}

const perch={x:-1.26,z:11.3};
function owlCircuit(h,dt) {
  h.orbit+=dt;
  if (h.orbit>5 && walkable(h,h.x,h.z,perch.x,perch.z)) {
    if (Math.hypot(perch.x-h.x,perch.z-h.z)>.045) {
      steer(h,perch.x,perch.z,h.type.speed*.8,dt);
    } else {
      h.speed=0; h.rest+=dt;
      if(h.rest>=2.2) {h.orbit=0; h.rest=0; h.steerTime=0;}
    }
    return;
  }
  const x=(h.minX+h.maxX)*.5+Math.sin(h.orbit*1.13)*(h.maxX-h.minX)*.34;
  const z=(h.minZ+h.maxZ)*.5+Math.cos(h.orbit*1.13)*(h.maxZ-h.minZ)*.32;
  steer(h,x,z,h.type.speed*.83,dt);
}

function animateFlight(h,dt,oldYaw,time) {
  const perched=h.phase==="patrol"&&h.rest>0;
  h.perched+=((perched?1:0)-h.perched)*Math.min(1,dt*6.7);
  const yawDelta=h.yaw-oldYaw;
  const bank=h.speed?clamp(Math.atan2(Math.sin(yawDelta),Math.cos(yawDelta))*-3,-.32,.32):0;
  h.bank+=(bank-h.bank)*Math.min(1,dt*6);
  const heading=Math.atan2(h.targetX-h.x,h.targetZ-h.z)-h.yaw;
  const look=h.phase==="alert"?clamp(Math.atan2(Math.sin(heading),Math.cos(heading)),-1.5,1.5):
    h.phase==="patrol"?Math.sin(1.62*time)*(.45+1.08*h.perched):0;
  h.look+=(look-h.look)*Math.min(1,dt*8);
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
  h.startX = h.x; h.startZ = h.z; h.startY = h.y;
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
  if (h.species === "spider") {
    const lift=h.climb ? .03 : h.variant==="huntsman" ? .34 : h.variant==="weaver" ? .23 : .79;
    return h.startY*(1-t)+(h.floor+h.endY)*t + lift*Math.sin(t*Math.PI);
  }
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
    const hit = !(h.species==="owl" && engine.underShelter?.(p.x,py,p.z)) && Math.hypot(p.x-cx,p.z-cz) < type.reach &&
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
  const owl = h.species === "owl";
  const covered = owl && (engine.underShelter?.(p.x,py,p.z) ||
    (motion<.62 && h.distance>1.38 && outdoorGrassCover(p.x,py,p.z)));
  // Sample a stale food trail in spaced sniffs. Dropping a meal leaves only
  // the last known position, and no scent sample can initiate an attack.
  h.scentTime-=dt;
  const scent = h.species==="ferret" && engine.carriedFood && h.scentTime<=0 && h.distance<type.detect*1.3;
  if(scent) h.scentTime=.41;
  const detectable = snake && motion < .64 ? 1.02 : spider && motion < .53 ? 2.1 : type.detect;
  const range = type.range * (1 + .13*h.pressure);
  const inReach = height >= -.075 && height <= type.rise;
  const eye = h.y + type.height*.71;
  const canSee = !covered && h.distance <= detectable * (1 + .24*h.pressure) &&
    !blocked(h,h.x,eye,h.z,p.x,py+.063,p.z,.004,.007);
  // A spider can vault onto low ledges when it feels the landing vibration.
  // Its actual arc, including the tall part of a wall, is checked every step.
  const vibration = spider && inReach && engine.onGround && motion > .65 && h.distance <= range &&
    !blocked(h,h.x,h.y+.83,h.z,p.x,py+.12,p.z,.03,.02);
  if (canSee || vibration || scent) {
    h.rest=0; h.orbit=0;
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
    if (owl) return owlCircuit(h,dt);
    if (spider && h.site && (h.climbDir || (h.nextClimb-=dt)<=0)) {
      if(!h.climbDir && Math.hypot(h.x-h.site.x,h.z-h.site.z)>.04) {
        steer(h,h.site.x,h.site.z,type.speed*.57,dt);
        return;
      }
      if(!h.climbDir) { h.climbDir=1; h.hold=h.variant==="weaver"?2.4:1.14; }
      return climbSeam(h,dt);
    }
    if(h.variant==="weaver" && h.site && !h.cleared) { h.speed=0; return; }
    const p = h.points[h.next];
    if (Math.hypot(p.x-h.x,p.z-h.z)<.04) { nextPatrol(h); h.steerTime = 0; }
    steer(h,p.x,p.z,snake ? .16 : type.speed*.43,dt);
    return;
  }
  if (h.grace <= 0 && (canSee || vibration) && inReach && h.distance <= range) {
    prepare(engine,h); return;
  }
  if (h.climbDir) {
    h.climbDir=-1;
    return climbSeam(h,dt);
  }
  if (h.distance > .46 || !canSee) {
    const burst = h.variant==="huntsman" ? 1.06 : spider ? (h.progress < .54 ? 1.39 : .91) : 1;
    steer(h,h.targetX,h.targetZ,type.speed * burst * (1 + .27*h.pressure),dt);
  } else h.speed = 0;
}

function render(h, time) {
  const {root,shadow} = h.rig;
  root.position.set(h.x,h.y,h.z);
  const leaving=h.phase==="strike"?h.progress:h.phase==="recover"?h.lastClear*Math.max(0,1-h.progress*1.83):0;
  root.rotation.set(h.tilt*(1-Math.min(1,leaving*4)),h.yaw,0,"YXZ");
  root.visible = true;
  if (shadow) {
    shadow.position.y = .003 - (h.y - h.floor);
    if(h.species==="owl") {
      shadow.visible=true;
      const spread=clamp((h.y-h.floor)*.61,0,1)*(1-h.perched);
      shadow.scale.set(1+1.89*spread,1,1+.24*spread);
      shadow.material.opacity=.93-.26*spread;
    } else shadow.visible = h.y < h.floor + .27 && !h.tilt;
  }
  h.rig.animate(time,h.phase,h.progress,h.speed,h);
}

function activate(engine,state,h) {
  const old = state.active;
  if (old) {
    old.rig.root.visible = false;
    state.web?.root.removeFromParent();
    old.gather=old.stuck=0;
    // Finish retreat when leaving the room, not on re-entry.
    if (old.phase === "strike" || old.phase === "recover") {
      old.progress = 1; recover(old);
    }
    old.chain = false;
    go(old,"patrol",1);
  }
  state.active = h;
  if (!h) return;
  mountWeb(engine,state,h);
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

// The journal remembers only recent sightings. Scouting uses the same solid
// obstacles as combat. A hidden hunter never leaks its current coordinates.
function updateSightings(engine,state,h,dt) {
  if((state.nextLook-=dt)>0) return;
  state.nextLook=.24;
  const now=engine.time;
  for(const [id,s] of state.sightings) if(now-s.time>14) state.sightings.delete(id);
  const scouts=engine.__giantCampaign?.roles;
  const p=engine.playerPosition;
  function observe(id,name,x,y,z,solids) {
    let observer=null;
    const dx=x-p.x,dz=z-p.z;
    const angle=Math.atan2(dx,-dz)+(engine.yaw??0);
    const facing=Math.cos(angle)>.73;
    if(!engine.__livingHouse?.playerTunnelTransit && facing && Math.hypot(dx,dz)<6 &&
       !blocked(solids,p.x,(engine.playerElevation??0)+.066,p.z,x,y,z,0,.004)) observer="You";
    if(!observer && scouts) for(const m of engine.mice??[]) {
      if(!m.member.alive || scouts[m.member.id]!=="scout" || m.__tunnelTransit) continue;
      const a=m.rig.root.position;
      if(Math.hypot(x-a.x,z-a.z,y-a.y)<3.5 && !blocked(solids,a.x,a.y+.055,a.z,x,y,z,0,.004)) {
        observer=m.member.name;
        break;
      }
    }
    if(observer) state.sightings.set(id,{name,x,y,z,time:now,observer});
  }
  if(h) observe(h.room,h.type.name,h.x,h.y+h.type.height*.55,h.z,h);
  const boxes=engine.world.giantSolids??engine.world.colliders;
  if(!boxes) return;
  state.house.solids=boxes;
  for(const cat of engine.cats??[]) {
    const a=cat.rig.root.position;
    observe(cat.id,cat.name??cat.id,a.x,a.y+.26,a.z,state.house);
  }
}

export function updateRegionalHunters(engine, delta) {
  const state = engine.__regionalHunters;
  if (!state || engine.paused || engine.__giantJournal?.open || engine.burrowDialog?.open || engine.snapshot.phase !== "foraging") return;
  const p = engine.playerPosition, y = engine.playerElevation ?? 0;
  const room = y >= DECK-.004 && Math.abs(p.z) < 6.4 ? (p.x<0?"attic":"greenhouse") :
    p.z > 6.4 && p.x < 0 ? "backyard" : roomForPoint(p.x,p.z);
  const h = engine.__livingHouse?.playerTunnelTransit || engine.insideNest?.() ? null : state.rooms.get(room) ?? null;
  if (state.active !== h) activate(engine,state,h);
  const dt = clamp(delta,0,.075);
  updateSightings(engine,state,h,dt);
  if (!h) return;
  const oldYaw=h.yaw;
  touchWeb(engine,state,h,dt);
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
  if(h.species==="owl") animateFlight(h,dt,oldYaw,engine.time);
  render(h,engine.time);
}

function reset(engine,I) {
  const state = engine.__regionalHunters ??= {rigs:new Map(),rooms:new Map(),I};
  state.web?.root.removeFromParent();
  state.active = null;
  state.caught = null;
  state.rooms.clear();
  state.sightings=new Map(); state.nextLook=0; state.house={};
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
  const {beginNight,restartNight,updateGame,updateDying,dispose,moveSurvivalPlayer} = p;
  if(moveSurvivalPlayer) p.moveSurvivalPlayer=function webResistance(motion) {
    const stuck=this.__regionalHunters?.active?.stuck;
    if(stuck>0) motion.multiplyScalar(Math.max(.13,.49-stuck*.94));
    return moveSurvivalPlayer.call(this,motion);
  };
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
    this.__regionalHunters?.web?.dispose();
    this.__regionalHunters = null;
    return dispose.apply(this,args);
  };
  return true;
}
