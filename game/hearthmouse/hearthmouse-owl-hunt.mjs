import { outdoorGrassCover, underBerryBush } from "./hearthmouse-kingdom-outdoors.mjs";

const clamp = (x,a,b) => Math.min(b, Math.max(a,x));
const perch = {x:-1.26,z:11.3};
const altitude = 1.91;

// A mouse can cross a thicket unseen, even if the owl has a clear ray
// from the side. A roof also protects against a low, almost horizontal pass.
export function owlCover(e,h) {
  const {x,z}=e.playerPosition, y=e.playerElevation??0;
  if (e.underShelter?.(x,y,z) || underBerryBush(x,y,z)) return true;
  for (const b of h.solids) {
    if (b.active!==false && b.minY>y+.075 && b.minY<=3 && b.minX<x && x<b.maxX && b.minZ<z && z<b.maxZ) return true;
  }
  const v=e.playerVelocity;
  return Math.hypot(v.x,v.z)<.62 && outdoorGrassCover(x,y,z);
}

export function owlSees(e,h,blocked) {
  if (h.distance>h.type.detect*(1+.18*h.pressure) || owlCover(e,h)) return false;
  const p=e.playerPosition, y=e.playerElevation??0;
  // While scouting, the head sweeps a sector. Running feet or a nearby
  // mouse can attract attention even from behind. Never see through walls.
  if (h.phase==="patrol" && h.distance>2.2 && Math.hypot(e.playerVelocity.x,e.playerVelocity.z)<.85) {
    const a=h.yaw+h.look;
    if ((p.x-h.x)*Math.sin(a)+(p.z-h.z)*Math.cos(a)<-.22*h.distance) return false;
  }
  return !blocked(h,h.x,h.y+.23,h.z,p.x,y+.066,p.z,.004,.008);
}

export function rememberOwlTarget(e,h) {
  h.targetX=e.playerPosition.x;
  h.targetZ=e.playerPosition.z;
  h.memory=[3,6,12,18][h.level];
}

function circle(h,dt,steer) {
  // Anchor at the LAST exposed point. Changing direction under a roof
  // cannot drag the search radius along with the player.
  h.memory-=dt;
  // When a roof edge interrupts a glimpse, carry through toward the
  // observed exit before banking. Otherwise the bird can oscillate on
  // the same sight line, repeatedly restarting its turn.
  if (h.reacquired && h.progress*h.duration<.4) {
    steer(h,h.targetX,h.targetZ,h.type.speed,dt);
    return;
  }
  h.orbit+=dt*h.orbitDir*1.73;
  const x=clamp(h.targetX+1.37*Math.sin(h.orbit),h.minX+.09,h.maxX-.1);
  const z=clamp(h.targetZ+1.24*Math.cos(h.orbit),h.minZ+.09,h.maxZ-.1);
  steer(h,x,z,h.type.speed*1.15,dt);
}

export function circuit(h,dt,steer,walkable) {
  h.orbit+=dt;
  if (h.orbit>7 && walkable(h,h.x,h.z,perch.x,perch.z)) {
    if (Math.hypot(perch.x-h.x,perch.z-h.z)>.045) {
      steer(h,perch.x,perch.z,h.type.speed*.95,dt);
    } else {
      h.speed=0; h.rest+=dt;
      if(h.rest>=1.65) {h.orbit=0; h.rest=0; h.steerTime=0;}
    }
    return;
  }
  const x=(h.minX+h.maxX)*.5+Math.sin(h.orbit*.81)*(h.maxX-h.minX)*.35;
  const z=(h.minZ+h.maxZ)*.5+Math.cos(h.orbit*.81)*(h.maxZ-h.minZ)*.32;
  steer(h,x,z,h.type.speed*.94,dt);
}

export function flyOwl(e,h,dt,{go,steer,walkable,blocked,prepare}) {
  const seen=owlSees(e,h,blocked);
  if (!seen) {
    if (h.phase==="alert" && h.memory>0) {
      h.orbit=Math.atan2(h.x-h.targetX,h.z-h.targetZ);
      if(!h.reacquired) h.orbitDir=h.orbitDir===1?-1:1;
      h.steerTime=0;
      h.chain=false;
      // Search locally for a few seconds before returning to the wider
      // circuit. Leave cover early and it can start another pass.
      go(h,"circle",Math.min(h.memory,3.1+h.level*1.15));
    }
    if (h.phase==="circle" && h.progress<1) return circle(h,dt,steer);
    if (h.phase!=="patrol") {
      go(h,"patrol",1);
      h.orbit=0; h.steerTime=0;
    }
    h.memory=Math.max(0,h.memory-dt);
    return circuit(h,dt,steer,walkable);
  }
  rememberOwlTarget(e,h);
  if (h.phase!=="alert") {
    const searching=h.phase==="circle";
    h.reacquired=searching;
    go(h,"alert",searching?.18:h.rest>0?.23:.38);
    h.rest=0; h.steerTime=0;
  }
  const height=e.playerElevation??0;
  const range=h.type.range*(1+.085*h.pressure);
  if (h.progress>=1 && h.grace<=0 && !h.attackBlocked && h.distance<=range && height<=h.type.rise) {
    h.reacquired=false;
    prepare(e,h);
    return;
  }
  // Approach from an angle instead of hovering directly above a runner.
  const a=Math.atan2(h.x-h.targetX,h.z-h.targetZ)+(h.chain?.84:.37);
  const offset=h.reacquired?0:h.distance>range?.25:1.35;
  const x=clamp(h.targetX+offset*Math.sin(a),h.minX,h.maxX);
  const z=clamp(h.targetZ+offset*Math.cos(a),h.minZ,h.maxZ);
  steer(h,x,z,h.type.speed*(1+.14*h.level+.025*Math.min(h.pursuit,10)),dt);
}

// Use the warning beat to line up over a clear descent. This keeps the
// bird flying and gives it a better angle across raised beds and low rails.
export function lineUpDive(h,dt,walkable) {
  const dx=h.endX-h.x, dz=h.endZ-h.z;
  const d=Math.hypot(dx,dz);
  h.speed=0;
  if (d<1.12 || h.locked || h.attack!=="dive") return;
  const step=Math.min(d-1.1,dt*(1.4+.35*h.level));
  const x=h.x+dx*step/d, z=h.z+dz*step/d;
  if(!walkable(h,h.x,h.z,x,z)) return;
  h.speed=step/dt;
  h.startX=h.x=x; h.startZ=h.z=z;
  h.arc[0]=x; h.arc[2]=z;
}

// A miss can turn into a single short ground lunge. Otherwise climb and
// bank from the actual landing, retaining the last confirmed sighting.
export function bankOwl(e,h,dt,{go,blocked,prepare,steer}) {
  const seen=owlSees(e,h,blocked);
  if (seen) rememberOwlTarget(e,h);
  if (h.grounded && h.progress<.45) {
    if (h.progress>.24 && seen && !h.attackBlocked && h.distance<1.05 && (e.playerElevation??0)<.16) {
      prepare(e,h,"grab");
    }
    return;
  }
  h.grounded=false;
  const y=h.y+clamp(altitude-h.y,-dt*4.8,dt*4.8);
  if (blocked(h,h.x,h.y,h.z,h.x,y,h.z,h.type.width,h.type.height)) return false;
  h.y=y;
  const a=h.yaw+dt*(h.orbitDir===1?3:-3);
  if(y===altitude) {
    const tx=clamp(h.x+Math.sin(a),h.minX,h.maxX);
    const tz=clamp(h.z+Math.cos(a),h.minZ,h.maxZ);
    if(Math.hypot(tx-h.x,tz-h.z)<.15) h.yaw+=dt*4.8;
    else steer(h,tx,tz,1.83,dt);
  }
  if (h.progress>=1 && h.y>=altitude) {
    h.steerTime=0;
    go(h,"alert",h.chain?.14:.29);
  }
}
