import { makeSilkWeb } from "./hearthmouse-hunter-models.mjs";

const burstSpeeds = [1.10, 1.35, 1.55, 1.75].map(x => x*1.82);
const clamp = (x,a,b) => Math.min(b,Math.max(a,x));

// Only consider corners that hide the spider from its last observation.
// Behind cover the spider uses that observation, never the hidden mouse.
function flank(h, {walkable,blocked}) {
  const {x,z,targetX:tx,targetZ:tz}=h;
  const direct=Math.hypot(tx-x,tz-z);
  let best=Infinity, waypoint=null;
  const inset=h.type.width+.035;
  for(const b of h.solids) {
    if(b.active===false || b.maxY<h.floor+.13 || (b.minY??0)>h.floor+.09 ||
       b.maxX<x-2.6 || b.minX>x+2.6 || b.maxZ<z-2.6 || b.minZ>z+2.6) continue;
    for(let i=0;i<4;i++){
      const cx=i&1?b.minX-inset:b.maxX+inset, cz=i&2?b.minZ-inset:b.maxZ+inset;
      if(cx<=h.minX || cx>=h.maxX || cz<=h.minZ || cz>=h.maxZ) continue;
      const leg=Math.hypot(x-cx,z-cz), rest=Math.hypot(cx-tx,cz-tz);
      const score=leg+rest+.2*rest;
      if(leg<.18 || leg>2.5 || rest>direct-.15 || leg+rest>direct+1.3 || score>=best) continue;
      if(!blocked(h,cx,h.y+.084,cz,tx,h.floor+.07,tz,0,.01) || !walkable(h,x,z,cx,cz)) continue;
      waypoint={x:cx,z:cz};
      best=score;
    }
  }
  return waypoint;
}

function sling(engine,h,{canSee,inReach},dt){
  if(!canSee || !inReach || h.attackBlocked || h.stuck>0) {
    h.spool=0;
    return false;
  }
  if(!h.spool){
    const weaver=h.variant==="weaver" || h.variant==="cellar" || h.variant==="broodmother";
    if(h.grace>0 || h.reload>0 || h.shot || h.chain || h.distance<Math.max(1.6,h.type.range*.96) ||
       h.distance>4.7 || !weaver && (h.variant==="huntsman" || (h.pursuit??0)<2)) return false;
    h.spool=.35;
  }
  h.speed=0;
  const p=engine.playerPosition, v=engine.playerVelocity;
  const lead=h.distance/5.6;
  const dx=p.x+v.x*lead-h.x, dz=p.z+v.z*lead-h.z;
  h.yaw=Math.atan2(dx,dz);
  h.spool=Math.max(0,h.spool-dt);
  if(!h.spool){
    const dy=(engine.playerElevation??0)+.055-h.y-.095;
    const scale=5.6/Math.max(.1,Math.hypot(dx,dy,dz));
    h.shot={x:h.x,y:h.y+.095,z:h.z,vx:dx*scale,vy:dy*scale,vz:dz*scale,life:1.04};
    h.reload=h.variant==="weaver"?3:4.7;
    engine.audio?.noise?.(.08,.14,4600);
  }
  return true;
}

// Called only in alert. Ordinary leaps, drops and chained leaps return to
// the common attack controller so all of them use the same swept collision.
export function spiderHunt(engine,h,dt,s,ops){
  h.sneaking=false;
  if(h.climb && s.canSee && s.inReach && h.distance<=s.range){
    // Stay attached until the entry grace is over, then drop instead of
    // throwing silk at a mouse already underneath us.
    h.spool=0;
    h.speed=0;
    return h.grace>0 || h.attackBlocked;
  }
  if(sling(engine,h,s,dt))return true;
  if(h.climbDir)return false;
  const seen=s.canSee || s.vibration;
  const close=seen && h.distance<=s.range && s.inReach;
  if(close && h.grace<=0 && !h.attackBlocked){
    h.flank=null;
    if(h.distance<.38 && Math.abs((engine.playerElevation??0)-h.y)<.085){
      ops.prepare(engine,h,"fang");
      return true;
    }
    return false;
  }
  const level=h.level??1;
  if(h.shot || close || (seen && s.motion>1.1))h.flank=null;
  else if(level && !h.flank && (h.probe-=dt)<=0){
    h.probe=.42;
    h.flank=flank(h,ops);
    if(h.flank){h.steerTime=0;h.stalkLeft=1.6;}
  }
  if(h.flank){
    if((h.stalkLeft-=dt)>0 && Math.hypot(h.x-h.flank.x,h.z-h.flank.z)>.08){
      h.sneaking=true;
      ops.steer(h,h.flank.x,h.flank.z,h.type.speed*.78,dt);
      return true;
    }
    h.flank=null;
    h.probe=1;
    h.steerTime=0;
  }
  if(!seen)return false;
  // Burst in clear lanes, with a distinct rest that rewards breaking sight.
  h.rush=(h.rush??0)+dt;
  const duration=h.variant==="huntsman"?2.3:1.48;
  if(h.rush>duration+1.05)h.rush=0;
  const burst=h.rush<duration && (h.pursuit??0)%16<14.6;
  const pace=burst ? burstSpeeds[level] : Math.min(h.type.speed,1.55)*.89;
  const lead=(s.canSee && level && !close)?Math.min(.43,h.distance/7):0;
  const v=engine.playerVelocity;
  const tx=clamp(h.targetX+v.x*lead,h.minX,h.maxX),tz=clamp(h.targetZ+v.z*lead,h.minZ,h.maxZ);
  if(h.distance>.46)ops.steer(h,tx,tz,pace,dt);
  else h.speed=0;
  return true;
}

// Silk uses a single pool for the active room. The extra strands and the
// flying tuft share one geometry. Spiderlings borrow the mother's rig meshes.
function silkPool(I){
  const box=new I.BoxGeometry(1,1,1);
  const material=new I.MeshStandardMaterial({color:0xe5faff,emissive:0x5a98cc,transparent:true,opacity:.58,depthWrite:false});
  const strand=()=>new I.Mesh(box,material);
  return {lines:[strand(),strand(),strand()],thread:strand(),young:[],dispose(){box.dispose();material.dispose();}};
}

function span(line,x,y,z,tx,ty,tz,width){
  line.position.set((x+tx)/2,(y+ty)/2,(z+tz)/2);
  line.lookAt(tx,ty,tz);
  line.scale.set(width,width,Math.hypot(tx-x,ty-y,tz-z));
}

function placeLine(engine,state,h,a,b,c,d){
  const i=h.traps.length;
  const line=state.silk.lines[i];
  const trap={x:a,z:b,dx:c-a,dz:d-b,line,broken:false};
  h.traps.push(trap);
  span(line,a,h.floor+.055,b,c,h.floor+.055,d,.009);
  engine.scene.add(line);
}

// Find narrow, genuinely traversable gaps between pairs of floor supports.
// This runs once on entry, never in the frame loop.
function threadGap(engine,state,h,blocked) {
  const bases=h.solids.filter(b=>b.active!==false && (b.minY??0)<=h.floor+.05 && b.maxY>h.floor+.08);
  const p=engine.playerPosition;
  for(const a of bases)for(const b of bases){
    for(const axis of ["X","Z"]){
      const across=axis==="X"?"Z":"X";
      const start=a["max"+axis],end=b["min"+axis];
      if(end-start<.38 || end-start>1.4)continue;
      const lo=Math.max(a["min"+across],b["min"+across]),hi=Math.min(a["max"+across],b["max"+across]);
      if(lo>=hi)continue;
      const mid=(lo+hi)/2;
      const x=axis==="X"?start:mid,z=axis==="Z"?start:mid,tx=axis==="X"?end:mid,tz=axis==="Z"?end:mid;
      if(x<h.minX||z<h.minZ||tx>h.maxX||tz>h.maxZ)continue;
      const cx=(x+tx)/2,cz=(z+tz)/2;
      if(Math.hypot(cx-h.site.wx,cz-h.site.wz)<.76 || Math.hypot(cx-p.x,cz-p.z)<1.32)continue;
      if(!blocked(h,x,h.floor+.04,z,tx,h.floor+.04,tz,0,.09)){
        placeLine(engine,state,h,x,z,tx,tz);
        return;
      }
    }
  }
}

export function mountWeb(engine,state,h,blocked) {
  if(h.species!=="spider")return;
  const pool=state.silk??=silkPool(state.I);
  h.spool=0; h.flank=null; h.probe=0; h.rush=0;
  h.reload??=0;
  if(!h.traps){
    h.traps=[];
    h.trail=[];
    h.listen=0;
    h.weave=2;
    if(h.site)threadGap(engine,state,h,blocked);
  }
  for(const trap of h.traps)if(!trap.broken){
    span(trap.line,trap.x,h.floor+.055,trap.z,trap.x+trap.dx,h.floor+.055,trap.z+trap.dz,.009);
    engine.scene.add(trap.line);
  }
  if(!h.site||h.cleared)return;
  const {wx,wz,nx,nz}=h.site;
  if(h.variant==="cellar" && !h.initialized && h.site.overhang>.23){
    const {x,z,rise,overhang}=h.site;
    const cx=x+nx*overhang,cz=z+nz*overhang;
    if(Math.hypot(engine.playerPosition.x-cx,engine.playerPosition.z-cz)>1.39){
      h.initialized=true;
      h.x=cx;h.z=cz;h.y=h.floor+rise;
      h.climbDir=1;h.climb=rise+overhang;h.hold=5;
      h.yaw=Math.atan2(-nx,-nz);h.tilt=-Math.PI;
    }
  }
  const web=state.web??=makeSilkWeb(state.I);
  web.root.position.set(wx,h.floor,wz);
  web.root.rotation.y=Math.atan2(nx,nz);
  h.webSize=h.variant==="broodmother"?1.24:1+Math.min(.13,engine.snapshot.night*.01);
  web.root.scale.setScalar(h.webSize);
  web.material.emissiveIntensity=.64;
  engine.scene.add(web.root);
  if(h.variant==="broodmother"){
    if(!pool.young.length)for(let i=0;i<2;i++){
      const child=h.rig.root.clone();
      child.name="Spiderling";
      child.scale.setScalar(.29);
      child.visible=true;
      pool.young.push(child);
    }
    engine.scene.add(...pool.young);
  }
}

export function unmountWeb(state){
  const h=state.active;
  if(h?.species==="spider"){
    h.stuck=h.gather=h.spool=0;
    h.shot=null;h.caughtWeb=null;h.silkScale=1;
  }
  state.web?.root.removeFromParent();
  if(state.silk){
    for(const line of state.silk.lines)line.removeFromParent();
    for(const child of state.silk.young)child.removeFromParent();
    state.silk.thread.removeFromParent();
  }
}

export function disposeSilk(state){
  if(!state)return;
  unmountWeb(state);
  state.silk?.dispose();
  state.web?.dispose();
}

function rememberTrail(engine,state,h,dt,speed,blocked){
  // Remember repeated noisy passages, then lay a tripwire only after the
  // spider itself reaches the trail and the mouse has moved well clear.
  if(h.traps.length>=state.silk.lines.length)return;
  const p=engine.playerPosition;
  h.weave-=dt;
  if((h.listen-=dt)>0)return;
  h.listen=.28;
  if(speed>.64 && engine.onGround && h.distance<4 && Math.abs((engine.playerElevation??0)-h.floor)<.1){
    const old=h.trail.find(t=>Math.hypot(t.x-p.x,t.z-p.z)<.64);
    if(old){if(engine.time-old.time>1){old.count++;old.time=engine.time;}}
    else {
      if(h.trail.length>=28)h.trail.shift();
      h.trail.push({x:p.x,z:p.z,nx:engine.playerVelocity.z/speed,nz:-engine.playerVelocity.x/speed,count:1,time:engine.time});
    }
  }
  if(h.weave>0 || h.phase==="strike" || h.phase==="recover" || h.climb || h.y-h.floor>.05)return;
  for(const t of h.trail){
    if(t.count<2 || Math.hypot(t.x-h.x,t.z-h.z)>.72 || Math.hypot(t.x-p.x,t.z-p.z)<1.3)continue;
    if(h.traps.some(w=>Math.hypot(w.x-t.x,w.z-t.z)<.88))continue;
    const x=t.x-t.nx*.46,z=t.z-t.nz*.46,tx=t.x+t.nx*.46,tz=t.z+t.nz*.46;
    if(Math.min(x,tx)<h.minX || Math.max(x,tx)>h.maxX || Math.min(z,tz)<h.minZ || Math.max(z,tz)>h.maxZ)continue;
    if(blocked(h,x,h.floor+.03,z,tx,h.floor+.03,tz,.01,.09) ||
       blocked(h,h.x,h.y,h.z,t.x,h.floor,t.z,.01,.1))continue;
    placeLine(engine,state,h,x,z,tx,tz);
    h.weave=3;
    break;
  }
}

function alarm(h,x,z,go){
  h.targetX=x; h.targetZ=z;
  h.memory=Math.max(2.35,h.memory);
  if(h.phase==="patrol"){go(h,"alert",.21);h.steerTime=0;}
}

function tearFree(engine,state,h){
  if(h.caughtWeb===h.site && h.site){
    h.cleared=true;
    state.web.root.removeFromParent();
    for(const child of state.silk.young)child.removeFromParent();
  }else if(h.caughtWeb){
    h.caughtWeb.broken=true;
    h.caughtWeb.line.removeFromParent();
  }
  h.caughtWeb=null;
  h.stuck=h.gather=0;
  h.silkScale=1;
  h.silkGrace=.52;
  engine.audio?.tone?.(1160,.12,.042,"triangle",650);
}

function snag(engine,state,h,web,go){
  if(h.stuck || h.silkGrace>0 || engine.__giantCampaign?.mode==="exploration")return;
  h.caughtWeb=web;
  h.stuck=.001;h.gather=0;h.silkScale=.45;
  h.pullX=h.pullZ=0;
  alarm(h,engine.playerPosition.x,engine.playerPosition.z,go);
  engine.audio?.noise?.(.09,.21,2800);
  if(engine.kingdom?.snips){
    tearFree(engine,state,h);
    return;
  }
  engine.showMessage?.("Snagged! Change direction to tear free.",1.1);
}

function advanceShot(engine,state,h,dt,{blocked,go}){
  const s=h.shot,line=state.silk.thread;
  const x=s.x+dt*s.vx, y=s.y+dt*s.vy, z=s.z+dt*s.vz;
  const wall=blocked(h,s.x,s.y,s.z,x,y,z,.015,.025);
  const p=engine.playerPosition, py=(engine.playerElevation??0)+.05;
  const t=clamp(((p.x-s.x)*s.vx+(py-s.y)*s.vy+(p.z-s.z)*s.vz)/(5.6*5.6),0,dt);
  const hit=Math.hypot(s.x+s.vx*t-p.x,s.y+s.vy*t-py,s.z+s.vz*t-p.z)<.116 &&
    !blocked(h,s.x,s.y,s.z,p.x,py,p.z,.01,.01);
  if(!wall && hit)snag(engine,state,h,null,go);
  if(wall || hit || (s.life-=dt)<=0){
    h.shot=null;
    line.removeFromParent();
    return;
  }
  span(line,x,y,z,x-.069*s.vx,y-.069*s.vy,z-.069*s.vz,.034);
  if(!line.parent)engine.scene.add(line);
  s.x=x;s.y=y;s.z=z;
}

export function touchWeb(engine,state,h,dt,ops){
  if(h.species!=="spider")return;
  const {site}=h,p=engine.playerPosition,v=engine.playerVelocity;
  const speed=Math.hypot(v.x,v.z);
  h.reload-=dt;
  h.silkGrace=(h.silkGrace??0)-dt;
  if(h.phase==="patrol")h.spool=0;
  if(h.shot)advanceShot(engine,state,h,dt,ops);
  rememberTrail(engine,state,h,dt,speed,ops.blocked);
  const grounded=Math.abs((engine.playerElevation??0)-h.floor)<.17;
  for(const trap of h.traps){
    if(trap.broken || !grounded || speed<.62)continue;
    const dx=p.x-trap.x,dz=p.z-trap.z;
    const t=clamp((dx*trap.dx+dz*trap.dz)/(trap.dx**2+trap.dz**2),0,1);
    if(Math.hypot(dx-trap.dx*t,dz-trap.dz*t)<.1)snag(engine,state,h,trap,ops.go);
  }
  if(site && !h.cleared){
    const {wx,wz,nx,nz}=site;
    const dx=p.x-wx,dz=p.z-wz;
    const along=dx*nx+dz*nz,across=dx*nz-dz*nx;
    const close=grounded && Math.abs(across)<.4*h.webSize && Math.abs(along-.09)<.27;
    if(h.variant==="broodmother")for(let i=0;i<state.silk.young.length;i++){
      const child=state.silk.young[i],angle=engine.time*2.2+i*Math.PI;
      const side=.29*Math.sin(angle),front=.12*Math.cos(angle);
      const x=wx+side*nz+front*nx,z=wz-side*nx+front*nz;
      child.position.set(x,h.floor,z);
      child.rotation.set(0,Math.atan2(nz,-nx)+angle,0);
      if(grounded && speed>.48 && Math.hypot(x-p.x,z-p.z)<.43)alarm(h,x,z,ops.go);
    }
    if(close && speed>.62)snag(engine,state,h,site,ops.go);
    if(close && !h.stuck && !h.cleared && speed<=.62){
      state.web.material.emissiveIntensity=1.28;
      if(!h.full && (h.gather+=dt)>=.29){
        const count=h.variant==="broodmother"?3:h.variant==="weaver"?2:1;
        if(engine.collectWebSilk?.(count)){h.caughtWeb=site;tearFree(engine,state,h);}
        else h.full=true;
      }
    }else if(!h.stuck){
      h.gather=0;
      h.full=false;
      state.web.material.emissiveIntensity=.64;
    }
  }
  if(!h.stuck)return;
  h.stuck+=dt;
  if(h.caughtWeb && h.caughtWeb===site){
    state.web.material.emissiveIntensity=1.35+.55*Math.sin(20*h.stuck);
    state.web.root.scale.y=h.webSize*(1+.07*Math.sin(39*h.stuck));
  }
  if(speed>.17){
    const x=v.x/speed,z=v.z/speed;
    if(x*h.pullX+z*h.pullZ<.24 && (h.pullX || h.pullZ))h.gather+=.26;
    h.pullX=x;h.pullZ=z;
    const sprint=speed>1.39;
    h.gather+=dt*(sprint?.54:1);
    if(sprint)h.silkScale=Math.max(.2,h.silkScale-dt*.46);
  }
  if(engine.kingdom?.snips || h.gather>.86 || h.stuck>2.35)tearFree(engine,state,h);
}
