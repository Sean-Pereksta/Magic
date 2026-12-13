// Shared timing for the airborne hunters. The target is a contact point,
// distinct from the end of the owl's low pass.
const clamp=(v,a,b)=>Math.min(b,Math.max(a,v));
const tracking=[.35,.55,.7,.78];
const flightSpeed=[1.6,2,2.4,2.8];
const followUp=[.05,.25,.55,.75];

export function skillLevel(engine) {
  const mode=engine.__giantCampaign?.mode;
  if (mode==="hardcore") return 3;
  if (mode==="builder") return 0;
  return ({gentle:0,standard:1,hard:2,nightmare:3})[engine.catDifficulty]??1;
}

export function contactTime(h,d) {
  if (h.attack==="fang") return .13;
  if (h.attack==="grab") return .19;
  if (h.species==="owl") {
    const speed=1.82*flightSpeed[h.level]*(1+Math.min(.12,.01*h.pursuit));
    return Math.max(.39,Math.hypot(d,h.startY-h.endY)/speed);
  }
  return (.33+d*.07)/(1+.14*h.pressure);
}

export function aim(e,h,dt) {
  const p=e.playerPosition, v=e.playerVelocity;
  const flying=h.phase==="strike";
  const wind=flying?0:h.duration*(1-h.progress);
  const short=h.attack==="fang" || h.attack==="grab";
  const weight=clamp(.79+.085*h.level+.09*h.pressure,.72,1);
  const scale=weight*(h.silkScale??1);
  h.endY=clamp((e.playerElevation??0)-h.floor,0,h.type.rise);
  let x=p.x,z=p.z;
  for(let i=0;i<4;i++) {
    const lead=flying?h.duration*(1-h.progress):wind+contactTime(h,Math.hypot(x-h.x,z-h.z));
    x=p.x+v.x*scale*lead; z=p.z+v.z*scale*lead;
  }
  // Bias toward a repeated sidestep, never beyond the visible reach.
  const bias=h.dodgeBias*.047*h.level;
  const heading=Math.atan2(p.x-h.x,p.z-h.z);
  x+=bias*Math.cos(heading); z-=bias*Math.sin(heading);
  const span=Math.hypot(x-h.startX,z-h.startZ);
  const limit=short?(h.attack==="grab"?1.15:.55):h.type.range*(1.46+.09*h.level);
  if(span>limit) {
    x=h.startX+(x-h.startX)*limit/span;
    z=h.startZ+(z-h.startZ)*limit/span;
  }
  if (dt) {
    // No instant 180s. Corrections become much smaller after takeoff.
    const d=Math.hypot(x-h.endX,z-h.endZ);
    const k=d?Math.min(1,dt*(flying?1.52:5.4)/d):1;
    x=h.endX+(x-h.endX)*k; z=h.endZ+(z-h.endZ)*k;
  }
  h.endX=clamp(x,h.minX,h.maxX); h.endZ=clamp(z,h.minZ,h.maxZ);
  h.yaw=Math.atan2(h.endX-h.x,h.endZ-h.z);
}

export function updateAim(engine,h,dt,visible) {
  if(h.locked) return;
  const flight=h.phase==="strike";
  const left=flight?h.duration*(1-h.progress):h.duration*(1-h.progress)+
    contactTime(h,Math.hypot(h.endX-h.x,h.endZ-h.z));
  // A real escape window remains even on a high-pressure night.
  const window=Math.max(h.attack==="fang"?.14:h.attack==="grab"?.18:.28,
    (1-tracking[h.level])*h.totalTime);
  if(!visible || left<=window) {
    h.locked=true;
    return;
  }
  aim(engine,h,dt);
}

export function missed(e,h,visible) {
  if (!visible || !h.level) { h.dodgeBias*=.6; return; }
  const side=(e.playerPosition.x-h.endX)*Math.cos(h.yaw)-(e.playerPosition.z-h.endZ)*Math.sin(h.yaw);
  h.dodgeBias=h.dodgeBias*.62+.38*clamp(side*2,-1,1);
}

export function canChain(h) {
  if(h.chain || h.pursuit>15 && h.pursuit%5<1.8) return false;
  const odds=followUp[h.level]+Math.min(h.pursuit,10)*.012;
  return Math.random()<odds;
}
