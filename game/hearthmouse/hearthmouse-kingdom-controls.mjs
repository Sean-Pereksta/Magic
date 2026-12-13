// Touch, the trail HUD and predator bearings share one lifetime per game.
// Only genuine touch gestures drive the faster look. Controllers and desktop
// retain the original engine's independent dead zones and sensitivity.
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";
import { slots } from "./hearthmouse-kingdom-core.mjs";
import { controlsStyle } from "./hearthmouse-kingdom-controls-style.mjs";

const SETTINGS_KEY = "hearthmouse.trail.controls.1";
const clamp = (v, lo, hi) => Math.max(lo, Math.min(v, hi));
const ranges = [
  ["horizontal","Horizontal sensitivity",250,50,400],
  ["vertical","Vertical sensitivity",160,50,300],
  ["ring","Joystick size",100,75,125],
  ["lift","Raise controls (px)",0,0,50],
  ["inset","Move controls inward (px)",0,0,50],
  ["buttons","Raise action buttons (px)",0,0,50],
  ["glow","Warning intensity",85,0,100],
];
const switches = [
  ["quick","Double tap to turn around",true],
  ["left","Move with the right thumb",false],
  ["marks","Directional symbols",true],
  ["still","Reduce pulsing and flashes",false],
  ["haptic","Vibrate when attacked",false],
];
export function controlOptions(source) {
  const settings = {};
  for (const [key,,defaultValue,min,max] of ranges) {
    const value = source?.[key];
    settings[key] = Number.isFinite(value) ? clamp(value,min,max) : defaultValue;
  }
  for (const [key,,defaultValue] of switches) {
    settings[key] = typeof source?.[key] === "boolean" ? source[key] : defaultValue;
  }
  return settings;
}

function readOptions() {
  try { return controlOptions(JSON.parse(localStorage.getItem(SETTINGS_KEY))); }
  catch { return controlOptions(); }
}

// Clockwise, starting in front. Eighth index is directly overhead.
// engine.yaw increases counterclockwise, and zero looks down the negative Z axis.
export function predatorBearing(dx,dy,dz,yaw) {
  if (dy > .5 && dx*dx + dz*dz < .36*dy*dy) return 8;
  return Math.round((Math.atan2(dx, -dz) + yaw) * 4/Math.PI) & 7;
}

function recordThreat(e,out,position,alert,attack,span,commits,locked) {
  if (!position) return;
  const dx = position.x - e.playerPosition.x, dz = position.z - e.playerPosition.z;
  const dy = (position.y ?? 0) - (e.playerElevation ?? 0);
  const distance = Math.hypot(dx,dy,dz);
  if (!(distance < span)) return;
  const edge = predatorBearing(dx,dy,dz,e.yaw);
  const strength = attack ? 1 : alert ? .68 + .17*(1-distance/span) :
    .12 + .47*(1-distance/span);
  out[edge] = Math.max(out[edge],strength);
  if (commits && attack && locked) commits[edge] = 1;
}

// Read active simulation actors only, no extra LOS or navigation queries.
export function threatEdges(engine, out = new Float32Array(9), commits) {
  out.fill(0);
  commits?.fill(0);
  if (engine.snapshot.phase !== "foraging" || engine.__livingHouse?.playerTunnelTransit ||
      engine.insideNest?.() || engine.__giantCampaign?.mode === "exploration") return out;
  for (const cat of engine.cats) {
    const targeting = cat.targetId === "player";
    const paw = cat.__pawSweep?.phase;
    const active = targeting && (cat.pouncePhase === "windup" || cat.pouncePhase === "flight" ||
      paw === "windup" || paw === "flight");
    const locked = paw === "flight" || cat.pouncePhase === "flight" ||
      (cat.pouncePhase === "windup" && cat.__physicalPounce?.locked);
    const tracking = targeting && cat.state === "chase";
    const position = cat.rig?.root?.position;
    if (!tracking && Math.abs((position?.y ?? 0)-(engine.playerElevation ?? 0)) > 2.6) continue;
    recordThreat(engine,out,position,tracking,active,tracking ? 7 : 4.2,commits,locked);
  }
  const h = engine.__regionalHunters?.active;
  if (h) {
    // A stalking hunter still gives a faint proximity hint. A circling owl
    // is searching the shelter, so reserve the pulse for an actual attack.
    const tracking = !h.sneaking && (h.phase === "alert" || h.phase === "circle");
    const active = h.phase === "windup" || h.phase === "strike" || h.spool > 0;
    const tracked = h.species === "owl" || h.species === "spider";
    const locked = h.spool > 0 ? false : tracked ? h.locked : h.phase === "strike";
    recordThreat(engine,out,h,tracking,active,h.species === "owl" ? 9 : 5.2,commits,locked);
    if (h.shot) recordThreat(engine,out,h.shot,true,true,5.2,commits,true);
  }
  return out;
}

export function swipeLook(engine,settings,dx,dy,shortSide) {
  const sensitivity = Math.PI / clamp(shortSide*.38,110,190);
  engine.yaw -= dx*sensitivity*settings.horizontal/250;
  engine.pitch = clamp(engine.pitch - dy*sensitivity*settings.vertical/320,-1.05,.92);
}

export function stickLook(engine,settings,stick,delta) {
  engine.yaw -= stick.x*delta*2.55*settings.horizontal/100;
  engine.pitch = clamp(engine.pitch - stick.y*delta*1.72*settings.vertical/100,-1.05,.92);
}

export function joystickVector(dx,dy,radius) {
  const distance = Math.hypot(dx,dy);
  if (distance <= radius*.045) return { x:0, y:0, power:0 };
  const power = Math.min(1,(distance / radius - .045)/.955);
  return { x:dx*power/distance, y:dy*power/distance, power };
}

export function movementVector({x,y,power},pace) {
  if (power === 0) return {moveX:0,moveY:0};
  // Remap the engine's fixed 11% dead zone, preserving its stealth,
  // footstep noise, surface detection and camera bob speed bands.
  const enginePower = pace === "Sneak" ? Math.min(.37,power) : pace === "Run" ? 1 : power;
  const s = (.11+.89*enginePower)/power;
  return {moveX:x*s,moveY:y*s};
}

// Traversal leaves its nearby collider list populated after each physics step.
// Give the near plane and head bob clearance under low furniture and restore
// standing eye height after tunnel travel, without a second scene query.
export function adjustEyeHeight(engine,delta) {
  const t = engine.__survival?.traversal;
  if (!t || engine.__livingHouse?.playerTunnelTransit) return;
  const {x,z} = engine.playerPosition;
  let target = .066;
  for (const c of t.candidates) {
    if (c.active === false || c.minY == null || c.minY <= t.elevation ||
        c.minY >= t.elevation+.107 || x < c.minX-.035 || x > c.maxX+.035 ||
        z < c.minZ-.035 || z > c.maxZ+.035) continue;
    target = Math.min(target,Math.max(.035,c.minY-t.elevation-.032));
  }
  // Crouch promptly, ease back up in a fraction of a second.
  t.groundEye = Math.min(target,t.groundEye+delta*.135);
}

export function adjustTrailMovement(engine,state,delta) {
  adjustEyeHeight(engine,delta);
  if (state.look?.stick) stickLook(engine,state.settings,state.look.stick,delta);
  const keys = engine.keys;
  const keysMoving = keys.has("KeyW") || keys.has("KeyS") || keys.has("KeyA") || keys.has("KeyD") ||
    keys.has("ArrowUp") || keys.has("ArrowDown") || keys.has("ArrowLeft") || keys.has("ArrowRight");
  const wantsRun = keysMoving ? (keys.has("ShiftLeft") || keys.has("ShiftRight")) &&
    !(keys.has("ControlLeft") || keys.has("ControlRight") || keys.has("KeyC")) :
    Math.hypot(engine.touch.moveX,engine.touch.moveY) >= .11+.89*.78;
  const free = engine.__giantCampaign?.mode === "exploration";
  const running = wantsRun && !engine.__livingHouse?.playerTrap && !engine.__livingHouse?.playerTunnelTransit;
  state.energy = free ? 1 : clamp(state.energy + (running ? -delta/8 : delta/5),0,1);
  const m = engine.survivalMovement;
  if (!m) return;
  if (state.move || (running && state.energy < .25)) {
    engine.survivalMovement = {
      ...m,
      // A fatigued mouse can still escape and climb. Avoid a binary stop.
      speed:m.speed*(running ? .68+.32*Math.min(1,state.energy*4) : 1),
      acceleration:m.acceleration*(state.move ? 1.35 : 1),
      turn:m.turn*(state.move ? 2.2/1.35 : 1),
    };
  }
}

function node(tag,className,label) {
  const result = document.createElement(tag);
  result.className = className;
  if (label) result.textContent = label;
  return result;
}

function applyOptions(s) {
  const {settings:o,host} = s;
  host.classList.toggle("trail-left",o.left);
  host.classList.toggle("trail-calm",o.still);
  host.classList.toggle("trail-arrows",o.marks);
  host.style.setProperty("--trail-scale",o.ring/100);
  host.style.setProperty("--trail-lift",o.lift + "px");
  host.style.setProperty("--trail-inset",o.inset + "px");
  host.style.setProperty("--trail-buttons",o.buttons + "px");
}

export function openKingdomControls(engine) {
  const s = engine.__kingdomControls ?? mount(engine);
  if (!s || s.dialog?.open) return;
  const dialog = s.dialog = node("dialog","trail-dialog");
  dialog.setAttribute("aria-label","Controls and warnings");
  dialog.addEventListener("keydown",event => {
    event.stopPropagation();
  });
  const header = node("header","");
  const close = node("button","","Done");
  close.onclick = () => dialog.close();
  header.append(node("h2","","Controls & warnings"),close);
  const content = node("div","trail-options");
  const description = node("p","","Swipe on the look side to aim, or hold the ring to keep turning. Drag farther on the move stick to run. Tap Auto to switch pace.");
  const reset = node("button","","Restore defaults");
  const error = node("p","");
  const update = () => {
    applyOptions(s);
    try { localStorage.setItem(SETTINGS_KEY,JSON.stringify(s.settings)); }
    catch { error.textContent = "Changes apply for this session. Storage unavailable."; }
  };
  const render = () => {
    content.replaceChildren(description);
    for (const [key,label,,min,max] of [...ranges,...switches]) {
      if (key === "haptic" && !navigator.vibrate) continue;
      const row = node("label","");
      row.append(node("span","",label));
      const input = node("input","");
      row.append(input);
      const numeric = Number.isFinite(min);
      if (numeric) {
        Object.assign(input,{type:"range",min,max,step:5,value:s.settings[key]});
        const output = node("output","");
        row.append(output);
        const read = () => output.value = input.value + (key === "lift" || key === "inset" || key === "buttons" ? "" : "%");
        input.addEventListener("input",read);
        read();
      } else {
        Object.assign(input,{type:"checkbox",checked:s.settings[key]});
      }
      input.addEventListener("input",() => {
        s.settings[key] = numeric ? input.valueAsNumber : input.checked;
        update();
      });
      content.append(row);
    }
    content.append(node("p","","Red edges point toward nearby hunters. A stronger glow means pursuit or search. A pulse warns of an attack. Dodge when the edge flashes bright. Walk or rest to refill your sprint meter."),reset,error);
  };
  reset.onclick = () => { s.settings = controlOptions(); update(); render(); };
  render();
  dialog.append(header,content);
  dialog.onclose = () => { dialog.remove(); s.dialog = null; };
  document.body.append(dialog);
  dialog.showModal();
}

function attachGestures(engine,s) {
  const {host} = s;
  let lastTap = null;
  const gestures = ["move","look"];
  const end = key => {
    const g = s[key];
    if (!g) return;
    if (g.nub) g.nub.style.transform = "";
    s[key] = null;
    if (key === "move") engine.setTouch({moveX:0,moveY:0});
  };
  const cancel = () => { for (const key of gestures) end(key); lastTap = null; };
  const listener = {capture:true,signal:s.life.signal};
  window.addEventListener("blur",cancel,listener);
  document.addEventListener("visibilitychange",cancel,listener);

  function update(key,g,x,y) {
    if (g.swipe) {
      swipeLook(engine,s.settings,x-g.lastX,y-g.lastY,Math.min(innerWidth,innerHeight));
    } else {
      const v = joystickVector(x-g.x,y-g.y,g.radius);
      g.nub.style.transform = "translate("+(v.x*g.radius*.72)+"px,"+(v.y*g.radius*.72)+"px)";
      if (key === "move") {
        g.vector = v;
        engine.setTouch(movementVector(v,s.pace.textContent));
      } else g.stick = v;
    }
    g.lastX = x; g.lastY = y;
    if (Math.hypot(x-g.x,y-g.y)>9) g.dragged = true;
  }
  function touch(e) {
    if (e.pointerType !== "touch" && e.pointerType !== "pen") return;
    const zone = e.target.closest(".touch-zone");
    if (!zone) return;
    const key = zone.classList.contains("move-zone") ? "move" : "look";
    const x = e.clientX, y = e.clientY;
    e.stopPropagation(); e.preventDefault();
    if (engine.paused || engine.snapshot.phase !== "foraging" || document.querySelector("dialog[open]")) {
      cancel();
      return;
    }
    if (e.type === "pointerdown") {
      if (s[key]) return;
      zone.setPointerCapture(e.pointerId);
      const ring = zone.querySelector(".touch-ring");
      const swipe = key === "look" && !ring.contains(e.target);
      s[key] = { id:e.pointerId,x,y,lastX:x,lastY:y,started:e.timeStamp,swipe,
        radius:ring.getBoundingClientRect().width*.415,nub:ring.querySelector(".touch-nub") };
      return;
    }
    const g = s[key];
    if (!g || g.id !== e.pointerId) return;
    if (e.type === "pointermove") return update(key,g,x,y);
    if (e.type === "pointerup" && key === "look") {
      if (g.swipe) update(key,g,x,y);
      if (!g.dragged && s.settings.quick && e.timeStamp-g.started < 225) {
        if (lastTap && e.timeStamp-lastTap.t < 330 && Math.hypot(x-lastTap.x,y-lastTap.y)<36) {
          engine.yaw += Math.PI; lastTap = null;
        } else lastTap = { x,y,t:e.timeStamp };
      } else lastTap = null;
    }
    end(key);
  }
  for (const type of ["pointerdown","pointermove","pointerup","pointercancel","lostpointercapture"]) {
    host.addEventListener(type,touch,listener);
  }
  s.pace.onclick = () => {
    s.pace.textContent = {Auto:"Sneak",Sneak:"Run",Run:"Auto"}[s.pace.textContent];
    if (s.move?.vector) engine.setTouch(movementVector(s.move.vector,s.pace.textContent));
  };
  s.cancel = cancel;
}

function mount(engine) {
  if (typeof document === "undefined") return;
  const host = document.querySelector?.(".game-shell");
  if (!host) return;
  if (!document.getElementById("trail-styles")) {
    const style = document.createElement("style");
    style.id = "trail-styles";
    style.textContent = controlsStyle;
    document.head.append(style);
  }
  const life = new AbortController();
  const hud = node("div","trail-hud");
  hud.hidden = true;
  const arrows = ["↑","↗","→","↘","↓","↙","←","↖","⇈"];
  const lights = arrows.map((icon,i) => {
    const edge = node("div","trail-edge trail-e"+i);
    edge.setAttribute("aria-hidden","true");
    edge.append(node("i","",icon));
    hud.append(edge);
    return edge;
  });
  const badge = node("button","trail-badge");
  badge.title = "Pack and supplies · I";
  badge.onclick = () => engine.openBurrow?.("supplies");
  badge.innerHTML = `<svg width="30" height="30" viewBox="0 0 36 36" aria-hidden="true">
    <circle cx="18" cy="18" r="17" fill="#454132" stroke="#bb9655"/>
    <g stroke="#e8c396" stroke-width="3" fill="#af6752"><circle cx="9" cy="12" r="5.8"/><circle cx="27" cy="12" r="5.8"/></g>
    <path d="M7 22C6 7 30 7 29 22Q18 36 7 22Z" fill="#e0b37e"/>
    <path d="M9 22Q15 18 18 24Q22 18 27 22Q18 36 9 22Z" fill="#ffe8c1"/>
    <g fill="#331e1f"><circle cx="13" cy="18" r="2.1"/><circle cx="23" cy="18" r="2.1"/><ellipse cx="18" cy="24" rx="2.6" ry="1.8"/></g>
    <path d="M11 23L3 21M11 25L4 27M25 23L33 21M25 25L32 27" stroke="#fff2cb" stroke-linecap="round"/>
  </svg><div><div class="trail-slots"><b aria-label="One life">♥</b> <span></span></div><div class="trail-meter" role="meter" aria-label="Sprint stamina" aria-valuemin="0" aria-valuemax="100"><i></i></div></div>`;
  const pace = node("button","trail-pace","Auto");
  pace.title = "Movement speed · Auto, Sneak or Run";
  hud.append(badge,pace);
  host.append(hud);
  const s = engine.__kingdomControls = {
    settings:readOptions(),life,host,hud,pace,energy:1,
    edges:new Float32Array(9),commits:new Uint8Array(9),lights,
    slots:badge.querySelector("span"),meter:badge.querySelector(".trail-meter"),
    adjustMovement(delta) { adjustTrailMovement(engine,s,delta); },
  };
  applyOptions(s);
  attachGestures(engine,s);
  const dispose = engine.dispose;
  engine.dispose = function(...args) {
    life.abort(); s.observer?.disconnect();
    s.dialog?.remove(); hud.remove();
    s.cancel();
    delete engine.__kingdomControls;
    return dispose.apply(this,args);
  };
  return s;
}

function addJournalAction(engine,s) {
  const journal = engine.__giantJournal;
  if (s.observer || !journal) return;
  const attach = () => {
    const section = journal.querySelector("section");
    if (!section || section.querySelector(".trail-settings")) return;
    const button = node("button","trail-settings","Controls & warnings");
    button.onclick = () => openKingdomControls(engine);
    section.prepend(button);
  };
  s.observer = new MutationObserver(attach);
  s.observer.observe(journal,{childList:true});
  attach();
}

registerFrameVisualStage("trail-hud",engine => {
  const s = engine.__kingdomControls ?? mount(engine);
  if (!s) return;
  addJournalAction(engine,s);
  const playing = engine.snapshot.phase === "foraging";
  const active = playing && !engine.paused && !document.querySelector("dialog[open]");
  if (!active) {
    if (!s.hud.hidden) { s.cancel(); s.hud.hidden = true; }
    if (!playing) s.energy = 1;
    return;
  }
  if (s.hud.hidden) s.hud.hidden = false;
  const bag = engine.kingdom?.bag;
  const slotText = bag ? slots(engine.kingdom)+"/"+engine.kingdom.capacity : "";
  if (s.slots.textContent !== slotText) {
    s.slots.textContent = slotText;
    s.slots.closest("button").setAttribute("aria-label","Pack and supplies · "+slotText+" slots");
  }
  const energy = Math.round(s.energy*100);
  if (energy !== s.lastEnergy) {
    s.meter.firstChild.style.transform = "scaleX("+s.energy+")";
    s.meter.setAttribute("aria-valuenow",energy);
    s.lastEnergy = energy;
  }
  threatEdges(engine,s.edges,s.commits);
  let attack = false;
  for (let i = 0; i < s.lights.length; i++) {
    const light = s.lights[i], value = s.edges[i];
    if (value === 1) attack = true;
    const opacity = Math.round(value*s.settings.glow)/100;
    const phase = s.commits[i] ? 2 : value === 1 ? 1 : 0;
    if (light.__level !== opacity || light.__phase !== phase) {
      light.style.opacity = opacity;
      light.style.setProperty("--trail-bright",opacity);
      light.classList.toggle("trail-windup",phase === 1);
      light.classList.toggle("trail-strike",phase === 2);
      light.__phase = phase;
      light.__level = opacity;
    }
  }
  if (attack && !s.attacking && s.settings.haptic) {
    try { navigator.vibrate?.([38,65,38]); } catch { /* Embedded browsers may deny vibration. */ }
  }
  s.attacking = attack;
},1/30);
