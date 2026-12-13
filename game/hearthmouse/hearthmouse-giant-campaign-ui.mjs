import { HOUSES, MODES, ROLES, STRUCTURES, STORY_EVENTS, startingNight, newCampaign, purchase } from "./hearthmouse-giant-campaign-core.mjs";
import { hunterProfile, hunterCatchMessage } from "./hearthmouse-regional-hunters.mjs";
import { ROOM_LAYOUTS } from "./hearthmouse-circulation-layout.mjs";
import { houseAtlas } from "./hearthmouse-atlas.mjs";

const el = (tag, name, text) => {
  const node = document.createElement(tag);
  if (name) node.className = name;
  if (text != null) node.textContent = text;
  return node;
};

function button(text, onClick, name = "") {
  const node = el("button", name, text);
  node.type = "button";
  node.addEventListener("click", onClick);
  return node;
}

function select(label, values, current, change) {
  const row = el("label");
  row.append(el("span", "", label));
  const field = el("select");
  for (const [value, name] of values) field.add(new Option(name, String(value)));
  field.value = String(current);
  field.addEventListener("change", () => change(field.value));
  row.append(field);
  return row;
}

function task(c) {
  const m = c.mission;
  if (!m) return "";
  const completed = m.progress >= m.count;
  return (completed ? "✓ " : "") + m.title + (m.count > 1 ? "  " + Math.min(m.progress, m.count) + "/" + m.count : "");
}

function journal(engine, heading, section, mapFirst = false) {
  const dialog = engine.__giantJournal;
  if (!dialog || dialog.open) return;
  const resume = engine.snapshot.phase === "foraging";
  const locked = document.pointerLockElement === engine.canvas;
  const openedAt = engine.time, paused = engine.paused;
  if (resume) {
    engine.paused = true;
    engine.keys.clear();
    engine.interactQueued = engine.jumpQueued = false;
    engine.setTouch({ moveX: 0, moveY: 0, lookX: 0, lookY: 0 });
    if (locked) document.exitPointerLock?.();
  }
  const title = el("header");
  const label = el("h2", "", heading);
  title.append(label);
  dialog.classList.remove("gj-map-open");
  dialog.replaceChildren(title, section);
  if (resume) {
    let atlas;
    const toggle = button("", () => showPage(!dialog.classList.contains("gj-map-open")), "gj-switch");
    function showPage(showMap) {
      if (showMap) atlas ??= houseAtlas(engine);
      dialog.classList.toggle("gj-map-open", showMap);
      label.textContent = showMap ? "House map" : heading;
      toggle.textContent = showMap ? "Journal · J" : "Map · M";
      if (atlas) atlas.hidden = !showMap;
      section.hidden = showMap;
      if (atlas && !atlas.parentNode) dialog.append(atlas);
      dialog.scrollTop = 0;
    }
    title.append(toggle);
    showPage(mapFirst);
  }
  title.append(button(resume ? "Resume" : "Done", () => dialog.close(), "gj-close"));
  dialog.onclose = () => {
    if (!resume || engine.disposed || !dialog.isConnected) return;
    // The base engine increments its wall clock even during a pointer unlock.
    // Preserve climb, pounce and household deadlines while reading the journal.
    engine.time = openedAt;
    engine.paused = paused || document.hidden;
    if (locked && !document.hidden) engine.captureMouse();
  };
  dialog.showModal();
  dialog.scrollTop = 0;
}

function configure(engine, c, summaryButton) {
  const section = el("section");
  const custom = el("div", "gj-fields");
  const detail = el("p", "gj-detail");
  const hint = el("p", "gj-detail");
  const update = () => {
    summaryButton.textContent = MODES[c.mode][0] + "  ·  " + HOUSES[c.layout] + "   ›";
    detail.textContent = MODES[c.mode][1];
    custom.hidden = c.mode !== "custom";
    hint.textContent = "The selected event opens on night " + startingNight(c) + ". Later events follow the seasons.";
    toggleDifficulty(c.mode);
  };
  section.append(select("Game mode", Object.entries(MODES).map(([k, v]) => [k, v[0]]), c.mode, v => {
    c.mode = v; update();
  }), detail, select("House", HOUSES.map((name, i) => [i, name]), c.layout, v => {
    c.layout = Number(v); update();
  }));
  custom.append(
    select("First night", Array.from({ length: 12 }, (_, i) => [i + 1, "Night " + (i + 1)]), c.firstNight, v => {
      c.firstNight = Number(v); update();
    }),
    select("Opening event", [["", "Seasonal draw"], ...STORY_EVENTS.map(e => [e.id, e.name])], c.openingEvent, v => {
      c.openingEvent = v; update();
    }),
    select("Night length", [90, 150, 210, 300, 420].map(s => [s, s + " seconds"]), c.duration, v => { c.duration = Number(v); }),
    hint,
  );
  update();
  section.append(custom,
    el("p","gj-detail","Push into a gold band to climb. Use Space or ↑ to jump. Hold forward to pull up or move back to let go. Find the attic behind the sofa, the greenhouse in the kitchen and the ivy ladder in the yard."),
    el("p","gj-detail","Press M for the map or tap your room name and choose Map. Select any room to see its tunnels and predators. The arrow on a warning points toward the hunter."),
    el("p","gj-detail","Complete a nightly task for three thread. At dawn, use thread to improve your nest and assign jobs to the colony."));
  journal(engine, "A House of Giants", section);
}

function fieldGuide(engine, c) {
  const night = engine.snapshot.night;
  const guide = el("details", "gj-guide");
  guide.append(el("summary", "", "Predator guide · Night " + night));
  const rooms = [...ROOM_LAYOUTS, { id: "attic", name: "Attic" }, { id: "greenhouse", name: "Greenhouse" }];
  guide.append(el("p", "gj-detail", c.mode === "exploration" ? "Practice escaping here without being caught." :
    "Cats cut around furniture and swipe while running. Dodge across their path at the bright flash, then aim for a mouse tunnel. Watch for a second leap."));
  for (const hunter of new Set(rooms.map(r => hunterProfile(r.id,night)))) {
    if (!hunter) continue;
    const range = rooms.filter(r => hunterProfile(r.id,night) === hunter);
    guide.append(el("strong", "", hunter.name + " · " + range.map(r => r.name).join(", ")),
      el("p", "gj-detail", hunter.tip));
  }
  return guide;
}

const dodge = { spider: "Sidestep", ferret: "Dodge sideways", snake: "Jump", owl: "Turn or take cover" };
const evade = { spider: "Keep moving", ferret: "Drop food", snake: "Creep quietly", owl: "Find cover" };
const bearings = ["↑","↗","→","↘","↓","↙","←","↖"];

// Reuse the journal button for warnings to leave tapping and aiming unobstructed.
function updateBadge(engine, badge, c) {
  const h = engine.__regionalHunters?.active;
  const warning = h?.danger > 0;
  const striking = warning && (h.phase === "windup" || h.phase === "strike");
  let title = c.location, text = task(c);
  if (warning) {
    const p = engine.playerPosition;
    const angle = Math.atan2(h.x - p.x, p.z - h.z) + engine.yaw;
    title = bearings[Math.round(angle * 4 / Math.PI) & 7] + " " + h.type.name;
    if(h.stuck) text="Wiggle free!";
    else if(h.spool>0 || h.shot) text="Dodge silk!";
    else if(h.phase==="circle") text="Stay hidden";
    else if(striking && h.locked) text="Sidestep now!";
    else if(striking) text=dodge[h.species]+"!";
    else text=h.species==="ferret" && !engine.carriedFood ? "Break sight" : evade[h.species];
  }
  badge.classList.toggle("gj-alert", warning);
  badge.classList.toggle("gj-strike", striking);
  if (badge.firstChild.textContent !== title) badge.firstChild.textContent = title;
  if (badge.lastChild.textContent !== text) badge.lastChild.textContent = text;
}

function viewNight(engine, c, storage, mapFirst = false) {
  const section = el("section");
  const phase = engine.snapshot.phase;
  const canBuild = phase === "summary";
  const seasonHint = {
    Spring: "Long nights give you 15 extra seconds.",
    Summer: "Short nights bring dawn 15 seconds sooner.",
    Autumn: "Extra food appears in the pantry.",
    Winter: "Sounds carry 15% farther.",
  }[c.season];
  const mode = MODES[c.mode];
  section.append(el("h3", "", mode[0] + " · " + HOUSES[c.layout]),
    el("p", "gj-detail", mode[1]), el("h3", "", c.season + " · " + c.event.name),
    el("p", "gj-detail", c.event.description));
  if (!["custom", "exploration"].includes(c.mode) || !["Summer", "Spring"].includes(c.season)) section.append(el("p", "gj-detail", seasonHint));
  section.append(el("strong", "gj-task", task(c) + (c.cakeRoom ? " · " + c.cakeRoom : "")));
  if (!canBuild) {
    section.append(el("p", "gj-detail", "Finish for three thread. Earn more for feeding the family, storing surplus and sending weavers home with food. Build and assign roles at dawn."));
  }
  section.append(fieldGuide(engine, c));
  const balance = el("h3");
  const upgrades = el("div", "gj-upgrades");
  const info = el("p", "gj-detail");
  const save = () => {
    c.saved = storage.saveDawn(engine);
    info.textContent = c.mode === "hardcore" ? "Hardcore has no checkpoints." : c.saved ? "Saved for the next night." : "Saving unavailable. Progress will last for this session.";
    updateSummary(engine, c);
  };
  const redraw = () => {
    balance.textContent = "Nest · " + c.thread + " thread";
    upgrades.replaceChildren();
    for (const [key, [label, price, description]] of Object.entries(STRUCTURES)) {
      const built = c.built.includes(key);
      const option = button("", () => {
        if (!canBuild || !purchase(c, key)) return;
        save();
        redraw();
      });
      option.append(el("strong", "", label + " · " + (built ? "Built" : price + " thread")), el("span", "", description));
      option.disabled = built || c.thread < price || !canBuild;
      option.dataset.built = String(built);
      upgrades.append(option);
    }
  };
  redraw();
  section.append(balance, upgrades, info);
  if (canBuild) {
    section.append(el("h3", "", "Colony roles"));
    const roles = Object.entries(ROLES).map(([k, v]) => [k, v[0]]);
    for (const member of engine.colony) {
      if (!member.alive) continue;
      const label = el("p", "gj-detail");
      const current = c.roles[member.id] ?? "forager";
      label.textContent = ROLES[current][1];
      section.append(select(member.name, roles, current, v => {
        label.textContent = ROLES[v][1];
        c.roles[member.id] = v;
        save();
      }), label);
    }
  }
  journal(engine, canBuild ? "Build & assign" : "Night journal", section, mapFirst);
}

function toggleDifficulty(mode) {
  const control = document.querySelector(".hearthmouse-cat-difficulty-control");
  if (control) control.hidden = mode === "builder" || mode === "hardcore";
}

export function updateSummary(engine, c) {
  if (["builder", "exploration"].includes(c.mode)) {
    const line = document.querySelector(".summary-card .season-line span");
    if (line) line.textContent = c.mode === "builder" ? c.built.length + "/6 nest improvements" : "Exploration";
  }
  const action = document.querySelector(".summary-card .gj-build");
  if (action) action.textContent = "Build & assign  ·  " + c.thread + " thread  ›";
  const line = document.querySelector(".summary-card .gj-details");
  if (!line) return;
  const message = [task(c), "+" + c.reward + " thread"];
  if (c.spent) message.push(c.spent + " eaten over winter");
  if (c.saved) message.push("Saved");
  line.textContent = message.join("  ·  ");
}

function mountMenus(engine, c, storage) {
  const phase = engine.snapshot.phase;
  const action = document.querySelector(".game-shell .primary-action");
  if (!action || action.parentElement.querySelector(".gj-controls") || action.dataset.giantPhase === phase) return;
  action.dataset.giantPhase = phase;
  const controls = el("div", "gj-controls");
  if (phase === "summary" && c.mission) {
    controls.append(el("div", "gj-details"), button("", () => viewNight(engine, c, storage), "gj-build"));
    if(engine.openBurrow) controls.append(button("The Burrow  ·  Supplies & nursery",()=>engine.openBurrow(),"gj-setup"));
    action.before(controls);
    updateSummary(engine, c);
    return;
  }
  if (phase === "caught" && c.mode === "hardcore") {
    action.textContent = "START OVER";
    document.querySelector(".caught-screen .end-card p:not(.eyebrow)").textContent = "Your run ended on night " + engine.snapshot.night + ". Hardcore gives you one life.";
  }
  if (phase === "caught") {
    const reason = hunterCatchMessage(engine);
    const hint = document.querySelector(".caught-screen .end-card p:not(.eyebrow)");
    if (reason && hint) hint.textContent = reason;
  }
  if (phase === "won" && c.mode === "builder") {
    document.querySelector(".end-card .eyebrow").textContent = "SIX NEST IMPROVEMENTS";
    document.querySelector(".end-card h2").textContent = "A HOME FOR EVERYONE";
  }
  if (!["intro", "won", "lost"].includes(phase)) return;
  const next = phase === "intro" ? c : (engine.__giantNext ??= newCampaign(c));
  const setup = button(MODES[next.mode][0] + "  ·  " + HOUSES[next.layout] + "   ›", () => configure(engine, next, setup), "gj-setup");
  setup.setAttribute("aria-label", "Choose game mode and house");
  controls.append(setup);
  if (phase === "intro") {
    const save = storage.readDawn();
    if (save) controls.append(button("Resume · " + MODES[save.mode][0] + " · Night " + save.next, () => engine.resumeGiantCampaign(), "gj-continue"));
    const eyebrow = document.querySelector(".title-copy .eyebrow");
    if (eyebrow) eyebrow.textContent = "A HOUSE OF GIANTS · WILD HUNTS";
  }
  action.before(controls);
}

export function closeJournal(engine) {
  engine.__giantJournal?.remove();
  engine.__journalButton?.remove();
  engine.__journalObserver?.disconnect();
  if (engine.__journalKey) document.removeEventListener("keydown", engine.__journalKey, true);
}

export function refreshJournal(engine, c, storage) {
  if (typeof document === "undefined" || engine.disposed) return;
  const host = document.querySelector(".game-shell");
  if (!host) return;
  if (!engine.__giantJournal) {
    const dialog = el("dialog", "giant-journal");
    dialog.setAttribute("aria-label", "Hearthmouse campaign");
    dialog.addEventListener("keydown", e => e.stopPropagation());
    document.body.append(dialog);
    engine.__giantJournal = dialog;
    const open = (mapFirst) => {
      const campaign = engine.__giantCampaign;
      if (campaign?.mission && engine.snapshot.phase === "foraging") viewNight(engine, campaign, storage, mapFirst);
    };
    const badge = button("", () => open(false), "gj-badge");
    badge.title = "Night journal (J) · House map (M)";
    badge.append(el("strong", "", "Nest"), el("span", "", ""));
    engine.__journalButton = badge;
    engine.__journalKey = e => {
      if(engine.burrowDialog?.open || engine.__kingdomControls?.dialog?.open) return;
      if ((e.code !== "KeyJ" && e.code !== "KeyM") || e.repeat || e.altKey || e.metaKey || e.ctrlKey || engine.snapshot.phase !== "foraging") return;
      e.preventDefault();
      e.stopPropagation();
      const map = e.code === "KeyM";
      if (!dialog.open) open(map);
      else if (map === dialog.classList.contains("gj-map-open")) dialog.close();
      else dialog.querySelector(".gj-switch")?.click();
    };
    document.addEventListener("keydown", engine.__journalKey, true);
    host.append(badge);
    // Losing pointer lock can pause the renderer at dawn. Mount the controls
    // on phase changes even when there are no further simulation frames.
    engine.__journalObserver = new MutationObserver(() => refreshJournal(engine, engine.__giantCampaign, storage));
    engine.__journalObserver.observe(host, { attributes: true, attributeFilter: ["data-phase"] });
  }
  const badge = engine.__journalButton;
  const phase = engine.snapshot.phase;
  badge.hidden = phase !== "foraging" || !c.mission;
  if (host.dataset.giantMode !== c.mode) host.dataset.giantMode = c.mode;
  if (phase === "foraging") {
    updateBadge(engine, badge, c);
  } else if (phase !== "dying") {
    mountMenus(engine, c, storage);
    toggleDifficulty((engine.__giantNext ?? c).mode);
  }
}
