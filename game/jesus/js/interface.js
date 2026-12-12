import { POWER_LABELS } from "./config.js";
import { DIFFICULTIES, JOURNEY_NODES, JOURNEY_BY_ID, reachableNodes, recordKey } from "./world/journey.js";
import { ENDLESS_UPGRADES, formatMeters, endlessMeters } from "./world/endless-run.js";
import { renderEnemyGuide } from './render/enemy-guide.js';
import { drawPortrait } from "./render/vistas.js";
import { drawEmblem } from "./render/miracle-art.js";
import { formatTime } from "./render/hud.js";

const byId = id => document.getElementById(id);
const label = (tag, text) => {
  const element = document.createElement(tag);
  element.textContent = text;
  return element;
};

function journeyProgress(game) {
  const save = game.journeySave;
  const oneLife = game.settings.difficulty === "oneLife";
  const checkpoint = oneLife ? save.oneLife?.checkpoint : save.checkpoint;
  const next = oneLife ? save.oneLife?.next : save.completed.length ? save.currentNode : null;
  return {checkpoint, node:JOURNEY_BY_ID[checkpoint?.nodeId || next]};
}

export function refreshMenu(game) {
  const best = game.storage.endlessBest(game.journeySave);
  byId("endlessStatus").textContent = best > 0 ? "Best distance · " + formatMeters(best) : "Run as far as you can";
  const {node, checkpoint} = journeyProgress(game);
  byId("continueJourneyBtn").hidden = !node;
  for (const style of ["mode-button","primary"]) byId("newJourneyBtn").classList.toggle(style, !node);
  if (node) {
    const mode = checkpoint?.difficulty || (checkpoint?.challenge ? "trials" : game.settings.difficulty);
    byId("continueStatus").textContent = node.name + " · " + DIFFICULTIES[mode].name;
  }
}

export function setupInterface(game, onSettingsChange) {
  const settings = game.settings;
  const dialog = byId("settingsDialog");
  const selectors = [byId("difficultySelect"), byId("settingsDifficulty")];
  const reflectDifficulty = () => {
    const difficulty = DIFFICULTIES[settings.difficulty];
    for (const selector of selectors) selector.value = settings.difficulty;
    byId("difficultyDetail").textContent = difficulty.hearts + " hearts · " + difficulty.detail;
    refreshMenu(game);
  };
  const update = (key, value) => {
    settings[key] = value;
    onSettingsChange(settings);
  };
  for (const selector of selectors) {
    for (const [id, info] of Object.entries(DIFFICULTIES)) selector.add(new Option(info.name, id));
    selector.addEventListener("change", () => {
      update("difficulty", selector.value);
      reflectDifficulty();
      if (game.screen === "worlds") showMap(game);
    });
  }
  reflectDifficulty();

  const graphics = byId("graphicsSelect"), motion = byId("reducedMotion");
  graphics.value = settings.graphics;
  graphics.addEventListener("change", () => update("graphics", graphics.value));
  const reflectMotion = () => byId("shell").classList.toggle("reduce-motion", settings.reducedMotion);
  motion.checked = settings.reducedMotion;
  motion.addEventListener("change", () => {
    update("reducedMotion", motion.checked);
    reflectMotion();
  });
  reflectMotion();

  for (const key of ["music", "effects"]) {
    const volume = byId(key + "Volume"), output = byId(key + "Value");
    volume.value = Math.round(settings[key] * 100);
    output.value = volume.value + "%";
    volume.addEventListener("input", () => {
      output.value = volume.value + "%";
      update(key, Number(volume.value) / 100);
    });
  }
  // Escape closes the dialog without resuming a paused run beneath it.
  dialog.addEventListener("keydown", event => event.stopPropagation());
  for (const id of ["settingsBtn", "worldSettings", "pauseSettings"]) {
    byId(id).addEventListener("click", () => {
      byId("settingsDifficulty").disabled = game.screen === "paused";
      dialog.showModal();
    });
  }
  const journal = byId("journalDialog"), newJourney = byId("newJourneyDialog");
  byId("journalBtn").addEventListener("click", () => journal.showModal());
  // Records already has a game-level listener, so just close its parent.
  byId("recordsBtn").addEventListener("click", () => journal.close());
  byId("blessingsBtn").addEventListener("click", () => { journal.close(); game.showBlessings(); });
  byId("enemyGuideBtn").addEventListener("click", () => {
    journal.close();
    game.openJournal("Enemy guide", renderEnemyGuide);
  });
  byId("discoveriesBtn").addEventListener("click", () => { journal.close(); game.showDiscoveries(); });
  byId("trialsBtn").addEventListener("click", () => {
    update("difficulty", "trials");
    reflectDifficulty();
    game.showWorlds();
  });
  byId("continueJourneyBtn").addEventListener("click", () => {
    const {checkpoint, node} = journeyProgress(game);
    if (checkpoint) game.resumeSaved();
    else if (node) game.startLevel(node.id);
  });
  const begin = () => game.startLevel(JOURNEY_NODES[0].id);
  byId("newJourneyBtn").addEventListener("click", () => {
    const {checkpoint} = journeyProgress(game);
    if (checkpoint || (settings.difficulty === "oneLife" && game.journeySave.oneLife)) newJourney.showModal();
    else begin();
  });
  byId("beginBtn").addEventListener("click", () => { newJourney.close(); begin(); });
  byId("choiceExit").addEventListener("click", () => game.showMainMenu());
}

function makeMapButton(node, locked, complete) {
  const button = document.createElement("button");
  button.className = "world-option";
  button.dataset.world = node.id;
  button.classList.toggle("locked", locked);
  button.classList.toggle("complete", complete);
  button.setAttribute("aria-label", [node.index + 1, node.name, locked ? "Locked" : complete ? "Complete" : "Available"].join(", "));
  const seal = document.createElement("span");
  const portrait = document.createElement("canvas");
  portrait.width = 180;
  portrait.height = 180;
  drawPortrait(portrait.getContext("2d"), node.id, portrait.width, portrait.height);
  seal.append(portrait, label("b", node.index + 1));
  if (locked) seal.append(document.createElement("em"));
  if (locked || complete) seal.append(label("i", locked ? "" : "✓"));
  button.append(seal, label("small", node.name));
  return button;
}

function discoveryLine(found, total, percentage = false) {
  if (!Number.isFinite(total) || total <= 0) return "Uncharted";
  const count = Math.max(0, Math.min(total, Number(found) || 0));
  const progress = percentage ? Math.floor(count / total * 100) + "%" : count + " / " + total;
  return progress + (count === total ? " · Complete" : " · " + (total - count) + " left");
}

export function showMap(game) {
  const save = game.journeySave;
  const mode = game.settings.difficulty;
  const oneLife = mode === "oneLife";
  const next = oneLife ? save.oneLife?.next || JOURNEY_NODES[0].id : save.currentNode;
  const reachable = new Set(oneLife ? [JOURNEY_NODES[0].id, next] : reachableNodes(save));
  const completed = new Set(oneLife ? JOURNEY_NODES.slice(0, JOURNEY_BY_ID[next].index).map(node => node.id) : save.completed);
  const checkpoint = oneLife ? save.oneLife?.checkpoint : save.checkpoint;
  const list = byId("worldList"), launch = byId("travelBtn");
  const modeInfo = DIFFICULTIES[mode];
  byId("worldSettings").textContent = modeInfo.name + " ▾";
  byId("mapDifficulty").textContent = modeInfo.hearts + " hearts · " + modeInfo.detail;
  byId("journeyProgress").textContent = completed.size + " / " + JOURNEY_NODES.length + " complete";
  const resume = byId("continueBtn");
  resume.hidden = !checkpoint;
  if (checkpoint) {
    const savedMode = checkpoint.difficulty || (checkpoint.challenge ? "trials" : "journey");
    resume.textContent = "Continue " + JOURNEY_BY_ID[checkpoint.nodeId].name + (savedMode !== mode ? " · " + DIFFICULTIES[savedMode].name : "");
  }

  function select(node) {
    const locked = !reachable.has(node.id), done = completed.has(node.id);
    for (const button of list.children) button.setAttribute("aria-pressed", String(button.dataset.world === node.id));
    const portrait = byId("chapterPortrait");
    drawPortrait(portrait.getContext("2d"), node.id, portrait.width, portrait.height);
    byId("chapterNumber").textContent = String(node.index + 1).padStart(2, "0") + " · " + node.landmark;
    byId("chapterName").textContent = node.name;
    byId("chapterLesson").textContent = node.lesson;
    byId("chapterGuardian").textContent = node.guardian;
    byId("chapterReward").textContent = POWER_LABELS[node.reward];
    const discovery = save.discoveries?.[node.id];
    byId("chapterSecrets").textContent = discoveryLine(discovery?.secrets, discovery?.totalSecrets, true);
    byId("chapterCollectibles").textContent = discoveryLine(discovery?.collectibles, discovery?.totalCollectibles);
    const record = save.records[recordKey(node.id, mode)];
    byId("chapterRecordLabel").textContent = record ? "Best time" : "Time goal";
    byId("chapterRecord").textContent = record
      ? [formatTime(record.bestTime), record.noHit && "No hit", record.allSecrets && "All secrets"].filter(Boolean).join(" · ")
      : formatTime(node.targetTime);
    launch.disabled = locked;
    launch.textContent = locked ? oneLife ? "Reach in order" : "Clear region " + node.index + " first"
      : oneLife && node.index === 0 && save.oneLife ? "Restart One Life"
      : checkpoint?.nodeId === node.id ? "Start region over"
      : done ? "Replay region" : "Enter region";
    launch.onclick = () => game.startLevel(node.id);
  }

  list.replaceChildren();
  for (const node of JOURNEY_NODES) {
    // Even locked stops reveal their landscape and reward when selected.
    const button = makeMapButton(node, !reachable.has(node.id), completed.has(node.id));
    button.addEventListener("click", () => select(node));
    list.append(button);
  }
  select(JOURNEY_BY_ID[next] || JOURNEY_NODES[0]);
}

export function showChoices(game, ids, onPick) {
  const list = byId("choiceList");
  byId("choiceKicker").textContent = "Endless · " + formatMeters(endlessMeters(game.endlessRun));
  list.replaceChildren();
  for (const id of ids) {
    const entry = ENDLESS_UPGRADES[id];
    const card = document.createElement("button");
    const icon = document.createElement("canvas");
    icon.width = icon.height = 144;
    drawEmblem(icon.getContext("2d"), entry.art, 72, 72, 46, 0);
    card.dataset.upgrade = id;
    card.append(icon, label("b", entry.name), label("span", entry.detail));
    card.addEventListener("click", () => {
      for (const other of list.children) other.disabled = true;
      onPick(id);
    });
    list.append(card);
  }
  game.setScreen("choices");
  list.firstElementChild?.focus({preventScroll:true});
}
