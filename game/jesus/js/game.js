import { VIEW, PHYSICS, POWER_LABELS } from "./config.js";
import { InputController } from "./input.js";
import { TouchLayoutEditor } from "./touch-layout.js";
import { Camera } from "./camera.js";
import { createPlayer, updateMovers, updatePlayer, updateWorldEnvironment } from "./physics.js";
import {
  createLevel,
  updateWorldStreaming,
  persistWorldState,
  restoreWorldState,
  CHUNK_WIDTH,
  LAYOUT_VERSION,
} from "./world/generator.js";
import {
  createEndlessRun,
  beginEndlessSegment,
  advanceEndlessRun,
  recordEndlessDefeats,
  endlessMeters,
  formatMeters,
  draftUpgrades,
  endlessChapter,
  ENDLESS_UPGRADES,
} from "./world/endless-run.js";
import { updateGateProgress } from "./world/gate-progress.js";
import { REGIONS, endlessChunkCount } from "./world/regions.js";
import {
  JOURNEY_NODES,
  JOURNEY_BY_ID,
  completeJourneyNode,
  DIFFICULTIES,
  recordKey,
  difficultyId,
} from "./world/journey.js";
import { BossController } from "./bosses/boss-controller.js";
import { updateEnemies, emitCombatEffect } from "./enemies/enemies.js";
import { collectPickups, grantBlessing, updateBlessings, useAbility } from "./powers/blessings.js";
import { cleanBoosts, PICKUP_MESSAGES } from "./powers/boosts.js";
import { trackDiscoveries, trackGifts } from "./save/journal.js";
import { renderDiscoveries, renderBlessings } from "./render/journal.js";
import { GameStorage } from "./save/storage.js";
import { preparePaintings } from "./assets/painted.js";
import { AssetManager } from "./assets/asset-manager.js";
import { Renderer } from "./render/renderer.js";
import { JourneyAudio } from "./audio.js";
import { setupInterface, showMap, showChoices, refreshMenu } from "./interface.js";
import {
  cleanMiracles,
  grantMiracle,
  threatTimeScale,
  rescueFall,
  MIRACLES,
  activeCombos,
} from "./powers/miracles.js";
import { seededRandom, choose } from "./common.js";
import { HUD, formatTime } from "./render/hud.js";

const rareGifts = Object.keys(MIRACLES).filter((key) => MIRACLES[key].rare);
const commonGifts = Object.keys(MIRACLES).filter((key) => !MIRACLES[key].rare);
const byId = (id) => document.getElementById(id);
const SCREEN_IDS = {
  menu: "mainMenu",
  choices: "choiceScreen",
  worlds: "worldScreen",
  loading: "loadingScreen",
  paused: "pauseScreen",
  dead: "deathScreen",
  complete: "completeScreen",
  info: "infoScreen",
  touchLayout: "touchLayoutScreen",
};
const UI_ART = [
  "ui-heart-full",
  "ui-heart-empty",
  "ui-touch-jump",
  "ui-touch-dash",
  "ui-touch-blessing",
  "ui-hud-faith",
];
const clone = (value) => JSON.parse(JSON.stringify(value));
const newStats = () => ({ time: 0, collectibles: 0, secrets: 0, damage: 0, deaths: 0, totalSecrets: 0 });
const randomSeed = () => {
  const n = new Uint32Array(1);
  if (globalThis.crypto?.getRandomValues) crypto.getRandomValues(n);
  else n[0] = Date.now();
  return n[0] || 1;
};
function menuWorld() {
  return {
    id: "menu",
    name: "Galilee Countryside",
    region: "countryside",
    biome: "countryside",
    width: 5000,
    height: 1000,
    platforms: [],
    movers: [],
    hazards: [],
    enemies: [],
    pickups: [],
    props: [],
    scenery: [],
    checkpoints: [],
    effects: [],
    bossHazards: [],
    enemyProjectiles: [],
    weather: { disabled: true },
  };
}

export class JesusRunGame {
  constructor() {
    this.canvas = byId("gameCanvas");
    this.input = new InputController();
    this.storage = new GameStorage();
    this.assets = new AssetManager();
    this.camera = new Camera();
    this.renderer = new Renderer(this.canvas, this.assets);
    this.hud = new HUD(this.assets);
    this.player = createPlayer();
    this.world = menuWorld();
    this.bossController = new BossController((boss) => this.handleBossDefeated(boss));
    this.journeySave = this.storage.loadJourney();
    this.mode = null;
    this.screen = "menu";
    this.running = false;
    this.paused = false;
    this.initialized = false;
    this.debug = false;
    this.time = 0;
    this.fps = 60;
    this.accumulator = 0;
    this.loadGeneration = 0;
    this.lastFrame = performance.now();
    this.runStats = newStats();
    this.score = 0;
    this.depth = 0;
    this.retryTask = null;
    this.checkpoint = null;
    this.prefetchedBoss = false;
    this.journeyNode = null;
    this.challenge = false;
    this.settings = this.storage.loadSettings();
    this.difficulty = this.settings.difficulty;
    this.audio = new JourneyAudio();
    const enableSound = () => this.audio.unlock();
    window.addEventListener("pointerdown", enableSound, { passive: true });
    window.addEventListener("keydown", enableSound);
    this.bindUI();
    setupInterface(this, () => this.storage.saveSettings(this.settings));
    this.touchLayout = new TouchLayoutEditor(this);
    this.resize();
    window.addEventListener("resize", () => this.resize());
    window.addEventListener("blur", () => {
      if (this.screen === "playing") this.pause();
    });
    document.addEventListener("visibilitychange", () => {
      if (document.hidden && this.screen === "playing") this.pause();
    });
    window.addEventListener("pagehide", () => this.saveCurrentProgress());
    requestAnimationFrame((t) => this.frame(t));
    this.boot();
  }
  resize() {
    const r = this.canvas.getBoundingClientRect(),
      aspect = Math.max(0.3, r.width / Math.max(1, r.height));
    VIEW.width = Math.round(Math.max(360, Math.min(1440, 540 * aspect)));
    VIEW.height = Math.round(VIEW.width / aspect);
    this.canvas.width = VIEW.width;
    this.canvas.height = VIEW.height;
    this.renderer.clearCache();
    this.touchLayout?.apply();
    if (this.initialized) this.camera.reset(this.player, this.world);
  }
  bindUI() {
    const bind = (id, fn) => byId(id).addEventListener("click", fn);
    bind("journeyBtn", () => this.showWorlds());
    bind("endlessBtn", () => this.startEndless());
    bind("controlsBtn", () => this.showControls("menu"));
    bind("recordsBtn", () => this.showRecords());
    bind("worldBack", () => this.showMainMenu());
    bind("continueBtn", () => this.resumeSaved());
    bind("pauseBtn", () => this.pause());
    bind("resumeBtn", () => this.resume());
    bind("restartBtn", () => this.restartLevel());
    bind("pauseMenu", () => this.showMainMenu());
    bind("pauseControls", () => this.showControls("paused"));
    bind("retryBtn", () => this.retryCheckpoint());
    bind("deathMenu", () => this.showMainMenu());
    bind("completeWorlds", () => (this.mode === "endless" ? this.showMainMenu() : this.showWorlds()));
    bind("nextBtn", () => {
      if (this.mode === "endless") return this.startEndless();
      const next = this.journeyNode?.next[0];
      if (next) this.startLevel(next, { difficulty: this.difficulty });
      else this.showWorlds();
    });
    bind("infoBack", () => {
      this.input.cancelRebind();
      this.setScreen(this.infoReturn || "menu");
    });
    bind("loadRetry", () => this.retryTask?.());
    bind("loadBack", () => {
      this.loadGeneration++;
      this.assets.cancelLoads();
      this.initialized = false;
      this.showMainMenu();
    });
    this.input.bindMobile(byId("joystick"), byId("stick"), byId("jumpBtn"), byId("dashBtn"), byId("abilityBtn"));
  }
  setScreen(screen) {
    const crossing =
      screen === "loading" && this.screen === "playing" && this.mode === "endless" && this.world.nextChapter;
    byId("loadingScreen").classList.toggle("crossing", Boolean(crossing));
    this.screen = screen;
    this.running = screen === "playing";
    this.paused = screen === "paused";
    this.input.enabled = this.running;
    if (!this.running && !crossing) this.input.reset();
    this.accumulator = 0;
    byId("shell").classList.toggle("endless-mode", this.mode === "endless");
    for (const [name, id] of Object.entries(SCREEN_IDS)) byId(id).classList.toggle("visible", name === screen);
    byId("gameHud").classList.toggle("hidden", !["playing", "paused", "dead"].includes(screen));
    byId("mobileControls").classList.toggle("hidden", screen !== "playing");
    byId("bossHud").classList.toggle("hidden", screen !== "playing" || !this.bossController.boss);
    byId("shell").classList.toggle("playing", screen === "playing");
    byId("rotateHint").hidden = screen !== "playing" || this.runStats.time > 8;
    if (this.running) {
      this.lastFrame = performance.now();
      this.canvas.focus({ preventScroll: true });
    }
  }
  async boot() {
    const generation = ++this.loadGeneration;
    this.retryTask = () => this.boot();
    this.setScreen("loading");
    this.loadingTitle("Preparing the journey");
    const ids = [
      "countryside-background-sky",
      "countryside-background-far",
      "countryside-background-near",
      "player.jesus.idle",
      ...UI_ART,
    ];
    try {
      await this.assets.initialize();
      const paintings = preparePaintings();
      let loaded = 0;
      await Promise.all(
        ids.map(async (id) => {
          await this.assets.ensure(id, { pin: id.startsWith("ui-") });
          if (generation === this.loadGeneration)
            this.loadingProgress({
              loaded: ++loaded,
              total: ids.length,
              ratio: loaded / ids.length,
              label: "Preparing artwork",
            });
        }),
      );
      await paintings;
      if (generation !== this.loadGeneration) return;
      this.initialized = true;
      this.configureUIArt();
      this.showMainMenu();
    } catch (error) {
      if (generation === this.loadGeneration) this.loadingFailure(error);
    }
  }
  configureUIArt() {
    for (const [id, art] of [
      ["jumpBtn", "ui-touch-jump"],
      ["dashBtn", "ui-touch-dash"],
      ["abilityBtn", "ui-touch-blessing"],
    ]) {
      const e = byId(id);
      e.style.backgroundImage = `url("${this.assets.getURL(art)}")`;
      e.style.backgroundSize = "100% 100%";
      e.style.backgroundColor = "transparent";
      e.style.borderColor = "transparent";
      if (id === "abilityBtn") e.querySelector("span").style.visibility = "hidden";
      else e.textContent = "";
    }
  }
  loadingTitle(title) {
    this.lastLoadError = null;
    byId("loadTitle").textContent = title;
    byId("loadError").hidden = true;
    byId("loadProgress").value = 0;
    byId("loadLabel").textContent = "Loading this world's artwork…";
    byId("loadStatus").textContent = "";
  }
  loadingProgress(p) {
    byId("loadProgress").value = p.ratio;
    byId("loadStatus").textContent = `${p.loaded} / ${p.total}`;
  }
  loadingFailure(error) {
    byId("loadingScreen").classList.remove("crossing");
    this.lastLoadError = { message: error.message, assets: error.failedIDs || [] };
    byId("loadError").hidden = false;
    byId("loadLabel").textContent = "The world is waiting for its artwork.";
    byId("loadStatus").textContent = "Your checkpoint is safe.";
    this.setScreen("loading");
  }
  showMainMenu() {
    this.saveCurrentProgress();
    this.mode = null;
    this.setScreen("menu");
    this.input.cancelRebind();
    if (this.settings) refreshMenu(this);
  }
  showWorlds() {
    this.saveCurrentProgress();
    this.mode = "journey";
    this.setScreen("worlds");
    showMap(this);
  }
  createRunPlayer(saved = null) {
    const p = createPlayer();
    p.upgrades = this.mode === "endless" ? this.endlessRun.upgrades : {};
    p.limitedHealing = ["trials", "master"].includes(this.difficulty);
    p.maxHearts = DIFFICULTIES[this.difficulty].hearts + (p.upgrades.health ? 1 : 0);
    p.hearts = p.maxHearts;
    for (const power of this.journeySave.permanentPowers) grantBlessing(p, power);
    updateBlessings(p, { effects: [] }, 0);
    if (saved) {
      p.boosts = cleanBoosts(saved.boosts);
      p.miracles = cleanMiracles(saved.miracles);
      p.powers = { ...p.powers, ...saved.powers };
      p.shieldUnlocked = Boolean(saved.shieldUnlocked || p.shieldUnlocked);
      p.holyLightCapacity = Math.max(3, Math.min(5, Number(saved.holyLightCapacity) || 3));
      p.powers.holyLight = Math.min(p.holyLightCapacity, Math.max(0, Number(p.powers.holyLight) || 0));
      p.hearts = Math.min(p.maxHearts, Math.max(1, Number(saved.hearts) || p.maxHearts));
    }
    return p;
  }
  playerSnapshot() {
    const p = this.player;
    return {
      powers: { ...p.powers },
      boosts: cleanBoosts(p.boosts),
      miracles: cleanMiracles(p.miracles),
      hearts: p.hearts,
      shieldUnlocked: p.shieldUnlocked,
      holyLightCapacity: p.holyLightCapacity,
    };
  }
  get tier() {
    const extra = this.mode === "endless" ? Math.floor(this.depth / JOURNEY_NODES.length) : 0;
    return Math.max(1, Math.min(6, this.journeyNode.difficulty + DIFFICULTIES[this.difficulty].tier + extra));
  }
  async loadArtwork(world, generation) {
    const p = this.player;
    world.playerPowers = { ...p.powers, ...p.boosts, ...p.miracles };
    // Archived routes use their original physics, with the current paintings.
    world.artChapter = world.chapter ?? this.journeyNode?.id ?? world.biome;
    await preparePaintings(world);
    if (generation !== this.loadGeneration) return false;
    await this.assets.loadLevel(world, (progress) => {
      if (generation === this.loadGeneration) this.loadingProgress(progress);
    });
    if (generation !== this.loadGeneration) return false;
    await this.assets.ensure(UI_ART, { pin: true });
    for (const [power, value] of Object.entries(p.powers)) {
      if (value || power === "holyLight" || (power === "shield" && p.shieldUnlocked))
        await this.assets.ensurePlayerPower(power);
    }
    if (generation !== this.loadGeneration) return false;
    this.initialized = true;
    this.configureUIArt();
    this.setScreen("playing");
    return true;
  }
  // Prefetch only while the player is already approaching a region boundary.
  // Do not hold two large decoded texture sets on constrained devices.
  prepareNextRegion() {
    const w = this.world;
    if (!w.nextChapter || w.prepared || !this.assets.planLevel) return;
    w.prepared = true;
    if (
      globalThis.navigator?.connection?.saveData ||
      this.settings?.graphics === "low" ||
      globalThis.navigator?.deviceMemory <= 4
    )
      return;
    const node = JOURNEY_BY_ID[w.nextChapter];
    const ids = this.assets.planLevel({
      chapter: node.id,
      biome: node.region,
      enemyPool: REGIONS[node.region].enemyPool,
      hazardTypes: REGIONS[node.region].hazardTypes,
    });
    // The next chapter has its own painted roster. Its classic sprite
    // strips are only necessary if a painting fails to load on entry.
    const required = ids.filter((id) => !id.startsWith("enemy-") && !this.assets.has(id) && !this.assets.metadata(id).optional);
    this.assets.prefetch(required).catch(() => {}); // Normal load handles failures at entry.
  }
  async startLevel(
    nodeId,
    {
      checkpoint = null,
      challenge = false,
      difficulty = null,
      seed = null,
      keepStats = false,
      carryPlayer = null,
    } = {},
  ) {
    const node = JOURNEY_BY_ID[nodeId];
    if (!node) return;
    const selected = difficultyId(
      checkpoint?.difficulty ??
        difficulty ??
        (challenge || checkpoint?.challenge ? "trials" : this.settings?.difficulty),
    );
    this.mode = this.mode === "endless" ? "endless" : "journey";
    if (
      this.mode === "journey" &&
      selected === "oneLife" &&
      node.index !== 0 &&
      this.journeySave.oneLife?.next !== nodeId
    )
      return;
    const generation = ++this.loadGeneration;
    this.journeyNode = node;
    this.difficulty = selected;
    this.challenge = selected === "trials";
    this.setScreen("loading");
    this.loadingTitle(node.name);
    const chosenSeed = checkpoint?.seed ?? seed ?? randomSeed();
    this.retryTask = () =>
      this.startLevel(nodeId, { checkpoint, difficulty: selected, seed: chosenSeed, keepStats, carryPlayer });
    if (!keepStats) this.runStats = checkpoint?.stats ? clone(checkpoint.stats) : newStats();
    this.checkpoint = checkpoint ? clone(checkpoint) : null;
    this.prefetchedBoss = false;
    this.lastSection = null;
    this.lastPowerChunk = null;
    this.bossController.boss = null;
    this.bossController.arena = null;
    this.player = this.createRunPlayer(checkpoint?.player || carryPlayer);
    if (this.mode === "endless" && !checkpoint) {
      if (carryPlayer?.instant) for (const id of carryPlayer.instant) grantMiracle(this.player, id);
      if (this.player.upgrades.shelter) grantMiracle(this.player, "angels");
      if (this.player.upgrades.abundance) grantMiracle(this.player, choose(rareGifts, seededRandom(chosenSeed)));
    }
    await new Promise((resolve) => requestAnimationFrame(resolve));
    if (generation !== this.loadGeneration) return;
    try {
      if (checkpoint?.boss) {
        await this.loadBossWorld(nodeId, checkpoint.bossId || node.bossId, generation);
        return;
      }
      const layoutVersion = checkpoint ? checkpoint.worldState?.layoutVersion || 1 : LAYOUT_VERSION;
      const level = createLevel({
        biome: node.region,
        chapter: layoutVersion >= 5 ? nodeId : null,
        seed: chosenSeed,
        peaceful: selected === "peaceful",
        difficulty: this.tier,
        mode: this.mode,
        abilities: this.player.powers,
        chunkCount: this.mode === "endless" ? endlessChunkCount(this.depth) : null,
        layoutVersion,
      });
      if (!level.routeValid) throw new Error("This route could not be validated.");
      this.world = level;
      level.endingBoss = this.mode === "journey" || (this.depth + 1) % 3 === 0 ? level.bossId : null;
      level.exitOpen = !level.endingBoss;
      if (this.mode === "endless" && level.exitOpen) level.nextChapter = endlessChapter(this.depth + 1);
      if (checkpoint?.worldState) restoreWorldState(level, checkpoint.worldState, checkpoint.x);
      const p = this.player;
      p.x = p.previousX = checkpoint?.x ?? level.spawn.x;
      p.y = p.previousY = checkpoint?.y ?? level.spawn.y;
      p.lastSafe = { x: p.x, y: p.y };
      p.invulnerable = 1.5;
      if (this.mode === "endless") beginEndlessSegment(this.endlessRun, p.x);
      this.runStats.totalSecrets = level.totalSecrets || 0;
      this.camera.focusArena(null);
      this.camera.reset(p, level);
      if (!(await this.loadArtwork(level, generation))) return;
      if (this.mode === "journey" && selected !== "oneLife") this.journeySave.currentNode = nodeId;
      trackDiscoveries(this.journeySave, level, this.runStats);
      if (!this.checkpoint) this.activateCheckpoint(level.checkpoints[0], false, null, !carryPlayer);
      this.hud.showBanner(node.name, checkpoint ? "Checkpoint restored" : node.lesson, 2.8);
    } catch (error) {
      if (generation === this.loadGeneration) this.loadingFailure(error);
    }
  }
  startJourneyNode(nodeId, retry = false) {
    return this.startLevel(nodeId, { checkpoint: retry ? this.checkpoint : null });
  }
  resumeSaved() {
    const c =
      this.settings.difficulty === "oneLife" ? this.journeySave.oneLife?.checkpoint : this.journeySave.checkpoint;
    if (!c) return;
    this.mode = "journey";
    return this.startLevel(c.nodeId, { checkpoint: c });
  }
  startEndless() {
    this.mode = "endless";
    this.depth = 0;
    this.endlessSeed = randomSeed();
    this.endlessRun = createEndlessRun(this.storage.endlessBest(this.journeySave));
    this.score = 0;
    this.runStats = newStats();
    this.checkpoint = null;
    return this.startLevel("countryside", { seed: this.endlessSeed });
  }
  async enterBoss() {
    if (this.screen !== "playing" || !this.world.endingBoss) return;
    const bossId = this.world.endingBoss;
    const shrine = this.world.checkpoints.at(-1);
    this.activateCheckpoint(shrine, true, bossId, !shrine?.activated);
    const generation = ++this.loadGeneration;
    this.setScreen("loading");
    this.loadingTitle("The guardian trial");
    this.retryTask = () => this.startLevel(this.journeyNode.id, { checkpoint: this.checkpoint, keepStats: true });
    try {
      await this.loadBossWorld(this.journeyNode.id, bossId, generation);
    } catch (error) {
      if (generation === this.loadGeneration) this.loadingFailure(error);
    }
  }
  async loadBossWorld(nodeId, bossId, generation) {
    const node = JOURNEY_BY_ID[nodeId];
    const hasClassicSnapshot = this.checkpoint?.worldState && (this.checkpoint.worldState.layoutVersion || 1) < 5;
    const chapter = hasClassicSnapshot ? null : nodeId;
    const world = {
      ...menuWorld(),
      chapter,
      biome: node.region,
      region: node.region,
      checkpoints: [],
      enemyPool: [],
      bossId,
      loadBossNow: true,
      bossArena: true,
      endingBoss: bossId,
    };
    this.bossController.start(bossId, this.tier, world, this.player);
    if (chapter) {
      world.biome = world.region = node.region;
      world.layoutVersion = LAYOUT_VERSION;
    }
    world.bounds = {
      left: 0,
      right: world.width,
      top: chapter ? (this.bossController.arena?.top ?? -300) : -300,
      bottom: 1000,
    };
    world.deathY = 1000;
    world.regionName = node.name;
    world.hazardTypes = (world.hazards || []).map((h) => h.type);
    world.weather = REGIONS[world.biome]?.weather || { disabled: true };
    this.world = world;
    this.player.previousX = this.player.x;
    this.player.previousY = this.player.y;
    this.camera.focusArena(this.bossController.arena);
    this.camera.reset(this.player, world);
    if (this.mode === "endless") beginEndlessSegment(this.endlessRun, this.player.x);
    if (await this.loadArtwork(world, generation)) {
      this.hud.showBanner(
        this.bossController.boss.definition.name,
        chapter ? node.bossLesson : "Read the warning. Strike during the opening.",
        3,
      );
    }
  }
  storeCheckpoint() {
    if (this.mode !== "journey") return;
    if (this.difficulty === "oneLife") {
      this.journeySave.oneLife = { next: this.journeyNode.id, checkpoint: clone(this.checkpoint) };
    } else this.journeySave.checkpoint = clone(this.checkpoint);
    this.storage.saveJourney(this.journeySave);
  }
  activateCheckpoint(c, boss = false, bossId = null, heal = true) {
    if (!c) return;
    c.activated = true;
    const p = this.player;
    if (heal) p.hearts = p.limitedHealing ? Math.min(p.hearts + 1, p.maxHearts) : p.maxHearts;
    if (this.difficulty === "peaceful") grantMiracle(p, "mantle");
    if (this.mode === "endless" && p.upgrades.provision && !boss)
      grantMiracle(p, choose(commonGifts, seededRandom(this.world.seed + c.chunkIndex)));
    this.checkpoint = {
      nodeId: this.journeyNode.id,
      seed: this.world.seed ?? this.checkpoint?.seed ?? 1,
      x: boss ? 160 : c.x,
      y: boss ? 406 : c.y,
      boss,
      bossId,
      challenge: this.challenge,
      difficulty: this.difficulty,
      player: this.playerSnapshot(),
      stats: clone(this.runStats),
      worldState: boss
        ? (this.checkpoint?.worldState ?? persistWorldState(this.world))
        : persistWorldState(this.world),
    };
    this.storeCheckpoint();
    if (this.runStats.time > 2 && !boss && c.chunkIndex !== 0) {
      this.audio?.cue("checkpoint");
      emitCombatEffect(this.world, "fx-checkpoint-activation", c.x + (c.w || 48) / 2, c.floorY ?? c.y + p.h, {
        duration: 0.8,
        scale: 0.35,
      });
      this.hud.showBanner(
        this.mode === "endless" ? "Wayside shrine" : "Checkpoint lit",
        this.mode === "endless" ? "Travel onward" : "A safe place to return",
        1.5,
      );
    }
  }
  saveCurrentProgress() {
    if (
      this.mode !== "journey" ||
      !this.checkpoint ||
      !["playing", "paused", "dead", "info", "touchLayout"].includes(this.screen)
    )
      return;
    const { time, damage, deaths } = this.runStats;
    Object.assign(this.checkpoint.stats, { time, damage, deaths });
    this.storeCheckpoint();
  }
  commitGateProgress(events) {
    if (this.mode !== "journey" || !this.checkpoint || this.world.bossArena) return;
    const state = this.checkpoint.worldState;
    if (
      !state ||
      state.seed !== this.world.seed ||
      state.biome !== this.world.biome ||
      state.chapter !== this.world.chapter
    )
      return;
    const ids = new Set(events.filter((event) => event.type === "mechanism").map((event) => event.mechanismId));
    if (!ids.size) return;
    const activated = new Set(state.activated || []),
      collected = new Set(state.collected || []),
      dead = new Set(state.dead || []);
    for (const mechanism of this.world.switches || [])
      if (ids.has(mechanism.id) && mechanism.activated) {
        activated.add(mechanism.id);
        if (
          mechanism.guardianId &&
          (this.world._state?.dead?.has(mechanism.guardianId) ||
            (this.world.enemies || []).some((enemy) => enemy.id === mechanism.guardianId && enemy.dead))
        )
          dead.add(mechanism.guardianId);
      }
    for (const pickup of this.world.pickups || [])
      if (ids.has(pickup.unlockId) && pickup.collected && !collected.has(pickup.id)) {
        collected.add(pickup.id);
        this.checkpoint.stats.collectibles++;
        if (pickup.secret) this.checkpoint.stats.secrets++;
      }
    state.activated = [...activated].sort();
    state.collected = [...collected].sort();
    state.dead = [...dead].sort();
    this.storeCheckpoint();
  }
  pause() {
    if (this.screen !== "playing") return;
    this.saveCurrentProgress();
    this.setScreen("paused");
  }
  resume() {
    if (this.screen !== "paused") return;
    this.setScreen("playing");
  }
  restartLevel() {
    if (this.mode === "endless") return this.startEndless();
    if (this.difficulty === "oneLife") return this.startLevel("countryside", { difficulty: "oneLife" });
    return this.startLevel(this.journeyNode.id, {
      difficulty: this.difficulty,
      seed: this.world.seed ?? this.checkpoint?.seed,
    });
  }
  retryCheckpoint() {
    if (this.mode === "endless" || this.difficulty === "oneLife") return this.restartLevel();
    const c = this.checkpoint || this.journeySave.checkpoint;
    if (!c) return this.restartLevel();
    this.runStats = {
      ...c.stats,
      time: this.runStats.time + 5,
      damage: this.runStats.damage,
      deaths: this.runStats.deaths,
    };
    return this.startLevel(c.nodeId, { checkpoint: c, keepStats: true });
  }
  handleDeath() {
    if (this.screen !== "playing") return;
    this.audio?.cue("death");
    this.runStats.deaths++;
    this.player.state = "death";
    this.player.animTime = 0;
    this.setScreen("dead");
    const stats = byId("endlessResults");
    stats.hidden = this.mode !== "endless";
    if (this.mode === "endless") {
      const run = this.endlessRun,
        distance = endlessMeters(run);
      this.score = Math.floor(run.distance);
      const result = this.storage.updateEndlessRecord(this.journeySave, {
        distance,
        regionsReached: run.regionsReached,
        enemiesDefeated: run.enemiesDefeated,
        collectibles: this.runStats.collectibles,
        time: this.runStats.time,
      });
      byId("deathTitle").textContent = "Endless run complete";
      byId("deathDetail").textContent = `${formatMeters(distance)} · ${formatTime(this.runStats.time)}`;
      for (const [id, value] of [
        ["resultRegions", run.regionsReached],
        ["resultEnemies", run.enemiesDefeated],
        ["resultCollectibles", this.runStats.collectibles],
        ["resultPreviousBest", formatMeters(result.previousBest)],
      ])
        byId(id).textContent = value;
      byId("endlessPersonalBest").hidden = !result.newPersonalBest;
      byId("retryBtn").textContent = "Run again";
      this.storage.saveScore("Traveler", this.score);
    } else if (this.difficulty === "oneLife") {
      this.checkpoint = null;
      this.journeySave.oneLife = null;
      this.storage.saveJourney(this.journeySave);
      byId("deathTitle").textContent = "Your journey has ended";
      byId("deathDetail").textContent = "One Life · Reached " + this.journeyNode.name;
      byId("retryBtn").textContent = "Start at Galilee";
    } else {
      byId("deathTitle").textContent = "Try again";
      byId("deathDetail").textContent = "Your checkpoint is safe.";
      byId("retryBtn").textContent = "Return to checkpoint";
    }
    this.saveCurrentProgress();
  }
  handleBossDefeated() {
    if (this.mode === "endless") this.endlessRun.enemiesDefeated++;
    this.world.exitOpen = true;
    this.completeLevel();
  }
  chooseUpgrade(ids, proceed) {
    showChoices(this, ids, proceed);
  }
  advanceEndless() {
    const depth = ++this.depth;
    const run = this.endlessRun;
    run.regionsReached = depth + 1;
    const carryPlayer = this.playerSnapshot();
    const seed = (this.endlessSeed + depth * 1291) >>> 0;
    const next = JOURNEY_BY_ID[endlessChapter(depth)];
    const start = () => this.startLevel(next.id, { difficulty: this.difficulty, seed, keepStats: true, carryPlayer });
    if (depth % 3 !== 0) return start();
    const choices = draftUpgrades(run.upgrades, seededRandom(seed));
    if (!choices.length) return start();
    return this.chooseUpgrade(choices, (id) => {
      if (!choices.includes(id) || run !== this.endlessRun || this.screen !== "choices") return;
      this.audio?.cue("choice");
      const { instant } = ENDLESS_UPGRADES[id];
      if (instant) carryPlayer.instant = instant;
      else run.upgrades[id] = true;
      if (id === "health" || id === "restore") carryPlayer.hearts = this.player.maxHearts + Number(id === "health");
      return start();
    });
  }
  completeLevel() {
    if (this.screen !== "playing") return;
    this.audio?.cue("victory");
    if (this.mode === "endless") return this.advanceEndless();
    const node = this.journeyNode,
      last = !node.next.length;
    const key = recordKey(node.id, this.difficulty);
    const record = this.storage.updateRecord(this.journeySave, key, {
      ...this.runStats,
      targetTime: node.targetTime,
    });
    if (this.difficulty === "oneLife") {
      this.journeySave.oneLife = last ? null : { next: node.next[0], checkpoint: null };
      // A successful chapter still earns its reward and ordinary map access.
      const { checkpoint, currentNode } = this.journeySave;
      this.journeySave = { ...completeJourneyNode(this.journeySave, node.id), checkpoint, currentNode };
    } else this.journeySave = completeJourneyNode(this.journeySave, node.id);
    this.storage.saveJourney(this.journeySave);
    this.checkpoint = null;
    byId("completeKicker").textContent = last ? "JOURNEY COMPLETE" : "REGION COMPLETE";
    byId("completeTitle").textContent = node.name;
    byId("completeStats").textContent =
      `${formatTime(this.runStats.time)} · ${this.runStats.secrets} secrets · Best ${formatTime(record.bestTime)}${this.runStats.damage === 0 ? " · No hit" : ""}${this.runStats.time <= node.targetTime ? " · Time target met" : ""}`;
    byId("completeReward").textContent = `${POWER_LABELS[node.reward]} unlocked`;
    byId("nextBtn").textContent = last ? "Return to map" : "Next region";
    this.setScreen("complete");
  }
  openJournal(title, render) {
    this.infoReturn = "menu";
    this.setScreen("info");
    byId("infoTitle").textContent = title;
    const body = byId("infoBody");
    body.classList.add("journal");
    body.replaceChildren();
    render(body, this.journeySave);
    body.parentElement.scrollTop = 0;
  }
  showBlessings() {
    this.openJournal("Blessings", renderBlessings);
  }
  showDiscoveries() {
    this.openJournal("Discoveries", renderDiscoveries);
  }
  showControls(returnTo = this.screen) {
    byId("infoBody").classList.remove("journal");
    this.infoReturn = returnTo;
    this.setScreen("info");
    byId("infoTitle").textContent = "Controls";
    const body = byId("infoBody");
    body.replaceChildren();
    const copy = document.createElement("p");
    copy.className = "help-copy";
    copy.textContent =
      "Move, jump, and dash. Tap jump for a short hop or hold for height. Watch your shadow to line up a landing. Push into a wall to slide, then jump away. Dash into a wall while holding jump and pushing toward it for a short wall run. On touch screens use the left pad and the two right buttons. A single blessing button appears when ready. Hold Down, S, or drag the pad down to look below. Add jump to drop through a ledge. Down and dash together slide. Move into a ledge to pull up. Hold jump as you catch a vine to climb, tap again to leap or press down to release. Jump to swim up and press down to dive. Miracles activate on contact and combine automatically.";
    body.append(copy);
    const arrange = document.createElement("button");
    arrange.id = "arrangeTouchBtn";
    arrange.className = "primary large";
    arrange.textContent = "Arrange touch controls";
    arrange.addEventListener("click", () => this.touchLayout.open());
    body.append(arrange);
    if (this.touchLayoutNotice) {
      const notice = document.createElement("p");
      notice.className = "help-copy";
      notice.textContent = this.touchLayoutNotice;
      body.append(notice);
    }
    const list = document.createElement("div");
    list.className = "key-list";
    for (const [action, label] of [
      ["left", "Move left"],
      ["right", "Move right"],
      ["jump", "Jump"],
      ["dash", "Dash"],
      ["ability", "Blessing"],
    ]) {
      const text = document.createElement("span"),
        button = document.createElement("button");
      text.textContent = label;
      const name = () => (this.input.bindings[action] === " " ? "Space" : this.input.bindings[action].toUpperCase());
      button.textContent = name();
      button.addEventListener("click", () => {
        button.textContent = "Press a key…";
        this.input.rebind(action, () => this.showControls(returnTo));
      });
      list.append(text, button);
    }
    body.append(list);
    const notes = document.createElement("p");
    notes.className = "help-copy";
    notes.textContent =
      "On brass tracks, the amber strip fills before a trap fires. Watch the marked path. Run under high ribbons, jump low hazards, or wait for the track to cool. Enemies with glowing crests mark their attacks before striking. Move out of the marked path, then counterattack. Guardians become vulnerable after marked attacks. Light recharges; a cast outside range costs nothing. Checkpoints save your journey. Revisit worlds for secrets, faster times, and no-hit records. Pillar of Light launches you after your last air jump. Hold jump for flight or gliding. Heavenly Ascent lets you descend by pressing down. Trials and Master limit healing. In One Life, dying sends you back to Galilee.";
    body.append(notes);
  }
  async showRecords() {
    byId("infoBody").classList.remove("journal");
    this.infoReturn = "menu";
    this.setScreen("info");
    byId("infoTitle").textContent = DIFFICULTIES[this.settings.difficulty].name + " records";
    const body = byId("infoBody");
    body.replaceChildren();
    for (const node of JOURNEY_NODES) {
      const r = this.journeySave.records[recordKey(node.id, this.settings.difficulty)],
        row = document.createElement("div"),
        name = document.createElement("span"),
        detail = document.createElement("b");
      row.className = "record-row";
      name.textContent = node.name;
      detail.textContent = r ? `${formatTime(r.bestTime)}${r.noHit ? " · No hit" : ""}` : "—";
      row.append(name, detail);
      body.append(row);
    }
    const row = document.createElement("div");
    row.className = "record-row";
    row.textContent = `Endless best · ${formatMeters(this.storage.endlessBest(this.journeySave))}`;
    body.append(row);
  }
  update(dt) {
    if (this.screen !== "playing") return;
    this.time += dt;
    this.runStats.time += dt;
    const threatDt = dt * threatTimeScale(this.player) * DIFFICULTIES[this.difficulty].tempo;
    this.world.time = (this.world.time || 0) + threatDt;
    this.world.playerX = this.player.x;
    if (!this.world.bossArena) updateWorldStreaming(this.world, this.player.x, this.camera.x);
    const section = this.world.chunkPlan?.[this.world.streaming?.playerChunk];
    if (section && section !== this.lastSection) {
      this.lastSection = section;
      if (section.expedition) this.hud.showBanner(section.expedition, section.district, 1.9);
      else if (section.signature) this.hud.showBanner(section.name, this.journeyNode.landmark, 2);
      else if (section.relay) this.hud.showBanner(section.name, "Treasure above · Healing below · Land on the seal", 2.8);
    }
    const beforeHearts = this.player.hearts,
      oldState = this.player.state;
    updateMovers(this.world, this.world.time, dt);
    updatePlayer(this.player, this.world, this.input, dt);
    updateWorldEnvironment(this.world, this.player, threatDt, this.world.time);
    if (this.mode === "endless") advanceEndlessRun(this.endlessRun, this.player.x, this.world);
    if (this.bossController.boss) this.bossController.update(this.world, this.player, threatDt, this.camera);
    else updateEnemies(this.world, this.player, threatDt);
    if (this.screen !== "playing") return;
    this.runStats.damage += Math.max(0, beforeHearts - this.player.hearts);
    updateBlessings(this.player, this.world, dt);
    if (this.input.abilityPressed() && useAbility(this.player, this.world, this.bossController))
      this.audio?.cue("ability");
    if (this.mode === "endless") recordEndlessDefeats(this.endlessRun, this.world);
    const gateEvents = updateGateProgress(this.world, this.player, dt);
    const pending = this.world.pickups.filter((p) => p.secret && !p.collected);
    const collected = collectPickups(this.world, this.player);
    if (collected.length) {
      this.runStats.collectibles += collected.length;
      this.runStats.secrets += pending.filter((p) => p.collected).length;
      for (const power of collected)
        if (PICKUP_MESSAGES[power])
          this.assets.ensurePlayerPower(power).catch((error) => this.recoverGraphics(error));
    }
    gateEvents.push(...updateGateProgress(this.world, this.player, 0));
    if (gateEvents.length) {
      this.audio?.cue("gate");
      this.commitGateProgress(gateEvents);
      const event = gateEvents.at(-1);
      this.hud.showBanner(event.title, event.detail, 2.8);
    }
    if (collected.length) {
      this.audio?.cue(
        collected.some((id) => MIRACLES[id]) ? "miracle" : pending.some((p) => p.collected) ? "secret" : "pickup",
      );
      const combos = activeCombos(this.player);
      trackDiscoveries(this.journeySave, this.world, this.runStats);
      if (trackGifts(this.journeySave, collected, combos)) this.storage.saveJourney(this.journeySave);
      const type =
        collected.find((id) => MIRACLES[id]) ||
        collected.find((p) => ["water", "wind", "fireRain"].includes(p)) ||
        collected.find((p) => PICKUP_MESSAGES[p]);
      if (type) {
        const [title, detail] = PICKUP_MESSAGES[type];
        this.hud.showBanner(
          MIRACLES[type] && combos.length ? title + " · " + combos.at(-1) : title,
          type === "water" && this.player.powers.wings
            ? "Another air jump alongside Wings · 45 seconds"
            : detail.replace(
                "Use blessing",
                matchMedia("(pointer:coarse)").matches
                  ? "Tap blessing"
                  : "Press " + this.input.bindings.ability.toUpperCase(),
              ),
          2.4,
        );
      }
    }
    if (oldState !== "dash" && this.player.state === "dash")
      emitCombatEffect(
        this.world,
        "fx-dash-trail",
        this.player.x + this.player.w / 2,
        this.player.y + this.player.h,
        { duration: 0.25, scale: 0.35, facing: this.player.facing },
      );
    if (this.player.y > (this.world.deathY || 1000) && !rescueFall(this.player, this.world)) {
      this.player.invulnerable = 0;
      this.player.powers.shield = false;
      this.player.hearts = 0;
      this.runStats.damage++;
    }
    if (this.player.hearts <= 0) {
      this.handleDeath();
      return;
    }
    if (!this.world.bossArena) {
      if (this.lastPowerChunk !== this.world.streaming?.start) {
        this.lastPowerChunk = this.world.streaming?.start;
        this.assets.prefetchPowers(this.world.pickups.filter((p) => !p.collected).map((p) => p.type)).catch(() => {});
      }
      for (const c of this.world.checkpoints)
        if (
          !c.activated &&
          this.player.x >= c.x &&
          (c.optional
            ? this.player.x < c.x + c.w + 20 && Math.abs(this.player.y - c.y) < 60
            : Math.abs(this.player.y - c.y) < 150)
        ) {
          this.activateCheckpoint(c);
        }
      if (this.world.nextChapter && this.world.width - this.player.x < CHUNK_WIDTH * 2) this.prepareNextRegion();
      if (this.world.endingBoss && !this.prefetchedBoss && this.world.width - this.player.x < CHUNK_WIDTH * 2) {
        this.prefetchedBoss = true;
        this.assets.prefetchBoss(this.world.endingBoss, Boolean(this.world.artChapter)).catch(() => {
          this.prefetchedBoss = false;
        });
      }
      if (this.world.endingBoss && this.player.x >= this.world.bossTriggerX) {
        this.enterBoss();
        return;
      }
      if (!this.world.endingBoss && this.player.x >= this.world.width - 120) {
        this.completeLevel();
        return;
      }
    }
    this.camera.update(this.player, dt, this.world, { lookDown: this.input.downHeld() });
    if (this.mode === "endless") this.score = Math.floor(this.endlessRun.distance);
  }
  recoverGraphics(error) {
    if (this.screen !== "playing") return;
    const generation = ++this.loadGeneration;
    this.setScreen("loading");
    this.loadingTitle("Preparing artwork");
    const ids = error.failedIDs || [...this.renderer.missingAssets];
    this.retryTask = async () => {
      this.loadingTitle("Preparing artwork");
      try {
        await this.assets.ensure(ids);
        if (generation !== this.loadGeneration) return;
        this.setScreen("playing");
      } catch (e) {
        if (generation === this.loadGeneration) this.loadingFailure(e);
      }
    };
    this.retryTask();
  }
  frame(now) {
    const elapsed = Math.min(0.08, Math.max(0, (now - this.lastFrame) / 1000));
    this.lastFrame = now;
    if (elapsed > 0) this.fps += (1 / elapsed - this.fps) * 0.05;
    if (!Object.values(this.input.bindings).includes("f1") && this.input.consume("f1")) this.debug = !this.debug;
    if (
      this.input.consume("escape") ||
      (!Object.values(this.input.bindings).includes("p") && this.input.consume("p"))
    ) {
      if (this.screen === "playing") this.pause();
      else if (this.screen === "paused") this.resume();
    }
    if (this.screen === "playing") {
      this.accumulator = Math.min(this.accumulator + elapsed, PHYSICS.fixedStep * PHYSICS.maxSteps);
      let steps = 0;
      while (this.accumulator >= PHYSICS.fixedStep && steps++ < PHYSICS.maxSteps && this.screen === "playing") {
        this.update(PHYSICS.fixedStep);
        this.input.clearFrame();
        this.accumulator -= PHYSICS.fixedStep;
      }
    }
    if (this.screen === "dead") this.player.animTime = Math.min(2, (this.player.animTime || 0) + elapsed);
    if (this.initialized && this.screen !== "loading") {
      this.renderStats = this.renderer.draw(this, this.accumulator / PHYSICS.fixedStep);
      if (this.renderer.error && this.screen === "playing") this.recoverGraphics(this.renderer.error);
    }
    this.audio.update(this, elapsed);
    this.hud.update(this, elapsed);
    if (this.runStats.time > 8) byId("rotateHint").hidden = true;
    requestAnimationFrame((t) => this.frame(t));
  }
}
if (typeof window !== "undefined" && typeof document !== "undefined") window.jesusRunGame = new JesusRunGame();
