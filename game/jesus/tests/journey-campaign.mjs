import assert from "node:assert/strict";
import { JesusRunGame } from "../js/game.js";
import { BossController } from "../js/bosses/boss-controller.js";
import { JOURNEY_NODES, DIFFICULTIES, recordKey, reachableNodes, createJourneySave } from "../js/world/journey.js";
import { GameStorage } from "../js/save/storage.js";
import { trackDiscoveries, trackGifts } from "../js/save/journal.js";
import { grantMiracle } from "../js/powers/miracles.js";
import { createLevel, persistWorldState, updateWorldStreaming } from "../js/world/generator.js";

const data = new Map();
globalThis.localStorage = { getItem: (key) => data.get(key), setItem: (key, value) => data.set(key, value) };
const storage = new GameStorage();
const fields = new Map();
globalThis.document = {
  getElementById: (id) => {
    if (!fields.has(id)) fields.set(id, { classList: { toggle() {}, remove() {} } });
    return fields.get(id);
  },
};
globalThis.requestAnimationFrame = (callback) => callback();
const key = "jesusRunnerJourneyV3";
const legacy = ["countryside", "desert", "city", "mountains", "ruins", "storm"];
for (const [index, id] of legacy.entries()) {
  const level = createLevel({ biome: id, layoutVersion: 4, seed: 184, difficulty: index + 1 });
  const checkpoint = { x: 80, y: 406, seed: 184, nodeId: id, worldState: persistWorldState(level) };
  data.set(
    key,
    JSON.stringify({ version: 3, unlocked: index, currentNode: id, checkpoint, completed: legacy.slice(0, index) }),
  );
  const saved = storage.loadJourney();
  assert.equal(saved.unlocked, index * 2);
  assert.equal(saved.checkpoint.worldState.layoutVersion, 4);
  assert.ok(reachableNodes(saved).includes(id));
  storage.saveJourney(saved);
  assert.equal(storage.loadJourney().unlocked, saved.unlocked, "load/save must not remap twice");
}
const legacyComplete = { version: 3, unlocked: 5, completed: legacy, records: { storm: { bestTime: 122 } } };
data.set(key, JSON.stringify(legacyComplete));
assert.equal(storage.loadJourney().unlocked, 11);
assert.equal(storage.loadJourney().records.storm.bestTime, 122);
assert.deepEqual(storage.loadJourney().permanentPowers, []);
storage.saveSettings({ difficulty: "peaceful", reducedMotion: true, music: 0, effects: 0.4, graphics: "medium" });
assert.deepEqual(storage.loadSettings(), {
  difficulty: "peaceful",
  reducedMotion: true,
  music: 0,
  effects: 0.4,
  graphics: "medium",
});
storage.saveSettings({ difficulty: "constructor", graphics: "invalid", effects: -6, music: 130 });
assert.deepEqual(storage.loadSettings(), {
  difficulty: "journey",
  reducedMotion: false,
  music: 1,
  effects: 0,
  graphics: "auto",
});

const game = Object.create(JesusRunGame.prototype);
Object.assign(game, {
  mode: "journey",
  storage,
  journeySave: storage.clearJourney(),
  settings: storage.loadSettings(),
  loadGeneration: 0,
  camera: { focusArena() {}, reset() {} },
  hud: { showBanner() {} },
  setScreen(screen) {
    this.screen = screen;
  },
  loadingTitle() {},
  configureUIArt() {},
  loadingFailure(error) {
    throw error;
  },
  assets: { async ensure() {}, async loadLevel() {}, async ensurePlayerPower() {} },
  bossController: new BossController(() => game.handleBossDefeated()),
});
assert.equal(new Set(JOURNEY_NODES.map((n) => n.reward)).size, 12);
for (const node of JOURNEY_NODES) {
  assert.ok(reachableNodes(game.journeySave).includes(node.id));
  await game.startLevel(node.id, { seed: 221 });
  assert.equal(game.screen, "playing");
  const world = game.world;
  assert.equal(world.chapter, node.id);
  assert.equal(world.layoutVersion, 6);
  assert.equal(world.chunkCount, node.chunks);
  const shrine = world.checkpoints.find((c) => c.optional) || world.checkpoints[1];
  updateWorldStreaming(world, shrine.x);
  grantMiracle(game.player, "seraphim");
  game.activateCheckpoint(shrine);
  const snapshot = storage.loadJourney();
  assert.equal(snapshot.checkpoint.worldState.chapter, node.id);
  assert.equal(snapshot.checkpoint.worldState.biome, node.region);
  game.journeySave = snapshot;
  await game.resumeSaved();
  assert.equal(game.player.x, shrine.x);
  assert.equal(game.player.miracles.seraphim, 20);
  assert.deepEqual(
    game.world.chunkPlan.map((c) => c.moduleId),
    world.chunkPlan.map((c) => c.moduleId),
  );
  await game.enterBoss();
  assert.equal(game.bossController.boss.definition.name, node.guardian);
  assert.equal(game.world.bounds.top, game.bossController.arena.top);
  assert.equal(storage.loadJourney().checkpoint.boss, true);
  await game.retryCheckpoint();
  assert.equal(game.world.chapter, node.id);
  assert.equal(game.world.bossArena, true);
  game.handleBossDefeated();
  game.journeySave = storage.loadJourney();
  assert.equal(game.journeySave.checkpoint, null);
  assert.equal(game.journeySave.permanentPowers.at(-1), node.reward);
  assert.equal(game.journeySave.unlocked, Math.min(node.index + 1, 11));
  assert.ok(game.journeySave.records[node.id]);
}
assert.equal(game.journeySave.completed.length, 12);
assert.equal(game.journeySave.permanentPowers.length, 12);
assert.equal(fields.get("completeKicker").textContent, "JOURNEY COMPLETE");
for (const [difficulty, mode] of Object.entries(DIFFICULTIES)) {
  if (difficulty === "oneLife") continue;
  await game.startLevel("sea", { difficulty, seed: 347 });
  assert.equal(game.player.hearts, mode.hearts);
  game.player.hearts = 1;
  game.activateCheckpoint(game.world.checkpoints[1]);
  game.journeySave = storage.loadJourney();
  await game.resumeSaved();
  assert.equal(game.difficulty, difficulty);
  assert.equal(game.player.hearts, ["trials", "master"].includes(difficulty) ? 2 : mode.hearts);
  assert.equal(game.player.powers.finalGrace, true);
}
assert.equal(recordKey("sea", "trials"), "sea:challenge");
const savedOrdinary = storage.loadJourney().checkpoint;
game.settings.difficulty = "oneLife";
await game.startLevel("countryside", { seed: 491 });
game.completeLevel();
assert.equal(storage.loadJourney().oneLife.next, "sea");
await game.startLevel("sea", { seed: 492 });
assert.equal(storage.loadJourney().oneLife.checkpoint.seed, 492);
game.journeySave = storage.loadJourney();
await game.resumeSaved();
assert.equal(game.world.chapter, "sea");
game.handleDeath();
assert.equal(storage.loadJourney().oneLife, null);
assert.deepEqual(storage.loadJourney().checkpoint, savedOrdinary);
await game.retryCheckpoint();
assert.equal(game.world.chapter, "countryside");
assert.equal(game.difficulty, "oneLife");

const journal = createJourneySave();
trackGifts(journal, ["sprint", "seraphim", "sprint", "bad"], ["Skyward"]);
trackGifts(journal, ["seraphim"], ["Skyward"]);
const world = { mode: "journey", chapter: "jordan", totalSecrets: 6, totalCollectibles: 120 };
trackDiscoveries(journal, world, { secrets: 5, collectibles: 45 });
trackDiscoveries(journal, { ...world, totalSecrets: 10, totalCollectibles: 100 }, { secrets: 6, collectibles: 55 });
storage.saveJourney(journal);
const loaded = storage.loadJourney();
assert.deepEqual(loaded.discoveries.jordan, {
  secrets: 5,
  totalSecrets: 6,
  collectibles: 55,
  totalCollectibles: 100,
});
assert.deepEqual(loaded.foundMiracles, ["sprint", "seraphim"]);
assert.deepEqual(loaded.foundCombos, ["Skyward"]);
console.log(
  "Full campaign progression, arena retries, alternate shrines, migration, journal, settings and separate One Life saves passed.",
);
