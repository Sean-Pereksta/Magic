// One meter is ten world units, matching the historical Endless score scale.
export const WORLD_UNITS_PER_METER = 10;

export function createEndlessRun(previousBest = 0) {
  return {
    upgrades: {},
    distance: 0,
    furthestX: 0,
    segment: 0,
    regionsReached: 1,
    enemiesDefeated: 0,
    defeated: new Set(),
    previousBest: Math.max(0, Number(previousBest) || 0),
  };
}

// A region or guardian arena has its own coordinates. Starting a segment adds
// no distance: only actual new forward ground reached by the player counts.
export function beginEndlessSegment(run, playerX) {
  run.segment++;
  run.defeated.clear();
  run.furthestX = Number.isFinite(playerX) ? playerX : 0;
}

export function advanceEndlessRun(run, playerX, world = {}) {
  if (!run || !Number.isFinite(playerX)) return 0;
  const x = Math.max(world.bounds?.left ?? 0, Math.min(world.bounds?.right ?? world.width ?? Infinity, playerX));
  const gained = Math.max(0, x - run.furthestX);
  run.distance += gained;
  run.furthestX = Math.max(run.furthestX, x);
  return gained;
}

export function recordEndlessDefeats(run, world) {
  if (!run) return;
  for (const enemy of world.enemies || []) {
    // Enemies falling out of the level are not combat victories.
    if (!enemy.dead || !(enemy.hp <= 0)) continue;
    const key = `${run.segment}:${enemy.id}`;
    if (!run.defeated.has(key)) {
      run.defeated.add(key);
      run.enemiesDefeated++;
    }
  }
}

export function endlessMeters(run) {
  return Math.max(0, (run?.distance || 0) / WORLD_UNITS_PER_METER);
}
export function formatMeters(value) {
  return `${Math.max(0, Math.floor(Number(value) || 0)).toLocaleString("en-US")} m`;
}

// These upgrades live on the current run, never on the Journey profile.
export const ENDLESS_UPGRADES = {
  health: { name: "Second heart", detail: "Gain a heart and refill your health", art: "heavenBread" },
  glide: { name: "Featherfall", detail: "Glide more slowly when holding jump", art: "seraphim" },
  dash: { name: "Swift return", detail: "Recover your dash more quickly", art: "sprint" },
  abundance: { name: "Abundance", detail: "Receive a rare miracle at every region entrance", art: "creation" },
  jump: { name: "Leap of faith", detail: "Take another jump in midair", art: "pillar" },
  magnet: { name: "Gathering light", detail: "Draw collectibles from farther away", art: "magnet" },
  shelter: { name: "Shelter", detail: "Begin every region with three protective orbs", art: "angels" },
  duration: { name: "Lasting grace", detail: "Timed miracles fade 25% more slowly", art: "stillness" },
  restore: {
    name: "Renewal",
    detail: "Refill health and take three protective orbs",
    art: "angels",
    instant: ["angels", "heavenBread"],
  },
  rise: {
    name: "High road",
    detail: "Begin the next region with flight and an extra rescue",
    art: "ascent",
    instant: ["ascent", "intervention"],
  },
  storm: {
    name: "Blazing charge",
    detail: "Combine sprint and burning footsteps on arrival",
    art: "footsteps",
    instant: ["sprint", "footsteps"],
  },
  provision: { name: "Provision", detail: "Receive a blessing at each checkpoint", art: "star" },
};
export function draftUpgrades(upgrades, random) {
  const keys = Object.keys(ENDLESS_UPGRADES);
  const available = keys.filter((key) => !upgrades[key] && !ENDLESS_UPGRADES[key].instant);
  // Once the run has fewer than three unclaimed upgrades, offer one-time
  // supplies so even very long runs keep a meaningful choice every third stage.
  if (available.length < 3) available.push(...keys.filter((key) => ENDLESS_UPGRADES[key].instant));
  const choices = [];
  while (choices.length < 3 && available.length) {
    choices.push(available.splice(Math.floor(random() * available.length), 1)[0]);
  }
  return choices;
}

// Continuous journeys start in the fields and follow the water inland. The
// return to the foothills leads into the two high-altitude stretches.
export const ENDLESS_ORDER = [
  "countryside",
  "sea",
  "jordan",
  "cedar",
  "desert",
  "city",
  "catacombs",
  "ruins",
  "garden",
  "mountains",
  "storm",
  "gates",
];
export const endlessChapter = (depth) => ENDLESS_ORDER[depth % ENDLESS_ORDER.length];
