import { CHAPTER_GUARDIANS } from "../bosses/guardians.js";

// A chapter owns the adventure. Its region chooses an existing terrain and
// animation atlas, so revisiting an atlas never aliases progression or saves.
const chapters = [
  [
    "countryside",
    "Galilee Countryside",
    "countryside",
    1,
    17,
    225,
    "sandals",
    "Hilltop vineyard",
    "Ride the carts through the vineyard",
  ],
  [
    "sea",
    "Sea of Galilee",
    "countryside",
    1,
    18,
    244,
    "waterWalk",
    "Harbor lighthouse",
    "Leap between boats and run across the waves",
  ],
  [
    "desert",
    "Judean Wilderness",
    "desert",
    2,
    19,
    263,
    "shield",
    "Canyon refuge",
    "Stay above the sand as the canyon crumbles",
  ],
  [
    "jordan",
    "Jordan River Valley",
    "countryside",
    2,
    21,
    282,
    "riverGrace",
    "Great watermill",
    "Climb the vines and outrun the flood",
  ],
  [
    "city",
    "Ancient City",
    "city",
    3,
    24,
    300,
    "holyLight",
    "Royal aqueduct",
    "Take the market rooftops to the aqueduct",
  ],
  [
    "catacombs",
    "Ancient Catacombs",
    "ruins",
    3,
    23,
    319,
    "lantern",
    "Buried temple",
    "Watch the lanterns as the chambers shift",
  ],
  ["mountains", "Mountain Pass", "mountains", 4, 25, 338, "wings", "Summit sanctuary", "Climb above the avalanche"],
  [
    "cedar",
    "Cedar Forest",
    "mountains",
    4,
    25,
    350,
    "shepherd",
    "The great cedar",
    "Use vines to cross the windswept canopy",
  ],
  [
    "ruins",
    "Ancient Ruins",
    "ruins",
    5,
    26,
    363,
    "bread",
    "Rotating temple",
    "Ride the turning stone to the inner court",
  ],
  [
    "garden",
    "Gardens of Gethsemane",
    "ruins",
    5,
    26,
    376,
    "peace",
    "Moonlit city walls",
    "Follow the light through the olive grove",
  ],
  [
    "storm",
    "Storm Highlands",
    "storm",
    6,
    27,
    388,
    "fireRain",
    "Lightning towers",
    "Ride the updrafts between lightning strikes",
  ],
  [
    "gates",
    "Gates of Heaven",
    "city",
    6,
    28,
    410,
    "finalGrace",
    "The celestial gates",
    "Ascend the floating gardens to the bridge of light",
  ],
];
export const JOURNEY_NODES = chapters.map(
  ([id, name, region, difficulty, chunks, targetTime, reward, landmark, lesson], index) => {
    const { name: guardian, bossId, lesson: bossLesson } = CHAPTER_GUARDIANS[id];
    return {
      id,
      name,
      region,
      difficulty,
      chunks,
      targetTime,
      reward,
      landmark,
      lesson,
      guardian,
      bossId,
      bossLesson,
      index,
      type: "standard",
      next: chapters[index + 1] ? [chapters[index + 1][0]] : [],
    };
  },
);
export const JOURNEY_BY_ID = Object.assign(
  Object.create(null),
  Object.fromEntries(JOURNEY_NODES.map((n) => [n.id, n])),
);
export const DIFFICULTIES = {
  peaceful: {
    name: "Peaceful",
    detail: "Slower threats, extra protection and frequent checkpoints",
    hearts: 6,
    tier: -1,
    tempo: 0.8,
  },
  journey: {
    name: "Journey",
    detail: "Balanced exploration, platforming and guardian trials",
    hearts: 4,
    tier: 0,
    tempo: 1,
  },
  trials: { name: "Trials", detail: "Harder routes and limited healing", hearts: 3, tier: 1, tempo: 1 },
  master: {
    name: "Master",
    detail: "Precision routes, limited healing and faster guardians",
    hearts: 2,
    tier: 2,
    tempo: 1.12,
  },
  oneLife: { name: "One Life", detail: "Finish all twelve regions without dying", hearts: 4, tier: 0, tempo: 1 },
};
export const difficultyId = (id, fallback = "journey") => (Object.hasOwn(DIFFICULTIES, id) ? id : fallback);
export function recordKey(id, difficulty = "journey") {
  return difficulty === "journey" ? id : id + ":" + (difficulty === "trials" ? "challenge" : difficulty);
}
export function createJourneySave() {
  return {
    version: 3,
    campaign: 12,
    completed: [],
    unlocked: 0,
    currentNode: "countryside",
    checkpoint: null,
    oneLife: null,
    discoveries: {},
    foundMiracles: [],
    foundCombos: [],
    permanentPowers: [],
    maxHearts: 4,
    records: {},
    updatedAt: Date.now(),
  };
}
export function reachableNodes(save) {
  return JOURNEY_NODES.slice(0, Math.max(0, Number(save.unlocked) || 0) + 1).map((n) => n.id);
}
export function completeJourneyNode(save, nodeId) {
  const node = JOURNEY_BY_ID[nodeId];
  if (!node) return save;
  return {
    ...save,
    completed: [...new Set([...(save.completed || []), nodeId])],
    unlocked: Math.min(JOURNEY_NODES.length - 1, Math.max(save.unlocked || 0, node.index + 1)),
    currentNode: node.next[0] || nodeId,
    checkpoint: null,
    permanentPowers: [...new Set([...(save.permanentPowers || []), node.reward])],
    updatedAt: Date.now(),
  };
}

// The old six worlds now occupy alternating positions. Preserve access to
// every old destination without automatically granting any new rewards.
export function migrateJourney(old) {
  const save = createJourneySave();
  if (!old || typeof old !== "object") return save;
  const mapping = {
    galilee: "countryside",
    capernaum: "countryside",
    sea: "countryside",
    wilderness: "desert",
    rome: "city",
    ascension: "mountains",
    jerusalem: "ruins",
    heaven: "storm",
  };
  save.completed = [
    ...new Set(
      (Array.isArray(old.completed) ? old.completed : []).map((id) => mapping[id]).filter((id) => JOURNEY_BY_ID[id]),
    ),
  ];
  save.unlocked = Math.min(
    JOURNEY_NODES.length - 1,
    Math.max(0, ...save.completed.map((id) => JOURNEY_BY_ID[id].index + 2)),
  );
  save.currentNode = JOURNEY_NODES[save.unlocked].id;
  save.permanentPowers = (Array.isArray(old.permanentPowers) ? old.permanentPowers : []).filter((p) =>
    ["shield", "sandals", "bread", "holyLight", "fireRain", "wings"].includes(p),
  );
  save.legacyMigrated = true;
  return save;
}
