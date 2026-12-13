import { NIGHT_EVENTS } from "./hearthmouse-expansion-core.mjs";

export const HOUSES = ["Hearthside Manor", "Clockmaker’s House", "Garden Villa", "Toymaker’s Cottage", "Winter Lodge"];
export const MODES = {
  classic: ["Classic", "Feed the colony and store eight food per mouse before the twelfth dawn."],
  endless: ["Endless", "Survive successive years. Each winter consumes eight stored food per mouse."],
  exploration: ["Exploration", "All rooms open. No clock or catches. Rest at home to change the night."],
  hardcore: ["Hardcore", "Nightmare predators, shorter nights and one life. A catch ends the run."],
  builder: ["Colony Builder", "Earn double thread. Build six nest improvements and feed the family to win."],
  custom: ["Custom", "Choose your first night, event and clock. Survive until winter."],
};

export const STRUCTURES = {
  pantry: ["Larder", 3, "Pack one extra food with your first delivery each night."],
  clock: ["Watchmaker’s bell", 4, "Add 25 seconds before dawn."],
  scouts: ["Lookout post", 4, "Help colony mice spot danger sooner."],
  insulation: ["Wool nursery", 5, "Help young mice start foraging sooner."],
  tunnel: ["Tunnel works", 6, "Keep the passage behind the study open."],
  workshop: ["Sewing bench", 4, "Earn one extra thread each night the colony eats."],
};

export const ROLES = {
  builder: ["Builder", "Brings back extra twigs, wood or metal."],
  herbalist: ["Herbalist", "Doubles herbs and mushrooms on expeditions."],
  gardener: ["Gardener", "Adds one garden meal at dawn, up to three."],
  caretaker: ["Caretaker", "Nurses injuries and helps pups mature early."],
  leader: ["Expedition leader", "Reduces danger and increases travel speed for the whole party."],
  forager: ["Forager", "Moves 12% faster throughout the house."],
  courier: ["Courier", "Moves 30% faster with a load."],
  weaver: ["Weaver", "Brings one thread home on the first delivery each night."],
  scout: ["Scout", "Marks one hidden trap at dusk."],
};

const baseEvent = id => NIGHT_EVENTS.find(e => e.id === id);
const variant = (id, name, pulses, options = {}) => ({
  ...(baseEvent(id) || {}), id, name, pulses, ...options,
});

// Event flags feed the existing household lighting, patrol, room, trap, food and
// noise systems. Pulses are in-world interruptions during that same night.
export const STORY_EVENTS = [
  variant("movie-night", "Movie Night", ["television", "food"]),
  variant("late-snack", "Midnight Snack", ["fridge", "footsteps"]),
  variant("storm-night", "Thunderstorm", ["thunder", "object"]),
  variant("human-activity", "Furniture Rearrangement", ["object", "door"]),
  variant("laundry-night", "Laundry Night", ["footsteps", "object"]),
  variant("grocery-night", "Grocery Delivery", ["food", "fridge"], { minNight: 4, extraSet: "grocery-bag-feast" }),
  variant("power-outage", "Power Outage", ["object", "footsteps"]),
  variant("vacuum-night", "Cleaning Day", ["vacuum", "object"], { nearHomeMultiplier: 0.3 }),
  variant("dinner-leftovers", "Family Dinner", ["food", "footsteps"], { extraSet: "guest-crumbs" }),
  variant("catnip", "Cat Playtime", ["object", "door"]),
  variant("open-window", "Open Window", ["door", "thunder"]),
  variant("birthday", "Birthday Party", ["food", "footsteps", "television"], {
    minNight: 7, description: "The guests left cake behind. Follow the red icing and bring a slice home.",
    roomWeights: { dining: 5, kitchen: 2 }, catFocus: "dining", extraSet: "guest-crumbs",
    lighting: "bright", brightRooms: ["hallway", "dining"], eventProps: "guests",
  }),
  variant("flood", "Basement Flood", ["thunder", "object"], {
    minNight: 11, description: "The cellar floor is under water. Splashes carry. Take the high route.",
    roomWeights: { basement: 4 }, lighting: "storm", maskCycle: "storm",
  }),
  variant("christmas", "Christmas", ["food", "fridge", "footsteps"], {
    minNight: 8, description: "A trail of treats leads to the toys. The kitchen is unusually busy.",
    roomWeights: { children: 4, living: 2 }, catFocus: "kitchen", extraSet: "toy-trail", eventProps: "guests",
  }),
];

const seasonalNights = [
  ["movie-night", "late-snack"],
  ["human-activity", "storm-night"],
  ["laundry-night", "late-snack"],
  ["grocery-night", "power-outage"],
  ["dinner-leftovers", "vacuum-night"],
  ["catnip", "storm-night"],
  ["birthday"],
  ["open-window", "vacuum-night"],
  ["power-outage", "dinner-leftovers"],
  ["grocery-night", "human-activity"],
  ["flood"],
  ["christmas"],
];

export function newCampaign(options = {}) {
  return {
    mode: Object.hasOwn(MODES, options.mode) ? options.mode : "classic",
    layout: HOUSES[options.layout] && Number.isInteger(options.layout) ? options.layout : 0,
    duration: [90, 150, 210, 300, 420].includes(options.duration) ? options.duration : 210,
    firstNight: Number.isInteger(options.firstNight) && options.firstNight >= 1 && options.firstNight <= 12 ? options.firstNight : 1,
    openingEvent: STORY_EVENTS.some(e => e.id === options.openingEvent) ? options.openingEvent : "",
    thread: 0, built: [], roles: {}, season: "Spring", event: null, mission: null,
  };
}

export function startingNight(state) {
  if (state.mode === "exploration") return 11;
  if (state.mode !== "custom") return 1;
  const opening = STORY_EVENTS.find(e => e.id === state.openingEvent);
  return Math.max(state.firstNight, opening?.minNight ?? 1);
}

export function planSeason(state, plan, night, seed) {
  const step = (night - 1) % 12;
  state.season = ["Spring", "Summer", "Autumn", "Winter"][Math.floor(step / 3)];
  const choices = seasonalNights[step];
  const first = state.mode === "custom" && night === startingNight(state) && state.openingEvent;
  // Let the original table supply surprise encounters between story beats.
  const pick = first || (choices.length > 1 && (seed + night) % 3 === 0
    ? plan.event.id : choices[(seed + Math.floor((night - 1) / 12)) % choices.length]);
  const source = STORY_EVENTS.find(e => e.id === pick && e.minNight <= night) ?? plan.event;
  const event = { ...source };
  if (state.season === "Autumn") event.roomWeights = { ...event.roomWeights, pantry: (event.roomWeights?.pantry ?? 1) * 1.8 };
  if (state.season === "Winter") event.soundSensitivity = (event.soundSensitivity ?? 1) * 1.15;
  if (event.forceCondition && !plan.conditions.some(c => c.id === event.forceCondition)) {
    const id = event.forceCondition;
    plan.conditions.unshift({ id, prop: id, label: "Furniture has moved into the main rooms." });
  }
  state.event = plan.event = event;
  return event;
}

const goal = (kind, title, count = 1) => ({ kind, title, count });

export function makeMission(state, night, foods) {
  const raised = foods.some(f => f.giantCache);
  const cake = foods.find(f => f.partyCake);
  const objectives = [
    goal("deliver", "Bring home a meal"),
    goal("rooms", "Explore three rooms", 3),
    goal("climb", "Stand on furniture"),
    raised ? goal("cache", "Return a high cache") : goal("pantry", "Find the pantry"),
    goal("variety", "Deliver two kinds of food", 2),
    goal("tunnel", "Use a mouse passage"),
    cake ? goal("cake", "Return party cake") : goal("deliver", "Return two meals", 2),
    goal("climbRooms", "Climb in two rooms", 2),
    goal("rooms", "Scout five rooms", 5),
    goal("value", "Bring home six food", 6),
    goal("basement", "Reach the basement"),
    goal("variety", "Deliver three kinds of food", 3),
  ];
  const target = cake ? goal("cake", "Return party cake") : objectives[(night - 1) % objectives.length];
  return {
    ...target, progress: 0, rooms: new Set(), highRooms: new Set(), kinds: new Set(), weavers: new Set(),
    deliveries: 0, value: 0, nextPulse: 14, pulseIndex: 0,
  };
}

export function recordDelivery(mission, food, by = "player") {
  if (food.partyCake && mission.kind === "cake") mission.progress = 1;
  if (by !== "player") return;
  mission.deliveries++;
  mission.value += food.value;
  mission.kinds.add(food.kind);
  if (mission.kind === "cache" && food.giantCache) mission.progress = 1;
  if (mission.kind === "deliver") mission.progress = mission.deliveries;
  if (mission.kind === "value") mission.progress = mission.value;
  if (mission.kind === "variety") mission.progress = mission.kinds.size;
}

export function trackExploration(mission, room, height, riding, tunnel) {
  if (room) mission.rooms.add(room);
  if (room && height >= 0.23 && riding) mission.highRooms.add(room);
  if (mission.kind === "rooms") mission.progress = mission.rooms.size;
  if (mission.kind === "climb" || mission.kind === "climbRooms") mission.progress = mission.highRooms.size;
  if (mission.kind === "tunnel" && tunnel) mission.progress = 1;
  if (mission.kind === room) mission.progress = 1;
}

export function purchase(state, id) {
  if (!Object.hasOwn(STRUCTURES, id) || state.built.includes(id) || state.thread < STRUCTURES[id][1]) return false;
  state.thread -= STRUCTURES[id][1];
  state.built.push(id);
  return true;
}

export function settleDawn(state, snapshot) {
  const { mission, mode, built } = state;
  const fed = !snapshot.summary.shortage;
  const completed = mission.progress >= mission.count;
  const thread = (completed ? 3 : 0) + mission.weavers.size + (fed ? 1 + Number(built.includes("workshop")) : 0)
    + Math.min(2, Math.floor(snapshot.summary.surplus / 4));
  state.reward = thread * (mode === "builder" ? 2 : 1);
  state.thread += state.reward;
  snapshot.nightsUntilWinter = (12 - snapshot.night % 12) % 12;
  state.spent = 0;
  if (mode === "exploration") snapshot.phase = "summary";
  if (mode === "builder") snapshot.phase = built.length === Object.keys(STRUCTURES).length && fed ? "won" : "summary";
  if (mode === "endless") {
    snapshot.phase = "summary";
    if (snapshot.night % 12 === 0) {
      if (snapshot.stockpile < snapshot.winterGoal) snapshot.phase = "lost";
      else {
        state.spent = snapshot.winterGoal;
        snapshot.stockpile -= state.spent;
        snapshot.nightsUntilWinter = 12;
      }
    }
  }
}
