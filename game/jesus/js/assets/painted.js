// Local transparent WebP sheets complement the existing animated R2 catalog.
// Retain map portraits, but release other regional art as the journey advances.
import { JOURNEY_BY_ID } from "../world/journey.js";

const mapArt = ["landscapes-1", "landscapes-2", "landscapes-3", "landscapes-4",
  "landscapes-edge", "miracles-gifts", "miracles-effects",
  "runner-1"];
const actions = ["runner-2", "runner-3", "runner-4", "runner-5", "runner-6"];
const commonEnemies = ["foes-7", "foes-8", "foes-9", "foes-10"];
const images = new Map();
const pending = new Map();
let current = new Set();

export function atlas(name) {
  return images.get(name) || null;
}

export function paintedPlan(world) {
  if (!world) return [...mapArt];
  const i = JOURNEY_BY_ID[world.chapter ?? world.artChapter]?.index;
  if (world.guide && i != null) return [...mapArt,
    "foes-" + (1 + Math.floor(i / 2)), "guardians-" + (1 + Math.floor(i / 4))];
  const plan = [...mapArt, ...actions, "terrain-1", "terrain-2", "terrain-3"];
  if (world.bossArena) {
    if (i != null) plan.push("guardians-" + (1 + Math.floor(i / 4)), "guardians-hazards");
  } else {
    plan.push(...commonEnemies);
    if (i != null) plan.push("foes-" + (1 + Math.floor(i / 2)));
  }
  return plan;
}

function load(name) {
  if (images.has(name)) return Promise.resolve(true);
  if (pending.has(name)) return pending.get(name);
  const promise = new Promise(resolve => {
    const image = new Image();
    image.decoding = "async";
    const finish = ok => {
      clearTimeout(timer);
      image.onload = image.onerror = null;
      if (ok && current.has(name)) images.set(name, image);
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), 12000);
    image.onload = () => finish(image.naturalWidth > 0 && image.naturalHeight > 0);
    image.onerror = () => finish(false);
    image.src = new URL("../../art/" + name + ".webp", import.meta.url).href;
  }).finally(() => pending.delete(name));
  pending.set(name, promise);
  return promise;
}

export async function preparePaintings(world) {
  if (typeof Image === "undefined") return;
  const plan = paintedPlan(world);
  current = new Set(plan);
  for (const name of images.keys()) if (!current.has(name)) images.delete(name);
  // An unavailable sheet is retried on the next level load. Original animated
  // art remains available for a partial deployment or interrupted download.
  await Promise.all(plan.map(load));
}

export function paintedRunnerReady() {
  return Boolean(atlas("runner-1")) && actions.every(atlas);
}

export function paintedGuardianReady(world) {
  const i = JOURNEY_BY_ID[world.chapter ?? world.artChapter]?.index;
  return world.bossArena && i != null && Boolean(atlas("guardians-" + (1 + Math.floor(i / 4))));
}

export function paintedRosterReady(world) {
  return !world.bossArena && paintedPlan(world).filter(name => name.startsWith("foes-")).every(atlas);
}
