import { JOURNEY_BY_ID } from "../world/journey.js";
import { MIRACLES, COMBOS } from "../powers/miracles.js";

const metrics = [
  ["secrets", "totalSecrets"],
  ["collectibles", "totalCollectibles"],
];
const count = (n) => (Number.isFinite(n) ? Math.min(100000, Math.max(0, Math.floor(n))) : 0);
const unique = (list, allowed) =>
  Array.isArray(list) ? [...new Set(list.filter((id) => allowed.includes(id)))] : [];

export function restoreJournal(raw) {
  const discoveries = {};
  for (const [id, entry] of Object.entries(raw.discoveries || {})) {
    if (!JOURNEY_BY_ID[id] || !entry) continue;
    const result = (discoveries[id] = {});
    for (const [metric, total] of metrics) {
      result[total] = count(entry[total]);
      result[metric] = Math.min(count(entry[metric]), result[total]);
    }
  }
  return {
    discoveries,
    foundMiracles: unique(raw.foundMiracles, Object.keys(MIRACLES)),
    foundCombos: unique(
      raw.foundCombos,
      COMBOS.map((c) => c[0]),
    ),
  };
}

// Layouts have different numbers of treasures. Keep the numerator and
// denominator of the same attempt together, independently for each metric.
export function trackDiscoveries(save, world, stats) {
  if (world.mode !== "journey" || !world.chapter || world.bossArena) return;
  const entry = ((save.discoveries ??= {})[world.chapter] ??= {});
  for (const [metric, total] of metrics) {
    const maximum = count(world[total]);
    if (!maximum) continue;
    const found = Math.min(count(stats[metric]), maximum);
    const gain = found * (entry[total] || 0) - (entry[metric] || 0) * maximum;
    if (!entry[total] || gain > 0 || (gain === 0 && found > entry[metric])) {
      entry[metric] = found;
      entry[total] = maximum;
    }
  }
}

export function trackGifts(save, ids, combos) {
  save.foundMiracles ||= [];
  save.foundCombos ||= [];
  let changed = false;
  for (const id of ids)
    if (Object.hasOwn(MIRACLES, id) && !save.foundMiracles.includes(id)) {
      save.foundMiracles.push(id);
      changed = true;
    }
  for (const name of combos)
    if (!save.foundCombos.includes(name)) {
      save.foundCombos.push(name);
      changed = true;
    }
  return changed;
}
