import { POWER_LABELS } from "../config.js";
import { MIRACLES, COMBOS } from "../powers/miracles.js";
import { JOURNEY_NODES } from "../world/journey.js";
import { drawEmblem } from "./miracle-art.js";

const rewards = {
  sandals: "Accelerate faster and recover your dash sooner.",
  waterWalk: "Run over water for a moment. Land on dry ground to reset.",
  shield: "Block a hit and recharge after 18 seconds.",
  riverGrace: "Swim against strong currents and jump higher from water.",
  holyLight: "Carry five charges of replenishing light.",
  lantern: "Illuminate nearby hidden routes and mechanisms.",
  wings: "Jump a second time and hold jump to glide.",
  shepherd: "Draw nearby items toward you.",
  bread: "Regain health between hits.",
  peace: "Slow nearby threats briefly after taking damage.",
  fireRain: "Start with three casts of Fire Rain.",
  finalGrace: "Strengthen miracle combinations on future journeys.",
};
const effects = {
  Skyward: "Hold jump for flight and chain longer air dashes.",
  "Storm Tide": "Walking on water sends lightning through nearby foes.",
  "Guiding Star": "Find and attract hidden treasure.",
  "Blazing Charge": "Run through foes with a trail of fire.",
  "Still Ascension": "Slow the world as you launch upward.",
  "Angelic Pulse": "Extend Radiant Form and pulse light around you.",
  "Stairway of Light": "Reveal a high path over the glowing steps.",
  "Living Tide": "Ride the wave longer and launch higher.",
};
const text = (tag, value) => {
  const e = document.createElement(tag);
  e.textContent = value;
  return e;
};
function item(body, name, detail, earned, icon, partner) {
  const row = document.createElement("article");
  row.className = "journal-item" + (earned ? " found" : "");
  if (icon) {
    const badge = document.createElement("canvas");
    badge.width = badge.height = 96;
    const ctx = badge.getContext("2d");
    if (partner) {
      drawEmblem(ctx, icon, 29, 29, 24);
      drawEmblem(ctx, partner, 67, 67, 24);
    } else {
      drawEmblem(ctx, icon, 48, 48, 33);
    }
    row.append(badge);
  }
  const copy = document.createElement("div");
  copy.append(text("strong", name), text("p", detail));
  row.append(copy, text("small", earned ? "✓" : "◇"));
  body.append(row);
}
function heading(body, title, number, total) {
  const label = text("h3", title);
  label.className = "journal-heading";
  label.append(text("small", number + " / " + total));
  body.append(label);
}
export function renderBlessings(body, save) {
  heading(body, "Permanent gifts", save.permanentPowers.length, JOURNEY_NODES.length);
  for (const node of JOURNEY_NODES) {
    const id = node.reward;
    item(body, POWER_LABELS[id], node.name + " · " + rewards[id], save.permanentPowers.includes(id), id);
  }
  for (const rare of [false, true]) {
    const list = Object.entries(MIRACLES).filter(([, m]) => m.rare === rare);
    const found = save.foundMiracles || [];
    heading(
      body,
      rare ? "Rare miracles" : "Temporary blessings",
      list.filter(([id]) => found.includes(id)).length,
      list.length,
    );
    for (const [id, m] of list)
      item(body, m.name, m.detail + (m.seconds ? " · " + m.seconds + "s" : ""), found.includes(id), id);
  }
  heading(body, "Combinations", save.foundCombos?.length || 0, COMBOS.length);
  for (const [name, a, b] of COMBOS) {
    const ingredients = MIRACLES[a].name + " + " + MIRACLES[b].name;
    item(body, name, ingredients + " · " + effects[name], save.foundCombos?.includes(name), a, b);
  }
}

export function renderDiscoveries(body, save) {
  body.append(
    text("p", "Your best share of secrets and collectibles in each region. Replay a region to explore new paths."),
  );
  heading(body, "Guardians overcome", save.completed.length, JOURNEY_NODES.length);
  for (const node of JOURNEY_NODES) {
    const entry = save.discoveries?.[node.id];
    const detail = entry
      ? [
          node.landmark,
          entry.secrets + " / " + entry.totalSecrets + " secrets",
          entry.collectibles + " / " + entry.totalCollectibles + " collectibles",
        ].join(" · ")
      : save.completed.includes(node.id)
        ? "Guardian defeated · Replay to track treasures"
        : node.landmark + " · Undiscovered";
    item(body, node.name, detail, save.completed.includes(node.id));
  }
}
