import { endlessMeters, formatMeters, ENDLESS_UPGRADES } from "../world/endless-run.js";
import { DIFFICULTIES } from "../world/journey.js";
import { MIRACLES, activeCombos } from "../powers/miracles.js";
import { drawEmblem } from "./miracle-art.js";

const byId = id => document.getElementById(id);
export const formatTime = seconds => {
  const n = Math.max(0,Math.floor(Number(seconds)||0));
  return Math.floor(n/60) + ":" + String(n%60).padStart(2,"0");
};

// Keep the live readout small. The pause screen lists every active effect.
export function activeEffects(player) {
  const effects = [];
  for (const [id,value] of Object.entries(player.miracles || {})) {
    const power = MIRACLES[id];
    if (power && value > 0) effects.push({
      name:power.name, icon:id, rare:power.rare,
      amount:power.charges ? "×" + value : Math.ceil(value) + "s",
    });
  }
  for (const [id,name,icon] of [["water","Water","livingWater"],["wind","Wind","breeze"]]) {
    const value = player.boosts?.[id];
    if (value > 0) effects.push({name,icon,amount:Math.ceil(value) + "s"});
  }
  const rain = player.powers.fireRain;
  if (rain > 0) effects.push({name:"Fire Rain",icon:"footsteps",amount:"×" + rain});
  return effects;
}

function drawEffects(status, effects, combos) {
  status.replaceChildren();
  const label = effects.map(e => e.name + " " + e.amount).concat(combos);
  status.setAttribute("aria-label", label.join(", "));
  for (const effect of effects.slice(-3)) {
    const badge = document.createElement("span");
    const icon = document.createElement("canvas");
    icon.width = icon.height = 64;
    drawEmblem(icon.getContext("2d"), effect.icon, 32, 32, 23, 0);
    badge.classList.toggle("rare", Boolean(effect.rare));
    badge.append(icon, effect.amount);
    status.append(badge);
  }
  if (effects.length > 3) status.append("+" + (effects.length - 3));
  if (combos.length) {
    const combo = document.createElement("b");
    combo.textContent = "✦ " + combos.at(-1);
    status.append(combo);
  }
}

function pauseDetails(game, effects, combos) {
  const mode = game.mode === "endless" ? "Endless" : DIFFICULTIES[game.difficulty]?.name;
  byId("pauseLocation").textContent = [game.journeyNode?.name, mode, formatTime(game.runStats.time)].filter(Boolean).join(" · ");
  const entries = effects.map(e => e.name + " " + e.amount);
  if (game.mode === "endless") {
    for (const [id,owned] of Object.entries(game.endlessRun.upgrades || {})) {
      if (owned && ENDLESS_UPGRADES[id]) entries.push(ENDLESS_UPGRADES[id].name);
    }
  }
  const powers = byId("pausePowers");
  powers.hidden = !entries.length && !combos.length;
  powers.textContent = entries.concat(combos.map(combo => "✦ " + combo)).join("  ·  ");
  byId("restartBtn").textContent = game.mode === "endless" ? "Restart run" : game.difficulty === "oneLife" ? "Restart One Life" : "Restart region";
}

function updateCheckpoints(world, hud) {
  if (!world.checkpoints?.length || !world.width) return;
  const key = world.checkpoints.map(c => (c.x / world.width) + (c.activated ? "*" : "")).join(",");
  if (key === hud.checkpoints) return;
  hud.checkpoints = key;
  const marks = byId("checkpointMarks");
  marks.replaceChildren();
  let lit = 0;
  for (const shrine of world.checkpoints) {
    const mark = document.createElement("i");
    mark.style.left = Math.min(100, Math.max(0, shrine.x / world.width * 100)) + "%";
    mark.classList.toggle("lit", shrine.activated);
    if (shrine.activated) lit++;
    marks.append(mark);
  }
  byId("progressTrack").setAttribute("aria-label", "Region progress, " + lit + " of " + world.checkpoints.length + " checkpoints lit");
}

export class HUD {
  constructor(assets) {
    this.assets = assets;
    this.bannerTime = 0;
    this.lastHearts = "";
    this.lastEffects = "";
    this.updateTimer = 0;
  }
  showBanner(title,detail="",duration=2.5) {
    const element = byId("banner");
    element.querySelector("strong").textContent = title;
    element.querySelector("span").textContent = detail;
    this.bannerTime = duration;
    element.classList.add("visible");
  }
  update(game,dt) {
    if (this.bannerTime > 0) {
      this.bannerTime -= dt;
      if (this.bannerTime <= 0) byId("banner").classList.remove("visible");
    }
    this.updateTimer -= dt;
    const changed = game.screen !== this.lastScreen || game.mode !== this.lastMode;
    this.lastMode = game.mode;
    if (!changed && (this.updateTimer > 0 || game.screen !== "playing")) return;
    this.lastScreen = game.screen;
    this.updateTimer = .08;

    const p = game.player;
    const key = p.hearts + "/" + p.maxHearts;
    if (key !== this.lastHearts) {
      this.lastHearts = key;
      const hearts = byId("hearts");
      hearts.replaceChildren();
      for (let i=0; i<p.maxHearts; i++) {
        const img = new Image();
        img.src = this.assets.getURL(i < p.hearts ? "ui-heart-full" : "ui-heart-empty");
        img.alt = "";
        hearts.append(img);
      }
      hearts.setAttribute("aria-label", p.hearts + " of " + p.maxHearts + " hearts");
    }
    byId("faithCount").textContent = "✦ " + (game.runStats?.collectibles || 0);
    const world = game.world;
    const section = world.chunkPlan?.[world.streaming?.playerChunk ?? Math.floor((p.x+p.w/2)/world.chunkWidth)];
    const region = byId("regionText");
    region.textContent = section?.signature ? section.name : section?.district
      || (section?.rhythm === "precision" ? section.name : world.regionName || world.name || "");
    const endless = game.mode === "endless";
    byId("endlessDistance").hidden = !endless;
    if (endless) byId("endlessMeters").textContent = formatMeters(endlessMeters(game.endlessRun));
    const progress = world.bossArena ? 100 : Math.min(100,Math.max(0,Math.floor((world.furthestX||p.x)/world.width*100)));
    byId("progressFill").style.width = progress + "%";
    byId("progressTrack").setAttribute("aria-valuenow",progress);
    byId("progressTrack").hidden = region.hidden = !!world.bossArena;
    if (game.screen === "playing" && !world.bossArena) updateCheckpoints(world, this);

    const light = Number(p.powers.holyLight)||0, rain = Number(p.powers.fireRain)||0;
    const ability = byId("abilityBtn");
    ability.hidden = light + rain <= 0;
    byId("abilityCount").textContent = rain || light;
    ability.dataset.power = rain > 0 ? "fire" : "light";
    ability.setAttribute("aria-label", "Cast " + (rain > 0 ? "Fire Rain" : "Holy Light") + ", " + (rain || light) + " charges");

    const status = byId("pickupStatus"), effects = activeEffects(p), combos = activeCombos(p);
    status.hidden = game.screen !== "playing" || !effects.length;
    if (!status.hidden) {
      const effectKey = effects.map(e => e.name + e.amount).join(",") + combos.join(",");
      if (this.lastEffects !== effectKey) {
        drawEffects(status, effects, combos);
        this.lastEffects = effectKey;
      }
      byId("rotateHint").hidden = true;
    }
    if (game.screen === "paused") pauseDetails(game, effects, combos);

    const boss = game.bossController.boss;
    byId("bossHud").classList.toggle("hidden", !boss || game.screen !== "playing");
    if (boss) {
      byId("bossName").textContent = boss.definition.name;
      byId("bossFill").style.width = boss.health / boss.maxHealth * 100 + "%";
      byId("bossHint").textContent = boss.state === "VULNERABLE" ? "Now — stomp or use light"
        : boss.state === "TELL" ? boss.currentAttack?.hint || "Watch the warning" : boss.phase?.name || "";
    }
  }
}
