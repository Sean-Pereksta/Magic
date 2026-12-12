// Each value in player.miracles is either remaining seconds or an integer
// reserve. Recollecting a blessing refreshes it instead of stacking modifiers.
const timed = (name, seconds, art, detail, rare=false) => ({name, seconds, art, detail, rare});
const charged = (name, charges, art, detail, rare=false) => ({name, charges, art, detail, rare});

export const MIRACLES = Object.freeze({
  seraphim: timed("Wings of the Seraphim", 20, "ability-wings", "Two extra air jumps · Hold jump to glide"),
  sprint: timed("Heavenly Sprint", 15, "ability-sandals", "Run faster on a trail of gold"),
  waterStride: timed("Walking on Water", 30, "fish", "Run over waves · Hold down to dive"),
  angels: charged("Shield of Angels", 3, "ability-shield", "Three orbs absorb three strikes"),
  magnet: timed("Divine Magnet", 30, "faith-light", "Draw nearby faith and treasures"),
  stillness: timed("Time of Peace", 12, "checkpoint-lantern", "Slows enemies and mechanisms"),
  pillar: charged("Pillar of Light", 3, "ability-holy-light", "Jump again in midair to launch · 3 uses"),
  footsteps: timed("Burning Footsteps", 20, "ability-fire-rain", "Leave flames that clear enemies"),
  breeze: timed("Blessed Wind", 20, "ability-sandals", "Longer jumps and repeat air dashes"),
  heavenBread: timed("Bread of Heaven", 30, "bread", "Heal instantly and regenerate"),
  star: timed("Star of Bethlehem", 45, "sun-relic", "Follow the stars to hidden treasure"),
  radiance: timed("Radiant Form", 10, "ability-holy-light", "Pass safely through foes and hazards"),
  lightPath: timed("Path of Light", 15, "checkpoint-shrine", "Steps of light span gaps ahead"),
  thunder: charged("Heavenly Thunder", 5, "ability-fire-rain", "Five bolts seek nearby enemies"),
  livingWater: timed("Living Water", 30, "fish", "Touch water to refresh aerial moves"),
  mantle: charged("Mantle of Grace", 1, "ability-shield", "Rescue from one fatal fall"),
  seaMiracle: timed("Miracle of the Sea", 14, "fish", "Ride a wave · Jump for a high launch", true),
  chariot: timed("Chariot of Fire", 12, "ability-fire-rain", "Rush safely through enemies", true),
  ascent: timed("Heavenly Ascent", 12, "ability-wings", "Hold jump to rise · Hold down to descend", true),
  parting: timed("Parting of the Waters", 18, "scroll", "Find treasures along the exposed riverbed", true),
  creation: timed("Light of Creation", 18, "checkpoint-shrine", "Rebuild broken paths and restore bridges", true),
  intervention: charged("Divine Intervention", 1, "sun-relic", "Return to safety with full health after a fall", true),
});

export const COMBOS = [
  ["Skyward", "seraphim", "sprint"],
  ["Storm Tide", "waterStride", "thunder"],
  ["Guiding Star", "magnet", "star"],
  ["Blazing Charge", "footsteps", "sprint"],
  ["Still Ascension", "stillness", "pillar"],
  ["Angelic Pulse", "angels", "radiance"],
  ["Stairway of Light", "lightPath", "seraphim"],
  ["Living Tide", "livingWater", "seaMiracle"],
];

export function activeCombos(player) {
  const m = player.miracles || {};
  const active = id => m[id] > 0 || (id === "seraphim" && player.powers?.wings)
    || (id === "waterStride" && player.powers?.waterWalk && (player.waterRun || 0) < 1.5);
  return COMBOS.filter(([,a,b]) => active(a) && active(b)).map(([name]) => name);
}

export function cleanMiracles(saved) {
  const result = {};
  for (const [id, power] of Object.entries(MIRACLES)) {
    if (!Number.isFinite(saved?.[id]) || saved[id] <= 0) continue;
    const value = power.charges ? Math.floor(saved[id]) : saved[id];
    const max = id === "seaMiracle" ? 22 : id === "radiance" ? 15 : power.charges || power.seconds;
    if (value > 0) result[id] = Math.min(max, value);
  }
  return result;
}

export function grantMiracle(player, id) {
  if (!Object.hasOwn(MIRACLES, id)) return false;
  const power = MIRACLES[id], m = player.miracles ||= {};
  if (id === "seraphim" && !m.seraphim) player.extraJumps = (player.extraJumps || 0) + 2;
  if (id === "heavenBread" && player.hearts > 0) {
    player.hearts = Math.min(player.maxHearts, player.hearts + (player.limitedHealing ? 1 : 2));
    player.heavenBreadClock = 0;
  }
  // These pairings extend their timed effect only once, whichever arrives first.
  m[id] = power.charges || power.seconds;
  if ((id === "angels" || id === "radiance") && m.angels && m.radiance) m.radiance = 15;
  if ((id === "livingWater" || id === "seaMiracle") && m.livingWater && m.seaMiracle) m.seaMiracle = 22;
  if (id === "seaMiracle") player.waveHeight = null;
  return true;
}

// Run the threat clock separately from input, player physics and blessing time.
// Sampling the world on one clock keeps collision and warning frames aligned.
export function threatTimeScale(player) {
  if (player.miracles?.stillness > 0) return player.miracles.pillar || player.pillarTimer > 0 ? .24 : .46;
  return player.peaceTimer > 0 ? .58 : 1;
}

export function rescueFall(player, world) {
  const m = player.miracles;
  const id = m?.mantle ? "mantle" : m?.intervention ? "intervention" : null;
  if (!id || !player.lastSafe || player.hearts <= 0) return false;
  delete m[id];
  if (id === "intervention") player.hearts = player.maxHearts;
  const {x,y} = player.lastSafe;
  Object.assign(player, {
    x, y, previousX:x, previousY:y, vx:0, vy:0, invulnerable:2, dashTimer:0, jumpBuffer:0,
    airDashUsed:false, onGround:false, groundId:null, vine:null, swimming:false, waveHeight:null,
    state:"recover", animTime:0, hurtTimer:0, dropTimer:0,
  });
  if (world.effects && world.effects.length < 72) world.effects.push({
    type:"fx-shield-pulse", x:x+player.w/2, y:y+player.h/2, scale:1.2, time:0, duration:.8,
  });
  return true;
}
