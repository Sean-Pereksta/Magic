// The authored rectangle is the whole lane. Keep it fixed so chunk offsets,
// camera culling and deterministic reloads never depend on a moving hitbox.
export const TRIAL_TYPES = [
  "tideRoll", "sunDisc", "thornBloom", "skyRibbon",
  "emberRain", "riftPulse", "stoneWheel", "sandArc",
];

export function trialHazard(type, x, floorY, width = 144, options = {}) {
  if (!TRIAL_TYPES.includes(type)) throw new Error("Unknown trial hazard " + type);
  return {
    type, x, y: floorY - 170, w: width, h: 170, timed: true, authored: true,
    period: 4.5, warningDuration: 1, activeDuration: 1.35, phase: 0,
    warning: false, active: false, ...options,
  };
}

// Rendering uses the same function to mark the upcoming path during windup.
export function trialBody(lane, t) {
  const { x, w } = lane, floor = lane.y + lane.h;
  const rect = (u, rise, width, height, round = false) => ({
    x: x + (lane.reverse ? 1 - u : u) * (w - width),
    y: floor - rise - height, w: width, h: height, round,
  });
  switch (lane.type) {
    case "tideRoll": return rect(t, 0, 44, 30 + 15 * Math.sin(Math.PI * t));
    case "sunDisc": return rect(t, 88 * Math.abs(Math.sin(2 * Math.PI * t)), 38, 38, true);
    case "thornBloom": {
      const spread = Math.min(1, t * 2.6, (1 - t) * 4);
      return rect(.5, 0, 24 + (w - 24) * spread, 12 + 30 * spread);
    }
    // Feet on the floor clear even the lowest point of the ribbon.
    case "skyRibbon": return rect(.5, 120 - 48 * Math.sin(Math.PI * t), w, 18);
    case "emberRain": {
      const beat = Math.min(2, Math.floor(3 * t)), fall = 3 * t - beat;
      return rect(beat / 2, 138 * (1 - Math.min(1, fall * fall * 1.35)), 32, 32, true);
    }
    case "riftPulse": return rect(.5, 0, 38, 12 + 154 * Math.min(1, t * 4, (1 - t) * 3));
    case "stoneWheel": return rect(1 - Math.abs(2 * t - 1), 0, 48, 48, true);
    case "sandArc": return rect(t, 520 * t * (1 - t), 36, 36, true);
  }
}

export function trialContact(body, player) {
  if (!body) return false;
  if (!body.round) return player.x < body.x + body.w && player.x + player.w > body.x &&
    player.y < body.y + body.h && player.y + player.h > body.y;
  const r = body.w / 2, cx = body.x + r, cy = body.y + r;
  const dx = Math.max(player.x - cx, 0, cx - player.x - player.w);
  const dy = Math.max(player.y - cy, 0, cy - player.y - player.h);
  return dx * dx + dy * dy < r * r;
}
