import { atlas } from "../assets/painted.js";
import { BOUNDS, CELL } from "./foe-frames.js";
import { CHAPTER_ENEMIES } from "./chapter-enemies.js";
import { JOURNEY_NODES } from "../world/journey.js";

// The first six atlases each cover two regions. The remaining four cover
// roaming support enemies and every type that can be loaded from old saves.
const roster = new Map();
for (const {id, index} of JOURNEY_NODES) {
  CHAPTER_ENEMIES[id].forEach(({name}, slot) =>
    roster.set(name, [1 + Math.floor(index / 2), index % 2 * 3 + slot]));
}
[
  "wanderer", "hound", "legionary", "shield-bearer", "javelin", "temple-guard",
  "zealot", "stone-guardian", "imp", "brim-hound", "fire-skull", "wraith",
  "cave-bat", "vulture", "leaping-scorpion", "tempest-sentinel", "briar-sower", "sand-caller",
  "relay-guard", "crag-keeper", "echo-priest", "storm-oracle",
].forEach((type, index) => roster.set(type, [7 + Math.floor(index / 6), index % 6]));

export function enemyRow(enemy) {
  return roster.get(enemy.lineage?.name) || roster.get(enemy.type) || roster.get(enemy.spriteType);
}

const wingBeat = [3, 0, 1, 2, 1, 0];
const stride = [0, 1, 0, 2];
const attacks = new Set(["hurt", "recover", "ambush", "dead"]);
function poseFor(enemy, state, time, flier) {
  if (enemy.dead || attacks.has(enemy.aiState) || state === "hurt" || state === "death") return 2;
  if (enemy.aiState === "tell") return enemy.telegraph?.progress < .18 ? 0 : 2;
  if (enemy.aiState === "attack" || state === "attack") return 3;
  if (flier) return wingBeat[Math.floor(time * 13) % wingBeat.length];
  if (state !== "move" || Math.abs(enemy.vx || 0) < 1) return 0;
  return stride[Math.floor(time * Math.min(11, 5 + Math.abs(enemy.vx) / 34)) % stride.length];
}

// Registration is measured once from the resting silhouette. Re-fitting the
// collider to each new pose would make a crouch grow and a lunge shrink.
export function drawFoe(ctx, enemy, point, state, time, reducedMotion) {
  const row = enemyRow(enemy);
  if (!row) return false;
  const [sheet, slot] = row, image = atlas("foes-" + sheet);
  if (!image) return false;
  const flier = enemy.type === "vulture" || enemy.type === "cave-bat";
  const clock = reducedMotion ? 0 : enemy.animTime ?? time;
  const pose = poseFor(enemy, state, clock, flier);
  const frames = BOUNDS[sheet - 1][slot], [width, height] = frames[0];
  const factor = Math.min(enemy.h * 1.20 / height, enemy.w * 1.52 / width);
  const scale = factor * (enemy.miniGuardian ? 1.13 : 1);
  const facing = Math.sign(enemy.facing || enemy.patrol || 1);
  const fall = enemy.dead ? 1 - Math.max(0, Math.min(1, (enemy.fade ?? .6) / .6)) : 0;
  const recoil = !reducedMotion && enemy.aiState === "hurt" ? Math.max(0, 1 - clock * 6) : 0;
  const baseline = point.y + enemy.h;
  // Align the body of a flying creature, not the tips of its extended wings.
  const y = flier ? point.y + enemy.h / 2 + frames[pose][1] * scale / 2 : baseline;
  ctx.save();
  ctx.translate(point.x + enemy.w / 2 - facing * recoil * 4, y);
  ctx.scale(-facing, 1);
  if (fall || recoil) ctx.rotate(-recoil * .18 - (reducedMotion ? 0 : fall * 1.15));
  ctx.globalAlpha = (1 - fall) * (enemy.flash > 0 ? .68 : 1);
  ctx.drawImage(image, pose * CELL, slot * CELL, CELL, CELL,
    -CELL * scale / 2, -(CELL - 5) * scale, CELL * scale, CELL * scale);
  ctx.restore();
  return true;
}

// Winged seal from the last support sheet marks the three champions.
export function drawCrown(ctx, x, y, time) {
  const image = atlas("foes-10");
  if (!image) return false;
  const pose = wingBeat[Math.floor(time * 8) % wingBeat.length];
  ctx.drawImage(image, pose * CELL, 5 * CELL, CELL, CELL, x - 17, y - 29, 34, 34);
  return true;
}
