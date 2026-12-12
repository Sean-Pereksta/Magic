import { atlas } from '../assets/painted.js';

// The sheets have transparent gutters and uneven, tightly painted silhouettes.
// Source bounds include the outer brush strokes, independent of the hit boxes.
export const GIFTS = {
  seraphim:[7,19,156,137], sprint:[182,7,137,149], waterStride:[334,10,135,148],
  angels:[490,4,141,157], magnet:[647,10,143,151], stillness:[828,8,104,150],
  pillar:[18,164,127,153], footsteps:[169,165,143,153], breeze:[325,173,152,138],
  heavenBread:[480,187,160,117], star:[650,164,139,153], radiance:[798,163,161,153],
  lightPath:[7,330,141,137], thunder:[189,321,107,155], livingWater:[349,325,98,147],
  mantle:[477,324,162,151], seaMiracle:[641,326,155,147], chariot:[801,323,155,150],
  ascent:[3,481,155,148], parting:[161,489,158,142], creation:[324,483,152,145],
  intervention:[486,482,148,148], lantern:[675,478,88,155], finalGrace:[800,490,159,130],
};
export const SPELLS = {
  wing:[6,6,199,197], feather:[231,12,171,191], wheel:[426,11,192,189], ring:[627,4,208,203],
  crest:[1,217,207,196], spray:[216,218,191,191], gust:[417,239,209,139], bubble:[640,223,183,179],
  blaze:[1,461,208,123], flame:[224,420,177,196], bolt:[429,415,180,209], embers:[644,431,178,178],
  stone:[1,695,206,97], ribbon:[209,679,208,90], column:[422,627,200,201], gleam:[644,636,178,182],
};

const aliases = {
  sandals:'sprint', waterWalk:'waterStride', shield:'angels', holyLight:'radiance',
  riverGrace:'parting', wings:'seraphim', shepherd:'magnet', bread:'heavenBread',
  peace:'stillness', fireRain:'footsteps', wind:'breeze', water:'livingWater',
};

export function gift(c, id, x, y, size) {
  const art = atlas('miracles-gifts');
  const frame = GIFTS[aliases[id] || id];
  if (!art || !frame) return false;
  const [sx, sy, w, h] = frame, scale = size / Math.max(w, h);
  c.drawImage(art, sx, sy, w, h, x - w * scale / 2, y - h * scale / 2, w * scale, h * scale);
  return true;
}

export function spell(c, id, x, y, width, height) {
  const art = atlas('miracles-effects');
  if (!art) return false;
  const [sx, sy, w, h] = SPELLS[id];
  c.drawImage(art, sx, sy, w, h, x - width / 2, y - height / 2, width, height);
  return true;
}

export function shimmer(c, id, x, y, size, opacity, angle = 0) {
  if (opacity <= .02) return;
  c.save();
  c.translate(x, y);
  if (angle) c.rotate(angle);
  c.globalAlpha *= opacity;
  spell(c, id, 0, 0, size, size);
  c.restore();
}
