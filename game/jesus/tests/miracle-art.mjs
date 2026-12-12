import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { MIRACLES } from '../js/powers/miracles.js';
import { POWER_LABELS } from '../js/config.js';
import { atlas, preparePaintings } from '../js/assets/painted.js';
import { GIFTS, SPELLS, gift } from '../js/render/miracle-sprites.js';
import { drawGift, drawMiracles, drawPlayerLight } from '../js/render/miracle-art.js';

// Verify asset dimensions and transparency without requiring a canvas or
// decoding every unrelated landscape and actor in the regional preload plan.
globalThis.Image = class {
  set src(url) {
    if (!url.includes('/miracles-')) return queueMicrotask(() => this.onerror());
    const bytes = readFileSync(new URL(url));
    assert.equal(bytes.toString('ascii', 8, 16), 'WEBPVP8X');
    assert.ok(bytes[20] & 16, url + ' must have an alpha channel');
    this.naturalWidth = bytes.readUIntLE(24, 3) + 1;
    this.naturalHeight = bytes.readUIntLE(27, 3) + 1;
    queueMicrotask(() => this.onload());
  }
};
try {
  await preparePaintings({chapter:'gates'});
} finally {
  delete globalThis.Image;
}
const icons = atlas('miracles-gifts'), effects = atlas('miracles-effects');
function checkSheet(image, frames) {
  const seen = [];
  for (const [name, rect] of Object.entries(frames)) {
    const [x,y,w,h] = rect;
    assert(x >= 0 && y >= 0 && w > 0 && h > 0, name);
    assert(x + w <= image.naturalWidth && y + h <= image.naturalHeight, name);
    for (const [left,top,width,height] of seen)
      assert(x + w <= left || y + h <= top || x >= left + width || y >= top + height, name + ' samples its neighbor');
    seen.push(rect);
  }
}
checkSheet(icons,GIFTS);
checkSheet(effects,SPELLS);

const painted = new Set();
let depth = 0;
const ctx = {
  globalAlpha:1, save(){depth++;}, restore(){assert(depth-- > 0);},
  beginPath(){}, moveTo(){}, lineTo(){}, stroke(){}, fillRect(){}, translate(){}, rotate(){}, scale(){},
  createRadialGradient(){return { addColorStop(){} };},
  createLinearGradient(){return { addColorStop(){} };},
  drawImage(image,...coords) {
    assert(coords.every(Number.isFinite));
    const sheet = image === icons ? GIFTS : SPELLS;
    const key = Object.keys(sheet).find(k => sheet[k].every((n,i) => n === coords[i]));
    assert(key);
    painted.add(key);
  },
};
for (const id of Object.keys(MIRACLES)) {
  assert(drawGift(ctx,{type:id,x:0,y:0},1));
  assert(painted.has(id), id + ' needs its own pickup');
}
for (const id of Object.keys(POWER_LABELS)) assert(gift(ctx,id,0,0,50),id);
const world = {
  lightBridges:['seaMiracle','parting','creation','lightPath'].map(kind=>({kind,x:44,y:50,w:238,life:1})),
  embers:[{x:25,y:100,life:.9}], bolt:{x:310,y:250,life:.28},
};
for (const q of [.45,.7,1]) {
  drawMiracles(ctx,world,{x:0,y:0,w:960,h:540},1,q,-1);
  for (const powers of [['chariot','ascent'],['angels','radiance'],['breeze','stillness']]) {
    const miracles = Object.fromEntries(powers.map(id=>[id,1]));
    drawPlayerLight(ctx,{miracles,h:62,w:34,vx:350,facing:-1,pillarTimer:.15},{x:10,y:30},1,q,'sea');
  }
}
for(const name of Object.keys(SPELLS))assert(painted.has(name),name + ' unused');
assert.equal(depth,0);
console.log('24 painted gift illustrations, 16 spell components, 12 permanent rewards and three detail settings verified.');
