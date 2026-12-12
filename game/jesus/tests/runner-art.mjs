import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { ASSET_CATALOG, sampleFrame } from '../js/assets/asset-manager.js';
import { preparePaintings } from '../js/assets/painted.js';
import { drawRunner } from '../js/render/runner-art.js';

const character = { w:34, h:62, facing:1 };
const point = { x:240, y:110 };
assert.equal(drawRunner(null, character, 'run', point, 0, 1), false);
globalThis.Image = class {
  set src(url) {
    if (!url.includes('/runner-')) return queueMicrotask(() => this.onerror());
    const bytes = readFileSync(new URL(url));
    assert.equal(bytes.toString('ascii', 8, 16), 'WEBPVP8X');
    assert.ok(bytes[20] & 16, url + ' must have an alpha channel');
    this.naturalWidth = bytes.readUIntLE(24, 3) + 1;
    this.naturalHeight = bytes.readUIntLE(27, 3) + 1;
    queueMicrotask(() => this.onload());
  }
};
try {
  await preparePaintings({chapter:"countryside"});
} finally {
  delete globalThis.Image;
}

let pending = false, draws = 0;
const ctx = {
  save() { assert(!pending); pending = true; },
  restore() { assert(pending); pending = false; },
  translate(x, y) {
    assert.equal(x, point.x + character.w * .5);
    assert.equal(y, point.y + character.h);
  },
  scale(x, y) {
    assert.equal(x, y * character.facing);
    assert.equal(y, character.h / 136);
  },
  drawImage(img, sx, sy, sw, sh, x, y, w, h) {
    assert.equal(this.globalAlpha, .75);
    assert(sx >= 0 && sy >= 0 && sx + sw <= img.naturalWidth && sy + sh <= img.naturalHeight);
    assert(sw >= 28 && sh >= 28, 'runner must stay visible');
    assert.equal(y + h, 0, 'feet must remain on the baseline');
    assert(w >= 42 && h >= 40);
    draws++;
  },
};
const clips = Object.keys(ASSET_CATALOG).filter(id => id.startsWith('player.jesus.'));
assert.equal(clips.length, 24);
for (const id of clips) {
  const action = id.slice('player.jesus.'.length);
  const meta = ASSET_CATALOG[id];
  const clip = meta.animations[meta.defaultAnimation];
  let ms = 0;
  for (const [frame, duration] of clip.frames) {
    const t = (ms + duration / 2) / 1000;
    assert.equal(sampleFrame(meta, t).index, frame);
    for (const facing of [1, -1]) {
      character.facing = facing;
      assert(drawRunner(ctx, character, action, point, t, .75), action + ' frame ' + frame);
      assert(!pending);
    }
    ms += duration;
  }
}
assert.equal(draws, 304);
console.log('All 24 runner clips cover 152 timed frames, both directions, matching baselines and visible art.');
