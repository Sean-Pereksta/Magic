import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { preparePaintings, atlas } from '../js/assets/painted.js';
import { JOURNEY_NODES } from '../js/world/journey.js';
import { HORIZONS, EDGES, paintHorizon } from '../js/render/landmarks.js';
import { destination } from '../js/render/vistas.js';

// Check the native plate dimensions used by the canvas crops, loading only
// this set of paintings through the same path as the world map.
globalThis.Image = class {
  set src(url) {
    if (!url.includes('/landscapes-')) return queueMicrotask(() => this.onerror());
    const b = readFileSync(new URL(url));
    assert.equal(b.toString('ascii',8,12),'WEBP');
    if (url.endsWith('edge.webp')) {
      assert.equal(b.toString('ascii',12,16),'VP8X');
      assert(b[20] & 16, 'foreground foliage needs an alpha channel');
      this.naturalWidth = b.readUIntLE(24,3)+1;
      this.naturalHeight = b.readUIntLE(27,3)+1;
    } else {
      assert.equal(b.toString('ascii',12,16),'VP8 ');
      this.naturalWidth = b.readUInt16LE(26) & 0x3fff;
      this.naturalHeight = b.readUInt16LE(28) & 0x3fff;
    }
    queueMicrotask(() => this.onload());
  }
};
try {
  await preparePaintings();
} finally {
  delete globalThis.Image;
}

const used=[];
const edges=atlas('landscapes-edge');
function check(image,x,y,w,h){
  assert(x>=0 && y>=0 && w>0 && h>0);
  assert(x+w<=image.naturalWidth && y+h<=image.naturalHeight);
  for(const box of used) if(box.image===image){
    assert(x+w<box.x || box.x+box.w<x || y+h<box.y || box.y+box.h<y,'sprite gutter');
  }
  used.push({image,x,y,w,h});
}
for(const {id} of JOURNEY_NODES) {
  const [n,top,bottom]=HORIZONS[id];
  const image=atlas('landscapes-'+n);
  check(image,4,top,image.naturalWidth-8,bottom-top);
  check(edges,...EDGES[id]);

  for(const [w,h] of [[180,180],[720,340],[960,540]]) {
    for(const [x,y] of [[0,-810],[30500,34],[63040,650]]) {
      const focus=destination({x,y,w,h},{width:64000});
      const plate=paintHorizon({drawImage(){}},id,w,h,focus.x,focus.y,focus.size/h);
      assert(plate.left<=0 && plate.upper<=0);
      assert(plate.left+plate.width>=w-.001 && plate.upper+plate.height>=h-.001);
      assert(plate.x>0 && plate.x<w && plate.y>0 && plate.y<h,id+' focus');
    }
  }
}
console.log('Twelve panorama crops and foreground paintings stay in bounds through map and gameplay camera extremes.');
