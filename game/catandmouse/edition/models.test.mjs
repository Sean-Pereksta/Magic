import test from 'node:test';
import assert from 'node:assert/strict';
import { Scene } from './three.module.js';
import { ModelBatch } from './models.mjs';
import { ENEMIES, TOWERS } from './battlefield.mjs';
import { TROOPS } from './settlements.mjs';
import { WALL_DIRECTIONS } from './walls.mjs';

const models = [
  ['building', TOWERS], ['enemy', ENEMIES], ['ally', TROOPS],
  ['cheese', { cheese: true }], ['mouse', { mouse: true }],
];

test('every hunt model produces valid instance transforms, even while hurt or falling', () => {
  const scene = new Scene();
  const batch = new ModelBatch(scene);
  for (const low of [false, true]) {
    batch.begin(3600, low, low);
    for (const [kind, entries] of models) {
      for (const type of Object.keys(entries)) {
        const entity = {
          id: type, type, x: 6, y: 12, vx: 2, vy: 1, hp: 2, maxHp: 10,
          level: 5, branch: 'burst', windupUntil: 3900, lastHitAt: 3550, lastAttackAt: 3500,
        };
        batch.draw(entity, kind, { dead: .6, links: WALL_DIRECTIONS });
        if (kind === 'building') batch.draw(entity, kind, { ghost: 'invalid' });
      }
    }
    batch.end();
    assert.ok(scene.children.length > 0 && scene.children.length < 25, 'batch by shape and material');
    for (const mesh of scene.children) {
      assert.ok(mesh.isInstancedMesh);
      assert.ok(mesh.instanceMatrix.array.every(Number.isFinite));
      assert.ok(mesh.instanceColor.array.every(Number.isFinite));
    }
  }
  batch.begin(3700);
  batch.end();
  assert.ok(scene.children.every(mesh => !mesh.visible));
  batch.dispose();
  assert.equal(scene.children.length, 0);
});

test('animated crowds grow their buffers and keep per-instance origins', () => {
  const scene = new Scene();
  const batch = new ModelBatch(scene);
  batch.begin(1000);
  for (let i=0; i<110; i++) batch.draw({ id:String(i), type:'rat', x:i, y:1, vx:2 }, 'enemy');
  batch.end();
  const shadows = scene.children.find(m => m.geometry.type === 'CircleGeometry');
  assert.equal(shadows.count, 110);
  for (let i=0; i<110; i++) assert.equal(shadows.instanceMatrix.array[16*i+12], i);
  batch.dispose();
});
