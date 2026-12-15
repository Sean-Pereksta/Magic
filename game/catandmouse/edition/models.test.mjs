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

test('climbing trades grips against opposite feet, pulls over the lip and compresses on landing', () => {
  const batch = new ModelBatch(new Scene());
  function pose(climbPhase, climbProgress, reduced = false) {
    // Hold time, velocity and world position constant. Only the traversal
    // phase should change these model-space joint positions.
    batch.begin(1660, reduced);
    batch.draw({id:'p', vx:2, climbPhase, climbProgress}, 'mouse');
    batch.end();
    const balls = batch.pool.get('ball');
    const paws = [], feet = [];
    for (let i=0; i<balls.count; i++) {
      const m=balls.instanceMatrix.array.subarray(i*16,i*16+16);
      assert.ok(m.every(Number.isFinite));
      const w = Math.hypot(m[0],m[1],m[2])/1.06;
      if (Math.abs(w-.122)<1e-5) paws.push(m[13]);
      if (Math.abs(w-.216)<1e-5) feet.push(m[13]);
    }
    const face = batch.pool.get('face').instanceMatrix.array;
    return {paws,feet,headX:face[12],headY:face[13]};
  }
  const top = pose('top',1);
  assert.equal(batch.pool.get('shade').count,1);
  const first = pose('up',.18), next = pose('up',.47);
  assert.equal(batch.pool.get('shade').count,0);
  assert.ok(first.paws[1]>first.paws[0]+.1 && first.feet[0]>first.feet[1]+.1);
  assert.ok(next.paws[0]>next.paws[1]+.1 && next.feet[1]>next.feet[0]+.1);
  assert.ok(pose('up',.76).headX>first.headX+.15);
  assert.ok(pose('land',.36).headY<top.headY-.1);
  assert.deepEqual(pose('up',1),top);
  assert.deepEqual(pose('down',.5,true),pose('up',.25,true));
  batch.dispose();
});

test('foreground cutaways stay multicolored alongside solid-tint placement previews', () => {
  const batch = new ModelBatch(new Scene());
  const wall = {id:'wall',type:'wall'};
  batch.begin(1000);
  batch.draw(wall,'building',{occluded:true});
  const boxes = batch.pool.get('ghost-block');
  const n = boxes.count;
  assert.ok(boxes.material.transparent && n>1);
  const colors = boxes.instanceColor.array;
  assert.ok(colors.subarray(3,n*3).some((v,i)=>v!==colors[i%3]));
  batch.draw(wall,'building',{ghost:true});
  assert.ok(boxes.instanceColor.array.subarray(n*3,boxes.count*3).every((v,i)=>v===boxes.instanceColor.array[n*3+i%3]));
  batch.dispose();
});
