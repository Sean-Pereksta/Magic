import { test } from 'node:test';
import assert from 'node:assert/strict';
import { flightMouse } from '../loader.mjs';

function fixture() {
  const doc = new EventTarget();
  const canvas = {};
  const mouse = flightMouse(canvas, doc);
  const change = value => {
    doc.pointerLockElement = value;
    doc.dispatchEvent(new Event('pointerlockchange'));
  };
  doc.exitPointerLock = () => change(null);
  return {doc, canvas, mouse, change};
}

test('Capture only on a deliberate gesture and observe Escape even without keydown', () => {
  const {canvas, mouse, change} = fixture();
  let count = 0;
  canvas.requestPointerLock = () => { count++; change(canvas); };
  assert.equal(mouse.state(), 'free');
  assert.equal(count, 0);
  mouse.capture();
  mouse.capture();
  assert.equal(count, 1);
  assert.equal(mouse.state(), 'locked');
  change(null);
  assert.equal(mouse.state(), 'released');
  mouse.release();
  assert.equal(mouse.state(), 'free');
  mouse.capture();
  assert.equal(count, 2);
  assert.equal(mouse.state(), 'locked');
  mouse.release();
  assert.equal(mouse.state(), 'free');
});

test('Cancelled loading releases a late lock without grabbing the launch screen', () => {
  const {canvas, doc, mouse, change} = fixture();
  canvas.requestPointerLock = () => {};
  mouse.capture();
  assert.equal(mouse.state(), 'pending');
  mouse.release();
  change(canvas);
  assert.equal(doc.pointerLockElement, null);
  assert.equal(mouse.state(), 'free');
});

test('Missing, blocked and rejected pointer capture all leave edge turning available', async () => {
  const {canvas, doc, mouse} = fixture();
  for (const request of [undefined, () => { throw Error('denied'); },
    () => Promise.reject(Error('denied')),
    () => { doc.dispatchEvent(new Event('pointerlockerror')); }]) {
    canvas.requestPointerLock = request;
    mouse.capture();
    await Promise.resolve();
    assert.equal(mouse.state(), 'fallback');
    mouse.release();
  }
});

test('A late rejection from one flight cannot undo the next request', async () => {
  const {canvas, mouse, change} = fixture();
  let fail;
  canvas.requestPointerLock = () => new Promise((_,reject)=>{fail = reject;});
  mouse.capture();
  mouse.release();
  canvas.requestPointerLock = () => {};
  mouse.capture();
  fail(Error('cancelled'));
  await Promise.resolve();
  assert.equal(mouse.state(), 'pending');
  change(canvas);
  assert.equal(mouse.state(), 'locked');
});
