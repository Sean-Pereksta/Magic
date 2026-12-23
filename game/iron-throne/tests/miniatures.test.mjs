import test from 'node:test';
import assert from 'node:assert/strict';
import { leadUnit, dyeCloth, markerWidth } from '../miniatures.mjs';
import { UNITS } from '../data.mjs';

test('each recruitable troop can lead its army on the board',()=>{
  for(const u of Object.keys(UNITS))assert.equal(leadUnit({[u]:1}),u);
  assert.equal(leadUnit({levy:20,archer:6,cavalry:2}),'levy');
  assert.equal(leadUnit({levy:6,trebuchet:1}),'trebuchet');
  assert.equal(leadUnit({levy:12,trebuchet:1}),'levy');
});

test('dyeing cloth keeps gold rims, skin, steel and transparent areas intact',()=>{
  const original=[182,137,52,255, 154,163,171,255, 180,120,95,255, 9,21,129,0];
  const pixels=new Uint8ClampedArray([...original,12,31,112,245,25,52,150,255]);
  dyeCloth(pixels,[170,32,41]);
  assert.deepEqual([...pixels.slice(0,original.length)],original);
  const [r,g,b,a,bright]=pixels.slice(original.length);
  assert.ok(r>b&&r>g&&bright>r);
  assert.equal(a,245);
});

test('front plaques expand for large stacks while a single scout keeps the standard width',()=>{
  assert.equal(markerWidth(1),markerWidth(24));
  assert.ok(markerWidth(1234)>markerWidth(123)&&markerWidth(123)>markerWidth(24));
});
