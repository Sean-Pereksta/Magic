const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
function setup(seed='CITY'){
 const c=require('./performance-harness.cjs').loadEngine();
 vm.runInContext(fs.readFileSync(__dirname+'/../human-cities.js','utf8'),c);
 return {c,w:new c.ATSWorld(seed)};
}
test('human city hints do not stream chunks, while districts, central avenues and rescue blocks are accessible',()=>{
 for(const seed of ['CITY','A','C','TEST']){
  const {w,c}=setup(seed),hint=c.ATSHumanCities.nearest(w,4992,384);
  assert.equal(hint.id,'site:6,0');assert.equal(w.chunks.size,0);
  w.ensure(4992,384,920);
  const s=w.sites.get(hint.id),objects=s.objects.map(id=>w.objects.get(id));
  assert.ok(s.city&&objects.length>=20);
  assert.equal(objects.filter(o=>o.type==='cage').reduce((n,o)=>n+o.count,0),s.count);
  for(const p of [...s.districts,...s.entries])assert.equal(w.blocked(p.x,p.y,13),false);
  for(let d=-360;d<=360;d+=15){
   assert.equal(w.blocked(s.x+d,s.y,14),false);assert.equal(w.blocked(s.x,s.y+d,14),false);
  }
  for(const o of objects)assert.ok(!w.terrain(o.x,o.y).water);
 }
});
test('city damage and response state survive eviction and save restoration',()=>{
 const {w,c}=setup();w.ensure(4992,384,850);const s=w.sites.get('site:6,0');
 const id=s.objects[0];w.objects.get(id).hp=11;s.cityResponse={stage:2,remaining:4};
 w.trimDistant(-9000,0,[],100,200);assert.equal(w.chunks.size,0);
 const loaded=c.ATSWorld.fromJSON(JSON.parse(JSON.stringify(w.serialize())));loaded.ensure(4992,384,850);
 assert.equal(loaded.objects.get(id).hp,11);assert.equal(loaded.sites.get(s.id).cityResponse.remaining,4);
 assert.equal(loaded.sites.get(s.id).objects.length,s.objects.length);
});
test('legacy explored parcels remain intact and adjacent generation order is deterministic',()=>{
 const c=require('./performance-harness.cjs').loadEngine(),w=new c.ATSWorld('OLD');w.ensure(4992,384,0);
 const old=w.sites.get('site:6,0');
 vm.runInContext(fs.readFileSync(__dirname+'/../human-cities.js','utf8'),c);
 assert.equal(w._sitePlan(6,0)?.id,old?.id);assert.ok(!w._sitePlan(6,0)?.city);
 const a=setup().w,b=setup().w;
 a.ensure(4992,384,850);b.ensure(5760,384,0);b.ensure(4992,384,850);
 assert.deepEqual([...a.sites.keys()].sort(),[...b.sites.keys()].sort());
 assert.deepEqual([...a.sites.get('site:6,0').objects],[...b.sites.get('site:6,0').objects]);
});
