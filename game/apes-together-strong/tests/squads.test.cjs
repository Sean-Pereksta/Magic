'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();vm.runInContext(fs.readFileSync(path.join(__dirname,'../squads.js'),'utf8'),c);
 return {c,g:new c.ATSGame('FIELD'),q:c.ATSSquads};
}
test('reverse box and tap select only the intended field apes',()=>{
 const {q}=setup(),units=[{id:1,x:20,y:20},{id:2,x:25,y:25},{id:3,x:60,y:60}];
 assert.deepEqual([...q.picked(units,a=>a,{x:40,y:40},{x:10,y:10})],[1,2]);
 assert.deepEqual([...q.picked(units,a=>a,units[1],units[1])],[2]);
});
test('same-species squads retain distinct routes, formation slots and saved membership',()=>{
 const {c,g,q}=setup(),s=g.siege;
 const [a,b,d]=[1,2,3].map(i=>g.makeApe(i*10,0,'follow'));b.species=d.species=a.species;
 s.squads=[[a.id,b.id],[d.id],[],[]];s.selectUnits(s.squads[0]);
 assert.ok(q.march(s,{x:240,y:100},'Line'));
 assert.notDeepEqual(a.armyOrder.offset,b.armyOrder.offset);
 s.selectUnits([d.id]);assert.ok(q.march(s,{x:-230,y:150},'Loose'));
 const h=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const t=h.siege;t.tick(.01);
 assert.equal(t.groupFor(h.apesById.get(a.id)).orders[0].x,240);
 assert.equal(t.groupFor(h.apesById.get(d.id)).orders[0].x,-230);
 assert.equal(t.squads[0][1],b.id);
 t.selectUnits([a.id]);t.issue([a.species],[{type:'move',x:20,y:90}],true);
 assert.equal(t.groupFor(h.apesById.get(a.id)).orders.length,2);
 assert.equal(t.groupFor(h.apesById.get(b.id)).orders.length,1);
});
