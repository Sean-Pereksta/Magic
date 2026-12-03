'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();if(!c.ATSLineage)vm.runInContext(fs.readFileSync(path.join(__dirname,'../lineage.js'),'utf8'),c);
 return {c,g:new c.ATSGame('HERITAGE'),l:c.ATSLineage};
}
test('legend recruitment is unique across save/load and preserves specialty',()=>{
 const {c,g,l}=setup(),t=l.trails(g)[0];
 Object.assign(g.king,{x:t.x,y:t.y});g.world.ensure(t.x,t.y,650);l.encounter(g);
 const id=g.king.legendBook[t.archetype];assert.equal(g.apesById.get(id).champion.archetype,t.archetype);
 const copy=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 l.encounter(copy);assert.equal(copy.king.legendBook[t.archetype],id);assert.equal(copy.apes.filter(a=>a.legendName).length,1);
});
test('households keep both parents and inherit mentoring once at adulthood',()=>{
 const {g,l}=setup(),a=g.makeApe(0,0,'settled','home'),b=g.makeApe(0,0,'settled','home');
 g.applyTraining(a,2);const child=g.makeApe(0,0,'young','home',true);
 assert.equal(child.kin.parents.length,2);assert.ok([a.species,b.species].includes(child.species));
 l.teach(g);assert.ok(!child.trainingLevel);child.state='settled';l.teach(g);assert.equal(child.trainingLevel,1);
 b.hp=0;assert.ok(child.kin.parents.some(p=>p.id===b.id));
});
test('general leads only selected followers, persists after loading',()=>{
 const {c,g,l}=setup(),a=g.makeApe(0,0,'follow'),b=g.makeApe(0,0,'follow'),other=g.makeApe(0,0,'follow');
 assert.equal(l.general(g,a.id,[a.id,b.id],'vanguard'),false);
 g.applyTraining(a,2);const d=l.general(g,a.id,[a.id,b.id],'vanguard');
 assert.equal(d.memberIds.length,2);assert.ok(!other.divisionId);
 const copy=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 assert.ok(copy.apesById.get(a.id).general);assert.equal(copy.champions.divisions.vanguard.commanderId,a.id);
});
