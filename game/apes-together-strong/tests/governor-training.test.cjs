'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();
 c.ATSRenderer=class {};c.ATSKingdomUI={};
 for(const file of ['cities','governor-training'])vm.runInContext(fs.readFileSync(require.resolve('../'+file+'.js'),'utf8'),c);
 const g=new c.ATSGame('leadership','survival');
 const s={id:'town',name:'Town',level:2,x:0,y:0,food:160,wood:150,housing:20,population:2,age:0,birthTimer:0};
 g.settlements=[s];
 const a=g.makeApe(0,0,'settled',s.id),b=g.makeApe(1,0,'settled',s.id);
 g.refreshSettlements();g.colonies.init(s);g.kingdom.ensure(s);
 return {c,g,s,a,b,t:c.ATSGovernorTraining};
}
test('paid study saves its progress and gives real level 2 eligibility without replacing the governor',()=>{
 const {c,g,s,a,b,t}=setup();
 g.applyTraining(b,2);
 assert.ok(c.ATSCities.appoint(g,s,b.id).ok);
 assert.ok(t.start(g,s,a.id).ok);
 assert.equal(t.start(g,s,a.id).ok,false);
 assert.equal(s.food,40);assert.equal(s.wood,70);
 assert.equal(g.kingdom.available(s).includes(a),false);
 for(let i=0;i<30;i++)g.kingdom.tick(s);
 assert.equal(s.governorCourse.progress,30);
 assert.equal(c.ATSCities.appoint(g,s,a.id).ok,false);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const town=loaded.settlement(s.id),graduate=loaded.apesById.get(a.id),hp=graduate.maxHp;
 for(let i=0;i<60;i++)loaded.kingdom.tick(town);
 assert.equal(town.governorCourse,undefined);
 assert.equal(graduate.trainingLevel,2);assert.equal(graduate.maxHp,hp+24);
 assert.equal(town.governorId,b.id);
 assert.ok(c.ATSCities.appoint(loaded,town,a.id).ok);
});
test('training validates enrollment, pauses during danger and absence, and refunds unused fees once on loss',()=>{
 const {g,s,a,b,t}=setup();
 b.state='young';assert.equal(t.start(g,s,b.id).ok,false);
 s.wood=79;assert.equal(t.start(g,s,a.id).ok,false);
 assert.equal(s.food,160);s.wood=150;
 assert.ok(t.start(g,s,a.id).ok);
 s.attack=true;g.kingdom.tick(s);
 s.attack=false;a.x=9999;g.kingdom.tick(s);
 assert.equal(s.governorCourse.progress,0);
 a.x=0;s.specialization='academy';delete s._kingdomModsAt;
 for(let i=0;i<15;i++)g.kingdom.tick(s);
 assert.equal(s.governorCourse.progress,30);
 a.hp=0;g.kingdom.tick(s);
 assert.equal(s.governorCourse,undefined);assert.equal(s.food,120);assert.equal(s.wood,123);
 assert.equal(t.cancel(g,s).ok,false);assert.equal(s.food,120);
});
test('independent qualification ends study without downgrading the resident',()=>{
 const {g,s,a,t}=setup();
 assert.ok(t.start(g,s,a.id).ok);
 g.applyTraining(a,3);g.kingdom.tick(s);
 assert.equal(s.governorCourse,undefined);assert.equal(a.trainingLevel,3);
 assert.equal(s.food,g.colonies.foodCapacity(s));assert.equal(s.wood,150);
});
