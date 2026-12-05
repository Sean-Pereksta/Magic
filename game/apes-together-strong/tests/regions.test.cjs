'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();
 c.ATSRenderer=class {};c.ATSKingdomUI={};
 for(const file of ['cities','regalia','arch-armor','regions','regional-forces','governor-training'])
  vm.runInContext(fs.readFileSync(require.resolve('../'+file+'.js'),'utf8'),c,{filename:file});
 const g=new c.ATSGame('regional-government','survival');
 const towns=['A','B','C'].map((id,i)=>({id,name:id,x:i*800,y:0,population:100,level:4,wood:300,food:500,housing:120,age:0,birthTimer:0}));
 g.settlements=towns;
 for(const s of towns){
  for(let i=0;i<100;i++)g.makeApe(s.x+i%10,s.y,'settled',s.id);
 }
 g.syncIndexes();g.refreshSettlements();
 for(const s of towns){
  g.colonies.init(s);g.kingdom.ensure(s);
  const a=g.settlementMembers.get(s.id)[0];
  g.applyTraining(a,2);assert.ok(c.ATSCities.appoint(g,s,a.id).ok);
 }
 const [a,b,d]=towns;
 const hall={id:'hall',kind:'governmentHall',stage:4,hp:500,maxHp:500,x:80,y:0};
 a.facilities.push(hall);
 return {c,g,a,b,d,hall,r:c.ATSRegions};
}
test('only a player appointment with two qualifying villages, supplies and a completed hall starts a region',()=>{
 const {g,a,b,d,hall,r}=setup();
 for(const [obj,key,value] of [[a,'population',99],[b,'population',99],[hall,'stage',3],[hall,'hp',0],[a,'food',149],[a,'wood',119],[a,'governorId',null]]){
  const old=obj[key];obj[key]=value;
  assert.equal(r.promote(g,a,b).ok,false,key);obj[key]=old;
 }
 assert.equal(r.promote(g,a,a).ok,false);
 assert.equal(r.seat(g,a),null);
 const base=g.kingdom.modifiers(b);
 assert.ok(r.promote(g,a,b).ok);
 assert.equal(r.promote(g,a,d).ok,false);
 assert.deepEqual([a.food,a.wood],[350,180]);
 assert.equal(g.apesById.get(a.governorId).regalia,'sovereign');
 for(const key of ['food','construction','training'])assert.equal(g.kingdom.modifiers(b)[key],base[key]*1.2);
 assert.equal(r.factor(g,d),1);
 assert.ok(r.assign(g,a,d,true).ok);
 assert.equal(r.members(g,a).length,3);
 assert.equal(r.promote(g,b,d).ok,false);
 b.population=99;assert.equal(r.factor(g,b),1);assert.equal(r.factor(g,a),1.2);
 assert.ok(r.assign(g,a,d,false).ok);assert.equal(r.factor(g,a),1);
 b.population=100;hall.hp=0;assert.equal(r.factor(g,b),1);
 hall.hp=500;assert.equal(r.factor(g,b),1.2);
});
test('regional authority survives save/load, suspends on death and ends on succession',()=>{
 const {c,g,a,b,r}=setup();
 assert.ok(r.promote(g,a,b).ok);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const home=loaded.settlement(a.id),member=loaded.settlement(b.id);
 assert.equal(r.seat(loaded,member),home);
 loaded.apesById.get(home.governorId).hp=0;
 assert.equal(r.seat(loaded,member),null);
 c.ATSCities.govern(loaded,home);
 assert.equal(member.regionalSeatId,undefined);
 const next=g.settlementMembers.get(a.id)[1];g.applyTraining(next,2);
 assert.ok(c.ATSCities.appoint(g,a,next.id).ok);
 assert.equal(r.seat(g,b),null);assert.equal(b.regionalSeatId,undefined);
});
