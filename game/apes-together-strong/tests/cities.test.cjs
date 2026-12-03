const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
test('council, kingdom blessings and real supply missions',()=>{
 const c=loadEngine();c.ATSRenderer=class {};c.ATSKingdomUI={};
 vm.runInContext(fs.readFileSync(require.resolve('../cities.js'),'utf8'),c);
 const idle={hp:50,settlementId:'a'};
 for(const [activity,pose] of [['rest','sleep'],['social','talk'],['playing','play'],['building','']]){
  assert.equal(c.ATSCities.leisure({...idle,activity}),pose);
  assert.equal(c.ATSCities.leisure({...idle,activity,hitTimer:1}),'');
 }
 const g=new c.ATSGame('COUNCIL','survival'),a={id:'a',name:'A',population:40,food:300,wood:200,housing:50},b={...a,id:'b',name:'B',food:0};
 g.settlements=[a,b];g.kingdom.ensure(a);g.kingdom.ensure(b);
 const residents=Array.from({length:8},(_,i)=>({id:'resident'+i,hp:100,state:'settled',settlementId:a.id,trainingLevel:2}));
 g.settlementMembers.set(a.id,residents);a.governorId=residents[0].id;
 c.ATSCities.govern(g,a);assert.equal(g.kingdom.available(a).length,7);
 assert.ok(c.ATSCities.build(g,a,'tree'));assert.equal(a.wood,80);assert.equal(a.food,220);
 assert.equal(g.kingdom.modifiers(b).growth,1.2);assert.equal(g.kingdom.modifiers(b).growth,1.2);
 b.food=300;assert.equal(c.ATSCities.build(g,b,'tree'),false);b.food=0;
 a.routeTo=b.id;a.attack=true;c.ATSCities.trade(g,a);assert.equal(a.kingdomMissions.length,0);
 a.attack=false;c.ATSCities.trade(g,a);c.ATSCities.trade(g,a);
 assert.equal(a.kingdomMissions.length,1);assert.equal(a.food,180);assert.equal(a.wood,68);
 assert.equal(residents[0].kingdomMission,undefined);assert.equal(residents[1].kingdomMission.kind,'supply');
 residents[0].hp=0;c.ATSCities.govern(g,a);assert.equal(a.governorId,null);
});

