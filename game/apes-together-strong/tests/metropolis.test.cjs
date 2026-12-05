const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine(),calls=[];
 c.ATSRenderer=class {drawSettlementGround(){} drawHut(){calls.push('hut')} drawSettlementProp(){calls.push('prop')} drawRubble(){calls.push('rubble')} glow(){}};
 c.ATSKingdomUI={};c.ATSPainted={draw(ctx,index){calls.push(index);return true}};
 for(const name of ['cities','metropolis'])vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),c);
 const g=new c.ATSGame('CAPITAL'),s={id:'a',name:'Grove',x:0,y:0,level:6,radius:200,population:50,housing:330,food:1000,wood:200,lookouts:[],huts:[],facilities:[],structures:[],projects:[]};
 g.settlements=[s];g.kingdom.ensure(s);
 return {c,g,s,calls};
}
test('three permanent city milestones reward storage, construction and production without multiplying cached bonuses',()=>{
 const {c,g,s}=setup(),base=g.colonies.woodCapacity(s);
 for(const [n,t] of [[59,0],[60,1],[139,1],[140,2],[299,2],[300,3]]){
  s.population=n;g.kingdom.tick(s);
  assert.equal(c.ATSMetropolis.info(s).tier,t);
  assert.equal(g.colonies.woodCapacity(s),Math.round(base*(1+t*.1)));
  assert.equal(g.kingdom.modifiers(s).construction,1+t*.1);
  assert.equal(g.kingdom.modifiers(s).food,1+Math.max(0,t-1)*.1);
 }
 s.population=5;
 assert.equal(c.ATSMetropolis.info(s).tier,3);
 assert.equal(g.kingdom.modifiers(s).construction,1.3);
 assert.equal(g.serialize().settlements[0].cityTech,3);
 assert.equal(s.kingdomEvents.filter(e=>e.kind.startsWith('architecture')).length,3);
});
test('city ownership selects the correct painted buildings, stockpiles, monuments and damaged states',()=>{
 const {c,g,s,calls}=setup(),r=new c.ATSRenderer();
 const h={hp:80,stage:4},wood={kind:'wood'},shop={kind:'workShelter'},storage={kind:'storage'},tower={kind:'lookout'};
 s.huts=[h];s.structures=[wood,shop,storage,tower];s.population=300;s.monument='idol';s.routeTo='b';
 r.drawSettlementGround(g,1e6);r.drawSettlement({},s);r.drawHut({},h);
 for(const p of s.structures)r.drawSettlementProp({},p);
 for(const i of [10,11,12,13,14,15,16,18,22,23,24])assert.ok(calls.includes(i),'painted frame '+i);
 calls.length=0;s.wood=0;r.drawSettlementProp({},wood);assert.deepEqual(calls,[]);
 shop.hp=0;r.drawSettlementProp({},shop);assert.deepEqual(calls,['rubble']);
 h.stage=2;r.drawHut({},h);assert.equal(calls.at(-1),'hut');
});


test('the Government Hall has a distinct painted chamber, upgraded spires and a ruined state',()=>{
 const {c,g,s,calls}=setup(),r=new c.ATSRenderer();
 const hall={kind:'governmentHall',stage:4,hp:650,maxHp:650};
 s.facilities=[hall];s.population=100;r.drawSettlementGround(g,1e6);
 r.drawSettlementProp({},hall);
 assert.deepEqual(calls,[9,9,21,23,23]);
 calls.length=0;s.population=300;r.drawSettlementProp({},hall);
 assert.deepEqual(calls,[14,14,21,23,23]);
 calls.length=0;hall.hp=0;r.drawSettlementProp({},hall);
 assert.deepEqual(calls,['rubble']);
});
