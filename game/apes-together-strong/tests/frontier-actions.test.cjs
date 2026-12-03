const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(id){
 const c=loadEngine();
 for(const f of ['habitats','frontiers','frontier-actions'])vm.runInContext(fs.readFileSync(require.resolve('../'+f+'.js'),'utf8'),c);
 const g=new c.ATSGame('ACTION'),h=g.makeHuman(0,0,null);
 Object.assign(h,{x:0,y:0,frontier:id,state:'combat',targetId:'king',siteId:'camp'});
 Object.assign(g.king,{x:80,y:0});g.time=20;g.syncIndexes();g.apeGrid.rebuild([],g.king);g.humanGrid.rebuild([h]);g.world.lineClear=()=>true;
 const api=c.ATSFrontierActions;
 function tick(t){g.time=t;api.step(g,1/30)}
 return {c,g,h,api,tick};
}
test('vines warn, pin, slow and expire; hits interrupt and cooldown blocks immediate repeats',()=>{
 const {g,h,api,tick}=setup('canopy');assert.ok(api.start(g,h,g.king));
 tick(21);assert.ok(!g.king.vineUntil);tick(21.45);assert.ok(g.king.vineUntil>g.time);const x=g.king.x;g.move(g.king,100,0,100,.05);assert.equal(g.king.x,x);
 tick(25);assert.equal(g.king.frontierEvents.length,0);assert.equal(api.start(g,h,g.king),false);
 tick(50);assert.ok(api.start(g,h,g.king));h.lastHit=50.1;tick(50.2);assert.equal(g.king.frontierEvents.length,0);assert.equal(h.castLock,0);
});
test('fog persists through a save, tracks occupancy and leaves after expiry',()=>{
 const {c,g,h,api}=setup('reed');assert.ok(api.start(g,h,g.king));
 const l=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 l.apeGrid.rebuild([],l.king);l.world.lineClear=()=>true;l.time=22;api.step(l,.02);assert.ok(l.king.mistUntil>22);
 l.king.x=500;l.time=23;api.step(l,.02);assert.ok(l.king.mistUntil<23);l.time=30;api.step(l,.02);assert.equal(l.king.frontierEvents.length,0);
});
test('ice ring has a safe center and hits only once; slate launches a bounded knockback',()=>{
 for(const id of ['frost','slate']){
  const {g,h,api,tick}=setup(id),a=g.makeApe(2,0,'follow');a.x=2;a.y=0;g.apeGrid.rebuild([a],g.king);
  const before=a.hp;assert.ok(api.start(g,h,g.king));tick(21.8);
  if(id==='frost'){assert.equal(a.hp,before);assert.ok(g.king.chillUntil>g.time);const hp=g.king.hp;tick(22);assert.equal(g.king.hp,hp)}
  else assert.ok(g.king.blastReaction);
 }
});
test('runner uses navigation, with a single hit per crossing',()=>{
 const {g,h,api,tick}=setup('bamboo');g.navigation.blocked=()=>false;
 assert.ok(api.start(g,h,g.king));const hp=g.king.hp;
 for(let i=0;i<14;i++)tick(21.11+i/30);
 assert.ok(h.x>65);assert.equal(g.king.hp,hp-16);
});
test('bloom heals living allies, repair pulses cap at max and cannot revive ruins',()=>{
 const {g,h,api,tick}=setup('orchard');h.hp=10;assert.ok(api.start(g,h,g.king));tick(21.5);assert.equal(h.hp,34);
 h.frontier='ash';h.castReady=0;tick(30);
 const wall={type:'wall',siteId:'camp',x:0,y:0,hp:30,maxHp:45},ruin={...wall,hp:0,dead:true};g.world.getObjects=()=>[wall,ruin];
 assert.ok(api.start(g,h,g.king));tick(32);assert.equal(wall.hp,40);tick(33);assert.equal(wall.hp,45);assert.equal(ruin.hp,0);
});
test('ordinary combat simulation starts a warning without a scripted cast',()=>{
 const {g,h}=setup('canopy');
 g.simulateActor(h,1/30,'human');
 assert.equal(g.king.frontierEvents?.[0]?.id,'canopy');
 assert.ok(h.castLock>g.time);
});
