const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(id){
 const c=loadEngine();
 for(const f of ['habitats','frontiers','frontier-actions'])vm.runInContext(fs.readFileSync(require.resolve('../'+f+'.js'),'utf8'),c);
 const g=new c.ATSGame('ACTION'),h=g.makeHuman(0,0,null);
 Object.assign(h,{x:0,y:0,frontier:id,state:'combat',targetId:'king',role:'grenadier',shootTimer:0,perceptionTimer:1});
 Object.assign(g.king,{x:80,y:0});g.time=20;g.syncIndexes();g.apeGrid.rebuild([],g.king);g.humanGrid.rebuild([h]);g.world.lineClear=g.siege.clearRay=()=>true;
 return {c,g,h};
}
test('normal combat starts an aimed shot, locks one position and never spawns a regional hazard',()=>{
 const {g,h}=setup('canopy');
 assert.equal(g.forces.range(h),485);g.forces.update(h,.01);g.updateHuman(h,.01);
 assert.equal(g.bullets.length,0);assert.equal(h.scoped.x,80);assert.equal(g.forces.hazards.length,0);
 g.king.y=90;g.time+=1.2;g.shoot(h,g.king);
 assert.equal(g.bullets.length,1);assert.ok(Math.abs(g.bullets[0].vy)<50);assert.equal(h.scoped,null);
});
test('runner withdraws after two shots, wader sidesteps, slate holds for three shots',()=>{
 for(const id of ['bamboo','reed','slate']){
  const {g,h}=setup(id);let v;g.move=(a,x,y)=>v={x,y};
  g.shoot(h,g.king);
  if(id!=='reed'){assert.ok(h.shootTimer<.3);g.shoot(h,g.king)}
  if(id==='slate'){assert.ok(h.shootTimer<.3);g.shoot(h,g.king)}
  assert.ok(h.shootTimer>1);g.forces.combatMovement(h,g.king,.05);
  if(id==='bamboo')assert.ok(v.x<0);
  if(id==='reed')assert.ok(Math.abs(v.y)>.8);
  if(id==='slate')assert.equal(v,undefined);
 }
});
test('a direct frost hit affects one actor, expires and cannot chain freeze',()=>{
 const {g,h}=setup('frost'),a=g.makeApe(80,40,'follow');
 g.apeGrid.rebuild([a],g.king);g.shoot(h,g.king);assert.equal(g.king.frozenUntil,undefined);
 g.humansById.delete(h.id);g.updateBullets(.12);
 assert.ok(g.king.frozenUntil>g.time);assert.equal(a.thawUntil,undefined);
 const end=g.king.frozenUntil,x=g.king.x;g.move(g.king,1,0,90,.04);assert.equal(g.king.x,x);
 g.time+=.5;g.hurt(g.king,1,{type:'bullet',frontier:'frost',x:0,y:0});assert.equal(g.king.frozenUntil,end);
 assert.ok(g.king.thawUntil>g.time);g.time+=2;assert.ok(g.king.thawUntil<g.time);
});
test('support specialists move toward one injured ally or damaged structure',()=>{
 for(const id of ['orchard','ash']){
  const {g,h}=setup(id),o={x:0,y:120,hp:5,maxHp:40,faction:'human',type:'wall'};
  g.world.getObjects=()=>[o];g.humanGrid.rebuild([h,o]);let v;g.move=(a,x,y)=>v={x,y};
  g.forces.combatMovement(h,g.king,.05);assert.ok(v.y>0);
 }
});
test('old saves discard pending area effects and preserve regional identity',()=>{
 const {c,g,h}=setup('reed');g.king.frontierEvents=[{id:'reed'}];g.king.vineUntil=999;
 const next=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 assert.equal(next.king.frontierEvents,undefined);assert.equal(next.king.vineUntil,undefined);
 assert.equal(next.humans.find(a=>a.id===h.id).frontier,'reed');
});
