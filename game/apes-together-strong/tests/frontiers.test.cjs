const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();
 for(const f of ['habitats','frontiers'])vm.runInContext(fs.readFileSync(require.resolve('../'+f+'.js'),'utf8'),c);
 return {c,g:new c.ATSGame('WOODLAND'),f:c.ATSFrontiers};
}
test('seven districts seed local enemies and economic perks without stacking on repeated reads',()=>{
 const {g,f}=setup(),seen=new Set(),art=new Set();
 for(let x=-10000;x<10000;x+=530)for(let y=-10000;y<10000;y+=700){
  const z=f.at(g.world,x,y);if(seen.has(z.habitat))continue;
  seen.add(z.habitat);art.add(z.id);
  const s={id:'district'+seen.size,x,y,tier:2,name:'Village',population:0};
  const h=g.makeHuman(x,y,s);
  assert.equal(h.frontier,z.id);assert.equal(h.frontierName,z.name);
  assert.equal(g.kingdom.modifiers(s)[z.field],z.factor);
  assert.equal(g.kingdom.modifiers(s)[z.field],z.factor);
 }
 assert.equal(seen.size,7);assert.equal(art.size,7);
});
test('local traits, cooldowns and damage survive travel and save restoration',()=>{
 const {g,c}=setup(),h=g.makeHuman(0,0,{id:'outpost',x:0,y:0,tier:1});
 assert.ok(h.frontier);h.hp-=13;h.x+=4000;h.frontierReady=44;
 const save=JSON.parse(JSON.stringify(g.serialize())),load=c.ATSGame.fromJSON(save),a=load.humans.find(u=>u.id===h.id);
 assert.equal(a.frontier,h.frontier);assert.equal(a.hp,h.hp);assert.equal(a.frontierReady,44);
 delete save.humans.find(u=>u.id===h.id).frontier;
 assert.notEqual(c.ATSGame.fromJSON(save).humans.find(u=>u.id===h.id).frontier,undefined);
});
test('waders cross marsh faster, slate resists only at rest, orchard provisioning is limited, and engineers cannot restore ruins',()=>{
 const {g,f}=setup(),h=g.makeHuman(0,0,null),a=g.makeHuman(20,0,null);
 h.frontier='reed';h.frontierHome='Flooded marsh';assert.ok(g.terrainPace(h,{biome:'wetland'})>1);
 h.frontier='slate';h.moving=false;assert.equal(g.forces.armor(h,10),8);h.moving=true;assert.equal(g.forces.armor(h,10),10);
 h.frontier='orchard';g.time=30;a.x=h.x+10;a.y=h.y;a.hp=5;g.humanGrid.rebuild([a,h]);g.world.lineClear=()=>true;f.pulse(g,h);assert.equal(a.hp,15);f.pulse(g,h);assert.equal(a.hp,15);
 h.frontier='ash';g.time=60;const wall={type:'wall',faction:'human',x:h.x,y:h.y,hp:48,maxHp:60},ruin={...wall,dead:true,hp:0};
 g.world.getObjects=()=>[ruin,wall];f.pulse(g,h);assert.equal(wall.hp,60);assert.equal(ruin.hp,0);
});
