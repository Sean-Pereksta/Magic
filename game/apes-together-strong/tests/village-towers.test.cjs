'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function fixture(kind='spearTower'){
 const c=loadEngine();vm.runInContext(fs.readFileSync(require.resolve('../village-towers.js'),'utf8'),c);
 const g=new c.ATSGame('VILLAGE-TOWERS'),w=g.world;
 w.objects.clear();w._spatial.clear();w.sites.clear();w._streaming=false;
 w.ensure=w.stream=g.spawnSites=()=>{};w.getSites=()=>[];
 w.terrain=()=>({biome:'forest',water:false});w.waterBlocked=()=>false;
 g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e9;
 g.king.x=g.king.y=0;
 const s={id:'home',name:'Willow',x:0,y:0,population:12,food:200,wood:200,livingFounding:true};
 g.settlements.push(s);
 for(let i=0;i<12;i++)g.makeApe(-50,i*3,'settled',s.id);
 g.refreshSettlements();g.colonies.init(s);g.colonies.plan=()=>{};
 const base=g.colonies.baseTowerStats(kind),t={id:'tower',kind,x:120,y:0,stage:4,hp:base.hp,maxHp:base.hp};
 s.facilities.push(t);w.syncSettlementBuildings(s,g);
 return {c,g,w,s,t,base,api:c.ATSVillageTowers};
}
test('local builders improve an existing tower in place and charge once per tier',()=>{
 const {g,w,s,t,api}=fixture();
 for(const tier of [2,3]){
  const row=api.list(g,s)[0],wood=s.wood,food=s.food;
  assert.equal(row.tier,tier-1);assert.ok(row.available);
  assert.ok(api.upgrade(g,s,t.id).ok);assert(!api.upgrade(g,s,t.id).ok);
  assert.equal(s.wood,wood-row.next.wood);assert.equal(s.food,food-row.next.food);
  assert.equal(api.list(g,s)[0].tier,tier-1);
  for(let i=0;i<1200&&t.towerTier!==tier;i++)g.update(.1,{});
  assert.equal(t.towerTier,tier);assert.equal(t.range,row.next.range);
  assert.equal(t.maxHp,row.next.maxHp);assert.equal(w.objects.get(t.id+':collision').maxHp,t.maxHp);
  assert.equal(s.facilities.length,1);assert.equal(s.commissions.at(-1).structureId,t.id);
 }
 assert(!api.upgrade(g,s,t.id).ok);assert.equal(api.list(g,s)[0].next,null);
});
test('all tower types gain real reach, damage and faster reload while preserving masterwork and save data',()=>{
 for(const kind of ['spearTower','spearBattery','spearBallista']){
  const {c,g,s,t,base,api}=fixture(kind);
  t.masterwork=true;t.maxHp=t.hp=Math.round(t.hp*1.3);
  g.king.x=300;assert(!api.upgrade(g,s,t.id).ok);g.king.x=0;
  s.wood=0;assert(!api.upgrade(g,s,t.id).ok);s.wood=200;
  const before=api.list(g,s)[0];assert.ok(api.upgrade(g,s,t.id).ok);
  const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=loaded.settlement(s.id);
  assert(api.list(loaded,home)[0].queued);
  const project=home.projects.find(p=>p.kind==='towerUpgrade');
  loaded.colonies.complete(home,project);loaded.colonies.complete(home,project);
  const row=api.list(loaded,home)[0],tower=home.facilities[0];
  assert(row.range>base.range&&row.damage>base.damage&&row.reload<before.reload);
  assert.equal(row.maxHp,Math.round(1.4*base.hp*1.3));
  const guard=loaded.apes[0];tower.staffedBy=guard.id;tower.station={x:guard.x,y:guard.y};
  const enemy=loaded.makeHuman(tower.x+base.range+50,tower.y);
  loaded.syncIndexes();loaded.humanGrid.rebuild([enemy]);loaded.time+=2;
  loaded.colonies.updateDefenses(.03);
  assert.equal(home.spears.length,1);assert.equal(home.spears[0].targetId,enemy.id);
  assert(home.spears[0].damage>=row.damage);assert.equal(home.spears[0].fromZ,base.height+8);
 }
});
test('destruction mid-upgrade does not resurrect a tower and repair restores the upgraded structure',()=>{
 const {g,s,t,api}=fixture();
 assert(api.upgrade(g,s,t.id).ok);g.colonies.damageFacility(s,t,t.hp);
 g.colonies.complete(s,s.projects.find(p=>p.kind==='towerUpgrade'));
 assert.equal(t.hp,0);assert.equal(t.towerTier,2);assert(!api.upgrade(g,s,t.id).ok);
 assert(api.repair(g,s,t.id).ok);assert(!api.repair(g,s,t.id).ok);
 g.colonies.complete(s,s.projects.find(p=>p.kind==='repairFacility'));
 assert.equal(t.hp,t.maxHp);assert(g.world.objects.get(t.id+':collision').solid);
});
