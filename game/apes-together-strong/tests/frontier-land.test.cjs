const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');
const scope=vm.createContext({});
scope.window=scope;
scope.ATSGame=class {};
for(const file of ['world','habitats','frontier-land','human-cities']){
 const script=fs.readFileSync(path.join(__dirname,'..',file+'.js'),'utf8');
 vm.runInContext(script,scope,{filename:file});
}
const world=()=>new scope.ATSWorld('frontier-check');
const plain=v=>JSON.parse(JSON.stringify(v));
function city(w,cx,cy){
 const p=w._sitePlan(cx,cy);assert.ok(p?.city);
 w.ensure(p.x,p.y,820);return w.sites.get(p.id);
}
test('four frontier habitats enter native habitat selection while the opening and neighbouring legacy bands persist',()=>{
 const w=world(),out=new Set();
 assert.equal(scope.ATSFrontierLand.at(w,0,0),null);
 for(let i=1;i<=4;i++){
  const x=i*4608+384,y=384,t=scope.ATSFrontierLand.at(w,x,y);
  out.add(t.id);assert.equal(scope.ATSHabitats.label(w,x,y),t.name);
  assert.equal(scope.ATSFrontierLand.at(w,x+2304,y),null);
 }
 assert.equal(out.size,4);
});
test('towns, cities and capitals occupy playable streets with native targets and protected districts',()=>{
 const counts=[];
 for(const [cx,cy,expected] of [[6,0,5],[12,-3,8],[-18,0,10]]){
  const w=world(),s=city(w,cx,cy),buildings=s.objects.map(id=>w.objects.get(id));
  counts.push(buildings.length);
  assert.equal(s.cityFortressVersion,1);assert.equal(s.fortressVersion,undefined,'civilian cities do not opt into military siege layouts');
  assert.equal(s.districts.length,expected);assert.equal(new Set(s.districts.map(d=>d.id)).size,expected);
  for(const post of s.districts){
   assert.equal(w.blocked(post.x,post.y,16),false,post.name);
   assert.ok(w.terrain(post.x,post.y).road,post.name);
  }
  assert.ok(buildings.some(o=>o.type==='gate'&&o.frontierDistrict==='gate'));
  assert.equal(s.districts.filter(d=>d.outerWard).length,s.tier-2);
  assert.equal(s.turretIds.length,s.tier-2);
  assert.equal(new Set(s.turretIds).size,s.turretIds.length);
  for(const f of s.gateFronts){
   const gate=w.objects.get(f.gateId),turret=w.objects.get(f.turretId);
   assert.ok(gate.cityFortifiedGate&&turret.cityDefense);
   assert.equal(turret.type,'cityTurret');assert.equal(turret.faction,'human');
   assert.equal(w.blocked(f.x,f.y,16),false,'clear between fortified structures');
   assert.ok(w.terrain(f.x,f.y).road);assert.ok(!w.waterBlocked(turret.x,turret.y,24));
  }
  assert.ok(buildings.some(o=>o.cityRampart));
  assert.ok(buildings.some(o=>o.type==='depot'&&o.frontierDistrict==='depot'));
  assert.ok(buildings.some(o=>o.civilian&&o.combatTarget===false));
  assert.equal(buildings.filter(o=>o.type==='cage').reduce((n,o)=>n+o.prisoners,0),s.count);
  if(s.frontierSize==='capital'){
   assert.ok(buildings.some(o=>Math.abs(o.x-s.x)>384));
   assert.ok(w.terrain(s.x+496,s.y).road);
   assert.equal(scope.ATSHumanCities.parcel(w,s.x+496,s.y).id,s.id);
  }
 }
 assert.ok(counts[0]<counts[1]&&counts[1]<counts[2]);
});
test('city streets, saved losses and names survive reload and streaming, including older four-district saves',()=>{
 const w=world(),s=city(w,-18,0),depot=s.objects.map(id=>w.objects.get(id)).find(o=>o.type==='depot');
 Object.assign(depot,{hp:0,dead:true,solid:false});
 w.trimDistant(0,0,[],1000,100);
 const restored=scope.ATSWorld.fromJSON(plain(w.serialize()));
 restored.ensure(s.x,s.y,820);
 assert.equal(restored.sites.get(s.id).frontierBanner,s.frontierBanner);
 assert.equal(restored.objects.get(depot.id).hp,0);
 assert.deepEqual(plain(restored.sites.get(s.id).districts),plain(s.districts));
 const old=plain(restored.serialize());
 const record=old.sites.find(([id])=>id===s.id)[1];
 record.name='City of Bellhaven';delete record.frontierKey;delete record.cityHalfBlocks;
 record.districts=record.districts.slice(0,4).map((d,i)=>({name:'Old district '+i,x:d.x,y:d.y}));
 const saved=scope.ATSWorld.fromJSON(old)._sitePlan(-18,0);
 assert.equal(saved.name,'City of Bellhaven');assert.equal(saved.districts.length,4);
});
