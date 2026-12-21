const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();
 for(const f of ['human-cities','city-response'])vm.runInContext(fs.readFileSync(require.resolve('../'+f+'.js'),'utf8'),c);
 const g=new c.ATSGame('CIVIC'),api=c.ATSCityResponse;
 Object.assign(g.king,{x:4992,y:384});
 g.world.ensure(g.king.x,g.king.y,1250);g.spawnSites();g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
 const s=g.world.sites.get('site:6,0');assert.ok(s?.city&&s.spawned);
 function tick(t){g.time=t;api.tick(g)}
 return {c,g,s,api,tick};
}
test('entry forms district teams, then commits finite relief and guard squads without a teleport to the King',()=>{
 const {g,s,api,tick}=setup(),stock=s.strength;
 tick(1);const r=s.cityResponse;assert.equal(r.stage,1);assert.ok(r.teams>=3);assert.equal(r.deployed,0);
 tick(5);assert.ok(r.deployed>0);assert.equal(r.lastTeam,'Watch');
 tick(9);assert.equal(r.stage,2);
 tick(14);assert.equal(r.lastTeam,'Relief');
 tick(24);assert.equal(r.stage,3);assert.equal(r.lastTeam,'Guard');
 for(let t=30;t<170;t+=5)tick(t);
 assert.equal(r.deployed+r.remaining,api.capacity(s));assert.equal(s.strength,stock-r.deployed);
 assert.ok(r.active<=api.capacity(s)+8);
 for(const h of g.humans.filter(h=>h.siteId===s.id&&h.cityTeam!=='District watch')){
  assert.ok(Math.hypot(h.x-g.king.x,h.y-g.king.y)>=120);assert.ok(g.forces.squads.get(h.squadId)?.members.includes(h.id));
 }
});
test('field apes also trigger entry, captives do not, and a quiet city stands down without resetting its roster',()=>{
 const {g,s,tick}=setup();g.king.x+=s.footprintX+90;
 const a=g.makeApe(s.x,s.y,'hold');a.captive=true;g.apeGrid.rebuild([a],g.king);
 tick(1);assert.equal(s.cityResponse.stage,0);a.captive=false;
 tick(2);tick(6);assert.equal(s.cityResponse.stage,1);const n=s.cityResponse.remaining;
 a.x+=s.footprintX+90;g.apeGrid.rebuild([a],g.king);tick(19);assert.equal(s.cityResponse.stage,0);
 g.king.x=s.x;tick(22);assert.equal(s.cityResponse.stage,1);assert.equal(s.cityResponse.remaining,n);
 s.cleared=true;tick(60);assert.equal(s.cityResponse.stage,0);assert.equal(g._cityAlert,null);
});
test('city response respects active population and force budgets, and destroyed barracks stop local deployment',()=>{
 const {g,s,tick}=setup();tick(1);const cap=g.activeHumanCapacity;g.activeHumanCapacity=()=>g.humans.length;
 tick(12);assert.equal(s.cityResponse.deployed,0);
 g.activeHumanCapacity=cap;const weight=g.forceWeight;g.forceWeight=()=>g.responseBudget;
 tick(20);assert.equal(s.cityResponse.deployed,0);g.forceWeight=weight;
 const b=s.objects.map(id=>g.world.objects.get(id)).find(o=>o.type==='barracks');assert.ok(b);b.dead=true;b.hp=0;
 tick(35);assert.equal(s.cityResponse.deployed,0);
});
test('save restoration preserves stage, reserve debit, timers and district team assignments',()=>{
 const {c,g,s,tick,api}=setup();tick(1);tick(12);
 const remaining=s.cityResponse.remaining,h=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const city=h.world.sites.get(s.id);api.tick(h);
 assert.equal(city.cityResponse.stage,2);assert.equal(city.cityResponse.remaining,remaining);
 assert.equal(city.cityResponse.nextWave,s.cityResponse.nextWave);
 assert.ok(h.humans.some(a=>a.siteId===s.id&&a.cityTeam==='Relief'));
});

test('crossing the expanded residential perimeter alerts the watch, even outside the former core',()=>{
 const {g,s,tick}=setup(),east=s.objects.map(id=>g.world.objects.get(id)).find(o=>o.cityCurtain&&o.x===s.x+s.footprintX);
 assert.ok(east&&s.footprintX>710);
 g.king.x=east.x+34;g.king.y=s.y;
 tick(1);assert.equal(s.cityResponse.stage,0);
 g.king.x=east.x-34;
 tick(2);assert.equal(s.cityResponse.stage,1);
});
