'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const {loadEngine}=require('./performance-harness.cjs');
function clear(g){
 const w=g.world;
 w.objects.clear();w._spatial.clear();w.sites.clear();w._streaming=false;
 w.ensure=w.stream=g.spawnSites=()=>{};w.getSites=()=>[];w.terrain=()=>({biome:'forest',water:false});
 w.waterBlocked=()=>false;w.settlementPlot=()=>({valid:true,trees:[],blocked:[]});
 g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e9;
 g.colonies.plan=()=>{};
}
function fixture(population=160){
 const c=loadEngine();
 c.ATSRenderer=class{};c.ATSMetropolis={info:()=>({tier:1})};
 for(const name of ['capital','village-towers','districts','district-art'])
  vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),c,{filename:name+'.js'});
 const g=new c.ATSGame('WARDENS'),api=c.ATSDistricts;
 clear(g);
 const s={id:'home',name:'Grove',population,x:0,y:0,level:1,wood:5000,food:5000,livingFounding:true};
 g.settlements.push(s);
 for(let i=0;i<population;i++)g.makeApe(i,0,'settled',s.id);
 g.refreshSettlements();g.colonies.init(s);s.birthTimer=-1000;
 return {c,g,s,api};
}
function complete(g,s){
 for(let count=0;count<20&&s.projects.some(p=>p.awaitingPlot);count++)g.colonies.locateCommissions(s);
 for(const p of s.projects){assert.equal(!!p.awaitingPlot,false);g.colonies.complete(s,p)}
 s.projects=s.projects.filter(p=>!p.done);g.colonies.invalidate(s);
}
function order(g,s,api,kind,id,sector=3){
 const result=api.act(g,s,{kind,type:'build',sector,id});
 assert.ok(result.ok,result.reason);return result.id;
}
test('districts pay once, survey on budget, require local builders and preserve chosen side across saves',()=>{
 const {g,s,api,c}=fixture(40);
 s.wood=160;s.food=190;
 g.world.settlementPlot=()=>({valid:false,pending:true});
 const id=order(g,s,api,'homes',null,6);
 assert.equal(s.wood,144);assert.equal(s.food,190);
 assert.equal(s.projects.length,2);assert.equal(s.huts.length,0);
 g.colonies.locateCommissions(s);
 assert.ok(s.projects.every(p=>p.awaitingPlot));
 assert.equal(api.act(g,s,{type:'build',kind:'homes',id}).ok,false);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=loaded.settlements[0];
 clear(loaded);
 assert.equal(home.wood,144);assert.equal(home.districts[0].id,id);
 loaded.colonies.locateCommissions(home);
 assert.equal(home.huts.length,1);
 for(let i=0;i<5;i++){loaded.time++;loaded.colonies.tick(home)}
 assert.equal(home.huts.length,2);
 for(const h of home.huts){
  assert.ok(h.x<h.y,'west of lodge in field projection');assert.equal(h.hp,0);
 }
 for(let i=0;i<160&&home.projects.length;i++){
  loaded.time++;loaded.colonies.tick(home);
  for(const a of loaded.apes){
   const target=loaded.colonies.activityTarget(a,home);
   Object.assign(a,{x:target.x,y:target.y});
  }
 }
 assert.equal(home.projects.length,0);assert.equal(home.wood,144);
 assert.equal(home.housing,26);assert.equal(api.summary(loaded,home).active,1);
 assert.equal(home.commissions.filter(job=>job.status==='complete').length,2);
 assert.equal(loaded.kingdom.modifiers(home).growth,1.08);
 assert.ok(c.ATSCapital.plan(home).blocks.size>0);
});
test('supply goals, population gates and reserve controls never spend unaffordable resources',()=>{
 const {g,s,api}=fixture(12);
 s.wood=7;
 assert.equal(api.act(g,s,{type:'build',kind:'farms',sector:1}).ok,false);
 assert.equal(s.projects.length,0);assert.equal(s.wood,7);
 assert.ok(api.act(g,s,{type:'request',kind:'farms',sector:1}).ok);
 assert.equal(api.summary(g,s).request.wood,20);
 s.wood=1000;
 const id=order(g,s,api,'farms');complete(g,s);
 assert.equal(api.summary(g,s).request.wood,0);assert.equal(api.summary(g,s).capacity,1);
 assert.equal(api.act(g,s,{type:'build',kind:'homes',sector:4}).ok,false);
 assert.equal(api.act(g,s,{type:'build',kind:'farms',id}).ok,false);
 assert.equal(api.act(g,s,{type:'build',kind:'bastion',sector:1}).ok,false);
 assert.ok(api.act(g,s,{type:'guard',id}).ok);assert.ok(api.reservePost(g,s));
 const pos=api.reservePost(g,s);
 for(const a of g.apes)a.job='forager';
 g.apes[0].job='guardian';
 g.colonies.planGarrison(s);
 assert.ok(g.apes.some(a=>a.garrisonPost?.role==='reserve'&&a.garrisonPost.x===pos.x));
 assert.ok(api.act(g,s,{type:'guard',id:null}).ok);assert.equal(api.reservePost(g,s),undefined);
 assert.equal(s.wood,980);
});
test('each charter progresses through three phases, covers real structures and rejects a fourth',()=>{
 const {g,s,api}=fixture();
 const ids=[];
 for(const [kind,plan] of Object.entries(api.plans)){
  let id;
  for(let phase=1;phase<=3;phase++){
   const q=api.quote(g,s,kind,id),before=s.wood;
   id=order(g,s,api,kind,id,plan.sector);
   assert.equal(s.wood,before-q.cost.wood);
   assert.equal(api.census(g,s).byId.get(id).level,phase-1);
   complete(g,s);
   const status=api.census(g,s).byId.get(id);
   assert.equal(status.level,phase,kind);
   assert.ok(status.hub);assert.ok(status.buildings.every(b=>b.districtKind===kind));
  }
  assert.equal(api.act(g,s,{type:'build',kind,id}).ok,false);
  ids.push(id);
 }
 assert.equal(ids.length,7);assert.equal(api.summary(g,s).active,7);
 assert.equal(g.colonies.woodCapacity(s),200+25+s.stores*80+450);
 const mods=g.kingdom.modifiers(s);
 assert.equal(mods.growth,1.24);assert.equal(mods.training,1.3);
 assert.equal(mods.workshop,1.45);assert.equal(mods.defense,.85);
});
test('damage disables phase benefits and repair reuses the exact building and ID',()=>{
 const {g,s,api}=fixture();
 const id=order(g,s,api,'farms');complete(g,s);
 const hub=api.census(g,s).byId.get(id).hub;
 assert.equal(g.kingdom.modifiers(s).food,1.08);
 g.colonies.damageFacility(s,hub,1000);
 assert.equal(g.kingdom.modifiers(s).food,1);
 assert.equal(api.summary(g,s).active,0);assert.equal(api.act(g,s,{type:'build',kind:'farms',id}).ok,false);
 const wood=s.wood;
 assert.ok(api.act(g,s,{type:'repair',id}).ok);assert.equal(s.wood,wood-4);
 assert.equal(api.act(g,s,{type:'repair',id}).ok,false);complete(g,s);
 assert.equal(hub.hp,hub.maxHp);
 assert.equal(api.census(g,s).byId.get(id).hub,hub);
 assert.equal(g.kingdom.modifiers(s).food,1.08);
});
test('staffed district towers choose priority targets and never add an extra projectile',()=>{
 const {g,s,api}=fixture(50);
 order(g,s,api,'watch');complete(g,s);
 const t=s.facilities.find(f=>f.kind==='spearTower');
 g.colonies.staffFacilities(s);const crew=g.apesById.get(t.staffedBy);Object.assign(crew,t.station);
 const h=g.makeHuman(t.x+100,t.y,null),v={id:'armor',kind:'tank',x:t.x+300,y:t.y,state:'raid',dir:0};
 g.forces.initVehicle(v,'tank');g.vehicles.push(v);g.humanGrid.rebuild([h]);g.vehicleGrid.rebuild([v]);
 assert.ok(api.act(g,s,{type:'priority',value:'armor'}).ok);
 g.time=10;g.colonies.updateDefenses(.05);
 assert.equal(s.spears.length,1);assert.equal(s.spears[0].targetId,v.id);
 h.raidTarget=s.id;g.time=20;api.act(g,s,{type:'priority',value:'raiders'});g.colonies.updateDefenses(.05);
 assert.equal(s.spears.length,2);assert.equal(s.spears[1].targetId,h.id);
});
test('healing groves treat only nearby injured residents and respect the food floor',()=>{
 const {g,s,api}=fixture(60);
 const id=order(g,s,api,'aid');complete(g,s);const hub=api.census(g,s).byId.get(id).hub;
 for(const a of g.apes.slice(0,3))Object.assign(a,{x:hub.x+54,y:hub.y,hp:20});
 const distant=g.apes[3];Object.assign(distant,{x:hub.x+700,y:hub.y,hp:20});
 s.food=200;g.apeGrid.rebuild(g.apes);g.time++;
 g.colonies.tick(s);
 assert.equal(g.apes.filter(a=>a.hp>23&&a.hp<25).length,2);
 assert.ok(distant.hp<21);assert.equal(hub.treatedAt,1);
 s.food=1;g.time+=4;g.colonies.tick(s);assert.equal(hub.treatedAt,1);
});
