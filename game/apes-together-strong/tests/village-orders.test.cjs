'use strict';
const {test}=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const {loadEngine}=require('./performance-harness.cjs');
function setup(){
 const c=loadEngine();c.ATSRenderer=class{};c.ATSKingdomUI={};
 for(const name of ['cities','regalia','realm','regions','frontier-governance','trade-routes','village-orders']){
  vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),c,{filename:name+'.js'});
 }
 const g=new c.ATSGame('STANDING-ORDERS');
 function village(id,x,n=36){
  const s={id,name:id,x,y:0,radius:120,population:n,food:n*8+20,wood:190,level:6};
  g.settlements.push(s);
  for(let i=0;i<n;i++){
   const a=g.makeApe(x+i%5,i%8,'settled',id);
   Object.assign(a,{trainingLevel:i===0?3:0,job:i<n/3?'guardian':'forager',carrying:false,towerId:null,trainingFacilityId:null});
  }
  g.syncIndexes();g.refreshSettlements();g.colonies.init(s);g.kingdom.ensure(s);c.ATSRegalia.forge(s);
  s.governorId=g.settlementMembers.get(s.id)[0].id;
  return s;
 }
 const s=village('Grove',0),people=g.settlementMembers.get(s.id),chief=people[0];
 function depot(id,x){
  const site={id,known:true,name:id,x,y:0,objects:[id+'-building']};
  const building={id:site.objects[0],siteId:id,type:'depot',hp:200,x,y:0,w:42,h:34};
  g.world.sites.set(site.id,site);g.world.objects.set(building.id,building);return site;
 }
 const api=c.ATSFrontierGovernance,orders=c.ATSVillageOrders,trade=c.ATSTrade;
 return {c,g,village,s,people,chief,depot,api,orders,trade};
}
function at(g,m,t){
 for(const id of m.members)Object.assign(g.apesById.get(id),{x:t.x,y:t.y});
}
function go(g,s,api){
 for(const n of [2.5,1,1]){g.time+=n;api.tick(g,s)}
}
test('orders are opt-in, atomic, capacity checked and persist across saves',()=>{
 const {c,g,s,orders:o,trade,depot}=setup();depot('Watch',450);
 for(let i=0;i<3;i++){g.time+=60;g.kingdom.tick(s)}
 assert.equal(s.raidMandate,undefined);assert.equal(s.frontierParties?.length||0,0);
 assert.equal(o.stock(g,s,{food:250,wood:155,iron:10,resin:15,crystal:2}).ok,true);
 for(const bad of [1.5,NaN,Infinity,-1,g.colonies.woodCapacity(s)+1])assert.equal(o.stock(g,s,{food:5,wood:bad}).ok,false);
 assert.equal(s.stockpile.food,250);
 assert.equal(trade.goals(g,s).resin,15);assert.equal(trade.reserves(g,s).wood,155);
 s.food=130;s.wood=170;
 assert.equal(c.ATSCities.governorStatus(g,s).priority,'food');
 s.food=270;s.wood=80;
 assert.equal(c.ATSCities.governorStatus(g,s).priority,'wood');
 assert.ok(o.network(g,s,'realm').ok);assert.ok(o.empower(g,s,{mode:'cautious',limit:15,works:true}).ok);
 const game=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=game.settlement(s.id);
 assert.equal(home.stockpile.crystal,2);assert.equal(home.supplyScope,'realm');assert.equal(o.settings(home).mode,'cautious');
 assert.ok(o.stock(game,home,{}).ok);assert.equal(home.stockpile,undefined);
});
test('stockpile protects automatic spending and shifts labor toward timber',()=>{
 const {g,s,people,orders:o}=setup();
 s.specialization='workshop';s.craftProgress=45;s.gearKits=s.siegeMaterials=0;
 assert.ok(o.stock(g,s,{wood:188,food:310}).ok);
 g.kingdom.tick(s);assert.equal(s.wood,190);assert.equal(s.gearKits,0);
 s._trees=[{id:'tree',hp:100}];s._berries=[];s.wood=145;
 g.colonies.assignJobs(s,people);
 assert.ok(s.lumberWorkers>=3,'workers gather above ordinary timber threshold');
 o.stock(g,s,{});s.craftProgress=45;
 g.time+=10;g.kingdom.tick(s);assert.equal(s.wood,133);assert.equal(s.gearKits,1);
});
test('a kingdom supply network includes small outposts, prevents duplicate orders and returns recalled cargo',()=>{
 const {g,s,village,orders:o,trade}=setup();
 const t=village('Lowlands',450,8),u=village('Reeds',950),v=village('Mist',-650);
 for(let i=0;i<7;i++)village('Waypost '+i,1800+i*600,7);
 s.food=240;t.food=12;t.wood=70;u.wood=0;
 assert.ok(o.stock(g,s,{food:210,wood:190}).ok);assert.ok(o.stock(g,t,{food:42}).ok);
 assert.ok(o.network(g,s,'realm').ok);assert.equal(g.settlements.filter(n=>o.scope(g,n)==='realm').length,11);
 assert.ok(o.distribute(g,s).ok);const m=o.trip(s);
 assert.equal(m.targetId,t.id);assert.equal(m.cargo.food,30);assert.equal(t.food,12);assert.equal(s.food,210);
 assert.equal(trade.needs(g,t).food,0);
 o.distribute(g,v);assert.equal(o.trip(v).targetId,u.id);
 assert.ok(o.recall(g,s).ok);assert.ok(m.returning);
 at(g,m,s);g.time++;g.kingdom.tickMissions(s);assert.equal(s.food,240);assert.equal(t.food,12);
 o.network(g,t,'pause');assert.equal(o.scope(g,t),'');assert.equal(o.scope(g,v),'realm');
 o.network(g,s,'leave');assert.equal(o.distribute(g,s).ok,false);
});
test('paused hand-authored routes stay paused, material deliveries respect reserves, survive save and unload once',()=>{
 const {c,g,s,village,orders:o,trade}=setup(),t=village('Ridge',500);
 s.forge.stock.iron=11;o.stock(g,s,{iron:7});o.stock(g,t,{iron:10});
 o.network(g,s,'realm');assert.ok(trade.connect(g,s,t.id,'iron').ok);
 s.tradeRoutes[0].paused=true;o.distribute(g,s);assert.equal(o.trip(s),undefined);
 s.tradeRoutes=[];o.distribute(g,s);assert.equal(s.forge.stock.iron,7);
 const game=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),source=game.settlement(s.id),dest=game.settlement(t.id);
 const m=o.trip(source);assert.equal(m.regaliaCargo.amount,4);at(game,m,dest);
 game.time++;game.kingdom.tickMissions(source);assert.equal(dest.forge.stock.iron,4);
 at(game,m,source);game.time++;game.kingdom.tickMissions(source);
 assert.equal(source.forge.stock.iron,7);assert.equal(dest.forge.stock.iron,4);assert.equal(o.trip(source),undefined);
});
test('a governor travels, stays appointed through councils, earns the raid and physically returns',()=>{
 const {c,g,s,chief,depot,api,orders:o}=setup(),site=depot('Orchard depot',370);
 assert.ok(o.recommend(g,s).ok);assert.ok(o.empower(g,s,{mode:'cautious',lead:true,aim:'raid-supplies'}).ok);
 const food=s.food;g.kingdom.tick(s);
 const p=s.frontierParties[0];
 assert.equal(p.captain,chief.id);assert.ok(p.members.includes(chief.id));assert.ok(chief.kingdomMission.leader);assert.ok(s.food<food);
 go(g,s,api);assert.equal(p.phase,'travel');
 g.time+=6;g.kingdom.tick(s);assert.equal(s.governorId,chief.id);assert.equal(p.phase,'travel');
 assert.ok(g.kingdom.travelTarget(chief).x>chief.x);
 at(g,p,site);
 for(let i=0;i<10&&p.phase!=='return';i++){g.time++;api.tick(g,s)}
 assert.ok(p.earned,JSON.stringify(p));assert.equal(site.frontierDepotLooted,true);
 at(g,p,s);g.time++;api.tick(g,s);g.time+=2;api.tick(g,s);
 assert.equal(chief.kingdomMission,undefined);assert.equal(chief.ledVictories,1);assert.equal(s.governorId,chief.id);
 assert.equal(s.frontierParties.length,0);assert.equal(s.frontierPartyHistory[0].led,true);
 assert.equal(c.ATSCities.eligible(g,s).includes(chief),true);
});

test('mature linked villages expand capacity through nine towns and a full kingdom reloads after unlinking',()=>{
 const {g,c,village,s,orders:o}=setup();
 for(let i=36;i<100;i++)assert.ok(g.makeApe(9,i,'settled',s.id));
 for(let i=1;i<6;i++)village('Neighbour '+i,500*i,100);
 assert.equal(g.populationLimit,2000);
 o.network(g,s,'realm');g.refreshSettlements();assert.equal(g.populationLimit,2250);
 for(let i=6;i<10;i++){
  const home=village('Ally '+i,500*i,100);
  o.network(g,home,'join');g.refreshSettlements();
  assert.equal(g.populationLimit,Math.min(3000,2250+250*(i-5)));
 }
 for(const t of g.settlements)o.network(g,t,'leave');
 g.refreshSettlements();assert.equal(g.populationLimit,3000);
 for(let i=g.population;i<3000;i++)assert.ok(g.makeApe(0,0,'follow'));
 assert.equal(g.makeApe(0,0,'follow'),null);
 const saved=JSON.parse(JSON.stringify(g.serialize()));
 const restored=c.ATSGame.fromJSON(saved);
 assert.equal(restored.populationLimit,3000);assert.equal(restored.population,3000);
 saved.apes.push({...saved.apes.at(-1),id:'over-cap'});
 assert.throws(()=>c.ATSGame.fromJSON(saved),/population limit/);
});
test('selecting the governor respects the guard reserve, personal safety and a home alarm',()=>{
 const {g,s,chief,depot,api,orders:o}=setup();depot('Berry',400);
 const all=api.options(g,s).guardsHome;
 s.frontierGuardReserve=all;
 const order={kind:'raid-supplies',targetId:'Berry',count:4,lead:true};
 assert.match(api.send(g,s,order).reason,/home defense/);
 delete s.frontierGuardReserve;
 chief.towerId='keep';assert.equal(api.send(g,s,order).ok,false);chief.towerId=null;
 assert.ok(api.send(g,s,order).ok);
 const p=s.frontierParties[0];go(g,s,api);
 assert.equal(p.members.length,5);
 const [entry]=o.forces(g);assert.equal(entry.id,p.id);assert.equal(entry.captain,chief);
 assert.equal(entry.order,'Attacking');assert.equal(entry.target.x,400);
 at(g,p,{x:350,y:0});s.attack=true;g.time+=1;api.tick(g,s);
 assert.equal(p.phase,'return');assert.equal(o.forces(g)[0].order,'Returning home');
 assert.ok(chief.kingdomMission.returning);
});
test('standing orders avoid dangerous sites and can authorize public works independently',()=>{
 const {g,s,chief,depot,orders:o}=setup();
 const t=depot('Fort',440);t.city=true;
 s.builders=3;s.stores=0;s.governorFocus='supply';s.stockpile={wood:189};
 const mode={mode:'cautious',aim:'raid-supplies',lead:false,works:true,limit:24};
 assert.ok(o.empower(g,s,mode).ok);assert.equal(o.recommend(g,s).ok,false);
 o.tick(g,s);assert.equal(s.frontierParties,undefined);assert.ok(!s.projects.some(p=>p.authorizedBy));
 s.stockpile.wood=50;g.time+=40;o.tick(g,s);
 assert.ok(s.projects.some(p=>p.authorizedBy===chief.id));
 assert.ok(o.empower(g,s,{...mode,mode:'bold'}).ok);assert.ok(o.recommend(g,s).ok);
 g.time+=40;o.tick(g,s);assert.equal(s.frontierParties?.length,1);
 assert.equal(chief.kingdomMission,undefined);
});
test('a provincial party interleaves allied residents and each village protects its own reserves',()=>{
 const {g,c,village,s,people,depot,api,orders:o}=setup();
 for(let i=36;i<125;i++)g.makeApe(6,i,'settled',s.id);
 const donors=[village('Glen',340,128),village('Root',640,126)];
 s.archGovernorId=s.governorId;s.facilities.push({kind:'governmentHall',hp:120,stage:4});
 s.food=1100;
 for(const t of donors)t.regionSeatId=s.id;
 assert.equal(c.ATSRegions.members(g,s).length,3);
 assert.ok(o.network(g,s,'province').ok);assert.equal(o.scope(g,s),o.scope(g,donors[1]));
 const pool=api.options(g,s,{includeAllies:true,lead:true});
 assert.equal(pool.available,48);depot('Camp',400);
 const order={kind:'raid-supplies',count:48,targetId:'Camp',includeAllies:true,lead:true,delegated:true};
 const prev=s.food;donors[0].stockpile={food:Math.floor(donors[0].food)};
 assert.equal(api.send(g,s,order).ok,false);assert.equal(s.food,prev);assert.equal(people[0].kingdomMission,undefined);
 delete donors[0].stockpile;
 const result=api.send(g,s,order);
 assert.ok(result.ok,result.reason);const p=s.frontierParties[0];assert.equal(p.members.length,49);
 for(const t of [s,...donors]){assert.ok(p.members.some(id=>g.apesById.get(id).settlementId===t.id));const inv=api.options(g,t);assert.ok(inv.guardsHome>=inv.reserve)}
});
