'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const {loadEngine}=require('./performance-harness.cjs');
function setup(names=['Oak','Ash','Elm']){
 const c=loadEngine();
 c.ATSRenderer=class{};c.ATSKingdomUI={};
 for(const file of ['cities','regions'])vm.runInContext(fs.readFileSync(path.join(__dirname,'..',file+'.js'),'utf8'),c);
 const g=new c.ATSGame('REGION');
 Object.assign(g.world,{getSites:()=>[],getObjects:()=>[],terrain:()=>({biome:'forest',water:false}),blocked:()=>false,lineClear:()=>true,settlementPlot:()=>({valid:true,trees:[],blocked:[]})});
 const towns=names.map((name,i)=>({name,id:name,x:i*900,y:0,level:8,radius:300,food:900,wood:400,livingFounding:true}));
 g.settlements.push(...towns);
 for(const s of towns)for(let i=0;i<100;i++)g.makeApe(s.x,s.y,'settled',s.id);
 g.syncIndexes();g.refreshSettlements();
 for(const s of towns){g.colonies.init(s);g.kingdom.ensure(s)}
 const [s,t,u]=towns;
 Object.assign(g.king,{x:s.x,y:s.y});
 return {c,g,s,t,u,R:c.ATSRegions,a:g.settlementMembers.get(s.id)[0]};
}
test('leadership costs are charged once, pause in raids and persist until manual appointment',()=>{
 const {c,g,s,R,a}=setup();
 s.wood=149;assert.equal(R.train(g,s,a.id).ok,false);
 s.wood=220;s.food=500;assert.ok(R.train(g,s,a.id).ok);
 assert.equal(R.train(g,s,a.id).ok,false);
 assert.equal(s.wood,70);assert.equal(s.food,300);
 g.time+=40;R.tick(g,s);s.attack=true;g.time+=60;R.tick(g,s);
 assert.equal(s.leadershipCourse.remaining,50);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=loaded.settlement(s.id);
 home.attack=false;loaded.time+=51;R.tick(loaded,home);
 assert.equal(home.leadershipCourse,undefined);
 assert.equal(loaded.apesById.get(a.id).trainingLevel,2);
 assert.equal(home.governorId==null,true);
 assert.ok(c.ATSCities.appoint(loaded,home,a.id).ok);
});
test('Hall gates, regional armor, unique membership, production, suspension and saved charters',()=>{
 const {c,g,s,t,u,R,a}=setup();
 g.applyTraining(a,2);assert.ok(c.ATSCities.appoint(g,s,a.id).ok);
 s.population=99;assert.equal(R.build(g,s).ok,false);
 s.population=100;const order=R.build(g,s);assert.ok(order.ok,order.reason);
 assert.equal(R.build(g,s).ok,false);assert.equal(R.promote(g,s,t.id).ok,false);
 const p=s.projects.find(p=>p.id===order.projectId);
 g.colonies.complete(s,p);s.projects=s.projects.filter(q=>q!==p);
 assert.equal(R.hall(g,s).built,1);assert.equal(R.build(g,s).ok,false);
 t.population=99;assert.equal(R.promote(g,s,t.id).ok,false);
 t.population=100;const health=a.maxHp;
 assert.ok(R.promote(g,s,t.id).ok);assert.equal(a.outfit.body,'heavyArmor');assert.ok(a.maxHp>health);
 assert.equal(R.promote(g,t,u.id).ok,false);assert.ok(R.attach(g,s,u.id).ok);
 assert.equal(R.members(g,s).length,3);assert.equal(R.bonus(g,u),1.2);
 assert.equal(g.kingdom.modifiers(t).food,1.2);assert.equal(g.kingdom.modifiers(s).construction,1.32);
 assert.ok(R.detach(g,s,u.id).ok);assert.equal(R.bonus(g,u),1);
 t.population=99;assert.equal(R.members(g,s).length,0);assert.equal(R.bonus(g,s),1);
 t.population=100;const hall=s.facilities.find(f=>f.kind==='governmentHall');
 hall.hp=0;assert.equal(R.bonus(g,t),1);hall.hp=hall.maxHp;
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=loaded.settlement(s.id);
 assert.equal(R.members(loaded,home).length,2);assert.equal(loaded.apesById.get(a.id).maxHp,a.maxHp);
 loaded.apesById.get(a.id).hp=0;R.tick(loaded,home);
 assert.equal(R.capital(loaded,loaded.settlement(t.id)),null);
});
test('a deployed Arch Governor retains office and both village contingents across save and recall',()=>{
 const {c,g,s,t,R,a}=setup();
 vm.runInContext(fs.readFileSync(path.join(__dirname,'../regional-forces.js'),'utf8'),c);
 g.applyTraining(a,2);c.ATSCities.appoint(g,s,a.id);
 const order=R.build(g,s),p=s.projects.find(p=>p.id===order.projectId);
 g.colonies.complete(s,p);s.projects=s.projects.filter(q=>q!==p);
 assert.ok(R.promote(g,s,t.id).ok);
 const sent=c.ATSRegionalForces.send(g,s,'king');assert.ok(sent.ok,sent.reason);
 const game=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),seat=game.settlement(s.id);
 c.ATSCities.govern(game,seat);
 assert.equal(seat.governorId,a.id);assert.equal(R.members(game,seat).length,2);
 assert.equal(game.apesById.get(a.id).kingdomMission.role,'expedition');
 assert.ok(game.settlementMembers.get(t.id).some(p=>p.kingdomMission?.role==='expedition'));
 c.ATSRegionalForces.recall(game,seat);
 assert.ok(game.apesById.get(a.id).kingdomMission.returning);
 c.ATSCities.appoint(game,seat,null);
 assert.equal(R.capital(game,game.settlement(t.id)),null);
});

function provinces(){
 const env=setup(['Birch','Maple','Pine','Willow','Alder','Spruce']);
 const {g,c,R}=env;
 vm.runInContext(fs.readFileSync(require.resolve('../regional-forces.js'),'utf8'),c);
 const [west,low,east,high]=g.settlements;
 for(const [seat,town] of [[west,low],[east,high]]){
  const [a,b]=g.settlementMembers.get(seat.id);
  g.applyTraining(a,2);g.applyTraining(b,2);
  assert.ok(c.ATSCities.appoint(g,seat,a.id).ok);
  seat.facilities.push({id:seat.id+'-hall',kind:'governmentHall',hp:500,stage:4,x:seat.x,y:seat.y+45});
  assert.ok(R.promote(g,seat,town.id).ok);
 }
 return {...env,west,east,low,high};
}

test('independent mandates, village transfers and suspended provinces survive saving',()=>{
 const {g,c,R,west,low,east,high}=provinces();
 const [first,second]=R.overview(g);
 assert.notEqual(first.color,second.color);
 assert.equal(first.governor.id,west.governorId);
 assert.equal(first.members.length,2);
 assert.equal(R.attach(g,west,high.id).ok,false);
 assert.equal(R.transfer(g,west,west.id,east.id).ok,false);
 assert.equal(R.setPolicy(g,low,'trade').ok,false);
 assert.equal(R.setPolicy(g,west,'__proto__').ok,false);
 assert.ok(R.setPolicy(g,west,'build').ok);
 assert.ok(R.setPolicy(g,east,'harvest').ok);
 assert.equal(g.kingdom.modifiers(low).construction,1.5);
 assert.equal(g.kingdom.modifiers(low).workshop,1.5);
 assert.equal(g.kingdom.modifiers(high).workshop,1.2);
 assert.equal(g.kingdom.modifiers(high).food,1.5);
 assert.ok(R.rename(g,east,'  Star   Valley ').ok);
 assert.ok(R.transfer(g,west,low.id,east.id).ok);
 assert.equal(R.policy(g,west),null);
 assert.equal(g.kingdom.modifiers(low).construction,1.2);
 assert.equal(g.kingdom.modifiers(low).food,1.5);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const [w,e]=R.overview(loaded);
 assert.equal(w.active.length,0);assert.equal(e.active.length,3);
 assert.equal(e.name,'Star Valley');assert.equal(e.color,second.color);
 assert.equal(e.policy,'Grower');
 assert.equal(R.capital(loaded,loaded.settlement(low.id)),e.seat);
 e.seat.facilities.find(f=>f.kind==='governmentHall').hp=0;
 assert.equal(R.policy(loaded,loaded.settlement(low.id)),null);
 assert.equal(R.transfer(loaded,e.seat,low.id,w.seat.id).ok,true);
 assert.equal(R.policy(loaded,w.seat),'build');
});

test('deputies stay home, inherit a lost seat and never override a deliberate dismissal',()=>{
 const {g,c,R,west,low,east,high}=provinces();
 const [deputy]=R.deputies(g,west);
 assert.equal(R.nominate(g,east,deputy.id).ok,false);
 assert.ok(R.nominate(g,west,deputy.id).ok);
 assert.ok(R.setPolicy(g,west,'scout').ok);
 assert.equal(g.kingdom.modifiers(low).scout,1.35);
 assert.equal(g.kingdom.available(west).includes(deputy),false);
 assert.ok(c.ATSRegionalForces.send(g,west,'king').ok);
 assert.equal(deputy.kingdomMission,undefined);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const home=loaded.settlement(west.id);
 loaded.apesById.get(home.archGovernorId).hp=0;
 c.ATSCities.govern(loaded,home);
 assert.equal(home.archGovernorId,deputy.id);
 assert.equal(home.governorId,deputy.id);
 assert.equal(home.archDeputyId,undefined);
 assert.equal(home.regionalExpedition,undefined);
 assert.equal(R.policy(loaded,loaded.settlement(low.id)),'scout');
 assert.equal(R.policy(loaded,loaded.settlement(east.id)),'balanced');
 assert.ok(R.nominate(g,east,R.deputies(g,east)[0].id).ok);
 c.ATSCities.appoint(g,east,null);
 assert.equal(R.capital(g,high),null);
 assert.equal(east.archDeputyId,undefined);
});

test('Marshal splits real aid across threatened towns without drafting neighboring provinces',()=>{
 const {g,c,R,west,east,low,high}=provinces();
 const [,,,,a,b]=g.settlements;
 for(const s of [a,b])assert.ok(R.attach(g,west,s.id).ok);
 assert.ok(R.setPolicy(g,west,'defense').ok);
 assert.equal(g.kingdom.modifiers(low).defense,.88);
 for(const s of [low,a,high])s.frontierAlarm={x:s.x,y:s.y,until:g.time+20,weight:3};
 assert.equal(c.ATSRegionalForces.send(g,west,'king').ok,false);
 c.ATSRegionalForces.tick(g);
 const deployed=g.apes.filter(a=>a.kingdomMission?.role==='support');
 assert.deepEqual(new Set(deployed.map(a=>a.kingdomMission.targetId)),new Set([low.id,a.id]));
 assert.ok(deployed.every(a=>a.kingdomMission.capitalId===west.id));
 assert.ok(!g.settlementMembers.get(east.id).some(a=>a.kingdomMission));
});
