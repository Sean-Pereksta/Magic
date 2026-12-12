'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),vm=require('node:vm');
const {loadEngine,setupScenario}=require('./performance-harness.cjs');
function engine(){
 const env=loadEngine();
 for(const name of ['frontier-land','human-cities','city-response','city-defenses','grand-battles',
  'regions','regional-forces','frontier-war','human-fronts','field-armies']){
  vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),env,{filename:name+'.js'});
 }
 return env;
}
function coalition(){
 const env=engine(),g=setupScenario(env,{apes:200,humans:0,villages:2,economy:true}),[first,v]=g.settlements;
 const api=env.ATSHumanFronts;
 function site(id,city,x,y) {
  const p=g.findOpen(x,y,12);
  const s={id,city,name:id,type:city?'town':'forwardBase',tier:4,...p,objects:[],guards:12,
   districts:[{id:'plaza',...p},{id:'gate',...p}],radius:170,known:true,spawned:true,strength:34};
  g.world.sites.set(id,s);
  for(let i=0;i<s.guards;i++)g.makeHuman(s.x+i%4*6,s.y+Math.floor(i/4)*6,s);
  for(const type of ['depot','radio','barracks','commandHouse','generator']){
   const key=id+'-'+type;
   s.objects.push(key);
   g.world.objects.set(key,{id:key,type,siteId:id,discovered:true,hp:300,maxHp:300,x:x+95,y:y+50});
  }
  return s;
 }
 const city=site('Port',true,v.x+550,v.y),base=site('Gate',false,v.x-370,v.y+180);
 g.syncIndexes();env.ATSTrade={routes:()=>[{source:first,target:v,route:{}}]};
 const clock=(time,game=g)=>{game.time=time;env.ATSFrontierWar.tick(game)};
 return {env,g,api,v,city,base,clock};
}
test('a two-banner campaign pays for each real marcher, takes the trade approach, and retains both rosters on reload',()=>{
 const {env,g,api,city,base,v,clock}=coalition();
 const before=g.humans.map(h=>h.id),stock=api.provisions(g,city).amount;
 clock(0);
 const c=city.frontierCampaign;
 assert.equal(c.plan.partnerId,base.id);
 assert.equal(c.plan.route,true);
 assert.equal(c.target,v.id);
 assert.equal(api.threats(g).length,2);
 clock(90);
 assert.equal(c.phase,'assembly');
 assert.ok(c.plan.sent);
 const home=c.members.filter(id=>g.humansById.get(id).siteId===city.id).length;
 const relief=c.members.length-home;
 assert.ok(home>=8&&relief>=2);
 assert.deepEqual(g.humans.map(h=>h.id),before);
 assert.equal(api.provisions(g,city).amount,stock-home);
 assert.equal(api.provisions(g,base).amount,16-relief);
 clock(120);clock(121);
 const threats=api.threats(g);
 assert.deepEqual({...threats.find(t=>t.siteId===base.id).goal},{...c.plan.via});
 const restored=env.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 const loaded=restored.world.sites.get(city.id).frontierCampaign;
 assert.deepEqual([...loaded.members],[...c.members]);
 assert.equal(restored.humans.filter(h=>h.frontierBanner===c.id).length,c.members.length);
 assert.equal(api.threats(restored).length,2);
 restored.damageObject(restored.world.objects.get(base.id+'-radio'),1000,restored.king);
 clock(122,restored);
 assert.ok(loaded.plan.recalled);
 assert.equal(api.threats(restored).length,1);
 assert.ok(restored.humans.every(h=>h.siteId!==base.id||!h.frontierBanner));
});
test('damaging a support depot denies the second banner, and losing the command court ends the campaign',()=>{
 const {g,api,city,base,clock}=coalition();
 clock(1);const c=city.frontierCampaign;
 g.damageObject(g.world.objects.get(base.id+'-depot'),500,g.king);
 clock(91);
 assert.equal(c.phase,'assembly');
 assert.equal(c.plan.recalled,true);
 assert.equal(api.threats(g).length,1);
 assert.ok(c.members.every(id=>g.humansById.get(id).siteId===city.id));
 g.damageObject(g.world.objects.get(city.id+'-commandHouse'),500,g.king);
 clock(92);clock(500);
 assert.equal(city.frontierCampaign,undefined);
 assert.ok(g.humans.every(h=>!h.frontierBanner));
});
test('a sleeping relief roster cannot exceed active limits or spend stock on an unsuccessful dispatch',()=>{
 const {g,api,base,clock,city}=coalition();
 base.sleepingHumans=g.humans.filter(h=>h.siteId===base.id);
 g.humans=g.humans.filter(h=>h.siteId!==base.id);g.syncIndexes();
 g.activeHumanCapacity=()=>g.humans.length+1;
 const stock=api.provisions(g,base).amount;
 clock(0);clock(90);
 assert.equal(base.sleepingHumans.length,12);
 assert.equal(api.provisions(g,base).amount,stock);
 assert.equal(city.frontierCampaign.plan.recalled,true);
});
test('a depleted base keeps its home watch and a destroyed depot leaves previously earned rations intact',()=>{
 const {g,api,base,clock,city}=coalition();
 g.humans.filter(h=>h.siteId===base.id).slice(3).forEach(h=>h.prisonResponse=true);
 clock(0);
 assert.equal(city.frontierCampaign.plan.partnerId,undefined);
 assert.ok(api.pay(g,base,8));
 g.time=90;
 assert.equal(api.provisions(g,base).amount,10);
 g.damageObject(g.world.objects.get(base.id+'-depot'),500,g.king);
 g.time=210;
 assert.equal(api.provisions(g,base).amount,10);
});
test('scouting reveals only real objectives and a disabled power district limits further city responses',()=>{
 const env=engine(),g=new env.ATSGame('CIVIC'),api=env.ATSHumanFronts;
 Object.assign(g.king,{x:4992,y:384});
 g.world.ensure(g.king.x,g.king.y,1280);g.spawnSites();g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
 const s=g.world.sites.get('site:6,0');
 const house=s.objects.map(id=>g.world.objects.get(id)).find(o=>o.civilian);
 const before=g.world.chunks.size;
 assert.equal(api.objectives(g,s).length,0);
 assert.equal(api.canTarget(g,house),false);
 assert.equal(g.world.chunks.size,before);
 g.world.reveal(s.x,s.y,900);
 const objectives=api.objectives(g,s);
 const court=objectives.find(o=>o.type==='commandHouse');
 assert.equal(court.objectId,s.commandCourtId);
 assert.equal(api.canTarget(g,g.world.objects.get(court.id)),true);
 assert.equal(api.canTarget(g,house),false);
 assert.equal(api.canTarget(g,{...g.world.objects.get(court.id)}),false);
 assert.equal(api.canTarget(g,undefined),false);
 const tick=t=>{g.time=t;env.ATSCityResponse.tick(g)};
 tick(1);tick(30);assert.equal(s.cityResponse.stage,3);
 const generator=g.world.objects.get(objectives.find(o=>o.type==='generator').id);
 g.damageObject(generator,1000,g.king);
 tick(35);assert.equal(s.cityResponse.stage,1);
 assert.equal(api.provisions(g,s).supplying,false);
 assert.equal(api.canTarget(g,generator),false);
 assert.ok(api.objectives(g,s).find(o=>o.id===generator.id).down);
});
test('a distant field army scouts a city and wakes its defenders while the King stays home',()=>{
 const env=engine(),g=new env.ATSGame('CIVIC'),api=env.ATSHumanFronts;
 g.world.ensure(4992,384,1280);
 const s=g.world.sites.get('site:6,0');
 for(let i=0;i<4;i++)g.makeApe(s.x+i*3,s.y,'hold');
 g.syncIndexes();g.apeGrid.rebuild(g.apes,g.king);
 const force=env.ATSFieldArmies.create(g,{count:4});
 assert.ok(force);
 g.buildRelevance();
 assert.ok(s.known);
 assert.ok(g._armySites.has(s));
 g.spawnSites();env.ATSCityResponse.tick(g);
 assert.ok(s.spawned&&s.cityResponse.stage>0);
 assert.equal(g.king.x,0);
 assert.ok(g.humans.some(h=>h.siteId===s.id));
 const target=api.objectives(g,s).find(o=>o.type==='commandHouse');
 assert.ok(target);
 assert.ok(env.ATSFieldArmies.order(g,force.id,'target',target));
 assert.ok(g.apes.every(a=>g.siege.groupFor(a).orders[0].targetId===target.id));
});
