import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { restoreKingdom, slots, deposit, gain, pay, pack, profile, raisePup, yieldAtDawn, ITEMS, EXPANSION, ROOMS, RECIPES, PACKS, workerLimit } from "./hearthmouse-kingdom-core.mjs";
import { SITES } from "./hearthmouse-kingdom-routes.mjs";
import { sources } from "./hearthmouse-kingdom.mjs";
import { supplyModel } from "./hearthmouse-kingdom-goods.mjs";
import { dispatch, tripPlan, tickWorker, recall, recovering } from "./hearthmouse-kingdom-expeditions.mjs";
import { newCampaign } from "./hearthmouse-giant-campaign-core.mjs";
const {I}=bundledRuntime();

test("all ingredients have a physical source and valid geometry on each plan",()=>{
  const costs=[...EXPANSION,...PACKS.map(p=>p[1]),...RECIPES.map(p=>p[1]),...Object.values(ROOMS).map(p=>p[1]),...SITES.map(s=>s.cost)];
  const ids=new Set(costs.flatMap(cost=>Object.keys(cost)));
  for(let layout=0;layout<5;layout++){
    const found=new Set(sources(layout).map(s=>s.item));
    found.add("silk"); // gathered directly from active webs
    assert.deepEqual(found,new Set(Object.keys(ITEMS)));
    assert.deepEqual(ids,found);
  }
  for(const id of ids){
    const model=supplyModel(I,id);
    assert.ok(model.geometry.boundingSphere.radius>.005,id);
    for(const a of Object.values(model.geometry.attributes))assert.ok(a.array.every(Number.isFinite));
    model.material.dispose();model.geometry.dispose();
  }
});
test("tools persist, the journal and workshop share one balance, and purchases are atomic",()=>{
  const k=restoreKingdom(),c=newCampaign();
  assert.ok(pack(k,"thread",3));
  assert.ok(pack(k,"thread",2));
  assert.equal(slots(k),1);
  assert.equal(pack(k,"metal",1),false);
  assert.ok(pack(k,"needle",1));
  deposit(k,c);deposit(k,c);
  assert.equal(c.thread,5);
  assert.equal(pay(k,c,{thread:4,needle:1,resin:1}),false);
  assert.equal(c.thread,5);
  assert.ok(pay(k,c,SITES.find(s=>s.id==="rope").cost));
  assert.equal(k.stock.needle,1);
  assert.equal(c.thread,2);
  assert.ok(pack(k,"wood",2));
  assert.equal(slots(k),2);
});
test("legacy colonies retain their population, corrupt inventory is discarded, retries have isolated records",()=>{
  assert.equal(workerLimit(restoreKingdom(undefined,19)),24);
  const baseline=restoreKingdom({capacity:1,stock:{needle:1,silk:-1,fish:3},rooms:["hall","bad","hall"],built:["hole"],bag:{acorn:5}});
  assert.equal(baseline.capacity,2);
  assert.deepEqual(baseline.stock,{needle:1});
  assert.deepEqual(baseline.bag,{});
  assert.deepEqual(baseline.rooms,["hall"]);
  profile(baseline,"pip").xp=5;
  const again=restoreKingdom(baseline);
  again.stock.needle=3;again.built.push("vent");again.mice.pip.xp++;
  assert.deepEqual(baseline.built,["hole"]);
  assert.equal(baseline.stock.needle,1);
  assert.equal(baseline.mice.pip.xp,5);
});
function fixture(){
  const member={id:"pip",name:"Pip",alive:true};
  const m={member,task:"waiting",rig:{root:new I.Group(),update(){}}};
  const site={item:"leaf",room:"backyard",id:"garden",x:4,y:0,z:7,area:"Porch"};
  const e={snapshot:{phase:"foraging",night:4,deliveredTonight:0,stockpile:3,population:2,summary:{newMice:[]}},
    world:{nestDeposit:new I.Vector3()},kingdom:restoreKingdom(),__giantCampaign:newCampaign(),
    gathering:[site],playerPosition:new I.Vector3(),playerElevation:0,time:0,mice:[m],colony:[member],
    createNewMouse:()=>({id:"new",name:"Fig",alive:true}),notifyBurrow(){}};
  return {e,m,site,k:e.kingdom,c:e.__giantCampaign};
}
test("nursery consumes stored meals, raises a pup and unlocks the worker after a night of rest",()=>{
  const {k,e,c}=fixture();
  k.rooms.push("nursery","garden","cistern");
  e.snapshot.phase="summary";
  assert.equal(raisePup(e),false);
  gain(k,c,"fabric",1);gain(k,c,"acorn",1);
  assert.ok(raisePup(e));
  assert.equal(e.snapshot.winterGoal,24);
  assert.equal(e.snapshot.stockpile,0);
  assert.equal(k.stock.acorn,0);
  const pup={member:e.colony.at(-1)};
  e.snapshot.night++;
  assert.equal(recovering(e,pup),"Pup");
  e.snapshot.night++;
  assert.equal(recovering(e,pup),"");
  c.roles.pip="gardener";yieldAtDawn(e);
  assert.equal(e.snapshot.deliveredTonight,5);
});
test("expeditions award only on return and routes reduce exposure",()=>{
  const {k,e,m,site,c}=fixture();
  const exposed=tripPlan(e,site,[m]);
  k.rooms.push("oak","depot");c.roles.pip="leader";
  const safe=tripPlan(e,site,[m]);
  assert.ok(safe.risk<exposed.risk && safe.seconds<exposed.seconds);
  assert.ok(dispatch(e,site,[m]));
  assert.equal(dispatch(e,site,[m]),false);
  e.playerPosition.copy(m.trip.target.mesh.position);m.rig.root.position.copy(e.playerPosition);
  tickWorker(e,m,.02);
  assert.equal(k.stock.leaf,undefined);
  assert.equal(m.trip.back,true);
  m.rig.root.position.copy(e.world.nestDeposit);
  tickWorker(e,m,.02);
  assert.equal(k.stock.leaf,3);
  assert.equal(profile(k,"pip").xp,2);
  assert.equal(tickWorker(e,m,.02),false);
});
test("recall never grants uncollected supplies and stranded helpers wait for a rescue",()=>{
  const {k,e,m,site}=fixture();
  assert.ok(dispatch(e,site,[m]));recall(e,m);tickWorker(e,m,.02);
  assert.equal(k.stock.leaf,undefined);
  assert.ok(dispatch(e,site,[m]));
  m.trip.risk=1;m.rig.root.position.copy(m.trip.target.mesh.position);
  tickWorker(e,m,.02);
  assert.equal(m.trip.stranded,true);
  assert.equal(profile(k,"pip").injured,2);
  yieldAtDawn(e);
  assert.equal(recovering(e,m),"Recovering");
});
