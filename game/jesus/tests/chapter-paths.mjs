import assert from "node:assert/strict";
import { AssetManager, HAZARD_ART } from "../js/assets/asset-manager.js";
import { enemyArt } from "../js/enemies/specialists.js";
import { COMBOS, MIRACLES } from "../js/powers/miracles.js";
import { syncHazards } from "../js/physics.js";
import { JOURNEY_NODES } from "../js/world/journey.js";
import { ENDLESS_EVENTS } from "../js/world/endless-events.js";
import { routesForChapter } from "../js/world/chapter-paths.js";
import { CHAPTER_ROOMS, FORKS, SIGNATURES } from "../js/world/chapter-rooms.js";
import { createLevel, updateWorldStreaming, persistWorldState, restoreWorldState, LAYOUT_VERSION } from "../js/world/generator.js";
import { routeProofKey } from "../js/world/route-proof-key.js";
import { ROUTE_PROOFS } from "../js/world/route-proofs.js";

const proofs=room=>ROUTE_PROOFS[routeProofKey(room)];
assert.equal(LAYOUT_VERSION,6);
for(const r of CHAPTER_ROOMS)assert.ok(proofs(r)?.valid,"geometry/controller proof required for "+r.id);
for(const room of Object.values(SIGNATURES)){
  const proof=proofs(room);
  assert.ok(proof.dynamic&&proof.baseAbilities);
  assert.equal(proof.phaseProofs.length,4);
}
for(const room of FORKS){
  // Prove both complete routes, including the return, with the base controller.
  const edges=proofs(room).edges;
  const check=ids=>ids.slice(1).every((id,i)=>edges.some(([a,b])=>a===ids[i]&&b===id));
  assert.ok(check([0,1,2,3,4,5,6,7,8]),room.name+" main route");
  assert.ok(check(room.tags.includes("cave")?[0,1,2,10,11,12,13,14,7,8]:[0,1,9,10,11,12,13,14,7,8]),room.name+" alternate route");
}

const expeditions=new Set();
const assetManager=new AssetManager(),powerTypes=new Set(),combos=new Set(),events=new Set(),miniTypes=new Set();
const byIdentity=w=>w.chunkPlan.map(c=>[c.moduleId,c.event,c.supplies,c.miniGuardian,c.guardian,c.requiredGuardian]);
const sectionAt=(world,descriptor)=>{
  updateWorldStreaming(world,descriptor.x+64);
  assert.ok(world.chunks.length<=4);
  return world.chunks.find(c=>c.index===descriptor.index);
};
for(const node of JOURNEY_NODES){
  const chapter=node.id;
  const {traversal,moving,trials,forks,chambers}=routesForChapter(chapter);
  assert.deepEqual([traversal.length,moving.length,trials.length,forks.length,chambers.length],[28,12,15,6,8]);
  const layouts=new Set();
  for(const seed of [2,548,689,2176,102451,0xfedcba]){
    const options={chapter,seed};
    const w=createLevel(options),plan=w.chunkPlan;
    assert.equal(w.chapter,chapter);
    assert.equal(w.biome,node.region);
    assert.equal(w.bossId,node.bossId);
    assert.equal(w.chunkCount,node.chunks);
    assert.ok(w.routeValid);
    assert.equal(new Set(plan.map(d=>d.district)).size,5);
    assert.equal(plan.at(-1).district,node.landmark);
    assert.equal(plan.filter(d=>d.gateEncounter).length,2);
    assert.deepEqual(plan.filter(d=>d.signature).map(d=>d.moduleId),["sign-"+chapter]);
    assert.ok(plan.every(d=>!d.eventId));
    assert.ok(w.checkpoints.some(c=>c.optional));
    assert.equal(new Set(plan.flatMap(d=>d.event?[d.event]:[])).size,4);
    assert.ok(plan.some(d=>d.moduleId.startsWith("fork-")&&d.tags.includes("cave")));
    assert.ok(plan.some(d=>d.moduleId.startsWith("fork-")&&d.tags.includes("vertical")));
    layouts.add(JSON.stringify(byIdentity(w)));
    const assets=new Set(assetManager.planLevel(w));
    const ids=new Set(),mini=[],water=[],vines=[];
    let secrets=0;
    for(const descriptor of plan){
      const c=sectionAt(w,descriptor);
      assert.equal(c.pickups.length,descriptor.collectibleCount);
      for(const checkpoint of w.checkpoints.filter(c=>c.optional&&c.chunkIndex===descriptor.index)){
        assert.ok(c.platforms.some(p=>p.id===checkpoint.groundId&&p.trail&&p.y===checkpoint.floorY));
      }
      const dry=c.platforms.find(p=>p.entry);
      assert.equal(dry.x,c.x);
      assert.ok(dry.w>=300);
      assert.ok(c.platforms.some(p=>p.exit&&p.x+p.w===c.x+c.width));
      if(c.event)events.add(c.event);
      for(const [name,a,b] of COMBOS)if(c.supplies.includes(a)&&c.supplies.includes(b))combos.add(name);
      for(const p of c.pickups){
        assert.ok(!ids.has(p.id),p.id);
        ids.add(p.id);powerTypes.add(p.type);
        if(p.secret)secrets++;
      }
      for(const e of c.enemies){
        if(e.miniGuardian){mini.push(e.miniGuardian);miniTypes.add(e.lineage.name);}
        assert.ok(assets.has("enemy-"+enemyArt(e.type)+"-move"),e.type+" should be preloaded");
      }
      for(const h of c.hazards){
        if(HAZARD_ART[h.type])assert.ok(assets.has(HAZARD_ART[h.type]),chapter+" streamed "+h.type);
        if(h.swim)water.push(h);
      }
      vines.push(...c.vines);
      assert.ok(c.vines.every(v=>v.w>0&&v.h>0&&v.x>=c.x&&v.x+v.w<c.x+c.width));
      if(c.signature&&chapter==="storm")assert.ok(c.hazards.some(h=>h.updraft));
      if(c.signature&&chapter==="sea")assert.ok(c.movers.every(m=>m.vehicle==="boat"));
      if(c.signature&&chapter==="gates")assert.ok(c.movers.filter(m=>m.motion==="timed").length>=4);
    }
    assert.deepEqual(mini,[1,2,3]);
    assert.equal(w.totalSecrets,secrets);
    assert.equal(w.totalCollectibles,ids.size);
    assert.ok(secrets>=5);
    if(["jordan","sea"].includes(chapter)){
      assert.ok(water.length>5);
      assert.ok([...ids].some(id=>id.endsWith(":pearl")));
    }
    if(chapter==="jordan"){
      const tide=water.find(h=>h.tideRange);
      syncHazards({hazards:[tide]},tide.tidePeriod*.25);
      const trough=tide.y;
      syncHazards({hazards:[tide]},tide.tidePeriod*.75);
      assert.ok(trough-tide.y>=260);
    }
    if(["jordan","cedar"].includes(chapter))assert.ok(vines.length>4);
    if(seed===2){
      const peaceful=createLevel({...options,peaceful:true});
      assert.ok(peaceful.checkpoints.length>w.checkpoints.length);
      assert.ok(peaceful.chunkPlan.every(d=>!d.requiredGuardian));
      for(const c of peaceful.checkpoints){
        const section=sectionAt(peaceful,peaceful.chunkPlan[c.chunkIndex]);
        assert.ok(section.platforms.some(p=>p.id===c.groundId&&!p.temporary));
      }
      const section=sectionAt(w,plan.find(d=>d.signature));
      const prize=section.pickups.find(p=>p.id.includes(":gift:"));
      prize.collected=true;w.time=43;
      const snapshot=persistWorldState(w);
      assert.equal(snapshot.chapter,chapter);
      const resumed=createLevel({...options,abilities:{wings:true,sandals:true}});
      restoreWorldState(resumed,snapshot,section.x+64);
      assert.deepEqual(byIdentity(resumed),byIdentity(w));
      assert.ok(resumed.pickups.find(p=>p.id===prize.id)?.collected);
      assert.equal(resumed.time,43);
      const other=JOURNEY_NODES.find(n=>n.region===node.region&&n.id!==chapter);
      if(other){
        const cross=createLevel({...options,chapter:other.id});
        restoreWorldState(cross,snapshot);
        assert.equal(cross.time,0,"a shared atlas cannot share progress");
      }
    }
  }
  assert.equal(layouts.size,6);
  for(let chunkCount=6;chunkCount<=12;chunkCount++){
    const w=createLevel({chapter,chunkCount,mode:"endless",seed:1127+chunkCount});
    assert.equal(w.chunkCount,chunkCount);
    assert.ok(w.routeValid&&w.chunkPlan.some(d=>d.signature)&&w.chunkPlan.some(d=>d.event));
    const featured=w.chunkPlan.filter(d=>d.eventId);
    assert.equal(featured.length,1);
    const d=featured[0],event=ENDLESS_EVENTS[d.eventId];
    expeditions.add(d.eventId);
    assert.ok(event.chapters.includes(chapter));
    assert.equal(d.expedition,event.name);
    assert.ok(!d.gateEncounter&&!d.rest&&!d.signature&&!d.final&&d.index>1);
    const section=sectionAt(w,d),hazards=section.hazards;
    assert.ok(section.pickups.some(p=>p.type===event.gift));
    if(d.eventId==="waterfall")assert.equal(hazards.filter(h=>h.waterfall&&h.updraft<0).length,3);
    if(d.eventId==="flood")assert.ok(hazards.some(h=>h.swim&&h.tideRange));
    if(d.eventId==="pursuit")assert.ok(hazards.some(h=>h.creature&&h.type==="chase"&&h.endX>d.x));
    if(d.eventId==="sandstorm")assert.equal(hazards.filter(h=>h.type==="wind").length,2);
    if(["cityFall","templeFall","avalanche"].includes(d.eventId)){
      assert.ok(section.platforms.some(p=>p.kind==="collapsing"));
      assert.ok(hazards.some(h=>h.type==="fallingRock"&&h.warningDuration>1));
    }
    if(d.eventId==="blessing")assert.ok(section.pickups.filter(p=>p.type==="faith").length>=15);
    if(d.eventId==="treasure")assert.ok(section.pickups.filter(p=>p.secret).length>=3);
    if(d.eventId==="ascent")assert.ok(section.pickups.some(p=>p.y<0));
    let count=0,secrets=0;
    for(const c of w.chunkPlan){
      const pickups=sectionAt(w,c).pickups;
      assert.equal(pickups.length,c.collectibleCount);
      count+=pickups.length;
      secrets+=pickups.filter(p=>p.secret).length;
    }
    assert.equal(w.totalCollectibles,count);
    assert.equal(w.totalSecrets,secrets);
  }
}
assert.deepEqual(expeditions,new Set(Object.keys(ENDLESS_EVENTS)));
assert.equal(miniTypes.size,36);
for(const id of Object.keys(MIRACLES))assert.ok(powerTypes.has(id),"missing pickup "+id);
assert.equal(combos.size,8);
assert.deepEqual(events,new Set(["gust","bloom","veil","barrage"]));
console.log("Twelve chapter paths passed 72 Journey and 84 Endless plans, split routes, secrets, four regional and ten Endless events, complete collection counts, 36 champions, gifts and checkpoint restoration.");
