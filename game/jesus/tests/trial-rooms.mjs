import assert from "node:assert/strict";
import { BIOME_ORDER, createLevel, updateWorldStreaming } from "../js/world/generator.js";
import { TRIAL_ROOMS } from "../js/world/trial-rooms.js";
import { TRIAL_TYPES } from "../js/world/trial-hazards.js";
import { validateRoom } from "../js/world/room-validator.js";
import { routeProofKey } from "../js/world/route-proof-key.js";
import { ROUTE_PROOFS } from "../js/world/route-proofs.js";
import { AssetManager, HAZARD_ART } from "../js/assets/asset-manager.js";

const byId=new Map(TRIAL_ROOMS.map(room=>[room.id,room]));
assert.equal(byId.size,15);
assert.deepEqual(new Set(TRIAL_ROOMS.flatMap(r=>r.hazards.map(h=>h.type))),new Set(TRIAL_TYPES));
for(const room of TRIAL_ROOMS){
  const proof=validateRoom(room);
  assert.ok(proof.valid,room.id+": "+proof.reason);
  assert.equal(proof.phaseProofs.length,4);
  assert.deepEqual(ROUTE_PROOFS[routeProofKey(room)],proof);
  for(const h of room.hazards){
    assert.ok(room.platforms.some(p=>p.y===h.y+h.h&&p.x+100<=h.x&&h.x+h.w<=p.x+p.w-100),
      room.id+" has safe footing before and after "+h.type);
  }
  if(room.difficulty>=5){
    assert.ok(room.platforms.some(p=>p.route&&p.w<90));
    assert.ok(room.platforms.some(p=>room.hazards.filter(h=>h.x>=p.x&&h.x<p.x+p.w).length===2));
  }
}

const seen=new Set(),starts=new Set();
for(const [i,biome] of BIOME_ORDER.entries())for(let seed=1;seed<=16;seed++){
  const w=createLevel({biome,seed,difficulty:i+1});
  const preload=new Set(new AssetManager().planLevel(w));
  for(const section of w.chunkPlan){
    updateWorldStreaming(w,section.x+80);
    for(const h of w.hazards){
      if(TRIAL_TYPES.includes(h.type))continue;
      assert.ok(preload.has(HAZARD_ART[h.type]),biome+" missing streamed "+h.type);
    }
  }
  starts.add(w.chunkPlan[0].moduleId);
  const trials=w.chunkPlan.filter(c=>byId.has(c.moduleId));
  assert.ok(trials.length>=Math.floor(w.chunkCount/5));
  const moving=w.chunkPlan.filter(c=>c.requiresDynamic);
  assert.ok(new Set(moving.map(c=>c.moduleId)).size>=3,"rotate beyond the regional pair");
  assert.ok(byId.get(trials.at(-1).moduleId).difficulty>byId.get(trials[0].moduleId).difficulty);
  for(const d of trials){
    seen.add(d.moduleId);
    assert.ok(!d.rest&&!d.final&&!d.gateEncounter);
    updateWorldStreaming(w,d.x+80);
    const chunk=w.chunks.find(c=>c.index===d.index);
    assert.deepEqual(chunk.hazards.map(h=>[h.type,h.x-d.x]),byId.get(d.moduleId).hazards.map(h=>[h.type,h.x]));
  }
}
assert.equal(seen.size,byId.size);
assert.ok(starts.size>3);
console.log("15 precision routes passed 60 continuous timed replays and 96 seeded regional plans.");
