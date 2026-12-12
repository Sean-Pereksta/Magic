import assert from "node:assert/strict";
import { PHYSICS } from "../js/config.js";
import { createPlayer, updatePlayer } from "../js/physics.js";
import { collectPickups } from "../js/powers/blessings.js";
import { updateGateProgress } from "../js/world/gate-progress.js";
import { createLevel, updateWorldStreaming, persistWorldState, restoreWorldState } from "../js/world/generator.js";
import { JOURNEY_NODES } from "../js/world/journey.js";
import { RELAYS } from "../js/world/precision-choices.js";
import { validateRoom } from "../js/world/room-validator.js";
import { routeProofKey } from "../js/world/route-proof-key.js";
import { ROUTE_PROOFS } from "../js/world/route-proofs.js";

let replays=0;
for(const room of RELAYS){
  const proof=validateRoom(room);
  assert.ok(proof.valid,room.id+": "+proof.reason);
  assert.deepEqual(ROUTE_PROOFS[routeProofKey(room)],proof);
  const plate=room.platforms.findIndex(p=>p.landingSeal);
  const retry=room.platforms.find(p=>p.kind==="ground" && !p.entry && !p.exit);
  assert.ok(room.platforms[plate].y<retry.y-PHYSICS.jumpVelocity**2/(2*PHYSICS.gravity));
  const low=room.platforms.find(p=>p.waitLanding);
  for(const h of room.hazards){
    assert.ok(h.x>=low.x+100 && h.x+h.w<=low.x+low.w-100);
    assert.ok(h.warningDuration>=1);
  }
  for(const route of [0,1]){
    const runs=proof.phaseProofs.filter(p=>p.routeIndex===route);
    assert.equal(new Set(runs.map(p=>p.startTime)).size,4);
    for(const run of runs){
      assert.ok(run.crossedGate && run.supports.includes("p-"+plate) && run.supports.includes("m-0"));
      assert.equal(run.supports.includes("p-"+room.platforms.indexOf(low)),route===0);
      assert.deepEqual(run.activated,["s-0"]);
      replays++;
    }
  }
}
const input=(axis=0,dash=false)=>({
  horizontal:()=>axis,jumpPressed:()=>false,jumpHeld:()=>false,downHeld:()=>false,dashPressed:()=>dash,
});
const stream=(w,d)=>{
  updateWorldStreaming(w,d.x+40);
  return w.chunks.find(c=>c.index===d.index);
};
const seen=new Set();
for(const {id:chapter} of JOURNEY_NODES){
  for(const seed of [107,108,109]){
    const w=createLevel({chapter,seed});
    assert.equal(w.layoutVersion,6);
    const pair=w.chunkPlan.filter(d=>d.relay);
    assert.equal(pair.length,2);
    assert.notEqual(pair[0].moduleId.split("-")[1],pair[1].moduleId.split("-")[1]);
    assert.ok(pair[0].index<w.chunkCount/3 && pair[1].index>w.chunkCount*.6);
    for(let start=0;start+4<w.chunkCount-1;start+=5){
      const leg=w.chunkPlan.slice(start+1,start+5);
      assert.ok(leg.some(d=>d.rhythm==="precision"||d.signature));
    }
    const opening=w.chunks[1].pickups.filter(p=>p.id.includes(":gift:"));
    assert.equal(opening.length,2);
    assert.ok(opening.every(p=>p.y+p.h<w.spawn.y&&p.exploration));
    let lastWidth=Infinity;
    for(const d of pair){
      seen.add(d.moduleId);
      const c=stream(w,d);
      assert.ok(!d.event&&!d.gateEncounter&&!d.signature&&!d.rest);
      const [s]=c.switches,plate=c.platforms.find(p=>p.landingSeal),gate=c.platforms.find(p=>p.mandatory);
      assert.ok(s.w<=lastWidth);
      lastWidth=s.w;
      const runner=createPlayer(s.x+(s.w-PHYSICS.playerWidth)/2,plate.y-PHYSICS.playerHeight);
      // Flying across a plate, standing on conjured ground, or clipping its
      // outer rim must not activate it. A dash into the closed door stops.
      updateGateProgress(w,runner,1);
      runner.onGround=true;runner.groundId="lightPath:1";
      updateGateProgress(w,runner,1);
      runner.groundId=plate.id;
      runner.x=s.x-runner.w/2-1;
      updateGateProgress(w,runner,1);
      assert.ok(!s.activated && !gate.open);
      const base=c.platforms.find(p=>p.kind==="ground"&&!p.exit&&!p.entry);
      const dash=createPlayer(gate.x-55,base.y-PHYSICS.playerHeight);
      for(let i=0;i<60;i++){
        updatePlayer(dash,w,input(1,i===0),PHYSICS.fixedStep);
        updateGateProgress(w,dash,PHYSICS.fixedStep);
      }
      assert.ok(dash.x+dash.w<=gate.x && !gate.open);

      // The strongest magnet must not claim both sides of the fork.
      const upper=c.pickups.find(p=>p.type==="chest"),heal=c.pickups.find(p=>p.type==="heavenBread");
      const low=createPlayer(heal.x,heal.y);
      low.hearts=2;low.miracles={magnet:10,star:10};low.powers.finalGrace=true;
      collectPickups(w,low);
      assert.ok(heal.collected&&low.hearts>2&&!upper.collected);
      const falling=createPlayer(s.x+(s.w-PHYSICS.playerWidth)/2,plate.y-PHYSICS.playerHeight-65);
      for(let i=0;i<48;i++){
        updatePlayer(falling,w,input(),PHYSICS.fixedStep);
        updateGateProgress(w,falling,PHYSICS.fixedStep);
      }
      assert.equal(falling.groundId,plate.id);
      assert.ok(s.activated && gate.opening && !gate.open);
      updateGateProgress(w,falling,1);
      assert.ok(gate.open);
      const snapshot=persistWorldState(w);
      const resumed=createLevel({chapter,seed,layoutVersion:snapshot.layoutVersion});
      restoreWorldState(resumed,snapshot,d.x+80);
      assert.ok(stream(resumed,d).platforms.find(p=>p.mandatory).open);
    }
  }
  const easy=createLevel({chapter,seed:2711,peaceful:true});
  for(const d of easy.chunkPlan.filter(d=>d.relay)){
    seen.add(d.moduleId);
    assert.equal(stream(easy,d).switches[0].w,90);
  }
}
assert.deepEqual(seen,new Set(RELAYS.map(r=>r.id)));
console.log(RELAYS.length+" precision courses passed "+replays+" two-route replays, grounded seals, branch rewards, blocked bypasses and checkpoint restoration.");
