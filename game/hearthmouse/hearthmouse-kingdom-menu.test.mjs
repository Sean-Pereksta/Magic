import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { HOUSES, newCampaign, startingNight, planSeason } from "./hearthmouse-giant-campaign-core.mjs";
import { challenges, housePrint } from "./hearthmouse-kingdom-menu.mjs";
import { buildBurrowStage, releaseBurrowStage } from "./hearthmouse-kingdom-stage.mjs";
import { selectNightPlan } from "./hearthmouse-expansion-core.mjs";

test("each title card is distinct and all scenario presets launch the promised event",()=>{
  assert.equal(new Set(HOUSES.map((_,i)=>housePrint(i))).size,HOUSES.length);
  for (const [, ,layout,firstNight,openingEvent,duration] of challenges) {
    const c=newCampaign({mode:"custom",layout,firstNight,openingEvent,duration});
    assert.equal(c.layout,layout);
    assert.equal(c.duration,duration);
    assert.equal(startingNight(c),firstNight);
    assert.equal(planSeason(c,selectNightPlan(123,firstNight),firstNight,123).id,openingEvent);
  }
});

test("settlement growth changes the title and shared furnishings survive its removal",()=>{
  const {I}=bundledRuntime();
  const scene=new I.Group();
  let count=0;
  for(let level=1;level<=6;level++) {
    const stage=buildBurrowStage(I,level,level*6);
    const set=stage.set;
    assert.ok(set.children.length>count);
    count=set.children.length;
    scene.add(set);
    const materials=new Set();
    for(const child of set.children) {
      assert.ok(child.geometry.attributes.position.array.every(Number.isFinite));
      child.material.addEventListener("dispose",()=>materials.add(child.material));
    }
    releaseBurrowStage(stage);
    assert.equal(scene.children.length,0);
    for(const child of set.children) assert.equal(materials.has(child.material),child.name==="title-joinery");
  }
});
