import assert from "node:assert/strict";
import test from "node:test";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { prepareProceduralRig, updateProceduralActor } from "./hearthmouse-procedural-characters.mjs";
import { updateCatBiteVisual } from "./hearthmouse-cat-bite.mjs";

const { I, cat, mouse } = bundledRuntime();

function cost(root) {
  let parts = 0, triangles = 0;
  root.traverseVisible(node => {
    if (!node.geometry) return;
    parts++;
    if (!node.isMesh) return;
    const { index, attributes } = node.geometry;
    triangles += (index?.count ?? attributes.position.count) / 3;
    if (node.material.vertexColors) {
      assert.equal(attributes.color.count, attributes.position.count);
      assert.ok(attributes.color.array.every(Number.isFinite));
      assert.ok(attributes.normal.array.every(Number.isFinite));
    }
  });
  return { parts, triangles };
}

test("painted near rigs stay within the part and triangle budgets and own their GPU resources", () => {
  for (const [factory, parts, triangles] of [[cat, 27, 8500], [mouse, 17, 2900]]) {
    const rig = factory();
    const state = prepareProceduralRig({ rig });
    const check = cost(rig.root);
    assert.ok(check.parts <= parts);
    assert.ok(check.triangles <= triangles);
    assert.equal(state.trianglesAfter, check.triangles);
    assert.equal(rig.body.material.vertexColors, true);
    assert.equal(prepareProceduralRig({ rig }), state);
    const other = factory();
    prepareProceduralRig({ rig: other });
    assert.notEqual(rig.body.geometry, other.body.geometry);
    assert.notEqual(rig.body.material, other.body.material);
  }
});

test("the simplified distant mouse keeps the food visible and switches back without flicker", () => {
  const rig = mouse(undefined, undefined, 0.55);
  rig.root.position.y = 0.025;
  const actor = { member: { id: "pip" }, rig, task: "returning" };
  const engine = { time: 1, playerPosition: new I.Vector3() };
  function sample(x) {
    engine.playerPosition.x = x;
    updateProceduralActor(actor, { engine, delta: 1 / 30, kind: "mouse" });
    return cost(rig.root);
  }
  assert.equal(sample(0).parts, 17);
  const marker = new I.Group();
  rig.headPivot.add(marker);
  assert.deepEqual(sample(4), { parts: 1, triangles: 390 });
  let attached = false;
  rig.root.traverseVisible(node => { if (node === marker) attached = true; });
  assert.ok(attached);
  assert.equal(sample(3).parts, 1);
  assert.equal(sample(2.5).parts, 17);
  assert.equal(sample(3).parts, 17);
  assert.equal(rig.root.position.y, 0.025);
  const footing = rig.root.getObjectByName("mouse-footing").getWorldPosition(new I.Vector3());
  assert.ok(Math.abs(footing.y) < 0.0001);
});

test("painted eyes dilate and the articulated jaw still follows the bite without a floating shadow", () => {
  const actor = { id: "pepper", rig: cat(), pouncePhase: "none", state: "relaxed" };
  const engine = { time: 1 };
  const step = () => {
    actor.rig.update(engine.time, 0, actor.state, 0, 0);
    updateProceduralActor(actor, { engine, kind: "cat", delta: 1 / 30 });
    updateCatBiteVisual(actor, { time: engine.time }, I);
  };
  step();
  const { sculpt } = actor.rig.__livingProcedural;
  const width = sculpt.pupils[0].scale.x;
  assert.ok(sculpt.contact.visible);
  actor.pouncePhase = "flight";
  step();
  assert.ok(sculpt.pupils[0].scale.x > width);
  assert.equal(sculpt.contact.visible, false);
  assert.ok(actor.rig.__hearthmouseMouth.jaw.rotation.x < -0.65);
  const teeth = actor.rig.root.getObjectByName("cat-upper-fangs");
  assert.ok(teeth.geometry.attributes.position.count > 100);
  actor.pouncePhase = "recover";
  step();
  assert.ok(sculpt.contact.visible);
  assert.equal(actor.rig.__hearthmouseMouth.root.visible, false);
});

test("a running paw swipe folds both ears and dips shoulders without dropping the head pivot",()=>{
  const actor={id:"pepper",rig:cat(),pouncePhase:"none",state:"chase"};
  const {rig}=actor, engine={time:1};
  const step=()=>{
    rig.update(engine.time,0,actor.state,0,0);
    updateProceduralActor(actor,{engine,kind:"cat",delta:1/30});
  };
  step();
  const rest=rig.chest.position.y, sight=rig.headPivot.parent.position.y;
  actor.__pawSweep={phase:"windup"};
  for(let i=0;i<4;i++)step();
  assert.ok(rig.chest.position.y<rest-.02);
  assert.equal(rig.headPivot.parent.position.y,sight);
  assert.ok(rig.ears.every(ear=>ear.rotation.x>.68));
  assert.ok(rig.ears[0].rotation.z>0 && rig.ears[1].rotation.z<0);
  actor.__pawSweep.phase="none";
  for(let i=0;i<12;i++)step();
  assert.ok(rig.ears.every(ear=>ear.rotation.x<.001));
});
