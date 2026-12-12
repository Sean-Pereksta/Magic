import test from "node:test";
import assert from "node:assert/strict";

import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { houseLamps } from "./hearthmouse-house-lamps.mjs";
import { applyLightBudget } from "./hearthmouse-performance-governor.mjs";
import { triggerHouseholdEvent, resetHouseholdEvents } from "./hearthmouse-survival-events.mjs";

const { I, world } = bundledRuntime();

function makeEngine() {
  const scene = new I.Group();
  return {
    scene, world: world(scene), time: 4,
    renderer: { shadowMap: { enabled: true, needsUpdate: false } },
    playerPosition: new I.Vector3(-6.6, .025, 3.75),
    emitNoise(){}, showMessage(){},
  };
}

// Three includes both the number of lights of each type and the number
// of shadow slots of each type in the shader program key.
function lightLayout(engine) {
  const lights = [];
  engine.scene.traverseVisible(o => { if (o.isLight) lights.push(o); });
  return lights;
}
const shaderKey = engine => lightLayout(engine).map(l => [l.type, l.castShadow]);

test("a shadow handoff preserves the compiled light layout and active shadow budget", () => {
  for (const [quality, limit] of [["high", 2], ["medium", 1]]) {
    const e = makeEngine();
    houseLamps(e);
    applyLightBudget(e, quality);
    const initialKey = shaderKey(e);
    const sets = new Set();
    for (const x of [-6.6, 1, 8, -6.6]) {
      e.playerPosition.set(x, .025, x === -6.6 ? 3.75 : 0);
      const result = applyLightBudget(e, quality);
      assert.equal(result.activeShadowedLights, limit);
      assert.deepEqual(shaderKey(e), initialKey);
      const slots = lightLayout(e).filter(l => l.castShadow);
      const active = slots.filter(l => l.shadow.autoUpdate);
      assert.equal(active.length, limit);
      for (const light of slots) {
        assert.equal(light.shadow.intensity, light.shadow.autoUpdate ? 1 : 0);
        if (!light.shadow.autoUpdate) assert.equal(light.shadow.needsUpdate, false);
      }
      sets.add(active.map(l => l.type).join());
    }
    assert.ok(sets.size >= 2);
    assert.equal(e.renderer.shadowMap.needsUpdate, true);
    applyLightBudget(e, "low");
    assert.ok(lightLayout(e).every(l => !l.castShadow));
    applyLightBudget(e, quality);
    assert.deepEqual(shaderKey(e), initialKey);
  }
});

test("household lights survive event expiry, resets and subsequent nights without shader changes", () => {
  const engine = makeEngine(), state = {};
  const lamps = houseLamps(engine);
  const layout = shaderKey(engine);
  assert.notEqual(lamps.event, lamps.practical);
  assert.equal(lamps.event.intensity, 0);
  assert.equal(lamps.practical.intensity, 0);
  for (let i = 0; i < 4; i++) {
    assert.equal(triggerHouseholdEvent(engine, state, I, "thunder"), true);
    assert.equal(state.eventLight, lamps.event);
    assert.equal(state.eventLight.intensity, 3);
    assert.deepEqual(shaderKey(engine), layout);
    resetHouseholdEvents(engine, state);
    assert.equal(houseLamps(engine), lamps);
    assert.equal(lamps.event.intensity, 0);
    assert.deepEqual(shaderKey(engine), layout);
  }
});
