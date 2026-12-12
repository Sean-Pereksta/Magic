import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { installHouseOcclusion } from "./hearthmouse-house-occlusion.mjs";
import { batchStaticScenery } from "./hearthmouse-static-batching.mjs";

const { I } = bundledRuntime();
function fixture() {
  const scene = new I.Group(), root = new I.Group(), camera = new I.Group();
  scene.add(root, camera);
  camera.near = .02;
  camera.isPerspectiveCamera = true;
  camera.projectionMatrix = camera.matrix.clone();
  const engine = { scene, camera, world: { root, occluders: [] } };
  installHouseOcclusion(engine);
  const add = (name, x, y, z, w = .1, h = .1, d = .1) => {
    const mesh = new I.Mesh(new I.BoxGeometry(w, h, d), new I.MeshStandardMaterial());
    mesh.name = name;
    mesh.position.set(x, y, z);
    root.add(mesh);
    return mesh;
  };
  const render = (options = {}) => {
    scene.updateMatrixWorld(true);
    scene.onBeforeRender({ shadowMap: options }, scene, camera);
  };
  return { engine, root, camera, add, render, restore: () => scene.onAfterRender() };
}

test("doorway and stair edges stay open, a solid floor culls in both directions", () => {
  const { engine, camera, add, render, restore } = fixture();
  const left = add("joinery-deck", -2, 3, 0, 3, .12, 5);
  const right = add("joinery-deck", 2, 3, 0, 3, .12, 5);
  engine.world.occluders.push(left, right);
  const blocked = add("shelf", 1.5, 4, 0);
  const edge = add("railing", .73, 4, 0, .4);
  const opening = add("cat", 0, 4, 0);
  const below = add("cheese", 1.5, .1, 0);
  render();
  assert.equal(blocked.visible, false);
  assert.equal(edge.visible, true);
  assert.equal(opening.visible, true);
  assert.equal(below.visible, true);
  restore();
  assert.equal(blocked.visible, true);
  camera.position.set(1.5, 4.5, 0);
  render();
  assert.equal(blocked.visible, true);
  assert.equal(below.visible, false);
  restore();
  assert.equal(below.visible, true);
});

test("a moving leaf uses current world bounds, carved, concealed and clipped walls never occlude", () => {
  const { engine, add, render, restore, root, camera } = fixture();
  const panel = add("partition-north", 2, 0, 0, .18, 2, 2);
  engine.world.occluders.push(panel);
  const actor = new I.Group(), part = add("paw", 0, 0, 0);
  root.add(actor);
  actor.add(part);
  actor.position.x = 4;
  render();
  assert.equal(part.visible, false);
  restore();
  actor.position.z = 2.2;
  render();
  assert.equal(part.visible, true);
  restore();
  actor.position.z = 0;
  for (const flag of ["mouseOpening", "__hearthmouseStructureRemoved"]) {
    panel.userData[flag] = true;
    render();
    assert.equal(part.visible, true);
    restore();
    delete panel.userData[flag];
  }
  panel.visible = false;
  render();
  assert.equal(part.visible, true);
  restore();
  assert.equal(panel.visible, false);
  panel.userData.__staticBatched = true;
  render();
  assert.equal(part.visible, false);
  restore();
  camera.position.x = 1.9;
  render();
  assert.equal(part.visible, true);
  restore();
});

test("shadow refresh, tunnel transit, and independently visible children remain intact", () => {
  const { engine, add, render, restore } = fixture();
  const wall = add("north-wall-west", 0, 0, -2, 4, 4, .2);
  engine.world.occluders.push(wall);
  const caster = add("ear", 0, 0, -4), food = add("cheese", 0, 0, -3);
  caster.castShadow = true;
  food.add(add("crumb", 0, 0, 2));
  render({ enabled: true, needsUpdate: true });
  assert.equal(caster.visible, true);
  assert.equal(food.visible, true);
  restore();
  render({ enabled: true, needsUpdate: false });
  assert.equal(caster.visible, false);
  assert.equal(food.visible, true);
  restore();
  engine.__livingHouse = { playerTunnelTransit: {} };
  render();
  assert.equal(caster.visible, true);
  restore();
});

test("trim batches retain discovery handles and independent tunnel interiors", () => {
  const { engine, root, add } = fixture();
  const night = new I.Group(), interior = new I.Group();
  night.name = "hearthmouse-living-house-night";
  interior.name = "mouse-tunnel-interior-laundry";
  root.add(night);
  night.add(interior);
  const opening = add("mouse-hole-laundry", 0, 0, 0);
  night.add(opening);
  const inner = add("mouse-tunnel-floor-laundry", 1, 0, 1);
  interior.add(inner);
  const trim = [];
  for (let i = 0; i < 20; i++) {
    const chip = add("mouse-hole-chipped-plaster-laundry-" + i, 1 + i * .02, .16, 1);
    night.add(chip);
    trim.push(chip);
  }
  assert.equal(batchStaticScenery(engine, I), 1);
  assert.ok(trim.every(o => !o.visible));
  assert.equal(interior.visible, true);
  assert.equal(inner.visible, true);
  assert.equal(opening.visible, true);
  assert.equal(night.getObjectByName("static-furniture-visual-batch").geometry.index.count, 20 * 36);
  night.removeFromParent();
  assert.equal(batchStaticScenery(engine, I), 0);
});
