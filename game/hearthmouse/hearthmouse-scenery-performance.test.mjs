import test from "node:test";
import assert from "node:assert/strict";

import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { SpatialGrid } from "./hearthmouse-expansion-core.mjs";
import { installBackroomDecor } from "./hearthmouse-backroom-decor.mjs";
import { batchStaticScenery, syncHouseBatches } from "./hearthmouse-static-batching.mjs";
import { extractPersistentRoomStructures, batchPersistentStructures } from "./hearthmouse-render-stability.mjs";
import { rebuildOccluderSpatialIndex, occluderCandidatesForSight } from "./hearthmouse-sight-index.mjs";

const { I, Raycaster } = bundledRuntime();
function fixture() {
  const scene = new I.Group();
  const root = new I.Group();
  scene.add(root);
  const world = { root, occluders: [], colliders: [], shelterPoints: [] };
  const expansion = {
    spatial: { occluders: new SpatialGrid(3.2), colliders: new SpatialGrid(2) },
    scratch: { occluderFallbacks: [], occluderObjects: [] },
  };
  return { scene, world, __expansion: expansion, snapshot: { night: 12 } };
}

test("sight index conservatively rejects off-ray meshes at floor and shelf heights", () => {
  const engine = fixture(), expansion = engine.__expansion;
  const { root, occluders } = engine.world;
  const chair = new I.Group();
  chair.rotation.y = 0.33;
  root.add(chair);
  const material = new I.MeshStandardMaterial();
  for (let i = 0; i < 80; i++) {
    const piece = new I.Mesh(new I.BoxGeometry(1.75, 0.18, 0.15), material);
    piece.position.set((i % 5 - 2) * 1.5, 0.1 + (i % 4) * 0.5, Math.floor(i / 20) * 1.2 - 1.8);
    piece.rotation.y = i * 0.45;
    piece.scale.set(1 + (i % 3) / 5, 1, 0.5);
    chair.add(piece);
    occluders.push(piece);
  }
  const door = new I.Mesh(new I.BoxGeometry(0.08, 2, 1.2), material);
  door.position.set(11, 1, 0);
  expansion.roomDoors = [{ mesh: door }];
  root.add(door);
  occluders.push(door);
  rebuildOccluderSpatialIndex(engine, expansion);
  door.position.x = 0.33;  // The dynamic door can swing between index builds.
  root.updateMatrixWorld(true);
  const ray = new Raycaster();
  let hitCount = 0, candidateCount = 0, fullCount = 0;
  for (let i = 0; i < 72; i++) {
    const start = new I.Vector3(-3, 0.05 + (i % 8) * 0.33, Math.sin(i) * 2);
    const end = new I.Vector3(3, 0.1 + (i % 3) * 0.7, Math.cos(i) * 1.8);
    const probes = [end, end.clone().add(new I.Vector3(0.06, 0.03, -0.05)), end.clone().add(new I.Vector3(0, -0.03, 0.08))];
    const candidates = occluderCandidatesForSight(expansion, start, probes, probes.length);
    assert.ok(candidates.includes(door));
    for (const probe of probes) {
      ray.set(start, probe.clone().sub(start).normalize());
      ray.far = start.distanceTo(probe);
      const allHits = ray.intersectObjects(occluders, true);
      const hits = ray.intersectObjects(candidates, true);
      assert.equal(hits.length, allHits.length);
      for (let k = 0; k < hits.length; k++) assert.equal(hits[k].object, allHits[k].object);
      hitCount += hits.length;
      candidateCount += candidates.length;
      fullCount += occluders.length;
    }
  }
  assert.ok(hitCount > 80);
  assert.ok(candidateCount < fullCount * 0.2, `${candidateCount} of ${fullCount} candidates`);
});

test("room palette batches preserve tints, local orientation, original sight and moving actors", () => {
  const engine = fixture(), { root } = engine.world;
  const room = new I.Group();
  room.position.set(4, 1, 0);
  root.add(room);
  const actor = new I.Group();
  root.add(actor);
  const nodes = [0x563920, 0xb4ec7a].map((color, i) => {
    const node = new I.Mesh(new I.BoxGeometry(1, 1, 1), new I.MeshStandardMaterial({ color }));
    node.userData.sceneryPalette = node.userData.staticScenery = true;
    node.position.set(i * 2, 0, 0);
    node.rotation.y = 0.5 * i;
    node.scale.set(1 + i, 0.6, 0.35);
    node.name = "book";
    room.add(node);
    return node;
  });
  assert.equal(batchStaticScenery(engine, I), 1);
  const batch = room.getObjectByName("static-furniture-visual-batch");
  assert.equal(batch.material.vertexColors, true);
  assert.equal(batch.material.color.getHex(), 0xffffff);
  // A layout swap replaces one room while other room batches remain live.
  const other = new I.Group();
  root.add(other);
  for (const node of nodes) {
    const part = node.clone();
    part.visible = true;
    delete part.userData.__staticBatched;
    other.add(part);
  }
  assert.equal(batchStaticScenery(engine, I), 2);
  other.removeFromParent();
  assert.equal(batchStaticScenery(engine, I), 1);
  assert.equal(room.getObjectByName("static-furniture-visual-batch"), batch);
  const attr = batch.geometry.attributes;
  for (let i = 0; i < nodes.length; i++) {
    const offset = i * nodes[i].geometry.attributes.position.count;
    const tint = new I.Vector3().fromBufferAttribute(attr.color, offset);
    const { r, g, b } = nodes[i].material.color;
    assert.ok(tint.distanceTo(new I.Vector3(r, g, b)) < 1e-6);
    const p = new I.Vector3().fromBufferAttribute(nodes[i].geometry.attributes.position, 0).applyMatrix4(nodes[i].matrix);
    assert.ok(p.distanceTo(new I.Vector3().fromBufferAttribute(attr.position, offset)) < 1e-6);
  }
  engine.scene.updateMatrixWorld();
  room.visible = false;
  actor.position.set(6, 0, 1);
  engine.scene.updateMatrixWorld();
  assert.equal(actor.matrixWorld.elements[12], 6);
  const ray = new Raycaster(new I.Vector3(1, 1, 0), new I.Vector3(1, 0, 0));
  assert.ok(ray.intersectObject(nodes[0]).length > 0);
  let disposed = false;
  batch.material.addEventListener("dispose", () => { disposed = true; });
  nodes[0].userData.__hearthmouseStructureRemoved = true;
  assert.equal(batchStaticScenery(engine, I), 0);
  assert.ok(disposed);
  assert.equal(nodes[1].visible, true);
});

test("the full backroom kit draws fewer parts without losing geometry or occluders", () => {
  const engine = fixture(), manager = { engine, stats: {} };
  installBackroomDecor(engine, I);
  const count = () => {
    let meshes = 0, triangles = 0;
    engine.world.root.traverse(node => {
      if (!node.visible || !node.isMesh) return;
      meshes++;
      triangles += (node.geometry.index?.count ?? node.geometry.attributes.position.count) / 3;
    });
    return { meshes, triangles };
  };
  const before = count(), occluders = engine.world.occluders.slice();
  extractPersistentRoomStructures(manager);
  batchPersistentStructures(manager, I);
  batchStaticScenery(engine, I);
  const after = count();
  assert.ok(before.meshes > 900);
  assert.equal(engine.world.colliders.some(c => c.roomId === "backyard"), false);
  const yard = engine.world.root.getObjectByName("hearthmouse-room-identity-backyard");
  assert.ok(yard.getObjectByName("garden-foxglove-0"));
  assert.ok(yard.getObjectByName("garden-lantern-0-glass")?.visible);
  assert.equal(yard.children.some(child => /upper-wall|ceiling|identity-floor/.test(child.name)), false);
  assert.ok(after.meshes < before.meshes / 4, `${before.meshes} → ${after.meshes} meshes`);
  assert.equal(before.triangles, after.triangles);
  assert.deepEqual(engine.world.occluders, occluders);
});

test("looking straight up still spends sight rays and a shelf blocks the mouse", async () => {
  const { installEnginePatches, rebuildStaticSpatialIndexes } = await import("./hearthmouse-expansion-core.mjs");
  const { installExpansionSightGuard } = await import("./hearthmouse-expansion-startup-guard.mjs");
  const runtime = bundledRuntime(), J = runtime.I, oldWindow = globalThis.window;
  globalThis.window = { HearthmouseInternals: J, matchMedia: () => ({ matches: false }) };
  try {
    const engine = Object.assign(Object.create(J.Engine.prototype), {
      time: 1, scene: new J.Group(), snapshot: { night: 1, population: 4 },
      cats: [], mice: [], foods: [], claimedPrizeIds: new Set(), startOfNightPopulation: 4,
      isTouchOnlyDevice: () => false, raycaster: new runtime.Raycaster(),
      playerPosition: new J.Vector3(-4, 0.025, 2), playerView: new J.Group(), playerElevation: 1,
    });
    engine.world = runtime.world(engine.scene);
    installExpansionSightGuard(engine, J);
    installEnginePatches(J);
    engine.chooseNightEvent(1);
    const cat = { id: "mabel", state: "chase", targetId: "player", pouncePhase: "none", rig: runtime.cat(), yaw: 0, lookYaw: 0 };
    cat.rig.root.position.set(-4, 0, 2);
    cat.rig.eyeWorldPosition = out => out.set(-4, 0.3, 2);
    engine.world.root.add(cat.rig.root);
    engine.cats.push(cat);
    const shelf = new J.Mesh(new J.BoxGeometry(1, 0.12, 1), new J.MeshStandardMaterial());
    shelf.position.set(-4, 0.84, 2);
    engine.world.root.add(shelf);
    const manager = engine.__expansion.performanceManager;
    for (const occluders of [[shelf], []]) {
      engine.world.occluders = occluders;
      rebuildStaticSpatialIndexes(engine, engine.__expansion);
      engine.time += 0.1;
      manager.beginFrame(0.1);
      assert.equal(engine.targetVisibility(cat, "player", engine.playerPosition), occluders.length ? 0 : 1);
      assert.equal(manager.sightBudget.used, 5);
      manager.endFrame();
    }
    engine.playerElevation = 0;
    engine.playerPosition.z += 0.1; // Between the front paws, behind the muzzle.
    engine.time += 0.1;
    manager.beginFrame(0.1);
    assert.equal(engine.targetVisibility(cat, "player", engine.playerPosition), 1);
    assert.equal(manager.sightBudget.used, 5);
    manager.endFrame();
  } finally {
    if (oldWindow === undefined) delete globalThis.window;
    else globalThis.window = oldWindow;
  }
});

test("door changes and moving actors do not trigger a house rebake", () => {
  const engine = fixture();
  engine.__livingHouse = { root: new I.Group() };
  engine.__giantHouse = { root: new I.Group() };
  assert.equal(syncHouseBatches(engine, I), true);
  engine.__expansion.routeRevision = 7;
  engine.world.root.add(new I.Group());
  assert.equal(syncHouseBatches(engine, I), false);
  engine.__livingHouse.root = new I.Group();
  assert.equal(syncHouseBatches(engine, I), true);
  engine.__giantHouse.root = new I.Group();
  assert.equal(syncHouseBatches(engine, I), true);
  engine.snapshot.night++;
  assert.equal(syncHouseBatches(engine, I), true);
});
