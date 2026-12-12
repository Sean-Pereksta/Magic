import assert from "node:assert/strict";
import test from "node:test";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { makeHunter } from "./hearthmouse-hunter-models.mjs";

const { I } = bundledRuntime();
const species = ["owl", "snake", "ferret", "spider"];

test("each regional predator stays within 11 draws and 5,500 triangles, including its shadow", () => {
  for (const name of species) {
    const rig = makeHunter(I, name);
    const parts = [], resources = new Set();
    let triangles = 0;
    rig.root.traverseVisible(mesh => {
      if (!mesh.isMesh) return;
      const { geometry, material } = mesh;
      const { position, color } = geometry.attributes;
      assert.equal(color.count, position.count);
      assert.ok(color.array.every(Number.isFinite));
      assert.equal(mesh.castShadow, false);
      assert.equal(material.map, null);
      resources.add(geometry);
      resources.add(material);
      parts.push(mesh);
      triangles += geometry.index.count / 3;
    });
    assert.ok(parts.length <= 11 && triangles <= 5500, name);
    assert.equal(rig.shadow.material.depthWrite, false);
    assert.equal(rig.shadow.geometry.attributes.color.itemSize, 4);
    const other = makeHunter(I, name);
    other.root.traverse(mesh => {
      assert.ok(!resources.has(mesh.material) && !resources.has(mesh.geometry));
    });
    const released = new Set();
    for (const resource of resources) resource.addEventListener("dispose", () => {
      assert.ok(!released.has(resource), "shared part released twice");
      released.add(resource);
    });
    new I.Group().add(rig.root);
    rig.dispose();
    rig.dispose();
    assert.equal(rig.root.parent, null);
    assert.equal(released.size, resources.size);
    other.dispose();
  }
});

test("moving hunters keep their buffers, local feet and AI-controlled facing and shadow", () => {
  const point = new I.Vector3();
  for (const name of species) {
    const { root, shadow, animate, dispose } = makeHunter(I, name);
    root.position.set(1, 0.2, 3);
    root.rotation.y = 0.6;
    shadow.position.y = -0.197;
    const parts = new Map();
    root.traverse(obj => {
      if (obj.isMesh && obj !== shadow) parts.set(obj, obj.geometry.attributes.position.array);
    });
    for (const phase of ["patrol", "alert", "windup", "strike", "recover"]) {
      for (const u of [0, 0.2, 0.5, 1]) {
        animate(2 + u, phase, u, 3 * u);
        root.updateMatrixWorld();
        let low = Infinity;
        for (const [mesh, buffer] of parts) {
          const { position, normal } = mesh.geometry.attributes;
          assert.equal(position.array, buffer);
          assert.ok(normal.array.every(Number.isFinite));
          for (let i = 0; i < position.count; i++) {
            point.fromBufferAttribute(position, i);
            assert.ok(mesh.geometry.boundingSphere.distanceToPoint(point) < 1e-7, mesh.name);
            point.applyMatrix4(mesh.matrixWorld);
            low = Math.min(low, point.y - 0.2);
          }
        }
        if (name !== "owl" || phase === "patrol") assert.ok(Math.abs(low) < 0.01, name);
        assert.ok(root.position.equals(new I.Vector3(1, 0.2, 3)));
        assert.equal(root.rotation.y, 0.6);
        assert.equal(shadow.position.y, -0.197);
      }
    }
    dispose();
  }
});

test("windups signal raised wings, a rearing head, a crouch and raised forelegs before the strike", () => {
  for (const [name, part, read, delta] of [
    ["owl", "wing-right", wing => wing.rotation.z, 0.7],
    ["snake", "head", head => head.position.y, 0.09],
    ["ferret", "back", back => -back.position.y, 0.02],
    ["spider", "leg-0-right", leg => leg.rotation.z, 0.5],
  ]) {
    const rig = makeHunter(I, name);
    const joint = rig.root.getObjectByName(name + "-" + part);
    const eyes = rig.root.getObjectByName(name + "-eyes").material;
    const rest = read(joint), idle = eyes.emissiveIntensity;
    rig.animate(0, "windup", 1);
    const ready = read(joint);
    assert.ok(ready - rest > delta && eyes.emissiveIntensity > idle, name);
    rig.animate(0, "strike", 0.3);
    assert.ok(read(joint) < ready, name);
    rig.animate(0, "recover", 1);
    assert.equal(read(joint), rest);
    assert.equal(eyes.emissiveIntensity, idle);
    rig.dispose();
  }
});
