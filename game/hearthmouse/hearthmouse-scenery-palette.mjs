import { mergeStaticMeshes } from "./hearthmouse-habitat.mjs";

// Only the authored, opaque room parts opt in. All of these use the same
// untextured standard shader with two variable parameters and a diffuse tint.
function palettePart(node) {
  const m = node.material;
  return node.userData?.sceneryPalette && !m.transparent && !m.map && !m.vertexColors &&
    !node.userData.dynamic && !node.userData.interactive && !m.emissive.getHex();
}

export function staticMaterialKey(node) {
  const m = node.material;
  return palettePart(node) ? `palette:${m.roughness}:${m.metalness}:${m.side}` : m.uuid;
}

// Bake each part straight into one indexed mesh in its parent's space. The
// inputs already share a parent. No per-part geometry clones or world inverses.
function mergePalette(I, nodes) {
  const first = nodes[0];
  const sample = first.geometry;
  const Geometry = Object.getPrototypeOf(I.BoxGeometry.prototype).constructor;
  const Attribute = sample.attributes.position.constructor;
  const vertexCount = nodes.reduce((n, part) => n + part.geometry.attributes.position.count, 0);
  const position = new Float32Array(vertexCount * 3);
  const normal = new Float32Array(vertexCount * 3);
  const color = new Float32Array(vertexCount * 3);
  const uv = new Float32Array(vertexCount * 2);
  const indices = [];
  const normalMatrix = first.normalMatrix.clone();
  let offset = 0;
  for (const node of nodes) {
    if (node.matrixAutoUpdate) node.updateMatrix();
    const t = node.matrix.elements;
    const n = normalMatrix.getNormalMatrix(node.matrix).elements;
    const a = node.geometry.attributes;
    const p = a.position.array, v = a.normal.array;
    const tint = node.material.color;
    for (let i = 0; i < a.position.count * 3; i += 3) {
      const out = offset * 3 + i;
      const x = p[i], y = p[i + 1], z = p[i + 2];
      position[out]     = x * t[0] + y * t[4] + z * t[8]  + t[12];
      position[out + 1] = x * t[1] + y * t[5] + z * t[9]  + t[13];
      position[out + 2] = x * t[2] + y * t[6] + z * t[10] + t[14];
      const nx = v[i] * n[0] + v[i + 1] * n[3] + v[i + 2] * n[6];
      const ny = v[i] * n[1] + v[i + 1] * n[4] + v[i + 2] * n[7];
      const nz = v[i] * n[2] + v[i + 1] * n[5] + v[i + 2] * n[8];
      const length = Math.hypot(nx, ny, nz) || 1;
      normal[out] = nx / length;
      normal[out + 1] = ny / length;
      normal[out + 2] = nz / length;
      color[out] = tint.r;
      color[out + 1] = tint.g;
      color[out + 2] = tint.b;
    }
    uv.set(a.uv.array, offset * 2);
    if (node.geometry.index) {
      for (const index of node.geometry.index.array) indices.push(index + offset);
    } else {
      // A gnawed opening replaces its original box with non-indexed pieces.
      for (let i = 0; i < a.position.count; i++) indices.push(i + offset);
    }
    offset += a.position.count;
  }
  const geometry = new Geometry();
  geometry.setIndex(indices);
  geometry.setAttribute("position", new Attribute(position, 3));
  geometry.setAttribute("normal", new Attribute(normal, 3));
  geometry.setAttribute("color", new Attribute(color, 3));
  geometry.setAttribute("uv", new Attribute(uv, 2));
  geometry.computeBoundingBox();
  geometry.computeBoundingSphere();
  return geometry;
}

export function createSceneryBatch(I, nodes, parent) {
  const first = nodes[0];
  if (!palettePart(first)) return new I.Mesh(mergeStaticMeshes(I, nodes, parent), first.material);
  const material = first.material.clone();
  material.color.setHex(0xffffff);
  material.vertexColors = true;
  const mesh = new I.Mesh(mergePalette(I, nodes), material);
  mesh.userData.ownsBatchMaterial = true;
  return mesh;
}

export function disposeSceneryBatch(mesh) {
  mesh.removeFromParent();
  mesh.geometry.dispose();
  if (mesh.userData.ownsBatchMaterial) mesh.material.dispose();
}
