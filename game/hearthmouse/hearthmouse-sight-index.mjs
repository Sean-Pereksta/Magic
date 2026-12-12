// Keep the original meshes for exact ray tests, including openings cut into
// walls. A long, thin wall's bounding sphere used to cover multiple rooms.
export function rebuildOccluderSpatialIndex(engine, expansion) {
  const grid = expansion.spatial.occluders;
  const fallbacks = expansion.scratch.occluderFallbacks;
  const bounds = expansion.scratch.sightBounds = new WeakMap();
  const moving = new Set();
  for (const door of expansion.roomDoors ?? []) moving.add(door.mesh);
  for (const prop of expansion.dynamicProps?.values() ?? []) moving.add(prop.mesh);
  grid.clear();
  fallbacks.length = 0;
  for (const object of engine.world.occluders) {
    if (!object) continue;
    object.updateWorldMatrix?.(true, false);
    const geometry = object.geometry;
    // Never use stale bounds for door swings, moving props or compound models.
    if (!geometry || object.children?.length || moving.has(object) || object.userData?.dynamic ||
        object.isSkinnedMesh || object.isInstancedMesh || object.morphTargetInfluences) {
      fallbacks.push(object);
      continue;
    }
    if (!geometry.boundingBox) geometry.computeBoundingBox?.();
    const box = object.matrixWorld && geometry.boundingBox?.clone?.().applyMatrix4(object.matrixWorld);
    if (!box || box.isEmpty() || !Number.isFinite(box.min.x + box.min.y + box.min.z + box.max.x + box.max.y + box.max.z)) {
      fallbacks.push(object);
      continue;
    }
    box.expandByScalar(1e-5);
    bounds.set(object, box);
    grid.insertBounds(object, box.min.x, box.min.z, box.max.x, box.max.z);
  }
}

export function occluderCandidatesForSight(expansion, start, probes, count) {
  let minX = Infinity, minY = Infinity, minZ = Infinity;
  let maxX = -Infinity, maxY = -Infinity, maxZ = -Infinity;
  for (let i = 0; i < count; i++) {
    const p = probes[i];
    minX = Math.min(minX, p.x); maxX = Math.max(maxX, p.x);
    minY = Math.min(minY, p.y); maxY = Math.max(maxY, p.y);
    minZ = Math.min(minZ, p.z); maxZ = Math.max(maxZ, p.z);
  }
  const objects = expansion.spatial.occluders.queryAabb(
    Math.min(start.x, minX), Math.min(start.z, minZ),
    Math.max(start.x, maxX), Math.max(start.z, maxZ),
    expansion.scratch.occluderObjects,
  );
  // Test one segment against each box expanded by the probe half-width
  // on each axis. This encloses *all* rays, including those on a different
  // floor. A separating axis can only reject a box if every probe misses.
  const dx = ((maxX + minX) * 0.5 - start.x) * 0.5;
  const dy = ((maxY + minY) * 0.5 - start.y) * 0.5;
  const dz = ((maxZ + minZ) * 0.5 - start.z) * 0.5;
  const ax = Math.abs(dx), ay = Math.abs(dy), az = Math.abs(dz);
  const bounds = expansion.scratch.sightBounds;
  let kept = 0;
  for (let i = 0; i < objects.length; i++) {
    const object = objects[i];
    const box = bounds?.get(object);
    // Objects inserted directly since the last rebuild still get exact tests.
    if (box) {
      const { min, max } = box;
      const x = start.x + dx - (min.x + max.x) * 0.5;
      const y = start.y + dy - (min.y + max.y) * 0.5;
      const z = start.z + dz - (min.z + max.z) * 0.5;
      const ex = (max.x - min.x + maxX - minX) * 0.5;
      const ey = (max.y - min.y + maxY - minY) * 0.5;
      const ez = (max.z - min.z + maxZ - minZ) * 0.5;
      if (Math.abs(x) > ex + ax || Math.abs(y) > ey + ay || Math.abs(z) > ez + az ||
          Math.abs(y * dz - z * dy) > ey * az + ez * ay ||
          Math.abs(z * dx - x * dz) > ez * ax + ex * az ||
          Math.abs(x * dy - y * dx) > ex * ay + ey * ax) continue;
    }
    objects[kept++] = object;
  }
  objects.length = kept;
  for (const object of expansion.scratch.occluderFallbacks) objects.push(object);
  return objects;
}
