// A wall projects a rectangular cone of shadow from the camera. Reject a mesh
// only when its entire world AABB lies inside one cone, behind the opaque face.
// Use the actual panels, not room IDs: stairs, dormers and open doorways can
// reveal a sliver of another room even when the camera is far from the portal.
const shell = /^(?:joinery-(?:deck|upper)|partition-(?:north|south)|rebuilt-(?:main|study|laundry)-.*|(?:.*-)?(?:north|south|east|west)-wall(?:-.*)?)$/;
const installed = new WeakSet();
const PAD = .003;

// Transform local bounds with |M| * halfSize. No cloning Box3s or transforming
// eight points per object. World matrices are current in Scene.onBeforeRender.
function worldBounds(mesh, out) {
  const g = mesh.geometry;
  if (!g.boundingBox) g.computeBoundingBox();
  const { min, max } = g.boundingBox;
  const x = (max.x + min.x) / 2, y = (max.y + min.y) / 2, z = (max.z + min.z) / 2;
  const w = max.x - x, h = max.y - y, d = max.z - z;
  const t = mesh.matrixWorld.elements;
  out.x = t[0] * x + t[4] * y + t[8] * z + t[12];
  out.y = t[1] * x + t[5] * y + t[9] * z + t[13];
  out.z = t[2] * x + t[6] * y + t[10] * z + t[14];
  out.w = Math.abs(t[0]) * w + Math.abs(t[4]) * h + Math.abs(t[8]) * d;
  out.h = Math.abs(t[1]) * w + Math.abs(t[5]) * h + Math.abs(t[9]) * d;
  out.d = Math.abs(t[2]) * w + Math.abs(t[6]) * h + Math.abs(t[10]) * d;
}

function opaquePanel(node, root, camera) {
  if (node.geometry?.type !== "BoxGeometry" || !shell.test(node.name) ||
      node.userData.mouseOpening || node.userData.__hearthmouseStructureRemoved) return false;
  if (!node.visible && !node.userData.__staticBatched && !node.userData.__hearthmouseBatchedStructure) return false;
  const m = node.material;
  if (!m?.visible || m.transparent || !m.depthWrite || m.alphaTest || m.wireframe ||
      m.displacementMap || m.clippingPlanes || m.side === 1 || !node.layers.test(camera.layers)) return false;
  const t = node.matrixWorld.elements;
  if (t[1] || t[2] || t[4] || t[6] || t[8] || t[9]) return false;
  let p = node.parent;
  for (; p && p !== root; p = p.parent) if (!p.visible) return false;
  return p === root;
}

function project(planes, center, radius, a, b, ra, rb, near) {
  const distance = Math.abs(center) - radius;
  if (distance < near || distance > 13 || ra < .18 || rb < .18) return;
  // Keep an inset around every edge to err in favour of drawing at seams.
  const p = planes.items[planes.count] ?? (planes.items[planes.count] = {});
  planes.count++;
  p.sign = center < 0 ? -1 : 1;
  // Leave anything fixed to the wall itself (inlaid panels and trim)
  // untouched, including details close enough to share its depth.
  p.depth = Math.abs(center) + radius + PAD;
  p.left = (a - ra + PAD) / distance;
  p.right = (a + ra - PAD) / distance;
  p.bottom = (b - rb + PAD) / distance;
  p.top = (b + rb - PAD) / distance;
}

function behind(planes, center, radius, a, b, ra, rb) {
  for (let i = 0; i < planes.count; i++) {
    const p = planes.items[i];
    const near = center * p.sign - radius;
    if (near < p.depth) continue;
    const far = near + radius * 2;
    // Check the extreme corner for each of the four side planes.
    if (a - ra > p.left * (p.left > 0 ? far : near) &&
        a + ra < p.right * (p.right > 0 ? near : far) &&
        b - rb > p.bottom * (p.bottom > 0 ? far : near) &&
        b + rb < p.top * (p.top > 0 ? near : far)) return true;
  }
  return false;
}

const planes = () => ({ items: [], count: 0 });

export function installHouseOcclusion(engine) {
  const scene = engine.scene;
  if (!scene || installed.has(scene)) return;
  installed.add(scene);
  const before = scene.onBeforeRender, after = scene.onAfterRender;
  const wallsX = planes(), wallsZ = planes(), floors = planes();
  const bounds = {}, hidden = [];
  let cx, cy, cz, fx, fy, fz, updatingShadows;

  function outsideView(x, y, z, w, h, d) {
    // Completely behind the eye. Three already handles these via its
    // frustum. Avoid doing any projected-wall tests for them.
    return x * fx + y * fy + z * fz > Math.abs(w * fx) + Math.abs(h * fy) + Math.abs(d * fz);
  }

  function visit(node) {
    // Only leaves may be hidden. A parent mesh's bounds need not enclose its
    // children. Preserve shadow casters on actual shadow-map refresh frames.
    if (!node.isMesh || node.children.length || !node.frustumCulled ||
        (updatingShadows && node.castShadow) || node.isSkinnedMesh || node.isInstancedMesh ||
        node.morphTargetInfluences || node.material?.displacementMap || !node.material?.depthTest ||
        node.name.includes("-gap-")) return;
    worldBounds(node, bounds);
    const x = bounds.x - cx, y = bounds.y - cy, z = bounds.z - cz;
    const { w, h, d } = bounds;
    if (outsideView(x, y, z, w, h, d)) return;
    if (behind(floors, y, h, x, z, w, d) ||
        behind(wallsX, x, w, z, y, d, h) ||
        behind(wallsZ, z, d, x, y, w, h)) {
      hidden.push(node);
      node.visible = false;
    }
  }

  function restore() {
    for (let i = 0; i < hidden.length; i++) hidden[i].visible = true;
    hidden.length = 0;
  }

  scene.onBeforeRender = function (renderer, scene, camera) {
    if (hidden.length) restore(); // A lost GL context can interrupt the previous pass.
    before?.apply(this, arguments);
    const world = engine.world;
    if (!world?.root?.visible || !world.occluders || camera !== engine.camera ||
        !camera?.isPerspectiveCamera || renderer.xr?.isPresenting || engine.__livingHouse?.playerTunnelTransit) return;
    const t = camera.matrixWorld.elements;
    cx = t[12]; cy = t[13]; cz = t[14];
    fx = t[8]; fy = t[9]; fz = t[10];
    const projection = camera.projectionMatrix.elements;
    // If the near clip rectangle could cross a panel, it isn't a safe blocker.
    const near = camera.near * Math.hypot(1, 1 / projection[0], 1 / projection[5]) + PAD;
    floors.count = wallsX.count = wallsZ.count = 0;
    for (const panel of world.occluders) {
      if (!opaquePanel(panel, world.root, camera)) continue;
      worldBounds(panel, bounds);
      const x = bounds.x - cx, y = bounds.y - cy, z = bounds.z - cz;
      const { w, h, d } = bounds;
      if (outsideView(x, y, z, w, h, d)) continue;
      if (h < w && h < d) project(floors, y, h, x, z, w, d, near);
      else if (w < d) project(wallsX, x, w, z, y, d, h, near);
      else project(wallsZ, z, d, x, y, w, h, near);
    }
    const shadow = renderer.shadowMap;
    updatingShadows = shadow?.enabled && (shadow.needsUpdate || shadow.autoUpdate);
    world.root.traverseVisible(visit);
  };
  // Visibility outside the render pass (AI sight, interactions, unlocks,
  // tunnel carving, future frames) is untouched.
  scene.onAfterRender = function () {
    restore();
    after?.apply(this, arguments);
  };
}
