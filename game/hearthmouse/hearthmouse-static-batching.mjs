import { installHouseOcclusion } from "./hearthmouse-house-occlusion.mjs";
import { staticMaterialKey, createSceneryBatch, disposeSceneryBatch } from "./hearthmouse-scenery-palette.mjs";
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";

const STATIC_NAMES = /^(?:living-floor|kitchen-floor|north-wall|south-wall|west-wall|east-wall|ceiling|partition|north-baseboard|south-baseboard|west-baseboard|east-baseboard|living-rug|sofa-|coffee-table-|bookcase|book-|east-lower-cabinets|north-lower-cabinets|east-counter|north-counter|island-|dining-table-|chair-|window-frame-|pantry-shelf-|pantry-box-|reading-chair-|window-bench-|study-desk|study-bed|study-mattress|study-rug|laundry-folding-table|laundry-table-leg)/;
const EXCLUDE = /door|nest|stockpile|mouse|cat|hole|tunnel|refuge|shelter|gap|night-|food|trap|vacuum|dog|lamp|light|curtain|climb|household/i;
const stateByWorld = new WeakMap();

// Only merge fixed trim, never route handles, trap mechanisms or tunnel
// interiors (which can be enabled independently during transit).
const TRIM = /^(?:mouse-hole-(?:recess|chipped-plaster|top|side|splinter|paper-clue|pipe|crumb|fabric-fringe)|mouse-vent-slat|mouse-tunnel-(?:floor|roof))-/;
function staticDetail(node) {
  return (node.parent?.name === "hearthmouse-living-house-night" && TRIM.test(node.name)) ||
    (node.parent?.name === "hearthmouse-noisy-floor-details" && node.name.startsWith("noise-detail-"));
}

export function staticBatchEligible(node, root, dynamic = new Set()) {
  if (!node?.isMesh || node.isSkinnedMesh || node.morphTargetInfluences || Array.isArray(node.material) || dynamic.has(node)) return false;
  if (node.children?.length || node.material?.transparent || node.material?.opacity < 1 || node.material?.onBeforeCompile?.__custom) return false;
  if (!node.geometry?.attributes?.normal || !node.geometry.attributes.uv || node.userData?.__hearthmousePersistentStructure) return false;
  if (node.userData?.interactive || node.userData?.dynamic || node.userData?.__mouseTunnelRoute || node.userData?.__staticVisualBatch) return false;
  if (staticDetail(node)) return true;
  if (EXCLUDE.test(node.name)) return false;
  if (node.parent === root) return STATIC_NAMES.test(node.name);
  // Only explicit construction-time marks qualify deeper room furniture/decor.
  return node.userData?.staticScenery === true;
}

export function batchStaticScenery(engine, I) {
  const root = engine.world.root;
  let state = stateByWorld.get(root);
  if (!state) {
    stateByWorld.set(root, state = { groups: new Map() });
    installHouseOcclusion(engine);
    // Three propagates a forced matrix refresh from auto-updating parents even
    // to hidden children. Only the house and scene anchors are stationary.
    for (const anchor of [engine.scene, root]) {
      if (!anchor?.matrixAutoUpdate) continue;
      anchor.updateMatrix();
      anchor.matrixAutoUpdate = false;
    }
  }
  const dynamic = new Set();
  for (const prop of engine.__expansion?.dynamicProps?.values() ?? []) dynamic.add(prop.mesh);
  for (const door of engine.__expansion?.roomDoors ?? []) dynamic.add(door.mesh);
  // Only live descendants join a batch. A campaign can replace an entire
  // layout without detaching each of its children from their old parents.
  const groups = new Map();
  root.traverse(node => {
    // Nightly roots and carved passage transforms are fixed after placement.
    // Let moving children (vacuum, trap bars) keep their own matrix updates.
    if (node.matrixAutoUpdate && (node.name === "hearthmouse-living-house-night" ||
        node.name === "hearthmouse-noisy-floor-details" || node.name.startsWith("mouse-tunnel-interior-") ||
        node.parent?.name.startsWith("mouse-tunnel-interior-"))) {
      node.updateMatrix();
      node.matrixAutoUpdate = false;
    }
    if (!staticBatchEligible(node, root, dynamic) || node.userData.__hearthmouseStructureRemoved) return;
    if (!node.visible && !node.userData.__staticBatched) return;
    const detail = staticDetail(node);
    if (detail) node.userData.sceneryPalette = true;
    // Keep trim batches local so that a doorway downstairs doesn't keep
    // every other entrance throughout the house in the same draw.
    const cell = detail ? Math.floor(node.position.x / 7) + "," + Math.floor(node.position.z / 7) : "";
    const key = `${cell}:${node.parent.uuid}:${staticMaterialKey(node)}:${node.castShadow}:${node.receiveShadow}:${node.renderOrder}:${node.layers.mask}`;
    let group = groups.get(key);
    if (!group) groups.set(key, group = { nodes: [], signature: "" });
    group.nodes.push(node);
    group.signature += `${node.id}:${node.geometry.id}:${node.material.id};`;
  });
  const next = new Map();
  for (const [key, { nodes, signature }] of groups) {
    if (nodes.length < 2) continue;
    const existing = state.groups.get(key);
    if (existing?.signature === signature && existing.batch.parent === existing.parent) {
      next.set(key, existing);
      continue;
    }
    const first = nodes[0], parent = first.parent;
    const batch = createSceneryBatch(I, nodes, parent);
    batch.name = "static-furniture-visual-batch"; batch.userData.__staticVisualBatch = true;
    batch.castShadow = first.castShadow; batch.receiveShadow = first.receiveShadow;
    batch.renderOrder = first.renderOrder; batch.layers.mask = first.layers.mask;
    // Merged geometry has fresh bounds in parent space. The renderer can skip
    // invisible furniture batches while room unlock visibility still comes from the parent.
    batch.updateMatrix(); batch.matrixAutoUpdate = false;
    next.set(key, { batch, nodes, parent, signature });
  }
  for (const [key, group] of state.groups) {
    if (next.get(key) === group) continue;
    const { batch, nodes } = group;
    disposeSceneryBatch(batch);
    for (const node of nodes) { node.visible = !node.userData.__hearthmouseStructureRemoved; delete node.userData.__staticBatched; }
  }
  for (const [key, group] of next) {
    if (state.groups.get(key) === group) continue;
    const { batch, nodes, parent } = group;
    parent.add(batch);
    for (const node of nodes) { node.visible = false; node.userData.__staticBatched = true; node.updateMatrix(); node.matrixAutoUpdate = false; }
  }
  state.groups = next;
  const manager = engine.__expansion?.performanceManager;
  if (manager) manager.stats.staticDrawsSaved = [...next.values()].reduce((n, group) => n + group.nodes.length - 1, 0);
  return next.size;
}

// Dynamic food, dropped items, agents and event doors are ineligible for
// static baking. Changing their count or route state must not re-walk the
// thousands of meshes in the house during play.
export function syncHouseBatches(engine, I) {
  if (!I || !engine.__livingHouse?.root) return;
  const root = engine.world.root;
  const state = stateByWorld.get(root);
  const layout = engine.__giantHouse?.root;
  if (state && state.nightRoot === engine.__livingHouse.root && state.layout === layout && state.night === engine.snapshot.night) return false;
  batchStaticScenery(engine, I);
  Object.assign(stateByWorld.get(root), {
    layout, nightRoot: engine.__livingHouse.root, night: engine.snapshot.night,
  });
  return true;
}

registerFrameVisualStage("bake-static-scenery", engine => syncHouseBatches(engine, globalThis.window?.HearthmouseInternals));
