// The light count is part of Three's program key. Reuse two unshadowed slots
// across the menu, floor changes, room events and subsequent house layouts.
// No new PointLight or shader variant is needed in the middle of a chase.
const byRoot = new WeakMap();

export function houseLamps(engine) {
  const root = engine?.world?.root ?? engine?.scene;
  if (!root?.add) return;
  const existing = byRoot.get(root);
  if (existing) return existing;
  const template = root.getObjectByProperty?.("isPointLight", true);
  if (!template?.clone) return;

  function reserve(name) {
    const lamp = template.clone(false);
    lamp.name = name;
    lamp.castShadow = false;
    lamp.intensity = 0;
    lamp.distance = 7;
    lamp.visible = true;
    root.add(lamp);
    return lamp;
  }
  const lamps = {
    practical: reserve("giant-practical"),
    event: reserve("household-temporary-light"),
  };
  lamps.event.decay = 2;
  byRoot.set(root, lamps);
  return lamps;
}
