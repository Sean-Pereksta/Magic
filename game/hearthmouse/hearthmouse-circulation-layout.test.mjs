import test from "node:test";
import assert from "node:assert/strict";
import {
  AGENT_CLEARANCES,
  DOORWAY_CORRIDORS,
  ROOM_LAYOUTS,
  SAFE_DECOR_REGIONS,
  SECRET_ROUTE_ENTRANCES,
  SECRET_ROUTES,
  TUNNEL_FAMILY_PROFILES,
  TRAP_ANCHORS,
  TRAVEL_LANES,
  doorwayProtectedBounds,
  openTunnelLinks,
  roomForPoint,
  validateCirculationPlacement,
  validateTrapAnchors,
} from "./hearthmouse-circulation-layout.mjs";
import { BACKROOM_DECORATIONS, validateDecorLayout } from "./hearthmouse-backroom-decor.mjs";
import { EVENT_PROP_ANCHORS } from "./hearthmouse-living-house.mjs";

test("all authored decor, trap anchors, and event props pass the shared circulation validator", () => {
  assert.deepEqual(validateDecorLayout(), []);
  assert.deepEqual(validateTrapAnchors(), []);
  for (const prop of Object.values(EVENT_PROP_ANCHORS).flat()) {
    assert.deepEqual(validateCirculationPlacement(prop, { padding: 0.1 }), [], prop.name);
  }
});

test("every doorway protects its whole opening plus a deep cat turning funnel", () => {
  assert.equal(DOORWAY_CORRIDORS.length, 18);
  assert.deepEqual(DOORWAY_CORRIDORS.find(d => d.id === "patio-door")?.rooms, ["backyard", "dining"]);
  assert.deepEqual(DOORWAY_CORRIDORS.find(d => d.id === "suite-door")?.rooms, ["bathroom", "bedroom"]);
  assert.deepEqual(DOORWAY_CORRIDORS.find(door => door.id === "garden-door")?.rooms, ["living", "backyard"]);
  assert.ok(AGENT_CLEARANCES.cat > AGENT_CLEARANCES.mouse);
  for (const doorway of DOORWAY_CORRIDORS) {
    const bounds = doorwayProtectedBounds(doorway);
    const protectedWidth = doorway.width + doorway.catTurnMargin * 2;
    const actualWidth = doorway.travelAxis === "z" ? bounds.maxX - bounds.minX : bounds.maxZ - bounds.minZ;
    const actualDepth = doorway.travelAxis === "z" ? bounds.maxZ - bounds.minZ : bounds.maxX - bounds.minX;
    assert.ok(actualWidth >= protectedWidth - 1e-8, doorway.id);
    assert.ok(actualDepth >= 2.14, doorway.id);
  }
});

test("every side room stays detailed while retaining a continuous authored travel lane", () => {
  const sideRooms = ROOM_LAYOUTS.filter((room) => !["living", "kitchen"].includes(room.id));
  assert.equal(SAFE_DECOR_REGIONS.length, ROOM_LAYOUTS.length);
  for (const room of sideRooms) {
    assert.ok(TRAVEL_LANES.some((lane) => lane.roomId === room.id), `${room.id} lane`);
    assert.ok(BACKROOM_DECORATIONS.filter((spec) => spec.room === room.id).length >= 4, `${room.id} decor`);
  }
  assert.ok(TRAVEL_LANES.some((lane) => lane.kind === "stairs"));
  for (const id of ["hallway-center", "hallway-spine", "hallway-north-branch"]) assert.ok(TRAVEL_LANES.some((lane) => lane.id === id));
});

test("traps cannot overlap doorways, stairs, lanes, or secret entrances", () => {
  for (const trap of TRAP_ANCHORS) {
    const failures = validateCirculationPlacement(trap, { padding: 0.1 });
    assert.equal(failures.length, 0, `${trap.id}: ${JSON.stringify(failures)}`);
  }
  assert.equal(SECRET_ROUTE_ENTRANCES.length, SECRET_ROUTES.length * 2);
  assert.equal(SECRET_ROUTES.length, 20);
  for (const entrance of SECRET_ROUTE_ENTRANCES) {
    assert.ok(["x", "z"].includes(entrance.axis), entrance.id);
    assert.ok(Math.hypot(entrance.normalX, entrance.normalZ) > 0.99, entrance.id);
  }
});

test("the mouse map uses five physically distinct tunnel families with rare alcoves", () => {
  assert.deepEqual(new Set(SECRET_ROUTES.map((route) => route.family)), new Set(Object.keys(TUNNEL_FAMILY_PROFILES)));
  assert.ok(SECRET_ROUTES.filter((route) => route.alcove).length >= 4);
  for (const route of SECRET_ROUTES) {
    assert.equal(route.mouseOnly, true, route.id);
    assert.equal(TUNNEL_FAMILY_PROFILES[route.family].catAccess, false, route.id);
    assert.ok(route.width <= 0.4 && route.crawlHeight <= 0.3, route.id);
    assert.ok(route.duration >= 0.9 && route.duration <= 2.8, route.id);
  }
});

test("the cat-accessible doorway graph connects every authored room", () => {
  const connected = new Set(["living"]);
  for (let changed = true; changed;) {
    changed = false;
    for (const doorway of DOORWAY_CORRIDORS) {
      const [a, b] = doorway.rooms;
      if (connected.has(a) === connected.has(b)) continue;
      connected.add(a);
      connected.add(b);
      changed = true;
    }
  }
  assert.deepEqual([...ROOM_LAYOUTS.map((room) => room.id).filter((id) => !connected.has(id))], []);
});

test("every room has two distinct ways out once all shortcuts are unlocked", () => {
  const links = openTunnelLinks(11);
  assert.equal(links.length, SECRET_ROUTES.length);
  const used = new Set();
  for (const { route, a, b, opens } of links) {
    assert.equal(route.oneWay, false);
    assert.ok(!openTunnelLinks(opens - 1).some(link => link.route === route));
    assert.ok(openTunnelLinks(opens).some(link => link.route === route));
    for (const end of [a, b]) {
      assert.ok(!used.has(end.id), end.id);
      used.add(end.id);
      assert.equal(roomForPoint(end.x + end.normalX * .12, end.z + end.normalZ * .12), end.roomId, end.id);
    }
  }
  const connections = links.map(({ a, b }) => [a.roomId, b.roomId]);
  for (const { id } of ROOM_LAYOUTS) {
    const tunnels = connections.filter(pair => pair.includes(id)).flat().filter(room => room !== id);
    assert.ok(tunnels.length, id);
    const destinations = new Set(tunnels);
    for (const { rooms } of DOORWAY_CORRIDORS) {
      if (rooms.includes(id)) for (const room of rooms) if (room !== id) destinations.add(room);
    }
    assert.ok(destinations.size >= 2, id);
  }
});
