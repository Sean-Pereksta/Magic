import test from "node:test";
import assert from "node:assert/strict";
import { bundledRuntime } from "./hearthmouse-runtime-fixture.mjs";
import { buildGiantHouse, PLANS } from "./hearthmouse-giant-house.mjs";
import { ROOM_LAYOUTS, DOORWAY_CORRIDORS, SECRET_ROUTES } from "./hearthmouse-circulation-layout.mjs";
import { atlasSnapshot } from "./hearthmouse-atlas.mjs";

const { I, world } = bundledRuntime();
function engine(layout = 0) {
  const engine = {
    world: world(new I.Group()), snapshot: { night: 1 }, __expansion: {},
    playerPosition: new I.Vector3(-6.8, .025, 3.75), playerElevation: 0, yaw: -Math.PI / 2,
  };
  buildGiantHouse(engine, I, layout);
  return engine;
}

test("the house map reveals only open connections and follows temporary door events", () => {
  const e = engine();
  const first = atlasSnapshot(e);
  assert.equal(first.room, "living");
  assert.equal(first.player.degrees, 90);
  assert.deepEqual(first.doors.map(d => d.id), ["garden-door", "main-shortcut"]);
  e.__expansion.temporaryRoomId = "study";
  const early = atlasSnapshot(e);
  assert.equal(early.ground.find(room => room.id === "study").open, true);
  assert.ok(early.doors.some(d => d.id === "study-door"));
  assert.ok(!early.doors.some(d => d.id === "children-door"));
  e.__expansion.temporaryRoomId = null;
  assert.equal(atlasSnapshot(e).ground.find(room => room.id === "study").open, false);
  e.snapshot.night = 11;
  const late = atlasSnapshot(e);
  assert.equal(late.ground.filter(r => r.open).length, ROOM_LAYOUTS.length);
  assert.deepEqual(late.doors, DOORWAY_CORRIDORS);
});

test("the map follows all three stair flights and the built walls in every house", () => {
  for (const layout of PLANS.keys()) {
    const e = engine(layout);
    const { stairs, furniture } = atlasSnapshot(e);
    assert.deepEqual(stairs.map(s => [s.from, s.to]), [
      ["living", "attic"], ["kitchen", "greenhouse"], ["backyard", "attic"],
    ]);
    const wall = furniture.filter(c => c.name === "timber-upper" && c.minX < 0 && c.maxX > 0);
    for (const z of PLANS[layout].doors) assert.ok(!wall.some(c => c.minZ < z && c.maxZ > z));
    assert.ok(wall.length);
    for (const stair of stairs) {
      e.playerPosition.copy(stair.bottom);
      e.playerElevation = 0;
      const start = atlasSnapshot(e);
      assert.equal(start.upstairs, false);
      assert.equal(start.room, stair.from);
      e.playerPosition.copy(stair.top);
      e.playerElevation = stair.top.y;
      const end = atlasSnapshot(e);
      assert.equal(end.upstairs, true);
      assert.equal(end.room, stair.to);
    }
  }
});

test("closing the pantry shortcut only removes that opening from the map", () => {
  const e=engine();
  e.snapshot.night=8;
  e.__expansion.navEdges=[{doorId:"pantry-hall-door",dynamicProp:"closed-shortcut"}];
  const collider={active:true};
  e.__expansion.dynamicProps=new Map([["closed-shortcut",{collider}]]);
  const openDoors=()=>atlasSnapshot(e).doors.map(d=>d.id);
  assert.ok(!openDoors().includes("pantry-hall-door"));
  assert.ok(openDoors().includes("pantry-kitchen-door"));
  collider.active=false;
  assert.ok(openDoors().includes("pantry-hall-door"));
});

test("the atlas reveals hunters and tunnel endpoints only in accessible rooms", () => {
  const e = engine();
  e.regionalHint = id => "Hunter in " + id;
  e.__expansion.temporaryRoomId = "study";
  const first = atlasSnapshot(e);
  assert.deepEqual(first.tunnels.map(({ route }) => route.id), ["couch-burrow", "partition-gap", "garden-grate"]);
  assert.ok(!first.tunnels.some(({ a, b }) => a.roomId === "study" || b.roomId === "study"));
  for (const room of [...first.ground, ...first.upper]) {
    assert.equal(room.hunter, room.open ? "Hunter in " + room.id : undefined);
  }
  e.snapshot.night = 11;
  e.__expansion.roomDoors = [{ id: "suite-door", collider: { active: true } }];
  const late = atlasSnapshot(e);
  assert.equal(late.tunnels.length, SECRET_ROUTES.length);
  assert.ok(late.doors.some(d => d.id === "patio-door"));
  assert.ok(!late.doors.some(d => d.id === "suite-door"));
  e.__expansion.roomDoors[0].collider.active = false;
  assert.ok(atlasSnapshot(e).doors.some(d => d.id === "suite-door"));
});
