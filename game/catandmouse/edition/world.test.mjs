import { test } from 'node:test';
import assert from 'node:assert/strict';
import { generateWorld, HUNT_MAPS, validWorld } from './worlds.mjs';
import { findPath, tileAt } from './navigation.mjs';
import { createFinds } from './exploration.mjs';

const ids = Object.keys(HUNT_MAPS);
const open = (world, x, y) => '.:'.includes(tileAt(world, x, y));

test('all twenty battles support four openings, separated enemy lanes and a resupply in every room', () => {
  assert.equal(ids.length, 20);
  for (const id of ids) for (let seed = 0; seed < 5; seed++) {
    const world = generateWorld(id, seed);
    assert.ok(validWorld(world));
    const { rooms, size, playerSpawns, spawns } = world;
    assert.equal(rooms.length, { 128:36, 160:49, 192:64, 224:70 }[size]);
    assert.equal(new Set(rooms.map(r => r.region)).size, 9);
    assert.equal(new Set(rooms.map(r => r.name)).size, rooms.length);
    assert.equal(playerSpawns.length, 4);
    assert.equal(spawns.length, 8);
    assert.equal(new Set(spawns.map(s => world.roomAt(s.x, s.y))).size, spawns.length);
    const reservedRooms = new Set([...spawns, ...playerSpawns].map(p => world.roomAt(p.x, p.y)));
    assert.equal(world.finds.length, 9);
    assert.equal(new Set(world.finds.map(item => world.roomAt(item.x, item.y).region)).size, 9);
    assert.ok(world.finds.every(item => !reservedRooms.has(world.roomAt(item.x, item.y))));
    for (const kind of ['crate', 'blueprint', 'relic']) {
      assert.equal(world.finds.filter(item => item.kind === kind).length, 3);
    }
    for (const s of spawns) for (const p of playerSpawns) {
      assert.ok(Math.hypot(s.x - p.x, s.y - p.y) > 20);
    }
    for (const group of [world.cheese, world.cheeseRefills]) {
      assert.equal(new Set(group.map(s => world.roomAt(s.x, s.y))).size, rooms.length);
      assert.ok(group.every(s => s.value >= 3 && open(world, s.x, s.y)));
    }
    for (const room of rooms) {
      assert.ok(room.exits.length >= 2);
      assert.equal(room.exits.length, new Set(room.exits.map(e => e.to)).size);
      for (let offset = -2; offset <= 2; offset++) for (let i = -2; i <= 2; i++) {
        assert.ok(open(world, room.cx + offset, room.cy + i), 'free 5 × 5 construction pad');
      }
    }
  }
});

test('finds belong to the match, give a single reward and expire on simulation time', () => {
  const world = generateWorld('manor', 'explore');
  const a = { id:'a', hp:32, maxHp:62, cheese:0 }, b = { id:'b', hp:59, maxHp:62, cheese:0 };
  const c = { id:'c', hp:0, maxHp:62, cheese:0 };
  const team = new Map([a,b,c].map(p => [p.id,p]));
  const structures = new Map([[1,{bonusUntil:70000}],[2,{bonusUntil:0}]]);
  const finds = createFinds(world), events = [];
  const step = time => finds.step(team, structures, time, (type,source,fields) => events.push({type,...fields}));
  const move = (kind, players) => {
    const {x,y} = world.finds.find(item => item.kind === kind);
    for (const player of players) Object.assign(player, {x,y});
  };
  move('crate',[a,b]);
  move('relic',[c]);
  step(100);
  step(150);
  assert.equal(a.cheese + b.cheese, 18);
  assert.equal(events.length, 1);
  move('blueprint',[a]);
  step(200);
  assert.equal(structures.get(1).bonusUntil, 70000);
  assert.equal(structures.get(2).bonusUntil, 45200);
  structures.set(3,{bonusUntil:0});
  step(250);
  assert.equal(structures.get(3).bonusUntil, 45200);
  move('relic',[b]);
  step(300);
  assert.deepEqual([a.hp,b.hp,c.hp],[37,62,0]);
  assert.equal(a.relicUntil, 30300);
  step(350);
  assert.equal(a.hp, 37);
  step(2300);
  assert.equal(a.hp, 42);
  step(30300);
  assert.equal(a.hp, 42);
  structures.set(4,{bonusUntil:0});
  step(45200);
  assert.equal(structures.get(4).bonusUntil, 0);
  assert.equal(events.length, 3);
  assert.ok(events.every(e => e.type === 'discovery'));
  assert.equal(finds.remaining().length, 6);
  assert.equal(createFinds(world).remaining().length, 9);
});

test('every exit connects directly to its own neighbor and survives a different exit being blocked', () => {
  for (const id of ids) {
    const world = generateWorld(id, 'doors');
    for (const room of world.rooms) {
      const origin = { x: room.cx, y: room.cy };
      for (const exit of room.exits) {
        const neighbor = world.rooms[exit.to];
        const reverse = neighbor.exits.find(e => e.to === room.id);
        assert.ok(reverse);
        assert.equal(exit.width, reverse.width);
        assert.ok(findPath(origin, exit, world.size,
          (x, y) => world.roomAt(x,y) === room && open(world, x, y)));
        const passage = findPath(exit, reverse, world.size,
          (x, y) => tileAt(world, x, y) === ':' || (x === reverse.x && y === reverse.y));
        assert.ok(passage?.length >= 6);
      }
      // Delete the whole chamber from the actual tile grid. All neighboring
      // chambers must still be connected without crossing it.
      const start = world.rooms[room.exits[0].to];
      const reachable = (x, y) => world.roomAt(x, y) !== room && open(world, x, y);
      for (const exit of room.exits.slice(1)) {
        const end = world.rooms[exit.to];
        assert.ok(findPath({x:start.cx,y:start.cy}, {x:end.cx,y:end.cy}, world.size, reachable));
      }
    }
  }
});

test('clients independently recover identical architecture and supplies after cache eviction', () => {
  const a = generateWorld('grand-mill', 'A');
  for (const id of ids) generateWorld(id, 'other');
  const b = generateWorld('grand-mill', 'A');
  assert.notEqual(a,b);
  assert.equal(JSON.stringify(a), JSON.stringify(b));
  assert.notDeepEqual(a.tiles, generateWorld('grand-mill', 'B').tiles);
  assert.throws(() => generateWorld('__proto__', 'A'), RangeError);
});

test('distinct terrain survives generation and validation rejects a sealed door or isolated cell', () => {
  const expected = { 'grand-mill':'flour', pantry:'wood', manor:'carpet', underground:'water', winter:'snow' };
  for (const [id, surface] of Object.entries(expected)) {
    const world = generateWorld(id, 'floor');
    assert.ok(world.rooms.some(room => world.surface(room.cx,room.cy) === surface));
    assert.equal(world.roomAt(-1, 2), null);
    assert.equal(world.surface(-1, 2), '');
    for (const {x,y,tile} of [{...world.rooms[0].exits[0], tile:'#'}, {x:1,y:1,tile:'.'}]) {
      const tiles = world.tiles.slice();
      tiles[y] = tiles[y].slice(0,x) + tile + tiles[y].slice(x+1);
      assert.equal(validWorld({ ...world, tiles }), false);
    }
  }
});
