// node --test game/gridbound-network.test.cjs
// Deterministic controller simulation. No credentials, production data or network.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const vm = require('node:vm');
const game = (name) => readFileSync(join(__dirname, name), 'utf8');
const core = game('Gridbound_RPG_MMO_core.html');
const network = game('gridbound-network.js');
const lines = core.split(/\r?\n/);
const functionSource = (name) => {
  const start = lines.findIndex((line) => line.startsWith('function ' + name + '('));
  assert.notEqual(start, -1, name);
  let end = start;
  while (!lines[end].trim().endsWith('}')) end++;
  if (lines[start].endsWith('{')) end = lines.findIndex((line, i) => i > start && line === '}');
  return lines.slice(start, end + 1).join('\n');
};

function createRoom() {
  const stubs = [
    'teardownRoom',
    'resolveActiveRoomNamespace',
    'ensureRoomState',
    'armPresenceDisconnect',
    'drainCommandQueue',
    'refreshControllerLease',
    'controllerTick',
    'processCommand',
    'syncArenaLeaderboardEntry',
    'refreshArenaHubState',
    'renderDoorChoices',
    'sharedDungeonRunToken',
    'arenaSpawnFor',
    'arenaHubControllerTick',
    'arenaQueueHeartbeat',
    'renderArenaLobby',
    'now',
  ];
  const room = vm.createContext({
    ...Object.fromEntries(stubs.map((name) => [name, () => true])),
    clearTimeout,
    clearInterval,
    setTimeout,
    setInterval,
    console,
    uid: 'host',
    currentRoomId: 'expedition',
    roomSessionId: 'r',
    currentDepth: 1,
    roomConnectionGeneration: 1,
    roomRef: {},
    isController: true,
    controllerLease: 'held',
    lastControllerHeartbeatAt: 0,
    ATTACK_HISTORY_LIMIT: 256,
    ATTACK_EXPIRE_MS: 8500,
    PLAYER_STALE_MS: 35000,
    ARENA_QUEUE_STALE_MS: 18000,
    ARENA_MAX_PLAYERS: 32,
    ARENA_MATCH_CLEANUP_MS: 600000,
    ARENA_ROOM_PREFIX: 'arena-',
    map: {},
    roomState: { enemies: [] },
    processedCommands: new Map(),
    onlinePlayers: [],
    arenaHubState: null,
    tacticalCost: () => 1,
    tileAt: () => 0,
    keyXY: (x, y) => x + ',' + y,
    rebuildEntityIndexes: () => ({ enemyByTile: new Map(), blockedHazardTiles: new Set() }),
    deepClone: structuredClone,
    writes: [],
    reportRuntimeProblem: (where, e) => {
      throw e;
    },
  });
  room.activePresence = (uid) => room.onlinePlayers.find((p) => p.uid === uid);
  room.rtdbUpdate = async (ref, data) => room.writes.push(data);
  const originals = [
    'authPathKey',
    'arenaKey',
    'arenaTeamPreview',
    'generateArena',
    'safeId',
    'sanitizeRealtimeValue',
    'validateRealtimePresence',
    'realtimeReject',
    'boundedMapSet',
  ]
    .map(functionSource)
    .join('\n');
  vm.runInContext("'use strict';\n" + originals + '\n' + network + '\nthis.pending=gridMoveQueue;', room);
  return room;
}

function fighter(i, t = Date.now()) {
  return {
    uid: 'p' + i,
    roomId: 'expedition',
    roomSessionId: 'r',
    depth: 1,
    hp: 100,
    lastSeenMs: t,
    combat: { stride: 4 },
    positionSequence: 1,
    x: (i % 10) + 1,
    y: 1 + 3 * Math.floor(i / 10),
    ready: true,
    elo: 1000 + i,
    joinedAtMs: t + i,
  };
}
function move(player, t = Date.now()) {
  const { uid, x, y, roomId, depth, roomSessionId, positionSequence } = player;
  return {
    uid,
    kind: 'move',
    commandId: 'move-' + uid,
    roomId,
    depth,
    roomSessionId,
    positionSequence,
    fromX: x,
    fromY: y,
    path: [{ x, y: y + 1 }],
    createdAtMs: t,
    createdAtServer: t,
  };
}
for (const size of [8, 16, 32, 50]) {
  test(size + ' simultaneous moves produce one batched decision update', async () => {
    const room = createRoom();
    room.onlinePlayers = Array.from({ length: size }, (_, i) => fighter(i));
    for (const player of room.onlinePlayers) {
      const cmd = move(player);
      room.pending.set(cmd.commandId, cmd);
    }
    await room.gridPublishMoves();
    assert.equal(room.writes.length, 1);
    const patch = room.writes[0];
    assert.equal(Object.keys(patch).length, size * 2);
    for (const p of room.onlinePlayers) {
      assert.equal(patch['commands/move-' + p.uid], null);
      assert.equal(patch['results/move-' + p.uid].success, true);
    }
  });
}

test('same-tile conflicts, walls, diagonal corners, terrain costs and stale sessions', async () => {
  const room = createRoom();
  const t = Date.now(),
    a = fighter(0, t),
    b = fighter(1, t);
  room.onlinePlayers = [a, b];
  const left = move(a, t),
    right = move(b, t + 1);
  right.path = left.path;
  room.pending.set(right.commandId, right);
  room.pending.set(left.commandId, left);
  await room.gridPublishMoves();
  assert.equal(room.writes[0]['results/move-p0'].success, true);
  assert.equal(room.writes[0]['results/move-p1'].success, false);
  const next = createRoom();
  next.onlinePlayers = [a, b];
  next.gridNetworkResult(room.writes[0]['results/move-p0']);
  assert.equal(next.gridNetworkMove(right).success, false, 'reservation survives leadership change');
  assert.equal(next.gridCheckMove(right, b, t + 3000), '', 'unconfirmed reservation expires');
  next.tileAt = (x, y) => Number(x === 2 && y === 2);
  assert.equal(next.gridCheckMove(right, b, t + 3000), 'Path blocked');
  next.tileAt = () => 0;
  next.tacticalCost = () => 3;
  left.path = [
    { x: 1, y: 2 },
    { x: 1, y: 3 },
  ];
  assert.equal(next.gridCheckMove(left, a, t + 3000), 'Beyond movement range');
  assert.ok(next.gridCheckMove({ ...left, roomSessionId: 'old' }, a, t));
  assert.ok(next.gridCheckMove({ ...left, path: [{ x: 15, y: 1 }] }, a, t));
  assert.ok(next.gridCheckMove({ ...left, path: [{ x: 2, y: 1 }] }, a, t));
});

test('presence deltas keep the loadout out of idle heartbeats and clear old routes', () => {
  const room = createRoom();
  const first = {
    ...fighter(4),
    lastSeenAt: { '.sv': 'timestamp' },
    combat: { stride: 4, learnedSkillIds: Array(50).fill('bolt') },
  };
  const heartbeat = { ...first, lastSeenMs: first.lastSeenMs + 10000 };
  const delta = room.gridPresenceDelta(first, heartbeat);
  assert.deepEqual(Object.keys(delta).sort(), ['lastSeenAt', 'lastSeenMs']);
  const walking = { ...heartbeat, x: 8, combat: { ...first.combat, journey: { started: 1, duration: 800 } } };
  assert.equal(room.gridPresenceDelta(heartbeat, walking)['combat/journey'].duration, 800);
  assert.equal(room.gridPresenceDelta(walking, heartbeat)['combat/journey'], null);
  assert.equal(room.gridPresenceDelta(null, first), first);
  const newSession = { ...first, roomSessionId: 'new' };
  assert.equal(room.gridPresenceDelta(first, newSession), newSession);
});

test('idle arena stays quiet, odd and waiting fighters stay queued; all 32 spawns distinct and walkable', () => {
  const room = createRoom(),
    t = Date.now();
  const hub = { kind: 'arenaHub', queue: {} };
  assert.equal(room.gridFormMatch(hub, t, true, 'm1'), undefined);
  for (let i = 0; i < 35; i++) hub.queue['p' + i] = fighter(i, t);
  hub.queue.p1.ready = false;
  hub.queue.p2.lastSeenMs = t - 30000;
  const formed = room.gridFormMatch(hub, t + 200, true, 'm1');
  assert.deepEqual(Object.keys(formed.queue), ['p1', 'p34']);
  const roster = Object.values(formed.matches.m1.participants);
  assert.equal(roster.filter((p) => p.team === 'blue').length, 16);
  assert.equal(roster.filter((p) => p.team === 'red').length, 16);
  room.arenaLocalParticipant = () => null;
  room.arenaAssignment = null;
  const court = room.generateArena('m1');
  const occupied = new Set();
  for (const player of roster) {
    const { x, y } = room.arenaSpawnFor(player.team, player.spawnIndex);
    assert.equal(court.tiles[y][x], 0);
    occupied.add(x + ',' + y);
  }
  assert.equal(occupied.size, 32);
});

test('attack batches preserve order and stop at shared targets and nonattacks', () => {
  const room = createRoom();
  const attacks = Array.from({ length: 16 }, (_, index) => ({
    kind: 'attack',
    createdAtMs: index,
    uid: 'u' + index,
    targetId: 'arena-p' + index,
  }));
  assert.equal(room.gridAttackBatch(attacks).length, 6);
  attacks[4].targetId = 'arena-u2';
  assert.equal(room.gridAttackBatch(attacks).length, 4);
  attacks[2].kind = 'arenaHeal';
  assert.equal(room.gridAttackBatch(attacks).length, 2);
  assert.equal(room.gridAttackBatch(attacks.slice(2)).length, 1);
});

test('manual party codes cannot change the floor or introduce slashes', () => {
  const room = createRoom();
  assert.equal(room.gridSetPartyCode('Amber77'), true);
  assert.equal(room.sharedDungeonRunToken(), 'amber77');
  assert.equal(room.gridSetPartyCode('x/../all'), false);
  assert.equal(room.gridSetPartyCode('-legend-'), false);
  assert.equal(room.gridSetPartyCode(''), true);
});

test('the solo path checks immobilization and terrain without issuing a command', async () => {
  const room = createRoom(),
    p = fighter(0);
  Object.assign(room, {
    uid: p.uid,
    localPlayer: p,
    onlinePlayers: [p],
    positionSequence: 1,
    toast: () => {},
  });
  const steps = [
    { x: 1, y: 2 },
    { x: 1, y: 3 },
  ];
  assert.equal(await room.gridReserveMove(steps, 0), false);
  room.tacticalCost = () => 3;
  assert.equal(await room.gridReserveMove(steps, 4), false);
  assert.equal(await room.gridReserveMove(steps, 6), true);
  assert.equal(room.writes.length, 0);
});

test('only apply a remote reservation to the originating session and position', async () => {
  const room = createRoom(),
    local = fighter(0),
    remote = fighter(1);
  Object.assign(room, {
    uid: local.uid,
    localPlayer: local,
    onlinePlayers: [local, remote],
    positionSequence: 1,
    toast: () => {},
    arenaCanAct: () => true,
  });
  const steps = [{ x: 1, y: 2 }];
  let i = 0;
  room.sendRoomCommand = async (kind, payload) => {
    const cmd = { ...move(local), ...payload, kind };
    const response = {
      uid: local.uid,
      x: 1,
      y: 2,
      success: true,
      positionSequence: cmd.positionSequence,
      roomSessionId: cmd.roomSessionId,
      confirmedAtMs: Date.now(),
    };
    if (i++ === 0) response.roomSessionId = 'expired';
    else if (i === 2) response.positionSequence++;
    return response;
  };
  assert.equal(await room.gridReserveMove(steps, 4), false);
  assert.equal(await room.gridReserveMove(steps, 4), false);
  assert.equal(await room.gridReserveMove(steps, 4), true);
});

test('hot joins read meta alone while idle dungeons still use the existing reset path', async () => {
  const room = createRoom(),
    reads = [];
  const ref = {};
  const meta = { roomId: 'expedition', updatedAtMs: Date.now() };
  Object.assign(room, {
    activeRoomRef: () => ref,
    activeRoomNamespace: 'initial',
    RTDB_ROOM_PROTOCOL_ID: 'tactical',
    DUNGEON_EMPTY_RESET_GRACE_MS: 600000,
    roomMetaMatchesProtocol: (m, r) => m?.roomId === r,
    rtdbChild: (parent, name) => name,
    onValue: () => () => {},
    realtimeDb: {},
    rtdbRef: () => ref,
    rtdbGet: async (path) => {
      reads.push(path);
      return { val: () => meta };
    },
  });
  assert.equal(await room.resolveActiveRoomNamespace(), 'tactical');
  assert.equal((await room.ensureRoomState()).meta, meta);
  assert.deepEqual(reads, ['meta']);
  meta.updatedAtMs -= 610000;
  await room.resolveActiveRoomNamespace();
  assert.equal(await room.ensureRoomState(), true);
});

test('idle hub does no transaction, then drafts only when the ready window passes', async () => {
  const room = createRoom(),
    t = Date.now();
  let writes = 0;
  Object.assign(room, {
    currentRoomId: 'haven',
    ARENA_HUB_ROOM_ID: 'haven',
    arenaHubControllerAt: 0,
    eventStateRef: {},
    arenaHubState: { kind: 'arenaHub', queue: {} },
    runRtdbTransaction: async (ref, fn) => {
      writes++;
      room.arenaHubState = fn(room.arenaHubState);
    },
  });
  for (let i = 0; i < 40; i++) await room.arenaHubControllerTick(t - 60000 + i * 1000);
  assert.equal(writes, 0);
  room.arenaHubState.queue = { p1: fighter(1, t), p2: fighter(2, t), p3: fighter(3, t) };
  await room.arenaHubControllerTick(t);
  assert.equal(writes, 0);
  await room.arenaHubControllerTick(t + 8100);
  assert.equal(writes, 1);
  assert.deepEqual(Object.keys(room.arenaHubState.queue), ['p3']);
});

test('joining lower uid leaves a live controller in place and recovers a silent lease', () => {
  const room = createRoom(),
    t = Date.now();
  const incumbent = fighter(1, t),
    first = fighter(0, t);
  room.uid = first.uid;
  room.onlinePlayers = [first, incumbent];
  try {
    room.gridObserveController({ uid: incumbent.uid, heartbeatAtMs: t });
    assert.equal(room.gridNetworkLeader(first), false);
    room.gridObserveController({ uid: incumbent.uid, heartbeatAtMs: t - 9500 });
    assert.equal(room.gridNetworkLeader(first), true);
  } finally {
    room.teardownRoom();
  }
});

// Optional smoke against a disposable, preconfigured local RTDB emulator
// with writes enabled only for the demo activeRooms fixture. Requires firebase
// 10.7.1, GRIDBOUND_EMULATOR_TEST=1 and FIREBASE_DATABASE_EMULATOR_HOST.
if (process.env.GRIDBOUND_EMULATOR_TEST === '1') {
  test(
    'RTDB emulator confirms 50 movement intents, contested space and a 32-seat draft',
    { timeout: 60000 },
    async () => {
      const endpoint = process.env.FIREBASE_DATABASE_EMULATOR_HOST;
      assert.match(endpoint || '', /^127\.0\.0\.1:\d+$/);
      const port = Number(endpoint.split(':')[1]);
      const sdk = require('firebase/database');
      const { initializeApp, deleteApp } = require('firebase/app');
      const projectId = 'demo-gridbound',
        apps = [];
      function dbFor(i) {
        const app = initializeApp(
          { projectId, databaseURL: 'https://demo-gridbound-default-rtdb.firebaseio.com' },
          'client-' + i,
        );
        apps.push(app);
        const db = sdk.getDatabase(app);
        sdk.connectDatabaseEmulator(db, '127.0.0.1', port, {
          mockUserToken: { sub: 'p' + i, gridboundTest: true },
        });
        return db;
      }
      const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
      async function waitFor(fn) {
        for (let i = 0; i < 120; i++) {
          if (fn()) return;
          await sleep(25);
        }
        throw Error('Event not observed');
      }
      async function smoke() {
        const clients = Array.from({ length: 50 }, (_, i) => {
          const r = createRoom(),
            db = dbFor(i),
            roomRef = sdk.ref(db, 'activeRooms/expedition');
          const player = fighter(i);
          Object.assign(r, {
            roomRef,
            uid: player.uid,
            username: player.uid,
            localPlayer: player,
            positionSequence: 1,
            playerRef: sdk.child(roomRef, 'players/' + player.uid),
            controllerRef: sdk.child(roomRef, 'controller'),
            commandRef: (id) => sdk.child(roomRef, 'commands/' + id),
            roomCommandWaiters: new Map(),
            queuedCommands: new Map(),
            isController: i === 0,
            controllerLease: i === 0 ? 'held' : '',
            rtdbSet: sdk.set,
            rtdbUpdate: sdk.update,
            rtdbServerTimestamp: sdk.serverTimestamp,
            runRtdbTransaction: sdk.runTransaction,
            arenaCanAct: () => true,
            toast: (message) => (r.latestToast = message),
            activePresence: (uid) => r.onlinePlayers.find((p) => p.uid === uid),
            toastLines: [],
          });
          const helpers = [
            'waitForCommandResult',
            'receiveRoomCommandResult',
            'sendRoomCommand',
            'realtimeControllerOwns',
          ];
          vm.runInContext(
            helpers.map((name) => lines.find((line) => line.includes('function ' + name + '('))).join('\n'),
            r,
          );
          return r;
        });
        const host = clients[0],
          s = Date.now();
        await sdk.set(host.controllerRef, { uid: host.uid, lease: 'held', heartbeatAtMs: s });
        sdk.onValue(host.controllerRef, () => {});
        await sdk.get(host.controllerRef);
        const lease = await sdk.runTransaction(
          host.controllerRef,
          (old) => (host.realtimeControllerOwns(old) ? { ...old, heartbeatAtMs: Date.now() } : undefined),
          { applyLocally: false },
        );
        assert.ok(lease.committed);
        sdk.onValue(
          sdk.child(host.roomRef, 'players'),
          (snap) => (host.onlinePlayers = Object.values(snap.val() || {})),
        );
        sdk.onChildAdded(sdk.child(host.roomRef, 'commands'), (snap) => {
          host.queuedCommands.set(snap.key, snap.val());
          host.drainCommandQueue().catch((error) => {
            console.error(error);
            process.exit(1);
          });
        });
        for (const r of clients) {
          sdk.onChildAdded(sdk.child(r.roomRef, 'results'), (snap) => {
            r.receiveRoomCommandResult(snap.key, snap.val());
            r.gridNetworkResult(snap.val());
          });
        }
        await Promise.all(
          clients.map(async (r) => {
            await r.gridNetworkWritePresence(r.playerRef, {
              ...r.localPlayer,
              combat: { stride: 4, weaponType: 'sword', learnedSkillIds: ['attack'] },
              lastSeenAt: sdk.serverTimestamp(),
            });
          }),
        );
        await waitFor(() => host.onlinePlayers.length === 50);
        console.log('50 local demo SDK clients joined in', Date.now() - s, 'ms');

        for (const n of [8, 16, 32, 50]) {
          const group = clients.slice(0, n);
          const started = Date.now();
          const accepted = await Promise.all(
            group.map(async (r) => {
              const x = r.localPlayer.x,
                y =
                  r.localPlayer.y === 1 + 3 * Math.floor(+r.uid.slice(1) / 10)
                    ? r.localPlayer.y + 1
                    : r.localPlayer.y - 1;
              const ok = await r.gridReserveMove([{ x, y }], 4);
              if (!ok) {
                console.error('rejected', r.uid, r.latestToast);
                return false;
              }
              r.localPlayer.positionSequence = ++r.positionSequence;
              r.localPlayer.y = y;
              await r.gridNetworkWritePresence(r.playerRef, {
                ...r.localPlayer,
                combat: { stride: 4, weaponType: 'sword', learnedSkillIds: ['attack'] },
                lastSeenMs: Date.now(),
                lastSeenAt: sdk.serverTimestamp(),
              });
              return true;
            }),
          );
          assert.equal(accepted.filter(Boolean).length, n);
          await waitFor(() =>
            group.every(
              (r) => host.onlinePlayers.find((p) => p.uid === r.uid)?.positionSequence === r.positionSequence,
            ),
          );
          console.log('accepted + presence', n, 'in', Date.now() - started, 'ms');

          await sleep(2800);
        }
        const [a, b] = clients;
        assert.equal(a.localPlayer.y, b.localPlayer.y);
        const contested = { x: 1, y: a.localPlayer.y + 1 };
        const decisions = await Promise.all([
          a.gridReserveMove([contested], 4),
          b.gridReserveMove([contested], 4),
        ]);
        assert.equal(decisions.filter(Boolean).length, 1);
        console.log('Conflict grants', decisions);
        const hubRef = sdk.ref(dbFor('arena'), 'activeRooms/haven/eventState');
        const t = Date.now(),
          hub = {
            kind: 'arenaHub',
            queue: Object.fromEntries(Array.from({ length: 32 }, (_, i) => ['p' + i, fighter(i, t)])),
          };
        await sdk.set(hubRef, hub);
        sdk.onValue(hubRef, () => {});
        await sdk.get(hubRef);
        const draft = await sdk.runTransaction(
          hubRef,
          (current) => host.gridFormMatch(current, t + 100, true, 'match1'),
          { applyLocally: false },
        );
        assert.equal(Object.keys(draft.snapshot.val().matches.match1.participants).length, 32);
        console.log('Drafted 32 fighters using RTDB transaction');
      }
      try {
        await smoke();
      } finally {
        await Promise.all(apps.map((app) => deleteApp(app)));
      }
    },
  );
}
