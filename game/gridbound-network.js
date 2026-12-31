// Tactical rooms. Use the existing activeRooms branches and owner-written
// presence. Movement decisions share the controller's ordered command stream.
let gridClockOffset = 0,
  gridClockListener = null,
  gridLease = null;
let gridPresenceBaseline = null,
  gridElectionTimer = 0,
  gridKnownMeta = null;
let gridMovePending = null,
  gridMoveBatchTimer = 0,
  gridMovePublishing = false;
let gridArenaTickAt = 0;
const gridDestinations = new Map(),
  gridMoveQueue = new Map();
const gridMoveCooldowns = new Map();
const gridOriginalTeardown = teardownRoom;
const gridOriginalNamespace = resolveActiveRoomNamespace;
const gridOriginalEnsure = ensureRoomState;
const gridOriginalDisconnect = armPresenceDisconnect;
const gridOriginalDrain = drainCommandQueue;
const gridOriginalLease = refreshControllerLease;
const gridOriginalTick = controllerTick;
const gridOriginalProcess = processCommand;
const gridOriginalLeaderboard = syncArenaLeaderboardEntry;
const gridOriginalArenaRefresh = refreshArenaHubState;
const gridOriginalRenderDoors = renderDoorChoices;
const gridOriginalPartyToken = sharedDungeonRunToken;

now = function () {
  return Date.now() + gridClockOffset;
};

teardownRoom = function (...args) {
  clearInterval(gridElectionTimer);
  clearTimeout(gridMoveBatchTimer);
  gridMoveBatchTimer = 0;
  gridMovePending = gridLease = gridKnownMeta = gridPresenceBaseline = null;
  gridMovePublishing = false;
  gridDestinations.clear();
  gridMoveCooldowns.clear();
  gridMoveQueue.clear();
  arenaHubState = null;
  gridArenaPending = false;
  gridDraftSince = 0;
  return gridOriginalTeardown(...args);
};

// A hot room has its own child listeners. Do not fetch every player, command,
// event, reward and monster twice just to discover the namespace during entry.
resolveActiveRoomNamespace = async function (roomId = currentRoomId) {
  if (!gridClockListener) {
    gridClockListener = onValue(rtdbRef(realtimeDb, '.info/serverTimeOffset'), (snap) => {
      const offset = Number(snap.val());
      if (Number.isFinite(offset)) gridClockOffset = Math.round(offset);
    });
  }
  gridKnownMeta = null;
  const ref = activeRoomRef(roomId, RTDB_ROOM_PROTOCOL_ID);
  const meta = (await rtdbGet(rtdbChild(ref, 'meta'))).val();
  // Preserve the repair path for malformed/legacy rooms, including nodes with
  // data but no meta. The core's transactional initializer protects new rooms.
  if (!roomMetaMatchesProtocol(meta, roomId)) return gridOriginalNamespace(roomId);
  gridKnownMeta = meta;
  return (activeRoomNamespace = RTDB_ROOM_PROTOCOL_ID);
};

ensureRoomState = async function () {
  const meta = gridKnownMeta;
  gridKnownMeta = null;
  if (
    meta &&
    roomMetaMatchesProtocol(meta, currentRoomId) &&
    (map.isArena || map.isTown || now() - meta.updatedAtMs < DUNGEON_EMPTY_RESET_GRACE_MS)
  ) {
    return { meta };
  }
  return gridOriginalEnsure();
};

// The combat/loadout record is much larger than an action. Diff its children
// separately so a new route or cooldown never retransmits an unchanged build.
function gridPresenceDelta(before, after) {
  if (!before || before.roomSessionId !== after.roomSessionId) return after;
  const patch = { lastSeenAt: after.lastSeenAt, lastSeenMs: after.lastSeenMs };
  const diff = (a, b, prefix = '') => {
    for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
      if (!prefix && (key === 'lastSeenAt' || key === 'lastSeenMs')) continue;
      if (!prefix && key === 'combat' && a[key] && b[key]) diff(a[key], b[key], 'combat/');
      else if (JSON.stringify(a[key]) !== JSON.stringify(b[key])) patch[prefix + key] = b[key] ?? null;
    }
  };
  diff(before, after);
  return patch;
}

async function gridNetworkWritePresence(ref, data) {
  const previous = gridPresenceBaseline;
  const generation = roomConnectionGeneration;
  try {
    await rtdbUpdate(ref, gridPresenceDelta(previous, data));
    if (generation === roomConnectionGeneration && previous === gridPresenceBaseline)
      gridPresenceBaseline = data;
  } catch (error) {
    if (generation === roomConnectionGeneration) gridPresenceBaseline = null;
    throw error; // retain the core's rule-safe minimal presence fallback
  }
}

armPresenceDisconnect = function () {
  gridPresenceBaseline = null;
  return gridOriginalDisconnect();
};

// Keep a healthy incumbent when a lower UID enters. A separate local timer
// detects silence even when no roster changes arrive. Only the elected client
// claims a lease. Room listeners remain the source of controller identity.
function gridNetworkLeader(candidate) {
  if (gridLease && now() - Number(gridLease.heartbeatAtMs) < 9000) return gridLease.uid === uid;
  // The previous lease expired sooner than player presence. Exclude a silent
  // incumbent so its cached, lower uid cannot block the next controller.
  if (gridLease?.uid && candidate?.uid === gridLease.uid && gridLease.uid !== uid) {
    candidate = onlinePlayers
      .filter((p) => p.uid !== gridLease.uid && now() - p.lastSeenMs < PLAYER_STALE_MS)
      .sort((a, b) => String(a.uid).localeCompare(String(b.uid)))[0];
  }
  return candidate?.uid === uid;
}
function gridObserveController(value) {
  gridLease = value;
  clearInterval(gridElectionTimer);
  gridElectionTimer = setInterval(() => {
    if (!playersUnsub || isController || !onlinePlayerByUid.has(uid)) return;
    if (gridLease && gridLease.uid !== uid && now() - Number(gridLease.heartbeatAtMs) < 9000) return;
    const cutoff = now() - PLAYER_STALE_MS;
    const candidates = onlinePlayers
      .filter((p) => p.lastSeenMs > cutoff && playerMatchesCurrentRoom(p))
      .sort((a, b) => String(a.uid).localeCompare(String(b.uid)));
    if (!gridNetworkLeader(candidates[0])) return;
    isController = true;
    manageController().catch((error) => reportRuntimeProblem('Controller recovery', error));
  }, 1500);
}
refreshControllerLease = async function (t = now()) {
  if (isController && controllerLease && t - lastControllerHeartbeatAt < 2600) return true;
  return gridOriginalLease(t);
};
controllerTick = async function () {
  if (!controllerLease || !isController) return;
  if (map?.isArena && !drainingCommands && !controllerTickRunning) gridArenaTickAt = now();
  return gridOriginalTick();
};

function gridNetworkResult(result) {
  if (
    result?.kind !== 'move' ||
    !result.success ||
    result.roomId !== currentRoomId ||
    !Number.isInteger(result.x) ||
    !Number.isInteger(result.y) ||
    !Number.isFinite(result.confirmedAtMs)
  )
    return;
  const t = now(),
    until = result.confirmedAtMs + 2500;
  if (until <= t || until > t + 4500) return;
  for (const [key, entry] of gridDestinations) if (entry.until <= t) gridDestinations.delete(key);
  for (const [player, cooldown] of gridMoveCooldowns)
    if (cooldown.until <= t) gridMoveCooldowns.delete(player);
  if (
    result.roomSessionId &&
    result.confirmedAtMs > (gridMoveCooldowns.get(result.uid)?.confirmedAtMs || 0)
  ) {
    gridMoveCooldowns.set(result.uid, {
      until: result.confirmedAtMs + 1200,
      confirmedAtMs: result.confirmedAtMs,
      session: result.roomSessionId,
      sequence: result.positionSequence,
    });
  }
  const key = keyXY(result.x, result.y);
  if (!gridDestinations.has(key) || gridDestinations.get(key).until < until) {
    gridDestinations.set(key, { uid: result.uid, until });
  }
}

function gridCheckMove(cmd, player, t) {
  const invalid = validateRealtimePresence(cmd, player, t);
  if (invalid) return invalid[1];
  if (
    map.isTown ||
    t - cmd.createdAtMs > 4100 ||
    player.positionSequence !== cmd.positionSequence ||
    player.x !== cmd.fromX ||
    player.y !== cmd.fromY ||
    currentRoomId !== cmd.roomId ||
    !Array.isArray(cmd.path) ||
    !cmd.path.length ||
    cmd.path.length > 8
  )
    return 'Position changed';
  const cooldown = gridMoveCooldowns.get(player.uid);
  if (cooldown?.session === player.roomSessionId && cooldown.until > t) return 'Movement recovering';
  if (map.isArena) {
    const avatar = roomState.enemies.find((e) => e.arenaPlayerUid === player.uid);
    if (!avatar || avatar.hp <= 0 || avatar.staggerUntil > t || roomState.eventState?.status !== 'active')
      return 'Wait for the next turn';
  }
  let x = player.x,
    y = player.y,
    remaining = Math.min(8, Number(player.combat?.stride ?? 4));
  if (!(remaining > 0)) return 'Immobilized';
  const { blockedHazardTiles, enemyByTile } = rebuildEntityIndexes();
  const open = (px, py) => {
    if (tileAt(px, py) !== 0 || blockedHazardTiles.has(keyXY(px, py))) return false;
    const enemy = enemyByTile.get(keyXY(px, py));
    return !enemy || (enemy.arenaAvatar && !arenaEnemyTargetAllowed(enemy, player.uid));
  };
  for (const point of cmd.path) {
    const nx = point?.x,
      ny = point?.y;
    if (
      !Number.isInteger(nx) ||
      !Number.isInteger(ny) ||
      Math.max(Math.abs(nx - x), Math.abs(ny - y)) !== 1 ||
      !open(nx, ny) ||
      (nx !== x && ny !== y && (!open(nx, y) || !open(x, ny)))
    )
      return 'Path blocked';
    remaining -= Math.max(1, tacticalCost(nx, ny));
    if (!Number.isFinite(remaining) || remaining < 0) return 'Beyond movement range';
    x = nx;
    y = ny;
  }
  const reserved = gridDestinations.get(keyXY(x, y));
  if (
    (reserved?.until > t && reserved.uid !== player.uid) ||
    onlinePlayers.some(
      (p) => p.uid !== player.uid && p.hp > 0 && p.x === x && p.y === y && t - p.lastSeenMs < PLAYER_STALE_MS,
    ) ||
    roomState.enemies.some((e) => e.hp > 0 && e.x === x && e.y === y && e.arenaPlayerUid !== player.uid)
  ) {
    return 'Space claimed by another fighter';
  }
  return '';
}

function gridNetworkMove(cmd) {
  const t = now(),
    reason = gridCheckMove(cmd, activePresence(cmd.uid), t);
  if (reason) return realtimeReject(cmd, 'blocked', reason);
  const { x, y } = cmd.path[cmd.path.length - 1];
  const result = {
    kind: 'move',
    commandId: cmd.commandId,
    attackId: cmd.commandId,
    uid: cmd.uid,
    x,
    y,
    roomId: currentRoomId,
    roomSessionId: cmd.roomSessionId,
    positionSequence: cmd.positionSequence,
    state: 'confirmed',
    success: true,
    sideEffectsComplete: true,
    createdAtMs: cmd.createdAtMs,
    confirmedAtMs: t,
    expiresAtMs: t + 12000,
  };
  gridNetworkResult(result);
  return result;
}

// One outstanding intent per player. The accepted presence (including its
// route) remains owner-written. A stale grant cannot move a respawned player.
async function gridReserveMove(path, budget) {
  if (gridMovePending || !localPlayer || !path?.length) return false;
  const session = roomSessionId,
    sequence = positionSequence;
  const payload = {
    fromX: localPlayer.x,
    fromY: localPlayer.y,
    positionSequence: sequence,
    path: path.map(({ x, y }) => ({ x, y })),
  };
  gridMovePending = payload;
  let timeout;
  try {
    if (!map.isArena && isController && controllerLease && !onlinePlayers.some((p) => p.uid !== uid)) {
      const t = now(),
        reason = gridCheckMove(
          {
            ...payload,
            uid,
            roomId: currentRoomId,
            depth: currentDepth,
            roomSessionId: session,
            createdAtMs: t,
          },
          { ...activePresence(uid), combat: { stride: budget } },
          t,
        );
      if (reason) toast(reason, 1400);
      return !reason;
    }
    // RTDB queues writes offline. Release the input lock even if set() is
    // still pending. The controller also rejects late delivery of the intent.
    const result = await Promise.race([
      sendRoomCommand('move', payload, 4500),
      new Promise((resolve) => {
        timeout = setTimeout(() => resolve(null), 4600);
      }),
    ]);
    if (session !== roomSessionId || sequence !== positionSequence || localPlayer.hp <= 0) return false;
    const end = payload.path[payload.path.length - 1];
    if (
      result?.success &&
      result.uid === uid &&
      result.roomSessionId === session &&
      result.positionSequence === sequence &&
      result.x === end.x &&
      result.y === end.y &&
      now() < result.confirmedAtMs + 2000 &&
      arenaCanAct()
    )
      return true;
    toast(result?.displayMessage || 'Move timed out. Select the tile again.', 1700);
    return false;
  } finally {
    clearTimeout(timeout);
    if (gridMovePending === payload) gridMovePending = null;
  }
}

// Reserve simultaneous moves as one ordered batch. Avoid the attack pipeline's
// per-target reads/transactions, but keep its waiter, expiry and result paths.
function gridEnqueueMove(id, cmd) {
  if (processedCommands.has(id) || id !== cmd.commandId || safeId(id) !== id) return;
  gridMoveQueue.set(id, cmd);
  if (!gridMoveBatchTimer && !gridMovePublishing) gridMoveBatchTimer = setTimeout(gridPublishMoves, 25);
}
async function gridPublishMoves() {
  gridMoveBatchTimer = 0;
  if (gridMovePublishing || !isController || !controllerLease || !gridMoveQueue.size) return;
  const generation = roomConnectionGeneration,
    lease = controllerLease;
  gridMovePublishing = true;
  try {
    if (
      !(await refreshControllerLease()) ||
      lease !== controllerLease ||
      generation !== roomConnectionGeneration
    )
      return;
    const received = (cmd) =>
      Number.isFinite(cmd.createdAtServer) ? cmd.createdAtServer : Number(cmd.createdAtMs);
    const commands = Array.from(gridMoveQueue.values()).sort(
      (a, b) => received(a) - received(b) || a.commandId.localeCompare(b.commandId),
    );
    gridMoveQueue.clear();
    const patch = {};
    for (const cmd of commands) {
      if (processedCommands.has(cmd.commandId)) continue;
      let result;
      try {
        result = gridNetworkMove(cmd);
      } catch {
        result = realtimeReject(cmd, 'invalid-command', 'Invalid movement');
      }
      patch['commands/' + cmd.commandId] = null;
      patch['results/' + cmd.commandId] = sanitizeRealtimeValue(result);
      boundedMapSet(processedCommands, cmd.commandId, now());
    }
    if (Object.keys(patch).length) {
      try {
        await rtdbUpdate(roomRef, patch);
      } catch (error) {
        // Leave unacknowledged commands recoverable by the usual stale-command
        // scan. Do not retry permanent denials in a tight loop.
        if (generation === roomConnectionGeneration) {
          for (const cmd of commands) processedCommands.delete(cmd.commandId);
        }
        throw error;
      }
    }
  } catch (error) {
    reportRuntimeProblem('Movement synchronization', error);
  } finally {
    if (generation === roomConnectionGeneration) {
      gridMovePublishing = false;
      if (isController && controllerLease && gridMoveQueue.size)
        gridMoveBatchTimer = setTimeout(gridPublishMoves, 25);
    }
  }
}
processCommand = async function (id, cmd) {
  if (cmd.kind === 'move') return gridEnqueueMove(id, cmd);
  return gridOriginalProcess(id, cmd);
};
drainCommandQueue = async function () {
  if (!isController || !controllerLease) return;
  for (const [id, cmd] of queuedCommands) {
    if (cmd.kind !== 'move') continue;
    queuedCommands.delete(id);
    gridEnqueueMove(id, cmd);
  }
  if (!queuedCommands.size) return;
  if (!map?.isArena) return gridOriginalDrain();
  if (drainingCommands || controllerTickRunning) return;
  // A busy court can have many unrelated duels. Only run disjoint attacks in
  // parallel. Preserve the serial order for shared targets, heals and control.
  const generation = roomConnectionGeneration;
  drainingCommands = true;
  try {
    const chunk = gridAttackBatch([...queuedCommands.values()]);
    for (const cmd of chunk) queuedCommands.delete(cmd.attackId);
    await Promise.all(chunk.map((cmd) => processCommand(cmd.attackId, cmd)));
  } finally {
    drainingCommands = false;
    if (generation === roomConnectionGeneration && queuedCommands.size && isController) {
      if (now() - gridArenaTickAt >= ARENA_CONTROLLER_TICK_MS) await controllerTick();
      else
        setTimeout(
          () => drainCommandQueue().catch((error) => reportRuntimeProblem('Arena commands', error)),
          0,
        );
    }
  }
};

function gridAttackBatch(commands) {
  const occupied = new Set(),
    batch = [];
  for (const cmd of commands.sort(
    (a, b) => a.createdAtMs - b.createdAtMs || String(a.attackId).localeCompare(String(b.attackId)),
  )) {
    if (cmd.kind !== 'attack') {
      if (!batch.length) batch.push(cmd);
      break;
    }
    const targets = Array.isArray(cmd.targets) ? cmd.targets : [cmd.targetId];
    const ids = ['arena-' + arenaKey(cmd.uid), ...targets];
    if (ids.some((id) => occupied.has(id))) break;
    for (const id of ids) occupied.add(id);
    batch.push(cmd);
    if (batch.length === 6) break;
  }
  return batch;
}

// Keep spawn points symmetric, two ranks of eight on each side of the court.
arenaSpawnFor = function (team = 'blue', index = 0) {
  const i = Math.abs(Math.trunc(index) || 0) % 16;
  const x = i < 8 ? 4 : 2,
    y = [11, 13, 9, 15, 7, 17, 5, 19][i % 8];
  return team === 'red' ? { x: 24 - x, y: 24 - y } : { x, y };
};

let gridArenaPending = false,
  gridDraftSince = 0;
const GRID_READY_WINDOW = 8000;
function gridSortedFighters(queue, t) {
  return Object.values(queue || {})
    .filter((entry) => entry?.uid && Number(entry.lastSeenMs) > t - ARENA_QUEUE_STALE_MS)
    .sort((a, b) => a.joinedAtMs - b.joinedAtMs || String(a.uid).localeCompare(String(b.uid)));
}
function gridDraft(queue, t) {
  const ready = gridSortedFighters(queue, t).filter((entry) => entry.ready);
  return ready.slice(0, Math.min(ARENA_MAX_PLAYERS, ready.length - (ready.length % 2)));
}
function gridCanCleanMatch(match, t) {
  if (!match?.completedAtMs) return Object.values(match?.claims || {}).some((c) => c?.uid && c.winnerTeam);
  return t - match.completedAtMs > ARENA_MATCH_CLEANUP_MS;
}

function gridFormMatch(current, t, allowDraft, matchId) {
  if (current?.kind !== 'arenaHub') return;
  const next = deepClone(current);
  next.queue = next.queue || {};
  next.matches = next.matches || {};
  let changed = false;
  for (const [key, entry] of Object.entries(next.queue)) {
    if (!entry?.uid || !(Number(entry.lastSeenMs) > t - ARENA_QUEUE_STALE_MS)) {
      delete next.queue[key];
      changed = true;
    }
  }
  for (const [key, match] of Object.entries(next.matches)) {
    if (!gridCanCleanMatch(match, t)) continue;
    if (match.completedAtMs) delete next.matches[key];
    else {
      const first = Object.values(match.claims)
        .filter((c) => c?.uid && c.winnerTeam)
        .sort((a, b) => a.claimedAtMs - b.claimedAtMs)[0];
      Object.assign(match, {
        status: 'complete',
        winnerTeam: first.winnerTeam,
        completedAtMs: Number(first.claimedAtMs) || t,
        updatedAtMs: t,
      });
    }
    changed = true;
  }
  if (Object.keys(next.leaderboard || {}).length > 100) {
    next.leaderboard = Object.fromEntries(
      Object.entries(next.leaderboard)
        .filter(([, e]) => e?.uid)
        .sort((a, b) => b[1].elo - a[1].elo || b[1].wins - a[1].wins)
        .slice(0, 100),
    );
    changed = true;
  }
  const candidates = gridDraft(next.queue, t);
  if (allowDraft && candidates.length >= 2) {
    const teams = arenaTeamPreview(candidates),
      participants = {};
    for (const [team, list] of Object.entries(teams))
      list.forEach((entry, spawnIndex) => {
        participants[arenaKey(entry.uid)] = { ...entry, team, spawnIndex };
        delete next.queue[arenaKey(entry.uid)];
      });
    next.matches[matchId] = {
      kind: 'arenaMatchSeed',
      matchId,
      roomId: ARENA_ROOM_PREFIX + matchId,
      status: 'starting',
      participants,
      createdAtMs: t,
    };
    changed = true;
  }
  if (!changed) return;
  next.updatedAtMs = t;
  return sanitizeRealtimeValue(next);
}

// Reuse the subscribed arena state. Previously every tick rewrote the hub,
// causing every open roster to fetch it again even when nobody was queued.
arenaHubControllerTick = async function (t = now()) {
  const hub = arenaHubState;
  if (
    currentRoomId !== ARENA_HUB_ROOM_ID ||
    !isController ||
    !controllerLease ||
    gridArenaPending ||
    hub?.kind !== 'arenaHub' ||
    t - arenaHubControllerAt < 600
  )
    return;
  arenaHubControllerAt = t;
  const draft = gridDraft(hub.queue, t);
  gridDraftSince = draft.length >= 2 ? gridDraftSince || t : 0;
  const allowDraft =
    draft.length === ARENA_MAX_PLAYERS || (!!gridDraftSince && t - gridDraftSince >= GRID_READY_WINDOW);
  if (
    !allowDraft &&
    gridSortedFighters(hub.queue, t).length === Object.keys(hub.queue || {}).length &&
    !Object.values(hub.matches || {}).some((match) => gridCanCleanMatch(match, t)) &&
    Object.keys(hub.leaderboard || {}).length <= 100
  )
    return;
  const matchId = 'm-' + t.toString(36) + '-' + Math.floor(Math.random() * 1e6).toString(36);
  const generation = roomConnectionGeneration,
    lease = controllerLease;
  gridArenaPending = true;
  try {
    await runRtdbTransaction(
      eventStateRef,
      (current) => {
        if (generation !== roomConnectionGeneration || controllerLease !== lease || !isController) return;
        return gridFormMatch(current, t, allowDraft, matchId);
      },
      { applyLocally: false },
    );
    gridDraftSince = 0;
  } finally {
    if (generation === roomConnectionGeneration) gridArenaPending = false;
  }
};

arenaQueueHeartbeat = async function (t = now()) {
  if (currentRoomId !== ARENA_HUB_ROOM_ID || t - arenaQueueHeartbeatAt < 6500) return;
  arenaQueueHeartbeatAt = t;
  const key = arenaKey();
  if (arenaHubState?.queue?.[key]?.uid !== uid) return;
  // A match may have started in the meantime. Never recreate a removed entry.
  await runRtdbTransaction(
    rtdbChild(arenaHubEventRef(), 'queue/' + key),
    (current) => (current?.uid === uid ? { ...current, lastSeenMs: t } : undefined),
    { applyLocally: false },
  );
};
refreshArenaHubState = async function () {
  if (currentRoomId === ARENA_HUB_ROOM_ID && arenaHubState?.kind === 'arenaHub') return arenaHubState;
  return gridOriginalArenaRefresh();
};
syncArenaLeaderboardEntry = async function (arena = arenaProfile()) {
  const previous = arenaHubState?.leaderboard?.[arenaKey()];
  if (
    previous?.uid === uid &&
    previous.username === username &&
    ['elo', 'wins', 'losses', 'matches', 'streak', 'bestElo'].every((k) => previous[k] === arena[k])
  )
    return;
  return gridOriginalLeaderboard(arena);
};

renderArenaLobby = async function () {
  currentNpc =
    currentNpc?.role === 'arena_master' ? currentNpc : { role: 'arena_master', name: 'Arena Master Kael' };
  const hub = await refreshArenaHubState();
  if (currentNpc?.role !== 'arena_master') return;
  const t = now(),
    queue = gridSortedFighters(hub.queue, t),
    mine = hub.queue?.[arenaKey()],
    profile = arenaProfile();
  const draft = gridDraft(hub.queue, t),
    teams = arenaTeamPreview(draft);
  document.getElementById('interactionTitle').textContent = 'The Pillared Court';
  document.getElementById('interactionLead').textContent =
    'Ranked elimination · Best of three · 1v1 to 16v16';
  const wrap = document.getElementById('interactionGrid');
  const fighter = (e) =>
    '<article class="arenaFighter ' +
    (e.ready ? 'ready' : '') +
    '"><div class="arenaName"><span>' +
    escapeHtml(e.username) +
    (e.uid === uid ? ' · You' : '') +
    '</span><span class="arenaReady ' +
    (e.ready ? 'on' : '') +
    '">' +
    (e.ready ? 'READY' : 'WAITING') +
    '</span></div><small>' +
    (Number(e.elo) || 1000) +
    ' ELO · ' +
    escapeHtml(String(e.weaponType || 'weapon').toUpperCase()) +
    '</small></article>';
  const team = (side, label) =>
    '<section class="arenaTeam ' +
    side +
    '"><h4>' +
    label +
    '</h4>' +
    teams[side]
      .map((p) => '<div>' + escapeHtml(p.username) + ' · ' + (Number(p.elo) || 1000) + '</div>')
      .join('') +
    '</section>';
  const stat = (label, n) =>
    '<div class="arenaStat"><b>' + escapeHtml(n) + '</b><small>' + label + '</small></div>';
  wrap.innerHTML =
    '<section class="arenaHero"><small>Ready fighters are grouped after eight seconds. Teams are balanced by rating. An odd fighter keeps their place for the next match.</small>' +
    '<div class="arenaStatusRow">' +
    stat('Your rating', profile.elo) +
    stat('Rank', arenaRankName(profile.elo)) +
    stat('Ready', queue.filter((p) => p.ready).length) +
    stat('Queued', queue.length + ' / ' + ARENA_MAX_PLAYERS) +
    '</div></section>' +
    '<div class="arenaActions"><button class="primary" data-arena-join ' +
    (mine || queue.length >= ARENA_MAX_PLAYERS ? 'disabled' : '') +
    '>Join queue</button>' +
    '<button data-arena-ready ' +
    (mine ? '' : 'disabled') +
    '>' +
    (mine?.ready ? 'Cancel ready' : 'Ready up') +
    '</button>' +
    '<button class="danger" data-arena-leave ' +
    (mine ? '' : 'disabled') +
    '>Leave queue</button></div>' +
    (draft.length
      ? '<div class="arenaTeams">' + team('blue', 'Proposed blue') + team('red', 'Proposed red') + '</div>'
      : '') +
    '<div class="arenaRoster">' +
    (queue.map(fighter).join('') || '<div class="emptyMarket">Be the first challenger in the court.</div>') +
    '</div>' +
    '<section class="arenaHero"><small>Normalized gear · Pillars block direct fire · Rejoin within 30 seconds after a disconnect.</small></section>';
  for (const [action, fn] of [
    ['join', joinArenaQueue],
    ['ready', toggleArenaReady],
    ['leave', leaveArenaQueue],
  ]) {
    wrap.querySelector('[data-arena-' + action + ']').onclick = () => runUiTask('arena ' + action, fn);
  }
};

// Party codes select the game's existing seeded instance token. They are for
// grouping players, not access control. Level unlock checks remain in the core.
let gridPartyCode = '';
sharedDungeonRunToken = function () {
  return gridPartyCode || gridOriginalPartyToken();
};

function gridSetPartyCode(value) {
  const code = String(value || '')
    .trim()
    .toLowerCase();
  if (code && !/^[a-z0-9]{3,12}$/.test(code)) return false;
  gridPartyCode = code;
  return true;
}

async function gridInspectRun(button, destination, stamp) {
  const roomId = destination.roomId;
  const ref = activeRoomRef(roomId, RTDB_ROOM_PROTOCOL_ID);
  let label = 'Could not check this floor';
  try {
    const [controllerSnap, metaSnap] = await Promise.all(
      ['controller', 'meta'].map((name) => rtdbGet(rtdbChild(ref, name))),
    );
    const controller = controllerSnap.val(),
      meta = metaSnap.val();
    const active = controller && now() - Number(controller.heartbeatAtMs) < 9000;
    label = 'Open a run';
    // Only read an actual roster on an explicit check, and only for live runs.
    if (active && roomMetaMatchesProtocol(meta, roomId)) {
      const snapshot = await rtdbGet(rtdbChild(ref, 'players'));
      const count = Object.values(snapshot.val() || {}).filter(
        (p) => sameActiveRoomScope(p, roomId, destination.depth) && now() - p.lastSeenMs < PLAYER_STALE_MS,
      ).length;
      label = count
        ? 'Join · ' + count + ' online · ' + (meta.bossDefeated ? 'Boss cleared' : 'Boss active')
        : 'Open a run';
    }
  } catch (error) {
    if (combatDebug) console.warn('Expedition check failed', error);
  }
  if (stamp === gridPartyCode && button.isConnected) button.textContent = label;
}

renderDoorChoices = function () {
  gridOriginalRenderDoors();
  const door = pendingDoor;
  if (!isTownDungeonEntrance(door)) return;
  const wrap = document.getElementById('doorChoices');
  const rows = Array.from(wrap.querySelectorAll('.doorChoice'))
    .map((button, i) => {
      if (button.disabled) return null;
      const status = document.createElement('b');
      status.style.cssText = 'font-size:13px;color:#9ae8d2;margin:9px 0 0';
      status.textContent = 'Enter expedition';
      button.appendChild(status);
      const legend = button.classList.contains('legend');
      return { status, selection: { level: legend ? DUNGEON_AREA_LEVELS : i + 1, legend } };
    })
    .filter(Boolean);
  const bar = document.createElement('section');
  bar.style.cssText =
    'grid-column:1/-1;display:flex;align-items:center;flex-wrap:wrap;gap:8px;padding:12px 14px;border-radius:12px;background:#102832;border:1px solid #34555d';
  bar.innerHTML =
    '<strong style="flex:1 1 100%">Expedition party</strong>' +
    '<input aria-label="Party code" placeholder="Public run" maxlength="12" spellcheck="false" autocomplete="off" ' +
    'style="font:inherit;background:#091921;color:#e5faf6;border:1px solid #51717b;border-radius:8px;padding:9px;width:128px">' +
    '<button data-new-code>New code</button><button data-clear-code>Default</button><button class="primary" data-check-runs>Check floors</button>' +
    '<small style="flex:1 1 100%;color:#bdced4">Enter the same code and floor to travel together. Leave blank for the default run. Codes are public.</small>';
  wrap.prepend(bar);
  const input = bar.querySelector('input');
  input.value = gridPartyCode;
  input.placeholder = gridOriginalPartyToken() === 'shared' ? 'Public run' : 'Link run';
  input.addEventListener('keydown', (event) => event.stopPropagation());
  const check = bar.querySelector('[data-check-runs]');
  const update = () => {
    input.value = input.value.replace(/[^a-z0-9]/gi, '').toLowerCase();
    const valid = gridSetPartyCode(input.value);
    input.setAttribute('aria-invalid', String(!valid));
    check.disabled = !valid;
    for (const { status } of rows) {
      status.parentNode.disabled = !valid;
      status.textContent = valid
        ? gridPartyCode
          ? 'Join code · ' + gridPartyCode
          : 'Enter expedition'
        : 'Enter at least three characters';
    }
  };
  input.oninput = update;
  bar.querySelector('[data-new-code]').onclick = () => {
    const n = crypto.getRandomValues(new Uint32Array(1))[0];
    input.value = n.toString(36).padStart(7, '0');
    update();
    input.select();
  };
  bar.querySelector('[data-clear-code]').onclick = () => {
    input.value = '';
    update();
  };
  check.onclick = async () => {
    if (check.disabled) return;
    check.disabled = true;
    const stamp = gridPartyCode;
    await Promise.all(
      rows.map(({ status, selection }) => {
        status.textContent = 'Checking…';
        return gridInspectRun(status, resolveDoorDestination(door, selection), stamp);
      }),
    );
    if (stamp === gridPartyCode && input.value === stamp) check.disabled = false;
  };
  update();
};
