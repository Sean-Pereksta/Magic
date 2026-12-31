// Standalone preview only. The main loader never includes this module.
const practiceSession = new Map(),
  realtimeDb = null;
const rtdbChild = (parent, key) => parent + '/' + key,
  rtdbRef = (_, key) => key;
const rtdbGet = async (ref) => ({ val: () => structuredClone(practiceSession.get(ref)) ?? null });
const rtdbSet = async (ref, value) => practiceSession.set(ref, value);
const rtdbUpdate = async (ref, data) => practiceSession.set(ref, { ...practiceSession.get(ref), ...data });
const rtdbServerTimestamp = () => now();
const runRtdbTransaction = async (ref, fn) => {
  const data = fn(structuredClone(practiceSession.get(ref)) ?? null);
  if (data !== undefined) practiceSession.set(ref, data);
  return { committed: data !== undefined, snapshot: await rtdbGet(ref) };
};
saveProfileNow = async () => {};
queueSave = () => {};
// The guest starts with a full wardrobe. Do not award discovery milestones for it.
scanCodexDiscoveries = () => {};
setPresence = async () => true;
refreshControllerLease = async () => true;
cleanupRoomTransient = async () => {};
handleEnemyDeath = async () => {};
resumePendingSideEffects = async () => {};
publishProjectile = async () => {};
itemGraphicPath = () => '';
graphic = () => null;
openNpc = () => openMastery();
openDoorChoice = () => practiceRoom(false);
activateNearbyDoor = () => practiceRoom(false);
submitAttackCommand = async (cmd, targets, skill, weaponType) => {
  practiceSession.set(activeRoomEntityRef('players', uid), localPresenceView(null, true));
  practiceSession.set(telegraphsCol, rtdbObject(roomState.telegraphs));
  for (const e of roomState.enemies)
    practiceSession.set(activeRoomEntityRef('enemies', e.id), cleanEnemyForRealtime(e));
  const result = await executeAuthoritativeAttack(cmd);
  if (result.success)
    beginConfirmedAttack(
      { attackId: cmd.attackId, originX: cmd.originX, originY: cmd.originY, skill, weaponType },
      result,
    );
  applyAttackResultVisual(result);
  return result;
};
writeRoomState = async () => {
  for (const event of Object.values(pendingRoomEventWrites)) {
    if (event.type === 'damage') {
      const n = Math.max(1, Math.round(event.amount - derivedStats().armor * 0.55));
      localPlayer.hp = Math.max(1, localPlayer.hp - n);
      floater(localPlayer.x, localPlayer.y, '−' + n, '#ff9b90');
      if (localPlayer.hp === 1) {
        localPlayer.hp = derivedStats().maxHp;
        toast('Practice shield restored your health');
      }
    }
  }
  pendingRoomEventWrites = {};
  dirtyRoomState = false;
  lastRoomWrite = now();
};
const toolbar = document.createElement('nav');
toolbar.style.cssText =
  'position:fixed;top:8px;left:50%;transform:translateX(-50%);display:flex;gap:6px;align-items:center;padding:6px;background:#0e1b28ed;color:#fad699;border:1px solid #446078;border-radius:10px;z-index:26;font:600 12px system-ui;white-space:nowrap';
toolbar.innerHTML =
  '<span>Offline</span><button>Village</button><button>Practice</button><button>Reset</button>';
for (const [i, b] of [...toolbar.querySelectorAll('button')].entries()) {
  b.style.cssText =
    'background:#20384d;border:1px solid #446078;border-radius:6px;padding:6px;color:white;cursor:pointer';
  b.onclick = () => practiceRoom(i === 0 || (i === 2 && map.isTown));
}
document.body.append(toolbar);
const narrow = matchMedia('(max-width:1020px)');
function toolbarLayout() {
  if (narrow.matches) targetHud.before(toolbar);
  else document.body.append(toolbar);
  Object.assign(toolbar.style, {
    pointerEvents: 'auto',
    position: narrow.matches ? 'static' : 'fixed',
    transform: narrow.matches ? 'none' : 'translateX(-50%)',
    width: 'max-content',
    marginTop: narrow.matches ? '6px' : '0',
  });
}
toolbarLayout();
narrow.onchange = toolbarLayout;
function practiceRoom(town) {
  clearInterval(controllerTimer);
  practiceSession.clear();
  movementPath = [];
  gridClear();
  selectedEnemyId = '';
  currentRoomId = town ? ARENA_HUB_ROOM_ID : 'dungeon-1-crypt';
  currentDepth = town ? 0 : 1;
  roomSessionId = String(now());
  map = town ? generateTown(currentRoomId, 0) : generateDungeon(currentRoomId, 1);
  if (!town) {
    const room = map.rooms[0],
      x = room.cx,
      y = room.cy;
    map.spawn = { x, y };
    map.doors = [];
    map.npcs = [];
    map.eventNode = null;
    for (let j = y - 5; j <= y + 5; j++)
      for (let i = x - 5; i <= x + 5; i++)
        if (inBounds(i, j) && i && j && i < map.w - 1 && j < map.h - 1) map.tiles[j][i] = 0;
  }
  Object.assign(localPlayer, map.spawn, {
    roomId: currentRoomId,
    depth: currentDepth,
    hp: derivedStats().maxHp,
    mana: derivedStats().maxMana,
    moveReadyAt: 0,
    statusEffects: {},
    skillCooldowns: {},
  });
  roomState = {
    version: 1,
    enemies: [],
    telegraphs: [],
    hazards: [],
    summons: [],
    eventState: null,
    objective: null,
    bossDefeated: false,
  };
  roomRef = activeRoomRef();
  roomMetaRef = activeRoomChild('meta');
  telegraphsCol = activeRoomChild('telegraphs');
  practiceSession.set(roomMetaRef, { roomId: currentRoomId });
  isController = true;
  controllerLease = 'training';
  discovered.clear();
  invalidateStaticRendering();
  markEntityIndexesDirty();
  aliveResetWorld();
  if (!town) {
    const { x, y } = map.spawn;
    for (const [type, dx, dy] of [
      ['skeleton', 2, 0],
      ['skeleton', 4, 0],
      ['spider', -2, 1],
      ['golem', 0, -3],
    ]) {
      addFactionEnemy(type, x + dx, y + dy, 'preview-' + dx, now(), { hpScale: 1.5 });
    }
    controllerTimer = setInterval(controllerTick, CONTROLLER_TICK_MS);
  }
  revealAround(localPlayer.x, localPlayer.y, 10);
  centerCamera(true);
  updateMovement(now());
  renderActionDock();
  updateHUD();
  onlineLine.textContent = 'Practice';
  drawDungeonMap(minimapCanvas);
}
(async () => {
  uid = 'guest';
  username = 'Scout';
  await preloadGraphics();
  resize();
  input();
  const profile = defaultProfile();
  profile.level = 14;
  profile.baseMaxMana = 100;
  for (const [i, baseId] of [
    'shale_breaker',
    'draft_pike',
    ...Object.keys(ARMORS).filter((key) => key !== 'leather_suit'),
    'gale_charm',
  ].entries()) {
    const def = WEAPONS[baseId] || ARMORS[baseId] || CHARMS[baseId];
    profile.inventory.push({ ...profile.inventory[0], id: 'gear' + i, baseId, kind: def.kind });
  }
  localPlayer = normalizeProfile(profile);
  practiceRoom(true);
  loading.style.display = 'none';
  requestAnimationFrame(loop);
  toast('Explore Havenfall or choose Practice for a battle. Changes stay in this tab.', 4200);
})();
