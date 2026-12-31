// Tactical combat. Loaded after the world, room and mastery extensions.
// Only definitions shared with the controller belong in SKILLS. Non-enumerable
// techniques do not enter the legacy skill shop, progression or save migration.
const gridSchools = {
  fire: ['Fire', '#ff945e', 'burn'],
  water: ['Water', '#64c9ff'],
  frost: ['Frost', '#a7eeff', 'slow'],
  shock: ['Lightning', '#f9e990', 'shock'],
  earth: ['Earth', '#e1af72', 'stagger'],
  wind: ['Wind', '#aaf1d4'],
  nature: ['Nature', '#a9df84', 'root'],
  poison: ['Poison', '#c4eb5d', 'poison'],
  life: ['Holy', '#ffe7a0'],
  dark: ['Shadow', '#c3a0ff', 'curse'],
  arcane: ['Arcane', '#efaeff'],
  pierce: ['Piercing', '#aad0ff'],
  slash: ['Slashing', '#ffe4cc'],
  crush: ['Crushing', '#ffc89a'],
};
function gridSkill(id, name, school, gridShape, mana, recovery, damageMult, range, radius, effect) {
  const skill = {
    id,
    name,
    school,
    gridShape,
    mana,
    recovery,
    damageMult,
    range,
    radius,
    effect,
    icon: '◆',
    targetMode: 'spot',
    cooldown: recovery,
    maxTargets: 12,
    requires: [],
    cost: 0,
  };
  Object.defineProperty(SKILLS, id, { value: skill });
}
gridSkill('grid_quick', 'Quick hit', 'weapon', 'point', 0, 2450, 0.58, 0, 0);
gridSkill('grid_heavy', 'Breaker', 'weapon', 'technique', 0, 5600, 1.45, 0, 1, 'stagger');
for (const [id, [name, , effect]] of Object.entries(gridSchools)) {
  if (!['slash', 'pierce', 'crush'].includes(id)) {
    gridSkill('grid_line_' + id, name + ' lance', id, 'line', 6, 3500, 1.08, 6, 0, effect);
    gridSkill('grid_area_' + id, name + ' burst', id, 'diamond', 12, 5000, 1.32, 5, 2, effect);
  }
}
function gridLoadout(element) {
  return ['grid_quick', 'grid_heavy', 'grid_line_' + element, 'grid_area_' + element];
}
const gridState = {
  mode: '',
  point: null,
  queued: null,
  until: 0,
  duration: 0,
  guard: 0,
  journey: null,
  busy: false,
  moveCache: null,
  session: null,
  preview: null,
};
const gridPublic = publicCombatData;
publicCombatData = function () {
  const c = gridPublic();
  c.stride = tacticalStride();
  c.learnedSkillIds.push(...gridLoadout(c.masteryElement));
  if (gridState.guard > now()) c.guardUntil = gridState.guard;
  if (gridState.journey && gridState.journey.started + gridState.journey.duration + 2500 > now())
    c.journey = gridState.journey;
  return c;
};
function tacticalStride() {
  if (!localPlayer) return 4;
  if (statusActive(localPlayer, 'root') || statusActive(localPlayer, 'freeze')) return 0;
  return Math.max(
    1,
    masteryStride() -
      (statusActive(localPlayer, 'slow') ? 2 : 0) -
      (localPlayer.restrictionProgress?.carryingArtifact === currentRoomId ? 1 : 0),
  );
}
function tacticalRecovery(skill, c) {
  const base =
    skill.id === 'attack'
      ? pacedBasicAttackCooldown(c.weaponCooldown, 1)
      : skill.recovery ||
        (skill.school === 'movement' ? 3000 : skill.mana >= 30 ? 6000 : skill.mana >= 15 ? 4800 : 3700);
  return Math.round(
    clamp(
      base * clamp(Number(c.cooldownMult) || 1, 0.65, 1.3) * masteryTactics(skill.school, c).recovery,
      1600,
      8500,
    ),
  );
}
function tacticalRange(skill, c) {
  const range = skill.range || (skill.id === 'piercing_rain' ? 9 : skill.id === 'volley' ? 7 : c.range || 1);
  return range + (skill.damageMult || skill.id === 'attack' ? masteryTactics(skill.school, c).reach : 0);
}
function tacticalRadius(skill, c) {
  return (skill.radius || 1) + masteryTactics(skill.school, c).radius;
}
const gridRangeBase = effectiveSkillRange;
effectiveSkillRange = function (skill) {
  return skill?.damageMult || skill?.id === 'attack'
    ? tacticalRange(skill, {
        range: weaponStats().range,
        weaponType: weaponStats().weaponType,
        mastery: publicCombatData().mastery,
      })
    : gridRangeBase(skill);
};
function gridShape(skill, c) {
  if (skill.gridShape !== 'technique') return skill.gridShape;
  return ['hammer', 'mace'].includes(c.weaponType)
    ? 'ring'
    : ['bow', 'crossbow', 'spear', 'wand'].includes(c.weaponType)
      ? 'line'
      : ['staff', 'tome'].includes(c.weaponType)
        ? 'diamond'
        : 'sweep';
}
function gridSkillName(skill) {
  if (skill.id !== 'grid_heavy') return skill.name;
  return (
    {
      bow: 'Piercing shot',
      crossbow: 'Siege bolt',
      wand: 'Star beam',
      spear: 'Thrust',
      hammer: 'Quake',
      mace: 'Quake',
      axe: 'Cleave',
      dagger: 'Twin cut',
      staff: 'Nova',
      tome: 'Nova',
      scythe: 'Reap',
    }[weaponStats().weaponType] || 'Sweep'
  );
}
// Single geometry check for both the controller transaction and client preview.
function tacticalContains(origin, point, target, skill, c) {
  const shape = gridShape(skill, c),
    r = tacticalRange(skill, c),
    radius = tacticalRadius(skill, c);
  if (
    !point ||
    !Number.isInteger(point.x) ||
    !Number.isInteger(point.y) ||
    tileAt(point.x, point.y) !== 0 ||
    distance(origin, point) > r ||
    !skillHasLineOfSight(origin, point, skill)
  )
    return false;
  const dx = point.x - origin.x,
    dy = point.y - origin.y,
    x = target.x - origin.x,
    y = target.y - origin.y;
  if (shape === 'diamond')
    return Math.abs(x - dx) + Math.abs(y - dy) <= radius && skillHasLineOfSight(point, target, skill);
  if ((!x && !y) || !skillHasLineOfSight(origin, target, skill)) return false;
  if (shape === 'point') return x === dx && y === dy;
  if (shape === 'ring') return distance(origin, target) <= radius;
  if ((!dx && !dy) || distance(origin, target) > r) return false;
  const ax = Math.sign(dx),
    ay = Math.sign(dy);
  if (shape === 'sweep') return ax * x + ay * y > 0 && Math.abs(ay * x - ax * y) <= radius;
  // Project a ray down one of eight grid axes, never through wall corners.
  return (!dx || !dy || Math.abs(dx) === Math.abs(dy)) && ax * y === ay * x && ax * x + ay * y > 0;
}
function gridElement(skill, c) {
  if (skill.school !== 'weapon') return skill.school;
  const imbue =
    { flame: 'fire', frost: 'frost', storm: 'shock', shadow: 'dark', radiant: 'life', earth: 'earth' }[
      c.primaryAttunement
    ] || { burn: 'fire', slow: 'frost', shock: 'shock', poison: 'poison', curse: 'dark' }[c.weaponEffect];
  if (imbue && skill.id !== 'grid_quick') return imbue;
  if (['bow', 'spear', 'crossbow', 'dagger'].includes(c.weaponType)) return 'pierce';
  if (['hammer', 'mace', 'gauntlets', 'shield'].includes(c.weaponType)) return 'crush';
  if (['staff', 'wand', 'tome'].includes(c.weaponType)) return 'arcane';
  return 'slash';
}
const gridAffinities = {
  crypt: [
    ['crush', 'life'],
    ['pierce', 'poison'],
  ],
  goblin: [['slash', 'poison'], ['earth']],
  cult: [
    ['life', 'wind'],
    ['dark', 'fire'],
  ],
  crystal: [
    ['earth', 'crush'],
    ['arcane', 'frost'],
  ],
  brood: [
    ['fire', 'slash'],
    ['poison', 'nature'],
  ],
  infernal: [
    ['water', 'frost'],
    ['fire', 'earth'],
  ],
  fey: [
    ['fire', 'slash'],
    ['nature', 'water'],
  ],
  ember: [['water', 'frost'], ['fire']],
  plague: [
    ['fire', 'life'],
    ['poison', 'dark'],
  ],
  arcane: [['dark', 'pierce'], ['arcane']],
  stormbreak: [
    ['earth', 'frost'],
    ['wind', 'shock'],
  ],
  void: [['life', 'arcane'], ['dark']],
  eclipse: [['life', 'shock'], ['dark']],
  tide: [['shock', 'frost'], ['water']],
  ice: [['fire', 'crush'], ['frost']],
  wild: [['pierce', 'wind'], ['slash']],
};
function gridAffinity(e) {
  if (e.arenaAvatar) return [[], []];
  if (/spider|brood/.test(e.type)) return gridAffinities.brood;
  if (/construct|golem|crystal/.test(e.type)) return gridAffinities.crystal;
  if (/skeleton|bone|wraith|lich/.test(e.type)) return gridAffinities.crypt;
  if (/frost|ice|glacial/.test(e.type)) return gridAffinities.ice;
  if (/slime|tidal|siren|drowned/.test(e.type)) return gridAffinities.tide;
  return gridAffinities[factionOf(e)] || gridAffinities.wild;
}
const gridWards = {
  storm_suit: 'shock',
  stormguard_suit: 'shock',
  sunfire_suit: 'fire',
  phoenix_suit: 'fire',
  frost_suit: 'frost',
  moon_suit: 'frost',
  venom_suit: 'poison',
  grove_suit: 'nature',
  plate_suit: 'slash',
  chain_suit: 'pierce',
  void_suit: 'dark',
  ironroot_suit: 'crush',
  windwalker_robe: 'wind',
  mystic_suit: 'arcane',
  sand_suit: 'earth',
};
function gridIncoming(q, source) {
  const effect = {
    burn: 'fire',
    poison: 'poison',
    shock: 'shock',
    slow: 'frost',
    freeze: 'frost',
    curse: 'dark',
    root: 'nature',
    bleed: 'slash',
  }[q.effect];
  return (
    effect ||
    {
      infernal: 'fire',
      ember: 'fire',
      brood: 'poison',
      plague: 'poison',
      crystal: 'arcane',
      frostspire: 'frost',
      stormbreak: 'shock',
      cult: 'dark',
      leviathan: 'water',
    }[factionOf(source)] ||
    (['ranged', 'artillery'].includes(ENEMY_TYPES[source?.type]?.role)
      ? 'pierce'
      : /slam|quake|crush/i.test(q.source)
        ? 'crush'
        : 'slash')
  );
}
function gridDefense(player, q, source) {
  const ward = gridWards[player?.combat?.armorBaseId || player?.armorBaseId];
  return ward && ward === gridIncoming(q, source) ? 0.6 : 1;
}
const describeBeforeWards = describeItem;
describeItem = function (stats, item) {
  const ward = gridWards[item?.baseId];
  return describeBeforeWards(stats, item) + (ward ? ' · 40% ' + gridName(ward) + ' resistance' : '');
};
// A confirmed burst leaves a small, capped patch. Reuse the controller's
// existing collection diff, expiry and terrain pulses instead of a tile feed.
function gridLeaveSurface(skill, c, cmd, t) {
  const type = {
    water: 'water',
    fire: 'moltenFault',
    frost: 'iceTrail',
    wind: 'galeCorridor',
    nature: 'briarField',
    life: 'sanctifiedGround',
    earth: 'mud',
  }[skill.school];
  if (!type || roomState.hazards.length >= MAX_HAZARDS) return;
  const id = safeId('after-' + cmd.attackId),
    x = cmd.castX,
    y = cmd.castY;
  if (
    roomState.hazards.some((h) => h.id === id) ||
    roomState.hazards.filter((h) => h.type === 'playerTerrain' && h.ownerUid === cmd.uid).length >=
      MAX_ACTIVE_TERRAIN_PER_PLAYER
  )
    return;
  const tiles = [
    { x, y },
    ...gridDirections.filter(([dx, dy]) => !dx || !dy).map(([dx, dy]) => ({ x: x + dx, y: y + dy })),
  ].filter((p) => tileAt(p.x, p.y) === 0);
  if (
    roomState.hazards.filter((h) => h.type === 'playerTerrain' && tiles.some((p) => terrainContains(h, p)))
      .length >= MAX_TERRAIN_OVERLAP
  )
    return;
  roomState.hazards.push({
    id,
    x,
    y,
    originX: cmd.originX,
    originY: cmd.originY,
    type: 'playerTerrain',
    terrainType: type,
    gridElement: skill.school,
    ownerUid: cmd.uid,
    tiles,
    icon: '◇',
    label: gridName(skill.school),
    color: gridSchools[skill.school][1],
    power: Math.max(1, Math.round(c.attack * 0.14)),
    pulseMs: 2400,
    tickReadyAtMs: t + 1800,
    createdAtMs: t,
    expiresAtMs: t + 9500,
  });
  dirtyRoomState = true;
}
// Ordered primer / finisher pairs. Store just one expiring primer per enemy.
// Retried Firebase transactions have no visual or network side effects.
const gridReactions = {
  'water:shock': ['Conduct', 1.7, 'shock'],
  'water:frost': ['Freeze', 1.25, 'freeze'],
  'fire:water': ['Steam', 1.3, 'silence'],
  'fire:poison': ['Combustion', 1.8, 'burn'],
  'fire:wind': ['Wildfire', 1.4, 'burn'],
  'fire:earth': ['Magma', 1.45, 'slow'],
  'frost:crush': ['Shatter', 1.9, 'stagger'],
  'earth:water': ['Mud', 1.25, 'root'],
  'nature:water': ['Overgrowth', 1.35, 'root'],
  'nature:fire': ['Scorch', 1.6, 'burn'],
  'life:dark': ['Eclipse', 1.75, 'curse'],
  'wind:poison': ['Miasma', 1.4, 'poison'],
  'arcane:fire': ['Mana flare', 1.6, 'burn'],
  'shock:pierce': ['Overcharge', 1.35, 'shock'],
  'nature:slash': ['Sever', 1.45, 'bleed'],
};
function tacticalMatch(e, skill, c, t) {
  const element = gridElement(skill, c),
    [weak, resist] = gridAffinity(e);
  const shifting =
    e.resistanceUntil > t &&
    (e.resistanceSchool === element || (e.resistanceSchool === 'physical' && skill.school === 'weapon'));
  const factor = shifting
    ? 0.25
    : weak.includes(element)
      ? weak[0] === element
        ? 1.75
        : 1.5
      : resist.includes(element)
        ? 0.5
        : 1;
  const last =
    e.primerUntil > t
      ? e.primer
      : statusActive(e, 'freeze', t)
        ? 'frost'
        : statusActive(e, 'burn', t)
          ? 'fire'
          : statusActive(e, 'poison', t)
            ? 'poison'
            : '';
  const [reaction = '', scale = 1, status = ''] =
    gridReactions[last + ':' + element] || gridReactions[element + ':' + last] || [];
  return { element, factor, reaction, bonus: e.arenaAvatar ? Math.min(1.25, scale) : scale, status };
}
function applyGridReaction(e, match, t, owner) {
  if (match.reaction) {
    delete e.primer;
    delete e.primerUntil;
    if (!e.arenaAvatar) applyEnemyStatusRecord(e, match.status, t, owner, 0, 0);
  } else if (!['pierce', 'slash', 'crush'].includes(match.element)) {
    e.primer = match.element;
    e.primerUntil = t + 14000;
  }
}
function guardFactor(player, t) {
  const until = Number(player?.combat?.guardUntil || 0);
  return until >= t && until <= t + 4800 ? 0.48 : 1;
}
function tacticalReady() {
  return (
    !!localPlayer &&
    localPlayer.hp > 0 &&
    !gridState.busy &&
    (map?.isTown || now() >= gridState.until) &&
    (!map?.isArena || arenaCanAct())
  );
}
function tacticalLock(ms) {
  if (map?.isTown) return;
  gridState.duration = ms;
  gridState.until = now() + ms;
  localPlayer.moveReadyAt = gridState.until;
}
function tacticalCost(x, y) {
  let cost = 1;
  for (const h of roomState.hazards || []) {
    if (h.expiresAtMs && h.expiresAtMs <= now()) continue;
    if ((h.x === x && h.y === y) || (h.type === 'playerTerrain' && terrainContains(h, { x, y }))) {
      const type = h.terrainType || h.type;
      if (['web', 'trap', 'briarField'].includes(type)) cost = 3;
      else if (['mud', 'water', 'frozen', 'iceTrail', 'poison', 'moltenFault'].includes(type))
        cost = Math.max(cost, 2);
    }
  }
  return cost;
}
const gridDirections = [
  [1, 0],
  [1, 1],
  [0, 1],
  [-1, 1],
  [-1, 0],
  [-1, -1],
  [0, -1],
  [1, -1],
];
function gridFlood(start, budget, pass, cost, occupied) {
  const open = [{ x: start.x, y: start.y, cost: 0, path: [] }],
    seen = new Map([[keyXY(start.x, start.y), 0]]),
    out = new Map();
  // Integer weights and a maximum budget of eight make a bucket queue sufficient.
  const buckets = Array.from({ length: budget + 1 }, () => []);
  buckets[0] = open;
  for (const list of buckets)
    for (const at of list) {
      if (at.cost !== seen.get(keyXY(at.x, at.y)) || at.cost >= budget) continue;
      for (const [dx, dy] of gridDirections) {
        const x = at.x + dx,
          y = at.y + dy,
          key = keyXY(x, y);
        if (!pass(x, y) || (dx && dy && (!pass(at.x, y) || !pass(x, at.y)))) continue;
        const value = at.cost + cost(x, y);
        if (value > budget || value >= (seen.get(key) ?? Infinity)) continue;
        const next = { x, y, cost: value, stepCost: value - at.cost, path: [...at.path, { x, y }] };
        seen.set(key, value);
        buckets[value].push(next);
        if (!occupied(x, y)) out.set(key, next);
      }
    }
  return out;
}
function tacticalMoves(force = false) {
  const budget = tacticalStride(),
    id = [currentRoomId, localPlayer.x, localPlayer.y, budget, actorStateRevision].join('/');
  const cache = gridState.moveCache;
  if (!force && cache?.id === id && now() - cache.at < 300) return cache.moves;
  const occupied = new Set(
    onlinePlayers.filter((p) => p.uid !== uid && p.hp > 0).map((p) => keyXY(p.x, p.y)),
  );
  const pass = (x, y) => {
    if (tileAt(x, y) !== 0 || blockingHazardAt(x, y)) return false;
    const e = enemyAt(x, y);
    return !e || (e.arenaAvatar && !arenaEnemyTargetAllowed(e));
  };
  const moves = gridFlood(localPlayer, budget, pass, tacticalCost, (x, y) => occupied.has(keyXY(x, y)));
  gridState.moveCache = { id, at: now(), moves };
  return moves;
}
function gridTravelTime(length) {
  return Math.min(2200, 280 + length * 260);
}
function tacticalPosition(player, t) {
  const j = player.uid === uid ? gridState.journey : player.combat?.journey;
  const points = j?.points,
    end = points?.at?.(-1);
  if (
    !end ||
    end.x !== player.x ||
    end.y !== player.y ||
    points.length < 2 ||
    points.length > 9 ||
    !(j.duration > 0 && j.duration <= 2200) ||
    t >= j.started + j.duration ||
    t < j.started - 3000
  )
    return player;
  const offset = clamp((t - j.started) / j.duration, 0, 0.999999) * (points.length - 1);
  const i = Math.floor(offset),
    a = points[i],
    b = points[i + 1],
    f = offset - i;
  if (!a || !b) return player;
  return { ...player, x: a.x + (b.x - a.x) * f, y: a.y + (b.y - a.y) * f };
}
const gridRenderEntity = renderEntity;
renderEntity = function (entity, t = now()) {
  if (map?.isTown) return gridRenderEntity(entity, t);
  if (entity?.uid && (entity.uid === uid || entity.combat?.journey)) return tacticalPosition(entity, t);
  return gridRenderEntity(entity, t);
};
const gridCamera = centerCamera;
centerCamera = function (force = false) {
  const j = gridState.journey;
  if (!j || now() >= j.started + j.duration) return gridCamera(force);
  const point = tacticalPosition({ x: localPlayer.x, y: localPlayer.y, uid }, now()),
    p = isoOf(point.x, point.y);
  cam.x += (p.x - cam.x) * 0.15;
  cam.y += (p.y - 40 - cam.y) * 0.15;
};
async function gridMove(point) {
  const at = tacticalMoves(true).get(keyXY(point.x, point.y));
  if (!at) return targetFailure('Choose a reachable blue tile');
  const start = { x: localPlayer.x, y: localPlayer.y },
    session = roomSessionId,
    budget = tacticalStride();
  if (!(await gridReserveMove(at.path, budget)))
    return targetFailure('Tile unavailable. Choose another path.');
  if (session !== roomSessionId || localPlayer.hp <= 0 || distance(localPlayer, start)) return;
  const checked = tacticalMoves(true).get(keyXY(point.x, point.y));
  if (
    !checked ||
    checked.path.length !== at.path.length ||
    checked.path.some((p, i) => distance(p, at.path[i]))
  )
    return targetFailure('Route changed. Select it again.');
  const t = now(),
    duration = gridTravelTime(at.path.length);
  gridState.journey = { points: [start, ...at.path], started: t, duration };
  tacticalLock(Math.max(duration + 250, Math.round(3500 * clamp(derivedStats().moveMult || 1, 0.7, 1.5))));
  localPlayer.x = at.x;
  localPlayer.y = at.y;
  localPlayer.lastMovedAtMs = t;
  positionSequence++;
  positionChangedAtMs = t;
  for (const step of at.path) {
    checkRuneWalkStep(step.x, step.y);
    if (statusActive(localPlayer, 'bleed', t)) localPlayer.hp = Math.max(0, localPlayer.hp - 1);
    revealAround(step.x, step.y, 8);
  }
  if (ARMORS[getItem(localPlayer.equipment.armor)?.baseId]?.specialtyId === 'duststep')
    localPlayer.statusEffects.duststep = t + 2000;
  markEntityIndexesDirty();
  updateMapDiscovery();
  queueSave(900);
  setPresence(true);
  aliveSpawnFootsteps(start, at, t);
  checkDoorProximity();
  updateDoorOpenButton(true);
}

function gridAiming() {
  const { mode, queued } = gridState;
  return !queued && mode && mode !== 'attack' && mode !== 'move' ? mode : '';
}
function gridClear() {
  gridState.mode = '';
  gridState.point = null;
  gridState.queued = null;
  gridState.preview = null;
  targetingSkillId = '';
  targetControls.classList.remove('show');
}
const gridCancel = cancelTargeting;
cancelTargeting = function () {
  gridClear();
  gridCancel();
};
const gridTownMove = updateMovement;
updateMovement = function (t) {
  if (gridState.session !== roomSessionId) {
    gridClear();
    gridState.session = roomSessionId;
    gridState.until = gridState.guard = 0;
    gridState.busy = false;
    gridState.journey = null;
    gridState.moveCache = null;
    renderActionDock();
  }
  if (map?.isTown) return gridTownMove(t);
  movementPath = [];
  if (gridState.queued && tacticalReady() && !document.body.classList.contains('modal-open')) {
    const next = gridState.queued;
    gridState.queued = null;
    if (next.signature !== gridSignature()) return gridClear();
    // A weapon follows the selected opponent. Ground patterns stay on their tile.
    const target = next.enemyId && gridEnemies().find((e) => e.id === next.enemyId);
    const point = target ? { x: target.x, y: target.y } : next.point;
    if (
      (next.enemyId && (!target || enemyAt(point.x, point.y)?.id !== next.enemyId)) ||
      !gridInspect(next.id, point, t).valid
    ) {
      gridClear();
      return targetFailure('Queued action lost its target');
    }
    return gridCommit(next.id, point);
  }
};
updateAutoAttack = () => {};
updateAutoApproach = () => {};
beginAutoApproach = () => false;
function gridSignature() {
  return [
    roomSessionId,
    localPlayer.x,
    localPlayer.y,
    localPlayer.equipment.weapon,
    masteryElement(),
    roomState.eventState?.round,
  ].join('|');
}
function gridSelect(id) {
  if (!map || map.isTown || gridState.busy) return;
  if (gridState.mode === id) {
    gridClear();
    return;
  }
  cancelAutoApproach(true);
  gridClear();
  const skill = SKILLS[id];
  if (
    skill?.targetMode === 'self' ||
    ['guard', 'swap'].includes(id) ||
    (skill && gridShape(skill, publicCombatData()) === 'ring')
  )
    return gridAct(id, { x: localPlayer.x, y: localPlayer.y });
  gridState.mode = id;
}
activateSkillInput = async function (id) {
  if (!map?.isTown) return gridSelect(id);
  if (SKILLS[id]?.targetMode === 'self') return useSkill(id);
  toast('Choose a dungeon gate to enter combat');
};
function tacticalCursor(dx, dy) {
  if (!gridState.mode) gridSelect('move');
  if (gridState.queued || gridState.busy) return;
  const p = gridState.point || localPlayer;
  if (inBounds(p.x + dx, p.y + dy)) {
    gridState.point = { x: p.x + dx, y: p.y + dy };
  }
}
function gridHostileAt({ x, y }) {
  const e = enemyAt(x, y);
  return e?.hp > 0 &&
    isVisibleTile(x, y) &&
    (!map.isArena || arenaEnemyTargetAllowed(e)) &&
    (!e.camouflaged || distance(e, localPlayer) <= 2)
    ? e
    : null;
}
function tacticalPointerPoint(sx, sy) {
  const tile = screenToGrid(sx, sy);
  if (!map || map.isTown || !localPlayer) return tile;
  const skill = SKILLS[gridAiming()];
  // Terrain and area spells must be placeable right behind a creature.
  if (
    skill &&
    skill.targetMode !== 'enemy' &&
    !['point', 'line', 'sweep'].includes(gridShape(skill, weaponStats()))
  )
    return tile;
  if (gridHostileAt(tile)) return tile;
  // A painted torso extends into the diamond behind the occupied tile.
  // Limit the hit box to the sprite so adjacent ground remains tappable.
  const body = { x: tile.x + 1, y: tile.y + 1 };
  if (gridHostileAt(body)) {
    const center = worldToScreen(body.x, body.y, 24);
    if (Math.hypot((sx - center.x) / 16, (sy - center.y) / 20) <= cam.zoom) return body;
  }
  return tile;
}
function tacticalHover(x, y) {
  if (!map || map.isTown || gridState.busy || gridState.queued) return;
  gridState.point = inBounds(x, y) ? { x, y } : null;
}
function tacticalPick(x, y) {
  if (!inBounds(x, y) || gridState.busy || map.isTown || localPlayer.hp <= 0) return;
  const point = { x, y },
    enemy = gridHostileAt(point);
  if (enemy) selectedEnemyId = enemy.id;
  return gridAct(gridAiming() || (enemy ? 'attack' : 'move'), point);
}
function gridRotate() {
  if (!gridAiming() || gridState.busy || !gridState.preview?.rotate) return;
  const p = gridState.point || { x: localPlayer.x, y: localPlayer.y - 1 };
  const i = gridDirections.findIndex(
    ([x, y]) => x === Math.sign(p.x - localPlayer.x) && y === Math.sign(p.y - localPlayer.y),
  );
  const [x, y] = gridDirections[(i + 1) % 8];
  gridState.point = { x: localPlayer.x + x, y: localPlayer.y + y };
}
function gridEnemies() {
  return roomState.enemies.filter(
    (e) =>
      e.hp > 0 &&
      (!map.isArena || arenaEnemyTargetAllowed(e)) &&
      (!e.camouflaged || distance(e, localPlayer) <= 2),
  );
}
function gridTargets(skill, point, c) {
  const list = gridEnemies();
  if (skill.gridShape)
    return list
      .filter((e) => tacticalContains(localPlayer, point, e, skill, c))
      .sort((a, b) => distance(a, point) - distance(b, point))
      .slice(0, 12);
  if (skill.targetMode === 'enemy') {
    const target = enemyAt(point.x, point.y);
    if (!validEnemyForSkill(target, skill)) return [];
    if (skill.controlAction) return [target];
    const ids = gridWeaponTargets(skill, target);
    return ids.map((id) => list.find((e) => e.id === id)).filter(Boolean);
  }
  if (skill.id === 'frost_nova')
    return list.filter(
      (e) => distance(e, localPlayer) <= skill.radius && skillHasLineOfSight(localPlayer, e, skill),
    );
  if (skill.damageMult)
    return list
      .filter((e) => distance(e, point) <= tacticalRadius(skill, c) && skillHasLineOfSight(point, e, skill))
      .slice(0, 12);
  return [];
}
function gridAct(id, point) {
  if (gridState.busy || localPlayer.hp <= 0) return;
  if (map?.isArena && !arenaCanAct()) return targetFailure('Wait for the active round');
  const check = gridInspect(id, point, now());
  if (!check.valid) {
    if (!gridState.queued && gridAiming()) gridState.point = point;
    return targetFailure(id === 'move' ? 'Choose a reachable tile' : check.hint);
  }
  cancelAutoApproach(true);
  gridState.mode = id;
  gridState.point = point;
  gridState.queued = null;
  if (!tacticalReady()) {
    const enemyId =
      SKILLS[id]?.targetMode === 'enemy' || id === 'grid_quick' ? gridHostileAt(point)?.id : null;
    gridState.queued = { id, point, enemyId, signature: gridSignature() };
    return;
  }
  return gridCommit(id, point);
}
async function gridCommit(id, point) {
  if (!tacticalReady() || map.isTown) return;
  const session = roomSessionId,
    c = publicCombatData(),
    skill = SKILLS[id];
  gridState.busy = true;
  try {
    if (id === 'move') {
      await gridMove(point);
      return;
    }
    if (id === 'swap') {
      if (masterySwapWeapon()) tacticalLock(2000);
      else toast('Equip a second weapon first');
      return;
    }
    if (id === 'guard') {
      gridState.guard = now() + 4800;
      tacticalLock(3000);
      setPresence(true);
      burst(localPlayer.x, localPlayer.y, '#74ceff', 16);
      floater(localPlayer.x, localPlayer.y, 'GUARD 52%', '#9cdeff');
      return;
    }
    if (!skill || !c.learnedSkillIds.includes(id)) return targetFailure('Choose a learned ability');
    if (!skillReady(id)) return targetFailure('Ability still cooling down');
    if (statusActive(localPlayer, 'silence') && !['weapon', 'movement'].includes(skill.school))
      return targetFailure('Silenced');
    if (map.isArena && (skill.terrainType || skill.riskMagic))
      return targetFailure('Unavailable in ranked arena');
    if (
      skill.targetMode === 'spot' &&
      (tileAt(point.x, point.y) !== 0 ||
        distance(localPlayer, point) > effectiveSkillRange(skill) ||
        !skillHasLineOfSight(localPlayer, point, skill))
    )
      return targetFailure('Choose a clear tile within range');
    const targets = gridTargets(skill, point, c);
    if ((skill.targetMode === 'enemy' || skill.gridShape || skill.id === 'frost_nova') && !targets.length)
      return targetFailure('No enemy in that pattern');
    if (targets.length) selectedEnemyId = targets[0].id;
    if (skill.targetMode === 'enemy') selectedEnemyId = enemyAt(point.x, point.y).id;
    const duration = tacticalRecovery(skill, c),
      before = localPlayer.skillCooldowns[id],
      start = now();
    if (skill.gridShape) {
      const request = castAttackSkill(
        skill,
        targets.map((e) => e.id),
        targets[0],
        start,
        false,
        point,
      );
      if (before !== localPlayer.skillCooldowns[id]) tacticalLock(duration);
      await request;
    } else {
      let request;
      if (skill.targetMode === 'summon') {
        const summon = roomState.summons.find(
          (s) => s.ownerUid === uid && s.hp > 0 && distance(s, point) === 0,
        );
        if (!summon) return targetFailure('Select one of your summons');
        request = castControlSkill(skill, { summonId: summon.id });
      } else if (skill.targetMode === 'spot') request = castSpotSkill(id, point.x, point.y);
      else request = useSkill(id, true);
      if (before !== localPlayer.skillCooldowns[id]) tacticalLock(duration);
      await request;
      if (session === roomSessionId && before !== localPlayer.skillCooldowns[id] && gridState.until <= start)
        tacticalLock(Math.max(0, duration - (now() - start)));
    }
  } catch (error) {
    reportRuntimeProblem('Tactical action', error);
  } finally {
    if (session === roomSessionId) {
      gridState.busy = false;
      gridClear();
      renderActionDock();
    }
  }
}
const gridUseItem = useItem;
useItem = function (id) {
  if (map?.isTown) return gridUseItem(id);
  if (!tacticalReady() || map?.isArena)
    return toast(map?.isArena ? 'Potions unavailable in arena' : 'Recovering');
  if (getItem(id)?.kind === 'consumable') {
    gridClear();
    gridUseItem(id);
    tacticalLock(3000);
  }
};
window.addEventListener(
  'keydown',
  (event) => {
    if (
      !localPlayer ||
      !map ||
      map.isTown ||
      document.body.classList.contains('modal-open') ||
      event.ctrlKey ||
      event.metaKey ||
      event.altKey ||
      ['INPUT', 'TEXTAREA', 'SELECT'].includes(event.target.tagName)
    )
      return;
    const fn = {
      v: () => gridSelect('move'),
      g: () => gridSelect('guard'),
      r: gridRotate,
      Enter: () => {
        const p = gridState.point;
        if (p && !gridState.queued) tacticalPick(p.x, p.y);
      },
    }[event.key];
    if (fn && !event.repeat) {
      event.stopImmediatePropagation();
      event.preventDefault();
      fn();
    }
  },
  true,
);
// Index the next impact once per preview, even with many simultaneous warnings.
function gridThreats(t) {
  const threats = new Map();
  for (const q of roomState.telegraphs || []) {
    if (!(q.damage > 0 && q.resolveAtMs > t)) continue;
    for (const p of q.tiles || []) {
      const key = keyXY(p.x, p.y);
      if (q.resolveAtMs < (threats.get(key)?.resolveAtMs ?? Infinity)) threats.set(key, q);
    }
  }
  return threats;
}
function gridName(element) {
  return gridSchools[element]?.[0] || element;
}
function gridEstimate(e, skill, c, match) {
  const spell =
    skill.school !== 'weapon'
      ? 1 + (c.spellPower || 0) + (c[skill.school + 'Power'] || 0) + (c.elementalPower || 0)
      : ['wand', 'bow', 'staff', 'crossbow'].includes(c.weaponType)
        ? 1 + (c.rangedPower || 0)
        : 1;
  const base =
    c.attack *
    (skill.damageMult || 1) *
    spell *
    abilityEffectMultiplier(skill.id, c) *
    (c.schoolMultipliers?.[skill.school] || 1);
  const armor = ((ENEMY_TYPES[e.type]?.armor || 0) + (e.armorBonus || 0)) * (1 - (c.armorPen || 0));
  return Math.max(
    1,
    Math.round(base * match.factor * match.bonus * masteryTactics(skill.school, c).damage - armor * 0.6),
  );
}
const gridHud = document.createElement('section');
gridHud.id = 'gridPlan';
gridHud.innerHTML = `<div class="gridInfo"><b></b><span></span><i></i></div><button data-rotate title="Rotate (R)">↻</button><button data-clear aria-label="Cancel action">×</button>`;
document.body.append(gridHud);
gridHud.querySelector('[data-rotate]').onclick = gridRotate;
gridHud.querySelector('[data-clear]').onclick = gridClear;
const gridStyle = document.createElement('style');
gridStyle.textContent = `
:root{--gbase:#0e1c29;--gline:#394e5e;--ggold:#f6d398}
#actionDock{background:linear-gradient(#152638f5,#091421fa);border:1px solid #506071;border-radius:14px;gap:5px;padding:6px;align-items:stretch;box-sizing:border-box;bottom:max(7px,env(safe-area-inset-bottom));max-width:calc(100vw - 12px)}
#actionDock .gridKey,#gridPlan button{background:linear-gradient(165deg,#243b4c,#162533);border:1px solid var(--gline);border-radius:8px;font:600 11px/1.15 system-ui;color:#e7eff9;cursor:pointer;box-shadow:none}
#actionDock .gridKey{display:flex;flex-direction:column;justify-content:center;align-items:center;position:relative;gap:3px;flex:0 0 69px;min-width:0;height:64px;padding:3px;white-space:normal}
#actionDock .gridKey:hover,#actionDock .gridKey.selected,#gridPlan button:hover{border-color:#89dafa;background:#284b60}
#actionDock .gridKey.selected{box-shadow:inset 0 -3px #9ce5f9}
#actionDock .gridKey small{position:absolute;top:3px;left:5px;color:#9eafbc;font:10px system-ui}
#actionDock .gridKey svg{width:24px;height:24px;stroke:var(--ink);fill:none;stroke-linejoin:round;stroke-linecap:round;stroke-width:1.6}
#actionDock .gridKey em{position:absolute;inset:0;display:grid;place-items:center;background:#071120de;border-radius:8px;color:#fff2cb;font:700 16px system-ui}
#actionDock .gridKey em:empty{display:none}
#actionDock .gridKey:last-child{margin-right:0}
#actionDock .gridKey.utility{background:#101f2c;border-color:#2c4051;color:#b4c8d9}
#actionDock .gridKey.utility:hover{background:#1a394e}
#gridPlan{position:fixed;z-index:26;bottom:calc(95px + env(safe-area-inset-bottom));left:50%;transform:translateX(-50%);width:max-content;max-width:calc(100vw - 16px);box-sizing:border-box;display:flex;align-items:center;gap:6px;color:#fff;background:#0b1926f7;border:1px solid #496071;border-radius:12px;padding:7px 9px;box-shadow:0 5px 24px #03081277;pointer-events:auto}
#gridPlan[hidden],body.modal-open #gridPlan,#gridPlan:not(.selecting) button,#gridPlan button[hidden]{display:none}
body:has(#gridPlan.selecting) #doorOpenBtn,body:has(#doorOpenBtn.show) #gridPlan:not(.selecting){display:none!important}
#gridPlan .gridInfo{position:relative;display:grid;gap:3px;padding:0 6px 5px;min-width:0}
#gridPlan b{letter-spacing:.04em;color:var(--ggold);font:700 12px system-ui}
#gridPlan span{font:12px system-ui;color:#c8dee8}
#gridPlan i{position:absolute;left:5px;bottom:0;width:calc(100% - 10px);height:2px;transform-origin:left;background:#75decb}
#gridPlan button{min-width:34px;min-height:38px;padding:6px;font-size:15px}
#targetHud{background:#101d2af5;border-color:#4f6173;color:#ffdfaa;white-space:pre-line;font:600 12px/1.5 system-ui}
#identity,.modalCard,#interactionModal .modalCard{background-color:#0e1b28f7;border-color:#4c6070}
@media(max-width:720px),(max-height:520px){
 #toast{width:max-content;box-sizing:border-box;top:auto;bottom:calc(157px + env(safe-area-inset-bottom));transform:translateX(-50%);padding:8px 12px;font-weight:600}
 #actionDock .gridKey{height:54px;flex-basis:56px;font-size:10px}
 #actionDock .gridKey svg{width:19px;height:19px}
 #gridPlan{bottom:calc(79px + env(safe-area-inset-bottom));padding:5px;gap:3px}
 #gridPlan span,#gridPlan b{font-size:10px}
 #gridPlan button{min-width:30px;padding:4px}
}
`;
document.head.append(gridStyle);
gridHud.hidden = true;
const gridIcons = {
  wardrobe: 'M4 4l5-2q3 6 6 0l5 2 2 6-4 2v10H6V12l-4-2zM6 15h12M12 6v8',
  move: 'M12 2v20M2 12h20M9 5l3-3 3 3M9 19l3 3 3-3M5 9l-3 3 3 3M19 9l3 3-3 3',
  attack: 'M7 14L18 3l4-1-1 4L10 17M4 12l8 8M3 21l5-5',
  grid_quick: 'M3 14L15 2l-3 8h9L9 22l3-8z',
  grid_heavy: 'M3 8l6-6 10 10-6 6zM9 14l-7 7M15 20h7M20 16l2 1',
  line: 'M3 21L21 3M11 4l10-1-1 10M3 13l8-8M11 21l8-8',
  diamond: 'M12 2l3 7 7 3-7 3-3 7-3-7-7-3 7-3z',
  guard: 'M12 2l8 3v8q-1 6-8 9-7-3-8-9V5zM12 6v12',
  swap: 'M3 8h18l-5-5M21 16H3l5 5',
  mastery: 'M12 2l4 4-4 4-4-4zM12 10v5M4 15h16M4 15v5M20 15v5M12 15v7',
  bag: 'M4 6h16l2 15H2zM8 8V6a4 4 0 1 1 8 0v2M8 13h8',
  book: 'M12 6Q9 3 2 4v15q7-1 10 2 3-3 10-2V4q-7-1-10 2v15',
  build: 'M5 21v-8h4v8M11 21V8h4v13M17 21V3h4v18',
  map: 'M2 6l7-3 6 3 7-3v15l-7 3-6-3-7 3zM9 3v15M15 6v15',
};
renderActionDock = function () {
  if (!localPlayer) return;
  const scroll = actionDock.scrollLeft;
  actionDock.replaceChildren();
  function add(id, title, key, fn, icon = id, color = '#e6c490', skill = false, utility = false) {
    const btn = document.createElement('button');
    btn.className = 'gridKey' + (utility ? ' utility' : '');
    btn.dataset.mode = id;
    if (skill) btn.dataset.skill = id;
    btn.style.setProperty('--ink', color);
    btn.innerHTML = `<small></small><svg viewBox="0 0 24 24" aria-hidden="true"><path d="${gridIcons[icon] || gridIcons.diamond}"/></svg><span></span><em></em>`;
    btn.querySelector('small').textContent = key;
    btn.querySelector('span').textContent = title;
    btn.title = title;
    btn.onclick = fn;
    actionDock.append(btn);
  }
  if (!map?.isTown) {
    add('move', 'Move ' + tacticalStride(), 'V', () => gridSelect('move'), 'move', '#86dff9');
    const ids = ['attack', ...gridLoadout(masteryElement()), ...ensureEquippedSkills().filter(Boolean)];
    ids.forEach((id, i) => {
      const skill = SKILLS[id];
      if (!skill) return;
      add(
        id,
        gridSkillName(skill),
        i < 9 ? i + 1 : '',
        () => gridSelect(id),
        gridIcons[id] ? id : skill.gridShape || 'diamond',
        gridSchools[skill.school]?.[1] || '#efc593',
        true,
      );
    });
    add('guard', 'Guard', 'G', () => gridSelect('guard'), 'guard', '#9ee7ed');
    add('swap', 'Swap', '', () => gridSelect('swap'));
  }
  for (const [id, label, key, fn] of [
    ['mastery', 'Mastery', '', () => openMastery()],
    ['wardrobe', 'Wardrobe', '', () => openWardrobe()],
    [
      'bag',
      'Inventory',
      'I',
      () => {
        openGameModal(inventoryModal);
        renderInventory(true);
      },
    ],
    [
      'book',
      'Abilities',
      'K',
      () => {
        openGameModal(skillsModal);
        renderSkills('equip', true);
      },
    ],
    [
      'build',
      'Build',
      'P',
      () => {
        openGameModal(progressionModal);
        renderProgression(progressionTab, true);
      },
    ],
    ['map', 'Map', 'M', openDungeonMap],
  ])
    add(id, label, key, fn, id, '#abc9d4', false, true);
  actionDock.scrollLeft = scroll;
};

function gridInspect(id, point, t, threats) {
  const skill = SKILLS[id],
    tiles = [],
    origin = localPlayer;
  let title = '',
    hint = '',
    valid = false,
    rotate = false;
  if (id === 'move') {
    threats ??= gridThreats(t);
    const stride = tacticalStride(),
      moves = tacticalMoves(),
      at = point && moves.get(keyXY(point.x, point.y));
    title = 'Move  ·  ' + stride + ' spaces';
    hint = stride ? 'Tap a blue tile  ·  Orange costs extra  ·  ! Danger' : 'Immobilized';
    for (const [key, tile] of moves)
      tiles.push({ ...tile, warning: threats.has(key), heavy: tile.stepCost > 1 });
    if (at) {
      const eta = gridTravelTime(at.path.length),
        danger = threats.get(keyXY(point.x, point.y));
      const crossed = at.path.some((p, i) => {
        const q = threats.get(keyXY(p.x, p.y));
        return q && Math.abs(q.resolveAtMs - t - (eta * (i + 1)) / at.path.length) < 500;
      });
      hint = `${at.cost} / ${stride} movement  ·  ${(eta / 1000).toFixed(1)}s travel`;
      if (danger) hint += '  ·  Impact in ' + ((danger.resolveAtMs - t) / 1000).toFixed(1) + 's';
      else if (crossed) hint += '  ·  Path crosses an impact';
      valid = true;
    }
    return { tiles, title, hint, valid, path: at?.path };
  }
  if (id === 'guard')
    return {
      tiles,
      title: 'Stand guard  ·  3s recovery',
      hint: 'Block 52% of strikes for 4.8s',
      valid: true,
    };
  if (id === 'swap')
    return {
      tiles,
      title: 'Swap weapon  ·  2s recovery',
      hint: masterySwapName() || 'No spare weapon',
      valid: !!masterySwapName(),
    };
  if (!skill) return { tiles, title, hint, valid };
  const c = publicCombatData(),
    self = skill.targetMode === 'self',
    shape = gridShape(skill, c),
    range = self ? 0 : effectiveSkillRange(skill),
    radius = skill.radius ? tacticalRadius(skill, c) : 0;
  const element = gridElement(skill, c),
    mana = skillManaCost(skill),
    color = gridSchools[element]?.[1] || '#e6cb89';
  title = `${gridSkillName(skill)}  ·  ${gridName(element)}  ·  ${mana} MP  ·  ${(tacticalRecovery(skill, c) / 1000).toFixed(1)}s recovery`;
  rotate = ['line', 'sweep'].includes(shape);
  hint =
    skill.targetMode === 'enemy'
      ? 'Select an enemy'
      : shape === 'line'
        ? 'Choose one of eight directions'
        : shape === 'sweep'
          ? 'Choose a facing'
          : self
            ? 'Targets you'
            : shape === 'ring'
              ? 'Strike all adjacent foes'
              : 'Choose a tile';
  if (range) hint += '  ·  Range ' + range;
  const choice = shape === 'ring' ? localPlayer : point;
  const foes = choice ? gridTargets(skill, choice, c) : [];
  const bound = range + radius;
  for (let y = origin.y - bound; y <= origin.y + bound; y++)
    for (let x = origin.x - bound; x <= origin.x + bound; x++) {
      const tile = { x, y };
      if (tileAt(x, y) !== 0 || (!map.isArena && !isVisibleTile(x, y))) continue;
      const aim =
        distance(origin, tile) <= range &&
        skillHasLineOfSight(origin, tile, skill) &&
        (shape !== 'line' ||
          !distance(origin, tile) ||
          Math.abs(x - origin.x) === Math.abs(y - origin.y) ||
          x === origin.x ||
          y === origin.y);
      let hit = false;
      if (choice) {
        if (shape) hit = tacticalContains(origin, choice, tile, skill, c);
        else if (skill.targetMode === 'enemy') hit = foes.some((e) => distance(tile, e) === 0);
        else
          hit =
            distance(choice, tile) <= (skill.id === 'frost_nova' ? skill.radius : radius) &&
            skillHasLineOfSight(choice, tile, skill);
      }
      if (aim || hit) tiles.push({ x, y, hit, aim });
    }
  const needsTarget =
    shape ||
    skill.targetMode === 'enemy' ||
    skill.id === 'frost_nova' ||
    (skill.damageMult && skill.targetMode === 'spot');
  valid =
    !!choice &&
    (self || tiles.some((tile) => tile.aim && distance(tile, choice) === 0)) &&
    (!needsTarget || foes.length > 0);
  if (choice && needsTarget) {
    if (foes.length) {
      const m = tacticalMatch(foes[0], skill, c, t);
      hint = `${foes.length} target${foes.length === 1 ? '' : 's'}  ·  ${m.factor > 1 ? 'Weak' : m.factor < 1 ? 'Resistant' : 'Neutral'} ×${m.factor}`;
      if (!skill.controlAction) hint += '  ·  ~' + gridEstimate(foes[0], skill, c, m) + ' first hit';
      if (m.reaction) hint += '  ·  ' + m.reaction + ' ×' + m.bonus;
    } else
      hint =
        skill.targetMode === 'enemy'
          ? gridHostileAt(choice)
            ? 'Out of range or blocked'
            : 'Tap an enemy'
          : 'No target in this pattern';
  }
  if (!skillReady(id, t) && localPlayer.skillCooldowns[id] > gridState.until) {
    valid = false;
    hint = 'Ready in ' + ((localPlayer.skillCooldowns[id] - t) / 1000).toFixed(1) + 's';
  }
  if (!c.bloodcasting && mana > localPlayer.mana) {
    valid = false;
    hint = 'Insufficient mana';
  }
  return { title, hint, valid, tiles, color, rotate };
}
updateActionDock = function (t) {
  gridHud.hidden = !map || map.isTown || localPlayer.hp <= 0;
  if (gridHud.hidden) return;
  const { mode, point, queued, busy, until } = gridState;
  const action =
    queued || busy
      ? mode
      : gridAiming() ||
        (point && gridHostileAt(point) ? 'attack' : mode === 'attack' && !point ? 'attack' : 'move');
  const threats = gridThreats(t);
  const preview = action ? gridInspect(action, point, t, threats) : null;
  gridState.preview = preview;
  const remaining = Math.max(0, until - t);
  const status = busy
    ? 'Resolving'
    : remaining
      ? 'Recovering ' + (remaining / 1000).toFixed(1) + 's'
      : 'Ready';
  const danger = threats.get(keyXY(localPlayer.x, localPlayer.y));
  const inspecting = !!mode || action === 'attack' || preview?.valid;
  gridHud.classList.toggle('selecting', !!mode && !busy);
  gridHud.querySelector('b').textContent =
    inspecting && preview
      ? (queued ? 'Queued  ·  ' : remaining ? status + '  ·  ' : '') + preview.title
      : status + '  ·  ' + tacticalStride() + ' movement' + (gridState.guard > t ? '  ·  Guarded' : '');
  gridHud.querySelector('span').textContent = busy
    ? 'Resolving action…'
    : queued
      ? (remaining / 1000).toFixed(1) + 's  ·  Tap to replace or × to cancel'
      : !mode && danger
        ? danger.source + ' in ' + ((danger.resolveAtMs - t) / 1000).toFixed(1) + 's'
        : inspecting
          ? preview?.hint
          : remaining
            ? 'Tap to queue a move or attack'
            : 'Tap ground to move  ·  Tap an enemy to attack';
  gridHud.querySelector('i').style.transform =
    'scaleX(' + (1 - remaining / Math.max(1, gridState.duration)) + ')';
  gridHud.querySelector('[data-rotate]').hidden = !!queued || !preview?.rotate;
  for (const btn of actionDock.querySelectorAll('[data-mode]')) {
    const id = btn.dataset.mode;
    btn.classList.toggle('selected', id === mode);
    if (id === 'move') btn.querySelector('span').textContent = 'Move ' + tacticalStride();
    const left = localPlayer.skillCooldowns[id] - t;
    btn.querySelector('em').textContent = left > 0 ? (left / 1000).toFixed(1) : '';
  }
};
const gridTargetHud = updateTargetHUD;
updateTargetHUD = function (t = now()) {
  const e = roomState.enemies.find((v) => v.id === selectedEnemyId && v.hp > 0);
  if (!e || e.arenaAvatar) return gridTargetHud(t);
  const [weak, resist] = gridAffinity(e);
  const name = ENEMY_TYPES[e.type]?.name || e.type;
  const q = roomState.telegraphs.find((q) => q.enemyId === e.id && q.resolveAtMs > t);
  const lines = [
    name + '  ·  ' + Math.ceil(e.hp) + ' / ' + e.maxHp + ' HP',
    'Weak  ' + weak.map(gridName).join(', ') + '     Resist  ' + resist.map(gridName).join(', '),
  ];
  if (e.resistanceUntil > t) lines.push('Ward ×0.25  ·  ' + gridName(e.resistanceSchool));
  if (e.primerUntil > t)
    lines.push('Primed  ·  ' + gridName(e.primer) + ' ' + Math.ceil((e.primerUntil - t) / 1000) + 's');
  if (q)
    lines.push(
      q.source +
        '  ·  ' +
        gridName(gridIncoming(q, e)) +
        '  ·  ' +
        ((q.resolveAtMs - t) / 1000).toFixed(1) +
        's',
    );
  const label = lines.join('\n');
  targetHud.classList.add('show');
  if (targetHud.textContent !== label) {
    targetHud.textContent = label;
    hudCache.target = label;
  }
};
drawTargetingPreview = function () {
  const data = gridState.preview;
  if (map?.isTown || !data || gridState.busy || localPlayer.hp <= 0) return;
  const { tiles, path, color = '#81ddff' } = data;
  ctx.save();
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  ctx.font = 'bold 11px system-ui';
  for (const tile of tiles) {
    const { x, y, hit, warning, heavy } = tile;
    const ink = warning ? '#ff777a' : heavy ? '#ffbc68' : hit ? color : '#79cffa';
    const subtle = !gridState.mode && !hit && !warning && !heavy;
    drawDiamond(
      x,
      y,
      ink + (hit ? '83' : warning ? '5a' : subtle ? '14' : '2c'),
      ink + (hit ? 'fa' : subtle ? '57' : '90'),
    );
    if (warning || heavy || hit) {
      const p = worldToScreen(x, y);
      ctx.fillStyle = '#fff';
      ctx.fillText(warning ? '!' : heavy ? String(tile.stepCost) : '◆', p.x, p.y);
    }
  }
  if (path) {
    ctx.lineWidth = 3;
    ctx.lineJoin = 'round';
    ctx.strokeStyle = '#affff2';
    ctx.beginPath();
    [localPlayer, ...path].forEach((tile, i) => {
      const p = worldToScreen(tile.x, tile.y);
      if (i) ctx.lineTo(p.x, p.y);
      else ctx.moveTo(p.x, p.y);
    });
    ctx.stroke();
  }
  if (gridState.point && (gridState.mode || data.valid)) {
    const { x, y } = gridState.point;
    drawDiamond(x, y, '#ffffff28', data.valid ? '#fff' : '#ed9b82');
    ctx.lineWidth = 2.5;
    ctx.stroke();
  }
  ctx.restore();
};
const gridTells = drawTelegraphs;
drawTelegraphs = function (t) {
  gridTells(t);
  ctx.save();
  ctx.textAlign = 'center';
  ctx.font = 'bold 11px system-ui';
  for (const q of roomState.telegraphs || []) {
    if (q.resolveAtMs < t || !q.damage || !q.tiles?.length) continue;
    const tile = q.tiles[0];
    if (!isVisibleTile(tile.x, tile.y)) continue;
    const p = worldToScreen(tile.x, tile.y, 7),
      seconds = (q.resolveAtMs - t) / 1000;
    ctx.fillStyle = '#260f19ed';
    ctx.fillRect(p.x - 21, p.y - 11, 42, 15);
    ctx.fillStyle = seconds < 2 ? '#ff8e8c' : '#ffdfae';
    ctx.fillText(seconds.toFixed(1) + 's', p.x, p.y);
    ctx.fillRect(
      p.x - 21,
      p.y + 4,
      42 * clamp(1 - (q.resolveAtMs - t) / Math.max(1, q.resolveAtMs - q.createdAtMs), 0, 1),
      2,
    );
  }
  ctx.restore();
};
