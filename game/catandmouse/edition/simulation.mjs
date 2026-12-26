import { DIFFICULTIES, ENEMIES, MAPS, SHOTS, STARTING_WAVES, STEP_MS, TOWERS, normalizeLoadout } from './battlefield.mjs';
import { DIRECTIONS, buildEnemyField, distanceSquared, findPath, interceptPoint, movingCircleHit, terrainHit, tileAt } from './navigation.mjs';
import { isWall } from './walls.mjs';
import { createHunt, HUNT_RULES } from './hunters.mjs';
import { createColony, TROOPS } from './settlements.mjs';
import { generateWorld, WORLD_VERSION } from './worlds.mjs';
import { createSight, journal } from './sight.mjs';
import { createFinds } from './exploration.mjs';
import { createClimbing } from './climbing.mjs';

export { DIFFICULTIES, ENEMIES, MAPS, SHOTS, STARTER_LOADOUT, STARTING_WAVES, STEP_MS, TOWERS, isCompleteLoadout, normalizeLoadout } from './battlefield.mjs';

const STEP_SECONDS = STEP_MS / 1000;
const WAVE_SIZES = Object.freeze([2, 5, 8, 12, 17, 24, 26]);
const STARTING_CAT_HEALTH = Object.freeze({ 1: 1, 5: 1.65, 10: 2.45 });
const OPENING_CHEESE = 10;
const MAP_CHEESE_REFILL_INTERVAL = 5000;
const MAP_CHEESE_REFILL_COUNT = 2;
const PREPARATION_TIME = 30_000;
const EARLY_WAVE_INTERVALS = Object.freeze([45_000, 40_000, 35_000]);
const CAT_GROWTH_INTERVAL = 60_000;
const CAT_GROWTH_FACTOR = 1.06;
const CAT_MAX_HEALTH = Number.MAX_SAFE_INTEGER;
const CAT_RECOVERY_DELAY = 14_000;
const CAT_HEAL_INTERVAL = 10_000;
const CAT_OPENING_SPEED = 1.15;
const CAT_SPEED_RAMP_TIME = 150_000;
const CAT_CHASE_RANGE = 7.1;
const CAT_CHASE_STEPS = 8;
const EMPTY_STRUCTURES = new Map();
const CAT_SKILL_UNLOCKS = Object.freeze({
  pounce: { wave: 6, time: 180_000 },
  'tail-sweep': { wave: 8, time: 240_000 },
  'cat-charge': { wave: 10, time: 300_000 },
});
const RANKED_CAT_HP = 288;
const CAT_TEAM_HP = 110;
const MAX_PROJECTILES = 150;
const MAX_ENEMIES = 75;
const MAX_ALLIES = 36;
// Great Hunt producers share a budget per mouse, including reinforcements
// from newly built structures. Classic and ranked keep their original limits.
const RECRUIT_INTERVAL = 4000;
const TROOPS_PER_MOUSE = [0, 6, 5, 4, 4];
const MAX_EVENTS = 128;
const BUILD_RANGE = 6;
const NONE = Object.freeze({ ok: true });
const MELEE_MOVES = {
  rat: 'rat-bite', runner: 'rat-bite', stink: 'rat-bite', ox: 'ram', vulture: 'talon',
  king: 'king-bash', sapper: 'rat-bite', mender: 'rat-bite', cat: 'claw',
};
const SPECIAL_MOVES = {
  pounce: { windup: 760, radius: 1.5, range: 4.8, interval: 6300, damage: 22 },
  'powder-blast': { windup: 850, radius: 1.7, range: 5.35, interval: 5150, damage: 12 },
  mend: { windup: 725, radius: 2.4, range: 3.3, interval: 4900, heal: 10 },
  'tail-sweep': { windup: 1050, radius: 2.6, range: 2.25, interval: 5450, damage: 16 },
  'cat-charge': { windup: 1050, radius: 0.95, range: 7.1, interval: 7500, damage: 12, duration: 450 },
};

// Hunt attacks lock a landing point before the warning appears. Changing
// course after the warning still works, running straight down a hall doesn't.
const HUNT_MOVES = {
  ...SPECIAL_MOVES,
  pounce: { windup: 600, radius: 1.6, range: 6.8, interval: 5200, damage: 21 },
  'tail-sweep': { windup: 850, radius: 2.6, range: 2.25, interval: 5900, damage: 16 },
  'cat-charge': { windup: 800, radius: 1, range: 9.5, interval: 7700, damage: 24, duration: 350 },
};

const refuse = code => ({ ok: false, code });
const position = entity => ({ x: entity.x, y: entity.y });
const isAlive = entity => entity.hp > 0;

function createRandom(seed) {
  let state = 2166136261;
  for (const char of String(seed)) state = Math.imul(state ^ char.charCodeAt(0), 16777619) >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

function setFacing(entity, target) {
  const dx = target.x - entity.x;
  const dy = target.y - entity.y;
  if (dx || dy) entity.facing = Math.atan2(dy, dx);
}

function moveEntity(entity, dx, dy, passable) {
  const startX = entity.x;
  const startY = entity.y;
  if (dx && passable(startX + dx, startY)) entity.x += dx;
  if (dy && passable(entity.x, startY + dy)) entity.y += dy;
  entity.vx = (entity.x - startX) / STEP_SECONDS;
  entity.vy = (entity.y - startY) / STEP_SECONDS;
  if (entity.vx || entity.vy) entity.facing = Math.atan2(entity.vy, entity.vx);
}

function approach(entity, destination, speed, passable) {
  const dx = destination.x - entity.x;
  const dy = destination.y - entity.y;
  const distance = Math.hypot(dx, dy);
  const fraction = distance ? Math.min(1, speed * STEP_SECONDS / distance) : 0;
  moveEntity(entity, dx * fraction, dy * fraction, passable);
}

function bestWithin(origin, candidates, range, score, accepts = isAlive) {
  const limit = range ** 2;
  let bestScore = Infinity;
  let best = null;
  for (const candidate of candidates) {
    const distance = distanceSquared(origin, candidate);
    if (distance > limit || !accepts(candidate)) continue;
    const value = score ? score(candidate, distance) : distance;
    if (value >= bestScore) continue;
    bestScore = value;
    best = candidate;
  }
  return best;
}

function buildPositionError(map, actor, x, y) {
  if (!Number.isInteger(x) || !Number.isInteger(y)
    || x <= 0 || x >= map.size - 1 || y <= 0 || y >= map.size - 1) return 'invalid-cell';
  if (distanceSquared(actor, { x, y }) > BUILD_RANGE ** 2) return 'out-of-reach';
  return null;
}

function structurePlacementError(map, actor, type, x, y, structures, occupants) {
  const tile = tileAt(map, x, y);
  if (tile === '#' || tile === '~') return 'blocked';
  const spot = { x, y };
  if (map.spawns.some(spawn => distanceSquared(spawn, spot) < 4)
    || map.playerSpawns.some(spawn => distanceSquared(spawn, spot) === 0)) return 'spawn-protected';
  if (structures.some(structure => structure.x === x && structure.y === y)
    || bestWithin(spot, occupants, 0.72)) return 'occupied';
  if (actor.cheese < TOWERS[type].cost) return 'not-enough-cheese';
  return null;
}

export function getPlacementError(state, playerId, type, x, y) {
  const map = MAPS[state?.mapId]?.theme ? generateWorld(state.mapId,state.seed) : MAPS[state?.mapId];
  const actor = state?.players.find(player => player.id === playerId);
  if (!map || !actor) return 'invalid-command';
  if (state.status !== 'active') return 'match-ended';
  if (!actor.hp) return 'mouse-caught';
  if(state.finds?.some(s=>s.x===x&&s.y===y))return 'occupied';
  return buildPositionError(map, actor, x, y)
    ?? (!actor.loadout.includes(type) ? 'invalid-slot' : structurePlacementError(map, actor, type, x, y,
      state.structures, [...state.players, ...state.enemies, ...state.allies]));
}

function publicEntity(entity) {
  const {
    path, destination, inputX, inputY, previousX, previousY, aiCell, nextAttackAt,
    targetId, producerId, expiresAt, shieldUntil, attackTarget, specialTimes, spawn,
    damage, splash, bonusUntil, bornTick, laneOffsetX, laneOffsetY, charge, abilityFxAt, staggerReadyAt,
    damageScale, nextHealAt, spawnWave,
    ...publicFields
  } = entity;
  return entity.loadout ? { ...publicFields, loadout: entity.loadout.slice() } : publicFields;
}

export function createSimulation({ matchId, mapId = 'flour-mill', difficulty = 'normal', startingWave = 1, ranked = false, players, seed = matchId } = {}) {
  if (typeof matchId !== 'string' || !matchId.length) throw new TypeError('A match ID is required.');
  if (!Object.hasOwn(MAPS, mapId)) throw new RangeError('Unknown battlefield.');
  if (!Object.hasOwn(DIFFICULTIES, difficulty)) throw new RangeError('Unknown difficulty.');
  if (!STARTING_WAVES.includes(startingWave)) throw new TypeError('Choose starting wave 1, 5, or 10.');
  if (typeof ranked !== 'boolean' || (ranked && startingWave !== 1)) throw new TypeError('Ranked matches start at wave 1.');
  if (!Array.isArray(players) || players.length < 1 || players.length > 4
    || players.some(player => !player || typeof player.id !== 'string' || !player.id.length)
    || new Set(players.map(player => player.id)).size !== players.length) {
    throw new TypeError('One to four unique players are required.');
  }

  if (ranked && mapId !== 'flour-mill') throw new RangeError('Ranked uses the classic mill.');
  const map = MAPS[mapId].theme ? generateWorld(mapId,seed) : MAPS[mapId];
  const hunt = !!map.rooms;
  const moves = hunt ? HUNT_MOVES : SPECIAL_MOVES;
  const huntRules = HUNT_RULES[difficulty];
  if (!hunt && difficulty==='apocalypse') throw new RangeError('Choose a hunt map for Apocalypse.');
  const sight = hunt && createSight(map);
  const finds = hunt ? createFinds(map) : null;
  const rules = DIFFICULTIES[difficulty];
  if (players.some(({ id }) => /^(?:structure|enemy|ally|shot|cheese)-\d+$/.test(id))) {
    throw new TypeError('A player ID conflicts with a battlefield entity.');
  }
  const random = createRandom(seed);
  const cheeseRandom = createRandom(`${seed}:map-cheese`);
  const actors = new Map();
  const team = new Map(players.map(({ id, name, loadout }, index) => {
    const spawn = map.playerSpawns[index];
    const actor = {
      id, name: String(name || `Mouse ${index + 1}`), color: index,
      ...spawn, spawn, facing: -Math.PI / 2, vx: 0, vy: 0, inputX: 0, inputY: 0,
      maxHp: 62, hp: 62, cheese: ranked ? rules.rankedOpeningCheese : OPENING_CHEESE,
      loadout: normalizeLoadout(!hunt && Array.isArray(loadout) ? loadout.map(id=>TOWERS[id]?.hunt ? null : id) : loadout),
      ...(hunt && { sneak:false, running:false, noiseUntil:0, detection:'hidden',
        stamina:100, exhausted:false, sprinting:false, concealed:false, stillSince:0,
        troopLimit:TROOPS_PER_MOUSE[players.length], nextRecruitAt:0 }),
      reviveAt: 0, lastHitAt: -1000000, path: [], destination: null,
    };
    return [id, actor];
  }));
  const structures = new Map();
  const enemies = new Map();
  const allies = new Map();
  const projectiles = new Map();
  const pickups = new Map();
  const events = [];
  const pendingSpawns = [];
  const log = hunt && journal(map,actors,team);
  let nextEventId = 1;
  let nextEntityId = 1;
  let tick = 0;
  let time = 0;
  let status = 'active';
  let resultAt = null;
  let wave = startingWave - 1;
  let nextWaveAt = ranked ? 12_500 : PREPARATION_TIME;
  let nextMapCheeseAt = MAP_CHEESE_REFILL_INTERVAL;
  let field = null;
  const patrolRoutes = buildEnemyField(map, map.playerSpawns, EMPTY_STRUCTURES);
  let rankedMouseCells;
  let rankedMouseRoutes;

  function event(type, source, fields) {
    if(hunt) log.record(type,source,fields||{});
    events.push({ id: nextEventId++, type, tick, time, x: source.x, y: source.y, ...fields });
    if (events.length > MAX_EVENTS) events.shift();
  }

  function cellAt(x, y) {
    return Math.round(y) * map.size + Math.round(x);
  }

  const climbing = hunt && createClimbing((x,y)=>structures.get(cellAt(x,y)));
  function passable(x, y, ownerId) {
    const tile = tileAt(map, x, y);
    if (tile === '#' || tile === '~') return false;
    const structure = structures.get(cellAt(x, y));
    return !structure || (hunt ? team.has(ownerId) : structure.ownerId===ownerId);
  }

  function setMovement(actor, action) {
    if (Number.isFinite(action.dx) && Number.isFinite(action.dy)) {
      if (Math.abs(action.dx) > 1 || Math.abs(action.dy) > 1) return refuse('invalid-movement');
      const length = Math.max(1, Math.hypot(action.dx, action.dy));
      actor.inputX = action.dx / length;
      actor.inputY = action.dy / length;
      actor.destination = null;
      actor.path = [];
      return NONE;
    }
    if (!Number.isFinite(action.x) || !Number.isFinite(action.y)) return refuse('invalid-movement');
    const destination = { x: Math.round(action.x), y: Math.round(action.y) };
    const walkable = (x, y) => passable(x, y, actor.id);
    if (!walkable(destination.x, destination.y)) return refuse('blocked');
    const route = findPath(hunt ? climbing.destination(actor) : actor, destination, map.size, walkable);
    if (!route) return refuse('unreachable');
    actor.inputX = 0;
    actor.inputY = 0;
    actor.destination = destination;
    actor.path = route.length ? route : [destination];
    return NONE;
  }

  function build(actor, action) {
    if (!Number.isInteger(action.slot) || action.slot < 0 || action.slot >= actor.loadout.length) return refuse('invalid-slot');
    const type = actor.loadout[action.slot];
    const def = TOWERS[type];
    const hasAxis = isWall(type);
    const axis = action.axis === undefined ? 'x' : action.axis;
    if (hasAxis && axis !== 'x' && axis !== 'y') return refuse('invalid-axis');
    const error = structurePlacementError(map, actor, type, action.x, action.y, [...structures.values()], actors.values());
    if (error) return refuse(error);

    const { x, y } = action;
    if(hunt&&finds.remaining().some(s=>s.x===x&&s.y===y))return refuse('occupied');
    actor.cheese -= def.cost;
    if(hunt) actor.noiseUntil=time+2800;
    const structure = {
      id: `structure-${nextEntityId++}`, ownerId: actor.id, type, x, y,
      hp: def.hp, maxHp: def.hp, builtAt: time, readyAt: time + 700,
      shield: 0, shieldUntil: 0, branch: null, aimX: null, aimY: null, facing: 0,
      nextAttackAt: time + 700, lastAttackAt: -1000000, lastHitAt: -1000000,
      bonusUntil: 0, disabledUntil: 0, windupUntil: 0, targetId: null,
    };
    if (hasAxis) structure.axis = axis;
    if (hunt && hasAxis) {
      const nest = director.nests.find(p => distanceSquared(p,structure) <= 9 && clearTerrain(p,structure));
      if (nest && nest.readyAt <= time) {
        nest.blockedUntil = time + 16000;
        nest.readyAt = time + 44000;
        event('sealed',nest,{entityId:actor.id,until:nest.blockedUntil});
      }
    }
    structures.set(cellAt(x, y), structure);
    actors.set(structure.id, structure);
    field = null;
    event('build', structure, { entityId: structure.id, ownerId: actor.id, kind: type, readyAt: structure.readyAt });
    return { ok: true, id: structure.id };
  }

  function upgrade(actor, action) {
    const structure = structures.get(cellAt(action.x, action.y));
    if (!structure || structure.ownerId !== actor.id) return refuse('not-your-structure');
    const choices = TOWERS[structure.type].upgrades;
    if (!choices || typeof action.branch !== 'string' || !Object.hasOwn(choices, action.branch)) return refuse('invalid-upgrade');
    if (structure.branch) return refuse('already-upgraded');
    if (structure.readyAt > time) return refuse('under-construction');
    const branch = choices[action.branch];
    if (actor.cheese < branch.cost) return refuse('not-enough-cheese');
    actor.cheese -= branch.cost;
    structure.branch = action.branch;
    event('upgrade', structure, { entityId: structure.id, ownerId: actor.id, branch: action.branch });
    return NONE;
  }

  // Push toward the gap while sneaking, or tap its entry as the final
  // waypoint. Crossing a hole on a longer path must never divert the mouse.
  function squeeze(actor, waypoint) {
    if (!actor.sneak || actor.climbHeight || (actor.squeezeUntil ?? -350) + 350 > time) return;
    const hole = map.holeAt(actor.x,actor.y);
    if (!hole || !passable(hole.tx,hole.ty)) return;
    const push = actor.inputX*(hole.tx-hole.x) + actor.inputY*(hole.ty-hole.y);
    const tapped = waypoint && actor.path.length===1 && waypoint.x===hole.x && waypoint.y===hole.y;
    if (!tapped && push <= 0) return;
    climbing.reset(actor);
    Object.assign(actor,{x:hole.tx,y:hole.ty,previousX:hole.tx,previousY:hole.ty,
      path:[],destination:null,vx:0,vy:0,squeezeUntil:time+300,stillSince:time});
    event('depart',hole,{entityId:actor.id,kind:'squeeze'});
    return true;
  }

  function command(playerId, action) {
    const actor = team.get(playerId);
    if (!actor || !action || typeof action !== 'object') return refuse('invalid-command');
    if (status !== 'active') return refuse('match-ended');
    if (!actor.hp) return refuse('mouse-caught');
    if(hunt && ['order','dismantle','repair','use','train'].includes(action.type)) {
      const result = colony.command(actor,action);
      if (result.ok && action.type === 'use') climbing.reset(actor);
      return result;
    }
    if(hunt && action.type==='pace'){
      actor.sneak=action.mode==='sneak';
      actor.running=action.mode==='run';
      return NONE;
    }
    if (action.type === 'move') return setMovement(actor, action);
    if (action.type !== 'build' && action.type !== 'upgrade') return refuse('invalid-command');
    const error = buildPositionError(map, actor, action.x, action.y);
    if (error) return refuse(error);
    return action.type === 'build' ? build(actor, action) : upgrade(actor, action);
  }

  function putCheese(x, y, value, lifespan = 48000) {
    if (Number.isFinite(lifespan) && pickups.size >= (hunt ? map.cheese.length+70 : 90)) return;
    const pickup = { id: `cheese-${nextEntityId++}`, x, y, value, expiresAt: time + lifespan };
    pickups.set(pickup.id, pickup);
  }

  function refillMapCheese() {
    if (time < nextMapCheeseAt) return;
    nextMapCheeseAt += MAP_CHEESE_REFILL_INTERVAL;
    const occupied = new Set();
    let mapCheese = 0;
    for (const pickup of pickups.values()) {
      occupied.add(cellAt(pickup.x, pickup.y));
      if (pickup.expiresAt === Infinity) mapCheese++;
    }
    const refill = Math.min(MAP_CHEESE_REFILL_COUNT, map.cheese.length - mapCheese);
    if (refill <= 0) return;
    const free = [...map.cheese, ...map.cheeseRefills].filter(spot => passable(spot.x, spot.y)
      && !occupied.has(cellAt(spot.x, spot.y)) && !bestWithin(spot, team.values(), 2));
    for (let index = 0; index < refill && free.length; index++) {
      const [spot] = free.splice(Math.floor(cheeseRandom() * free.length), 1);
      putCheese(spot.x, spot.y, spot.value ?? 3, Infinity);
    }
  }

  function advancePlayers() {
    for (const actor of team.values()) {
      actor.previousX = actor.x;
      actor.previousY = actor.y;
      const walkable = (x, y) => passable(x, y, actor.id);
      if (!actor.hp) {
        if (actor.reviveAt <= time) {
          const safe = walkable(actor.spawn.x, actor.spawn.y) ? actor.spawn
            : map.playerSpawns.find(({ x, y }) => walkable(x, y)) ?? actor.spawn;
          Object.assign(actor, safe, { previousX: safe.x, previousY: safe.y, hp: actor.maxHp, reviveAt: 0 });
          event('revive', actor, { entityId: actor.id });
        }
        continue;
      }
      if (hunt) {
        actor.concealed = actor.sprinting = false;
        if (climbing.tick(actor,time,STEP_SECONDS)) continue;
        if (actor.squeezeUntil > time) { actor.vx=actor.vy=0; continue; }
      }
      if (actor.path.length && !walkable(actor.path[0].x, actor.path[0].y)) {
        actor.path = findPath(actor, actor.destination, map.size, walkable) ?? [];
      }
      const waypoint = actor.path[0];
      const sprint = hunt && actor.running && !actor.exhausted && actor.stamina > 0;
      const pace = actor.sneak ? 2.45 : sprint ? 6.3 : 4.1;
      const speed = hunt && map.surface(actor.x,actor.y)==='water' ? pace * .72 : pace;
      if (waypoint) {
        approach(actor, waypoint, speed, walkable);
      } else {
        moveEntity(actor, actor.inputX * speed * STEP_SECONDS, actor.inputY * speed * STEP_SECONDS, walkable);
      }
      if (hunt) {
        climbing.cross(actor,time);
        const moving = !!(actor.vx || actor.vy);
        if (squeeze(actor,waypoint)) continue;
        actor.sprinting = sprint && moving;
        actor.stamina = Math.max(0,Math.min(100, actor.stamina + (actor.sprinting ? -1.25 : moving ? .58 : 1)));
        if (!actor.stamina) actor.exhausted = true;
        if (actor.stamina >= 32) actor.exhausted = false;
        const {x,y} = actor;
        // Stopping in cover is enough. Walking beside a wall softens
        // footsteps, but sprinting or crossing a loose board gives you away.
        if (moving || actor.climbHeight) actor.stillSince = time;
        actor.byWall = map.wallAt(x,y);
        actor.shaded = map.coverAt(x,y) || director.protectedBy(actor,'canopy',5)
          || director.protectedBy(actor,'storage',1.6);
        actor.concealed = actor.shaded && !moving && !actor.climbHeight && actor.noiseUntil <= time
          && time-actor.stillSince >= 350;
        if (!actor.sneak && map.creaksAt(x,y) && cellAt(x,y)!==cellAt(actor.previousX,actor.previousY)) {
          actor.creakUntil = time + 500;
          event('creak',actor,{entityId:actor.id});
        }
      }
      if (waypoint && distanceSquared(actor,waypoint) < .000001) actor.path.shift();
      for (const pickup of pickups.values()) {
        if (distanceSquared(actor, pickup) > 0.64) continue;
        actor.cheese += pickup.value;
        if (hunt) actor.rustleUntil = time + 450;
        pickups.delete(pickup.id);
        event('collect', pickup, { entityId: actor.id, pickupId: pickup.id, value: pickup.value });
      }
    }
  }

  for (const actor of team.values()) actors.set(actor.id, actor);
  for (const cheese of map.cheese) putCheese(cheese.x, cheese.y, cheese.value ?? 3, Infinity);
  let cat = ranked ? null : spawnEnemy('cat', Math.floor(random() * map.spawns.length), wave);

  const director = hunt ? createHunt({ map, difficulty, structures, team, allies, enemies, event, random }) : null;
  let nestOrigin;
  const roar = { windup: 950, range: 5.5, radius: 5.5, interval: 12000 };

  function beginWave() {
    wave++;
    // A wave lasts longer than its scheduled arrivals. Drop any arrivals still queued at the live enemy cap.
    if (!ranked) pendingSpawns.length = 0;
    const schedule = (type, delay, lane, role, group) => pendingSpawns.push({ time: time + delay, type, lane, wave, role, group });
    const soloCount = WAVE_SIZES[wave - 1] ?? (WAVE_SIZES.at(-1) + (wave - WAVE_SIZES.length) * 2);
    const count = Math.min(48, soloCount + (team.size - 1) * (1 + Math.floor(wave / 2))
      + Math.floor(rules.waveBonus * (wave - 1) / 6));
    let firstLane = Math.floor(random() * map.spawns.length);
    if (hunt) {
      // Leave the cap intact but rotate out stale, unseen roaming parties.
      // Without turnover a hidden player could permanently stop new waves.
      for (const e of enemies.values()) {
        if (enemies.size < MAX_ENEMIES - 12) break;
        if (e === cat || e.intent !== 'roaming' || e.spawnedAt > time - 90000 || e.lastHitAt > time - 20000
          || bestWithin(e, team.values(), 28) || bestWithin(e, structures.values(), 25) || bestWithin(e, allies.values(), 20)) continue;
        enemies.delete(e.id);
        actors.delete(e.id);
      }
      const active = Math.min(map.spawns.length, huntRules.nests + Math.floor((wave - 1) / 3));
      const rally = director.rally;
      nestOrigin ??= firstLane;
      firstLane = rally >= 0 ? rally : nestOrigin;
      director.scheduleHorde(wave, count, firstLane, map.spawns.length, schedule, rally >= 0, active);
    } else {
      for (let index = 0; index < count; index++) {
        const type = wave >= 3 && index % 5 === 4 ? 'runner' : 'rat';
        schedule(type, 550 * Math.floor(index / 3), (firstLane + index) % map.spawns.length);
      }
      const specials = [[2, 'stink'], [3, 'vulture'], [4, 'ox'], [5, 'king'], [6, 'stink'], [7, 'ox']];
      for (const [minimum, type] of specials) {
        if (wave < minimum) continue;
        schedule(type, minimum * 650, (minimum + firstLane) % map.spawns.length);
      }
      if (wave >= 6) {
        const groups = rules.catSweep ? 2 : 1;
        for (let group = 0; group < groups; group++) {
          const lane = (firstLane + group * 2 + 1) % map.spawns.length;
          schedule('sapper', 3550 + group * 2000, lane);
          schedule('mender', 4650 + group * 2000, lane);
        }
      }
    }
    const finalRankedWave = ranked && wave === WAVE_SIZES.length;
    if (finalRankedWave) schedule('cat', 3400, firstLane);
    pendingSpawns.sort((a, b) => a.time - b.time);
    const interval = hunt ? Math.max(17500, 32000 - wave * 420 - huntRules.coordination * 480)
      : ranked ? (wave < 3 ? 27_000 : 30_000) : EARLY_WAVE_INTERVALS[wave - 1] ?? 30_000;
    nextWaveAt = finalRankedWave ? null : time + interval;
    for (const mouse of team.values()) mouse.cheese += Math.min(14, 2 + Math.floor(wave / 2));
    const countByEntrance = Object.fromEntries(map.spawns.map((spawn, lane) =>
      [spawn.id, pendingSpawns.filter(entry => entry.lane === lane).length],
    ));
    event('wave', map.spawns[firstLane], { wave, count: pendingSpawns.length, nextWaveAt, countByEntrance });
  }

  function spawnEnemy(type, lane, spawnWave) {
    const entrance = map.spawns[lane];
    const { x, y } = entrance;
    const def = ENEMIES[type];
    const boss = type === 'cat';
    const teamBonus = CAT_TEAM_HP * (team.size - 1);
    const catHp = ranked ? RANKED_CAT_HP + teamBonus
      : (def.hp + teamBonus) * STARTING_CAT_HEALTH[startingWave] * rules.catHpMultiplier;
    const waveHp = boss ? 0 : def.hp * (1 + (hunt ? Math.log(spawnWave) * .38 : (spawnWave - 1) * .16));
    const hp = Math.round(rules.health * (boss ? catHp * (hunt ? HUNT_RULES[difficulty].hp : 1) : waveHp));
    const laneOffsetX = (random() - 0.5) * 0.72;
    const laneOffsetY = (random() - 0.5) * 0.72;
    const enemy = {
      id: `enemy-${nextEntityId++}`, type, x: x + laneOffsetX, y: y + laneOffsetY, laneOffsetX, laneOffsetY,
      hp, maxHp: hp, vx: 0, vy: 0, facing: 0,
      spawnedAt: time, lastAttackAt: -1000000, lastHitAt: -1000000, nextAttackAt: 0,
      windupUntil: 0, slowUntil: 0, trapUntil: 0,
      damageScale: boss ? (hunt ? huntRules.power : 1) : 1 + (hunt ? Math.log1p(spawnWave - 1) * .25 : (spawnWave - 1) * 0.10),
      spawnWave,
      specialTimes: boss ? { pounce: time - 3200 } : {},
      attackTarget: null, attackKind: null, lastAttackKind: null, aiCell: null,
    };
    enemies.set(enemy.id, enemy);
    actors.set(enemy.id, enemy);
    event('spawn', enemy, { entityId: enemy.id, kind: type, entrance: entrance.id });
    return enemy;
  }

  function nestState(nest, lane) {
    const next = pendingSpawns.find(p => p.lane === lane);
    const eta = next ? Math.max(0, next.time - time) : Infinity;
    const phase = nest.blockedUntil > time ? 'blocked' : time - nest.released < 600 ? 'releasing'
      : eta <= 1250 ? 'active' : eta <= 3000 ? 'stirring' : time - nest.released < 4900 ? 'exhausted' : 'dormant';
    return { id:nest.id, x:nest.x, y:nest.y, phase, blockedUntil:nest.blockedUntil, readyAt:nest.readyAt };
  }
  function spawnEnemies() {
    if (nextWaveAt !== null && time >= nextWaveAt) beginWave();
    if (hunt) {
      // Delay a blocked lane independently. Re-open with a fresh warning
      // and stagger arrivals even if the population cap was just released.
      for (const [lane,nest] of director.nests.entries()) {
        const entry = pendingSpawns.find(p => p.lane === lane);
        if (!entry) continue;
        if (nest.blockedUntil > time || bestWithin(nest,team.values(),3.5)) {
          entry.time = Math.max(entry.time, time + 3050);
          continue;
        }
        if (entry.time > time || enemies.size >= MAX_ENEMIES || time - nest.released < 300) continue;
        pendingSpawns.splice(pendingSpawns.indexOf(entry),1);
        const enemy = spawnEnemy(entry.type, lane, entry.wave);
        nest.released = time;
        Object.assign(enemy,{ role:entry.role, group:entry.group, squad:entry.wave+'/'+entry.group,
          entrance:nest.id, emergingUntil:time+450 });
      }
      return;
    }
    while (pendingSpawns.length && pendingSpawns[0].time <= time && enemies.size < MAX_ENEMIES) {
      const { type, lane, wave: spawnWave } = pendingSpawns.shift();
      const enemy = spawnEnemy(type, lane, spawnWave);
      if (type === 'cat') cat = enemy;
    }
  }

  function damage(target, amount, source, kind) {
    if (!target.hp || amount <= 0) return;
    const absorption = Math.min(target.shield || 0, amount);
    if (absorption) {
      target.shield -= absorption;
      if (!target.shield) {
        target.shieldUntil = time + 2400;
        event('shield-break', target, { entityId: target.id, sourceId: source.id });
      }
    }
    target.hp = Math.max(0, target.hp - (amount - absorption));
    target.lastHitAt = time;
    event('damage', target, { entityId: target.id, sourceId: source.id, value: amount - absorption, shield: absorption, kind });
    if (target.hp > 0) return;
    event('defeat', target, { entityId: target.id, sourceId: source.id, kind: target.type || 'mouse' });
    if (team.has(target.id)) {
      if (hunt) climbing.reset(target);
      Object.assign(target, {
        inputX: 0, inputY: 0, vx: 0, vy: 0, reviveAt: time + 9500, path: [], destination: null,
      });
      return;
    }
    if (enemies.delete(target.id) && ENEMIES[target.type].cheese > 0) {
      putCheese(target.x, target.y, ENEMIES[target.type].cheese);
    }
    if (structures.get(cellAt(target.x, target.y)) === target) {
      director?.blast(target);
      structures.delete(cellAt(target.x, target.y));
      field = null;
      event('destroy', target, { entityId: target.id, kind: target.type });
    }
    if (hunt && allies.has(target.id)) {
      const owner = team.get(target.ownerId);
      owner.nextRecruitAt = Math.max(owner.nextRecruitAt, time + 2000);
    }
    allies.delete(target.id);
    actors.delete(target.id);
  }

  function healEnemy(enemy, amount, kind, sourceId) {
    if (!enemy.hp || enemy.hp >= enemy.maxHp || (enemy.nextHealAt ?? 0) > time) return;
    const healed = Math.min(amount, enemy.maxHp - enemy.hp);
    enemy.hp += healed;
    if (enemy.type === 'cat') enemy.nextHealAt = time + CAT_HEAL_INTERVAL;
    event('heal', enemy, { kind, entityId: enemy.id, sourceId, value: healed });
  }

  function advanceCatHealth() {
    if (!cat.hp) return;
    if (time % CAT_GROWTH_INTERVAL === 0 && cat.maxHp < CAT_MAX_HEALTH) {
      const growth = hunt ? 1 + .052 / (1 + (time / 540000) ** 2) : CAT_GROWTH_FACTOR;
      const maxHp = Math.min(CAT_MAX_HEALTH, Math.ceil(cat.maxHp * growth));
      cat.hp = Math.max(1, Math.floor(cat.hp * maxHp / cat.maxHp));
      event('cat-growth', cat, { kind: 'cat-growth', entityId: cat.id, value: maxHp - cat.maxHp, maxHp });
      cat.maxHp = maxHp;
    }
    if (time - cat.lastHitAt >= CAT_RECOVERY_DELAY) {
      const amount = hunt ? Math.ceil(cat.maxHp*.006) : Math.min(8, Math.ceil(cat.maxHp * 0.0125));
      healEnemy(cat, amount, 'cat-recover', cat.id);
    }
  }

  function staggerCat(cat, duration) {
    if (time < (cat.staggerReadyAt ?? 0)) return;
    cat.trapUntil = time + duration;
    cat.staggerReadyAt = cat.trapUntil + (hunt ? 3300 : 1400);
  }

  const clearPath = (origin, target) =>
    terrainHit(map, origin.x, origin.y, target.x, target.y, (x, y) => !passable(x, y)) === null;
  const clearPathToStructure = (origin, target) =>
    terrainHit(map, origin.x, origin.y, target.x, target.y,
      (x, y) => (x !== target.x || y !== target.y) && !passable(x, y)) === null;
  const clearTerrain = (origin, target) => terrainHit(map, origin.x, origin.y, target.x, target.y) === null;

  function attackFields(entity, kind, targetId = entity.attackTarget) {
    return {
      entityId: entity.id, kind, targetId,
      targetX: entity.attackX, targetY: entity.attackY, radius: entity.attackRadius,
    };
  }

  function armAttack(entity, kind, target, duration, radius = 0) {
    Object.assign(entity, {
      attackKind: kind, attackTarget: target.id ?? null,
      attackX: target.x, attackY: target.y, attackRadius: radius,
      windupUntil: time + duration,
    });
    setFacing(entity, target);
    event('windup', entity, { ...attackFields(entity, kind), until: entity.windupUntil, duration });
  }

  function clearAttack(entity) {
    entity.windupUntil = 0;
    entity.attackKind = null;
    entity.attackTarget = null;
  }

  function trackAttack(entity, target) {
    entity.attackX = target.x;
    entity.attackY = target.y;
    setFacing(entity, target);
  }

  function startSpecial(enemy, kind, target) {
    const def = kind === 'roar' ? roar : moves[kind];
    if (!target || time - (enemy.specialTimes[kind] ?? -Infinity) < def.interval * (enemy.enraged ? .75 : 1)) return false;
    enemy.specialTimes[kind] = time;
    armAttack(enemy, kind, target, def.windup, def.radius);
    return true;
  }

  function chaseMouse(enemy) {
    let chase = null;
    let nearestDistance = CAT_CHASE_RANGE ** 2;
    for (const mouse of team.values()) {
      const distance = distanceSquared(enemy, mouse);
      if (!mouse.hp || distance > nearestDistance) continue;
      const direct = clearPath(enemy, mouse);
      const goal = { x: Math.round(mouse.x), y: Math.round(mouse.y) };
      const route = direct ? [] : findPath(enemy, goal, map.size, passable, CAT_CHASE_STEPS);
      if (route === null) continue;
      chase = { mouse, direct, waypoint: route[0] ?? mouse };
      nearestDistance = distance;
    }
    return chase;
  }

  function siegeTarget(routes, occupiedCell) {
    let cell = occupiedCell;
    while (routes[cell] >= 0 && routes[cell] !== cell) cell = routes[cell];
    return structures.get(cell);
  }

  function catSkillUnlocked(kind) {
    const unlock = CAT_SKILL_UNLOCKS[kind];
    if (hunt) {
      if (difficulty === 'easy') return kind === 'pounce' && (wave >= 2 || cat.enraged);
      if (kind === 'pounce' || cat.enraged) return true;
      if (kind === 'tail-sweep') return wave >= 1 || huntRules.coordination >= 5;
      return wave >= 3 || huntRules.coordination >= 5;
    }
    return ranked || (wave >= unlock.wave && time >= unlock.time);
  }

  function aimCatStrike(enemy, mouse, kind) {
    const def = moves[kind];
    const lead = (def.windup + (def.duration || 0)) / 1000;
    const x = mouse.x + mouse.vx * lead, y = mouse.y + mouse.vy * lead;
    const aim = { x, y };
    // If the projected landing is behind a corner aim at the last open
    // position, never through a wall. Close distance before committing.
    const end = clearPath(mouse,aim) && clearPath(enemy,aim) ? aim : mouse;
    if (distanceSquared(end,enemy) > def.range ** 2) return false;
    return startSpecial(enemy,kind,{ id:mouse.id, x:end.x, y:end.y });
  }

  function chooseSpecial(enemy, visibleMouse, targetStructure) {
    if (time < enemy.nextAttackAt) return false;
    if (enemy.type === 'cat') {
      if (hunt) {
        const sweep = moves['tail-sweep'];
        // The existing warning gives a tightly packed company time to retreat.
        if (allies.size >= 2 && catSkillUnlocked('tail-sweep')) {
          let nearby = 0;
          for (const ally of allies.values()) {
            if (!ally.hp || ally.order === 'hide' || distanceSquared(enemy,ally) > sweep.range ** 2
              || !clearTerrain(enemy,ally)) continue;
            if (++nearby === 2) {
              if (startSpecial(enemy,'tail-sweep',position(enemy))) return true;
              break;
            }
          }
        }
        if (visibleMouse) {
          const d = distanceSquared(enemy,visibleMouse);
          if (d <= sweep.range**2 && catSkillUnlocked('tail-sweep')
            && startSpecial(enemy,'tail-sweep',position(enemy))) return true;
          if (d > 1.2**2 && d <= moves.pounce.range**2 && catSkillUnlocked('pounce')
            && aimCatStrike(enemy,visibleMouse,'pounce')) return true;
          if (d >= 2.45**2 && catSkillUnlocked('cat-charge')
            && aimCatStrike(enemy,visibleMouse,'cat-charge')) return true;
          return false;
        }
        if (targetStructure && distanceSquared(enemy,targetStructure) <= sweep.range**2
          && catSkillUnlocked('tail-sweep')
          && bestWithin(enemy,structures.values(),sweep.radius,null,b=>b!==targetStructure && clearTerrain(enemy,b))
          && startSpecial(enemy,'tail-sweep',position(enemy))) return true;
        return bestWithin(enemy, allies.values(), roar.range, null, ally => ally.hp && clearTerrain(enemy, ally))
          && startSpecial(enemy, 'roar', position(enemy));
      }
      const charge = SPECIAL_MOVES['cat-charge'];
      const sweep = SPECIAL_MOVES['tail-sweep'];
      if (!visibleMouse) return false;
      const distance = distanceSquared(enemy, visibleMouse);
      if (rules.catCharge && catSkillUnlocked('cat-charge') && distance >= 2.45 ** 2 && distance <= charge.range ** 2
        && startSpecial(enemy, 'cat-charge', visibleMouse)) return true;
      if (rules.catSweep && catSkillUnlocked('tail-sweep')
        && distance <= sweep.range ** 2 && startSpecial(enemy, 'tail-sweep', position(enemy))) return true;
      return catSkillUnlocked('pounce') && distance <= SPECIAL_MOVES.pounce.range ** 2
        && startSpecial(enemy, 'pounce', visibleMouse);
    }
    if (enemy.type === 'sapper') {
      const def = SPECIAL_MOVES['powder-blast'];
      return targetStructure && distanceSquared(enemy, targetStructure) <= def.range ** 2
        && clearPathToStructure(enemy, targetStructure) && startSpecial(enemy, 'powder-blast', targetStructure);
    }
    if (enemy.type === 'mender') {
      const def = SPECIAL_MOVES.mend;
      const target = bestWithin(enemy, enemies.values(), def.range,
        (rat, distance) => distance - Math.min(def.heal, rat.maxHp - rat.hp) * 0.75,
        rat => rat !== enemy && (!ranked || rat.type !== 'cat') && rat.hp <= rat.maxHp - 4
          && (rat.nextHealAt ?? 0) <= time && clearTerrain(enemy, rat));
      return startSpecial(enemy, 'mend', target);
    }
    return false;
  }

  function hurtArea(enemy, center, kind, def) {
    const targets = kind === 'powder-blast' ? structures.values()
      : [...team.values(), ...structures.values(), ...allies.values()];
    for (const target of targets) {
      if (distanceSquared(center, target) > def.radius ** 2 || !clearTerrain(center, target)) continue;
      damage(target, Math.ceil(def.damage * rules.damage * enemy.damageScale), enemy, kind);
      if (hunt && kind === 'tail-sweep' && target.hp && (team.has(target.id) || allies.has(target.id))) {
        const dist = Math.max(.01, Math.sqrt(distanceSquared(center, target)));
        const dx = (target.x - center.x) * .16 / dist, dy = (target.y - center.y) * .16 / dist;
        for (let i = 0; i < 8; i++) {
          if (!passable(target.x + dx, target.y + dy)) break;
          target.x += dx;
          target.y += dy;
        }
        if (team.has(target.id)) {
          target.path = []; target.destination = null;
          if (target.climbPhase) climbing.reset(target);
        }
      }
    }
  }

  function moveCharge(enemy) {
    const charge = enemy.charge;
    const def = moves['cat-charge'];
    const fraction = Math.min(1, (time - charge.startedAt) / def.duration);
    const nextX = charge.x + (charge.endX - charge.x) * fraction;
    const nextY = charge.y + (charge.endY - charge.y) * fraction;
    const dx = nextX - enemy.x;
    const dy = nextY - enemy.y;
    const blocked = terrainHit(map, enemy.x, enemy.y, nextX, nextY, (x, y) => !passable(x, y));
    const caught = enemy.trapUntil > time;
    const travel = caught ? 0 : blocked === null ? 1 : Math.max(0, blocked - 0.025 / Math.max(Math.hypot(dx, dy), 0.025));
    for (const target of [...team.values(), ...structures.values(), ...allies.values()]) {
      if (caught || !target.hp || charge.hits.has(target.id)) continue;
      const hit = movingCircleHit(enemy.x, enemy.y, dx * travel, dy * travel, target, def.radius);
      if (hit === null) continue;
      charge.hits.add(target.id);
      const scale = structures.get(cellAt(target.x, target.y)) === target ? 1 : 0.75;
      damage(target, Math.ceil(def.damage * scale * rules.damage * enemy.damageScale), enemy, 'cat-charge');
    }
    enemy.x += dx * travel;
    enemy.y += dy * travel;
    enemy.vx = dx * travel / STEP_SECONDS;
    enemy.vy = dy * travel / STEP_SECONDS;
    if (travel < 1 || fraction === 1) {
      if (hunt && blocked !== null) staggerCat(enemy, 1250);
      event('charge-end', enemy, { entityId: enemy.id, kind: 'cat-charge', radius: def.radius });
      enemy.charge = null;
      enemy.chargeUntil = 0;
      enemy.aiCell = null;
    }
  }

  function resolveSpecial(enemy, kind, def) {
    const target = { x: enemy.attackX, y: enemy.attackY };
    const fields = { ...attackFields(enemy, kind), duration: def.duration || 360 };
    if (kind === 'pounce') {
      const canJump = hunt && passable(target.x, target.y) && terrainHit(map, enemy.x, enemy.y, target.x, target.y,
        (x, y) => tileAt(map, x, y) === '#' || (!passable(x,y) && structures.get(cellAt(x,y))?.type !== 'wall')) === null;
      const land = canJump || clearPath(enemy, target) ? target : position(enemy);
      event('attack', enemy, { ...fields, targetX: land.x, targetY: land.y });
      Object.assign(enemy, land, { previousX: land.x, previousY: land.y, aiCell: null });
      for (const mouse of team.values()) {
        if (distanceSquared(mouse, enemy) <= def.radius ** 2 && clearPath(enemy, mouse)) {
          damage(mouse, Math.ceil(def.damage * rules.damage * enemy.damageScale), enemy, kind);
        }
      }
      return;
    }
    event('attack', enemy, fields);
    if (kind === 'roar') {
      for (const ally of allies.values()) {
        if (distanceSquared(ally, enemy) <= def.radius ** 2 && clearTerrain(enemy, ally)
          && !director.protectedBy(ally, 'drum', 3.5)) ally.fearUntil = time + 3800;
      }
    } else if (kind === 'mend') {
      const wounded = [...enemies.values()].filter(rat => rat !== enemy && (!ranked || rat.type !== 'cat') && rat.hp < rat.maxHp
        && (rat.nextHealAt ?? 0) <= time && distanceSquared(rat, target) <= def.radius ** 2 && clearTerrain(target, rat));
      wounded.sort((a, b) => (b.maxHp - b.hp) - (a.maxHp - a.hp));
      for (const rat of wounded.slice(0, 3)) {
        const amount = rat.type !== 'cat' ? def.heal : hunt ? Math.ceil(rat.maxHp*.004) : Math.min(5, Math.ceil(rat.maxHp * 0.01));
        healEnemy(rat, amount, kind, enemy.id);
      }
    } else if (kind === 'cat-charge') {
      enemy.charge = { ...position(enemy), endX: target.x, endY: target.y, startedAt: time, hits: new Set() };
      enemy.chargeUntil = time + def.duration;
    } else {
      hurtArea(enemy, target, kind, def);
    }
  }

  function contact(enemy) {
    const def = ENEMIES[enemy.type];
    const kind = enemy.attackKind;
    enemy.lastAttackAt = time;
    enemy.lastAttackKind = kind;
    enemy.nextAttackAt = time + (hunt && enemy===cat ? 1150 : def.cooldown) * (enemy.enraged ? .68 : 1);
    if (kind === 'roar') {
      resolveSpecial(enemy, kind, roar);
    } else if (moves[kind]) {
      resolveSpecial(enemy, kind, moves[kind]);
    } else {
      const target = actors.get(enemy.attackTarget);
      const hit = Boolean(target?.hp && distanceSquared(enemy, target) <= (def.reach + 0.46) ** 2
        && (team.has(target.id) ? clearPath(enemy, target) : clearPathToStructure(enemy, target)));
      if (target) trackAttack(enemy, target);
      event('attack', enemy, { ...attackFields(enemy, kind), hit, duration: 290 });
      if (hit) {
        const supported = enemy.type !== 'king' && bestWithin(enemy, enemies.values(), 3.1, null,
          candidate => candidate.type === 'king' || (candidate !== enemy && candidate.type === 'captain'));
        const breach = (enemy.type === 'cat' || enemy.type === 'ox')
          && structures.get(cellAt(target.x, target.y)) === target ? 1.45 : 1;
        const bonus = hunt && enemy === cat && breach > 1 ? huntRules.breach
          : hunt && enemy.breachUntil > time && structures.get(cellAt(target.x,target.y)) === target ? 3 : 1;
        const amount = Math.ceil(def.damage * rules.damage * enemy.damageScale * (supported ? 1.3 : 1) * breach * bonus);
        if (enemy.type === 'thief' && team.has(target.id) && target.cheese && !director.protectedBy(target, 'storage', 8)) {
          const value = Math.min(3, target.cheese);
          target.cheese -= value;
          event('theft', target, { entityId: target.id, sourceId: enemy.id, value });
        }
        damage(target, amount, enemy, kind);
      }
    }
    clearAttack(enemy);
  }

  function windup(enemy, target) {
    const delay = hunt && enemy === cat ? 600 : ENEMIES[enemy.type].windup;
    if (time >= enemy.nextAttackAt) armAttack(enemy, MELEE_MOVES[enemy.type] ?? 'rat-bite', target, delay);
  }

  function catSpeed(enemy) {
    if (hunt) {
      const speed = 3.9 - 1.25 * Math.exp(-time / 125000);
      return speed * huntRules.speed * (enemy.enraged ? 1.13 : enemy.intent === 'stalking' ? .87 : 1);
    }
    const opening = ranked ? 2.05 : CAT_OPENING_SPEED;
    const progress = 1 - Math.exp(-(time - enemy.spawnedAt) / CAT_SPEED_RAMP_TIME);
    return opening + (ENEMIES.cat.speed - opening) * progress;
  }

  function separateEnemies() {
    // Move overlapping enemies apart without blocking the lanes like a wall would.
    const crowd = [...enemies.values()];
    const nudgeX = new Float64Array(crowd.length);
    const nudgeY = new Float64Array(crowd.length);
    for (let index = 0; index < crowd.length; index++) {
      const enemy = crowd[index];
      for (let other = index + 1; other < crowd.length; other++) {
        const neighbor = crowd[other];
        const gap = ENEMIES[enemy.type].radius + ENEMIES[neighbor.type].radius + 0.08;
        const dx = enemy.x - neighbor.x;
        const dy = enemy.y - neighbor.y;
        const squared = dx * dx + dy * dy;
        if (squared >= gap * gap) continue;
        const distance = Math.sqrt(squared);
        const overlap = (gap - distance) * 0.42;
        const pushX = distance ? dx / distance * overlap : overlap;
        const pushY = distance ? dy / distance * overlap : 0;
        nudgeX[index] += pushX;
        nudgeY[index] += pushY;
        nudgeX[other] -= pushX;
        nudgeY[other] -= pushY;
      }
    }
    for (let index = 0; index < crowd.length; index++) {
      const enemy = crowd[index];
      if (enemy.charge || enemy.windupUntil || enemy.trapUntil > time) continue;
      const push = Math.hypot(nudgeX[index], nudgeY[index]);
      if (!push) continue;
      const fraction = Math.min(1, (enemy.type === 'cat' ? 0.045 : 0.105) / push);
      const facing = enemy.facing;
      moveEntity(enemy, nudgeX[index] * fraction, nudgeY[index] * fraction, passable);
      enemy.vx = (enemy.x - enemy.previousX) / STEP_SECONDS;
      enemy.vy = (enemy.y - enemy.previousY) / STEP_SECONDS;
      enemy.facing = facing;
    }
  }

  function pursue(enemy, def) {
    const { target, intercept, route, sprinting } = director.decide(enemy);
    const chaseSpeed = enemy.rushUntil > time && enemy.intent === 'chasing'
      ? Math.min(6.15,def.speed + 2.5) : def.speed;
    const pace = sprinting ? huntRules.sprint * (enemy.enraged ? 1.09 : 1) : enemy === cat ? catSpeed(enemy) : chaseSpeed;
    const speed = pace * (enemy.slowUntil > time ? (enemy === cat ? .78 : .52) : 1);
    const mouse = target && team.has(target.id);
    const building = target && structures.get(cellAt(target.x, target.y)) === target;
    if (enemy.signalUntil > time || enemy.intent === 'digging') return;
    if (chooseSpecial(enemy, mouse ? target : null, building ? target : null)) return;
    if (target) {
      enemy.aiCell = null;
      if (enemy === cat && mouse && time < enemy.nextAttackAt) approach(enemy,target,speed,passable);
      else if (distanceSquared(enemy, target) <= (def.reach + .21) ** 2) windup(enemy, target);
      else approach(enemy, intercept ?? target, speed, passable);
    } else if (route) {
      enemy.aiCell = route.cell;
      approach(enemy, route, speed, passable);
      if (distanceSquared(enemy, route) < .01) enemy.aiCell = null;
    }
  }

  function stepEnemies() {
    director?.pulse(time, tick);
    // Each structure is a destination, so a route naturally ends at the first one in its way.
    const siegeRoutes = hunt ? null : (field ??= buildEnemyField(map, structures.values(), EMPTY_STRUCTURES));
    if (ranked) {
      const targets = [...team.values()].filter(isAlive).map(mouse => ({ x: Math.round(mouse.x), y: Math.round(mouse.y) }));
      const cells = targets.map(({ x, y }) => cellAt(x, y)).join(',');
      if (cells !== rankedMouseCells) {
        rankedMouseCells = cells;
        rankedMouseRoutes = buildEnemyField(map, targets, EMPTY_STRUCTURES);
      }
    }
    for (const enemy of enemies.values()) {
      const def = ENEMIES[enemy.type];
      enemy.previousX = enemy.x;
      enemy.previousY = enemy.y;
      enemy.vx = 0;
      enemy.vy = 0;
      if (enemy.charge) {
        moveCharge(enemy);
        continue;
      }
      if (enemy.trapUntil > time) {
        if (enemy.windupUntil) {
          event('interrupt', enemy, attackFields(enemy, enemy.attackKind));
          clearAttack(enemy);
        }
        continue;
      }
      if (enemy.windupUntil) {
        if (hunt && enemy===cat && enemy.attackKind==='claw') {
          const prey = team.get(enemy.attackTarget);
          if (prey?.hp && clearPath(enemy,prey)) {
            approach(enemy,prey,enemy.slowUntil>time ? 3.8 : 5.35,passable);
          }
        }
        if (enemy.windupUntil <= time) contact(enemy);
        continue;
      }
      if (hunt) { if (!(enemy.emergingUntil > time)) pursue(enemy, def); continue; }
      const occupiedCell = cellAt(enemy.x, enemy.y);
      const structureReachable = siegeRoutes[occupiedCell] >= 0;
      const chase = enemy.type === 'cat' || (ranked && !structureReachable) ? chaseMouse(enemy) : null;
      const sapperTarget = enemy.type === 'sapper' ? siegeTarget(siegeRoutes, occupiedCell) : null;
      if (chooseSpecial(enemy, chase?.direct ? chase.mouse : null, sapperTarget)) continue;

      const speed = (enemy.type === 'cat' ? catSpeed(enemy) : def.speed) * (enemy.slowUntil > time ? 0.52 : 1);
      if (chase) {
        enemy.aiCell = null;
        if (chase.direct && distanceSquared(enemy, chase.mouse) <= (def.reach + 0.19) ** 2) windup(enemy, chase.mouse);
        else approach(enemy, chase.waypoint, speed, passable);
        continue;
      }

      // Finish the current tile before changing axes to prevent corner oscillation.
      const routeCell = structureReachable ? siegeRoutes[occupiedCell] : (rankedMouseRoutes ?? patrolRoutes)[occupiedCell];
      const destinationCell = enemy.aiCell === occupiedCell ? occupiedCell : routeCell;
      if (destinationCell < 0) continue;
      const destination = {
        x: destinationCell % map.size + enemy.laneOffsetX,
        y: Math.floor(destinationCell / map.size) + enemy.laneOffsetY,
      };
      const barrier = structures.get(destinationCell);
      if (barrier?.hp && distanceSquared(enemy, barrier) <= (def.reach + 0.31) ** 2
        && clearPathToStructure(enemy, barrier)) {
        windup(enemy, barrier);
        continue;
      }
      enemy.aiCell = destinationCell;
      approach(enemy, destination, speed, passable);
      if (distanceSquared(enemy, destination) < 0.000001) enemy.aiCell = null;
    }
    separateEnemies();

    if (tick % 5 === 0) {
      for (const enemy of enemies.values()) {
        if (enemy.type !== 'stink' || enemy.trapUntil > time) continue;
        let newlyDisrupted = false;
        for (const dx of [-2, -1, 0, 1, 2]) {
          for (const dy of [-2, -1, 0, 1, 2]) {
            const structure = structures.get(cellAt(enemy.x + dx, enemy.y + dy));
            if (!structure || TOWERS[structure.type].role === 'Defense' || distanceSquared(enemy, structure) > 2.05 ** 2) continue;
            if (structure.disabledUntil <= time) {
              newlyDisrupted = true;
              event('disrupt', structure, { kind: 'stink-cloud', entityId: structure.id, sourceId: enemy.id });
            }
            structure.disabledUntil = time + 850;
          }
        }
        if (newlyDisrupted) event('activation', enemy, { entityId: enemy.id, kind: 'stink-cloud', radius: 2.05 });
      }
    }
  }

  function launch(shooter, target, { kind, damage: power, splash = 0 }, angleOffset = 0) {
    if (projectiles.size >= MAX_PROJECTILES) return;
    const def = SHOTS[kind];
    const { x: aimX, y: aimY } = interceptPoint(shooter, target, def.speed, def.lifetime);
    const angle = Math.atan2(aimY - shooter.y, aimX - shooter.x) + angleOffset;
    const cosine = Math.cos(angle);
    const sine = Math.sin(angle);
    const shot = {
      id: `shot-${nextEntityId++}`, kind, shooterId: shooter.id,
      x: shooter.x + 0.26 * cosine, y: shooter.y + 0.26 * sine,
      vx: def.speed * cosine, vy: def.speed * sine,
      expiresAt: time + def.lifetime, launchedAt: time, bornTick: tick, damage: power, splash,
    };
    projectiles.set(shot.id, shot);
    event('shot', shot, {
      kind, projectileId: shot.id, shooterId: shooter.id, targetId: target.id,
      targetX: aimX, targetY: aimY, sourceX: shooter.x, sourceY: shooter.y,
      vx: shot.vx, vy: shot.vy, lifetime: def.lifetime,
    });
  }

  function impact(shot, target, reason) {
    projectiles.delete(shot.id);
    event('impact', shot, {
      kind: shot.kind, projectileId: shot.id, shooterId: shot.shooterId,
      targetId: target?.id ?? null, radius: shot.splash, reason,
    });
    if (target) {
      const boss = ['ox', 'king', 'cat'].includes(target.type);
      if (shot.kind === 'web') {
        if (target.type === 'cat') staggerCat(target, 550);
        else target.trapUntil = Math.max(target.trapUntil, time + (boss ? 550 : 1380));
        target.slowUntil = Math.max(target.slowUntil, target.trapUntil + 1400);
      }
      damage(target, shot.damage, { id: shot.shooterId }, shot.kind);
    }
    if (shot.splash && reason !== 'expired') {
      for (const enemy of enemies.values()) {
        if (enemy === target) continue;
        const distance = Math.sqrt(distanceSquared(shot, enemy));
        if (distance > shot.splash) continue;
        damage(enemy, Math.ceil(shot.damage * (0.85 - 0.47 * distance / shot.splash)), { id: shot.shooterId }, shot.kind);
      }
    }
  }

  function stepProjectiles() {
    for (const shot of projectiles.values()) {
      if (shot.bornTick === tick) continue;
      const def = SHOTS[shot.kind];
      const travel = Math.min(STEP_MS, Math.max(0, shot.expiresAt - time + STEP_MS)) / 1000;
      const dx = shot.vx * travel;
      const dy = shot.vy * travel;
      const terrain = def.terrain ? terrainHit(map, shot.x, shot.y, shot.x + dx, shot.y + dy) : null;
      let first = terrain ?? Infinity;
      let target = null;
      for (const enemy of enemies.values()) {
        if (Math.abs(shot.x - enemy.x) > 1.8 || Math.abs(shot.y - enemy.y) > 1.8) continue;
        const hit = movingCircleHit(shot.x, shot.y, dx, dy, enemy, def.radius + ENEMIES[enemy.type].radius);
        if (hit === null || hit >= first) continue;
        first = hit;
        target = enemy;
      }
      const progress = first === Infinity ? 1 : first;
      shot.x += dx * progress;
      shot.y += dy * progress;
      if (target) impact(shot, target, 'target');
      else if (terrain !== null) impact(shot, null, 'terrain');
      else if (time >= shot.expiresAt) impact(shot, null, 'expired');
    }
  }

  function canShoot(shooter, target, kind) {
    if (kind === 'acorn') return true;
    return terrainHit(map, shooter.x, shooter.y, target.x, target.y) === null;
  }

  function chooseTarget(origin, def) {
    const score = def.kind === 'rocket' ? (candidate, distance) => distance - candidate.maxHp * 0.16 : null;
    return bestWithin(origin, enemies.values(), def.range, score,
      candidate => candidate.hp && canShoot(origin, candidate, def.kind));
  }

  function aim(shooter, target, kind) {
    const def = SHOTS[kind];
    const point = def ? interceptPoint(shooter, target, def.speed, def.lifetime) : target;
    shooter.aimX = point.x;
    shooter.aimY = point.y;
    setFacing(shooter, point);
  }

  function discharge(structure, target, def) {
    structure.lastAttackAt = time;
    structure.lastAttackKind = def.kind || structure.type;
    if (def.kind) {
      const count = def.burst || 1;
      for (let index = 0; index < count; index++) launch(structure, target, def, (index - (count - 1) / 2) * 0.055);
      return;
    }
    const kind = structure.type;
    let previous = structure;
    const targets = [target];
    if (kind === 'tesla') {
      const neighbors = [...enemies.values()].filter(enemy => enemy !== target && distanceSquared(enemy, target) <= 2.8 ** 2);
      neighbors.sort((a, b) => distanceSquared(target, a) - distanceSquared(target, b));
      targets.push(...neighbors.slice(0, 2));
    }
    for (const [index, enemy] of targets.entries()) {
      event('attack', previous, { entityId: structure.id, kind, targetId: enemy.id, targetX: enemy.x, targetY: enemy.y, duration: 300 });
      damage(enemy, Math.max(1, Math.floor(def.damage * (1 - index * 0.22))), structure, kind);
      previous = enemy;
    }
  }

  const colony = hunt ? createColony({
    map, team, actors, structures, allies, enemies, event, clock: () => time, cellAt,
    approach, clearAttack, canShoot,
    remove(building) {
      structures.delete(cellAt(building.x, building.y));
      actors.delete(building.id);
      field = null;
      event('dismantle', building, { kind: building.type, entityId: building.id });
    },
  }) : null;

  function spawnAlly(structure) {
    const company = structure.type === 'barracks';
    const capacity = company ? (structure.level >= 3 ? 4 : 3) : 1;
    const owner = team.get(structure.ownerId);
    if (allies.size >= MAX_ALLIES || (hunt && owner.nextRecruitAt > time)) return false;
    let companySize = 0, armySize = 0;
    for (const ally of allies.values()) {
      if (ally.producerId === structure.id && ++companySize >= capacity) return false;
      // Troops still in the field after a demolition count until they leave.
      if (hunt && ally.ownerId === owner.id && ++armySize >= owner.troopLimit) return false;
    }
    for (const [dx, dy] of DIRECTIONS) {
      const x = structure.x + dx;
      const y = structure.y + dy;
      if (!(hunt ? colony.walkable(x, y) : passable(x, y)) || bestWithin({ x, y }, actors.values(), 0.75)) continue;
      const type = company ? (structure.unit || 'ranger') : structure.type;
      const hp = TROOPS[type].hp;
      const ally = {
        id: `ally-${nextEntityId++}`, producerId: structure.id, type, x, y, hp, maxHp: hp,
        ownerId: structure.ownerId, vx: 0, vy: 0, facing: Math.atan2(dy, dx),
        spawnedAt: time, nextAttackAt: time, lastAttackAt: -1000000, lastHitAt: -1000000,
        slowUntil: 0, trapUntil: 0, windupUntil: 0, bonusUntil: 0,
        expiresAt: time + 35000, spawn: { x, y },
      };
      if (hunt) {
        ally.order = 'defend';
        ally.expiresAt = Infinity;
        owner.nextRecruitAt = time + RECRUIT_INTERVAL;
      }
      allies.set(ally.id, ally);
      actors.set(ally.id, ally);
      if (company) structure.companySize++;
      event('spawn', ally, { entityId: ally.id, sourceId: structure.id, kind: type });
      return true;
    }
    return false;
  }

  function nearbyStructures(origin, range, visit) {
    const reach = Math.ceil(range);
    for (let dy = -reach; dy <= reach; dy++) {
      for (let dx = -reach; dx <= reach; dx++) {
        if (dx ** 2 + dy ** 2 > range ** 2) continue;
        const x = origin.x + dx;
        const y = origin.y + dy;
        if (x < 1 || y < 1 || x >= map.size - 1 || y >= map.size - 1) continue;
        const neighbor = structures.get(cellAt(x, y));
        if (neighbor && neighbor.readyAt <= time) visit(neighbor);
      }
    }
  }

  function utility(structure, def) {
    const { type } = structure;
    let effect = false;
    if (type === 'generator') team.get(structure.ownerId).cheese++;
    if (type === 'depot') {
      const owner = team.get(structure.ownerId);
      if (!owner.hp || distanceSquared(owner, structure) <= def.range ** 2) return false;
      owner.cheese += 2;
    }
    if (type === 'medical') {
      for (const target of [...allies.values(), ...team.values()]) {
        if (!target.hp || target.hp >= target.maxHp || distanceSquared(target, structure) > def.range ** 2) continue;
        const value = Math.min(target.maxHp - target.hp, target.loadout ? 2 : 4);
        target.hp += value;
        effect = true;
        event('heal', target, { entityId: target.id, sourceId: structure.id, kind: 'medical', value });
      }
      if (!effect) return false;
    }
    if (type === 'command') {
      for (const target of allies.values()) {
        if (distanceSquared(target, structure) <= def.range ** 2) target.bonusUntil = Math.max(target.bonusUntil, time + 2000);
      }
    }
    if (type === 'workshop') {
      nearbyStructures(structure, def.range, target => {
        if (target.type !== 'workshop') target.bonusUntil = Math.max(target.bonusUntil, time + 2300);
      });
    }
    if (type === 'farm') {
      const spot = DIRECTIONS.map(([dx, dy]) => ({ x: structure.x + dx, y: structure.y + dy }))
        .find(({ x, y }) => passable(x, y));
      if (!spot) return false;
      putCheese(spot.x, spot.y, 3);
    }
    if ((type === 'rabbit' || type === 'flea' || type === 'barracks') && !spawnAlly(structure)) return false;
    if (type === 'repair') {
      const repair = target => {
        const hp = Math.min(target.maxHp, target.hp + 3);
        if (target.hp < hp) {
          target.hp = hp;
          effect = true;
        }
      };
      nearbyStructures(structure, def.range, repair);
    }
    if (type === 'shield') {
      nearbyStructures(structure, def.range, target => {
        if (target.shieldUntil > time) return;
        const shield = Math.min(Math.ceil(target.maxHp * 0.52), target.shield + 2);
        if (shield > target.shield) effect = true;
        target.shield = shield;
      });
    }
    if (type === 'slime') {
      for (const enemy of enemies.values()) {
        if (distanceSquared(structure, enemy) > def.range ** 2) continue;
        enemy.slowUntil = Math.max(enemy.slowUntil, time + 500);
        effect = true;
      }
    }
    if (type === 'drum') {
      nearbyStructures(structure, def.range, target => { target.bonusUntil = time + 2400; });
      for (const ally of allies.values()) {
        if (distanceSquared(structure, ally) <= def.range ** 2) ally.bonusUntil = time + 2400;
      }
    }
    if (!['slime', 'shield', 'repair'].includes(type) || (effect && time - (structure.abilityFxAt ?? -Infinity) >= 950)) {
      event('activation', structure, { entityId: structure.id, kind: type, radius: def.range });
      structure.abilityFxAt = time;
    }
    return true;
  }

  function stepStructures() {
    colony?.step(time);
    if (hunt) {
      for (const structure of structures.values()) {
        if (structure.type === 'barracks') {
          structure.companySize = 0;
          structure.unit ??= 'ranger';
        }
      }
      for (const ally of allies.values()) {
        const company = actors.get(ally.producerId);
        if (company?.type === 'barracks') company.companySize++;
      }
    }
    for (const structure of structures.values()) {
      if (structure.readyAt > time) continue;
      if (structure.disabledUntil > time || structure.dismantleAt) {
        structure.targetId = null;
        structure.windupUntil = 0;
        structure.attackKind = null;
        continue;
      }
      const base = TOWERS[structure.type];
      if (!base.cooldown) continue;
      if (structure.nextAttackAt > time && !structure.windupUntil) continue;
      const def = structure.branch ? { ...base, ...base.upgrades[structure.branch] } : base;
      const districtBoost = structure.level >= 5 || (structure.level >= 4 && def.role === 'Support')
        || (structure.level >= 2 && def.role === 'Economy');
      const cooldown = def.cooldown * (structure.bonusUntil > time ? 0.82 : 1) * (districtBoost ? 0.9 : 1);
      if (!def.damage) {
        const activated = utility(structure, def);
        structure.nextAttackAt = time + (activated ? cooldown : 1100);
        if (activated) structure.lastAttackAt = time;
        continue;
      }
      if (structure.windupUntil) {
        const target = enemies.get(structure.targetId);
        if (target) aim(structure, target, def.kind);
        if (structure.windupUntil > time) continue;
        structure.windupUntil = 0;
        structure.targetId = null;
        structure.attackKind = null;
        if (!target || !canShoot(structure, target, def.kind)) continue;
        discharge(structure, target, def);
        structure.nextAttackAt = time + cooldown;
        continue;
      }
      const target = chooseTarget(structure, def);
      if (!target) {
        structure.nextAttackAt = time + 150;
        continue;
      }
      aim(structure, target, def.kind);
      structure.targetId = target.id;
      structure.attackKind = def.kind || structure.type;
      structure.windupUntil = time + def.windup;
      event('windup', structure, {
        entityId: structure.id, targetId: target.id, targetX: structure.aimX, targetY: structure.aimY,
        kind: structure.attackKind, until: structure.windupUntil, duration: def.windup,
      });
    }
  }

  function stepCompany(ally) {
    const troop = TROOPS[ally.type];
    const ranged = troop.range > 2;
    const kind = ranged ? 'rabbit' : 'flea-bite';
    const windup = ranged ? 220 : 135;
    if (ally.windupUntil) {
      const target = enemies.get(ally.attackTarget);
      if (target) trackAttack(ally, target);
      if (ally.windupUntil > time) return;
      const hit = target && distanceSquared(ally, target) <= (troop.range + 0.37) ** 2 && canShoot(ally, target, kind);
      ally.lastAttackAt = time;
      ally.lastAttackKind = kind;
      const cooldown = troop.interval * (ally.bonusUntil > time ? 0.82 : 1) * (ally.fearUntil > time ? 1.5 : 1);
      ally.nextAttackAt = time + cooldown - windup;
      if (ranged && hit) launch(ally, target, { kind, damage: troop.damage });
      else event('attack', ally, { ...attackFields(ally, kind), hit: Boolean(hit), duration: 230 });
      if (!ranged && hit) {
        if (troop.slow && (target !== cat || !(target.troopSlowReadyAt > time))) {
          target.slowUntil = Math.max(target.slowUntil, time + troop.slow);
          if (target === cat) target.troopSlowReadyAt = time + troop.slow + 2000;
        }
        damage(target, troop.damage, ally, kind);
      }
      clearAttack(ally);
      return;
    }
    const target = colony.behave(ally, time);
    if (target && time >= ally.nextAttackAt) armAttack(ally, kind, target, windup);
  }

  function stepAllies() {
    for (const ally of allies.values()) {
      ally.vx = 0;
      ally.vy = 0;
      if (hunt && ally.expiresAt === Infinity && !actors.has(ally.producerId)) ally.expiresAt = time + 35000;
      if (ally.expiresAt <= time) {
        allies.delete(ally.id);
        actors.delete(ally.id);
        event('defeat', ally, { entityId: ally.id, kind: ally.type });
        continue;
      }
      if (hunt) {
        stepCompany(ally);
        continue;
      }
      const rabbit = ally.type === 'rabbit';
      const range = rabbit ? 5 : 0.95;
      const kind = rabbit ? 'rabbit' : 'flea-bite';
      const cooldown = (rabbit ? 1100 : 725) * (ally.bonusUntil > time ? 0.82 : 1);
      if (ally.windupUntil) {
        const target = enemies.get(ally.attackTarget);
        if (target) trackAttack(ally, target);
        if (ally.windupUntil > time) continue;
        const hit = target && distanceSquared(ally, target) <= (range + 0.37) ** 2 && canShoot(ally, target, kind);
        ally.lastAttackAt = time;
        ally.lastAttackKind = kind;
        ally.nextAttackAt = time + cooldown - (rabbit ? 220 : 135);
        if (rabbit && hit) launch(ally, target, { kind, damage: 9 });
        else event('attack', ally, { ...attackFields(ally, kind), hit: Boolean(hit), duration: 230 });
        if (!rabbit && hit) {
          target.slowUntil = Math.max(target.slowUntil, time + 550);
          damage(target, 4, ally, kind);
        }
        clearAttack(ally);
        continue;
      }
      const enemy = bestWithin(ally, enemies.values(), rabbit ? 7 : 4.5, null,
        candidate => canShoot(ally, candidate, 'rabbit') && distanceSquared(candidate, ally.spawn) <= 8 ** 2);
      if (!enemy) {
        if (distanceSquared(ally, ally.spawn) > 0.6 ** 2) approach(ally, ally.spawn, 1.8, passable);
        continue;
      }
      if (distanceSquared(ally, enemy) > range ** 2) {
        approach(ally, enemy, rabbit ? 2 : 3.3, passable);
        continue;
      }
      if (time < ally.nextAttackAt) continue;
      armAttack(ally, kind, enemy, rabbit ? 220 : 135);
    }
  }

  function step() {
    if (status !== 'active') return;
    tick++;
    time = tick * STEP_MS;
    for (const [id, pickup] of pickups) if (pickup.expiresAt <= time) pickups.delete(id);
    advancePlayers();
    refillMapCheese();
    spawnEnemies();
    stepEnemies();
    finds?.step(team,structures,time,event);
    stepStructures();
    stepAllies();
    stepProjectiles();
    if (!ranked) advanceCatHealth();
    if(hunt) log.step(allies,structures);
    const survivor = [...team.values()].find(isAlive);
    if (!survivor) status = 'lost';
    else if (cat && !cat.hp) status = 'won';
    if (status !== 'active') {
      resultAt = time;
      event('result', survivor ?? team.values().next().value, { status });
    }
  }

  function snapshot({filtered=false}={}) {
    const state = {
      matchId, mapId, difficulty, startingWave, size: map.size, time, tick, status, resultAt, wave, nextWaveAt,
      pendingSpawns: pendingSpawns.length,
      players: [...team.values()].map(publicEntity), structures: [...structures.values()].map(publicEntity),
      enemies: [...enemies.values()].map(publicEntity), allies: [...allies.values()].map(publicEntity),
      projectiles: [...projectiles.values()].map(publicEntity), pickups: [...pickups.values()].map(publicEntity),
      objectives: [], events: events.map(entry => entry.type === 'wave'
        ? { ...entry, countByEntrance: { ...entry.countByEntrance } }
        : { ...entry }),
    };
    if(hunt){
      state.seed=seed;
      state.nests=director.nests.map(nestState);
      for (const b of state.structures) b.awareness=director.awareness(b.id);
      state.finds=finds.remaining();
      state.worldVersion=WORLD_VERSION;
      state.catHp={hp:cat.hp,maxHp:cat.maxHp};
      state.stats=log.read(status!=='active');
      if(filtered){
        sight.update(state.players,state.structures,state.allies);
        // Share coarse audio cues, never an unseen enemy's position.
        state.ears=state.players.map(p=>{
          const sounds=[];
          for(const type of ['cat','rat']){
            let best=type==='cat'?25:13, sound;
            for(const enemy of enemies.values()){
              if((enemy===cat)!==(type==='cat'))continue;
              const dx=enemy.x-p.x,dy=enemy.y-p.y,d=Math.hypot(dx,dy);
              if(d>=best || (enemy.intent==='stalking' && d>5))continue;
              best=d;
              sound={type,distance:Math.ceil(d/3)*3,direction:Math.sign(dx-dy),vertical:Math.sign(dx+dy)};
            }
            if(sound)sounds.push(sound);
          }
          return sounds;
        });
        state.nests=state.nests.filter(sight.sees);
        // The wave countdown is public. Unseen entrances and lane counts are not.
        state.events=state.events.map(e=>e.type==='wave' ?
          {id:e.id,tick:e.tick,time:e.time,type:e.type,wave:e.wave,count:e.count,nextWaveAt:e.nextWaveAt} : e);
        state.enemies=state.enemies.filter(sight.sees);
        state.finds=state.finds.filter(sight.sees);
        state.pickups=state.pickups.filter(sight.sees);
        state.projectiles=state.projectiles.filter(sight.sees);
        state.events=state.events.filter(e=>['wave','result','alarm','detected'].includes(e.type)||sight.sees(e));
      }
    }
    return state;
  }

  return Object.freeze({
    command, step, snapshot,
    get status() { return status; },
    get tick() { return tick; },
    get rankedScore() {
      if (!ranked) return null;
      const unfinished = new Set([...enemies.values()].map(enemy => enemy.spawnWave));
      for (const entry of pendingSpawns) unfinished.add(entry.wave);
      return { waves: wave - unfinished.size, timeMs: resultAt ?? time };
    },
  });
}
