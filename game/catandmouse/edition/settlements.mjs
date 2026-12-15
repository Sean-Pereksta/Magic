import { TOWERS } from './battlefield.mjs';
import { distanceSquared, findPath, terrainHit, tileAt } from './navigation.mjs';

// The den and nest retain their original occupants. Barracks use the other nine.
export const TROOPS = Object.freeze({
  rabbit: { name: 'Rabbit Guard', hp: 20, range: 5, damage: 9, speed: 2.5, interval: 1100, description: 'Protects the den from a distance.' },
  flea: { name: 'Flea Swarm', hp: 12, range: 0.95, damage: 4, speed: 3.6, interval: 725, slow: 550, description: 'Slows enemies on contact.' },
  ranger: { name: 'Rabbit Ranger', hp: 19, range: 7.5, damage: 12, speed: 2.7, interval: 1325, description: 'Covers long approaches from behind the line.' },
  guardian: { name: 'Rabbit Guardian', hp: 68, range: 1.2, damage: 9, speed: 2.4, interval: 1000, description: 'A sturdy close-range guard.' },
  scoutmouse: { name: 'Mouse Scout', hp: 16, range: 3.8, damage: 4, speed: 4.6, interval: 880, description: 'Reveals a wider area as it explores.' },
  engineer: { name: 'Mouse Engineer', hp: 25, range: 1, damage: 4, speed: 3, interval: 1200, support: 'building', description: 'Restores damaged structures within three tiles.' },
  hedgehog: { name: 'Hedgehog', hp: 53, range: 1.35, damage: 12, speed: 2.1, interval: 1150, slow: 720, description: 'Slows the enemy at a chokepoint.' },
  squirrel: { name: 'Squirrel', hp: 23, range: 1.2, damage: 7, speed: 5.1, interval: 660, description: 'Runs down scattered enemies.' },
  mole: { name: 'Mole', hp: 32, range: 1.1, damage: 13, speed: 3.1, interval: 1400, description: 'Can tunnel under friendly fortifications.' },
  medic: { name: 'Field Medic', hp: 24, range: 1, damage: 4, speed: 3, interval: 1400, support: 'ally', description: 'Heals injured troops in a three-tile circle.' },
  captainrabbit: { name: 'Rabbit Captain', hp: 38, range: 4.5, damage: 9, speed: 2.9, interval: 1150, description: 'Rallies troops within four tiles for faster attacks.' },
});
export const SETTLEMENTS = ['Wilderness', 'Hideout', 'Encampment', 'Village', 'Stronghold', 'Citadel'];
const TARGET_ORDERS = ['defend', 'guard', 'patrol', 'attack'];
const ORDERS = [...TARGET_ORDERS, 'follow', 'hold', 'retreat', 'home', 'hide'];
const failure = code => ({ ok: false, code });
const done = Object.freeze({ ok: true });
const point = entry => ({ x: Math.round(entry.x), y: Math.round(entry.y) });
const ready = (structure, now) => structure.hp && structure.readyAt <= now && !structure.dismantleAt;

export function refundFor(structure) {
  const base = TOWERS[structure.type];
  const branch = base.upgrades?.[structure.branch];
  return Math.floor((base.cost + (branch?.cost || 0)) * 0.65 * structure.hp / structure.maxHp);
}

function districtLevel(count, variety) {
  if (!count) return 0;
  if (count >= 18 && variety >= 5) return 5;
  if (count >= 12 && variety >= 4) return 4;
  if (count >= 7 && variety >= 3) return 3;
  return count >= 3 && variety >= 2 ? 2 : 1;
}

function closestOpen(destination, allowed, reserved = null, radius = 3) {
  const { x, y } = point(destination);
  for (let ring = 0; ring <= radius; ring++) {
    for (let dy = -ring; dy <= ring; dy++) for (let dx = -ring; dx <= ring; dx++) {
      if (Math.max(Math.abs(dx), Math.abs(dy)) !== ring || !allowed(x + dx, y + dy)) continue;
      if (reserved?.has((y + dy) * 1024 + x + dx)) continue;
      reserved?.add((y + dy) * 1024 + x + dx);
      return { x: x + dx, y: y + dy };
    }
  }
  return null;
}

// Simulation-only state. Paths, player requests and timers are never sent in snapshots.
export function createColony({ map, team, structures, allies, enemies, event, clock, remove, cellAt,
  approach, clearAttack, canShoot }) {
  const plans = new WeakMap();
  const work = new Map();
  let districts = new Map();
  let routeBudget = 0;
  let nextCensus = 0;
  const district = (entry) => map.roomAt?.(Math.round(entry.x), Math.round(entry.y))?.id
    ?? ('lane-' + Math.floor(entry.x / 12) + '-' + Math.floor(entry.y / 12));
  const validTile = (x, y) => {
    const tile = tileAt(map, x, y);
    return tile !== '#' && tile !== '~';
  };
  const walkable = (x, y) => {
    if (!validTile(x, y)) return false;
    const building = structures.get(cellAt(x, y));
    return !building || building.type === 'gate';
  };

  function rebuildDistricts(now) {
    districts = new Map();
    for (const structure of structures.values()) {
      if (!ready(structure, now)) continue;
      const key = district(structure);
      if (!districts.has(key)) districts.set(key, { count: 0, types: new Set() });
      const group = districts.get(key);
      group.count++;
      group.types.add(structure.type);
    }
    for (const group of districts.values()) group.level = districtLevel(group.count, group.types.size);
    for (const structure of structures.values()) structure.level = districts.get(district(structure))?.level || 1;
    nextCensus = now + 1000;
  }

  function order(actor, action) {
    const { order, ids, x, y } = action;
    if (!ORDERS.includes(order) || (ids !== undefined && (!Array.isArray(ids) || ids.length > 64))) {
      return failure('invalid-order');
    }
    const group = [...allies.values()].filter(ally => ally.ownerId === actor.id && (!ids || ids.includes(ally.id)));
    if (!group.length) return failure('no-troops');
    const aimed = TARGET_ORDERS.includes(order);
    if (aimed && (!Number.isInteger(x) || !Number.isInteger(y) || !validTile(x, y))) return failure('invalid-cell');
    const reserved = new Set();
    const accepted = [];
    for (const ally of group) {
      const start = point(ally);
      const target = aimed ? closestOpen({ x, y }, walkable, reserved) : start;
      if (!target) continue;
      const goal = order === 'home' || order === 'retreat' ? ally.spawn : target;
      const index = accepted.length;
      const ring = index < 8 ? 0 : index < 20 ? 1 : 2;
      const heading = (index - [0,8,20][ring]) * Math.PI * 2 / [8,12,16][ring];
      const offsetX = Math.cos(heading) * (1.45 + ring);
      const offsetY = Math.sin(heading) * (1.45 + ring);
      accepted.push({ ally, plan: { start, goal, nextPlan: 0, path: [], offsetX, offsetY } });
    }
    if (!accepted.length) return failure('blocked');
    for (const { ally, plan } of accepted) {
      clearAttack(ally);
      ally.order = order;
      plans.set(ally, plan);
    }
    return done;
  }

  function travel(actor, building, now) {
    const emergency = building.type === 'burrow';
    if (!emergency && building.type !== 'tunnel') return failure('invalid-command');
    if (building.travelAt > now) return failure('cooldown');
    if (distanceSquared(actor, building) > 2.5 ** 2) return failure('too-far');
    let exit = actor.spawn;
    if (!emergency) {
      const network = [...structures.values()].filter(b => b.type === 'tunnel' && b.ownerId === actor.id
        && ready(b, now) && b.disabledUntil <= now);
      if (network.length < 2) return failure('no-tunnel');
      exit = network[(network.indexOf(building) + 1) % network.length];
    }
    const safe = closestOpen(exit, (x, y) => walkable(x, y)
      && ![...enemies.values()].some(enemy => distanceSquared({ x, y }, enemy) < (emergency ? 6 ** 2 : 1)), null, 1);
    if (!safe) return failure('blocked');
    event('depart', building, { entityId: actor.id, kind: building.type });
    if (emergency) remove(building);
    else building.travelAt = now + 15000;
    Object.assign(actor, safe, { previousX: safe.x, previousY: safe.y, vx: 0, vy: 0, inputX: 0, inputY: 0, path: [], destination: null });
    event('arrive', actor, { entityId: actor.id, kind: building.type });
    return done;
  }

  function command(actor, action) {
    if (action.type === 'order') return order(actor, action);
    const { x, y, type, unit } = action;
    if (!Number.isInteger(x) || !Number.isInteger(y) || !validTile(x, y)) return failure('invalid-cell');
    const b = structures.get(cellAt(x, y));
    if (!b || b.ownerId !== actor.id) return failure('not-your-structure');
    const now = clock();
    if (distanceSquared(actor, b) > 6 ** 2) return failure('out-of-reach');
    if (b.readyAt > now) return failure('under-construction');
    if (b.disabledUntil > now || b.dismantleAt) return failure('cooldown');
    if (type === 'use') return travel(actor, b, now);
    if (type === 'train') {
      if (b.type !== 'barracks' || typeof unit !== 'string' || !Object.hasOwn(TROOPS, unit)
        || unit === 'rabbit' || unit === 'flea') return failure('invalid-command');
      b.unit = unit;
    } else if (type === 'dismantle') {
      b.dismantleAt = now + 2000;
      work.set(b, { actor, mouseHit: actor.lastHitAt, hit: b.lastHitAt });
    } else if (type === 'repair') {
      if (b.hp >= b.maxHp) return failure('full-health');
      if (!actor.cheese) return failure('not-enough-cheese');
      if (b.repairAt > now) return failure('cooldown');
      actor.cheese--;
      b.repairAt = now + 1200;
      b.hp = Math.min(b.maxHp, b.hp + 25);
      event('activation', b, { entityId: b.id, kind: 'repair', radius: 1 });
    } else return failure('invalid-command');
    return done;
  }

  function step(now) {
    routeBudget = 2;
    for (const [b, { actor, mouseHit, hit }] of work) {
      if (!b.hp || !actor.hp || b.lastHitAt !== hit || actor.lastHitAt !== mouseHit || distanceSquared(actor, b) > 36) {
        event('interrupt', b, { kind: 'dismantle', entityId: b.id });
      } else if (now >= b.dismantleAt) {
        const value = refundFor(b);
        actor.cheese += value;
        event('salvage', b, { entityId: actor.id, kind: b.type, value });
        remove(b);
      } else continue;
      delete b.dismantleAt;
      work.delete(b);
    }
    if (now >= nextCensus) rebuildDistricts(now);
    for (const actor of team.values()) {
      const group = districts.get(district(actor));
      actor.settlementLevel = group?.level || 0;
      actor.settlementSize = group?.count || 0;
    }
  }

  // Direct movements cost only a short ray test. Keep and stagger paths around walls.
  function navigate(ally, plan, goal, speed, now) {
    const pass = ally.type === 'mole' ? validTile : walkable;
    const destination = pass(goal.x, goal.y) ? goal : closestOpen(goal, pass);
    if (!destination || distanceSquared(ally, destination) < 0.15 ** 2) return;
    if (distanceSquared(ally, destination) < 12 ** 2 &&
      terrainHit(map, ally.x, ally.y, destination.x, destination.y, (x, y) => !pass(x, y)) === null) {
      plan.path = [];
      approach(ally, destination, speed, pass);
      return;
    }
    const goalTile = point(destination);
    if (plan.path.length && !pass(plan.path[0].x, plan.path[0].y)) plan.path = [];
    if (routeBudget && now >= plan.nextPlan && (!plan.path.length || distanceSquared(plan.path.at(-1), goalTile) > 1)) {
      routeBudget--;
      plan.path = findPath(ally, goalTile, map.size, pass) ?? [];
      plan.nextPlan = now + (plan.path.length ? 680 : 2400);
    }
    if (!plan.path.length) return;
    approach(ally, plan.path[0], speed, pass);
    if (distanceSquared(ally, plan.path[0]) < 0.001) plan.path.shift();
  }

  function assist(ally, def, now) {
    if (now < (ally.abilityFxAt ?? 0)) return;
    ally.abilityFxAt = now + 1000;
    if (ally.type === 'captainrabbit') {
      for (const friend of allies.values()) {
        if (distanceSquared(friend, ally) <= 16) friend.bonusUntil = Math.max(friend.bonusUntil, now + 1250);
      }
    } else if (def.support) {
      let patient;
      const consider = target => {
        if (target.hp < target.maxHp && distanceSquared(ally, target) <= 9 &&
          (!patient || target.hp / target.maxHp < patient.hp / patient.maxHp) && canShoot(ally, target, 'rabbit')) patient = target;
      };
      if (def.support === 'building') {
        for (let dy = -3; dy <= 3; dy++) for (let dx = -3; dx <= 3; dx++) {
          const target = structures.get(cellAt(ally.x + dx, ally.y + dy));
          if (target) consider(target);
        }
      } else for (const friend of allies.values()) consider(friend);
      if (patient) {
        const value = Math.min(5, patient.maxHp - patient.hp);
        patient.hp += value;
        event('heal', patient, { entityId: patient.id, sourceId: ally.id, kind: ally.type, value });
      }
    }
  }

  function behave(ally, now) {
    const def = TROOPS[ally.type];
    const order = ally.order;
    const mouse = team.get(ally.ownerId);
    if (!plans.has(ally)) plans.set(ally, { goal: ally.spawn, path: [], nextPlan: 0 });
    const plan = plans.get(ally);
    if (order === 'hide' || ally.trapUntil > now) return null;
    if (order === 'patrol' && distanceSquared(ally, plan.goal) < 0.5) {
      [plan.start, plan.goal] = [plan.goal, plan.start];
      plan.path = [];
    }
    let anchor = plan.goal;
    if (order === 'follow' && mouse.hp) {
      // Fan out in an open room. Collapse onto the route in a narrow passage.
      const slot = { x: mouse.x + plan.offsetX, y: mouse.y + plan.offsetY };
      anchor = terrainHit(map, mouse.x, mouse.y, slot.x, slot.y, (x, y) => !walkable(x, y)) === null ? slot : mouse;
    }
    const speed = def.speed * (ally.bonusUntil > now ? 1.12 : 1) * (ally.slowUntil > now ? 0.55 : 1);
    if (order === 'retreat' || order === 'home') {
      if (distanceSquared(ally, anchor) < 1 || (!walkable(anchor.x, anchor.y) && distanceSquared(ally, anchor) <= 2)) ally.order = 'defend';
      else if (order === 'retreat') {
        navigate(ally, plan, anchor, speed * 1.25, now);
        return null;
      }
    }
    assist(ally, def, now);
    const pursue = order === 'attack' ? 11 : order === 'guard' ? 2 : order === 'hold' ? 0 : 5;
    let target;
    let nearest = Math.max(def.range, pursue) ** 2;
    for (const enemy of enemies.values()) {
      const distance = distanceSquared(ally, enemy);
      if (distance > nearest || !enemy.hp) continue;
      if (distance > def.range ** 2 && order !== 'attack' && distanceSquared(anchor, enemy) > pursue ** 2) continue;
      if (!canShoot(ally, enemy, 'rabbit')) continue;
      target = enemy;
      nearest = distance;
    }
    if (target && nearest <= def.range ** 2) return target;
    if (order !== 'hold' && (target || distanceSquared(ally, anchor) > (anchor === mouse ? 1 : 0.3) ** 2)) {
      navigate(ally, plan, target ?? anchor, speed, now);
    }
    return null;
  }

  return { command, step, behave, walkable };
}
