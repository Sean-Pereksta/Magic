import { distanceSquared as d2, terrainHit } from './navigation.mjs';

// Perception and tactics run on the simulation clock. Only observations are
// remembered: no trail, report or destination retains a live entity reference.
export const HUNT_RULES = {
  easy:       { hp: 1.20, speed: 1.06, sprint: 5.2,  power: 1.15, breach: 1.20, hearing: 14, memory: 35000, coordination: 2 },
  normal:     { hp: 2.00, speed: 1.19, sprint: 7.25, power: 1.45, breach: 1.55, hearing: 22, memory: 75000, coordination: 3 },
  hard:       { hp: 2.15, speed: 1.27, sprint: 7.7,  power: 1.50, breach: 1.70, hearing: 28, memory: 120000, coordination: 5 },
  nightmare:  { hp: 2.35, speed: 1.37, sprint: 8.15, power: 1.55, breach: 1.95, hearing: 36, memory: 180000, coordination: 7 },
  apocalypse: { hp: 2.55, speed: 1.44, sprint: 8.6,  power: 1.60, breach: 2.10, hearing: 42, memory: 210000, coordination: 9 },
};
const spot = p => ({ x: Math.round(p.x), y: Math.round(p.y) });
const economic = new Set(['generator', 'farm', 'storage', 'depot']);
const signs = ['hidden', 'suspected', 'tracked', 'chased'];
const roles = ['search', 'pursuit', 'raid', 'siege', 'ambush', 'reserve'];

// Squad members enter through one opening in succession. Later groups
// approach from other entrances and specialize according to discovered bases.
export function scheduleHorde(wave, count, lane, lanes, schedule, alerted) {
  const members = Math.min(54, count + 3 + Math.min(wave, 10));
  const choices = {
    search: ['scout', 'rat', wave >= 2 ? 'tracker' : 'rat', wave >= 3 ? 'runner' : 'rat'],
    pursuit: ['tracker', 'runner', 'rat', 'runner'],
    raid: ['scout', 'thief', 'thief', 'stink'],
    siege: ['armored', wave >= 4 ? 'ox' : 'rat', wave >= 6 ? 'sapper' : 'stink', wave >= 6 ? 'mender' : 'rat'],
    ambush: ['burrow', 'tracker', 'runner', 'vulture'],
    reserve: ['captain', 'armored', 'rat', 'mender'],
  };
  for (let i = 0; i < members; i++) {
    const group = Math.floor(i / 4);
    const slot = i % 4;
    const role = group === 0 ? 'search' : roles[(group + wave) % Math.min(roles.length, wave + 1)];
    const mission = alerted && group % 3 === 1 ? 'siege' : role;
    const type = wave >= 5 && i === 7 ? 'king' : choices[mission][slot];
    schedule(type, group * 685 + slot * 280, (lane + group) % lanes, mission, group);
  }
}

// A multi-source flood travels down corridors and wraps corners. Dense
// architecture attenuates sounds much faster than an open passage. Keep only
// the loudest source at each cell, so a decoy can mask nearby movement.
function acoustics(map, structures) {
  const n = map.size, size = n * n;
  const source = new Int32Array(size), level = new Uint8Array(size);
  const index = p => Math.round(p.y) * n + Math.round(p.x);
  const buckets = Array.from({length: 42}, () => []);
  function update(noises) {
    level.fill(0);
    function add(i, power, id) {
      if (power <= 0 || level[i] >= power) return;
      source[i] = id;
      level[i] = power;
      buckets[power].push(i);
    }
    for (let i = 0; i < noises.length; i++) {
      add(index(noises[i]), Math.floor(noises[i].volume) + 1, i);
    }
    function transmit(i, power, id) {
      if (power <= level[i]) return;
      const wall = map.tiles[Math.floor(i / n)][i % n] === '#';
      add(i, power - (wall ? 6 : structures.has(i) ? 2 : 0), id);
    }
    for (let v = 41; v > 0; v--) {
      const bucket = buckets[v];
      for (const i of bucket) {
        if (level[i] !== v || v === 1) continue;
        const x = i % n;
        if (x > 0) transmit(i - 1, v - 1, source[i]);
        if (x < n - 1) transmit(i + 1, v - 1, source[i]);
        if (i >= n) transmit(i - n, v - 1, source[i]);
        if (i < size - n) transmit(i + n, v - 1, source[i]);
      }
      bucket.length = 0;
    }
  }
  return { update, sample: p => level[index(p)] ? source[index(p)] : -1 };
}

// Static routes are shared across squads. Doors and player structures are
// handled at contact. Budget route construction so a new report cannot
// trigger a full-world search per enemy on the same tick.
function navigator(map, structures) {
  const n = map.size, cells = n * n, queue = new Int32Array(cells), walk = new Uint8Array(cells);
  const cell = p => Math.round(p.y) * n + Math.round(p.x);
  const cache = new Map();
  for (let y = 0; y < n; y++) for (let x = 0; x < n; x++) {
    walk[y * n + x] = Number(!'#~'.includes(map.tiles[y][x]));
  }
  let budget = 0;
  function step(enemy, goal) {
    const start = cell(enemy), end = cell(goal);
    if (!walk[end]) return null;
    let next = cache.get(end);
    if (!next) {
      if (!budget) return null;
      budget--;
      // Keep enough fields for every active actor. Recycle the oldest
      // direction grid so moving reports do not allocate on every update.
      if (cache.size >= 80) {
        const oldest = cache.keys().next().value;
        next = cache.get(oldest);
        cache.delete(oldest);
      } else next = new Uint16Array(cells);
      next.fill(65535);
      next[end] = end;
      queue[0] = end;
      let head = 0, tail = 1;
      function add(i, from) {
        if (!walk[i] || next[i] !== 65535) return;
        next[i] = from;
        queue[tail++] = i;
      }
      while (head < tail) {
        const i = queue[head++];
        add(i + 1, i); add(i - 1, i); add(i + n, i); add(i - n, i);
      }
    } else cache.delete(end);
    cache.set(end, next);
    const index = enemy.aiCell === start ? start : next[start];
    if (index === 65535) return null;
    return { x: index % n, y: Math.floor(index / n), cell: index, barrier: structures.get(index) };
  }
  return { step, reset: () => { budget = 3; } };
}

export function createHunt({ map, difficulty, structures, team, allies, enemies, event, random }) {
  const rules = HUNT_RULES[difficulty];
  const nav = navigator(map, structures);
  const sound = acoustics(map, structures);
  const minds = new WeakMap(), attention = new WeakMap(), alarms = new WeakMap();
  const trails = [], observations = [], noise = [], blasts = [], reports = [], patrols = new Map();
  const danger = new Map(), visited = new Map();
  const now = { time: 0, tick: 0 };
  let serial = 0, nextHelp = 0;
  const clear = (a, b) => terrainHit(map, a.x, a.y, b.x, b.y,
    (x, y) => '#~'.includes(map.tiles[y]?.[x] ?? '#') || (structures.has(y * map.size + x)
      && (x !== Math.round(b.x) || y !== Math.round(b.y)))) === null;
  const roomAt = p => map.roomAt(Math.round(p.x), Math.round(p.y));
  const near = (a, b, radius) => d2(a, b) <= radius ** 2;
  const valid = p => p && p.until > now.time;
  const remember = (p, life, kind) => ({ ...spot(p), kind, until: now.time + life });
  const protectedBy = (target, kind, radius) => {
    for (const b of structures.values()) if (b.type === kind && b.readyAt <= now.time
      && b.disabledUntil <= now.time && near(target, b, radius)) return true;
    return false;
  };
  function alert(mouse, level) {
    const previous = attention.get(mouse);
    if (previous?.until > now.time && previous.level > level) return;
    attention.set(mouse, { until: now.time + (level === 3 ? 650 : 1900), level });
    if (mouse.detection !== signs[level]) {
      mouse.detection = signs[level];
      event('detected', mouse, { entityId: mouse.id, kind: mouse.detection });
    }
  }
  function observe(mouse) {
    if (!(attention.get(mouse)?.until > now.time)) mouse.detection = 'hidden';
    const p = spot(mouse), ground = map.surface(p.x, p.y);
    const moving = mouse.vx || mouse.vy;
    const volume = moving ? (mouse.sneak ? 2 : mouse.running ? 12 : 5) : 0;
    mouse.noise = mouse.noiseUntil > now.time ? 16
      : ground === 'carpet' ? volume * .5 : (ground === 'wood' && volume && random() < .08) ? 13 : volume;
    if (mouse.noise) noise.push({ ...p, volume: mouse.noise, mouse: mouse.id });
    if (ground === 'water') {
      for (const t of trails) if (t.mouse === mouse.id && t.born > now.time - 4000) t.until = 0;
      return;
    }
    if (!moving) return;
    const lifetime = (mouse.sneak ? 4200 : mouse.running ? 16000 : 10800)
      * (ground === 'snow' || ground === 'flour' ? 1.65 : 1) * (protectedBy(mouse, 'diffuser', 6) ? .5 : 1);
    trails.push({ ...remember(p, lifetime, 'tracking'), born: now.time, mouse: mouse.id });
  }
  function pulse(time, tick) {
    now.time = time; now.tick = tick;
    nav.reset();
    if (tick % 5 !== 1) return;
    for (const list of [trails, reports, observations, blasts]) {
      for (let i = list.length - 1; i >= 0; i--) if (!valid(list[i])) list.splice(i, 1);
    }
    for (const [id, route] of patrols) if (!valid(route)) patrols.delete(id);
    for (const [id, until] of danger) if (until <= time) danger.delete(id);
    noise.length = 0;
    noise.push(...blasts);
    for (const mouse of team.values()) if (mouse.hp) observe(mouse);
    for (const b of structures.values()) {
      if (b.readyAt > time || b.disabledUntil > time) continue;
      const volume = b.type === 'decoy' ? 32 : b.type === 'generator' ? 10 :
        (b.lastHitAt > time - 1000 || (b.lastAttackAt > time - 1000 && b.lastAttackKind)) ? 30 : 0;
      if (volume) noise.push({ ...spot(b), volume });
      if (b.type !== 'alarm' || alarms.get(b) > time) continue;
      for (const e of enemies.values()) if (near(e, b, 14)) {
        alarms.set(b, time + 6500);
        event('alarm', b, { entityId: b.id, kind: e.type });
        b.alarmUntil = time + 2200;
        break;
      }
    }
    sound.update(noise);
  }
  function see(e, target, radius) {
    const distance = d2(e, target);
    if (!target.hp || distance > radius ** 2) return false;
    const cover = structures.get(Math.round(target.y) * map.size + Math.round(target.x));
    if (cover && cover !== target && !(target.climbHeight > 0)) return false;
    if (distance > 2.4 ** 2) {
      const forward = Math.cos(e.facing) * (target.x - e.x) + Math.sin(e.facing) * (target.y - e.y);
      if (forward < -.08 * Math.sqrt(distance) && e.type !== 'vulture') return false;
      if (distance > (.5 * radius) ** 2 && protectedBy(target, 'canopy', 5)) return false;
    }
    return clear(e, target);
  }
  function clue(e, brain) {
    const cat = e.type === 'cat';
    const heard = noise[sound.sample(e)];
    if (heard && near(e, heard, cat ? rules.hearing : 18) && !near(e, heard, .9)) {
      if (heard.mouse) alert(team.get(heard.mouse), 1);
      if (cat && !valid(brain.lead) && !valid(brain.lastSeen)) brain.listenUntil = now.time + 600;
      return remember(heard, 5800, 'investigating');
    }
    if (!cat && e.type !== 'tracker') return;
    for (let i = trails.length - 1; i >= 0; i--) {
      const t = trails[i];
      if (t.born <= brain.trailAt || !near(e, t, cat ? 7.5 : 5.5) || !clear(e, t)) continue;
      brain.trailAt = t.born;
      alert(team.get(t.mouse), 2);
      return remember(t, 5300, 'tracking');
    }
  }
  function signal(e, brain, target) {
    if (e.signalUntil) {
      if (e.lastHitAt > brain.started) {
        e.signalUntil = 0;
        brain.nextSignal = now.time + 3000;
      } else if (now.time >= e.signalUntil) {
        reports.unshift({ ...brain.message, until: now.time + rules.memory });
        if (reports.length > 6) reports.pop();
        event('report', e, { entityId: e.id, kind: brain.message.kind });
        e.signalUntil = 0;
        brain.nextSignal = now.time + 14000;
      }
    } else if (target && !(brain.nextSignal > now.time)) {
      brain.message = remember(target, rules.memory, target.type ? 'base' : 'sighting');
      brain.started = now.time;
      e.signalUntil = now.time + (e.type === 'captain' ? 2600 : 2050);
      event('signal', e, { entityId: e.id, until: e.signalUntil });
    }
  }
  function patrol(e, brain) {
    const route = patrols.get(brain.squad);
    if (valid(route) && !near(e, route, 2.5)) return route;
    if (route) visited.set(route.roomId, now.time);
    let best, score = Infinity;
    for (const room of map.rooms) {
      const pos = { x: room.cx, y: room.cy };
      const distance = Math.sqrt(d2(e, pos));
      if (distance < 5) continue;
      const age = now.time - (visited.get(room.id) ?? -90000);
      // Search the high-traffic central halls first without consulting the
      // spawn list, which is deliberately different across world seeds.
      const interior = (e.type === 'cat' || e.type === 'scout') && now.time < 75000
        ? .55 * Math.hypot(room.cx - map.size / 2, room.cy - map.size / 2) : 0;
      const cost = distance * .52 + random() * 27 + interior - Math.min(70, age / 1500)
        + (danger.get(room.id) > now.time ? 24 : 0);
      if (cost < score) { best = room; score = cost; }
    }
    if (!best) return;
    const goal = { x: best.cx, y: best.cy, roomId: best.id, until: now.time + 45000, kind: 'roaming' };
    visited.set(best.id, now.time);
    patrols.set(brain.squad, goal);
    return goal;
  }
  function investigate(e, b, report) {
    const room = roomAt(report);
    if (!room || roomAt(e) === room) return report;
    // Different squads take separate doors. Avoid exits where defenders
    // forced the Cat to withdraw, then search the room before moving on.
    const exits = room.exits;
    const entry = exits[(b.group + b.flank) % exits.length];
    if (!entry || near(e, entry, 1.5)) return report;
    return { ...spot(entry), kind: e.type === 'cat' ? 'intercepting' : 'flanking' };
  }
  // Burrow rats travel between the eight established wave entrances. They
  // cannot tunnel under a player's settlement or emerge on top of a mouse.
  function tunnel(e, b, report) {
    if (b.usedTunnel || !map.spawns.some(p => near(e, p, 2.5))) return false;
    let destination, best = Math.sqrt(d2(e, report)) - 35;
    for (const p of map.spawns) {
      const distance = Math.sqrt(d2(p, report));
      if (distance >= best || [...team.values()].some(m => m.hp && near(p, m, 14))) continue;
      best = distance;
      destination = p;
    }
    if (!destination) return false;
    if (!e.digUntil) {
      e.digUntil = now.time + 2200;
      e.intent = 'digging';
      event('dig', e, { entityId: e.id, until: e.digUntil });
    } else if (e.digUntil <= now.time) {
      b.usedTunnel = true;
      Object.assign(e, spot(destination), { previousX: destination.x, previousY: destination.y, aiCell: null, digUntil: 0 });
      event('emerge', e, { entityId: e.id });
    }
    return true;
  }
  function plan(e, b) {
    const cat = e.type === 'cat', t = now.time;
    const radius = e.type === 'scout' || e.type === 'vulture' ? 15 : cat ? 12 : 9;
    let mouse, structure, troop;
    for (const m of team.values()) if (see(e, m, m.sneak ? radius * .55 : radius)
      && (!mouse || d2(e, m) < d2(e, mouse))) mouse = m;
    for (const a of allies.values()) if (see(e, a, a.order === 'hide' ? 2.5 : 5)
      && (!troop || d2(e, a) < d2(e, troop))) troop = a;
    let value = Infinity;
    for (const s of structures.values()) {
      const score = d2(e, s) + s.hp * .035 - (e.role === 'raid' && economic.has(s.type) ? 24 : 0);
      if (score < value && see(e, s, radius)) { value = score; structure = s; }
    }
    b.victim = null;
    b.destination = null;
    if (mouse) {
      alert(mouse, 3);
      b.lastSeen = remember(mouse, cat ? 11200 : 5200, 'searching');
      if (cat && (mouse.vx || mouse.vy)) {
        const room = roomAt(mouse);
        if (room) {
          const exit = room.exits.find(p => near(mouse, p, 3.5)
            && mouse.vx * (p.x - mouse.x) + mouse.vy * (p.y - mouse.y) > 0);
          if (exit) {
            b.lastSeen = remember(exit, 11000, 'intercepting');
            if (b.crossing !== exit) {
              b.crossing = exit;
              b.routes.set(exit, (b.routes.get(exit) || 0) + 1);
            }
          } else b.crossing = null;
        }
      }
    }
    if (e.type === 'scout' || e.type === 'captain') {
      signal(e, b, structure || mouse);
      if (e.signalUntil) { e.intent = 'signalling'; return; }
    }
    if (cat && e.hp <= .35 * e.maxHp && !e.enraged) {
      e.enraged = true;
      b.retreat = null;
      event('enraged', e, { entityId: e.id });
    }
    if (cat && !e.enraged && e.lastHitAt >= t - 700 && !(b.nextRetreat > t)) {
      if (!b.exposure) b.exposure = { hp: e.hp, at: t };
      if (b.exposure.hp - e.hp > 95 && rules.coordination >= 4) {
        b.exposure = null;
        b.flank++;
        b.nextRetreat = t + 30000;
        const room = roomAt(e);
        if (room) danger.set(room.id, t + rules.memory);
        b.retreat = remember(b.origin, 2700, 'recovering');
        if (structure) b.base = remember(structure, rules.memory, 'besieging');
      } else if (t - b.exposure.at > 4400) b.exposure = null;
    }
    if (valid(b.retreat)) { b.destination = b.retreat; e.intent = 'recovering'; return; }
    if (structure) b.base = remember(structure, cat ? rules.memory : 5300, 'besieging');
    if ((mouse || structure) && t >= nextHelp && e.type !== 'scout') {
      nextHelp = t + 1000;
      observations.unshift({ ...remember(mouse || structure, 6700, 'reinforcing'), source: spot(e) });
    }
    // Don't walk against a roof forever trying to touch its occupant. Break
    // the support, even if there are cheaper targets elsewhere in the room.
    const support = mouse && structures.get(Math.round(mouse.y)*map.size + Math.round(mouse.x));
    const target = e.role === 'raid' && structure && economic.has(structure.type) ? structure
      : support || mouse || (troop && near(e, troop, 3) ? troop : null) || structure || troop;
    if (target) {
      if (e.digUntil) e.digUntil = 0;
      b.victim = target;
      e.intent = target === structure || support ? 'besieging' : (cat && !near(e, target, 8) ? 'stalking' : 'chasing');
      if (cat && target === mouse) {
        if (b.prey !== mouse.id || t-b.contact > 900) b.sprintAt = t + 450;
        b.prey = mouse.id;
        b.contact = t;
        b.sprinting = t >= b.sprintAt && (t-b.sprintAt)%5000 < 3900;
      }
      if (cat && target === mouse && !near(e, target, 2.8) && rules.coordination >= 3) {
        const ahead = { x: mouse.x + mouse.vx * .45, y: mouse.y + mouse.vy * .45 };
        if (clear(e, ahead) && clear(mouse, ahead)) {
          b.intercept = ahead;
          e.intent = 'intercepting';
        }
      }
      return;
    }
    if (valid(b.lastSeen)) {
      if (!near(e, b.lastSeen, 1.2)) { b.destination = b.lastSeen; e.intent = b.lastSeen.kind; return; }
      if (cat && b.routes.get(b.crossing) >= 2) b.waitUntil = t + 1800;
      b.lastSeen = null;
    }
    if (b.waitUntil > t) { e.intent = 'ambushing'; e.facing += .4; return; }
    const lead = clue(e, b);
    if (lead) b.lead = lead;
    if (b.listenUntil > t) {
      e.intent = 'listening';
      e.facing = Math.atan2(b.lead.y - e.y, b.lead.x - e.x);
      return;
    }
    if (valid(b.lead) && near(e, b.lead, 1.1)) b.lead = null;
    if (valid(b.base) && near(e, b.base, 1.5)) b.base = null;
    const assistance = observations.find(p => near(e, p.source, 9 + rules.coordination) && !near(e, p, 1));
    const report = reports.find(p => !b.cleared.has(p)
      && (cat || b.group % 10 < rules.coordination + Math.floor(t / 160000)));
    if (report && e.type === 'burrow' && tunnel(e, b, report)) return;
    if (e.digUntil) e.digUntil = 0;
    if (report && near(e, report, 2)) {
      b.cleared.add(report);
      if (e.role === 'ambush') b.waitUntil = t + 3600;
    }
    if (valid(b.lead)) b.destination = b.lead;
    else if (assistance) b.destination = assistance;
    else if (valid(b.base)) b.destination = investigate(e, b, b.base);
    else if (report && !b.cleared.has(report)) b.destination = investigate(e, b, report);
    else b.destination = patrol(e, b);
    e.intent = b.destination?.kind ?? 'roaming';
  }
  function decide(e) {
    let b = minds.get(e);
    if (!b) {
      const index = serial++;
      b = { index, squad: e.squad ?? index, group: e.group ?? 0, routes: new Map(), cleared: new WeakSet(), origin: spot(e),
        flank: 0, trailAt: -1 };
      minds.set(e, b);
    }
    if (!b.planned || (now.tick + b.index) % 5 === 0 || (b.victim && !b.victim.hp)) {
      b.intercept = null;
      plan(e, b);
      b.planned = true;
    }
    if (b.victim && clear(e, b.victim)) return { target: b.victim, intercept: b.intercept,
      sprinting: !!b.sprinting && team.has(b.victim.id) };
    if (!b.destination) return {};
    const route = nav.step(e, b.destination);
    return { route, target: route?.barrier };
  }
  return {
    pulse, decide, protectedBy, scheduleHorde,
    get alerted() { return reports.some(valid); },
    blast(p) { blasts.push({ ...remember(p, 1500, 'investigating'), volume: 40 }); },
  };
}
