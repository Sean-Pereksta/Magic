export const PULSE_MS = 15_000;
export const CLAIM_MS = 5_000;
export const CLASH_MS = 2_400;
export const MATCH_MS = 15 * 60_000;
export const QUIZ_WAVE_MS = 45_000;
export const QUIZ_RECRUITMENT_BLOCK_MS = 20_000;

const CAPITAL_RELOCATION_MS = 30_000;
const BOT_QUIZ_WINDOW_MS = 24_000;
const BRACE_MS = PULSE_MS * 2;
const FACTION_DRAFT_CAP = 6;
const NATURAL_RECRUITMENT_CAP = 6;
const DEFAULT_GARRISON_CAP = 10;
const MAX_EVENTS = 24;
const SHORTER_MARCH_MS = 2_000;
const BOT_SKILL = {
  starter: { activity: 0.75, answers: 0.43, answerMin: 9_000, answerMax: 21_000 },
  standard: { activity: 0.93, answers: 0.66, answerMin: 6_000, answerMax: 18_000 },
  veteran: { activity: 1, answers: 0.84, answerMin: 4_000, answerMax: 15_000 }
};

function keyed(entries = []) {
  return Object.assign(Object.create(null), Object.fromEntries(entries));
}

function randomUnit(seed, ...parts) {
  let hash = 2166136261;
  for (const character of [seed, ...parts].join('|')) {
    hash ^= character.codePointAt(0);
    hash = Math.imul(hash, 16777619);
  }
  hash ^= hash >>> 16;
  return (hash >>> 0) / 0x100000000;
}

function getSeat(state, seatId) {
  return state.seats.find(seat => seat.id === seatId);
}

function getRoute(state, from, to) {
  return state.neighbors[from]?.find(route => route.to === to);
}

function opponents(state, territoryId, seatId) {
  return state.neighbors[territoryId].filter(route =>
    state.territories[route.to].owner !== seatId
  );
}

function error(message) {
  return { ok: false, error: message };
}

function record(state, event) {
  state.events.push({ ...event, at: state.now });
  if (state.events.length > MAX_EVENTS) state.events.shift();
}

function counts(state) {
  const lands = keyed(state.seats.map(seat => [seat.id, 0]));
  for (const territory of Object.values(state.territories)) {
    if (territory.owner) lands[territory.owner] += 1;
  }
  return lands;
}

function accrueScore(state, elapsed) {
  const ms = elapsed - state.now;
  if (ms <= 0) return;
  const lands = counts(state);
  for (const seat of state.seats) state.scoringMs[seat.id] += ms * lands[seat.id];
}

function reachableTerritories(state, seat, omit = null) {
  const start = seat.capital;
  const supplied = new Set();
  if (!start || start === omit || state.territories[start].owner !== seat.id || state.contests[start]) return supplied;
  const queue = [start];
  supplied.add(start);
  for (let index = 0; index < queue.length; index += 1) {
    for (const { to } of state.neighbors[queue[index]]) {
      if (to === omit || supplied.has(to) || state.territories[to].owner !== seat.id || state.contests[to]) continue;
      supplied.add(to);
      queue.push(to);
    }
  }
  return supplied;
}

function refreshSupply(state) {
  for (const territory of Object.values(state.territories)) territory.supplied = false;
  for (const seat of state.seats) {
    for (const id of reachableTerritories(state, seat)) state.territories[id].supplied = true;
  }
}

function standingRows(state) {
  const lands = counts(state);
  return state.seats.map((seat, index) => ({
    seatId: seat.id,
    land: lands[seat.id],
    territorySeconds: state.scoringMs[seat.id] / 1_000,
    index
  })).sort((a, b) => b.land - a.land || b.territorySeconds - a.territorySeconds || a.index - b.index)
    .map(({ index, ...row }) => row);
}

function ensureEliminations(state) {
  const lands = counts(state);
  for (const seat of state.seats) {
    if (seat.eliminated || lands[seat.id] > 0 ||
        state.marches.some(march => march.seatId === seat.id) ||
        Object.values(state.contests).some(contest => contest.forces[seat.id] > 0)) continue;
    seat.eliminated = true;
    seat.token = false;
    delete state.orders[seat.id];
    record(state, { type: 'eliminated', seatId: seat.id });
  }
}

export function createMatch({
  map, seats, seed = 'history-rush', chapterId = null, durationMs = MATCH_MS, difficulty = 'standard', autoBotQuiz = true
} = {}) {
  if (!map || !Array.isArray(map.territories) || !Array.isArray(map.routes) || !Array.isArray(seats)) {
    throw new TypeError('A map and seats are required.');
  }
  if (seats.length < 2 || seats.length > 4 || !Number.isSafeInteger(durationMs) || durationMs <= 0) {
    throw new RangeError('A match needs two to four seats and a positive duration.');
  }

  const starts = map.starts?.[seats.length];
  if (!Array.isArray(starts) || starts.length !== seats.length) throw new Error('The map does not support this seat count.');
  const territories = keyed();
  const neighbors = keyed();
  for (const region of map.territories) {
    if (typeof region.id !== 'string' || !region.id || territories[region.id]) throw new Error('Region IDs must be distinct strings.');
    const garrisonCap = Number.isInteger(region.garrisonCap) && region.garrisonCap >= 2
      ? region.garrisonCap : DEFAULT_GARRISON_CAP;
    territories[region.id] = {
      owner: null, troops: 0, supplied: false, garrisonCap,
      naturalRecruitmentCap: Math.min(garrisonCap, NATURAL_RECRUITMENT_CAP),
      braceUntil: null, recruitmentBlockedUntil: null
    };
    neighbors[region.id] = [];
  }

  for (const { from, to, seconds, kind } of map.routes) {
    if (!neighbors[from] || !neighbors[to] || from === to || neighbors[from].some(route => route.to === to) ||
        !Number.isFinite(seconds) || seconds <= 0) throw new Error('Every route must connect two distinct map regions.');
    const travelMs = Math.max(1_000, Math.round(seconds * 1_000));
    neighbors[from].push({ to, travelMs, kind });
    neighbors[to].push({ to: from, travelMs, kind });
  }

  const usedIds = new Set();
  const participants = seats.map((seat, index) => {
    if (typeof seat?.id !== 'string' || !seat.id || usedIds.has(seat.id)) throw new Error('Seat IDs must be distinct strings.');
    usedIds.add(seat.id);
    const { capital, holdings } = starts[index];
    const startingHoldings = [capital, ...holdings];
    if (startingHoldings.some(id => !territories[id] || territories[id].owner) ||
        new Set(startingHoldings).size !== startingHoldings.length) throw new Error('Starting holdings must be distinct map regions.');
    for (const id of startingHoldings) {
      const territory = territories[id];
      territory.owner = seat.id;
      territory.troops = Math.min(territory.garrisonCap, id === capital ? 4 : 3);
    }
    const selectedDifficulty = seat.difficulty ?? difficulty;
    return {
      id: seat.id, name: String(seat.name || `Faction ${index + 1}`).trim().slice(0, 40), bot: Boolean(seat.bot),
      capital, token: false, difficulty: Object.hasOwn(BOT_SKILL, selectedDifficulty) ? selectedDifficulty : 'standard',
      relocateAt: null, eliminated: false
    };
  });

  const state = {
    mapId: map.id, chapterId: chapterId ?? map.chapters?.[0]?.id ?? null, seed: String(seed),
    seats: participants, territories, neighbors,
    now: 0, endsAt: durationMs, nextPulseAt: PULSE_MS,
    nextBotQuizAt: autoBotQuiz ? QUIZ_WAVE_MS + BOT_QUIZ_WINDOW_MS : Infinity,
    phase: 'playing', draw: false, winner: null,
    marches: [], contests: keyed(), events: [], orders: keyed(), nextMarchId: 1,
    draftOffsets: keyed(participants.map(seat => [seat.id, 0])),
    scoringMs: keyed(participants.map(seat => [seat.id, 0]))
  };

  refreshSupply(state);
  record(state, { type: 'started', mapId: state.mapId });
  return state;
}

function checkOrder(state, seatId, { from, to, troops }) {
  const seat = getSeat(state, seatId);
  if (state.phase !== 'playing' || !seat || seat.eliminated) return error('This faction cannot march.');
  if (typeof from !== 'string' || typeof to !== 'string') return error('Choose a valid route.');
  const source = state.territories[from];
  const target = state.territories[to];
  if (!source || source.owner !== seatId || state.contests[from]) return error('Choose an uncontested holding you control.');
  if (!target || !getRoute(state, from, to)) return error('Choose a neighboring territory connected by a route.');
  if (target.owner === seatId && !state.contests[to] && target.troops >= target.garrisonCap) return error('That friendly garrison is full.');
  if (!Number.isInteger(troops) || troops < 1 || troops >= source.troops) return error('Leave at least one troop behind.');
  return { ok: true };
}

export function submitOrder(state, seatId, order = {}) {
  if (!order || typeof order !== 'object') return error('Choose a route and a troop count.');
  const result = checkOrder(state, seatId, order);
  if (!result.ok) return result;
  const { from, to, troops } = order;
  const existing = state.orders[seatId];
  const hastened = Boolean(existing?.from === from && existing?.to === to && existing.hastened);
  state.orders[seatId] = { from, to, troops, hastened };
  return { ok: true, dispatchAt: state.nextPulseAt };
}

export function sendMarch(state, seatId, order = {}) {
  const { from, to } = order ?? {};
  if (typeof from !== 'string' || typeof to !== 'string') return error('Choose a valid route.');
  const source = state.territories[from];
  const target = state.territories[to];
  const movable = (source?.troops ?? 0) - 1;
  const troops = target && target.owner === seatId && !state.contests[to]
    ? Math.min(movable, target.garrisonCap - target.troops) : movable;
  const valid = checkOrder(state, seatId, { from, to, troops });
  if (!valid.ok) return valid;
  const queued = state.orders[seatId];
  const hastened = queued?.from === from && queued.to === to && queued.hastened;
  if (queued?.from === from) delete state.orders[seatId];
  const march = startMarch(state, seatId, { from, to, troops, hastened });
  return { ok: true, troops, arrivesAt: march.arrivesAt };
}

export function cancelOrder(state, seatId) {
  if (state.phase !== 'playing' || !state.orders[seatId]) return error('No march is queued.');
  delete state.orders[seatId];
  return { ok: true };
}

function checkQuizTerritory(state, seatId, regionId, now = state.now) {
  const seat = getSeat(state, seatId);
  const territory = typeof regionId === 'string' ? state.territories[regionId] : null;
  if (state.phase !== 'playing' || !seat || seat.eliminated) return error('This faction cannot recruit.');
  if (territory?.owner !== seatId || state.contests[regionId]) return error('Choose an uncontested holding you control.');
  if (territory.recruitmentBlockedUntil > now) return {
    ...error('This holding is on a recruitment cooldown.'),
    recruitmentBlockedUntil: territory.recruitmentBlockedUntil
  };
  return { ok: true, territory };
}

export function territoryQuizAvailability(state, seatId, regionId, now = state.now) {
  const { territory, ...availability } = checkQuizTerritory(state, seatId, regionId, now);
  if (territory && territory.troops >= territory.garrisonCap) return error('This garrison is full.');
  return availability;
}

export function territoryQuestionReward({ difficulty, type } = {}) {
  if (difficulty !== 'challenge') return 1;
  return type === 'timeline' ? 3 : 2;
}

export function resolveTerritoryQuiz(state, seatId, regionId, { correct, difficulty, type } = {}) {
  const result = checkQuizTerritory(state, seatId, regionId);
  if (!result.ok) return result;
  const { territory } = result;
  if (correct === true) {
    const troopsAdded = Math.min(territoryQuestionReward({ difficulty, type }), territory.garrisonCap - territory.troops);
    territory.troops += troopsAdded;
    if (troopsAdded > 0) record(state, { type: 'quiz-recruited', seatId, territoryId: regionId, troops: troopsAdded });
    return { ok: true, troopsAdded };
  }
  if (correct !== false) return error('Submit a valid answer.');
  territory.recruitmentBlockedUntil = state.now + QUIZ_RECRUITMENT_BLOCK_MS;
  record(state, { type: 'quiz-cooldown', seatId, territoryId: regionId });
  return { ok: true, troopsAdded: 0, recruitmentBlockedUntil: territory.recruitmentBlockedUntil };
}

export function grantToken(state, seatId) {
  const seat = getSeat(state, seatId);
  if (state.phase !== 'playing' || !seat || seat.eliminated) return error('This faction cannot receive a command token.');
  if (seat.token) return error('This faction already has a command token.');
  seat.token = true;
  return { ok: true };
}

export function spendToken(state, seatId, action = {}) {
  const seat = getSeat(state, seatId);
  if (state.phase !== 'playing' || !seat?.token || seat.eliminated) return error('This faction has no command token.');
  const { kind, target } = action ?? {};
  if (typeof target !== 'string') return error('Choose a valid command target.');
  const territory = state.territories[target];
  if (kind === 'draft') {
    if (territory?.owner !== seatId || !territory.supplied) {
      return error('Choose a supplied holding you control.');
    }
    if (territory.troops >= territory.naturalRecruitmentCap) {
      return error('This holding has reached its draft limit.');
    }
    if (territory.recruitmentBlockedUntil > state.now) return error('This holding is on a recruitment cooldown.');
    territory.troops += 1;
  } else if (kind === 'hasten') {
    const order = state.orders[seatId];
    const march = state.marches.find(entry => entry.seatId === seatId && (entry.id === target || entry.to === target));
    if (order && (order.from === target || order.to === target) && !order.hastened) {
      order.hastened = true;
    } else if (march && !march.hastened && march.arrivesAt > state.now + 1_000) {
      march.hastened = true;
      march.arrivesAt = Math.max(state.now + 1_000, march.arrivesAt - SHORTER_MARCH_MS);
    } else return error('Choose a queued or active march eligible to speed up.');
  } else if (kind === 'brace') {
    if (territory?.owner !== seatId || state.contests[target] || territory.braceUntil > state.now) {
      return error('Choose an uncontested holding that has not already been braced.');
    }
    territory.braceUntil = state.now + BRACE_MS;
  } else return error('Unknown command token action.');
  seat.token = false;
  record(state, { type: 'token', kind, seatId, target });
  return { ok: true };
}

export function setSeatBot(state, seatId, bot, name) {
  const seat = getSeat(state, seatId);
  if (!seat) return error('This faction could not be found.');
  if (seat.bot !== Boolean(bot)) delete state.orders[seatId];
  seat.bot = Boolean(bot);
  if (typeof name === 'string' && name.trim()) seat.name = name.trim().slice(0, 40);
  return { ok: true };
}

export function relocateCapital(state, seatId, target) {
  const seat = getSeat(state, seatId);
  if (state.phase !== 'playing' || !seat || seat.eliminated || seat.capital || seat.relocateAt === null || state.now < seat.relocateAt) {
    return error('You cannot relocate your capital yet.');
  }
  if (typeof target !== 'string' || state.territories[target]?.owner !== seatId || state.contests[target]) {
    return error('Choose one of your uncontested holdings.');
  }
  seat.capital = target;
  seat.relocateAt = null;
  refreshSupply(state);
  record(state, { type: 'capital', seatId, territoryId: target });
  return { ok: true };
}

function resolveFight(state, territoryId, arrivals, reinforcements) {
  const territory = state.territories[territoryId];
  const current = state.contests[territoryId];

  if (!current && territory.owner && arrivals.every(march => march.seatId === territory.owner)) {
    for (const march of arrivals) {
      const landable = Math.min(march.troops, territory.garrisonCap - territory.troops);
      territory.troops += landable;
      if (landable < march.troops) reinforcements.push({ ...march, troops: march.troops - landable });
      record(state, { type: 'arrived', seatId: march.seatId, territoryId, troops: landable });
    }
    return;
  }

  const forces = keyed(Object.entries(current?.forces ?? {}));
  if (!current && territory.owner && territory.troops) forces[territory.owner] = territory.troops;
  for (const march of arrivals) forces[march.seatId] = (forces[march.seatId] ?? 0) + march.troops;
  const defenderBonus = current?.defenderBonus ?? (territory.owner && forces[territory.owner] > 0 && territory.braceUntil > state.now ? 2 : 0);
  territory.braceUntil = null;

  if (Object.keys(forces).length > 1 && arrivals.length) {
    // Reinforcements join a fight already in progress without resetting its clock.
    state.contests[territoryId] = {
      forces, defenderBonus, claimant: null, claimAt: null,
      resolveAt: current?.resolveAt ?? state.now + CLASH_MS
    };
    territory.troops = forces[territory.owner] ?? 0;
    record(state, { type: 'battle', territoryId, forces: { ...forces } });
    return;
  }

  const participants = Object.keys(forces).map(seatId => {
    const troops = forces[seatId];
    return { seatId, troops, effective: troops + (seatId === territory.owner ? defenderBonus : 0) };
  }).sort((a, b) => b.effective - a.effective);
  const leader = participants[0];
  const margin = leader.effective - participants.slice(1).reduce((sum, participant) => sum + participant.effective, 0);
  if (margin <= 0) {
    state.contests[territoryId] = { forces, claimant: null, claimAt: null };
    territory.troops = forces[territory.owner] ?? 0;
    return;
  }

  const remaining = Math.min(leader.troops, margin);
  if (leader.seatId === territory.owner) {
    territory.troops = Math.min(territory.garrisonCap, remaining);
    delete state.contests[territoryId];
    if (current || participants.length > 1) record(state, { type: 'defended', seatId: leader.seatId, territoryId });
    return;
  }

  const claimAt = current?.claimant === leader.seatId ? current.claimAt : state.now + CLAIM_MS;
  territory.troops = 0;
  state.contests[territoryId] = { forces: keyed([[leader.seatId, remaining]]), claimant: leader.seatId, claimAt };
  if (current?.claimant !== leader.seatId) record(state, { type: 'claiming', seatId: leader.seatId, territoryId, claimAt });
}

function resolveArrivals(state) {
  const ready = state.marches.filter(march => march.arrivesAt <= state.now);
  if (!ready.length) return false;
  state.marches = state.marches.filter(march => march.arrivesAt > state.now);
  const groups = keyed();
  for (const march of ready) (groups[march.to] ??= []).push(march);
  const reinforcements = [];
  for (const [id, arrivals] of Object.entries(groups)) resolveFight(state, id, arrivals, reinforcements);
  for (const march of reinforcements) {
    const home = state.territories[march.from];
    if (home.owner === march.seatId && !state.contests[march.from]) {
      const returned = Math.min(home.garrisonCap - home.troops, march.troops);
      home.troops += returned;
      if (returned > 0) record(state, { type: 'returned', seatId: march.seatId, territoryId: march.from, troops: returned });
    }
  }
  return true;
}

function settleClaims(state) {
  let captured = false;
  for (const [id, contest] of Object.entries(state.contests)) {
    if (!contest.claimant || contest.claimAt > state.now) continue;
    const territory = state.territories[id];
    const previousOwner = territory.owner;
    const seat = getSeat(state, previousOwner);
    if (seat?.capital === id) {
      seat.capital = null;
      seat.relocateAt = state.now + CAPITAL_RELOCATION_MS;
      record(state, { type: 'capital-lost', seatId: seat.id, territoryId: id, relocateAt: seat.relocateAt });
    }
    territory.owner = contest.claimant;
    territory.troops = Math.min(territory.garrisonCap, contest.forces[contest.claimant]);
    territory.recruitmentBlockedUntil = null;
    delete state.contests[id];
    record(state, { type: 'captured', seatId: contest.claimant, territoryId: id, previousOwner, troops: territory.troops });
    captured = true;
  }
  return captured;
}

function settleClashes(state) {
  let settled = false;
  for (const [id, contest] of Object.entries(state.contests)) {
    if (contest.resolveAt == null || contest.resolveAt > state.now) continue;
    resolveFight(state, id, [], []);
    settled = true;
  }
  return settled;
}

function processRecruitment(state, seat) {
  const candidates = [...reachableTerritories(state, seat)];
  if (!candidates.length) return 0;
  const start = state.draftOffsets[seat.id] % candidates.length;
  let drafted = 0;
  let checked = 0;
  while (checked < candidates.length && drafted < FACTION_DRAFT_CAP) {
    const territory = state.territories[candidates[(start + checked) % candidates.length]];
    checked += 1;
    if (territory.troops >= territory.naturalRecruitmentCap || territory.recruitmentBlockedUntil > state.now) continue;
    territory.troops += 1;
    drafted += 1;
  }
  state.draftOffsets[seat.id] = start + checked;
  return drafted;
}

function rivalIncoming(state, regionId, seatId) {
  return state.marches.filter(march => march.to === regionId && march.seatId !== seatId)
    .reduce((sum, march) => sum + march.troops, 0);
}

function botOrder(state, seat) {
  const { activity } = BOT_SKILL[seat.difficulty];
  if (randomUnit(state.seed, seat.id, state.now, 'active') >= activity) return;
  const candidates = [];
  for (const [from, source] of Object.entries(state.territories)) {
    if (source.owner !== seat.id || source.troops < 2 || state.contests[from]) continue;
    const incoming = rivalIncoming(state, from, seat.id);
    const available = source.troops - Math.max(1, Math.min(source.troops, incoming + 1));
    if (available < 1) continue;
    for (const { to, travelMs } of state.neighbors[from]) {
      const target = state.territories[to];
      const contest = state.contests[to];
      const enemyArrivals = rivalIncoming(state, to, seat.id);
      let troops = available;
      let value;
      if (target.owner === seat.id && !contest) {
        const room = target.garrisonCap - target.troops - 1;
        const threatened = enemyArrivals || opponents(state, to, seat.id).some(route =>
          state.territories[route.to].owner !== null && target.troops <= 2
        );
        if (room < 1 || (!threatened && (opponents(state, from, seat.id).length || !opponents(state, to, seat.id).length))) continue;
        troops = Math.min(available, room);
        value = threatened ? 8 + enemyArrivals * 1.5 : 3;
      } else {
        const enemyForce = contest
          ? Object.entries(contest.forces).reduce((sum, [id, force]) => sum + (id === seat.id ? 0 : force), 0)
          : target.troops;
        const existingForce = contest?.forces[seat.id] ?? 0;
        const needed = enemyForce + enemyArrivals - existingForce;
        const pressure = available <= needed;
        if (pressure && (seat.difficulty === 'starter' || available < Math.max(3, needed * 0.65))) continue;
        troops = Math.min(available, Math.max(2, needed + 2));
        value = 6 + (target.owner ? 0 : 3) + opponents(state, to, seat.id).length * 0.4;
        if (pressure) value -= 4;
        if (target.owner && target.owner !== seat.id) {
          const defender = getSeat(state, target.owner);
          if (seat.difficulty !== 'starter') value += defender.capital === to ? 8 : 2;
          if (seat.difficulty === 'veteran' && target.supplied) {
            value += (reachableTerritories(state, defender).size - reachableTerritories(state, defender, to).size) * 1.7;
          }
        }
      }
      const uncertainty = seat.difficulty === 'starter' ? 4 : 1.5;
      value += randomUnit(state.seed, seat.id, state.now, from, to) * uncertainty - travelMs / 7_000;
      candidates.push({ from, to, troops, value });
    }
  }
  candidates.sort((a, b) => b.value - a.value);
  if (candidates.length) submitOrder(state, seat.id, candidates[0]);
}

function spendBotToken(state, seat) {
  if (!seat.token) return;
  const threatened = Object.keys(state.territories).find(id =>
    state.territories[id].owner === seat.id && !state.contests[id] && rivalIncoming(state, id, seat.id) > 0
  );
  if (threatened && spendToken(state, seat.id, { kind: 'brace', target: threatened }).ok) return;
  const target = state.orders[seat.id]?.to;
  if (target && spendToken(state, seat.id, { kind: 'hasten', target }).ok) return;
  const draft = Object.keys(state.territories).find(id => {
    const territory = state.territories[id];
    return territory.supplied && territory.troops < territory.naturalRecruitmentCap && territoryQuizAvailability(state, seat.id, id).ok;
  });
  if (draft) spendToken(state, seat.id, { kind: 'draft', target: draft });
}

function startMarch(state, seatId, { from, to, troops, hastened = false }) {
  const route = getRoute(state, from, to);
  const travelMs = Math.max(1_000, route.travelMs - (hastened ? SHORTER_MARCH_MS : 0));
  const march = {
    id: 'march-' + state.nextMarchId, seatId,
    from, to, troops, startedAt: state.now, arrivesAt: state.now + travelMs, hastened
  };
  state.nextMarchId += 1;
  state.territories[from].troops -= troops;
  state.marches.push(march);
  record(state, { type: 'marched', ...march });
  return march;
}

function dispatchOrders(state) {
  for (const seat of state.seats) {
    const order = state.orders[seat.id];
    if (!order) continue;
    delete state.orders[seat.id];
    const { from, to } = order;
    const valid = checkOrder(state, seat.id, order);
    if (!valid.ok) {
      record(state, { type: 'order-canceled', seatId: seat.id, from, to, reason: valid.error });
      continue;
    }
    startMarch(state, seat.id, order);
  }
}

function reinforcementPulse(state) {
  const drafted = keyed();
  for (const seat of state.seats) {
    if (!seat.bot || seat.eliminated || seat.capital || seat.relocateAt === null || state.now < seat.relocateAt) continue;
    const holdings = Object.entries(state.territories)
      .filter(([id, territory]) => territory.owner === seat.id && !state.contests[id])
      .sort(([, a], [, b]) => b.troops - a.troops);
    if (holdings.length) relocateCapital(state, seat.id, holdings[0][0]);
  }
  for (const seat of state.seats) {
    drafted[seat.id] = processRecruitment(state, seat);
    if (!seat.bot || seat.eliminated) continue;
    botOrder(state, seat);
    spendBotToken(state, seat);
  }
  dispatchOrders(state);
  record(state, { type: 'recruited', drafted: { ...drafted } });
}

function resolveBotQuiz(state) {
  const waveAt = state.now - BOT_QUIZ_WINDOW_MS;
  for (const seat of state.seats) {
    if (!seat.bot || seat.eliminated || seat.token) continue;
    const { answers, answerMin, answerMax } = BOT_SKILL[seat.difficulty];
    const correct = randomUnit(state.seed, seat.id, waveAt, 'answer') < answers;
    const answerTime = answerMin + Math.floor(randomUnit(state.seed, seat.id, waveAt, 'answer-delay') * (answerMax - answerMin));
    const candidates = Object.keys(state.territories).filter(id => territoryQuizAvailability(state, seat.id, id).ok);
    candidates.sort((a, b) => opponents(state, b, seat.id).length - opponents(state, a, seat.id).length);
    const regionId = candidates[0];
    if (!regionId) continue;
    const difficulty = seat.difficulty === 'veteran' ? 'challenge' : 'standard';
    resolveTerritoryQuiz(state, seat.id, regionId, { correct, difficulty });
    record(state, { type: 'bot-answer', seatId: seat.id, territoryId: regionId, correct, answeredAt: waveAt + answerTime });
  }
}

function finishMatch(state) {
  const [first, second] = standingRows(state);
  state.phase = 'finished';
  state.draw = first.land === second.land && first.territorySeconds === second.territorySeconds;
  state.winner = state.draw ? null : first.seatId;
  state.orders = keyed();
  record(state, { type: 'finished', seatId: state.winner, draw: state.draw });
}

export function advanceMatch(state, elapsedMs) {
  if (!Number.isFinite(elapsedMs) || state.phase !== 'playing') return state;
  const stopAt = Math.min(Math.floor(elapsedMs), state.endsAt);
  while (state.now < stopAt) {
    const nextArrival = Math.min(Infinity, ...state.marches.map(march => march.arrivesAt));
    const nextClaim = Math.min(Infinity, ...Object.values(state.contests).map(contest => contest.resolveAt ?? contest.claimAt ?? Infinity));
    const next = Math.min(stopAt, state.nextPulseAt, state.nextBotQuizAt, nextArrival, nextClaim);
    accrueScore(state, next);
    state.now = next;

    const arrived = resolveArrivals(state);
    const fought = settleClashes(state);
    const captured = settleClaims(state);
    if (arrived || fought || captured) {
      refreshSupply(state);
      ensureEliminations(state);
    }

    if (state.now === state.endsAt) {
      finishMatch(state);
      break;
    }
    if (state.now === state.nextBotQuizAt) {
      state.nextBotQuizAt += QUIZ_WAVE_MS;
      resolveBotQuiz(state);
    }
    if (state.now === state.nextPulseAt) {
      state.nextPulseAt += PULSE_MS;
      reinforcementPulse(state);
    }
  }
  return state;
}

export function matchView(state) {
  const standings = standingRows(state);
  return {
    mapId: state.mapId, chapterId: state.chapterId, seed: state.seed,
    now: state.now, endsAt: state.endsAt, nextPulseAt: state.nextPulseAt,
    pulseMs: PULSE_MS, claimMs: CLAIM_MS, phase: state.phase, winner: state.winner, draw: state.draw,
    seats: state.seats.map(seat => ({ ...seat })),
    territories: Object.fromEntries(Object.entries(state.territories).map(([id, territory]) => [
      id, {
        ...territory,
        braceUntil: territory.braceUntil > state.now ? territory.braceUntil : null,
        recruitmentBlockedUntil: territory.recruitmentBlockedUntil > state.now ? territory.recruitmentBlockedUntil : null
      }
    ])),
    marches: state.marches.map(march => ({ ...march })),
    contests: Object.fromEntries(Object.entries(state.contests).map(([id, contest]) => [
      id, { ...contest, forces: { ...contest.forces } }
    ])),
    score: Object.fromEntries(standings.map(({ seatId, ...score }) => [seatId, score])),
    standings,
    events: structuredClone(state.events),
    orders: Object.fromEntries(Object.entries(state.orders).map(([id, order]) => [id, { ...order }]))
  };
}
