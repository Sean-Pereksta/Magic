// Admin SDK only. Trusted code must select the game, stable match ID, human
// roster and finish order from a completed game or a verified consensus.
// Never pass a client's payload directly to this function.
import {createHash} from 'node:crypto';

const START = 1000;
const K = 32;
const VERSION = 1;
const reserved = new Set(['trashtactics', 'cat', 'bannerlands', 'factionforge', 'constructor', 'prototype']);

function reject(code, message) {
  throw Object.assign(new Error(message), {code});
}

function documentKey(value, max) {
  return typeof value === 'string' && value.length > 0 && value.length <= max &&
    value.trim() === value && !/[\/\x00-\x1f\x7f]/.test(value) &&
    value !== '.' && value !== '..' && !/^__.*__$/.test(value);
}

function roster(players) {
  if (!Array.isArray(players) || players.length < 2 || players.length > 100) {
    reject('INVALID_RESULT', 'A ranked match requires 2 to 100 verified players.');
  }
  const uids = new Set(), names = new Set(), teams = new Map();
  const teamType = typeof players[0]?.team;
  const result = [];
  for (const player of players) {
    const {uid, username, place, team} = player ?? {};
    if (player?.guest || player?.isGuest || player?.isAnonymous || player?.bot || player?.isBot ||
        player?.verified === false || player?.emailVerified === false) {
      reject('ACCOUNT_NOT_LINKED', 'Every seat must be a verified human player.');
    }
    if (!documentKey(uid, 128) || !documentKey(username, 80) ||
        !Number.isSafeInteger(place) || place < 1 || place > players.length ||
        uids.has(uid) || names.has(username.toLowerCase())) {
      reject('INVALID_RESULT', 'Each participant needs a unique account and valid placement.');
    }
    uids.add(uid);
    names.add(username.toLowerCase());
    if (typeof team !== teamType || (team !== undefined &&
        !(documentKey(team, 80) || Number.isSafeInteger(team)))) {
      reject('INVALID_RESULT', 'Use consistent team identifiers for the entire roster.');
    }
    if (team !== undefined) {
      if (teams.has(team) && teams.get(team) !== place) {
        reject('INVALID_RESULT', 'Teammates must have the same placement.');
      }
      teams.set(team, place);
    }
    // Explicit fields keep credentials and unrelated adapter metadata out of receipts.
    result.push(team === undefined ? {uid, username, place} : {uid, username, place, team});
  }
  const finishes = teams.size ? [...teams.values()] : result.map(p => p.place);
  if (finishes.length < 2 || finishes.sort((a, b) => a - b).some((place, i) => place > i + 1)) {
    reject('INVALID_RESULT', 'Supply a first place and at least two opposing sides.');
  }
  return result;
}

function checkedStats(profile, player, game, source, completedAt) {
  const saved = profile.ranked?.[game];
  // Pre-migration clients could edit arbitrary legacy stats. Never seed a
  // ladder with a value that lacks its version and immutable owner binding.
  if (saved?.version !== VERSION || saved.uid !== player.uid) {
    return {rating: START, bestRating: START, wins: 0, draws: 0, losses: 0, games: 0, lastPlayedAt: 0};
  }
  if (saved.source !== source) reject('SOURCE_CONFLICT', 'This rating belongs to another result source.');
  const {rating, wins, losses, draws, games, bestRating, lastPlayedAt} = saved;
  if (![rating, wins, losses, draws, games, bestRating, lastPlayedAt].every(
    n => Number.isSafeInteger(n) && n >= 0 && n <= Number.MAX_SAFE_INTEGER - K
  ) || games !== wins + losses + draws || bestRating < rating) {
    reject('INVALID_RATING', 'Stored ranking data needs review before this match can settle.');
  }
  if (source === 'server' && completedAt < lastPlayedAt) {
    reject('STALE_RESULT', 'A newer server match already changed this ladder.');
  }
  return {rating, bestRating, wins, draws, losses, games, lastPlayedAt};
}

// Split a fixed integer pool by largest remainder. The match-specific order
// breaks rounding ties without always favoring the same account.
function allocate(players, sum, stake, sign) {
  let remaining = Math.round(stake);
  for (const p of players) {
    const share = Math.abs(p.raw) * (stake / sum);
    p.change = sign * Math.floor(share) || 0;
    p.fraction = share - Math.floor(share);
    remaining -= Math.abs(p.change);
  }
  players.sort((a, b) => b.fraction - a.fraction || a.order.localeCompare(b.order));
  for (let i = 0; i < remaining; i++) players[i].change += sign;
}

function score(entries, game, id) {
  for (const entry of entries) {
    entry.order = createHash('sha256').update(JSON.stringify([game, id, entry.uid])).digest('hex');
  }
  const ordered = [...entries].sort((a, b) => a.order.localeCompare(b.order));
  const groups = new Map();
  for (const entry of ordered) {
    const key = entry.team ?? entry.uid;
    if (!groups.has(key)) groups.set(key, {place: entry.place, members: []});
    groups.get(key).members.push(entry);
  }
  const sides = [...groups.values()];
  const leaders = sides.filter(s => s.place === 1).length;
  const smallest = Math.min(...sides.map(s => s.members.length));
  for (const side of sides) {
    side.rating = side.members.reduce((n, p) => n + p.stats.rating, 0) / side.members.length;
  }
  for (const side of sides) {
    let diff = 0;
    for (const opponent of sides) {
      if (side === opponent) continue;
      const expected = 1 / (1 + 10 ** ((opponent.rating - side.rating) / 400));
      const actual = side.place === opponent.place ? 0.5 : Number(side.place < opponent.place);
      diff += actual - expected;
    }
    // Average pairwise Elo. Scale uneven teams to keep the same total stake
    // on each side without multiplying the K factor for a lone player.
    const delta = K * diff / (sides.length - 1) * smallest / side.members.length;
    for (const entry of side.members) {
      entry.raw = Math.max(-entry.stats.rating, delta);
      entry.change = 0;
      entry.outcome = side.place > 1 ? 'losses' : leaders > 1 ? 'draws' : 'wins';
    }
  }
  const payers = ordered.filter(p => p.raw < 0);
  const receivers = ordered.filter(p => p.raw > 0);
  const debit = payers.reduce((n, p) => n - p.raw, 0);
  const credit = receivers.reduce((n, p) => n + p.raw, 0);
  // Scale only down, and round after capping. A zero-rated loser must not
  // supply extra points even if a dozen opponents each earned a fraction.
  const stake = Math.min(debit, credit);
  if (stake > 0) {
    allocate(payers, debit, stake, -1);
    allocate(receivers, credit, stake, 1);
  }
}

function sameResult(saved, {game, id, source, completedAt, players}) {
  if (saved?.version !== VERSION || saved.game !== game || saved.id !== id ||
      saved.source !== source || saved.completedAt !== completedAt ||
      !Array.isArray(saved.players) || players.length !== saved.players.length) return false;
  const byUid = new Map(saved.players.map(p => [p.uid, p]));
  return players.every(p => {
    const row = byUid.get(p.uid);
    return row?.username === p.username && row.place === p.place && row.team === p.team;
  });
}

/**
 * A place is one-based. In a free-for-all equal places tie. For team matches
 * include the same team ID and place on every teammate. Tied leaders draw.
 * The game adapter must allowlist the canonical catalog key and derive all
 * fields, including a stable completion time in milliseconds, on the server.
 */
export async function settleMatch({db, game, id, players, completedAt, source = 'server'}) {
  if (typeof game !== 'string' || !/^[a-z][a-z0-9_-]{0,63}$/.test(game) || reserved.has(game) ||
      (game==='crowncouncil' && (source!=='confirmed' || players?.length!==2)) ||
      !documentKey(id, 160) || !['server', 'confirmed'].includes(source) ||
      !Number.isSafeInteger(completedAt) || completedAt < 1 || completedAt > Date.now() + 60_000) {
    reject('INVALID_RESULT', 'Invalid ladder, match ID, result source or completion time.');
  }
  const seats = roster(players);
  const ref = (collection, key) => db.collection(collection).doc(key);
  const receipt = ref('rankedResults_' + game, id);
  const ladder = ref('rankedLadders', game);
  return db.runTransaction(async tx => {
    const existing = await tx.get(receipt);
    if (existing.exists) {
      const saved = existing.data();
      if (!sameResult(saved, {game, id, source, completedAt, players: seats})) {
        reject('RESULT_CONFLICT', 'This match ID already has a different result.');
      }
      return saved;
    }
    const policy = await tx.get(ladder);
    if (policy.exists && (policy.data().source !== source || policy.data().version !== VERSION)) {
      reject('SOURCE_CONFLICT', 'A ladder cannot mix server and player-confirmed results.');
    }
    const entries = await Promise.all(seats.map(async player => {
      const {uid, username} = player;
      const profileRef = ref('users', username);
      const [account, name, profile] = await Promise.all([
        tx.get(ref('factionForgeAccounts', uid)), tx.get(ref('factionForgeNames', username)), tx.get(profileRef)
      ]).then(docs => docs.map(doc => doc.data()));
      if (![account, name].every(link => link?.verified === true && link.uid === uid && link.username === username) ||
          profile?.chatAuthUid !== uid || profile.username !== username) {
        reject('ACCOUNT_NOT_LINKED', 'A participant no longer has a verified profile binding.');
      }
      const stats = checkedStats(profile, player, game, source, completedAt);
      return {...player, stats, profileRef};
    }));
    score(entries, game, id);
    if (!policy.exists) tx.create(ladder, {game, source, version: VERSION});
    const rows = entries.map(({profileRef, stats, change, outcome}, i) => {
      const rating = stats.rating + change;
      const next = {
        ...stats, [outcome]: stats[outcome] + 1, games: stats.games + 1,
        uid: seats[i].uid, version: VERSION, source, rating, bestRating: Math.max(stats.bestRating, rating),
        lastDelta: change, lastMatchId: id, lastPlayedAt: Math.max(stats.lastPlayedAt, completedAt)
      };
      tx.update(profileRef, 'ranked.' + game, next);
      return {...seats[i], before: stats.rating, rating, change, games: next.games,
        wins: next.wins, losses: next.losses, draws: next.draws};
    });
    const result = {version: VERSION, game, id, source, completedAt, players: rows};
    tx.create(receipt, result);
    return result;
  });
}
