import test from 'node:test';
import assert from 'node:assert/strict';
import {settleMatch} from './settle.mjs';

const game = 'chesswarlord';
const completedAt = 1_750_000_000_000;

// Transaction double with buffered writes, serialized commits and Firestore's
// requirement that all reads precede writes.
function fixture(places = [1, 2]) {
  const players = places.map((place, index) => ({place, uid: 'u' + index, username: 'Player' + index}));
  const data = new Map();
  for (const {username, uid} of players) {
    data.set('users/' + username, {username, chatAuthUid: uid, gameStats: {other: {wins: 5}}});
    data.set('factionForgeAccounts/' + uid, {verified: true, uid, username});
    data.set('factionForgeNames/' + username, {verified: true, uid, username});
  }
  let queue = Promise.resolve();
  const db = {
    collection: name => ({doc: key => name + '/' + key}),
    runTransaction(fn) {
      const run = queue.then(async () => {
        const writes = new Map();
        const result = await fn({
          async get(path) {
            assert.equal(writes.size, 0);
            return {exists: data.has(path), data: () => structuredClone(data.get(path))};
          },
          create(path, value) {
            assert(!data.has(path) && !writes.has(path));
            writes.set(path, structuredClone(value));
          },
          update(path, field, value) {
            const [map, key] = field.split('.');
            const profile = data.get(path);
            assert(profile && map === 'ranked' && !writes.has(path));
            writes.set(path, {...profile, ranked: {...profile.ranked, [key]: structuredClone(value)}});
          }
        });
        for (const [key, value] of writes) data.set(key, value);
        return result;
      });
      queue = run.catch(() => {});
      return run;
    }
  };
  const profile = i => data.get('users/Player' + i);
  const entry = i => profile(i).ranked?.[game];
  const settle = overrides => settleMatch({db, game, players, id: 'round-1', completedAt, ...overrides});
  return {settle, players, data, profile, entry};
}

test('duels update only the chosen ladder with one immutable per-game receipt', async () => {
  const {players, settle, profile, entry, data} = fixture();
  players[0].authToken = 'discard this adapter metadata';
  profile(0).ranked = {cat: {rating: 1211}, [game]: {rating: 8000}};
  profile(1).ranked = {[game]: {rating: 9000, version: 1, uid: 'other'}};
  const result = await settle();
  assert.deepEqual(result.players.map(p => p.rating), [1016, 984]);
  assert.deepEqual(entry(0), {uid: 'u0', version: 1, source: 'server', games: 1, wins: 1, losses: 0, draws: 0,
    rating: 1016, bestRating: 1016, lastDelta: 16, lastPlayedAt: completedAt, lastMatchId: 'round-1'});
  assert.equal(entry(1).bestRating, 1000);
  assert.deepEqual(profile(0).ranked.cat, {rating: 1211});
  assert.deepEqual(profile(0).gameStats, {other: {wins: 5}});
  assert.deepEqual(result, data.get('rankedResults_chesswarlord/round-1'));
  assert.equal(Object.hasOwn(result.players[0], 'authToken'), false);
  await settle({game: 'warrealms', source: 'confirmed'});
  assert.equal(profile(0).ranked.warrealms.rating, 1016);
  assert.equal(entry(0).games, 1);
});

test('concurrent retries and reordered rosters replay once, contradictory records fail', async () => {
  const {players, settle, entry} = fixture();
  const [one, two] = await Promise.all([settle(), settle({players: [...players].reverse()})]);
  assert.deepEqual(one, two);
  assert.equal(entry(0).games, 1);
  for (const patch of [
    {players: players.map(p => ({...p, place: 3 - p.place}))},
    {players: players.map(p => ({...p, team: p.uid}))},
    {players: [{...players[0], uid: 'other'}, players[1]]},
    {source: 'confirmed'}, {completedAt: completedAt + 1}
  ]) await assert.rejects(settle(patch), {code: 'RESULT_CONFLICT'});
  assert.equal(entry(1).games, 1);
});

test('free-for-all placements and ties count exactly one outcome per player', async () => {
  const {settle, entry} = fixture([1, 1, 3, 4]);
  const result = await settle();
  assert.deepEqual(result.players.slice(0, 2).map(p => p.change).sort(), [10, 11]);
  assert.deepEqual(result.players.slice(2).map(p => p.change), [-5, -16]);
  const shuffled = fixture([1, 1, 3, 4]);
  const reverse = await shuffled.settle({players: [...shuffled.players].reverse()});
  assert.deepEqual(reverse.players.reverse(), result.players);
  assert.deepEqual(result.players.map(p => p.draws), [1, 1, 0, 0]);
  assert.deepEqual(result.players.map(p => p.losses), [0, 0, 1, 1]);
  assert.equal(entry(2).games, 1);
  const draw = await fixture([1, 1, 1]).settle();
  assert(draw.players.every(p => p.draws === 1 && p.change === 0));
});

test('teams win together, independent of roster order and balanced across unequal sides', async () => {
  const {settle, players} = fixture([1, 2, 1, 2]);
  players.forEach(p => {p.team = p.place - 1;});
  const result = await settle();
  assert.deepEqual(result.players.map(p => p.change), [16, -16, 16, -16]);
  assert.deepEqual(result.players.map(p => p.wins), [1, 0, 1, 0]);
  const asymmetric = await fixture([1, 2, 1]).settle({players: players.slice(0, 3)});
  assert.deepEqual(asymmetric.players.map(p => p.change), [8, -16, 8]);
  const draw = await settle({players: players.map(p => ({...p, place: 1})), id: 'draw', completedAt: completedAt + 1});
  assert(draw.players.every(p => p.draws === 1 && p.games === 2));
  assert(draw.players[0].change < 0);
});

test('refuses partial or invalid rosters, unsafe keys, unsupported sources, bots and guests', async () => {
  const {players: [a,b], settle, data} = fixture();
  for (const players of [
    [], [a], [a, a], [a, {...b, uid: a.uid}], [a, {...b, username: a.username.toLowerCase()}],
    [a, {...b, username: '../foreign'}], [a, {...b, uid: '.'}], [a, {...b, place: 0}],
    [b, {...a, place: 2}], [a, {...b, place: 3}], [a, {...b, place: '2'}],
    [a, {...b, team: 1}], [{...a, team: 'red'}, {...b, team: 'red'}],
    [{...a, team: 0}, {...b, team: 0, place: 1}], [a, null]
  ]) await assert.rejects(settle({players}), {code: 'INVALID_RESULT'});
  for (const patch of [{isBot: true}, {isGuest: true}, {isAnonymous: true}, {verified: false}]) {
    await assert.rejects(settle({players: [a, {...b, ...patch}]}), {code: 'ACCOUNT_NOT_LINKED'});
  }
  for (const key of ['trashTactics', 'trashtactics', 'crowncouncil', 'some.game', '__proto__', 'constructor', 'a/b']) {
    await assert.rejects(settle({game: key}), {code: 'INVALID_RESULT'});
  }
  for (const patch of [{id: ''}, {id: 'a/b'}, {id: '__bad__'}, {source: 'guest'}, {completedAt: NaN}, {completedAt: Date.now() + 99_000}]) {
    await assert.rejects(settle(patch), {code: 'INVALID_RESULT'});
  }
  assert.equal(data.size, 6);
});

test('all links and profile ownership must agree before any write', async () => {
  for (const [path, field] of [
    ['users/Player1', 'chatAuthUid'], ['users/Player1', 'username'],
    ...['factionForgeAccounts/u1', 'factionForgeNames/Player1'].flatMap(path =>
      ['uid', 'username', 'verified'].map(field => [path, field]))
  ]) {
    const {settle, data, entry} = fixture();
    data.get(path)[field] = false;
    await assert.rejects(settle(), {code: 'ACCOUNT_NOT_LINKED'});
    assert.equal(entry(0), undefined);
    assert.equal(data.size, 6);
  }
});

test('source locks apply to unrelated rosters and late confirmations never move dates backwards', async () => {
  const {settle, players, entry} = fixture([1, 2, 1, 2]);
  await settle({players: players.slice(0, 2), source: 'confirmed'});
  await assert.rejects(settle({id: 'new', players: players.slice(2)}), {code: 'SOURCE_CONFLICT'});
  await settle({id: 'late', players: players.slice(0, 2), source: 'confirmed', completedAt: completedAt - 5000});
  assert.equal(entry(0).lastPlayedAt, completedAt);
  assert.equal(entry(0).games, 2);
  assert.equal(entry(0).source, 'confirmed');
});

test('stale authoritative results and corrupt prior ratings reject the entire transaction', async () => {
  const {settle, entry} = fixture();
  await settle();
  await assert.rejects(settle({id: 'older', completedAt: completedAt - 1}), {code: 'STALE_RESULT'});
  entry(1).games = 0;
  await assert.rejects(settle({id: 'later', completedAt: completedAt + 1}), {code: 'INVALID_RATING'});
  assert.equal(entry(0).games, 1);
});

test('large and uneven lobbies conserve integer points without negative scores', async () => {
  for (const count of [2, 3, 7, 20, 65, 100]) {
    const {settle, players, entry} = fixture(Array.from({length: count}, (_, i) => i + 1));
    await settle();
    players.forEach((_, i) => {
      const score = i % 3 === 0 ? 0 : i % 3 === 1 ? 1 : 2500;
      entry(i).rating = score;
      entry(i).bestRating = Math.max(score, entry(i).bestRating);
    });
    const result = await settle({id: 'next', completedAt: completedAt + 10});
    assert.equal(result.players.reduce((n, p) => n + p.change, 0), 0);
    for (const p of result.players) {
      assert(Number.isSafeInteger(p.rating) && p.rating >= 0 && Math.abs(p.change) <= 32);
      assert.equal(p.games, 2);
    }
  }
});
