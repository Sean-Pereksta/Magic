import assert from 'node:assert/strict';
import test from 'node:test';
import {
  advanceMatch, cancelOrder, CLAIM_MS, CLASH_MS, createMatch, grantToken, matchView, relocateCapital, resolveTerritoryQuiz,
  sendMarch, setSeatBot, spendToken, submitOrder, territoryQuizAvailability
} from '../engine.mjs';
import { MAPS } from '../maps.mjs';

const map = {
  id: 'test-river',
  chapters: [{ id: 'test' }],
  territories: ['a', 'b', 'c', 'ford', 'east', 'd', 'e', 'f', 'g', 'h', 'i'].map(id => ({ id })),
  routes: [['a', 'b'], ['b', 'c'], ['b', 'ford'], ['ford', 'd'], ['c', 'east'], ['east', 'e'], ['d', 'e'], ['e', 'f'],
    ['ford', 'g'], ['g', 'h'], ['h', 'i']].map(([from, to]) => ({ from, to, seconds: 5 })),
  starts: {
    2: [{ capital: 'a', holdings: ['b', 'c'] }, { capital: 'f', holdings: ['d', 'e'] }],
    3: [{ capital: 'a', holdings: ['b', 'c'] }, { capital: 'f', holdings: ['d', 'e'] }, { capital: 'i', holdings: ['g', 'h'] }]
  }
};

const seats = [{ id: 'red', name: 'Red' }, { id: 'blue', name: 'Blue' }, { id: 'green', name: 'Green' }];
const arena = options => createMatch({ map, seats: seats.slice(0, 2), ...options });

test('pulses recruit, marches travel, and a neutral claim changes ownership only after the hold', () => {
  const game = arena({ durationMs: 25_000 });
  assert.equal(submitOrder(game, 'red', { from: 'a', to: 'ford', troops: 2 }).ok, false);
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 3 }).ok, false);
  assert.deepEqual(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 2 }), { ok: true, dispatchAt: 15_000 });
  advanceMatch(game, 14_999);
  assert.equal(matchView(game).territories.b.troops, 3);
  assert.equal(matchView(game).marches.length, 0);
  advanceMatch(game, 15_000);
  assert.equal(matchView(game).territories.b.troops, 2);
  assert.equal(matchView(game).marches[0].arrivesAt, 20_000);
  advanceMatch(game, 20_000);
  assert.equal(matchView(game).territories.ford.owner, null);
  assert.equal(matchView(game).contests.ford.claimAt, 25_000);
  advanceMatch(game, 25_000);
  const view = matchView(game);
  assert.equal(view.territories.ford.owner, 'red');
  assert.equal(view.territories.ford.supplied, true);
  assert.equal(view.winner, 'red');
  assert.equal(view.score.red.land, 4);
  assert.equal(view.score.red.territorySeconds, 75);
});

test('opposing same-tick arrivals are batched regardless of submitted order', () => {
  const run = reverse => {
    const game = arena();
    const orders = [
      ['red', { from: 'b', to: 'ford', troops: 2 }],
      ['blue', { from: 'd', to: 'ford', troops: 2 }]
    ];
    if (reverse) orders.reverse();
    for (const args of orders) assert.equal(submitOrder(game, ...args).ok, true);
    advanceMatch(game, 20_000 + CLASH_MS);
    return matchView(game);
  };
  const result = run(false);
  assert.deepEqual(run(true), result);
  assert.deepEqual(result.contests.ford, { forces: { red: 2, blue: 2 }, claimant: null, claimAt: null });
  assert.equal(result.territories.ford.owner, null);
});

test('direct marches deploy immediately along map routes and keep one troop at the source', () => {
  const game = arena();
  assert.equal(sendMarch(game, 'red', { from: 'a', to: 'ford' }).ok, false);
  assert.equal(sendMarch(game, 'blue', { from: 'b', to: 'ford' }).ok, false);
  assert.deepEqual(sendMarch(game, 'red', { from: 'b', to: 'ford', troops: 99 }), {
    ok: true, troops: 2, arrivesAt: 5_000
  });
  assert.equal(matchView(game).territories.b.troops, 1);
  assert.equal(sendMarch(game, 'red', { from: 'b', to: 'ford' }).ok, false);
  assert.equal(sendMarch(game, 'red', { from: 'c', to: 'east' }).ok, true);
  advanceMatch(game, 10_000);
  const view = matchView(game);
  assert.equal(view.territories.b.owner, 'red');
  assert.equal(view.territories.ford.owner, 'red');
  assert.equal(view.territories.east.owner, 'red');
});

test('territory questions award one to three troops within the selected garrison capacity', () => {
  const game = arena();
  assert.equal(territoryQuizAvailability(game, 'red', 'd').ok, false);
  assert.equal(territoryQuizAvailability(game, 'red', 'ford').ok, false);
  assert.equal(territoryQuizAvailability(game, 'red', 'b').ok, true);
  assert.deepEqual(resolveTerritoryQuiz(game, 'red', 'b', { correct: true, difficulty: 'standard' }), {
    ok: true, troopsAdded: 1
  });
  assert.deepEqual(resolveTerritoryQuiz(game, 'red', 'b', { correct: true, difficulty: 'challenge' }), {
    ok: true, troopsAdded: 2
  });
  assert.deepEqual(resolveTerritoryQuiz(game, 'red', 'c', { correct: true, difficulty: 'challenge', type: 'timeline' }), {
    ok: true, troopsAdded: 3
  });
  const view = matchView(game);
  assert.equal(view.territories.a.troops, 4);
  assert.equal(view.territories.b.troops, 6);
  assert.equal(view.territories.c.troops, 6);
  assert.equal(territoryQuizAvailability(game, 'red', 'c').ok, true);
});

test('automatic recruitment and drafts stop at six, and correct answers can fill to ten', () => {
  const game = arena({ autoBotQuiz: false });
  const holding = () => matchView(game).territories.b;
  advanceMatch(game, 60_000);
  assert.equal(holding().troops, 6);
  assert.equal(holding().naturalRecruitmentCap, 6);
  assert.equal(holding().garrisonCap, 10);
  assert.equal(grantToken(game, 'red').ok, true);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'b' }).ok, false);

  const challenge = { correct: true, difficulty: 'challenge', type: 'timeline' };
  assert.equal(resolveTerritoryQuiz(game, 'red', 'b', challenge).troopsAdded, 3);
  assert.equal(holding().troops, 9);
  advanceMatch(game, 75_000);
  assert.equal(holding().troops, 9);
  assert.equal(resolveTerritoryQuiz(game, 'red', 'b', challenge).troopsAdded, 1);
  assert.equal(holding().troops, 10);
  assert.equal(territoryQuizAvailability(game, 'red', 'b').ok, false);

  assert.equal(sendMarch(game, 'red', { from: 'b', to: 'ford' }).troops, 9);
  assert.equal(holding().troops, 1);
  advanceMatch(game, 85_000);
  assert.equal(matchView(game).territories.ford.troops, 9);
});

test('every shipped map uses the six troop reinforcement limit and ten troop garrison', () => {
  for (const board of MAPS) {
    const { territories } = matchView(arena({ map: board }));
    for (const [id, holding] of Object.entries(territories)) {
      assert.equal(holding.naturalRecruitmentCap, 6, board.id + '/' + id);
      assert.equal(holding.garrisonCap, 10, board.id + '/' + id);
    }
  }
});

test('a wrong answer pauses only its holding for twenty seconds and production resumes on the expiry pulse', () => {
  const game = arena();
  advanceMatch(game, 10_000);
  assert.deepEqual(resolveTerritoryQuiz(game, 'red', 'b', { correct: false }), {
    ok: true, troopsAdded: 0, recruitmentBlockedUntil: 30_000
  });
  assert.equal(resolveTerritoryQuiz(game, 'red', 'b', { correct: true }).ok, false);
  assert.equal(resolveTerritoryQuiz(game, 'red', 'a', { correct: true }).ok, true);
  assert.equal(grantToken(game, 'red').ok, true);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'b' }).ok, false);
  advanceMatch(game, 29_999);
  assert.equal(territoryQuizAvailability(game, 'red', 'b').ok, false);
  assert.equal(territoryQuizAvailability(matchView(game), 'red', 'b', 30_000).ok, true);
  assert.equal(matchView(game).territories.b.troops, 3);
  assert.equal(matchView(game).territories.c.troops, 4);
  advanceMatch(game, 30_000);
  assert.equal(matchView(game).territories.b.troops, 4);
  assert.equal(territoryQuizAvailability(game, 'red', 'b').ok, true);
  assert.equal(matchView(game).territories.b.recruitmentBlockedUntil, null);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'b' }).ok, true);
});

test('a captured holding clears its former owner’s recruitment cooldown', () => {
  const game = arena({
    map: {
      ...map,
      routes: [...map.routes, { from: 'b', to: 'f', seconds: 5 }],
      territories: map.territories.map(territory => territory.id === 'f' ? { ...territory, garrisonCap: 2 } : territory)
    }
  });
  assert.equal(resolveTerritoryQuiz(game, 'red', 'b', { correct: true, difficulty: 'challenge' }).ok, true);
  assert.equal(sendMarch(game, 'red', { from: 'b', to: 'f' }).ok, true);
  assert.equal(sendMarch(game, 'blue', { from: 'f', to: 'e' }).ok, true);
  advanceMatch(game, 4_000);
  assert.equal(territoryQuizAvailability(game, 'blue', 'f').ok, true);
  assert.equal(resolveTerritoryQuiz(game, 'blue', 'f', { correct: false }).recruitmentBlockedUntil, 24_000);
  advanceMatch(game, 5_000);
  const contact = matchView(game);
  assert.deepEqual(contact.contests.f.forces, { blue: 1, red: 4 });
  assert.equal(contact.territories.f.owner, 'blue');
  assert.equal(territoryQuizAvailability(game, 'blue', 'f').ok, false);
  advanceMatch(game, 5_000 + CLASH_MS);
  assert.equal(matchView(game).contests.f.claimant, 'red');
  assert.equal(matchView(game).territories.f.owner, 'blue');
  advanceMatch(game, 5_000 + CLASH_MS + CLAIM_MS);
  const view = matchView(game);
  assert.equal(view.territories.f.owner, 'red');
  assert.equal(view.territories.f.recruitmentBlockedUntil, null);
  assert.equal(resolveTerritoryQuiz(game, 'blue', 'f', { correct: false }).ok, false);
});

test('contested routes stop production, and territory tokens cannot duplicate a successful spend', () => {
  const game = arena({ seats });
  assert.equal(grantToken(game, 'red').ok, true);
  assert.equal(grantToken(game, 'red').ok, false);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'ford' }).ok, false);
  assert.equal(matchView(game).seats[0].token, true);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'b' }).ok, true);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'b' }).ok, false);
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 3 }).ok, true);
  advanceMatch(game, 26_000);
  assert.equal(matchView(game).territories.ford.supplied, true);
  assert.equal(grantToken(game, 'green').ok, true);
  assert.equal(spendToken(game, 'green', { kind: 'draft', target: 'g' }).ok, true);
  assert.equal(submitOrder(game, 'green', { from: 'g', to: 'ford', troops: 4 }).ok, true);
  advanceMatch(game, 35_000);
  const view = matchView(game);
  assert.equal(view.territories.ford.owner, 'red');
  assert.equal(view.territories.ford.supplied, false);
  assert.equal(view.score.red.land, 4);
  assert.equal(view.contests.ford.claimAt, null);
  assert.equal(submitOrder(game, 'green', { from: 'g', to: 'ford', troops: 1 }).ok, true);
  advanceMatch(game, 45_000);
  assert.equal(matchView(game).territories.ford.troops, 4);
  advanceMatch(game, 55_000 + CLASH_MS);
  assert.equal(matchView(game).territories.ford.owner, 'green');
});

test('invalid payloads are rejected, queued orders cancel, and transferred seats keep ownership', () => {
  const game = arena();
  const invalid = { toString: null };
  assert.equal(submitOrder(game, 'red', { from: invalid, to: 'ford', troops: 1 }).ok, false);
  assert.equal(submitOrder(game, 'red', { from: 'a', to: invalid, troops: 1 }).ok, false);
  assert.equal(relocateCapital(game, 'red', invalid).ok, false);
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 2 }).ok, true);
  assert.equal(cancelOrder(game, 'red').ok, true);
  assert.equal(cancelOrder(game, 'red').ok, false);
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 2 }).ok, true);
  assert.equal(setSeatBot(game, 'red', true, 'Rival').ok, true);
  const view = matchView(game);
  assert.equal(view.orders.red, undefined);
  assert.equal(view.territories.b.owner, 'red');
  assert.equal(view.seats[0].name, 'Rival');
});

test('advancing a complete seeded bot arena in bursts or in one pass produces the same result', () => {
  const bots = seats.map((seat, index) => ({ ...seat, bot: true, difficulty: ['starter', 'standard', 'veteran'][index] }));
  const idea = { seats: bots, seed: 'atlas', durationMs: 300_000 };
  const burst = arena(idea);
  const full = arena(idea);
  for (let frame = 799; frame < burst.endsAt; frame += 799) advanceMatch(burst, frame);
  advanceMatch(burst, burst.endsAt);
  advanceMatch(full, full.endsAt);
  assert.deepEqual(matchView(burst), matchView(full));
  assert.ok(matchView(full).standings.some(standing => standing.land > 3));
  assert.equal(matchView(full).phase, 'finished');
});

test('equal match scores remain a draw after final time and allow neither new moves nor tokens', () => {
  const game = arena({ durationMs: 5_000 });
  advanceMatch(game, 25_000);
  const view = matchView(game);
  assert.equal(view.now, 5_000);
  assert.equal(view.draw, true);
  assert.equal(view.winner, null);
  assert.equal(view.score.red.territorySeconds, 15);
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 2 }).ok, false);
  assert.equal(grantToken(game, 'red').ok, false);
});

test('a tied land count is broken by how long the territories were held', () => {
  const game = arena({ durationMs: 45_000 });
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'ford', troops: 2 }).ok, true);
  advanceMatch(game, 25_000);
  assert.equal(submitOrder(game, 'blue', { from: 'e', to: 'east', troops: 2 }).ok, true);
  advanceMatch(game, 45_000);
  const view = matchView(game);
  assert.equal(view.score.red.land, 4);
  assert.equal(view.score.blue.land, 4);
  assert.equal(view.score.red.territorySeconds, 155);
  assert.equal(view.score.blue.territorySeconds, 140);
  assert.equal(view.winner, 'red');
});

test('capturing a capital pauses connected recruitment until the losing faction can relocate', () => {
  const addedRoutes = [...map.routes, { from: 'b', to: 'f', seconds: 5 }];
  const regions = map.territories.map(region => region.id === 'f' ? { ...region, garrisonCap: 2 } : region);
  const game = arena({ map: { ...map, routes: addedRoutes, territories: regions } });
  assert.equal(grantToken(game, 'red').ok, true);
  assert.equal(spendToken(game, 'red', { kind: 'draft', target: 'b' }).ok, true);
  assert.equal(submitOrder(game, 'red', { from: 'b', to: 'f', troops: 3 }).ok, true);
  advanceMatch(game, 25_000 + CLASH_MS);
  const occupied = matchView(game);
  assert.equal(occupied.territories.f.owner, 'red');
  assert.equal(occupied.territories.e.supplied, false);
  assert.equal(occupied.seats[1].capital, null);
  assert.equal(occupied.seats[1].relocateAt, 55_000 + CLASH_MS);
  assert.equal(relocateCapital(game, 'blue', 'e').ok, false);
  advanceMatch(game, 55_000 + CLASH_MS);
  assert.equal(relocateCapital(game, 'blue', 'e').ok, true);
  const relocated = matchView(game);
  assert.equal(relocated.territories.d.supplied, true);
  assert.equal(relocated.seats[1].capital, 'e');
});

test('automatic bots gain recruits for correct answers and take the same local penalty for misses', () => {
  const config = { seed: 'atlas', seats: seats.slice(0, 2).map(seat => ({ ...seat, bot: true, difficulty: 'starter' })) };
  const local = arena(config);
  const hosted = arena({ ...config, autoBotQuiz: false });
  advanceMatch(local, 69_000);
  advanceMatch(hosted, 69_000);
  const snapshot = matchView(local);
  const missed = snapshot.events.find(event => event.type === 'bot-answer' && !event.correct);
  assert.ok(missed);
  assert.equal(snapshot.territories[missed.territoryId].recruitmentBlockedUntil, missed.at + 20_000);
  assert.deepEqual(Object.keys(snapshot.territories).filter(id => snapshot.territories[id].recruitmentBlockedUntil), [missed.territoryId]);
  assert.equal(snapshot.events.some(event => event.type === 'quiz-recruited'), true);
  assert.equal(matchView(hosted).events.some(event => event.type === 'bot-answer'), false);
});
