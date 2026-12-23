import test from 'node:test';
import assert from 'node:assert/strict';
import { CAMPAIGN_HOUSES } from '../data.mjs';
import { castProfile, initializeCast, seededRuler, restoreCast } from '../cast.mjs';
import { createGame, kingdom, parseSave } from '../core.mjs';
import { foundCity, foundAIKingdoms, planFoundings } from '../founding.mjs';
import { chooseAIOpeningDecree } from '../strategy.mjs';
import { setupMeta, claimSeat, configureCampaign, startCampaign } from '../multiplayer-rounds.mjs';
import { splitCampaign, joinCampaign, playerView } from '../multiplayer-state.mjs';

test('each House has three distinct trusted profiles, scoped to that House', () => {
  const ids = new Set();
  for (const house of CAMPAIGN_HOUSES) {
    const choices = new Set(Array.from({length: 100}, (_, i) => seededRuler(i + 1, house.id, 'changing')));
    assert.equal(choices.size, 3);
    assert.equal(castProfile(house.id).ruler, house.ruler);
    for (const p of choices) {
      assert.equal(castProfile(house.id, p.characterId), p);
      assert.equal(Object.isFrozen(p), true);
      assert.ok(!ids.has(p.characterId));
      ids.add(p.characterId);
      for (const key of ['principle', 'aim', 'fear', 'concession', 'redLine', 'forgiveness', 'voice']) assert.ok(p[key]);
    }
  }
  assert.equal(castProfile('wintermere', 'ashen:regent'), null);
  assert.equal(castProfile('wintermere', {}), null);
  assert.equal(castProfile('__proto__'), null);
  assert.throws(() => seededRuler(1, 'ashen', 'other'));
});

test('changing courts leaves the world, RNG, starting resources, and player unchanged', () => {
  const classic = createGame(8147), changing = createGame(8147, 'random', 6, 'medium', 'changing');
  assert.equal(classic.cast.mode, 'classic');
  assert.equal(changing.cast.mode, 'changing');
  assert.deepEqual(changing.tiles, classic.tiles);
  assert.deepEqual(changing.rng, classic.rng);
  assert.deepEqual(changing.kingdoms.map(k => k.resources), classic.kingdoms.map(k => k.resources));
  assert.equal(kingdom(changing, 'ashen').ruler, 'The Crown Regent');
  assert.equal(kingdom(changing, 'wintermere').ruler, 'Steward Halden');
  initializeCast(classic, 'changing');
  assert.deepEqual(changing.cast, classic.cast);
});

test('profiles survive reload by ID while injected traits, legacy names and invalid casts are rejected or reset', () => {
  const s = createGame(8147);
  initializeCast(s, 'changing');
  const k = kingdom(s, 'wintermere');
  k.ruler = 'impostor';
  k.honor = 0;
  const saved = parseSave(JSON.stringify(s));
  assert.deepEqual(saved.cast, s.cast);
  assert.equal(kingdom(saved, k.id).ruler, 'Steward Halden');
  assert.equal(kingdom(saved, k.id).honor, castProfile(k.id, s.cast.byHouse[k.id]).honor);
  s.cast.byHouse.wintermere = s.cast.byHouse.ashen;
  assert.throws(() => parseSave(JSON.stringify(s)), /court assignment/);
  delete s.cast;
  assert.equal(kingdom(parseSave(JSON.stringify(s)), k.id).ruler, 'Queen Ysella');
});

test('Wintermere chooses a different decree on the same board under the marshal and steward', () => {
  const s = createGame(42, 'heartlands');
  initializeCast(s, 'changing');
  const site = planFoundings(s).find(p => p.owner === 'ashen').capital;
  assert.ok(foundCity(s, 'ashen', site).ok);
  assert.ok(foundAIKingdoms(s).ok);
  function decree(characterId) {
    const board = structuredClone(s);
    board.cast.byHouse.wintermere = characterId;
    restoreCast(board);
    return chooseAIOpeningDecree(board, 'wintermere');
  }
  assert.equal(decree('wintermere:halden'), 'prosperity');
  assert.equal(decree('wintermere:ilyra'), 'mobilization');
});

test('lobby host locks the AI roster, all seats and a reconnect agree, human seats stay canonical', () => {
  const m = setupMeta({hostUid:'host'}, 1000);
  claimSeat(m, 'host', 'Host', 'sunspire');
  claimSeat(m, 'guest', 'Guest', 'redharbor');
  const options = {...m.options, seed:8147, castMode:'changing'};
  assert.throws(() => configureCampaign(m, 'guest', options));
  assert.throws(() => configureCampaign(m, 'host', {...options, castMode:'custom'}));
  configureCampaign(m, 'host', options);
  const s = startCampaign(m, 'host', 1000);
  assert.throws(() => configureCampaign(m, 'host', options));
  assert.equal(kingdom(s, 'sunspire').ruler, 'Prince Dorian');
  assert.equal(kingdom(s, 'ashen').ruler, 'Lady Elin');
  const {canonical, world, privateByHouse} = splitCampaign(s);
  const reconnect = joinCampaign(canonical, privateByHouse);
  for (const board of [world, reconnect, ...['sunspire', 'redharbor'].map(id => playerView(world, privateByHouse[id], id))]) {
    assert.deepEqual(board.cast, s.cast);
    assert.equal(kingdom(board, 'wintermere').ruler, 'Steward Halden');
    assert.equal(kingdom(board, 'wintermere').fear, undefined);
  }
});
