import test from 'node:test';
import assert from 'node:assert/strict';
import { createGame } from './fixtures/legacy-game.mjs';
import { UNITS } from '../data.mjs';
import { armyCards, troopTiles } from '../army-card.mjs';

test('each present troop type has its own portrait, multiplier below it and unit label', () => {
  const tiles = troopTiles({ cavalry: 2, levy: 20, scout: 0, archer: 6 });
  const rows = [...tiles.matchAll(/class="company-portrait"[^>]*><\/span>\s*<b class="company-count">(\d+x)<\/b><span class="company-type">([^<]+)</g)];
  assert.deepEqual(rows.map(m => m.slice(1)), [['20x', 'Levies'], ['6x', 'Archers'], ['2x', 'Heavy Cavalry']]);
  assert.equal(troopTiles({ archer: 0 }), '');
});

test('the atlas covers every unit including legacy siege engines without duplicate portraits', () => {
  const types = Object.keys(UNITS);
  const tiles = troopTiles(Object.fromEntries(types.map(id => [id, 1])));
  const positions = [...tiles.matchAll(/background-position:([^"]+)/g)].map(m => m[1]);
  assert.equal(positions.length, types.length);
  assert.equal(new Set(positions).size, types.length);
  for (const unit of Object.values(UNITS)) assert.ok(tiles.includes('>' + unit.name + '</span>'));
});

test('army selection preserves orders and formation, enabling combine only with another friendly army', () => {
  const s = createGame(), [army, rival] = s.armies;
  const html = armyCards(s, [army, rival], army.owner, army.id);
  assert.match(html, /<b>28<\/b> troops/);
  assert.match(html, /value="balanced" selected/);
  assert.match(html, /Morale <b>100%/);
  for (const action of ['order', 'attack-order', 'hold', 'formation', 'quick-split', 'sort-army'])
    assert.ok(html.includes('data-' + action + '="' + army.id + '"'));
  assert.doesNotMatch(html, /data-merge/);
  const other = { ...army, id: 'scouts', name: 'Royal Scouts' };
  const both = armyCards(s, [army, other], army.owner, army.id);
  assert.match(both, /data-merge="true"/);
  assert.match(both, /data-army="scouts"/);
  assert.equal(both.match(/aria-current="true"/g).length, 1);
  const foreign = armyCards(s, [rival], army.owner, null);
  assert.ok(foreign.includes('data-talk="' + rival.owner + '"'));
  assert.doesNotMatch(foreign, /Morale|Retreats|data-(order|hold|formation|army|sort-army|quick-split|attack-order)/);
});

test('names, movement details and boarding notices stay text, and boarding can be cancelled', () => {
  const s = createGame(), army = s.armies[0];
  const show = () => armyCards(s, [army], army.owner, army.id);
  Object.assign(army, { name: 'Royal <Scouts>', path: ['7,4'], target: '7,4' });
  assert.match(show(), /Royal &lt;Scouts&gt;/);
  assert.match(show(), /Marching toward 7,4 \(1 hex\)/);
  army.embarkOrder = { status: 'paused', reason: '<blocked>' };
  army.boardingNotice = 'Wait & retry';
  assert.match(show(), /Boarding paused: &lt;blocked&gt;/);
  assert.match(show(), /Wait &amp; retry/);
  assert.match(show(), /Cancel boarding/);
});
