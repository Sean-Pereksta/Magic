'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');
const {startOffline} = require('../desktop/offline.cjs');
const game = require('../content/catalog.json').games.find(g => g.id === 'operationwhiskerfall');
const spec = require('../content/pack-index.json').operationwhiskerfall;
const root = path.resolve(__dirname, '../content', spec.root);

test('Whiskerfall launches Golden Crossing online and from the Windows catalog', () => {
  assert.equal(game.route, 'https://sean-pereksta.github.io/Truth/games/operation-whiskerfall/crossing.html');
  assert.equal(spec.entry, 'crossing.html');
  assert.deepEqual(game.offline, spec);
  for (const asset of [game.art, game.hero]) {
    assert.ok(fs.existsSync(path.resolve(__dirname, '../content', asset)), asset);
  }
});

test('Windows pack opens Golden Crossing and keeps the original campaign available',
  {skip: !fs.existsSync(root)}, async t => {
    const server = await startOffline(game, root);
    t.after(() => server.close());
    assert.equal(new URL(server.url).pathname, '/crossing.html');
    const page = await fetch(server.url);
    assert.equal(page.status, 200);
    assert.match(await page.text(), /<title>[^<]*Golden Crossing<\/title>/);
    assert.equal((await fetch(new URL('index.html', server.url))).status, 200);
  });
