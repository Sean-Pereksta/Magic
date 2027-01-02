'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const script = fs.readFileSync(path.join(__dirname, '../managed-servers.js'), 'utf8');
const base = 'projects/magic-servers-1ca0c/databases/(default)/documents';

class Element {
  constructor() {
    this.style = {}; this.children = []; this.selectors = new Map();
    this.value = ''; this.isConnected = true;
  }
  setAttribute() {}
  addEventListener() {}
  closest(key) { return this.querySelector(key); }
  append(...items) { this.children.push(...items); }
  replaceChildren() { this.children = []; }
  querySelector(key) {
    if (!this.selectors.has(key)) this.selectors.set(key, new Element());
    return this.selectors.get(key);
  }
  remove() { this.isConnected = false; }
}

function listing(game, code, label, players = 0, visibility = 'public', phase = 'waiting') {
  const origin = 'https://' + label + '.trycloudflare.com';
  const acorn = game === 'acornrally';
  const info = { origin, name: label, [acorn ? 'ownerUid' : 'hostId']: 'id-' + label, visibility, phase,
    joinUrl: origin + (acorn ? '/?room=join' : '/__catnmice/join') };
  const fields = Object.fromEntries(Object.entries(info).map(([key, val]) => [key, { stringValue: val }]));
  fields.players = { integerValue: String(players) };
  fields.queued = { integerValue: '0' };
  const capacity = game === 'pixelshooter' ? 8 : game === 'mobamania' ? 6 : 4;
  fields.joinable = { booleanValue: players < capacity && phase === 'waiting' };
  fields.capacity = { integerValue: String(capacity) };
  fields.updatedAt = { timestampValue: new Date().toISOString() };
  fields.expiresAt = { timestampValue: new Date(Date.now() + 90000).toISOString() };
  const collection = acorn ? '/acornRallyLobbies/' : '/managedGameDirectories/' + game + '/lobbies/';
  return { name: base + collection + code, fields };
}

function setup(game, docs, statuses = {}) {
  const body = new Element(), navigations = [], requests = [];
  const window = { location: { assign: target => navigations.push(target) } };
  const document = { body, createElement: () => new Element() };
  const reply = (data, status = 200) => ({ ok: status === 200, status, json: async () => data });
  async function fetch(url, options) {
    requests.push(url);
    if (url.endsWith(':runQuery')) {
      const acorn = game === 'acornrally';
      const parent = acorn ? '' : '/managedGameDirectories/' + game;
      assert.equal(new URL(url).pathname, '/v1/' + base + parent + ':runQuery');
      const query = JSON.parse(options.body).structuredQuery;
      assert.equal(query.from[0].collectionId, acorn ? 'acornRallyLobbies' : 'lobbies');
      assert.equal(query.where.fieldFilter.value.stringValue, 'public');
      assert.equal(query.limit, 25);
      const offset = query.startAt ? docs.findIndex(doc => doc.name === query.startAt.values[0].referenceValue) + 1 : 0;
      return reply(docs.slice(offset, offset + 25).map(document => ({ document })));
    }
    if (url.includes('firestore.googleapis.com')) {
      const doc = docs.find(doc => url.endsWith(doc.name));
      return reply(doc, doc ? 200 : 404);
    }
    const acorn = game === 'acornrally';
    const statusPath = acorn ? '/api/rooms/status' : '/__catnmice/status';
    const doc = docs.find(doc => url === doc.fields.origin.stringValue + statusPath);
    if (!doc) return reply({}, 404);
    const f = doc.fields, overrides = statuses[f.name.stringValue];
    if (overrides === false) return reply({}, 502);
    const route = acorn ? {game: 'acorn-rally', waiting: 0, queueEnabled: true} :
      {game, hostId: f.hostId.stringValue, queued: 0, joinable: true};
    return reply({ ...route, phase: f.phase.stringValue,
      visibility: f.visibility.stringValue, players: Number(f.players.integerValue), capacity: Number(f.capacity.integerValue), ...overrides });
  }
  vm.runInNewContext(script, { window, document, URL, URLSearchParams, AbortController, fetch, setTimeout, clearTimeout });
  return { api: window.CatnmiceServers, requests, navigations, open: options => {
    const controls = window.CatnmiceServers.open(game, options);
    return { controls, el: selector => body.children.at(-1).children[0].querySelector(selector) };
  } };
}
const settle = () => new Promise(resolve => setImmediate(resolve));

for (const game of ['bannerlands', 'trashtactics', 'cat', 'lastsignal', 'mobamania', 'orbitbloom', 'stonefall', 'pixelshooter']) {
  test(game + ' Live Join verifies the host and prefers an available lobby', async () => {
    const docs = [listing(game, '0001', 'expired'), listing(game, '0002', 'wrong-host'),
      listing(game, '0003', 'playing', 0, 'public', 'playing'), listing(game, '0004', 'locked'),
      listing(game, '0005', 'offline'), listing(game, '0006', 'full', game === 'pixelshooter' ? 8 : game === 'mobamania' ? 6 : 4),
      listing(game, '0007', 'waiting', 2), listing(game, '0008', 'private', 0, 'code')];
    docs[0].fields.expiresAt.timestampValue = new Date(0).toISOString();
    const app = setup(game, docs, { 'wrong-host': { hostId: 'other' }, locked: { joinable: false }, offline: false });
    app.open({ live: true }); await settle();
    assert.deepEqual(app.navigations, ['https://waiting.trycloudflare.com/__catnmice/join']);
    assert.ok(!app.requests.some(url => /\/\/(private|expired)\./.test(url)));
  });
}

test('The Institute rechecks the same two-person lobby and never accepts a supplied destination', async () => {
  const game = 'theinstitute', host = '10000000-0000-4000-8000-000000000001';
  function duel(code, mode='rival') {
    const doc = listing(game, code, 'Aurel', 1);
    const f = doc.fields;
    delete f.origin; delete f.joinUrl;
    f.capacity.integerValue = '2';
    f.protocol = {integerValue:'1'};
    f.house = {integerValue:'4'};
    f.difficulty = {integerValue:'2'};
    f.mode = {stringValue:mode};
    f.hostId.stringValue = host;
    return doc;
  }
  const privateRoom = duel('0112');
  privateRoom.fields.visibility.stringValue = 'code';
  const wrong = duel('0004');
  wrong.fields.joinUrl = {stringValue:'https://invalid.example/'};
  const crowded = duel('0006');
  crowded.fields.capacity.integerValue = '3';
  const good = duel('0037','coop');
  const app = setup(game,[wrong,crowded,good,privateRoom]), directory = app.api;
  const list = await directory.publicServers(game);
  assert.equal(list.length,1);
  assert.match(directory.summary(list[0]),/Co-op/);
  const invite = await directory.byCode(game,'0112');
  assert.match(directory.summary(invite),/Competitive/);
  assert.equal((await directory.probe(invite)).code,'0112');
  const expected = 'https://sean-pereksta.github.io/The-Institute-Play/lobbies/#code=0037&host='+host;
  assert.equal(directory.joinUrl({...list[0],url:'https://invalid.example/'},'OmitName'),expected);
  app.open({live:true}); await settle();
  assert.deepEqual(app.navigations,[expected]);
  good.fields.hostId.stringValue = '20000000-0000-4000-8000-000000000002';
  assert.equal(await directory.probe(list[0]),null);
  privateRoom.fields.players.integerValue='2';
  privateRoom.fields.joinable.booleanValue=false;
  assert.equal(await directory.probe(invite),null);
});

test('Pixel Shooter accepts an eight-seat match in progress and skips invalid lobbies', async () => {
  const game = 'pixelshooter';
  const wrong = listing(game, '0177', 'wrong-capacity');
  wrong.fields.capacity.integerValue = '4';
  const queue = listing(game, '0178', 'queued');
  queue.fields.queued.integerValue = '1';
  const match = listing(game, '0179', 'pier', 3, 'public', 'playing');
  match.fields.joinable.booleanValue = true;
  const app = setup(game, [wrong, queue, match, listing(game, '0180', 'closed')], {
    closed:{phase:'finished', joinable:true}
  });
  app.open({live:true});
  await settle();
  assert.deepEqual(app.navigations, ['https://pier.trycloudflare.com/__catnmice/join']);
  assert.ok(!app.requests.some(url => /\/\/(wrong-capacity|queued)\./.test(url)));
});

test('Orbit Bloom Live Join admits a four-seat shift in progress and rejects unsupported listings', async () => {
  const game = 'orbitbloom';
  const big = listing(game, '0010', 'too-large');
  big.fields.capacity.integerValue = '6';
  const queued = listing(game, '0011', 'queue');
  queued.fields.queued.integerValue = '1';
  const active = listing(game, '0012', 'active', 2, 'public', 'playing');
  active.fields.joinable.booleanValue = true;
  const app = setup(game, [big, queued, active]);
  app.open({ live: true });
  await settle();
  assert.deepEqual(app.navigations, ['https://active.trycloudflare.com/__catnmice/join']);
  assert.ok(!app.requests.some(url => /\/\/(too-large|queue)\./.test(url)));
});

test('selection and private code preserve the chosen host and player name', async () => {
  const game = 'lastsignal', app = setup(game, [
    listing(game, '0002', 'alpha'), listing(game, '0003', 'beta'), listing(game, '0021', 'friends', 0, 'code'),
    listing('cat', '1200', 'different-game')
  ]);
  const { el } = app.open();
  await settle();
  const rows = el('ul').children;
  assert.equal(rows.length, 2);
  el('input[name=player]').value = 'Red Fox';
  rows[1].children[1].onclick();
  await settle();
  assert.equal(app.navigations[0], 'https://beta.trycloudflare.com/__catnmice/join?name=Red+Fox');
  el('input[name=code]').value = '0021';
  await el('form').onsubmit({ preventDefault() {} });
  assert.equal(app.navigations[1], 'https://friends.trycloudflare.com/__catnmice/join?name=Red+Fox#code=0021');
});

test('closing while querying suppresses navigation', async () => {
  const game = 'cat', app = setup(game, [listing(game, '1331', 'ready')]);
  app.open({ live: true }).controls.close();
  await settle();
  assert.deepEqual(app.navigations, []);
});

test('Acorn uses the native join handoff and can queue for a race in progress', async () => {
  const game = 'acornrally', app = setup(game, [
    listing(game, '0001', 'paused', 4, 'public', 'racing'),
    listing(game, '0002', 'running', 4, 'public', 'racing'),
    listing(game, '0012', 'friends', 3, 'code', 'waiting')
  ], { paused: {waiting: 128} });
  const { el } = app.open({live: true});
  await settle();
  assert.deepEqual(app.navigations, ['https://running.trycloudflare.com/?room=join#join=1']);
  el('input[name=player]').value = 'Red Fox';
  el('input[name=code]').value = '0012';
  await el('form').onsubmit({preventDefault() {}});
  assert.equal(app.navigations[1], 'https://friends.trycloudflare.com/?room=join#join=1&name=Red+Fox&code=0012');
});

test('History Rush joins a full match as a spectator', async () => {
  const game = 'historyrush';
  const full = listing(game, '0102', 'full-conquest', 4, 'public', 'playing');
  full.fields.joinable.booleanValue = true;
  const app = setup(game, [full], { 'full-conquest': { queued: 3 } });
  app.open({ live: true }); await settle();
  assert.deepEqual(app.navigations, ['https://full-conquest.trycloudflare.com/__catnmice/join']);
});

test('The Institute supports five online and distinguishes complete games from open lobbies',async()=>{
  function game(code,players,joinable,phase='waiting',protocol=2) {
    const d=listing('theinstitute',code,'Five Houses',players,'public',phase);
    const f=d.fields;
    delete f.origin;delete f.joinUrl;
    f.capacity.integerValue='5';
    f.protocol={integerValue:String(protocol)};
    f.house={integerValue:'1'};
    f.difficulty={integerValue:'3'};
    f.mode={stringValue:'rival'};
    f.joinable={booleanValue:joinable};
    f.hostId.stringValue='10000000-0000-4000-8000-000000000001';
    return d;
  }
  const open=game('0781',4,true), full=game('0782',5,false);
  const directory=setup('theinstitute',[open,full,game('0783',6,true),game('0784',5,true),
    game('0785',4,true,'playing'),game('0786',1,true,'waiting',1)]).api;
  const entries=await directory.publicServers('theinstitute');
  assert.equal(entries.length,2);
  const seat=entries.find(r=>r.code==='0781');
  assert.equal(seat.players,4);
  assert.equal(seat.capacity,5);
  assert.equal(entries.find(r=>r.code==='0782').joinable,false);
  assert.ok((await directory.probe(seat)).joinable);
  open.fields.players.integerValue='5';
  open.fields.joinable.booleanValue=false;
  assert.equal(await directory.probe(seat),null);
});
