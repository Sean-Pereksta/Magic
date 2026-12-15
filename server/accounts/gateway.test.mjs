import test from 'node:test';
import assert from 'node:assert/strict';
import {once} from 'node:events';
import {Readable} from 'node:stream';
import {createGateway} from './gateway.mjs';

const origin = 'https://www.catnmice.com';
const auth = {Origin: origin, Authorization: 'Bearer alice', 'Content-Type': 'application/json'};
const body = JSON.stringify({action: 'list', username: 'Alice'});

async function fixture(t, overrides = {}) {
  const calls = [], tokens = [];
  let clock = 1_750_000_000_000;
  const server = createGateway({
    now: () => clock,
    async identity(token) {
      tokens.push(token);
      if (token === 'expired') throw Object.assign(Error('private error'), {status: 401});
      if (token === 'guest') throw Object.assign(Error('private error'), {status: 403});
      return token === 'bob' ? {uid: 'b', username: 'Bob'} : {uid: 'a', username: 'Alice', rating: 999};
    },
    async community(player, message) {
      calls.push({player, message});
      return {matches: [], eligible: ['stonefall']};
    },
    ...overrides
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => {
    server.close(resolve);
    server.closeAllConnections();
  }));
  const base = 'http://127.0.0.1:' + server.address().port;
  const request = (options = {}, path = '/v1/community') => fetch(base + path, options);
  const post = (data = body, headers = auth) => request({method: 'POST', headers, body: data, duplex: 'half'});
  return {request, post, tokens, calls, advance: () => {clock += 60_000;}};
}

test('public health only reports availability and exposes no other service routes', async t => {
  const {request, tokens} = await fixture(t);
  const res = await request({}, '/v1/health');
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), {available: true});
  assert.equal(res.headers.get('cache-control'), 'no-store');
  for (const path of ['/v1/ratings', '/v1/community?token=bad', '/v1/community/']) {
    assert.equal((await request({}, path)).status, 404);
  }
  assert.equal(tokens.length, 0);
});

test('preflight accepts only official HTTPS sites, POST and approved headers', async t => {
  const {request, post, tokens} = await fixture(t);
  const preflight = (site, method = 'POST', headers = 'authorization, content-type') => request({
    method: 'OPTIONS',
    headers: {Origin: site, 'Access-Control-Request-Method': method, 'Access-Control-Request-Headers': headers}
  });
  for (const site of [origin, 'https://catnmice.com']) {
    const res = await preflight(site);
    assert.equal(res.status, 204);
    assert.equal(res.headers.get('access-control-allow-origin'), site);
    assert.equal(res.headers.get('access-control-allow-methods'), 'POST');
    assert.equal(res.headers.get('access-control-allow-headers'), 'Authorization, Content-Type');
    assert.equal(res.headers.has('access-control-allow-credentials'), false);
    assert.match(res.headers.get('vary'), /Origin/);
  }
  for (const site of ['null', 'http://www.catnmice.com', origin + '.example.org', origin + ':8443', 'https://hub.catnmice.com']) {
    const res = await preflight(site);
    assert.equal(res.status, 403);
    assert.equal(res.headers.has('access-control-allow-origin'), false);
    assert.equal((await post(body, {...auth, Origin: site})).status, 403);
  }
  assert.equal((await post(body, {Authorization: 'Bearer alice', 'Content-Type': 'application/json'})).status, 403);
  assert.equal((await preflight(origin, 'DELETE')).status, 403);
  assert.equal((await preflight(origin, 'POST', 'X-Uid')).status, 403);
  assert.equal((await request({headers: {Origin: origin}})).status, 405);
  assert.equal(tokens.length, 0);
});

test('POST uses only the verified account and requires an exact username match', async t => {
  const {post, calls, tokens} = await fixture(t);
  for (const value of ['', 'Basic alice', 'Bearer two tokens']) {
    assert.equal((await post(body, {...auth, Authorization: value})).status, 401);
  }
  assert.equal(tokens.length, 0);
  assert.equal((await post(body, {...auth, Authorization: 'Bearer expired'})).status, 401);
  assert.equal((await post(body, {...auth, Authorization: 'Bearer guest'})).status, 403);
  assert.equal((await post(body, {...auth, Authorization: 'Bearer bob'})).status, 403);
  assert.equal((await post(JSON.stringify({action: 'list'}))).status, 400);
  assert.equal((await post(JSON.stringify({action: 'list', username: 'alice'}))).status, 403);
  assert.equal(calls.length, 0);
  const message = {action: 'seat', game: 'warrealms', lobbyId: 'room1', username: 'Alice'};
  const res = await post(JSON.stringify(message), {...auth, 'Content-Type': 'application/json; charset=UTF-8'});
  assert.equal(res.status, 200);
  assert.equal(res.headers.get('access-control-allow-origin'), origin);
  assert.deepEqual(await res.json(), {matches: [], eligible: ['stonefall']});
  assert.deepEqual(calls, [{player: {uid: 'a', username: 'Alice'}, message}]);
});

test('malformed, oversized, chunked and unexpected inputs are stopped before Firebase reads', async t => {
  const {post, tokens} = await fixture(t);
  for (const data of ['{', '[]', 'null', Buffer.from([255]), '{"action":"list","username":"Alice","uid":"b"}',
    '{"action":"settle","username":"Alice"}']) {
    assert.equal((await post(data)).status, 400);
  }
  assert.equal((await post(body, {...auth, 'Content-Type': 'text/plain'})).status, 415);
  assert.equal((await post(body, {...auth, 'Content-Encoding': 'gzip'})).status, 415);
  assert.equal((await post('a'.repeat(8193))).status, 413);
  assert.equal((await post(Readable.from([Buffer.alloc(5000), Buffer.alloc(3200)]))).status, 413);
  assert.equal(tokens.length, 0);
});

test('safe errors never include credentials or internal details', async t => {
  const errors = [{status: 409}, {status: 500}, {code: 'SOURCE_CONFLICT'}, {}];
  const {post} = await fixture(t, {async community() {
    throw Object.assign(Error('private error with secret token'), errors.shift());
  }});
  for (const status of [409, 503, 409, 503]) {
    const res = await post();
    assert.equal(res.status, status);
    assert.equal(res.headers.get('access-control-allow-origin'), origin);
    const data = await res.json();
    assert.deepEqual(Object.keys(data), ['error']);
    assert.doesNotMatch(data.error, /secret|token|private/);
  }
});

test('a verified UID shares its minute budget across tokens without blocking another account', async t => {
  const {post, calls, advance} = await fixture(t);
  for (let i = 0; i < 60; i++) {
    const res = await post(body, {...auth, Authorization: 'Bearer token' + i});
    assert.equal(res.status, 200);
    await res.json();
  }
  const limited = await post(body, {...auth, 'X-Forwarded-For': '192.0.2.1'});
  assert.equal(limited.status, 429);
  assert.equal(limited.headers.get('retry-after'), '60');
  assert.equal(calls.length, 60);
  const bob = await post(JSON.stringify({action: 'list', username: 'Bob'}), {...auth, Authorization: 'Bearer bob'});
  assert.equal(bob.status, 200);
  advance();
  assert.equal((await post()).status, 200);
});
