import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import { test } from 'node:test';
import { MAPS, MAP_BY_ID } from '../maps.mjs';
import { createQuestionDeck, drawQuestion, gradeQuestion } from '../questions.mjs';
import { createRoom } from '../host/room.mjs';
import { createRequestHandler } from '../host/adapter.mjs';
import gatewayModule from '../../server-manager/host/gateway.cjs';

const seed = 71;

function scenario() {
  let time = 0;
  let idle = 0;
  const room = createRoom({ clock: () => time, seedSource: () => seed, onIdle: () => idle++ });
  function setTime(value, ...keepers) {
    while (time < value) {
      time = Math.min(time + 5000, value);
      room.advance(time);
      for (const session of keepers) room.authenticate(session.token, time);
    }
  }
  function command(session, type, payload = {}) {
    room.advance(time);
    const member = room.authenticate(session.token, time);
    return room.command(member, type, payload, time);
  }
  function view(session) {
    room.advance(time);
    return room.snapshot(room.authenticate(session.token, time), time);
  }
  return { room, clock: () => time, setTime, command, view, idleCount: () => idle };
}

test('managed room has host-only configuration and promotes a late player at a pulse', () => {
  const { room, setTime, command, view } = scenario();
  const host = room.join({ name: 'Speaker' });
  const second = room.join({ name: 'General' });
  assert.equal(host.snapshot.self.isHost, true);
  assert.equal(second.snapshot.self.isHost, false);
  assert.equal(command(second, 'start').status, 403);
  assert.equal(command(host, 'configure', { capacity: 3, mapId: MAPS[0].id }).ok, true);
  assert.equal(command(host, 'start').ok, true);
  assert.deepEqual(room.getStatus(), { phase: 'playing', players: 2, capacity: 3, queued: 0, joinable: true });
  const late = room.join({ name: 'Scout' });
  assert.equal(late.snapshot.self.awaitingBot, true);
  assert.equal(late.snapshot.self.seatId, null);
  setTime(14_999, host, second, late);
  assert.equal(view(late).self.seatId, null);
  setTime(15_000, host, second, late);
  const state = view(late);
  assert.equal(state.self.spectating, false);
  assert.equal(state.match.seats.find(seat => seat.id === state.self.seatId).name, 'Scout');
});

test('online question answers stay private to the host until the shared deadline', () => {
  const { room, setTime, command, view } = scenario();
  const first = room.join({ name: 'Speaker' });
  const second = room.join({ name: 'General' });
  assert.equal(command(first, 'configure', { capacity: 2, mapId: MAPS[0].id }).ok, true);
  assert.equal(command(first, 'start').ok, true);
  const initialized = view(first);
  const chapter = MAP_BY_ID[initialized.mapId].chapters.find(item => item.id === initialized.chapterId);
  const options = { topic: chapter.questionTopic, type: 'choice', difficulty: 'starter' };
  const deck = createQuestionDeck({ seed, topics: [chapter.questionTopic], difficulty: 'mixed' });
  const fullQuestion = drawQuestion(deck, options);
  setTime(25_000, first, second);
  const firstOpen = view(first);
  const secondOpen = view(second);
  assert.equal(firstOpen.question.id, fullQuestion.id);
  assert.equal(firstOpen.question.id, secondOpen.question.id);
  assert.equal(firstOpen.question.closesAt, secondOpen.question.closesAt);
  assert.equal('answer' in firstOpen.question, false);
  assert.equal('correct' in firstOpen.question, false);
  assert.equal(firstOpen.reveal, null);
  const correct = firstOpen.question.choices.find(choice => gradeQuestion(fullQuestion, choice.id).correct);
  assert.equal(command(first, 'answer', { questionId: firstOpen.question.id, response: correct.id }).ok, true);
  assert.equal(command(first, 'answer', { questionId: firstOpen.question.id, response: correct.id }).status, 409);
  assert.equal(view(first).question.submitted, true);
  const closeAt = firstOpen.question.closesAt;
  setTime(closeAt - 1, first, second);
  assert.equal(view(first).reveal, null);
  assert.equal(view(first).match.seats[0].token, false);
  setTime(closeAt, first, second);
  const firstClosed = view(first);
  const secondClosed = view(second);
  assert.equal(firstClosed.reveal.correct, true);
  assert.equal(firstClosed.reveal.questionId, firstOpen.question.id);
  assert.equal(secondClosed.reveal.correct, null);
  assert.equal(firstClosed.match.seats[0].token, true);
  assert.equal(secondClosed.match.seats[1].token, false);
});

test('room reserves a disconnected seat, then converts it to a bot and queues late spectators', () => {
  const { room, setTime, command, view } = scenario();
  const first = room.join({ name: 'Speaker' });
  const second = room.join({ name: 'General' });
  assert.equal(command(first, 'start').ok, true);
  setTime(44_000, first);
  const resumed = room.join({ token: second.token, name: 'Different display name' });
  assert.equal(resumed.snapshot.self.seatId, second.snapshot.self.seatId);
  assert.equal(resumed.snapshot.members.find(member => member.id === second.snapshot.self.memberId).name, 'General');
  setTime(120_100, first);
  assert.equal(view(first).match.seats.find(seat => seat.id === second.snapshot.self.seatId).bot, true);
  const spectator = room.join({ token: second.token, name: 'General' });
  assert.equal(spectator.snapshot.self.spectating, true);
  assert.equal(spectator.snapshot.self.queued, 1);
  assert.equal(command(spectator, 'order').status, 409);
  assert.equal(room.getStatus().joinable, true);
});

test('finished rooms fill queued seats and rotate to a different random map on rematch', () => {
  const { room, setTime, command, view } = scenario();
  const first = room.join({ name: 'Speaker' });
  const second = room.join({ name: 'General' });
  assert.equal(command(first, 'configure', { capacity: 2 }).ok, true);
  assert.equal(command(first, 'start').ok, true);
  const lastMap = view(first).mapId;
  setTime(900_000, first, second);
  assert.equal(view(first).phase, 'finished');
  const queued = room.join({ name: 'Next challenger' });
  assert.equal(queued.snapshot.self.queued, 1);
  assert.equal(command(second, 'leave').ok, true);
  assert.equal(command(first, 'rematch').ok, true);
  assert.equal(view(queued).self.spectating, false);
  assert.equal(command(first, 'start').ok, true);
  assert.notEqual(view(first).mapId, lastMap);
});

test('idle shutdown starts only after a previously occupied room empties', () => {
  const { room, setTime, idleCount } = scenario();
  setTime(180_000);
  assert.equal(idleCount(), 0);
  room.join({ name: 'Speaker' });
  setTime(224_999);
  assert.equal(idleCount(), 0);
  setTime(225_000);
  assert.equal(idleCount(), 1);
  assert.equal(room.getStatus().joinable, false);
});

async function memoryRequest(handle, url, { token, method = 'GET', body } = {}) {
  const input = Readable.from(body === undefined ? [] : [Buffer.from(JSON.stringify(body))]);
  Object.assign(input, {
    url, method, headers: {
      host: '127.0.0.1', ...(token ? { authorization: 'Bearer ' + token } : {}),
      ...(body === undefined ? {} : { 'content-type': 'application/json' })
    }
  });
  const chunks = [];
  const res = new Writable({ write(chunk, encoding, done) { chunks.push(chunk); done(); } });
  res.writeHead = (status, headers) => Object.assign(res, { status, headers, headersSent: true });
  const sent = once(res, 'finish');
  await handle(input, res);
  await sent;
  return { status: res.status, headers: res.headers, text: Buffer.concat(chunks).toString('utf8') };
}

test('native invitations serve game assets, hide question data and poll live state', async () => {
  const room = createRoom({ seedSource: () => seed });
  const handle = createRequestHandler({ room });
  const request = (url, options) => memoryRequest(handle, url, options);
  const redirect = await request('/?name=Scout');
  assert.equal(redirect.status, 302);
  assert.equal(redirect.headers.Location, '/game/historyrush.html?online=1&hosted=1&name=Scout');
  const asset = await request('/game/history-rush/engine.mjs');
  assert.equal(asset.status, 200);
  assert.match(asset.headers['Content-Type'], /javascript/);
  for (const file of ['/game/history-rush/questions.mjs', '/game/history-rush/host/room.mjs', '/game/historyrush-worker.js']) {
    assert.equal((await request(file)).status, 404);
  }
  assert.equal((await request('/api/history-rush/state')).status, 401);
  const result = await request('/api/history-rush/session', { method: 'POST', body: { name: 'Scout' } });
  assert.equal(result.status, 200);
  const joined = JSON.parse(result.text);
  assert.equal(joined.snapshot.self.isHost, true);
  const token = joined.token;
  const authenticated = await request('/api/history-rush/state', { token });
  assert.equal(authenticated.status, 200);
  const state = JSON.parse(authenticated.text);
  assert.equal(state.self.seatId, joined.snapshot.self.seatId);
  const pending = request('/api/history-rush/state?after=' + state.revision, { token });
  const started = await request('/api/history-rush/command', { token, method: 'POST', body: { type: 'start' } });
  assert.equal(started.status, 200);
  assert.equal(JSON.parse((await pending).text).phase, 'playing');
});

const nativeRequest = http.request.bind(http);

async function listenOnPipe(server) {
  const id = 'history-rush-' + randomUUID();
  const pipe = process.platform === 'win32' ? '\\\\.\\pipe\\' + id : join(tmpdir(), id + '.sock');
  server.listen(pipe);
  await once(server, 'listening');
  return pipe;
}

function throughPipe(socketPath, path, { method = 'GET', headers, body } = {}) {
  return new Promise((resolve, reject) => {
    const outgoing = nativeRequest({
      socketPath, path, method, headers: { Host: 'rush.test', ...headers }
    }, response => {
      const chunks = [];
      response.on('data', chunk => chunks.push(chunk));
      response.on('error', reject);
      response.on('end', () => resolve({
        status: response.statusCode, headers: response.headers, text: Buffer.concat(chunks).toString('utf8')
      }));
    });
    outgoing.once('error', reject);
    outgoing.end(body === undefined ? undefined : JSON.stringify(body));
  });
}

test('the shared gateway accepts a private code and lets a full match receive spectators', async t => {
  const game = scenario();
  const native = http.createServer(createRequestHandler({ room: game.room, clock: game.clock }));
  const nativePipe = await listenOnPipe(native);
  const gateway = gatewayModule.createGateway({
    adapter: {
      origin: 'http://127.0.0.1:4567',
      getStatus: game.room.getStatus,
      joinPath: () => '/game/historyrush.html?online=1&hosted=1'
    },
    gameId: 'historyrush', hostId: 'test', name: 'Cedar room', visibility: 'code', getCode: () => '0642'
  });
  t.after(async () => {
    await gateway.close();
    await new Promise(done => native.close(done));
  });
  const gatewayPipe = await listenOnPipe(gateway.server);
  t.mock.method(http, 'request', (options, callback) => nativeRequest({
    ...options, ...(Number(options.port) === 4567 ? { socketPath: nativePipe } : {})
  }, callback));
  const call = (path, options) => throughPipe(gatewayPipe, path, options);
  const locked = await call('/api/history-rush/session', {
    method: 'POST', body: { name: 'Scout' }, headers: { 'Content-Type': 'application/json' }
  });
  assert.equal(locked.status, 403);
  const admission = await call('/__catnmice/access', {
    method: 'POST', body: { code: '0642' },
    headers: { Origin: 'http://rush.test', 'Content-Type': 'application/json' }
  });
  assert.equal(admission.status, 204);
  const cookie = admission.headers['set-cookie'][0].split(';')[0];
  async function enter(name) {
    const invite = await call('/__catnmice/join?name=' + encodeURIComponent(name), { headers: { Cookie: cookie } });
    assert.equal(invite.status, 302);
    assert.equal(invite.headers.location, '/game/historyrush.html?online=1&hosted=1&name=' + name);
    const reply = await call('/api/history-rush/session', {
      method: 'POST', body: { name }, headers: {
        Cookie: cookie, Origin: 'http://rush.test', 'Content-Type': 'application/json'
      }
    });
    assert.equal(reply.status, 200);
    return JSON.parse(reply.text);
  }
  const first = await enter('Scout');
  const second = await enter('Commander');
  assert.equal(game.command(first, 'configure', { capacity: 2, fillBots: false }).ok, true);
  assert.equal(game.command(first, 'start').ok, true);
  game.setTime(130_000, first, second);
  const status = JSON.parse((await call('/__catnmice/status')).text);
  assert.equal(status.players, status.capacity);
  assert.equal(status.joinable, true);
  const watcher = await enter('Watcher');
  assert.equal(watcher.snapshot.self.spectating, true);
  assert.equal(watcher.snapshot.self.queued, 1);
});
