'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const {once} = require('node:events');
const {startOffline,offlineLaunchUrl} = require('../desktop/offline.cjs');
const {hasServerManagerPack} = require('../desktop/server-manager.cjs');
const game = require('../content/catalog.json').games.find(g => g.id === 'pixelshooter');
const spec = require('../content/pack-index.json').pixelshooter;
const root = path.resolve(__dirname, '../content/packs/pixelshooter');

test('Pixel Shooter credits Jay and offers solo, multiplayer and direct lobby access', () => {
  assert.equal(game.creator, 'Jay');
  assert.equal(game.liveLobbyGame, game.id);
  assert.equal(game.multiplayerRoute, game.route+'?online=1');
  assert.deepEqual(game.actions.map(a => a.type), ['single','online','live']);
  const local = 'http://127.0.0.1:31415/game/index.html';
  assert.equal(offlineLaunchUrl(game,local), local+'?local=1');
});

test('the installed Pixel Shooter export serves WebAssembly and supports asset ranges',
  {skip:!spec}, async t => {
  const local = await startOffline({...game,offline:spec}, root);
  t.after(() => local.close());
  const wasm = await fetch(new URL('index.wasm', local.url), {headers:{Range:'bytes=0-3'}});
  assert.equal(wasm.status, 206);
  assert.equal(wasm.headers.get('content-type'), 'application/wasm');
  assert.deepEqual([...await wasm.bytes()], [0,97,115,109]);
  const pack = await fetch(new URL('index.pck', local.url), {method:'HEAD'});
  assert.ok(pack.ok && Number(pack.headers.get('content-length')) > 0);
});

test('two players share a private Pixel Shooter match through the packaged gateway',
  {skip:!spec?.hosting, timeout:15000}, async t => {
  assert.ok(hasServerManagerPack(game.id, spec, root));
  const {start} = await import(pathToFileURL(path.join(root,'manager/adapter.mjs')).href);
  const {createGateway, join, status} = require(path.join(root,'manager/gateway.cjs'));
  const WebSocket = require(path.join(root,'server/vendor/ws/index.js'));
  const adapter = await start({packRoot:root, onFailure:assert.fail});
  const gateway = createGateway({adapter,gameId:game.id,hostId:'test',name:'Training',visibility:'code',getCode:()=>'0042'});
  const sockets = [];
  t.after(async () => {
    for (const socket of sockets) socket.terminate();
    await gateway.close();
    await adapter.close();
  });
  gateway.server.listen(0,'127.0.0.1');
  await once(gateway.server,'listening');
  const origin = 'http://127.0.0.1:'+gateway.server.address().port;
  const url = origin.replace('http:', 'ws:')+'/ws';
  assert.equal((await fetch(origin+'/index.pck')).status,403);
  const blocked = new WebSocket(url);
  await assert.rejects(once(blocked,'open'),/403/);
  const permit = code => fetch(origin+'/__catnmice/access',{method:'POST',
    headers:{'Content-Type':'application/json'},body:JSON.stringify({code})});
  assert.equal((await permit('0043')).status,403);
  const grant = await permit('0042');
  assert.equal(grant.status,204);
  const headers = {cookie:grant.headers.get('set-cookie').split(';')[0], origin};
  const response = await fetch(origin+join+'?name=Jay',{headers});
  assert.equal(response.status,200);
  assert.equal(response.url,origin+'/index.html?server=1&name=Jay');
  assert.equal((await fetch(origin+'/server/server.mjs',{headers})).status,404);
  for (const name of ['Jay','Guest']) {
    const socket = new WebSocket(url,{headers});
    sockets.push(socket);
    await once(socket,'open');
    socket.send(JSON.stringify({type:'join',name}));
    const welcome = JSON.parse((await once(socket,'message'))[0]);
    assert.equal(welcome.type,'welcome');
  }
  const lobby = await (await fetch(origin+status)).json();
  assert.equal(lobby.game, game.id);
  assert.equal(lobby.phase, 'playing');
  assert.equal(lobby.capacity,8);
  assert.equal(lobby.players,2);
  assert.ok(!JSON.stringify(lobby).includes('Jay'));
  assert.deepEqual(adapter.getRoster().map(p=>p.name), ['Jay','Guest']);
  sockets[0].send(JSON.stringify({type:'input',x:0,z:-1,yaw:0,pitch:0,seq:9}));
  const signal = AbortSignal.timeout(3000);
  while (true) {
    const state = JSON.parse((await once(sockets[1],'message',{signal}))[0]);
    if (state.players.some(p => p.name==='Jay' && p.seq===9)) break;
  }
});
