'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { createGateway, snapshot, responseHeaders } = require('../host/gateway.cjs');
const { advertise, runHost, readConfig } = require('../host/supervisor.cjs');

function socketPath() {
  const id = 'catnmice-' + randomUUID();
  return process.platform === 'win32' ? '\\\\.\\pipe\\' + id : path.join(os.tmpdir(), id + '.sock');
}
function listen(server, pipe) {
  return new Promise((resolve, reject) => server.once('error', reject).listen(pipe, resolve));
}

test('public and private joins, native HTTP and WebSocket admission', async t => {
  const nativePipe = socketPath(), gatewayPipe = socketPath(), publicPipe = socketPath(), signalPipe = socketPath();
  const native = http.createServer((req, res) => res.end(JSON.stringify({ host: req.headers.host,
    cookie: req.headers.cookie || '', origin: req.headers.origin })));
  native.on('upgrade', (req, peer) => {
    peer.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n');
    peer.once('data', data => peer.end(data));
    peer.on('error', () => {});
  });
  await listen(native, nativePipe);
  t.after(() => new Promise(resolve => native.close(resolve)));
  let players = 1;
  const options = { adapter: { origin: 'http://127.0.0.1:4567', getStatus: () => ({ phase: 'waiting', capacity: 2, players }),
    joinPath: () => '/play?round=7#native' }, gameId: 'cat', hostId: randomUUID(), name: 'Mouse house', getCode: () => '0123' };
  const gateway = createGateway({ ...options, visibility:'code' });
  const publicGateway = createGateway({ ...options, visibility:'public' });
  const signalGateway = createGateway({ ...options, gameId:'lastsignal', visibility:'code' });
  await listen(gateway.server, gatewayPipe);
  await listen(publicGateway.server, publicPipe);
  await listen(signalGateway.server, signalPipe);
  t.after(() => Promise.all([gateway.close(), publicGateway.close(), signalGateway.close()]));
  // Windows pipes and Unix sockets exercise the same HTTP/Upgrade streams without requiring an open TCP port.
  const request = http.request.bind(http);
  t.mock.method(http, 'request', (opts, cb) => {
    assert.equal(opts.hostname, '127.0.0.1');
    assert.equal(Number(opts.port), 4567);
    return request({ ...opts, socketPath: nativePipe, agent:false }, cb);
  });
  function call(url, { method='GET', body, headers={}, pipe=gatewayPipe }={}) {
    return new Promise((resolve, reject) => {
      const req = request({ socketPath: pipe, path: url, method, agent:false, headers:{
        Host:'laptop.test', ...(body && { 'Content-Type':'application/json' }), ...headers } }, res => {
        let data='';
        res.setEncoding('utf8').on('data', chunk => { data += chunk; });
        res.on('end', () => resolve({ status:res.statusCode, headers:res.headers, data }));
      });
      req.on('error', reject).end(body && JSON.stringify(body));
    });
  }
  const fields = JSON.parse((await call('/__catnmice/status')).data);
  assert.equal(fields.hostId, options.hostId);
  assert.equal(fields.joinable, true);
  assert.equal(Object.hasOwn(fields, 'code'), false);
  const publicJoin = await call('/__catnmice/join?name=Jay', { pipe:publicPipe });
  assert.equal(publicJoin.headers.location, '/play?round=7&name=Jay#native');
  assert.equal((await call('/__catnmice/join')).status, 200);
  assert.equal((await call('/play')).status, 403);
  assert.equal((await call('/__catnmice/access',{ method:'POST',body:{ code:'123' } })).status, 403);
  assert.equal((await call('/__catnmice/access',{ method:'POST',body:{ code:'0123' },headers:{Origin:'https://other.test'} })).status, 403);
  const granted = await call('/__catnmice/access',{ method:'POST',body:{ code:'0123' } });
  assert.equal(granted.status, 204);
  assert.match(granted.headers['set-cookie'][0], /HttpOnly/);
  const cookie = granted.headers['set-cookie'][0].split(';')[0];
  const headers = { Cookie:cookie + '; local=native', Origin:'http://laptop.test' };
  assert.equal((await call('/__catnmice/join?name=Jules',{headers})).headers.location, '/play?round=7&name=Jules#native');
  assert.deepEqual(JSON.parse((await call('/play',{headers})).data),
    {host:'127.0.0.1:4567',cookie:'local=native',origin:'http://127.0.0.1:4567'});
  assert.equal((await call('/api/desktop/shutdown',{headers,method:'POST'})).status, 404);
  players = 2;
  assert.equal((await call('/__catnmice/join',{headers})).status, 409);
  function upgrade(headers, url='/socket', pipe=gatewayPipe) {
    return new Promise((resolve, reject) => {
      const req = request({ socketPath:pipe,path:url,agent:false,headers:{
        Host:'laptop.test', Connection:'Upgrade', Upgrade:'websocket', ...headers } });
      req.on('error',reject);
      req.on('response', res => { res.resume(); resolve(res.statusCode); });
      req.on('upgrade', (_,socket) => {
        socket.on('error',reject).once('data', data => { socket.destroy(); resolve(data.toString()); });
        socket.write('frame bytes');
      });
      req.end();
    });
  }
  assert.equal(await upgrade({}), 403);
  assert.equal(await upgrade({...headers,Origin:'https://other.test'}), 403);
  assert.equal(await upgrade(headers,'/control'), 403);
  assert.equal(await upgrade(headers), 'frame bytes');
  const signalAccess = await call('/__catnmice/access', {pipe:signalPipe,method:'POST',body:{code:'0123'}});
  const signalClient = {Cookie:signalAccess.headers['set-cookie'][0].split(';')[0]};
  for (const path of ['/ws', '/mobile/ws']) {
    assert.equal(await upgrade({},path,signalPipe),403);
    assert.equal(await upgrade(signalClient,path,signalPipe),'frame bytes');
    assert.equal(await upgrade({...signalClient,Origin:'https://other.test'},path,signalPipe),403);
  }
  assert.equal(await upgrade(signalClient,'/control',signalPipe),403);
});

test('a stale listing cannot promise a locked or full seat', () => {
  const state = { players:1, capacity:2, phase:'playing' };
  assert.equal(snapshot(state).joinable, false);
  assert.equal(snapshot({...state,joinable:true}).joinable, true);
  assert.equal(snapshot({...state,players:2,joinable:true}).joinable, false);
  assert.equal(snapshot({...state,phase:'finished',joinable:true}).joinable, false);
  assert.throws(() => snapshot({...state,players:-1}));
});

test('Last Signal mobile socket policy uses the public tunnel or LAN address', () => {
  const headers = { 'content-security-policy': "connect-src 'self' ws://127.0.0.1:1234; frame-ancestors 'none'" };
  function policy(host) {
    return responseHeaders('lastsignal', { headers:{host}, socket:{} }, headers, '127.0.0.1:1234')['content-security-policy'];
  }
  assert.match(policy('signal.trycloudflare.com'), / wss:\/\/signal\.trycloudflare\.com;/);
  assert.match(policy('192.168.0.2:8795'), / ws:\/\/192\.168\.0\.2:8795;/);
  assert.equal(policy("evil;'"), headers['content-security-policy']);
});

test('a successful listing adopts its reserved code and releases its lease on stop', async () => {
  const stop = new AbortController();
  const lease = {code:'0010',updateTime:'revision2'};
  let activeCode = '0001', released;
  const directory = {
    async reserve(record, preferred) {
      assert.equal(preferred, '0001'); assert.equal(record.hostId, 'host'); return lease;
    },
    async release(value) { released = value; }
  };
  await assert.rejects(advertise({ config:{name:'Server',visibility:'code'}, directory, hostId:'host',
    getStatus:async()=>({phase:'waiting',players:0,capacity:4}),getCode:()=>activeCode,
    setCode:next=>{activeCode=next;}, origin:'https://a.trycloudflare.com',signal:stop.signal,
    report:status=>{ assert.equal(status,'online'); stop.abort(); } }));
  assert.equal(activeCode, '0010');
  assert.equal(released,lease);
});

test('the supervisor gives actionable directory errors and preserves same-Wi-Fi play', async () => {
  for (const [error, guidance] of [
    [{status: 400, code: 'OPERATION_NOT_ALLOWED'}, /Enable Anonymous sign-in/],
    [{status: 403}, /Check the active Firestore rules/],
    [{status: 429}, /limiting listing requests/],
  ]) {
    const stop = new AbortController();
    const reports = [];
    await assert.rejects(advertise({ config: {name: 'Server', visibility: 'public'},
      directory: { async reserve() { throw error; } }, hostId: 'host',
      getStatus: async () => ({phase: 'waiting', players: 0, capacity: 4}),
      getCode: () => '0001', origin: 'https://a.trycloudflare.com', signal: stop.signal,
      report(status, detail) { reports.push({status, ...detail}); stop.abort(); },
    }));
    assert.equal(reports.length, 1);
    assert.equal(reports[0].status, 'lan-only');
    assert.match(reports[0].message, guidance);
    assert.match(reports[0].message, /Same-Wi-Fi play is available/);
  }
});

test('the supervisor monitors the right game instance, publishes a private code and stops its native game', async t => {
  await verifyManagedHost(t, 'trashtactics', 8793);
});

test('Pixel Shooter reserves its own directory, checks tunnel identity and releases the lease', async t => {
  await verifyManagedHost(t, 'pixelshooter', 8800);
});

async function verifyManagedHost(t, gameId, publicPort) {
  const pipe = socketPath(), original = net.Server.prototype.listen, stop = new AbortController();
  t.mock.method(net.Server.prototype, 'listen', function (port, bind) {
    assert.equal(port,publicPort); assert.equal(bind,'0.0.0.0'); return original.call(this,pipe);
  });
  let closed = 0, removed = 0;
  const statuses = [], samples = [], leased = {code:'0050',updateTime:'r1'}, tunnelAbort = new AbortController();
  const config = readConfig({CATNMICE_GAME_ID:gameId,CATNMICE_PORT:String(publicPort),CATNMICE_SERVER_NAME:'Game Night',
    CATNMICE_VISIBILITY:'code',CATNMICE_PACK_ROOT:__dirname,CATNMICE_DATA_DIR:__dirname,CATNMICE_CLOUDFLARED:process.execPath});
  const dependencies = {
    adapterModule:{ async start(opts) {
      assert.equal(opts.name,config.name);
      return {origin:'http://127.0.0.1:4567',getStatus:()=>({phase:'waiting',players:1,capacity:4}),
        getRoster:()=>[{name:'  A\u0001lex  ',host:true,ready:true,connected:true,transport:'websocket',
          rttMs:51.5,latencyAgeMs:gameId==='pixelshooter'?1700:30000,
          invite:'private-link',token:'secret',id:'private-id',identity:{email:'invalid'}}],
        joinPath:()=>'/play',close:async()=>{closed++;}};
    }},
    tunnelFactory(opts) {
      assert.equal(opts.probePath,'/__catnmice/status');
      assert.equal(opts.matchesProbe({game:'lastsignal',hostId:opts.probeId}),false);
      assert.equal(opts.matchesProbe({game:config.gameId,hostId:'other host'}),false);
      assert.equal(opts.matchesProbe({game:config.gameId,hostId:opts.probeId}),true);
      return {ready:Promise.resolve('https://example.trycloudflare.com'),signal:tunnelAbort.signal,
        diagnostics:()=>({tunnelRttMs:129, tunnelProbeSamples:7}),
        close:()=>tunnelAbort.abort()};
    },
    directoryFactory(opts) {
      assert.equal(opts.listingCollection,'managedGameDirectories/'+gameId+'/lobbies');
      assert.equal(opts.joinPath,'/__catnmice/join');
      return {async reserve(record) {
        assert.ok(!JSON.stringify(record).includes('Alex'));
        assert.equal(record.roster, undefined);
        assert.equal(record.rttMs, undefined);
        assert.equal(record.latencyAgeMs, undefined);
        assert.equal(record.players,1); assert.equal(record.joinable,true); assert.equal(record.game,config.gameId);
        assert.equal(opts.listingExtras(record).hostId.stringValue,record.hostId); return leased;
      }, async release(value) { assert.equal(value, leased); removed++; }};
    }
  };
  await assert.rejects(runHost(config,stop.signal,update=>{
    if (update.type === 'game-host-diagnostics') samples.push(update.diagnostics);
    else {
      statuses.push(update.status);
      if (update.status === 'online') assert.equal(update.code, leased.code);
    }
    if (statuses.includes('online') && samples.length) stop.abort();
  },dependencies));
  assert.deepEqual(statuses,['starting','online']);
  assert.equal(samples[0].phase, 'waiting');
  assert.equal(samples[0].playerCount, 1);
  assert.equal(samples[0].joinable, true);
  assert.deepEqual(samples[0].players, [
    {name:'Alex',host:true,ready:true,connected:true,transport:'websocket',
      ...(gameId==='pixelshooter'?{rttMs:51.5,latencyAgeMs:1700}:{})}
  ]);
  assert.equal(samples[0].connectedPlayers, 1);
  assert.equal(samples[0].expectedPlayers, 1);
  assert.equal(samples[0].readyPlayers, 1);
  assert.equal(samples[0].maxPlayers, 4);
  assert.equal(samples[0].localStatus, 'ready');
  assert.equal(samples[0].tunnelRttMs, 129);
  assert.equal(samples[0].tunnelProbeSamples, 7);
  assert.equal(closed,1); assert.equal(removed,1);
}
