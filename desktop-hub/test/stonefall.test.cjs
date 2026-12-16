'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const {once} = require('node:events');
const {setTimeout:delay} = require('node:timers/promises');
const {hasServerManagerPack} = require('../desktop/server-manager.cjs');

const root = path.resolve(__dirname,'../content/packs/stonefall');
const spec = require('../content/pack-index.json').stonefall;
const moduleAt = file => import(pathToFileURL(path.join(root,file)).href);
async function until(check) {
  for (let i=0; i<250; ++i) {
    if (check()) return;
    await delay(30);
  }
  assert.fail('Timed out waiting for '+check);
}

test('Stonefall pack serves one authoritative room through the Game Hub gateway',
  {skip:!spec?.hosting,timeout:20000}, async t => {
  assert.ok(hasServerManagerPack('stonefall',spec,root));
  const {start} = await moduleAt('manager/adapter.mjs');
  const {ManagedRoom} = await moduleAt('game/managed.js');
  const {restoreSetup,gameSettings} = await moduleAt('game/setup.js');
  const {Replica} = await moduleAt('game/sync.js');
  const {getMap} = await moduleAt('game/maps.js');
  const {Match} = await moduleAt('game/match.js');
  const {createGateway,join} = require(path.join(root,'manager/gateway.cjs'));
  const adapter = await start({packRoot:root,name:'Citadel',onFailure:assert.fail});
  const gateway = createGateway({adapter, gameId:'stonefall',hostId:'test',name:'Citadel',visibility:'public'});
  const aEvents = [], bEvents = [];
  const a = new ManagedRoom(e=>aEvents.push(e)), b = new ManagedRoom(e=>bEvents.push(e));
  t.after(async () => { a.close(); b.close(); await gateway.close(); await adapter.close(); });
  gateway.server.listen(0,'127.0.0.1');
  await once(gateway.server,'listening');
  const origin = 'http://127.0.0.1:'+gateway.server.address().port;
  const privateGateway = createGateway({adapter, gameId:'stonefall',hostId:'private',name:'Citadel',
    visibility:'code',getCode:()=>'0042'});
  privateGateway.server.listen(0,'127.0.0.1');
  await once(privateGateway.server,'listening');
  const privateUrl = 'http://127.0.0.1:'+privateGateway.server.address().port;
  try {
    const grant = code => fetch(privateUrl+'/__catnmice/access',{method:'POST',
      headers:{'Content-Type':'application/json'},body:JSON.stringify({code})});
    assert.equal((await fetch(privateUrl+'/index.html')).status,403);
    assert.equal((await grant('0041')).status,403);
    const login = await grant('0042');
    assert.equal(login.status,204);
    const headers = {cookie:login.headers.get('set-cookie').split(';')[0]};
    assert.equal((await fetch(privateUrl+join,{headers})).status,200);
    const WebSocket = require(path.join(root,'manager/vendor/ws/index.js'));
    const socket = new WebSocket(privateUrl.replace('http:','ws:')+'/api/stonefall',{headers});
    await once(socket,'open');
    socket.send(JSON.stringify({type:'join',name:'Code guest'}));
    assert.equal(JSON.parse((await once(socket,'message'))[0]).id,0);
    socket.close();
    await until(()=>adapter.getStatus().players===0);
  } finally { await privateGateway.close(); }
  const response = await fetch(origin+join+'?name=Ash');
  assert.equal(response.status,200);
  assert.equal(response.url,origin+'/index.html?server=1&name=Ash');
  assert.equal((await fetch(origin+'/manager/adapter.mjs')).status,404);
  await a.joinServer('Ash',origin);
  await b.joinServer('Oak',origin);
  await until(()=>a.roster.length===2);
  assert.equal(a.isHost,true);
  assert.equal(b.isHost,false);
  // Exercise the full arena roster before switching to smaller modes.
  const guests = Array.from({length:6},()=>new ManagedRoom(()=>{}));
  t.after(()=>guests.forEach(c=>c.close()));
  await Promise.all(guests.map((client,i)=>client.joinServer('Guest '+i,origin)));
  await until(()=>a.roster.length===8);
  assert.equal((await gateway.getStatus()).capacity,8);
  assert.equal((await gateway.getStatus()).joinable,false);
  assert.equal((await fetch(origin+join)).status,409);
  await assert.rejects(new ManagedRoom(()=>{}).joinServer('Ninth',origin),/full/);
  a.start({...gameSettings(restoreSetup({mode:'team'}),a),seed:35});
  await until(()=>guests.every(c=>c.playing) && aEvents.some(e=>e.snapshot?.players.length===8));
  a.menu();
  await until(()=>guests.every(c=>!c.playing) && !a.playing && !b.playing);
  for (const guest of guests) guest.close();
  await until(()=>a.roster.length===2 && b.roster.length===2);
  aEvents.length = bEvents.length = 0;
  a.setMode('duel');
  await until(()=>b.capacity===2);
  assert.equal((await gateway.getStatus()).joinable,false);
  assert.deepEqual(adapter.getRoster().map(p=>p.name),['Ash','Oak']);
  const profile = restoreSetup({mode:'duel'});
  const settings = {...gameSettings(profile,a), seed:42};
  b.send({type:'start',settings});
  a.start({...settings, humans:1});
  await until(()=>aEvents.some(e=>e.type==='notice'));
  assert.equal(adapter.getStatus().phase,'waiting');
  a.start(settings);
  await until(()=>bEvents.some(e=>e.type==='frame'));
  assert.equal((await fetch(origin+join)).status,409);
  const config = bEvents.find(e=>e.type==='start').settings;
  const replica = new Replica(new Match({...config,map:getMap(config.map,config)}));
  assert.ok(replica.receive(bEvents.find(e=>e.type==='frame').snapshot));
  assert.deepEqual(replica.match.players.map(p=>p.name),['Ash','Oak']);
  await until(()=>bEvents.some(e=>e.snapshot?.time>0));
  b.sendInput({yaw:1.234,pitch:0,forward:1});
  await until(()=>aEvents.some(e=>e.snapshot?.players[1][17]===1234));
  a.menu();
  await until(()=>!a.playing&&!b.playing);
  a.setMode('zombies');
  await until(()=>b.capacity===4);
  a.start({...gameSettings(restoreSetup({mode:'zombies'}),a),seed:12});
  await until(()=>bEvents.some(e=>e.type==='frame'&&e.round===3));
  a.close();
  await until(()=>b.isHost && b.id===0 && !b.playing);
  assert.equal((await gateway.getStatus()).joinable,true);
});
