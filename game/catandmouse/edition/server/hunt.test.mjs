import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { STARTER_LOADOUT } from '../simulation.mjs';
import { PROTOCOL_VERSION } from '../directory-config.mjs';
import { createMatchServer } from './match-server.mjs';

const options = {
  roomName: 'Flour Watch', hostName: 'Pip', map: 'flour-mill',
  difficulty: 'normal', capacity: 3, visibility: 'public'
};


async function peer(match) {
  const socket = new WebSocket(match.url.replace(/^http:/, 'ws:') + '/socket');
  const history = [];
  socket.addEventListener('message', event => history.push(JSON.parse(event.data)));
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true });
    socket.addEventListener('error', reject, { once: true });
  });
  return {
    send: (type, values = {}) => socket.send(JSON.stringify({ type, ...values })),
    join(values = {}) {
      this.send('join', { roomId: match.id, version: PROTOCOL_VERSION, name: 'Guest', ...values });
    },
    close: () => socket.close(),
    async next(type, predicate = () => true, timeout = 5_000) {
      const until = Date.now() + timeout;
      while (Date.now() < until) {
        const index = history.findIndex(message => message.type === type && predicate(message));
        if (index !== -1) return history.splice(index, 1)[0];
        await delay(10);
      }
      throw new Error('Missing ' + type + ': ' + JSON.stringify(history.slice(-3)));
    }
  };
}


test('hunt server synchronizes maze and stance without transmitting concealed hunters', {timeout: 22000}, async t=>{
  const match=await createMatchServer({...options,capacity:2,map:'manor-224',difficulty:'hard'});
  t.after(()=>match.close());
  for(const name of ['renderer.mjs','three.module.js','hunt.css','hunters.mjs','hunt-signs.mjs','exploration.mjs','models.mjs','climbing.mjs','climb-heights.mjs','art/building-icons.webp']){
    const res=await fetch(new URL('/'+name,match.url));
    assert.equal(res.status,200,name);await res.arrayBuffer();
  }
  const host=await peer(match),guest=await peer(match);
  host.join({hostToken:match.hostToken});
  const seat=await host.next('joined');
  guest.join();await guest.next('joined');
  const onlyGate=STARTER_LOADOUT.map(t=>t==='barricade'?'gate':t);
  guest.send('ready',{ready:true,loadout:onlyGate});
  await guest.next('error',m=>m.code==='loadout' && m.message.includes('two wall types'));
  for(const member of [host,guest])member.send('ready',{ready:true,loadout:[...STARTER_LOADOUT.slice(0,7),'gate']});
  await host.next('lobby',m=>m.lobby.canStart);
  host.send('start');
  const prepared=await guest.next('prepare');
  for(const member of [host,guest])member.send('loaded',{matchId:prepared.matchId});
  const [a,b]=await Promise.all([host.next('snapshot',undefined,11000),guest.next('snapshot',undefined,11000)]);
  assert.equal(a.state.worldVersion,1);
  assert.equal(a.state.mapId,'manor-224');
  assert.equal(a.state.seed,b.state.seed);
  assert.ok(a.state.seed);
  assert.ok(a.state.players.every(p=>p.loadout.includes('gate')));
  assert.equal(a.state.enemies.length,0);
  assert.ok(a.state.catHp.hp>0);
  assert.ok(!a.events.some(e=>e.kind==='cat'));
  host.send('input',{command:{type:'pace',mode:'sneak'}});
  await guest.next('delta',m=>m.changes.players?.some(p=>p.id===seat.playerId&&p.sneak));
  assert.deepEqual(a.state.nests,[]);
  host.send('input',{command:{type:'pace',mode:'run'}});
  host.send('input',{command:{type:'move',dx:1,dy:0}});
  await guest.next('delta',m=>m.changes.players?.some(p=>p.id===seat.playerId&&p.sprinting&&p.stamina<100));
  host.close();guest.close();
});
