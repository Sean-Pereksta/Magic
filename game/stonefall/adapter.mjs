// Installed in manager/ alongside Magic's gateway, using the same engine as the clients.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import {randomInt} from 'node:crypto';
import {once} from 'node:events';
import ws from './vendor/ws/index.js';
import {Match} from '../game/match.js';
import {getMap} from '../game/maps.js';
import {pack} from '../game/sync.js';
import {validGame, modes} from '../game/setup.js';
import {cleanName, cleanInput} from '../game/party.js';
import {validKit} from '../game/loadouts.js';
import {cleanBuild} from '../game/build.js';

const types = {html:'text/html; charset=utf-8', js:'text/javascript', css:'text/css',
  svg:'image/svg+xml', ttf:'font/ttf', woff2:'font/woff2', png:'image/png', webp:'image/webp', jpg:'image/jpeg'};
const capacityFor = mode => mode === 'duel' ? 2 : mode === 'zombies' ? 4 : 8;
const step = 1/60;

function serve(root, req, res) {
  const file = req.url.split('?')[0];
  const ext = file.split('.').at(-1);
  if (!['GET','HEAD'].includes(req.method) || !/^\/[a-zA-Z0-9_.-]+$/.test(file) || !Object.hasOwn(types,ext))
    return res.writeHead(404).end();
  fs.readFile(path.join(root,file), (error, data) => {
    if (error) return res.writeHead(404).end();
    res.writeHead(200, {'Content-Type':types[ext], 'Cache-Control':'no-store',
      'X-Content-Type-Options':'nosniff', 'Referrer-Policy':'no-referrer'});
    res.end(data);
  });
}

export async function start({packRoot, name, onFailure}) {
  const root = path.join(packRoot,'game');
  const server = http.createServer((req,res) => serve(root,req,res));
  const sockets = new ws.WebSocketServer({server, path:'/api/stonefall', maxPayload:8192, perMessageDeflate:false});
  const members = new Map();
  let capacity = 8, round = 0, game, countdown, last, elapsed, nextFrame, finishedAt;
  const leader = () => members.keys().next().value;
  const canJoin = () => !game && members.size < capacity;
  const send = (socket, message) => {
    if (socket.readyState !== ws.OPEN) return;
    if (socket.bufferedAmount > 512*1024) return socket.terminate();
    socket.send(JSON.stringify(message));
  };
  function broadcast(message) {
    for (const socket of members.keys()) send(socket,message);
  }
  function roster() {
    const seats = Array.from(members.values(), (p,i) => {
      if (!game) p.id = i;
      return {id:p.id, name:p.name, kit:p.kit, build:p.build};
    });
    for (const [socket,p] of members)
      send(socket,{type:'roster', id:p.id, roster:seats, capacity, name});
  }
  function lobby() {
    game = null;
    if (!members.size) capacity = 8;
    roster();
    broadcast({type:'menu', round});
  }
  function remove(socket) {
    const member = members.get(socket);
    if (!member) return;
    const first = socket === leader();
    members.delete(socket);
    if (first) {
      capacity = 8;
      lobby();
      broadcast({type:'notice', message:'The leader left. The next player now leads the room.'});
    } else {
      if (game) Object.assign(game.players[member.id], {human:false, name:'Bot '+member.id});
      roster();
    }
  }
  function begin(socket, settings) {
    if (game && !game.over) return;
    if (!validGame(settings) || settings.humans !== members.size || members.size > capacityFor(settings.mode) ||
        (['team','hill','relic','dom','last','siege'].includes(settings.mode) &&
         settings.bots.every(b => b.team === settings.bots[0].team))) {
      return send(socket,{type:'notice', message:'Check the roster and team settings, then start again.'});
    }
    const {map,mode,difficulty,variant,limit,weather,duration,count,humans,timeOfDay,restriction,bots} = settings;
    const config = {map,mode,difficulty,variant,limit,weather,duration,count,humans,timeOfDay,restriction,
      bots:bots.map(({team,difficulty,personality}) => ({team,difficulty,personality})), seed:randomInt(2**32)};
    const seats = [...members.values()];
    const match = new Match({...config, map:getMap(map,config), quality:'medium',
      kits:seats.map(p=>p.kit), builds:seats.map(p=>p.build)});
    game = null;
    capacity = capacityFor(mode);
    roster();
    const names = new Set();
    for (const p of match.players) {
      p.name = seats[p.id]?.name || p.name;
      const base = [...p.name].slice(0,14).join('');
      let n = 2;
      while (names.has(p.name)) p.name = base+' '+n++;
      names.add(p.name);
    }
    for (const p of seats) p.input = null;
    game = match;
    round++;
    countdown = 3;
    elapsed = 0;
    nextFrame = last = performance.now();
    broadcast({type:'start', round, settings:config});
  }

  sockets.on('connection', socket => {
    socket.on('error', () => socket.terminate());
    if (!canJoin() || sockets.clients.size > 16) {
      send(socket,{type:'refused'});
      return socket.close();
    }
    const deadline = setTimeout(() => socket.terminate(), 8000);
    socket.on('close', () => { clearTimeout(deadline); remove(socket); });
    socket.on('pong', () => { socket.waiting = false; });
    let budget = 100, reset = Date.now();
    socket.on('message', (raw,binary) => {
      if (Date.now()-reset >= 1000) { reset = Date.now(); budget = 100; }
      if (binary || --budget < 0) return socket.close(1008);
      let msg;
      try { msg = JSON.parse(raw.toString()); } catch { return socket.close(1007); }
      if (!msg || typeof msg !== 'object') return;
      const member = members.get(socket);
      if (!member) {
        if (msg.type !== 'join' || !canJoin()) {
          send(socket,{type:'refused'});
          return socket.close();
        }
        clearTimeout(deadline);
        members.set(socket,{name:cleanName(msg.name), kit:validKit(msg.kit)?msg.kit:0, build:cleanBuild(msg.build)});
        return roster();
      }
      if (msg.type === 'input' && game && !game.over && msg.round === round && msg.input) {
        member.input = cleanInput(msg.input);
        member.expires = performance.now()+450;
      } else if (msg.type === 'kit' && validKit(msg.kit)) {
        member.kit = msg.kit;
        member.build = cleanBuild(msg.build);
        roster();
      } else if (socket === leader()) {
        if (msg.type === 'menu' && game && msg.round === round) lobby();
        if (msg.type === 'start') begin(socket,msg.settings);
        if (msg.type === 'mode' && !game && typeof msg.mode === 'string' && Object.hasOwn(modes,msg.mode)) {
          const next = capacityFor(msg.mode);
          if (next !== capacity && next >= members.size) { capacity = next; roster(); }
        }
      }
    });
  });

  function tick() {
    if (!game) return;
    const now = performance.now();
    if (game.over) {
      if (now-finishedAt > 45000) lobby();
      return;
    }
    elapsed += Math.min((now-last)/1000, .15);
    last = now;
    const inputs = {};
    for (const p of members.values()) if (p.input && p.expires > now) inputs[p.id] = p.input;
    while (elapsed >= step && !game.over) {
      if (countdown > 0) countdown = Math.max(0, countdown-step);
      else game.step(step,inputs);
      elapsed -= step;
    }
    if (now < nextFrame && !game.over) return;
    nextFrame = Math.max(nextFrame+1000/15,now);
    if (game.over) finishedAt = now;
    const frame = JSON.stringify({type:'frame',round,snapshot:pack(game,game.events,countdown)});
    game.events.length = 0;
    for (const socket of members.keys()) {
      if (socket.readyState === ws.OPEN && (game.over || socket.bufferedAmount < 65536)) socket.send(frame);
    }
  }
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  server.on('error',onFailure);
  sockets.on('error',onFailure);
  const clock = setInterval(tick, 1000/60);
  const heartbeat = setInterval(() => {
    for (const socket of sockets.clients) {
      if (socket.waiting) socket.terminate();
      else { socket.waiting = true; socket.ping(); }
    }
  }, 10000);
  return {
    origin:'http://127.0.0.1:'+server.address().port,
    joinPath:() => '/index.html?server=1',
    getStatus:() => ({phase:!game?'waiting':game.over?'finished':'playing', players:members.size,
      capacity, queued:0, joinable:canJoin()}),
    getRoster:() => [...members.values()].map(p=>({name:p.name,host:p.id===0,connected:true,transport:'websocket'})),
    async close() {
      clearInterval(clock);
      clearInterval(heartbeat);
      for (const socket of sockets.clients) socket.terminate();
      sockets.close();
      server.closeAllConnections();
      await new Promise(resolve => server.close(resolve));
    }
  };
}
