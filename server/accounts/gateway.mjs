// Optional, standalone match-review service. Terminate HTTPS at the ingress.
import {createServer} from 'node:http';
import {createRequire} from 'node:module';
import {pathToFileURL} from 'node:url';
import {createRankings} from '../../game/trash-tactics/rankings.mjs';
import {createCommunity} from './community.mjs';

const sites = new Set(['https://www.catnmice.com', 'https://catnmice.com']);
const actions = new Set(['list', 'seat', 'join', 'create', 'propose', 'approve', 'void']);
const fields = new Set(['action', 'username', 'game', 'lobbyId', 'code', 'id', 'players', 'places', 'teams']);
const maxBytes = 8192;
const errors = new Map([
  [400, 'Check the match details and try again.'],
  [401, 'Sign in to the Catnmice lobby again.'],
  [403, 'Use your verified Catnmice profile on the official site.'],
  [404, 'Match or route unavailable.'],
  [405, 'Unsupported request method.'],
  [409, 'Refresh your matches and review the current roster and standings.'],
  [413, 'Request too large.'],
  [415, 'Send UTF-8 JSON.'],
  [429, 'Too many requests. Try again shortly.'],
  [503, 'Match review is temporarily unavailable.']
]);

function reply(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {'Content-Type': 'application/json; charset=utf-8'});
  res.end(body);
}

function fail(res, status) {
  if (!errors.has(status)) status = 503;
  if (status === 401) res.setHeader('WWW-Authenticate', 'Bearer');
  if (status === 413) res.setHeader('Connection', 'close');
  if (status === 429) res.setHeader('Retry-After', '60');
  reply(res, status, {error: errors.get(status)});
}

async function parse(req) {
  const invalid = status => { throw Object.assign(new Error(), {status}); };
  if (req.headersDistinct['content-type']?.length !== 1 ||
      !/^application\/json(?:\s*;\s*charset\s*=\s*(?:"utf-8"|utf-8))?$/i.test(req.headers['content-type']) ||
      (req.headers['content-encoding'] || 'identity') !== 'identity') invalid(415);
  if (Number(req.headers['content-length']) > maxBytes) invalid(413);
  const chunks = [];
  let size = 0;
  for await (const chunk of req.iterator({destroyOnReturn: false})) {
    size += chunk.length;
    if (size > maxBytes) invalid(413);
    chunks.push(chunk);
  }
  let message;
  try {
    message = JSON.parse(new TextDecoder('utf-8', {fatal: true}).decode(Buffer.concat(chunks)));
  } catch { invalid(400); }
  if (!message || !actions.has(message.action) ||
      typeof message.username !== 'string' || !message.username.trim() || message.username.length > 80 ||
      Object.keys(message).some(field => !fields.has(field))) invalid(400);
  return message;
}

// Bounded, process-local throttling before Firebase verification and again
// per verified player. Forwarded headers are never a trusted client identity.
function limiter(now) {
  const requests = new Map();
  let resetAt = 0;
  return (key, limit) => {
    const time = now();
    if (time >= resetAt) {
      requests.clear();
      resetAt = time + 60_000;
    }
    const count = requests.get(key) || 0;
    if (count >= limit || (!count && requests.size >= 8192)) return false;
    requests.set(key, count + 1);
    return true;
  };
}

export function createGateway({identity, community, now = Date.now}) {
  const allowed = limiter(now);
  return createServer({headersTimeout: 10_000, requestTimeout: 15_000}, async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    try {
      if (req.url === '/v1/health' && req.method === 'GET') return reply(res, 200, {available: true});
      if (req.url !== '/v1/community') return fail(res, 404);
      res.setHeader('Vary', 'Origin, Access-Control-Request-Method, Access-Control-Request-Headers');
      const origin = req.headers.origin;
      if (!sites.has(origin) || req.headersDistinct.origin?.length !== 1) return fail(res, 403);
      res.setHeader('Access-Control-Allow-Origin', origin);
      // Multiple players can share an ingress proxy. Keep the tighter cap on UID.
      if (!allowed('ip:' + req.socket.remoteAddress, 6000)) return fail(res, 429);
      if (req.method === 'OPTIONS') {
        const headers = req.headers['access-control-request-headers'];
        if (req.headers['access-control-request-method'] !== 'POST' ||
            (headers && headers.split(',').some(h => !/^(authorization|content-type)$/i.test(h.trim())))) {
          return fail(res, 403);
        }
        res.writeHead(204, {
          'Access-Control-Allow-Methods': 'POST',
          'Access-Control-Allow-Headers': 'Authorization, Content-Type',
          'Access-Control-Max-Age': '600'
        });
        return res.end();
      }
      if (req.method !== 'POST') {
        res.setHeader('Allow', 'POST, OPTIONS');
        return fail(res, 405);
      }
      const token = /^Bearer ([A-Za-z0-9._-]{1,8192})$/i.exec(req.headers.authorization || '')?.[1];
      if (!token || req.headersDistinct.authorization?.length !== 1) return fail(res, 401);
      const message = await parse(req);
      const user = await identity(token);
      if (!user?.uid || user.username !== message.username) return fail(res, 403);
      if (!allowed('uid:' + user.uid, 60)) return fail(res, 429);
      const result = await community({uid: user.uid, username: user.username}, message);
      reply(res, 200, result);
    } catch (error) {
      // Never forward SDK errors, request bodies, credentials or stack traces.
      const conflict = ['ACCOUNT_NOT_LINKED', 'RESULT_CONFLICT', 'SOURCE_CONFLICT', 'INVALID_RESULT', 'INVALID_RATING'];
      if (!res.headersSent && !res.destroyed) fail(res, error?.status ?? (conflict.includes(error?.code) ? 409 : 503));
    }
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.PORT || 8080);
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw Error('Invalid PORT.');
  const require = createRequire(import.meta.url);
  const {initializeApp, applicationDefault} = require('firebase-admin/app');
  const {getAuth} = require('firebase-admin/auth');
  const {getFirestore} = require('firebase-admin/firestore');
  const app = initializeApp({projectId: 'bible-game-246c0', credential: applicationDefault()});
  const db = getFirestore(app), auth = getAuth(app);
  createGateway({identity: createRankings({db, auth}).identity, community: createCommunity({db})}).listen(port);
}
