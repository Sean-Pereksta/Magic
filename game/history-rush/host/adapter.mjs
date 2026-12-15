import { createReadStream } from 'node:fs';
import { stat } from 'node:fs/promises';
import { createServer } from 'node:http';
import { resolve, extname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRoom } from './room.mjs';

const originRoot = fileURLToPath(new URL('../../../', import.meta.url));
const apiRoot = '/api/history-rush/';
const nativeJoinPath = '/game/historyrush.html?online=1&hosted=1';
const maxBodyBytes = 4096;
const pollMs = 4500;
const staticTypes = {
  '.html': 'text/html; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.png': 'image/png', '.svg': 'image/svg+xml', '.webp': 'image/webp',
  '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.woff2': 'font/woff2'
};
// Online serves only the client bundle. The host owns questions, grading and room state.
const clientFiles = new Set([
  'client.mjs', 'online-client.mjs', 'online-ui.mjs', 'map-view.mjs', 'quiz-view.mjs',
  'engine.mjs', 'maps.mjs', 'war-boards.mjs', 'terrain3d.mjs', 'scenery3d.mjs', 'signature3d.mjs', 'board-paint.mjs',
  'miniatures.mjs', 'styles.css'
]);
const publicArt = /^art\/(?:[a-z0-9_-]+\/)*[a-z0-9_.-]+\.(?:png|svg|webp|jpe?g|woff2)$/i;
const fileHeaders = {
  'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'no-referrer'
};

function send(response, status, body, headers = {}) {
  const json = body === undefined ? '' : JSON.stringify(body);
  response.writeHead(status, {
    ...fileHeaders, 'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(json), 'Cache-Control': 'no-store', ...headers
  });
  response.end(json);
}

function sendFailure(response, status, error) {
  send(response, status, { ok: false, error });
}

function externalOrigin(request) {
  if (!request.headers.origin) return false;
  try {
    const origin = new URL(request.headers.origin);
    return !['http:', 'https:'].includes(origin.protocol) || origin.host !== request.headers.host;
  } catch {
    return true;
  }
}

function routeFile(pathname) {
  if (pathname === '/game/historyrush.html' || pathname === '/historyrush.html') return 'game/historyrush.html';
  if (pathname === '/shared/managed-servers.js' || pathname === '/hub/play-signal.mjs') return pathname.slice(1);
  const asset = pathname.match(/^\/(?:game\/)?history-rush\/(.+)$/i)?.[1];
  if (!asset || !(clientFiles.has(asset.toLowerCase()) || publicArt.test(asset))) return null;
  return 'game/history-rush/' + asset;
}

async function serveFile(request, response, pathname, packRoot) {
  if (!['GET', 'HEAD'].includes(request.method)) {
    return send(response, 405, { ok: false, error: 'Use GET or HEAD.' }, { Allow: 'GET, HEAD' });
  }
  const relative = routeFile(pathname);
  if (!relative) return sendFailure(response, 404, 'File not found.');
  const file = resolve(packRoot, relative);
  let details;
  try { details = await stat(file); } catch {
    return sendFailure(response, 404, 'File not found.');
  }
  if (!details.isFile()) return sendFailure(response, 404, 'File not found.');
  response.writeHead(200, {
    ...fileHeaders, 'Content-Type': staticTypes[extname(file).toLowerCase()], 'Content-Length': details.size
  });
  if (request.method === 'HEAD') response.end();
  else createReadStream(file).on('error', () => response.destroy()).pipe(response);
}

async function readBody(request) {
  if (!request.headers['content-type']?.startsWith('application/json')) {
    throw Object.assign(Error('Send data as JSON.'), { status: 415 });
  }
  if (Number(request.headers['content-length']) > maxBodyBytes) {
    request.resume();
    throw Object.assign(Error('That request is too large.'), { status: 413 });
  }
  let bytes = 0;
  const chunks = [];
  for await (const part of request.iterator({ destroyOnReturn: false })) {
    bytes += part.length;
    if (bytes > maxBodyBytes) {
      request.resume();
      throw Object.assign(Error('That request is too large.'), { status: 413 });
    }
    chunks.push(part);
  }
  let payload;
  try { payload = JSON.parse(Buffer.concat(chunks).toString('utf8')); } catch {}
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    throw Object.assign(Error('Send a JSON object.'), { status: 400 });
  }
  return payload;
}

function requestToken(request) {
  const value = request.headers.authorization;
  return typeof value === 'string' ? value.match(/^Bearer ([a-f0-9]{48})$/)?.[1] : undefined;
}

function clientResult(response, result) {
  const { status, ...payload } = result;
  send(response, result.ok ? 200 : status ?? 400, payload);
}

export function createRequestHandler({ room, packRoot = originRoot, clock = () => performance.now() }) {
  const pending = new Map();

  function poll(member, response, after) {
    pending.get(member.id)?.();
    const immediate = room.snapshot(member, clock());
    if (immediate.revision !== after) return send(response, 200, immediate);
    const timeout = setTimeout(complete, pollMs);
    timeout.unref();
    const unsubscribe = room.subscribe(complete);
    let settled = false;
    pending.set(member.id, complete);
    response.once('close', cleanup);

    function cleanup() {
      if (settled) return false;
      settled = true;
      clearTimeout(timeout);
      unsubscribe();
      if (pending.get(member.id) === complete) pending.delete(member.id);
      response.removeListener('close', cleanup);
      return true;
    }

    function complete() {
      if (!cleanup() || response.destroyed || response.writableEnded) return;
      send(response, 200, room.snapshot(member, clock()));
    }
  }

  return async function handle(request, response) {
    try {
      if (typeof request.url !== 'string' || !request.url.startsWith('/') || request.url.startsWith('//') ||
          request.url.includes('\\')) return sendFailure(response, 400, 'Invalid request path.');
      const url = new URL(request.url, 'http://localhost');
      const { pathname } = url;
      if ((pathname === '/' || pathname === '/index.html') && ['GET', 'HEAD'].includes(request.method)) {
        const redirect = new URL(nativeJoinPath, url);
        const displayName = url.searchParams.get('name');
        if (displayName) redirect.searchParams.set('name', displayName.slice(0, 40));
        return send(response, 302, undefined, { Location: redirect.pathname + redirect.search });
      }
      if (!pathname.startsWith(apiRoot)) {
        let filePath;
        try { filePath = decodeURIComponent(pathname); } catch {
          return sendFailure(response, 400, 'Invalid request path.');
        }
        return await serveFile(request, response, filePath, packRoot);
      }
      if (externalOrigin(request)) return sendFailure(response, 403, 'Open History Rush on this server.');
      const action = pathname.slice(apiRoot.length);
      if (action === 'session' && request.method === 'POST') {
        const body = await readBody(request);
        return clientResult(response, room.join({ token: requestToken(request), name: body.name }, clock()));
      }
      if ((action !== 'state' || request.method !== 'GET') && (action !== 'command' || request.method !== 'POST')) {
        return sendFailure(response, 404, 'That room action is unavailable.');
      }
      const body = action === 'command' ? await readBody(request) : null;
      const at = clock();
      room.advance(at);
      const member = room.authenticate(requestToken(request), at);
      if (!member) return sendFailure(response, 401, 'Your seat expired. Rejoin to continue.');
      if (action === 'command') {
        return clientResult(response, room.command(member, body.type, body.payload ?? {}, at));
      }
      const supplied = url.searchParams.get('after');
      const after = supplied && /^\d+$/.test(supplied) ? Number(supplied) : -1;
      poll(member, response, after);
    } catch (failure) {
      if (response.headersSent || response.destroyed) return response.destroy();
      if (failure.status) return sendFailure(response, failure.status, failure.message);
      sendFailure(response, 500, 'The room could not complete that request.');
    }
  };
}

export async function start({ packRoot = originRoot, name, signal, onFailure, port = 0 } = {}) {
  signal?.throwIfAborted();
  let closePromise;
  let timer;
  const room = createRoom({
    name,
    onIdle: () => {
      const reason = Object.assign(Error('The History Rush room closed after all players left.'), { code: 'CATNMICE_IDLE' });
      if (onFailure) onFailure(reason); else void close();
    }
  });
  const server = createServer({ requestTimeout: 15_000, headersTimeout: 10_000 }, createRequestHandler({ room, packRoot }));
  server.maxConnections = 64;
  server.maxRequestsPerSocket = 1000;
  server.on('error', error => onFailure?.(error));

  function close() {
    closePromise ??= new Promise(done => {
      signal?.removeEventListener('abort', abort);
      clearInterval(timer);
      room.close();
      server.close(() => done());
      server.closeAllConnections();
    });
    return closePromise;
  }

  function abort() { void close(); }

  try {
    await new Promise((done, fail) => {
      server.once('error', fail);
      server.listen(port, '127.0.0.1', () => {
        server.removeListener('error', fail);
        done();
      });
    });
    signal?.addEventListener('abort', abort, { once: true });
    signal?.throwIfAborted();
    timer = setInterval(() => {
      try { room.advance(); } catch (error) {
        if (onFailure) onFailure(error); else void close();
      }
    }, 125);
    timer.unref();
    return {
      origin: 'http://127.0.0.1:' + server.address().port,
      getStatus: room.getStatus, getRoster: room.getRoster, joinPath: () => nativeJoinPath, close
    };
  } catch (error) {
    await close();
    throw error;
  }
}
