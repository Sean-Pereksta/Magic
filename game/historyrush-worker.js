'use strict';

const cachePrefix = 'catnmice.history-rush.';
const cacheName = cachePrefix + '3';
const directory = new URL('./', self.location.href);
const entry = new URL('historyrush.html', directory);
const runtime = new URL('history-rush/', directory);
const initialPaths = [
  entry.href,
  ...['client.mjs', 'styles.css', 'engine.mjs', 'maps.mjs', 'war-boards.mjs', 'map-view.mjs',
    'terrain3d.mjs', 'scenery3d.mjs', 'signature3d.mjs', 'board-paint.mjs', 'miniatures.mjs',
    'art/terrain-materials.jpg', 'art/mediterranean-crossroads-painted.jpg', 'art/northern-seas-painted.jpg',
    'art/silk-frontier-painted.jpg', 'art/andean-passes-painted.jpg', 'art/valley-of-lakes-painted.jpg',
    'art/american-revolution-painted.jpg', 'art/greco-persian-wars-painted.jpg',
    'quiz-view.mjs', 'questions.mjs', 'online-client.mjs',
    'data/new-questions.mjs', 'data/legacy-questions.mjs', 'data/campaign-questions.mjs',
    'data/american-revolution.mjs', 'data/greco-persian-wars.mjs', 'data/frontier-studies.mjs',
    'data/andean-mexican-studies.mjs'].map(file => new URL(file, runtime).href)
];

function isOnline(url) {
  const params = url.searchParams;
  return params.has('hosted') || params.has('online') || params.has('gameId') ||
    ['online', 'multi'].includes(params.get('mode'));
}

function cacheKey(url) {
  if (url.origin !== directory.origin || isOnline(url)) return null;
  if (url.pathname === entry.pathname) return entry.href;
  if (!url.pathname.startsWith(runtime.pathname)) return null;
  const relative = url.pathname.slice(runtime.pathname.length);
  if (!/^(?:[\w-]+\.(?:mjs|css)|(?:art|data)\/[\w./-]+\.(?:mjs|json|svg|png|jpe?g|webp|woff2))$/i.test(relative)) return null;
  return new URL(url.pathname, directory).href;
}

async function fill(assetUrls) {
  const selected = new Set(initialPaths);
  for (const value of Array.isArray(assetUrls) ? [...new Set(assetUrls)].slice(0, 96) : []) {
    if (typeof value !== 'string') continue;
    try {
      const key = cacheKey(new URL(value, directory));
      if (key) selected.add(key);
    } catch {}
  }
  const cache = await caches.open(cacheName);
  const output = await Promise.allSettled([...selected].map(async key => {
    const response = await fetch(key, { cache: 'no-cache' });
    if (!response.ok || response.redirected || response.type === 'opaque') throw new Error('Asset unavailable');
    await cache.put(key, response);
  }));
  return { cached: output.filter(result => result.status === 'fulfilled').length, total: selected.size };
}

self.addEventListener('install', event => {
  event.waitUntil(self.skipWaiting());
});

self.addEventListener('activate', event => {
  event.waitUntil((async () => {
    for (const name of await caches.keys()) {
      if (name.startsWith(cachePrefix) && name !== cacheName) await caches.delete(name);
    }
    await self.clients.claim();
  })());
});

self.addEventListener('message', event => {
  if (event.data?.type !== 'history-rush-cache' || !event.source?.url) return;
  const page = new URL(event.source.url);
  if (page.origin !== entry.origin || page.pathname !== entry.pathname || isOnline(page)) return;
  event.waitUntil((async () => {
    let result;
    try { result = await fill(event.data.assets); }
    catch { result = { cached: 0, total: initialPaths.length }; }
    event.source.postMessage({ type: 'history-rush-cache-result', ...result });
  })());
});

self.addEventListener('fetch', event => {
  if (event.request.method !== 'GET') return;
  const key = cacheKey(new URL(event.request.url));
  if (!key) return;

  event.respondWith((async () => {
    const page = event.clientId && await self.clients.get(event.clientId);
    if (page?.url && isOnline(new URL(page.url))) return fetch(event.request);
    let response;
    try { response = await fetch(event.request); }
    catch (error) {
      const cached = await caches.match(key, { cacheName });
      if (cached) return cached;
      throw error;
    }
    if (response.ok && !response.redirected && response.type !== 'opaque') {
      try { await (await caches.open(cacheName)).put(key, response.clone()); }
      catch {}
    }
    return response;
  })());
});
