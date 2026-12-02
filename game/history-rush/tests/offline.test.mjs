import assert from 'node:assert/strict';
import { readFile, stat } from 'node:fs/promises';
import { dirname, join, relative } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';
import { MAPS } from '../maps.mjs';
import { createRequestHandler } from '../host/adapter.mjs';

const game = fileURLToPath(new URL('../../', import.meta.url));
const entry = new URL('https://history-rush.test/game/historyrush.html');
const gameURL = path => new URL(path, entry).href;

function localPath(url) {
  return join(game, new URL(url).pathname.slice('/game/'.length));
}

async function importedFiles(file, known = new Set()) {
  if (known.has(file)) return known;
  known.add(file);
  const source = await readFile(file, 'utf8');
  for (const match of source.matchAll(/(?:\bfrom\s*|\bimport\s*\(\s*)['"](\.[^'"]+\.mjs)['"]/g)) {
    await importedFiles(join(dirname(file), match[1]), known);
  }
  return known;
}

test('all campaign packs and artwork cache for solo play, while hosted clients can only fetch public resources', async () => {
  const files = new Set();
  const handlers = {};
  const source = await readFile(join(game, 'historyrush-worker.js'), 'utf8');
  runInNewContext(source, {
    URL,
    self: {
      location: {href:gameURL('historyrush-worker.js')},
      addEventListener: (name, action) => { handlers[name] = action; }
    },
    caches: {open:async () => ({put: async url => { files.add(url); }})},
    fetch: async url => ({ok:await stat(localPath(url)).then(file => file.isFile()).catch(() => false)})
  });

  const artURL = path => path ? gameURL('history-rush/art/' + new URL(path).pathname.split('/').at(-1)) : null;
  const assets = MAPS.flatMap(board => [artURL(board.artUrl), artURL(board.thumbnailUrl),
    ...board.chapters.flatMap(chapter => chapter.factions.map(faction => artURL(faction.portraitUrl)))]).filter(Boolean);
  assets.push(gameURL('history-rush/art/menu-painting.jpg'));
  let cacheResult, work;
  handlers.message({data:{type:'history-rush-cache',assets}, source:{url:entry.href,postMessage:r=>{cacheResult=r;}},
    waitUntil:promise=>{work=promise;}});
  await work;
  assert.equal(cacheResult.cached, cacheResult.total);
  const applicationModules = await importedFiles(join(game,'history-rush','client.mjs'));
  for (const file of applicationModules) {
    const fromGame = relative(game,file).replaceAll('\\','/');
    assert(files.has(gameURL(fromGame)), 'offline module missing: '+fromGame);
  }
  for (const board of MAPS) {
    assert(files.has(artURL(board.thumbnailUrl)), board.id+' menu thumbnail');
    assert(files.has(gameURL('history-rush/art/'+board.id+'-painted.jpg')), board.id+' question painting');
  }
  const host = createRequestHandler({room:{},packRoot:dirname(game)});
  for (const url of files) {
    const path = new URL(url).pathname;
    const hidden = /^\/game\/history-rush\/(?:data\/|questions\.mjs$)/.test(path);
    let status;
    await host({method:'HEAD',url:path,headers:{host:entry.host}},{writeHead(code){status=code;},end(){}});
    assert.equal(status, hidden ? 404 : 200, path);
  }
});
