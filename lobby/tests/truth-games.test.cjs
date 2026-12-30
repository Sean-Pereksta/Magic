const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const library = require('../lobby-library.js');
const flagships = require('../lobby-flagships.js');
const arcade = require('../lobby-arcade.js');
const root = path.join(__dirname, '..');
const core = fs.readFileSync(path.join(root, 'lobby-core.html'), 'utf8').replace(/\r\n/g, '\n');
const loader = fs.readFileSync(path.join(root, 'lobby.html'), 'utf8').match(/<script>\s*([\s\S]*?)<\/script>/)[1];
const expected = {
  critteratlas: 'critter-atlas',
  acornrally: 'acorn-rally',
  bannerlands: 'bannerlands',
  monstermallexpanded: 'monster-mall-expanded',
  pacmanblackout: 'pacman',
  pirates: 'pirates',
  academystandards: 'academy-standards',
  operationwhiskerfall: 'operation-whiskerfall'
};

async function load(input = core) {
  let written = '';
  await vm.runInNewContext(loader, {
    fetch: async () => ({ok: true, text: async () => input}),
    GameHubLibrary: library, GameHubFlagships: flagships, GameHubArcade: arcade,
    document: {open() {}, write(html) {written = html;}, close() {}, body: {}},
    console: {warn() {}, error(error) {throw error;}}
  });
  assert.ok(written, 'the lobby must render successfully');
  return written;
}

function registry(html) {
  return vm.runInNewContext(html.match(/const GAMES = (\[[\s\S]*?\n\s*\]);/)[1]);
}

test('Truth games join the shared catalog exactly once', async () => {
  const html = await load();
  for (const output of [html, await load(html)]) {
    const games = registry(output);
    for (const [key, slug] of Object.entries(expected)) {
      const matches = games.filter(game => game.key === key);
      assert.equal(matches.length, 1, key);
      const entry = key === 'operationwhiskerfall' ? 'crossing.html' : '';
      assert.equal(matches[0].route, `https://sean-pereksta.github.io/Truth/games/${slug}/${entry}`);
      const actions = key === 'acornrally' ? [
        {type: 'single', label: 'Play in Browser'},
        {type: 'online', label: 'Multiplayer'}
      ] : key === 'bannerlands' ? [
        {type: 'single', label: 'Play in Browser'},
        {type: 'live', label: 'Live Multiplayer', href: '#live-lobbies'}
      ] : [{type: 'single', label: key === 'operationwhiskerfall' ? 'Play Solo / Local Co-op' : 'Play'}];
      assert.deepEqual(library.getActions(matches[0]), actions);
      assert.ok(!matches[0].requiresUser, `${key} remains playable as a guest`);
    }
    assert.match(output, /let games=GAMES\.filter\(/);
  }
});

test('Cinder Relay opens one guest route for solo and same-screen co-op', async () => {
  const html = await load();
  for (const output of [html, await load(html)]) {
    const matches = registry(output).filter(game => game.key === 'cinderrelay');
    assert.equal(matches.length, 1);
    const [game] = matches;
    assert.deepEqual(library.getActions(game), [{type: 'single', label: 'Play Solo / Local Co-op'}]);
    assert.ok(!game.requiresUser);
    assert.equal(game.route, 'https://sean-pereksta.github.io/Truth/games/cinder-relay/');
    assert.doesNotMatch(output, /data-live-filter="cinderrelay"/);
  }
});

test('Orbit Bloom has a Truth game, original tile, and four-player Live Join action', async () => {
  const html = await load();
  const orbit = registry(html).filter(game => game.key === 'orbitbloom');
  assert.equal(orbit.length, 1);
  assert.equal(orbit[0].route, 'https://sean-pereksta.github.io/Truth/games/orbit-bloom/');
  assert.equal(orbit[0].maxPlayers, 4);
  assert.deepEqual(library.getActions(orbit[0]), [
    {type: 'single', label: 'Play in Browser'},
    {type: 'live', label: 'Live Join', href: '#live-lobbies'}
  ]);
  const tile = fs.readFileSync(path.join(root, 'assets/game-tiles/orbit-bloom.png'));
  assert.equal(tile.subarray(0, 8).toString('hex'), '89504e470d0a1a0a');
  assert.equal(tile.readUInt32BE(16), 528);
  assert.equal(tile.readUInt32BE(20), 297);
});

test('Live Lobbies keeps Windows guest routes and offers The Institute directly in the browser', async () => {
  const html = await load();
  const games = registry(html);
  const cat = games.find(game => game.key === 'cat');
  const banner = games.find(game => game.key === 'bannerlands');
  const trash = games.find(game => game.key === 'trashtactics');
  const moba = games.find(game => game.key === 'mobamania');
  const institute = games.find(game => game.key === 'theinstitute');
  assert.equal(institute.multiplayerRoute, 'https://sean-pereksta.github.io/The-Institute-Play/lobbies/');
  assert.equal(cat.singleRoute, '/game/catandmouse/edition/index.html');
  assert.equal(cat.route, '/game/catandmouse.html');
  assert.match(cat.paintedTile, /\/game\/catandmouse\/edition\/art\/.*\.webp$/);
  assert.equal(cat.localEditionRoute, '/game/catandmouse/edition/download.html');
  assert.equal(banner.localEditionRoute, 'https://sean-pereksta.github.io/Truth/games/bannerlands/download.html');
  assert.equal(trash.localEditionRoute, '/game/trash-tactics/download.html');
  assert.equal(trash.multiplayerRoute, '/game/trash-tactics/?online=1');
  assert.equal(cat.hostRoute, '/game/catandmouse/edition/?host=1');
  assert.equal(banner.hostRoute, 'https://sean-pereksta.github.io/Truth/games/bannerlands/?host=1');
  assert.equal(trash.hostRoute, '/game/trash-tactics/?online=1&host=1');
  assert.equal(moba.multiplayerRoute, '/game/CatLanes.html?online=1');
  assert.equal(moba.guestMultiplayer, true);
  assert.equal(moba.maxPlayers, 6);
  assert.deepEqual(library.getActions(moba), [
    {type: 'single', label: 'Play in Browser'},
    {type: 'online', label: 'Online Lobbies'},
    {type: 'live', label: 'Live Join', href: '#live-lobbies'}
  ]);
  for (const output of [html, await load(html)]) {
    assert.equal(output.match(/id="live-lobbies"/g).length, 1);
    assert.equal(output.match(/src="\.\/live-lobbies\.mjs\?v=\d+"/g).length, 1);
    assert.ok(output.includes(`href="${cat.hostRoute}"`));
    assert.ok(output.includes(`href="${banner.hostRoute}"`));
    assert.match(output, /data-live-filter="all"/);
    assert.ok(output.match(/<li data-live-section="theinstitute">.*?<\/li>/)?.[0].includes(`href="${institute.multiplayerRoute}"`));
    assert.doesNotMatch(output, /data-live-(?:filter|section)="historyrush"/);
    for (const id of ['theinstitute', 'acornrally', 'bannerlands', 'trashtactics', 'lastsignal', 'mobamania', 'orbitbloom', 'stonefall', 'pixelshooter', 'catandmouse']) {
      assert.ok(output.includes(`data-live-filter="${id}"`));
      assert.ok(output.includes(`data-live-section="${id}"`));
    }
    const hostHelp = [...output.matchAll(/<li data-live-section="([^"]+)">[^<]*<span>[^<]*<\/span><a[^>]*href="\/hub\/download\.html">Get Windows Game Hub<\/a><\/li>/g)];
    assert.deepEqual(hostHelp.map(([, id]) => id), ['acornrally', 'trashtactics', 'lastsignal', 'mobamania', 'orbitbloom', 'stonefall', 'pixelshooter']);
  }
});

test('a user Play action navigates directly to every Truth game URL', async () => {
  const games = registry(await load());
  const functionSource = name => core.match(new RegExp(`    (?:async )?function ${name}\\([^]*?\\n    \\}`))[0];
  const launches = [];
  const context = vm.createContext({
    username: '', launchingGame: false, lobbyBrowserRefreshTimer: null,
    ALLOWED_GAME_LAUNCH_REASONS: new Set(['single-play']),
    stopCurrentLobbySafetyPolling() {}, clearInterval() {}, save() {},
    logGamePlay: async () => {}, SK: {lastGame: 'lastGame'},
    location: {assign(url) {launches.push(url);}}, console,
    toast(message) {assert.fail(message);}
  });
  vm.runInContext(functionSource('launchGameUrl') + '\n' + functionSource('playSingle'), context);
  for (const key of Object.keys(expected)) {
    context.launchingGame = false;
    const game = games.find(item => item.key === key);
    await context.playSingle(game, true);
    assert.equal(launches.at(-1), game.route);
  }
  assert.equal(launches.length, Object.keys(expected).length);
});

test('Acorn Rally opens multiplayer in-game and offers the Windows host download', async () => {
  const html = await load();
  const game = registry(html).find(item => item.key === 'acornrally');
  const launches = [], linked = [];
  const sandbox = vm.createContext({
    username: '', launchingGame: false, logGamePlay: async () => {}, save() {}, SK: {lastGame: 'lastGame'}, console,
    async linkOnline(game) {linked.push(game.key);},
    launchGameUrl(url, reason) {launches.push({url, reason});},
    toast(message) {assert.fail(message);}
  });
  vm.runInContext(core.match(/    async function joinOnlineGame\([^]*?\n    \}/)[0], sandbox);
  await sandbox.joinOnlineGame(game, true);
  assert.deepEqual(launches, [{url: 'https://sean-pereksta.github.io/Truth/games/acorn-rally/?room=join', reason: 'matchmaking-join'}]);
  assert.deepEqual(linked, [], 'guest launches must not attach a profile');
  sandbox.username = 'Racer';
  await sandbox.joinOnlineGame(game, true);
  assert.deepEqual(linked, ['acornrally']);
  assert.equal(launches.length, 2);
  assert.deepEqual(launches[1], launches[0], 'the external URL must not expose account details');
  assert.equal(game.category, 'Racing');
  assert.equal(game.joinLabel, 'Multiplayer');
  assert.equal(game.localEditionRoute, 'https://sean-pereksta.github.io/Truth/games/acorn-rally/?download=pc');
  assert.equal(game.localEditionLabel, 'PC Host Download');
  const pcButton = library.localEditionButton(game, String);
  assert.equal(pcButton, '<a class="btn secondary small" href="https://sean-pereksta.github.io/Truth/games/acorn-rally/?download=pc" aria-label="PC Host Download: Acorn Rally">PC Host Download</a>');
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'assets/game-artwork.json'), 'utf8'));
  const artwork = {};
  vm.runInNewContext(fs.readFileSync(path.join(root, 'assets/game-artwork.js'), 'utf8'), artwork);
  for (const definition of [manifest.games.acornrally, artwork.GameHubArtworkManifest.games.acornrally]) {
    assert.equal(definition.localEditionRoute, game.localEditionRoute);
    assert.equal(definition.localEditionLabel, game.localEditionLabel);
    assert.equal(definition.joinLabel, game.joinLabel);
  }
});

test('each Truth game has its own generated WebP tile, thumbnail and hero', async () => {
  const games = registry(await load());
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'assets/game-artwork.json'), 'utf8'));
  const prompts = JSON.parse(fs.readFileSync(path.join(root, 'assets/truth-game-art-prompts.json'), 'utf8'));
  const sources = new Set();
  for (const key of Object.keys(expected)) {
    const game = games.find(item => item.key === key);
    const art = manifest.games[key];
    if (key === 'operationwhiskerfall') assert.equal(game.imagePath, '/lobby/assets/game-tiles/operation-whiskerfall-v3.webp');
    else assert.match(game.imagePath, /^\/lobby\/assets\/game-tiles\/[a-z-]+-v2\.webp$/);
    sources.add(game.imagePath);
    assert.equal(art.imagePath, game.imagePath);
    assert.equal(art.provenance, 'original-built-in-imagegen');
    assert.ok(prompts.images.some(image => image.key === key && image.prompt.length > 100));
    for (const variant of ['tile', 'thumb', 'hero']) {
      const image = fs.readFileSync(path.join(root, 'assets', art[variant]));
      assert.equal(image.toString('ascii', 0, 4), 'RIFF', `${key} ${variant} has a RIFF header`);
      assert.equal(image.toString('ascii', 8, 12), 'WEBP', `${key} ${variant} is WebP`);
    }
  }
  assert.equal(sources.size, Object.keys(expected).length);
});

test('The Last Train Home keeps the Whiskerfall library ID and ships matching artwork for all layouts', async () => {
  const game = registry(await load()).find(item => item.key === 'operationwhiskerfall');
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'assets/game-artwork.json'), 'utf8'));
  const context = {};
  vm.runInNewContext(fs.readFileSync(path.join(root, 'assets/game-artwork.js'), 'utf8'), context);
  const script = JSON.parse(JSON.stringify(context.GameHubArtworkManifest));
  const art = manifest.games[game.key];
  assert.equal(game.title, 'Operation Whiskerfall · The Last Train Home');
  assert.equal(game.route, 'https://sean-pereksta.github.io/Truth/games/operation-whiskerfall/crossing.html');
  assert.equal(game.singleRoute || game.route, game.route);
  assert.equal(game.imagePath, '/lobby/assets/game-tiles/operation-whiskerfall-v3.webp');
  assert.ok(Number(core.match(/game-artwork\.js\?v=(\d+)/)?.[1]) >= 23, 'lobby must request the refreshed artwork manifest');
  assert.deepEqual(script.games[game.key], art);
  for (const k of ['title','route','desc','imagePath','singleLabel']) assert.equal(art[k], game[k]);
  for (const [variant, directory, width, height] of [['hero','heroes',1280,720],['tile','tiles',640,360],['thumb','thumbnails',240,135]]) {
    const filename = 'game-' + directory + '/operation-whiskerfall-v3.webp';
    assert.equal(art[variant], filename);
    const image = fs.readFileSync(path.join(root,'assets',filename));
    const sha256 = require('node:crypto').createHash('sha256').update(image).digest('hex');
    const metadata = {width, height, bytes:image.length, sha256};
    assert.deepEqual(manifest.files[filename], metadata);
    assert.deepEqual(script.files[filename], metadata);
  }
});
