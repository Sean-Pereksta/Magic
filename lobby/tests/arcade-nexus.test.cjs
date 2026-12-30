const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const {execFileSync} = require('node:child_process');
const root = path.resolve(__dirname, '../..');
const read = name => fs.readFileSync(path.join(root, name), 'utf8');
const library = require('../lobby-library.js');
const config = require('../lobby-showcase.js');

async function catalog(visible=false) {
  let output;
  const script = read('lobby/lobby.html').match(/<script>\s*([\s\S]*?)<\/script>/)[1];
  await vm.runInNewContext(script, {
    fetch: async () => ({ok:true, text:async () => read('lobby/lobby-core.html')}),
    GameHubLibrary:library,
    document:{open(){}, write(html){output=html;}, close(){}}, console
  });
  if(visible){
    const code=output.match(/const GAMES = \[[\s\S]*?\n\s*\];\s*GAMES\.splice\([^\n]+;/)[0];
    return vm.runInNewContext(code+'; GAMES');
  }
  return vm.runInNewContext('('+output.match(/const GAMES = (\[[\s\S]*?\n\s*\]);/)[1]+')');
}

test('The Institute opens the local game and online directory from the visible shelves without changing lobby exclusions',async()=>{
  const all=await catalog();
  const live=await catalog(true);
  const hidden=new Set(JSON.parse(read('lobby/lobby.html').match(/const hiddenGameKeys=new Set\((\[[\s\S]*?\])\);/)[1]));
  assert.deepEqual(Array.from(live,g=>g.key),Array.from(all.filter(g=>!hidden.has(g.key)),g=>g.key));
  assert.ok(hidden.has('historyrush') && !live.some(g=>g.key==='historyrush'));
  const matches=live.filter(game=>game.key==='theinstitute');
  assert.equal(matches.length,1);
  const [game]=matches;
  assert.equal(game.title,'The Institute');
  assert.ok(game.featured);
  assert.deepEqual(Array.from(game.modes),['single','multi']);
  assert.equal(game.maxPlayers,2);
  assert.equal(game.route,'https://sean-pereksta.github.io/The-Institute-Play/');
  assert.equal(game.singleRoute,game.route+'?play=1');
  assert.equal(game.multiplayerRoute,game.route+'lobbies/');
  assert.equal(game.launchMode,'matchmaking');
  assert.equal(game.guestMultiplayer,true);
  assert.equal(game.liveLobbyGame,game.key);
  const art=JSON.parse(read('lobby/assets/game-artwork.json')).games.theinstitute;
  assert.equal(art.tier,'flagship');
  assert.equal(game.imagePath,'/lobby/assets/'+art.tile);
  for(const key of ['hero','tile','thumb']) assert.ok(fs.statSync(path.join(root,'lobby/assets',art[key])).size>1000);
});

test('every registry route points to a tracked file or its designated external game', async () => {
  const games = await catalog();
  const tree = execFileSync('git', ['ls-tree','-r','HEAD'], {cwd:root,encoding:'utf8'});
  const tracked = new Set(tree.trim().split('\n').map(line => {
    const [entry, name] = line.split('\t');
    // Pages checks out submodules. The parent tree stores only their commit.
    return entry.startsWith('160000 commit ') ? name+'/index.html' : name;
  }));
  const truthGames = {pixelshooter:'pixel-shooter',stonefall:'stonefall',underwritten:'underwritten',cinderrelay:'cinder-relay',orbitbloom:'orbit-bloom',critteratlas:'critter-atlas',lastsignal:'last-signal',acornrally:'acorn-rally',bannerlands:'bannerlands',monstermallexpanded:'monster-mall-expanded',pacmanblackout:'pacman',pirates:'pirates',academystandards:'academy-standards',operationwhiskerfall:'operation-whiskerfall'};
  const truthSuffixes = {
    operationwhiskerfall: {route:'crossing.html'},
    pixelshooter: {singleRoute:'?local=1',multiplayerRoute:'?online=1'},
    stonefall: {multiplayerRoute:'?online=1'},
    acornrally: {multiplayerRoute:'?room=join'},
    lastsignal: {singleRoute:'#play', multiplayerRoute:'#lobbies'}
  };
  for (const game of games) for (const field of ['route','singleRoute','multiplayerRoute','dmRoute','downloadRoute']) {
    if (!game[field]) continue;
    if (/^https?:\/\//.test(game[field])) {
      if (game.key === 'theinstitute') {
        assert.ok(field==='route' || field==='singleRoute' || field==='multiplayerRoute');
        assert.equal(game[field], 'https://sean-pereksta.github.io/The-Institute-Play/'+(field==='singleRoute'?'?play=1':field==='multiplayerRoute'?'lobbies/':''));
        continue;
      }
      assert.ok(Object.hasOwn(truthGames,game.key), `unexpected external game ${game.key}`);
      const suffix = truthSuffixes[game.key]?.[field] ?? '';
      assert.equal(game[field],`https://sean-pereksta.github.io/Truth/games/${truthGames[game.key]}/${suffix}`);
      continue;
    }
    const name = decodeURIComponent(game[field].split('?')[0]).replace(/^\//, '');
    assert.ok(tracked.has(name) || tracked.has(name+'index.html'), `${game.key}: missing ${field} ${name}`);
  }
  assert.equal(new Set(games.map(game => game.key)).size, games.length);
  for (const key of ['circuitbound','fantasyfootball','mtgcatalog']) assert.ok(games.some(game => game.key===key));
});

test('Pixel Shooter credits Jay on the card and separates local, code and live play', async () => {
  const games = (await catalog()).filter(game => game.key === 'pixelshooter');
  assert.equal(games.length, 1);
  const [game] = games;
  assert.equal(game.creator, 'Jay');
  assert.equal(game.liveLobbyGame, game.key);
  assert.equal(game.guestMultiplayer, true);
  assert.deepEqual([game.minPlayers,game.maxPlayers], [2,8]);
  assert.deepEqual(library.getActions(game), [
    {type:'single',label:'Local play'},
    {type:'online',label:'Servers & codes'},
    {type:'live',label:'Live Join',href:'#live-lobbies'}
  ]);
  const card = library.createGameCard(game, {
    document:{createElement:()=>({dataset:{},style:{setProperty(){}},
      querySelector:()=>({addEventListener(){}}),querySelectorAll:()=>[]})},
    escapeHtml:String, gameVisual:()=>'', favorites:new Set(), gamePlayCounts:{}, gameColor:()=>''
  });
  assert.match(card.innerHTML, /class="game-credit">By Jay<\/span>/);
  assert.match(card.innerHTML, /data-live-game="pixelshooter"/);
  assert.equal(game.localEditionRoute, '/hub/download.html');
});

test('Stonefall keeps Truth friend rooms alongside managed Game Hub lobbies', async () => {
  const game = (await catalog()).find(game => game.key === 'stonefall');
  assert.ok(game);
  assert.deepEqual(library.getActions(game), [
    {type:'single', label:'Solo / Split-screen'},
    {type:'online', label:'Rooms & codes'},
    {type:'live', label:'Live Join', href:'#live-lobbies'}
  ]);
  assert.equal(game.liveLobbyGame, 'stonefall');
  assert.equal(game.localEditionRoute, '/hub/download.html');
  assert.equal(game.route, 'https://sean-pereksta.github.io/Truth/games/stonefall/');
  assert.equal(game.multiplayerRoute, game.route+'?online=1');
  assert.equal(game.guestMultiplayer,true);
  assert.equal(game.maxPlayers,8);
  assert.equal(game.launchMode,'matchmaking');
  const art = JSON.parse(read('lobby/assets/game-artwork.json')).games.stonefall;
  for (const variant of ['tile','thumb','hero']) {
    assert.ok(fs.statSync(path.join(root,'lobby/assets',art[variant])).size > 1000);
  }
});

test('Underwritten opens its single-player career from Truth', async () => {
  const game = (await catalog()).find(game => game.key === 'underwritten');
  assert.ok(game);
  assert.equal(game.route, 'https://sean-pereksta.github.io/Truth/games/underwritten/');
  assert.deepEqual(library.getActions(game), [{type:'single', label:'Play Underwritten'}]);
  assert.notEqual(game.requiresUser, true);
});

test('Triple Frontier offers its credited solo campaign and guest ranked duels', async () => {
  const game = (await catalog()).find(game => game.key === 'triplefrontier');
  assert.ok(game);
  assert.match(game.desc, /Jay Johnson/);
  assert.equal(game.route,'/lobby/triple-frontier.html');
  assert.equal(game.singleRoute,game.route+'?solo=1');
  assert.equal(game.multiplayerRoute,game.route+'?online=1');
  assert.deepEqual(library.getActions(game), [
    {type:'single', label:'Solo Campaign'},
    {type:'online', label:'Ranked Multiplayer'}
  ]);
  assert.equal(game.launchMode, 'matchmaking');
  assert.equal(game.guestMultiplayer, true);
  assert.notEqual(game.requiresUser, true);
  assert.equal(game.maxPlayers, 2);
});

test('Arcane Open launches Jay Johnson’s game for solo or online play as a guest', async () => {
  const game = (await catalog()).find(game => game.key === 'arcaneopen');
  assert.equal(game.category, 'Sports');
  assert.match(game.desc, /Jay Johnson/);
  assert.equal(game.route, '/game/arcane-open.html');
  assert.equal(game.multiplayerRoute, '/game/arcane-open.html?online=1');
  assert.equal(game.guestMultiplayer, true);
  assert.equal(game.maxPlayers, 2);
  assert.notEqual(game.requiresUser, true);
  assert.deepEqual(library.getActions(game), [{type:'single', label:'Play Solo'},{type:'online',label:'Online Lobbies'}]);
  const origin = execFileSync('git', ['config','--blob','HEAD:.gitmodules','--get','submodule.game/arcane-open.url'], {cwd:root,encoding:'utf8'});
  assert.equal(origin.trim(), 'https://github.com/jayjohnson1372-dot/Arcane-Open.git');
  // Sparse lobby CI skips game assets. Check the entry point and its relative art in a full checkout.
  if (fs.existsSync(path.join(root,'game/arcane-open/.git'))) {
    const html = read('game/arcane-open/index.html');
    assert.match(html, /<canvas id="game"/);
    const images = [...html.matchAll(/arcaneImage\(\d+,"(work\/art\/[^"]+)"\)/g)];
    assert.ok(images.length > 0);
    for (const [,file] of images) {
      assert.ok(fs.existsSync(path.join(root,'game/arcane-open',file)), file);
    }
  }
  const art = JSON.parse(read('lobby/assets/game-artwork.json')).games.arcaneopen;
  assert.equal(game.multiplayerRoute, art.multiplayerRoute);
  const sandbox = {};
  vm.runInNewContext(read('lobby/assets/game-artwork.js'),sandbox);
  assert.equal(JSON.stringify(sandbox.GameHubArtworkManifest.games.arcaneopen), JSON.stringify(art));
  assert.equal(game.desc, art.desc);
  assert.equal(game.imagePath, '/lobby/assets/'+art.tile);
  assert.equal(game.route, art.route);
});

test('Last Signal opens both browser modes for guests', async () => {
  const game = (await catalog()).find(game => game.key === 'lastsignal');
  assert.deepEqual(library.getActions(game), [
    {type:'single', label:'Play in Browser'},
    {type:'online', label:'Browse Lobbies'}
  ]);
  assert.equal(game.launchMode, 'matchmaking');
  assert.equal(game.guestMultiplayer, true);
  assert.notEqual(game.requiresUser, true);
  assert.ok(game.singleRoute.endsWith('/#play'));
  assert.ok(game.multiplayerRoute.endsWith('/#lobbies'));
});

test('editorial configuration references the registry without duplicating gameplay fields', async () => {
  const games = await catalog();
  const keys = new Set(games.map(game => game.key));
  const picks = [...config.flagships,...config.premium,...config.builtOut];
  assert.equal(new Set(picks.map(pick => pick.key)).size,picks.length);
  for (const pick of picks) {
    assert.ok(keys.has(pick.key), `unknown featured key ${pick.key}`);
    assert.doesNotMatch(games.find(game => game.key===pick.key).title,/\(Incomplete\)/i);
    for (const field of ['route','modes','requiresUser','launchMode']) assert.equal(pick[field],undefined);
  }
});

test('every registered game has ready, nonempty tile and thumbnail assets', async () => {
  const manifest = JSON.parse(read('lobby/assets/game-artwork.json'));
  for (const game of await catalog()) {
    assert.ok(Object.hasOwn(manifest.games,game.key), `missing artwork entry ${game.key}`);
    const art = manifest.games[game.key];
    assert.equal(art.ready,true, `unfinished artwork ${game.key}`);
    for (const variant of ['tile','thumb','hero']) {
      const name = path.join(root,'lobby/assets',art[variant]);
      assert.ok(fs.existsSync(name), `missing ${game.key} ${variant}`);
      assert.ok(fs.statSync(name).size>1000, `empty ${game.key} ${variant}`);
    }
  }
  assert.ok(fs.existsSync(path.join(root,'lobby/assets',manifest.fallback)));
});

test('artwork uses CDN configuration, responsive sizes, escaping and an original fallback', () => {
  const sandbox = {GameHubShowcase:{assetBase:'https://assets.example.test/arcade/'},GameHubArtworkManifest:{fallback:'game-tiles/arcade-fallback.webp',games:{known:{tile:'game-tiles/known.webp',thumb:'game-thumbnails/known.webp',hero:'game-heroes/known.webp'}}}};
  vm.runInNewContext(read('lobby/lobby-artwork.js'),sandbox);
  const api = sandbox.GameHubArtwork;
  assert.equal(api.image({key:'known'},'hero'),'https://assets.example.test/arcade/game-heroes/known.webp');
  assert.match(api.visual({key:'known'},'art'),/srcset=.*240w.*640w.*1280w/);
  assert.match(api.visual({key:'known'},'tiny'),/height="135"/);
  assert.match(api.visual({key:'new-game'},'art'),/https:\/\/assets.example.test\/arcade\/game-tiles\/arcade-fallback.webp/);
  assert.doesNotMatch(api.visual({key:'new-game',imagePath:'/safe" onload="bad'},'art'),/src="\/safe" onload="bad/);
  sandbox.GameHubShowcase.artworkOverrides={known:{hero:'campaign/chapter-two.webp'}};
  assert.equal(api.image({key:'known'},'hero'),'https://assets.example.test/arcade/campaign/chapter-two.webp');
});

test('retired games stay out of the web, desktop, art and pack registries', async () => {
  const games = await catalog();
  const desktop = JSON.parse(read('desktop-hub/content/catalog.json')).games;
  const art = JSON.parse(read('lobby/assets/game-artwork.json')).games;
  const packs = JSON.parse(read('desktop-hub/content/pack-index.json'));
  const picks = config.flagships.map(p=>p.key);
  assert.deepEqual(picks,["cat","theinstitute","ironthrone","bannerlands","pirates","apestogetherstrong","stonefall"]);
  for (const key of ['estate','stockkings','dutchblitz','microwars2','swarm','trials','rogueduel','warspan','forgeroyale',...["village","rock","microwars","catmobile","castledefense","zombiezone","microwars4","trumprev","stoneyrelic","knightwarfare","starcraft2","border","thegame","warofthegoldhouses","onehitknight"]]) {
    assert.ok(!games.some(g=>g.key===key) && !desktop.some(g=>g.id===key) && !art[key] && !packs[key],key);
  }
  for (const key of ['crownlands','gridbound','crowncouncil','quipclash','roguecards','balatle','balatlesolo']) {
    assert.ok(games.some(g=>g.key===key) && desktop.some(g=>g.id===key),key);
  }
  assert.equal(games.find(g=>g.key==='crowncouncil').route,'/game/crowncouncil.html');
  for (const ids of [games.filter(g=>g.featured).map(g=>g.key),desktop.filter(g=>g.featured).map(g=>g.id),
                     Object.keys(art).filter(k=>art[k].tier==='flagship')]) {
    assert.deepEqual([...ids].sort(),[...picks].sort());
  }
});

test('Monkey Trails uses the same painted cover and description in the launcher and responsive catalog',async()=>{
  const [game]=(await catalog()).filter(g=>g.key==='monkeytrails');
  assert.equal(game.route,'/game/monkey-trails.html');
  assert.match(game.desc,/123 monkeys/);
  const sandbox={};
  vm.runInNewContext(read('lobby/assets/game-artwork.js'),sandbox);
  const manifest=JSON.parse(read('lobby/assets/game-artwork.json'));
  const art=manifest.games.monkeytrails;
  assert.equal(JSON.stringify(sandbox.GameHubArtworkManifest.games.monkeytrails),JSON.stringify(art));
  assert.equal(art.desc,game.desc);
  assert.equal(game.imagePath,'/lobby/assets/'+art.tile);
  for(const [variant,width] of Object.entries({thumb:240,tile:640,hero:1280})){
    const file=art[variant],metadata=manifest.files[file];
    assert.deepEqual([metadata.width,metadata.height],[width,width*9/16]);
    const data=fs.readFileSync(path.join(root,'lobby/assets',file));
    assert.equal(metadata.bytes,data.length);
    assert.equal(metadata.sha256,require('node:crypto').createHash('sha256').update(data).digest('hex'));
  }
});
