// Rebuild with local checkouts: node tools/build-online-catalog.mjs <Magic checkout> <Truth checkout>
// An optional third argument is a saved GitHub tree inventory {Magic: [paths], Truth: [paths]}.
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import {fileURLToPath} from 'node:url';

const [, , magicRoot, truthRoot, inventoryPath] = process.argv;
if (!magicRoot || !truthRoot) throw new Error('Expected paths to the Magic and Truth checkouts.');
const output = fileURLToPath(new URL('../distribution/catalog-online.json', import.meta.url));
const tree = inventoryPath ? JSON.parse(fs.readFileSync(inventoryPath, 'utf8')) : null;
const trees = tree && Object.fromEntries(Object.entries(tree).map(([repo, paths]) => [repo, new Set(paths)]));
const source = file => fs.readFileSync(path.join(magicRoot, 'lobby', file), 'utf8').replaceAll('\r\n', '\n');
const wrapper = source('lobby.html');
const core = source('lobby-core.html');
let rendered;
const context = vm.createContext({
  console, URL, URLSearchParams, fetch: async () => ({ok: true, text: async () => core}),
  document: {open() {}, write(value) { rendered = value; }, close() {}, body: {}}
});
vm.runInContext(source('lobby-library.js'), context);
const loader = [...wrapper.matchAll(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/gi)]
  .map(match => match[1]).find(body => body.includes('document.write('));
if (!loader) throw new Error('Review the changed Magic lobby loader.');
await vm.runInContext(loader, context);
const registry = rendered?.match(/const GAMES\s*=\s*(\[[\s\S]*?\n\s*\]);/);
if (!registry) throw new Error('Review the changed Magic lobby registry.');
const official = vm.runInContext('(' + registry[1] + ')', context);

// These sites are companion tools. The other entries require an existing web lobby ID or username
// at initial load. They remain available in the normal CatnMice lobby.
const skip = new Set(['fantasyfootball', 'mtgcatalog', 'nflradio', 'pdfreader', 'versemem',
  'grass', 'rock', 'dutchblitz', 'thegame', 'rogueduel', 'castledefense', 'stoneyrelic', 'balatle']);
const extra = [
  {key:'chesswarlordsolo', title:'Chess Warlord · Vastboard Solo', route:'/game/chess_warlord_solo.html',
    desc:'Command a faction and battle computer-controlled warlords across the vast chessboard.'},
  {key:'killerqueen', title:'Killer Queen Style', route:'/game/Killer Queen.html',
    desc:'Lead a hive against a rival queen in an arcade battle with AI teammates and optional local two-player play.'}
];
// The online Warspan file requires a pre-existing multiplayer room. Its separate hot-seat build
// can initialize its own board directly. Last Signal has a dedicated touch-first browser edition.
const routes = {
  warspan:'/game/Warspan.html', lastsignal:'https://sean-pereksta.github.io/Truth/games/last-signal/source/Mobile/?mode=solo'
};
const controls = {
  academystandards:'Mouse and keyboard',
  acornrally:'Touch steering or gamepad',
  bannerlands:'Tap to command, drag to select, pinch to zoom',
  cinderrelay:'Dual touch sticks or gamepad',
  orbitbloom:'Tap to move and work',
  lastsignal:'On-screen controls',
  monstermallexpanded:'Touch or gamepad',
  circuitbound:'On-screen movement and action buttons',
  spelltower:'Touch controls',
  balatlesolo:'Tap to select and play cards',
  cardrealms:'Tap cards and actions',
  cardrealmsmulti:'Tap cards and actions · Online duel',
  historyrush:'Touch controls',
  mobamania:'Movement stick, tap to attack',
  rogueworld:'Touch sticks to move and look',
  microwars2:'Tap a tile to move',
  jesusjumper:'On-screen movement pad',
  chrisrunner:'Touch stick and sprint button',
  deepsea:'Touch sticks to move and look',
  neonbreach:'Movement stick, swipe to look',
  onehitknight:'Touch stick, slash and dash · Gamepad supported',
  forgeflight:'Touch joystick, double-tap to dodge',
  goofywizard:'Gamepad or keyboard and mouse',
  turncraft:'Touch commands',
  trials:'On-screen joystick',
  hearthmouse:'Touch controls',
  stockkings:'On-screen boost and touch controls',
  estate:'On-screen controls',
  quipclash:'Type answers and tap to vote · CatnMice sign-in',
  warspan:'Tap to play · Shared-screen hot seat',
  killerqueen:'External keyboard required · Space to start'
};
const ids = new Set();
const urls = new Set();
const games = [];
for (const game of [...official, ...extra]) {
  if (skip.has(game.key)) continue;
  const route = routes[game.key] || game.singleRoute || game.route;
  const url = new URL(route, 'https://www.catnmice.com/');
  let repo, relativePath;
  if (url.origin === 'https://sean-pereksta.github.io' && url.pathname.startsWith('/Truth/games/')) {
    repo = 'Truth';
    relativePath = decodeURIComponent(url.pathname.slice('/Truth/'.length));
  } else if (['https://catnmice.com', 'https://www.catnmice.com'].includes(url.origin) && url.pathname.startsWith('/game/')) {
    repo = 'Magic';
    url.hostname = 'www.catnmice.com';
    relativePath = decodeURIComponent(url.pathname.slice(1));
  } else {
    throw new Error('Review non-game route for ' + game.key + ': ' + url.href);
  }
  if (relativePath.endsWith('/')) relativePath += 'index.html';
  const exists = trees ? trees[repo].has(relativePath) :
    fs.existsSync(path.join(repo === 'Magic' ? magicRoot : truthRoot, relativePath));
  if (!exists || !/\.html$/i.test(relativePath)) throw new Error('Missing HTML entry: ' + repo + '/' + relativePath);
  if (ids.has(game.key) || urls.has(url.href)) throw new Error('Duplicate game or URL: ' + game.key);
  ids.add(game.key);
  urls.add(url.href);
  games.push({id:game.key, title:game.title.replace(/\s+/g,' ').trim(),
    description:game.desc, url:url.href, controls:controls[game.key] || 'Phone controls unverified'});
}
games.sort((a,b) => a.title.localeCompare(b.title, 'en'));
fs.writeFileSync(output, JSON.stringify({games}, null, 2) + '\n');
console.log(games.length + ' distinct, source-checked game routes written.');
