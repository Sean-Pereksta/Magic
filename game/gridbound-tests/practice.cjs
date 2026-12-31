// Build a standalone, disposable training room from the shipping game and artwork.
// node game/gridbound-tests/practice.cjs path/to/practice.html
const fs = require('node:fs'),
  path = require('node:path');
const game = path.join(__dirname, '..');
const read = (file) => fs.readFileSync(path.join(game, file), 'utf8');
const images = Object.fromEntries(
  ['terrain', 'props', 'monsters', 'buildings', 'actors', 'vanguard', 'elements', 'relics', 'celestial'].map(
    (key) => [
      key,
      'data:image/webp;base64,' + fs.readFileSync(path.join(game, 'gridbound-' + key + '.webp'), 'base64'),
    ],
  ),
);
const source = ['alive-world-patch', 'world', 'network', 'mastery', 'tactics', 'wardrobe']
  .map((key) => read('gridbound-' + key + '.js'))
  .join('\n;\n');
const html = read('Gridbound_RPG_MMO_core.html')
  .replace(
    /<script [^>]+play-signal[^>]*><\/script>/,
    "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:\">",
  )
  .replace(
    /if\(!window.gridboundLoaded\)[\s\S]*?const params =/,
    () => `(()=>{'use strict';const artData=${JSON.stringify(images)};const params =`,
  )
  .replace("localStorage.getItem('gh.username')", "'Guest'")
  .replace('/* GRIDBOUND_EXTENSIONS */', () => source)
  .replace("img.src='./gridbound-'+key+'.webp';", 'img.src=artData[key];')
  .replace("url('./gridbound-actors.webp')", () => 'url("' + images.actors + '")')
  .replace(/boot\(\);\s*\}\)\(\);/, () => read('gridbound-tests/training.js') + '\n})();');
if (!html.includes('practiceSession') || html.includes('firebaseConfig =') || !process.argv[2])
  throw Error('Check practice bundle inputs');
fs.writeFileSync(process.argv[2], html);
