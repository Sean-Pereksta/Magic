// Optional Playwright integration suite: node game/nfl-radio/dial-smoke.mjs
// Use CHROMIUM_PATH when Chromium is installed outside Playwright.
// All scoreboards, stations, rosters and playback are local fixtures.
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {extname} from 'node:path';
import {createRequire} from 'node:module';

const require = createRequire(import.meta.url);
const {chromium} = require('playwright');
const mime = {'.html':'text/html','.css':'text/css','.mjs':'text/javascript','.json':'application/json'};
const server = createServer(async (req,res) => {
  const file = new URL(req.url,'http://localhost').pathname;
  if (!/^\/game\/nfl-radio(?:\.html|\/[a-z\d.-]+\.(?:mjs|css|json))$/i.test(file)) return res.writeHead(404).end();
  try {
    const body = await readFile(new URL('../..'+file,import.meta.url));
    res.writeHead(200,{'Content-Type':mime[extname(file)]}).end(body);
  } catch { res.writeHead(404).end(); }
});
await new Promise(resolve => server.listen(0,'127.0.0.1',resolve));
const origin = 'http://127.0.0.1:'+server.address().port;
const game = (id,away,home,state,red=false) => {
  const competitors = [away,home].map((code,i) => ({
    homeAway:i?'home':'away',score:i?'17':'14',id:code,
    team:{id:code,abbreviation:code,displayName:code,name:code,location:code,logo:'https://a.espncdn.com/test/'+code+'.png'}
  }));
  const lastPlay = {id:'p'+id,text:'Runner breaks free for 26 yards.',type:{text:'Rush'},statYardage:26};
  const situation = {possession:home,isRedZone:red,downDistanceText:'1st & 10 at '+away+(red?' 12':' 38'),lastPlay};
  return {id,date:'2026-10-04T17:00:00Z',status:{type:{state,shortDetail:state==='in'?'1:15 - 4th':'Final'}},
    competitions:[{competitors,situation:state==='in'?situation:undefined}]};
};
const games = [game('a','CIN','BAL','in',true),game('b','GB','DET','in'),game('c','PIT','CLE','post'),game('d','KC','BUF','pre')];
let browser;
try {
  browser = await chromium.launch({executablePath:process.env.CHROMIUM_PATH,args:['--no-sandbox','--disable-dev-shm-usage']});
  const page = await browser.newPage({viewport:{width:390,height:844},hasTouch:true});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on('pageerror',e => errors.push(e.stack || e.message));
  await page.route('**/*',route => {
    const url = new URL(route.request().url());
    if (url.origin===origin) return route.continue();
    const json = value => route.fulfill({json:value});
    if (url.pathname.endsWith('/scoreboard')) {
      const week = Number(url.searchParams.get('week')) || 4;
      if (url.pathname.includes('/college-football/')) {
        const ranked = game('ranked','OSU','MICH','in');
        ranked.competitions[0].competitors[1].curatedRank={current:25};
        return json({week:{number:week},season:{year:2026,type:2},events:[ranked,game('other','TEX','PSU','pre')]});
      }
      return json({week:{number:week},season:{year:2026,type:2},events:week===4?games:[game('old','BUF','CLE','post')]});
    }
    if (url.pathname.endsWith('/summary')) {
      const event = games.find(e => e.id===url.searchParams.get('event'));
      const play = event?.competitions[0]?.situation?.lastPlay;
      return json({drives:{current:{plays:play?[play]:[]}},boxscore:{players:[],teams:[]}});
    }
    if (url.pathname.endsWith('/roster')) return json({athletes:[]});
    if (url.hostname.endsWith('radio-browser.info')) return json([{
      stationuuid:'fixture-stream',name:'Fixture radio',url_resolved:'https://stream.example/fixture.mp3',
      lastcheckok:1,ssl_error:0,codec:'MP3'
    }]);
    return route.fulfill({status:204});
  });
  await page.addInitScript(()=>{
    window.audioAttempts = 0;
    HTMLMediaElement.prototype.play = function(){
      window.audioAttempts++;
      queueMicrotask(()=>this.dispatchEvent(new Event('playing')));
      return Promise.resolve();
    };
    HTMLMediaElement.prototype.pause = function(){this.dispatchEvent(new Event('pause'));};
    HTMLMediaElement.prototype.load = function(){};
  });
  const find = selector => page.locator(selector);
  const click = selector => find(selector).click();
  const sheet = text => find('#sheetBody button').filter({hasText:text}).click();
  const focus = async name => {
    await click('#focusButton');
    await find('#sheetBody button').filter({has:page.getByText(name,{exact:true})}).click();
  };
  const read = key => page.evaluate(k=>JSON.parse(localStorage.getItem('nfl-dial:'+k)),key);
  const go = async name => {
    await click('#mainNav [data-go="'+name+'"]');
    await find('[data-page="'+name+'"]').waitFor({state:'visible'});
    assert.equal(await find('[data-page]:visible').count(),1);
  };
  async function responsive(label) {
    for (const [width,height] of [[320,650],[390,844],[844,390],[1280,840]]) {
      await page.setViewportSize({width,height});
      const overflow = await page.evaluate(()=>document.documentElement.scrollWidth-innerWidth);
      assert.ok(overflow<=0,label+' overflows '+width+'px by '+overflow+'px');
    }
    await page.setViewportSize({width:390,height:844});
  }
  try {
    await page.goto(origin+'/game/nfl-radio.html');
    await find('.featured').waitFor();
    await responsive('Home');
    await click('#setupStart');
    await find('[aria-label="Search teams"]').fill('Bengals');
    await sheet('Cincinnati Bengals');
    await sheet('Continue');
    await sheet('Everything');
    await sheet('No audio');
    await sheet('Balanced');
    assert.deepEqual(await read('favorites'),['CIN']);
    assert.deepEqual(await read('rotation'),['a']);
    assert.equal(await read('onboarded'),true);
    assert.equal(await page.evaluate(()=>audioAttempts),0);

    await click('#customize');
    await find('.reorder').filter({hasText:'Football field'}).locator('input').check();
    await click('[aria-label="Move Live scoreboard up"]');
    await sheet('Done');
    assert.equal(await find('#dashboard section').first().getAttribute('data-section'),'scores');
    assert.ok(await find('[data-section="field"] svg').count());
    await click('[data-section="scores"] .collapse');
    assert.equal(await find('[data-section="scores"] .dashBody').isVisible(),false);

    await focus('Sunday dashboard');
    await find('[data-section="scores"] .collapse[aria-expanded="false"]').click();
    await find('#dashboard [data-section="scores"] .gd-card').first().waitFor();
    assert.equal(await find('#dashboard [data-section="scores"] .gd-card').count(),2);
    await responsive('Sunday dashboard');
    await click('#focusButton');
    await sheet('Save or manage profiles');
    await find('[aria-label="Profile name"]').fill('Sunday afternoon');
    await sheet('Save current setup');
    await find('.profileName').waitFor();
    await click('#closeSheet');

    await go('games');
    await responsive('Games');
    await click('[data-filter="redzone"]');
    assert.equal(await find('#games .gd-card').count(),1);
    await click('[data-filter="all"]');
    await click('#games [data-game-id="b"] [data-action="view"]');
    await find('#centerPage').waitFor();
    assert.deepEqual(await read('rotation'),['a'],'Viewing should not follow a game');
    await responsive('Game center');
    await click('#backToGames');
    await click('#games [data-game-id="b"] [data-action="follow"]');
    await click('.gd-manage');
    await click('[data-move="up"]:enabled');
    await click('.gd-manager-bottom button');
    assert.deepEqual(await read('rotation'),['b','a']);
    await click('.gd-manage');
    await click('[data-bulk="clear"]');
    await click('[aria-label="Cancel game changes"]');
    assert.deepEqual(await read('rotation'),['b','a'],'Discarding a bulk change keeps the original order');
    await find('#gamesWeek').selectOption('2026:2:3');
    await find('#games [data-game-id="old"]').waitFor();
    assert.equal(await find('#games [data-action="listen"]').count(),0);
    await click('#games [data-action="view"]');
    await find('#centerPage').waitFor();
    assert.equal(await find('#transcriptGame').inputValue(),'old');
    await click('#backToGames');
    await click('.gd-summary button');
    assert.deepEqual(await read('rotation'),['b','a']);
    assert.equal(await page.evaluate(()=>audioAttempts),0);

    await go('settings');
    await find('#settingsList button').filter({hasText:'Display'}).click();
    await find('#sheet select').first().selectOption('light');
    await click('#closeSheet');
    assert.equal(await find('html').getAttribute('data-theme'),'light');
    await focus('Sunday afternoon');
    assert.deepEqual(await read('rotation'),['a']);
    assert.equal(await find('html').getAttribute('data-theme'),'dark');
    await find('#homePage').waitFor();
    await page.reload();
    assert.equal(await find('#welcome').isVisible(),false);
    assert.equal((await read('layout'))[0],'scores');
    assert.equal((await read('profiles'))[0].name,'Sunday afternoon');
    await find('#dashboard [data-section="scores"] .gd-card').first().waitFor();
    for (const [mode,target] of [
      ['Radio only','body.radioOnly #listenPage'],
      ['Single game','#centerPage #visualPanel'],
      ['Statistics','#centerPage #statsPanel'],
      ['My players','#playersPage [data-players="selected"][aria-pressed="true"]'],
      ['Fantasy','#playersPage [data-players="fantasy"][aria-pressed="true"]'],
      ['Big plays','#homePage [data-section="highlights"]'],
      ['Red zone','#homePage [data-section="redzone"]']
    ]) {
      await focus(mode);
      await find(target).waitFor();
    }
    assert.equal(await page.evaluate(()=>audioAttempts),0,'Focus changes alone never start playback');
    await go('games');
    await click('#games [data-game-id="b"] [data-action="listen"]');
    await find('#liveDot.playing').waitFor();
    await go('players');
    await find('#mini').waitFor();
    await responsive('Players with mini radio');
    await go('settings');
    await go('home');
    assert.equal(await page.evaluate(()=>audioAttempts),1,'Navigating while listening must keep one stream');
    await click('#expandRadio');
    await find('#listenPage').waitFor();
    await responsive('Listen');
    await click('#drive');
    await find('#driveMode[open]').waitFor();
    await click('#driveLock');
    assert.equal(await find('#rotateLock').getAttribute('aria-pressed'),'true');
    await click('#driveExit');
    await click('#pause');
    assert.equal(await find('#liveDot.playing').count(),0);

    await click('#leagueHeading');
    await page.getByRole("link",{name:"College football"}).click();
    await find('#collegeFilters:not([hidden])').waitFor({state:'attached'});
    await click('#skipSetup');
    await go('games');
    await find('#games [data-game-id="other"]').waitFor();
    await find('#collegeFilter').selectOption('ranked');
    await find('#games [data-game-id="other"]').waitFor({state:'detached'});
    await click('#games [data-game-id="ranked"] [data-action="follow"]');
    assert.deepEqual(await page.evaluate(()=>JSON.parse(localStorage.getItem('college-dial:rotation'))),['ranked']);
    assert.deepEqual(await read('rotation'),['a'],'College selections are independent');
    await responsive('College games');
  } finally {
    assert.deepEqual(errors,[]);
  }
  console.log('Dial smoke passed: onboarding, layout, profiles, focus, game manager, weeks, mobile navigation, college and mini player.');
} finally {
  await browser?.close();
  await new Promise(resolve=>server.close(resolve));
}
