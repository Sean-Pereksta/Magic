'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Readable, Writable } = require('node:stream');
const { StringDecoder } = require('node:string_decoder');
const { setTimeout: delay } = require('node:timers/promises');
const { pathToFileURL } = require('node:url');

const root = path.resolve(__dirname, '../../..');
const site = 'https://history-rush.test';
const mime = {
  '.html': 'text/html', '.css': 'text/css', '.mjs': 'text/javascript', '.js': 'text/javascript',
  '.json': 'application/json', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.svg': 'image/svg+xml',
  '.png': 'image/png', '.webp': 'image/webp', '.woff2': 'font/woff2'
};

function chromium() {
  if (process.env.HISTORY_RUSH_CHROME) return process.env.HISTORY_RUSH_CHROME;
  const defaults = process.platform === 'win32'
    ? [path.join(process.env.ProgramFiles || 'C:/Program Files', 'Google/Chrome/Application/chrome.exe'),
      path.join(process.env['ProgramFiles(x86)'] || 'C:/Program Files (x86)', 'Microsoft/Edge/Application/msedge.exe')]
    : ['/usr/bin/google-chrome', '/usr/bin/chromium', '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'];
  return defaults.find(location => fs.existsSync(location)) || 'chromium';
}

// Use Chromium's debugging pipe and intercept only fixture requests. The browser needs
// neither a loopback HTTP connection nor internet access to run the production game.
function connect(child) {
  const decoder = new StringDecoder('utf8');
  const callbacks = new Map();
  const handlers = new Map();
  let buffer = '';
  let serial = 0;
  const fail = error => {
    for (const callback of callbacks.values()) callback.reject(error);
    callbacks.clear();
  };
  child.on('error', fail);
  child.on('exit', code => fail(new Error('Browser exited with status ' + code)));
  child.stdio[3].on('error', fail);
  child.stdio[4].on('data', chunk => {
    buffer += decoder.write(chunk);
    const frames = buffer.split('\0');
    buffer = frames.pop();
    for (const frame of frames) {
      const message = JSON.parse(frame);
      if (message.method) {
        handlers.get(message.sessionId + ':' + message.method)?.(message.params);
        continue;
      }
      const callback = callbacks.get(message.id);
      callbacks.delete(message.id);
      if (message.error) callback?.reject(new Error(message.error.message));
      else callback?.resolve(message.result);
    }
  });
  return {
    event(session, method, callback) { handlers.set(session + ':' + method, callback); },
    send(method, params = {}, sessionId) {
      return new Promise((resolve, reject) => {
        const id = ++serial;
        callbacks.set(id, { resolve, reject });
        child.stdio[3].write(JSON.stringify({ id, method, params, sessionId }) + '\0');
      });
    }
  };
}

function throughHost(handler, url, input) {
  const chunks = input.postData ? [Buffer.from(input.postData)]
    : (input.postDataEntries ?? []).map(entry => Buffer.from(entry.bytes, 'base64'));
  const req = Readable.from(chunks);
  req.url = url.pathname + url.search;
  req.method = input.method;
  req.headers = Object.fromEntries(Object.entries(input.headers).map(([key, value]) => [key.toLowerCase(), value]));
  req.headers.host = url.host;
  return new Promise((resolve, reject) => {
    const body = [];
    let code = 200;
    let headers = [];
    const response = new Writable({
      write(chunk, _, done) { body.push(chunk); done(); },
      final(done) { resolve({ code, headers, body: Buffer.concat(body) }); done(); }
    });
    response.writeHead = (status, data) => {
      code = status;
      headers = Object.entries(data).map(([name, value]) => ({ name, value: String(value) }));
      response.headersSent = true;
    };
    response.on('error', reject);
    Promise.resolve(handler(req, response)).catch(reject);
  });
}

async function newPage(debug, { mobile = false, hosted, name } = {}) {
  const context = hosted && (await debug.send('Target.createBrowserContext')).browserContextId;
  const { targetId } = await debug.send('Target.createTarget', { url: 'about:blank', browserContextId: context || undefined });
  const { sessionId } = await debug.send('Target.attachToTarget', { targetId, flatten: true });
  const send = (method, params) => debug.send(method, params, sessionId);
  const problems = [];
  debug.event(sessionId, 'Runtime.exceptionThrown', ({ exceptionDetails }) => {
    problems.push(exceptionDetails.exception?.description || exceptionDetails.text);
  });
  debug.event(sessionId, 'Fetch.requestPaused', async ({ requestId, request }) => {
    try {
      const url = new URL(request.url);
      let body = Buffer.alloc(0);
      let code = 200;
      let headers = [];
      if (url.origin !== site) {
        problems.push('Unexpected remote request: ' + request.url);
        code = 404;
      } else if (url.pathname === '/hub/play-signal.mjs') {
        body = Buffer.from('export {};');
        headers = [{ name: 'Content-Type', value: mime['.mjs'] }];
      } else if (url.pathname === '/favicon.ico') {
        code = 204;
      } else if (hosted) {
        ({ body, code, headers } = await throughHost(hosted, url, request));
      } else {
        const file = path.resolve(root, '.' + decodeURIComponent(url.pathname));
        if (file.startsWith(root + path.sep) && fs.existsSync(file) && fs.statSync(file).isFile()) {
          body = fs.readFileSync(file);
          headers = [{ name: 'Content-Type', value: mime[path.extname(file)] || 'application/octet-stream' }];
        } else {
          code = 404;
        }
      }
      if (code >= 400) problems.push(code + ' ' + url.pathname);
      await send('Fetch.fulfillRequest', { requestId, responseCode: code, responseHeaders: headers, body: body.toString('base64') });
    } catch (error) {
      problems.push(error.message);
      await send('Fetch.failRequest', { requestId, errorReason: 'Failed' }).catch(() => {});
    }
  });

  await send('Runtime.enable');
  await send('Page.enable');
  await send('Network.enable');
  await send('Network.setBypassServiceWorker', { bypass: true });
  await send('Fetch.enable', { patterns: [{ urlPattern: '*' }] });
  await send('Emulation.setDeviceMetricsOverride', {
    width: mobile ? 390 : 1280, height: mobile ? 844 : 800, deviceScaleFactor: 1, mobile
  });
  await send('Emulation.setTouchEmulationEnabled', { enabled: mobile });
  await send('Emulation.setEmulatedMedia', {
    features: [{ name: 'prefers-reduced-motion', value: mobile ? 'reduce' : 'no-preference' }]
  });
  const entry = new URL('/game/historyrush.html', site);
  if (hosted) entry.search = new URLSearchParams({ online: '1', hosted: '1', name });
  await send('Page.navigate', { url: entry.href });

  async function evaluate(action, value) {
    const result = await send('Runtime.evaluate', {
      expression: '(' + action + ')(' + (JSON.stringify(value) || '') + ')',
      awaitPromise: true, returnByValue: true, userGesture: true
    });
    if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception?.description || result.exceptionDetails.text);
    return result.result.value;
  }
  async function wait(action, value, label) {
    const deadline = Date.now() + 8000;
    do {
      try {
        const result = await evaluate(action, value);
        if (result) return result;
      } catch (error) {
        if (!/execution context|find context/i.test(error.message)) throw error;
      }
      await delay(50);
    } while (Date.now() < deadline);
    throw new Error('Timed out waiting for ' + label + '\n' + problems.join('\n'));
  }
  const visible = selector => wait(selector => Boolean(document.querySelector(selector)?.getClientRects().length), selector, selector);
  async function click(selector) {
    await visible(selector);
    await evaluate(selector => document.querySelector(selector).click(), selector);
  }
  async function selectIndex(selector, index) {
    await visible(selector);
    await evaluate(({ selector, index }) => {
      const element = document.querySelector(selector);
      element.selectedIndex = index;
      element.dispatchEvent(new Event('change', { bubbles: true }));
    }, { selector, index });
  }
  const close = () => context ? debug.send('Target.disposeBrowserContext', { browserContextId: context })
    : debug.send('Target.closeTarget', { targetId });
  return { send, evaluate, wait, visible, click, selectIndex, close, problems };
}

async function verifySolo(debug, mobile) {
  const page = await newPage(debug, { mobile });
  try {
    await page.click('#open-solo');
    await page.visible('#solo-setup');
    const count = await page.evaluate(() => [...document.querySelector('#solo-map').options].filter(item => !item.disabled).length);
    assert.equal(count, 9, 'random selection plus eight maps');
    if (!mobile) {
      const missing = await page.evaluate(async () => {
        const { MAPS } = await import('/game/history-rush/maps.mjs');
        const urls = new Set(MAPS.flatMap(map => [map.artUrl, map.thumbnailUrl,
          ...map.chapters.flatMap(chapter => chapter.factions.map(faction => faction.portraitUrl))]).filter(Boolean));
        const fetched = await Promise.all([...urls].map(async url => [url, (await fetch(url)).ok]));
        return fetched.filter(([, ok]) => !ok).map(([url]) => url);
      });
      assert.deepEqual(missing, [], 'all board backgrounds, previews and chapter portraits resolve');
    }
    await page.selectIndex('#solo-map', mobile ? 8 : 1);
    await page.wait(() => document.querySelector('#preview-art').naturalWidth > 0, undefined, 'map preview art');
    await page.click('#start-solo');
    await page.visible('#arena');
    await page.visible('#battle-map [data-territory]');
    await page.visible('#pulse-clock');
    const board = await page.evaluate(() => {
      const territory = document.querySelector('#battle-map [role="button"][tabindex]');
      territory?.focus();
      return {
        focus: document.activeElement === territory,
        count: document.querySelectorAll('#battle-map [data-territory]').length,
        overflow: document.documentElement.scrollWidth > innerWidth + 1,
        reduced: matchMedia('(prefers-reduced-motion: reduce)').matches
      };
    });
    assert(board.focus && board.count >= 12 && !board.overflow);
    assert.equal(board.reduced, mobile);
    await page.send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13 });
    await page.send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13 });
    await page.visible('#battle-map [data-selected="true"]');
    const clickSvg = (selector) => document.querySelector(selector).dispatchEvent(new MouseEvent('click', { bubbles: true }));
    await page.evaluate(clickSvg, '#battle-map [data-you="true"]');
    await page.wait(() => document.querySelector('#regional-factions').textContent.trim().length > 0,
      undefined, 'a faction card');
    const ordered = await page.evaluate(() => {
      const map = document.querySelector('#battle-map');
      const select = element => element.dispatchEvent(new MouseEvent('click', { bubbles: true }));
      for (const holding of map.querySelectorAll('[data-territory][data-you="true"]')) {
        if (holding.dataset.origin !== 'true') {
          select(holding);
          if (holding.dataset.origin !== 'true') select(holding);
        }
        const target = map.querySelector('[data-territory][data-target="true"]:not([data-you="true"])');
        if (target) { select(target); return true; }
      }
      return false;
    });
    assert(ordered, 'a player can select an adjacent march');
    await page.click('#queue-march:not(:disabled)');
    await page.visible('#queued-detail');
    await page.click('#pause-match');
    await page.visible('#pause-dialog');
    const clock = await page.evaluate(() => document.querySelector('#map-clock').textContent);
    await delay(1100);
    assert.equal(await page.evaluate(() => document.querySelector('#map-clock').textContent), clock);
    await page.click('#resume-match');
    await page.wait(prior => document.querySelector('#map-clock').textContent !== prior, clock, 'the resumed game clock');
    assert.deepEqual(page.problems, []);
  } finally {
    await page.close();
  }
}

async function verifyPractice(debug) {
  const page = await newPage(debug);
  try {
    await page.click('#open-practice');
    await page.visible('#practice-start:not(:disabled)');
    await page.selectIndex('#practice-type', 2);
    await page.click('#practice-start');
    await page.visible('#question-dialog');
    await page.visible('#question-choices [data-choice-id]');
    const order = await page.evaluate(() => {
      const rows = () => [...document.querySelectorAll('#question-choices [data-choice-id]')];
      const before = rows().map(row => row.dataset.choiceId);
      rows()[0]?.querySelector('.timeline-move[data-direction="1"]')?.click();
      return { before, after: rows().map(row => row.dataset.choiceId) };
    });
    assert.notDeepEqual(order.before, order.after);
    await page.click('#question-submit:not(:disabled)');
    await page.visible('#question-result');
    await page.visible('#practice-next');
    assert.deepEqual(page.problems, []);
  } finally {
    await page.close();
  }
}

async function verifyOnline(debug) {
  const load = file => import(pathToFileURL(path.resolve(__dirname, '../host', file)));
  const { createRoom } = await load('room.mjs');
  const { createRequestHandler } = await load('adapter.mjs');
  const room = createRoom({ name: 'History Rush smoke room' });
  const hosted = createRequestHandler({ room, packRoot: root });
  const tick = setInterval(() => room.advance(), 125);
  let leader, guest;
  try {
    const bank = await throughHost(hosted, new URL('/game/history-rush/questions.mjs', site), { method: 'GET', headers: {} });
    assert.equal(bank.code, 404, 'the managed host keeps the offline answer bank private');
    leader = await newPage(debug, { hosted, name: 'Host Historian' });
    await leader.visible('#room-start');
    guest = await newPage(debug, { hosted, mobile: true, name: 'Guest Historian' });
    await guest.visible('#online-room');
    await leader.wait(() => document.querySelector('#room-members').textContent.includes('Guest Historian'),
      undefined, 'the second player in the managed lobby');
    await leader.click('#room-start:not(:disabled)');
    for (const page of [leader, guest]) {
      await page.visible('#arena #battle-map [data-territory]');
      assert.deepEqual(page.problems, []);
    }
    assert.equal(room.getStatus().phase, 'playing');
    assert.equal(room.getStatus().players, 2);
  } finally {
    clearInterval(tick);
    room.close();
    await guest?.close();
    await leader?.close();
  }
}

async function main() {
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'history-rush-headless-'));
  const child = spawn(chromium(), [
    '--headless', '--no-sandbox', '--disable-gpu', '--disable-background-networking',
    '--disable-crash-reporter', '--no-first-run', '--remote-debugging-pipe', '--user-data-dir=' + profile
  ], { windowsHide: true, stdio: ['ignore', 'ignore', 'ignore', 'pipe', 'pipe'] });
  const watchdog = setTimeout(() => child.kill(), 45_000);
  try {
    const debug = connect(child);
    await debug.send('Browser.getVersion');
    await verifySolo(debug, false);
    await verifySolo(debug, true);
    await verifyPractice(debug);
    await verifyOnline(debug);
    console.log('History Rush browser smoke passed for offline Solo Arena, timeline practice, and the managed host.');
  } finally {
    clearTimeout(watchdog);
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      const finished = once(child, 'exit').catch(() => {});
      child.kill();
      await finished;
    }
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
