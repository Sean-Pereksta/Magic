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

async function newPage(debug, { mobile = false, hosted, name, mapId, practiceTopic } = {}) {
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
  if (mapId) entry.search = new URLSearchParams({mode:'solo', map:mapId});
  if (practiceTopic) entry.search = new URLSearchParams({mode:'practice', topic:practiceTopic});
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

async function territoryPoints(page) {
  await page.visible('#battle-map [data-you="true"]');
  return page.evaluate(async () => {
    const { MAPS } = await import('/game/history-rush/maps.mjs');
    const board = MAPS.find(map => map.name === document.querySelector('#arena-map-name').textContent);
    const map = document.querySelector('#battle-map');
    map.scrollIntoView({ block:'center' });
    const regions = new Map([...map.querySelectorAll('[data-territory]')].map(group => [group.dataset.territory, group]));
    function point(group) {
      const shape = group.querySelector('.land');
      const bounds = shape.getBBox();
      const matrix = shape.getScreenCTM();
      for (const y of [.5, .4, .6, .3, .7]) {
        for (const x of [.5, .4, .6, .3, .7]) {
          const screen = new DOMPoint(bounds.x + bounds.width * x, bounds.y + bounds.height * y).matrixTransform(matrix);
          if (document.elementFromPoint(screen.x, screen.y)?.closest('[data-territory]') === group) {
            return { x: Math.round(screen.x), y: Math.round(screen.y) };
          }
        }
      }
      return null;
    }
    for (const source of map.querySelectorAll('[data-you="true"]')) {
      const id = source.dataset.territory;
      const troops = Number(source.getAttribute('aria-label').match(/(\d+) troops/)?.[1] ?? 0);
      if (troops <= 1) continue;
      const from = point(source);
      if (!from) continue;
      for (const {from:start, to:end} of board.routes) {
        const target = regions.get(start === id ? end : end === id ? start : null);
        if (!target || target.dataset.you === 'true') continue;
        const to = point(target);
        if (!to) continue;
        const neighbors = new Set([id, ...board.routes.flatMap(route =>
          route.from === id ? [route.to] : route.to === id ? [route.from] : [])]);
        const blocked = board.barriers?.find(edge => edge.from === id || edge.to === id);
        const alternative = blocked && point(regions.get(blocked.from === id ? blocked.to : blocked.from));
        const unlinked = alternative || [...regions].filter(([key]) => !neighbors.has(key))
          .map(([, element]) => point(element)).find(Boolean);
        return { from, to, unlinked, id, troops };
      }
    }
    return null;
  });
}

async function mapGesture(page, mobile, from, to = from) {
  const drag = from !== to;
  if (mobile) {
    await page.send('Input.dispatchTouchEvent', { type:'touchStart', touchPoints:[from] });
    if (drag) await page.send('Input.dispatchTouchEvent', { type:'touchMove', touchPoints:[to] });
    await page.send('Input.dispatchTouchEvent', { type:'touchEnd', touchPoints:[] });
    return;
  }
  await page.send('Input.dispatchMouseEvent', { type:'mousePressed', ...from, button:'left', buttons:1, clickCount:1 });
  if (drag) await page.send('Input.dispatchMouseEvent', { type:'mouseMoved', ...to, button:'left', buttons:1 });
  await page.send('Input.dispatchMouseEvent', { type:'mouseReleased', ...to, button:'left', clickCount:1 });
}

async function soloAnswer(page, correct) {
  const prepared = await page.evaluate(async correct => {
    const { campaignQuestions } = await import('/game/history-rush/data/campaign-questions.mjs');
    const prompt = document.querySelector('#question-title').textContent;
    const rows = [...document.querySelectorAll('#question-choices .timeline-row')];
    const radios = [...document.querySelectorAll('#question-choices input')];
    const labelFor = input => input.closest('label').querySelector('.choice-writing').textContent;
    const choices = rows.length ? rows.map(row => row.querySelector('.timeline-item').textContent)
      : radios.map(labelFor);
    const board = document.documentElement.dataset.quizTheme;
    const question = campaignQuestions.find(item => item.board === board && item.prompt === prompt
      && item.labels.every(label => choices.includes(label)));
    if (!question) return false;
    const answers = question.correctSlots.map(slot => question.labels[slot]);
    if (rows.length) {
      if (!correct) [answers[0], answers[1]] = [answers[1], answers[0]];
      for (const [index, answer] of answers.entries()) {
        while (true) {
          const current = [...document.querySelectorAll('#question-choices .timeline-row')];
          const position = current.findIndex(row => row.querySelector('.timeline-item').textContent === answer);
          if (position <= index) break;
          current[position].querySelector('[data-direction="-1"]').click();
        }
      }
    } else {
      radios.find(input => answers.includes(labelFor(input)) === correct)?.click();
    }
    return true;
  }, correct);
  assert(prepared, 'the territory question belongs to the selected war campaign');
  await page.click('#question-submit:not(:disabled)');
  await page.visible('#question-result .recruitment-result');
}

async function phoneQuestionLayout(page, width, height) {
  await page.send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor:1, mobile:true });
  await page.wait(({ width, height }) => innerWidth === width && innerHeight === height,
    { width, height }, 'phone viewport');
  const layout = await page.evaluate(() => {
    const dialog = document.querySelector('#question-dialog');
    const bounds = dialog.getBoundingClientRect();
    const submit = document.querySelector('#question-submit');
    submit.scrollIntoView({ block:'nearest' });
    const button = submit.getBoundingClientRect();
    const hit = document.elementFromPoint(button.x + button.width / 2, button.y + button.height / 2);
    return { left:bounds.left, top:bounds.top, right:bounds.right, bottom:bounds.bottom,
      overflow:dialog.scrollWidth > dialog.clientWidth + 1, reachable:submit.contains(hit),
      choices:[...dialog.querySelectorAll('#question-choices label,.timeline-row')].length };
  });
  assert(layout.left >= -1 && layout.top >= -1 && layout.right <= width + 1 && layout.bottom <= height + 1,
    'the question dialog fits a ' + width + '×' + height + ' viewport');
  assert(!layout.overflow && layout.reachable && layout.choices >= 2, 'answers and submit stay accessible on the phone');
}

async function verifySolo(debug, mobile) {
  const mapId = mobile ? 'greco-persian-wars' : 'american-revolution';
  const page = await newPage(debug, { mobile, mapId });
  try {
    await page.visible('#solo-setup');
    const choices = await page.evaluate(() => [...document.querySelector('#solo-map').options]
      .filter(item => !item.disabled).map(option => option.value));
    assert.equal(choices[0], 'random');
    assert.deepEqual(new Set(choices.slice(1)), new Set([
      'mediterranean-crossroads', 'northern-seas', 'silk-frontier', 'andean-passes', 'valley-of-lakes',
      'american-revolution', 'greco-persian-wars'
    ]), 'the solo rotation offers all seven boards');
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
    assert.equal(await page.evaluate(() => document.querySelector('#solo-map').value), mapId,
      'the direct campaign link preselects the requested battlefield');
    await page.wait(() => document.querySelector('#preview-art').naturalWidth > 0, undefined, 'map preview art');
    await page.click('#start-solo');
    await page.visible('#arena');
    await page.visible('#battle-map [data-territory]');
    await page.visible('.battle-frame canvas');
    await page.visible('#pulse-clock');
    const stageWidth = await page.evaluate(() => document.querySelector('.battle-stage').getBoundingClientRect().width);
    await page.click('#board-zoom-in');
    await page.wait(width => document.querySelector('.battle-stage').getBoundingClientRect().width > width * 1.4,
      stageWidth, 'zoomed board');
    await page.click('#board-zoom-out');
    const namesBefore = await page.evaluate(() => document.querySelector('#board-labels').getAttribute('aria-pressed'));
    await page.click('#board-labels');
    assert.notEqual(await page.evaluate(() => document.querySelector('#battle-map').dataset.names), namesBefore);
    await page.click('#board-labels');
    const board = await page.evaluate(() => {
      const territory = document.querySelector('#battle-map [role="button"][tabindex][data-you="false"]');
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
    const gesture = await territoryPoints(page);
    assert(gesture, 'found an owned source and a linked neutral or rival holding');
    const source = '[data-territory="' + gesture.id + '"]';
    await page.visible(source + '[data-quiz-state="ready"]');
    assert(gesture.unlinked, 'found a destination with no direct march route');
    await mapGesture(page, mobile, gesture.from, gesture.unlinked);
    const afterInvalid = await page.evaluate(id => {
      const source = document.querySelector('[data-territory="' + id + '"]');
      return { troops:Number(source.getAttribute('aria-label').match(/(\d+) troops?/)?.[1]),
        questionOpen:document.querySelector('#question-dialog').open };
    }, gesture.id);
    assert.equal(afterInvalid.troops, gesture.troops, 'an unlinked destination cannot take troops from the source');
    assert.equal(afterInvalid.questionOpen, false, 'a blocked drag does not recruit');
    await mapGesture(page, mobile, gesture.from, gesture.to);
    await page.wait(id => document.querySelector('[data-territory="' + id + '"]').getAttribute('aria-label').includes('1 troops'),
      gesture.id, 'one troop left at the source');
    await page.wait(() => Boolean(document.querySelector('#battle-map [data-march]')), undefined, 'march summary');
    assert.equal(await page.evaluate(() => document.querySelector('#question-dialog').open), false);
    await mapGesture(page, mobile, gesture.from);
    await page.visible('#question-dialog[open]');
    assert.equal(await page.evaluate(() => Boolean(document.querySelector('#question-choices input:checked'))),
      false, 'opening a territory question does not select the answer underneath the pointer');
    await page.wait(() => document.querySelector('#question-meta').textContent.includes('+1 troop'), undefined, 'territory troop reward');
    if (mobile) {
      await phoneQuestionLayout(page, 320, 568);
      await phoneQuestionLayout(page, 390, 844);
    }
    await soloAnswer(page, !mobile);
    const result = await page.evaluate(() => document.querySelector('#question-result .recruitment-result').textContent);
    if (mobile) {
      assert.match(result, /20 seconds/);
      await page.visible('[data-territory="' + gesture.id + '"][data-recruiting-paused="true"]');
      await page.visible(source + '[data-quiz-state="cooldown"]');
      await page.wait(() => [...document.querySelectorAll('#battle-map .recruit-clock')]
        .some(clock => /^(?:19|20)s$/.test(clock.textContent.trim())), undefined, 'visible cooldown countdown');
    } else {
      assert.match(result, /\+1 troop/);
      await page.wait(id => document.querySelector('[data-territory="' + id + '"]').getAttribute('aria-label').includes('2 troops'),
        gesture.id, 'question reward added to source garrison');
    }
    await page.click('#close-question');
    await page.click('#pause-match');
    await page.visible('#pause-dialog');
    const clock = await page.evaluate(() => document.querySelector('#map-clock').textContent);
    await delay(1100);
    assert.equal(await page.evaluate(() => document.querySelector('#map-clock').textContent), clock);
    await page.click('#resume-match');
    await page.wait(prior => document.querySelector('#map-clock').textContent !== prior, clock, 'the resumed game clock');
    if (mobile) {
      // Advance the solo clock through the cooldown and let the real simulation render the next state.
      await page.evaluate(() => {
        const read = performance.now.bind(performance);
        Object.defineProperty(performance, 'now', { configurable:true, value:() => read() + 20_100 });
      });
      await page.visible(source + '[data-quiz-state="ready"][data-recruiting-paused="false"]');
    }
    assert.deepEqual(page.problems, []);
  } finally {
    await page.close();
  }
}

async function verifyPractice(debug) {
  for (const topic of ['American Revolution', 'Greco-Persian Wars']) {
    const linked = await newPage(debug, {practiceTopic:topic});
    try {
      await linked.visible('#practice-start:not(:disabled)');
      assert.equal(await linked.evaluate(() => document.querySelector('#practice-topic').value), topic);
      await linked.click('#practice-start');
      await linked.visible('#question-dialog[open]');
      assert.deepEqual(linked.problems, []);
    } finally {
      await linked.close();
    }
  }
  const page = await newPage(debug);
  try {
    await page.click('#open-practice');
    await page.visible('#practice-start:not(:disabled)');
    const topics = await page.evaluate(() => [...document.querySelector('#practice-topic').options].map(option => option.value));
    assert(topics.includes('American Revolution') && topics.includes('Greco-Persian Wars'));
    await page.selectIndex('#practice-topic', topics.indexOf('American Revolution'));
    await page.visible('#practice-nation-field');
    const factions = await page.evaluate(() => [...document.querySelector('#practice-nation').options].map(entry => entry.value));
    assert.equal(factions.length, 5);
    assert(factions.includes('Oneida Nation'));
    await page.selectIndex('#practice-nation', factions.indexOf('Oneida Nation'));
    await page.click('#practice-start');
    await page.visible('#question-dialog[open]');
    const fromOneida = await page.evaluate(async () => {
      const {MAP_BY_ID} = await import('/game/history-rush/maps.mjs');
      const {questionsForFaction} = await import('/game/history-rush/questions.mjs');
      const prompt = document.querySelector('#question-title').textContent;
      return questionsForFaction(MAP_BY_ID['american-revolution'], 'Oneida Nation').some(q => q.prompt === prompt);
    });
    assert(fromOneida, 'the chosen historical faction supplies the practice question');
    await page.click('#close-question');
    await page.selectIndex('#practice-nation', 0);
    await page.selectIndex('#practice-type', 2);
    await page.click('#practice-start');
    await page.visible('#question-dialog');
    await page.visible('#question-choices [data-choice-id]');
    await phoneQuestionLayout(page, 568, 320);
    await phoneQuestionLayout(page, 320, 568);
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
    const resultControls = await page.evaluate(() => {
      const button = document.querySelector('#practice-next');
      button.scrollIntoView({ block:'nearest' });
      const bounds = button.getBoundingClientRect();
      const hit = document.elementFromPoint(bounds.x + bounds.width / 2, bounds.y + bounds.height / 2);
      return { nextReachable:button.contains(hit),
        overflow:document.querySelector('#question-scroll').scrollWidth > document.querySelector('#question-scroll').clientWidth + 1 };
    });
    assert(resultControls.nextReachable && !resultControls.overflow, 'timeline results remain usable on the small phone');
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
    for (const name of ['questions.mjs', 'data/campaign-questions.mjs', 'data/american-revolution.mjs',
      'data/greco-persian-wars.mjs', 'data/frontier-studies.mjs', 'data/andean-mexican-studies.mjs']) {
      const bank = await throughHost(hosted, new URL('/game/history-rush/' + name, site), { method:'GET', headers:{} });
      assert.equal(bank.code, 404, 'the managed host keeps ' + name + ' private');
    }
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
    const capital = '#battle-map [data-you="true"][data-capital="true"]';
    await leader.visible(capital);
    await leader.evaluate(selector => {
      document.querySelector(selector).dispatchEvent(new MouseEvent('click', { bubbles:true }));
    }, capital);
    await leader.visible('#question-dialog[open]');
    assert.equal(await guest.evaluate(() => document.querySelector('#question-dialog').open), false);
    await leader.evaluate(() => document.querySelector('#question-choices input')?.click());
    await leader.click('#question-submit:not(:disabled)');
    await leader.visible('#question-result .recruitment-result');
    assert.equal(await guest.evaluate(() => document.querySelector('#question-dialog').open), false);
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
    console.log('History Rush browser smoke passed for mouse and touch recruitment and marches, timeline practice, and the managed host.');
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

