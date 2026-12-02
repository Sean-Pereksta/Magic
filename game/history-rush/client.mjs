import {MAPS, selectMap, selectChapter} from './maps.mjs';
import {faction, mountMap, routeBetween, text} from './map-view.mjs';
import {makeQuizView, makeSourceLink} from './quiz-view.mjs';

const $ = id => document.getElementById(id);
const screens = ['mode-menu', 'solo-setup', 'online-menu', 'online-room', 'practice-setup', 'arena'];
const params = new URLSearchParams(location.search);
const hosted = params.get('online') === '1' && params.get('hosted') === '1';
const title = value => typeof value === 'string' ? value.charAt(0).toUpperCase() + value.slice(1) : '';
const routeLabels = {road:'Road', trail:'Trail', ford:'Ford', sea:'Sea lane', river:'River route', pass:'Mountain pass', caravan:'Caravan trail', causeway:'Causeway', canoe:'Canoe route'};
const soloSeat = 'you';

let screen = 'mode-menu';
let exercise;
let solo;
let soloOptions;
let online;
let onlineAttempt = 0;
let directoryPromise;
let connection;
let room;
let receivedAt;
let view;
let map;
let chapter;
let board;
let round;
let selected;
let origin;
let sideKey;
let scoreKey;
let logKey;
let lobbyKey;
let pending = false;
let frameRequest;
let lastFrame = 0;
let lastSoloMap;
let prompt;
let reveal;
let requestPending = false;
let offlinePromise;

function el(tag, value, className) {
  const item = document.createElement(tag);
  if (value !== undefined) item.textContent = value;
  if (className) item.className = className;
  return item;
}

function status(id, message = '', error = false) {
  const item = $(id);
  text(item, message);
  item.dataset.error = error;
}

function show(next, focus = true) {
  if (screen === next) return;
  screen = next;
  for (const id of screens) $(id).hidden = id !== next;
  if (!focus) return;
  const heading = $(next).querySelector('h1');
  if (heading) {
    heading.tabIndex = -1;
    heading.focus({preventScroll:true});
  }
  window.scrollTo(0, 0);
}

function option(value, label) {
  const item = el('option', label);
  item.value = value;
  return item;
}

function optionGroup(label, options) {
  const group = el('optgroup');
  group.label = label;
  group.append(...options);
  return group;
}

function showDialog(id) {
  const dialog = $(id);
  if (!dialog.open) dialog.showModal();
}

function localBank() { return import('./questions.mjs'); }

function seed() { return globalThis.crypto.getRandomValues(new Uint32Array(1))[0]; }

function localClock() { return Math.max(0, (solo.pausedAt ?? performance.now()) - solo.startedAt); }

function clock(ms) {
  const seconds = Math.max(0, Math.ceil(ms / 1000));
  return Math.floor(seconds / 60) + ':' + String(seconds % 60).padStart(2, '0');
}

function player() { return solo ? soloSeat : room?.self?.seatId; }

function region(id) { return map?.territories.find(item => item.id === id); }

function regionName(id) { return region(id)?.name ?? 'the frontier'; }

function namedMap(id) { return MAPS.find(item => item.id === id); }

function configureMaps() {
  for (const id of ['solo-map', 'room-map']) {
    const choices = group => group.map(item => option(item.id, item.name));
    $(id).replaceChildren(option('random', 'Random map'),
      optionGroup('War campaigns', choices(MAPS.filter(item => item.isWarCampaign))),
      optionGroup('Regional boards', choices(MAPS.filter(item => !item.isWarCampaign))));
  }
  const linkedBoard = namedMap(params.get('map'));
  if (linkedBoard) $('solo-map').value = linkedBoard.id;
  const featured = MAPS[0];
  $('menu-art').style.setProperty('--hero-art', 'url("' + (featured.thumbnailUrl || featured.artUrl) + '")');
  updatePreview();
}

function updatePreview() {
  const choice = namedMap($('solo-map').value);
  const preview = choice ?? MAPS[0];
  const field = $('solo-chapter');
  field.replaceChildren(option('', 'Random chapter'), ...(choice?.chapters ?? []).map(item => option(item.id, item.name)));
  $('solo-chapter-field').hidden = !choice || choice.chapters.length < 2;
  text($('preview-title'), choice?.name ?? 'Random map');
  text($('preview-description'), choice?.description ?? 'Draw one of ' + MAPS.length + ' battlefields. Each has four playable factions and its own questions.');
  text($('preview-nations'), choice ? choice.nations.map(nation=>nation.name).join(' · ') : 'Featured board · ' + preview.name);
  const image = $('preview-art');
  const url = preview.thumbnailUrl || preview.artUrl;
  if (image.getAttribute('src') !== url) {
    image.classList.remove('preview-nudge');
    image.src = url;
    requestAnimationFrame(() => image.classList.add('preview-nudge'));
  }
}

function cacheSolo() {
  if (hosted || !('serviceWorker' in navigator) || !location.pathname.endsWith('/historyrush.html')) return;
  if (!offlinePromise) {
    offlinePromise = navigator.serviceWorker.register('./historyrush-worker.js').then(() => navigator.serviceWorker.ready).then(registration => {
      const assets = MAPS.flatMap(item => [
        item.artUrl,
        item.thumbnailUrl,
        ...item.chapters.flatMap(entry => entry.factions.map(group => group.portraitUrl))
      ]);
      assets.push(new URL('./art/menu-painting.jpg', import.meta.url).href);
      const message = {type:'history-rush-cache', assets:assets.filter(Boolean)};
      let requestedWorker;
      const prime = worker => {
        if (worker && worker !== requestedWorker) {
          requestedWorker = worker;
          worker.postMessage(message);
        }
      };
      navigator.serviceWorker.addEventListener('controllerchange', () => prime(navigator.serviceWorker.controller));
      prime(navigator.serviceWorker.controller || registration.active);
    }).catch(() => { offlinePromise = null; });
  }
}

async function startSolo(replay = false) {
  const button = $('start-solo');
  const loadScreen = screen;
  button.disabled = true;
  status('solo-status', 'Loading match…');
  try {
    if (!replay) {
      soloOptions = {
        mapId:$('solo-map').value,
        chapterId:$('solo-chapter').value,
        players:Number($('solo-bots').value) + 1,
        difficulty:$('solo-difficulty').value,
        questions:$('solo-questions').value
      };
    }
    const [engine, bank] = await Promise.all([import('./engine.mjs'), localBank()]);
    if (loadScreen !== screen) return;
    const matchSeed = seed();
    const battlefield = selectMap({mapId:soloOptions.mapId, players:soloOptions.players, seed:matchSeed, previousMapId:lastSoloMap});
    const scenario = selectChapter(battlefield, {chapterId:soloOptions.chapterId || undefined, seed:matchSeed});
    lastSoloMap = battlefield.id;
    const botNames = ['Copper Banner', 'River Guard', 'Sun Standard'];
    const seats = [{id:soloSeat, name:'You', bot:false}, ...Array.from({length:soloOptions.players - 1}, (_, index) => {
      const name = scenario.factions[index + 1]?.name ?? botNames[index];
      return {id:'bot-' + (index + 1), name, bot:true, difficulty:soloOptions.difficulty};
    })];
    solo = {
      engine, bank,
      deck:bank.createQuestionDeck({seed:matchSeed, difficulty:soloOptions.questions}),
      state:engine.createMatch({map:battlefield, chapterId:scenario.id, seats, seed:matchSeed, difficulty:soloOptions.difficulty}),
      startedAt:performance.now(),
      pausedAt:null,
      question:null
    };
    mountRound(engine.matchView(solo.state), scenario.id, 'solo-' + matchSeed);
    cacheSolo();
    status('solo-status');
  } catch (error) {
    status(replay ? 'results-status' : 'solo-status', 'Could not start Solo Arena. ' + error.message, true);
  } finally {
    button.disabled = false;
  }
}

async function enterPractice(initialTopic) {
  show('practice-setup');
  status('practice-status', 'Loading question topics…');
  try {
    const bank = await localBank();
    const summary = bank.questionBankSummary();
    const choices = topics => topics.map(topic => {
      const count = summary[topic].reviewed + summary[topic].legacy;
      return option(topic, topic + ' · ' + count.toLocaleString() + ' questions');
    });
    $('practice-topic').replaceChildren(
      optionGroup('Battlefield studies', choices(Object.values(bank.campaignTopics))),
      optionGroup('Civilizations', choices(bank.civilizationTopics)));
    if (bank.TOPICS.includes(initialTopic)) $('practice-topic').value = initialTopic;
    const syncFormats = () => {
      const campaign = MAPS.find(board => bank.campaignTopics[board.id] === $('practice-topic').value);
      const rows = campaign ? bank.questionsForFaction(campaign, $('practice-nation').value) : null;
      const types = new Set(rows?.map(question => question.type));
      const format = $('practice-type');
      for (const entry of format.options) entry.disabled = Boolean(rows && entry.value && !types.has(entry.value));
      if (format.selectedOptions[0]?.disabled) format.value = '';
    };
    const syncNations = () => {
      const campaign = MAPS.find(board => bank.campaignTopics[board.id] === $('practice-topic').value);
      $('practice-nation-field').hidden = !campaign;
      $('practice-nation').replaceChildren(option('', 'Whole campaign'), ...(campaign?.nations ?? []).map(nation => {
        const count = bank.questionsForFaction(campaign, nation.name).length;
        return option(nation.name, nation.name + ' · ' + count + ' questions');
      }));
      syncFormats();
    };
    $('practice-topic').onchange = syncNations;
    $('practice-nation').onchange = syncFormats;
    syncNations();
    $('practice-topic').disabled = false;
    $('practice-start').disabled = false;
    status('practice-status');
    cacheSolo();
  } catch {
    status('practice-status', 'Could not load the question bank.', true);
  }
}

async function beginPractice() {
  const button = $('practice-start');
  button.disabled = true;
  try {
    const bank = await localBank();
    if (screen !== 'practice-setup') return;
    const topic = $('practice-topic').value;
    const themed = MAPS.find(board => bank.campaignTopics[board.id] === topic)
      ?? MAPS.find(board => board.territories.some(holding => holding.topic === topic));
    document.documentElement.dataset.quizTheme = themed?.id ?? '';
    const difficulty = $('practice-difficulty').value;
    const type = $('practice-type').value || undefined;
    const nation = $('practice-nation').value;
    exercise = {bank, deck:bank.createQuestionDeck({seed:seed(), topics:[topic], difficulty}), topic, type, board:themed, nation};
    if (nextPractice()) quiz.open();
  } catch (error) {
    status('practice-status', 'Could not start practice. ' + error.message, true);
  } finally {
    button.disabled = false;
  }
}

function nextPractice() {
  if (!exercise) return false;
  const question = exercise.bank.drawQuestion(exercise.deck, exercise);
  if (!question) {
    quiz.close();
    status('practice-status', 'You reached the end of this selection. Choose Start practice to play it again.');
    return false;
  }
  status('practice-status');
  exercise.question = question;
  quiz.set(exercise.bank.publicQuestion(question, {includeHint:true}), {practice:true, force:true});
  return true;
}

function showQuestion(question) {
  const same = prompt?.id === question.id && prompt?.closesAt === question.closesAt;
  if (!same) {
    prompt = question;
    reveal = null;
    quiz.set({...question, regionName:regionName(question.regionId)}, {force:true, submitted:question.answered});
  }
}

function showAnswer(answer) {
  if (!answer || answer.questionId !== prompt?.id || reveal) return;
  reveal = answer;
  quiz.reveal({...answer, regionName:regionName(answer.regionId)});
}

function expireSoloQuestion(now) {
  const active = solo.question;
  if (!active || now < active.closesAt) return;
  solo.question = null;
  showAnswer({...solo.bank.gradeQuestion(active.full, null), correct:null, regionId:active.regionId, questionId:active.full.id});
}

async function openTerritoryQuestion(id) {
  if (!player() || view?.phase !== 'playing' || requestPending) return;
  const stamp = round;
  let question;
  if (solo) {
    solo.engine.advanceMatch(solo.state, Math.floor(localClock()));
    view = solo.engine.matchView(solo.state);
    expireSoloQuestion(view.now);
    const available = solo.engine.territoryQuizAvailability(solo.state, soloSeat, id);
    if (!available.ok) {
      status('battle-notice', available.error, true);
      renderArena(view.now);
      return;
    }
    if (solo.question?.regionId === id) {
      question = prompt;
    } else {
      const full = solo.bank.drawTerritoryQuestion(solo.deck, map, id);
      if (!full) {
        status('battle-notice', 'This question pool is complete.', true);
        return;
      }
      const closesAt = Math.min(view.endsAt, view.now + (full.type === 'timeline' ? 24_000 : 18_000));
      solo.question = {full, regionId:id, closesAt};
      question = {...solo.bank.publicQuestion(full, {includeHint:true}), regionId:id,
        reward:solo.engine.territoryQuestionReward(full), closesAt:solo.question.closesAt};
    }
  } else if (online) {
    requestPending = true;
    const result = await online.command('request-question', {regionId:id});
    if (stamp !== round || screen !== 'arena') return;
    requestPending = false;
    if (!result.ok) {
      status('battle-notice', result.error || 'Could not open a question for this holding.', true);
      return;
    }
    question = result.question;
  }
  if (!question || stamp !== round || view?.phase !== 'playing') return;
  status('battle-notice');
  showQuestion(question);
  quiz.open();
  quiz.refresh(nowForView());
}

const quiz = makeQuizView({
  async onSubmit(question, response) {
    if (screen === 'practice-setup' && exercise?.question?.id === question.id) {
      quiz.reveal(exercise.bank.gradeQuestion(exercise.question, response));
      return {ok:true};
    }
    const active = solo?.question;
    if (active?.full.id === question.id && active.regionId === question.regionId) {
      solo.engine.advanceMatch(solo.state, Math.floor(localClock()));
      view = solo.engine.matchView(solo.state);
      expireSoloQuestion(view.now);
      if (!solo.question) return {ok:false, error:'This answer window has closed.'};
      const grade = solo.bank.gradeQuestion(active.full, response);
      const outcome = solo.engine.resolveTerritoryQuiz(solo.state, soloSeat, active.regionId, {...active.full, correct:grade.correct});
      if (!outcome.ok) return outcome;
      solo.question = null;
      view = solo.engine.matchView(solo.state);
      showAnswer({...grade, ...outcome, regionId:active.regionId, questionId:question.id});
      renderArena(view.now);
      return {ok:true};
    }
    if (online && prompt?.id === question.id) {
      const stamp = round;
      const result = await online.command('answer', {questionId:question.id, response});
      if (result.ok && stamp === round && screen === 'arena') showAnswer(result.reveal);
      return result;
    }
    return {ok:false, error:'This answer window has closed.'};
  },
  onNext:nextPractice
});

function factionCard(name, detail, crest = '◆', tone, portrait) {
  const card = el('div', undefined, 'faction-card');
  if (tone) card.style.setProperty('--team', tone);
  const emblem = el('span', undefined, 'faction-avatar');
  emblem.setAttribute('aria-hidden', 'true');
  emblem.append(el('span', Array.from(crest).length > 2 ? name.split(/\s+/).slice(0,2).map(word=>word[0]).join('') : crest));
  if (portrait) {
    const image = el('img');
    image.alt = '';
    image.loading = 'lazy';
    image.addEventListener('error', () => image.remove(), {once:true});
    image.src = portrait;
    emblem.append(image);
  }
  const info = el('div');
  info.append(el('strong', name), el('small', detail));
  card.append(emblem, info);
  return card;
}

function mountRound(state, chapterId, stamp) {
  const nextMap = namedMap(state.mapId);
  if (!nextMap) {
    status(solo ? 'solo-status' : 'room-status', 'This match map could not be loaded.', true);
    return false;
  }
  map = nextMap;
  document.documentElement.dataset.quizTheme = map.id;
  chapter = selectChapter(map, {chapterId, seed:state.seed});
  view = state;
  round = stamp;
  const seat = state.seats.find(item => item.id === player());
  origin = seat?.capital ?? null;
  selected = origin ?? map.territories[0].id;
  sideKey = scoreKey = logKey = null;
  prompt = reveal = null;
  requestPending = false;
  quiz.set(null, {force:true});
  $('results-dialog').close();
  $('pause-dialog').close();

  board?.destroy();
  board = mountMap($('battle-map'), map, {
    onTap:activateTerritory,
    onDrag:sendTerritoryMarch,
    canDrag:id => Boolean(player() && view?.phase === 'playing' && view.territories[id]?.owner === player() && !view.contests[id])
  });
  $('territory-select').replaceChildren(option('', 'Select a territory'), ...map.territories.map(item => option(item.id, item.name)));
  $('territory-select').value = selected;
  text($('arena-mode'), solo ? 'Solo Arena' : 'Online Conquest');
  text($('arena-map-name'), map.name);
  text($('arena-chapter'), [chapter?.name, chapter?.era].filter(Boolean).join(' · '));
  const cards = (chapter?.factions ?? []).map(team => factionCard(team.name, team.caption, team.crest, team.colors?.[0], team.portraitUrl));
  const link = makeSourceLink(chapter?.sourceUrl ? {title:'Historical source', url:chapter.sourceUrl} : chapter?.source);
  const background = chapter?.summary ? [el('p', chapter.summary, 'muted')] : [];
  $('historical-factions').replaceChildren(...background, ...cards, ...(link ? [link] : []));
  $('chapter-panel').hidden = !cards.length;

  status('arena-status');
  status('battle-notice');
  show('arena');
  if (player()) {
    document.documentElement.dataset.catnmicePlaying = 'true';
    window.dispatchEvent(new Event('catnmice-game-started'));
  }
  schedule();
  return true;
}

function factionName(id) { return view.seats.find(seat => seat.id === id)?.name ?? 'Neutral'; }

function activateTerritory(id) {
  if (!player() || view?.territories[id]?.owner !== player()) {
    selectTerritory(id);
    return;
  }
  origin = id;
  selectTerritory(id);
  void openTerritoryQuestion(id);
}

function sendTerritoryMarch(from, to) {
  if (!to || !routeBetween(map, from, to)) {
    const barrier = map.barriers.find(edge => (edge.from === from && edge.to === to) || (edge.to === from && edge.from === to));
    status('battle-notice', barrier
      ? 'A ' + barrier.kind + ' blocks the way to ' + regionName(to) + '. Follow a marked route around it.'
      : 'Drop on a neighboring territory linked by a march route.', true);
    return;
  }
  origin = from;
  selectTerritory(to, false);
  void act('march', {from, to});
}

function selectTerritory(id, allowOriginChange = true) {
  if (!id || !view?.territories[id]) return;
  const seatId = player();
  if (allowOriginChange && seatId && view.territories[id].owner === seatId &&
    (!origin || id === selected || !routeBetween(map, origin, id) || view.territories[origin]?.troops < 2)) origin = id;
  if (id !== selected) $('march-amount').value = '1';
  selected = id;
  $('territory-select').value = id;
  sideKey = null;
  renderArena(nowForView());
}

async function act(kind, payload = {}) {
  const seatId = player();
  if (!seatId || !view || view.phase !== 'playing' || pending) return;
  let result;
  if (solo) {
    const methods = {
      march:solo.engine.sendMarch,
      order:solo.engine.submitOrder,
      'cancel-order':solo.engine.cancelOrder,
      token:solo.engine.spendToken,
      'relocate-capital':(state, id, action) => solo.engine.relocateCapital(state, id, action.target)
    };
    result = methods[kind](solo.state, seatId, payload);
    view = solo.engine.matchView(solo.state);
  } else if (online) {
    pending = true;
    renderArena(nowForView());
    try { result = await online.command(kind, payload); }
    finally { pending = false; }
  }
  const messages = {march:'Troops dispatched.', order:'March queued for the next reinforcement pulse.', 'cancel-order':'March order canceled.', token:'Command token spent.', 'relocate-capital':'Capital relocated.'};
  status('battle-notice', result?.ok ? messages[kind] : result?.error || 'The order could not be completed.', !result?.ok);
  if (view) renderArena(nowForView());
}

function renderScores() {
  const key = JSON.stringify(view.seats.map(seat => [seat.id, seat.name, seat.bot, view.score[seat.id]?.land, player()]));
  if (scoreKey === key) return;
  scoreKey = key;
  $('faction-scores').replaceChildren(...view.seats.map(seat => {
    const {tone, crest, historical} = faction(view.seats, seat.id, chapter);
    const card = el('div', undefined, 'score-card');
    card.dataset.you = player() === seat.id;
    card.style.setProperty('--team', tone);
    const label = historical?.name ?? seat.name;
    const commander = seat.bot ? 'Bot' : player() === seat.id ? 'You' : seat.name;
    const count = view.score[seat.id]?.land ?? 0;
    card.setAttribute('aria-label', label + ', ' + commander + ', ' + count + ' territories');
    const symbol = el('span', crest, 'crest');
    symbol.setAttribute('aria-hidden','true');
    const identity=el('span', undefined, 'score-identity');
    identity.append(el('strong', label, 'score-name'), el('small', commander));
    card.append(symbol, identity, el('span', count, 'score-land'));
    return card;
  }));
}

function renderTerritory(now) {
  if (origin && view.territories[origin]?.owner !== player()) origin = null;
  const selection = region(selected);
  if (!selection) return;
  const target = view.territories[selected];
  const contest = view.contests[selected];
  const seatId = player();
  const seat = view.seats.find(candidate => candidate.id === seatId);
  const route = routeBetween(map, origin, selected);
  const source = view.territories[origin];
  const active = Boolean(seat && !seat.eliminated && view.phase === 'playing');
  const incoming = view.marches.filter(march => march.to === selected);
  const queued = view.orders[seatId];
  const hasMarch = active && Boolean(route && source?.owner === seatId && !view.contests[origin] && source.troops > 1);
  const blockedSeconds = Math.max(0, Math.ceil(((target.recruitmentBlockedUntil ?? 0) - now) / 1000));
  const canRelocate = active && !seat.capital && typeof seat.relocateAt === 'number' && now >= seat.relocateAt && target.owner === seatId && !contest;
  const key = JSON.stringify([selected,origin,seatId,seat?.token,seat?.capital,target,source?.troops,contest,queued,incoming,
    view.phase,pending,canRelocate,blockedSeconds,view.seats.map(item => item.name),Math.floor(now / 1000)]);
  if (sideKey === key) return;
  sideKey = key;
  text($('territory-name'), selection.name);
  text($('territory-kind'), [selection.area, title(selection.terrain)].filter(Boolean).join(' · '));
  const details = [target.owner ? factionName(target.owner) : 'Neutral', target.troops + ' / ' + target.garrisonCap + ' garrison'];
  if (target.owner) details.push(target.supplied ? 'Supplied' : 'Supply cut');
  if (blockedSeconds) details.push('Recruiting paused · ' + blockedSeconds + ' s');
  if (contest) details.push(contest.claimAt ? 'Claim in ' + clock(contest.claimAt - now) : contest.resolveAt ? 'In combat' : 'Stalemate · reinforce to break the tie');
  else if (!blockedSeconds && view.phase === 'playing') {
    if (target.supplied && target.troops < target.naturalRecruitmentCap) {
      details.push('Reinforcement in ' + clock(view.nextPulseAt - now));
    } else if (active && target.owner === seatId && target.troops >= target.naturalRecruitmentCap && target.troops < target.garrisonCap) {
      details.push('Answer a question to recruit');
    }
  }
  text($('territory-details'), details.join(' · '));
  const barriers = map.barriers.filter(edge=>edge.from===selected || edge.to===selected);
  const barrierNote = $('territory-barriers');
  barrierNote.hidden = !barriers.length;
  if (barriers.length) text(barrierNote,'Blocked approaches · ' + barriers.map(edge=>regionName(edge.from===selected ? edge.to : edge.from) + ' (' + edge.kind + ')').join(', '));

  const lineup = new Map();
  if (target.owner) lineup.set(target.owner, (contest ? 'Holding title' : 'Garrison') + ' · ' + target.troops);
  for (const [id, count] of Object.entries(contest?.forces ?? {})) {
    if (count > 0) lineup.set(id, (contest.claimant === id ? 'Claiming' : 'Contesting') + ' · ' + count + ' troops');
  }
  for (const move of incoming) {
    const leg = move.troops + ' incoming · ' + clock(move.arrivesAt - now);
    lineup.set(move.seatId, lineup.has(move.seatId) ? lineup.get(move.seatId) + ' · ' + leg : leg);
  }
  const list = $('regional-factions');
  const lineupKey = JSON.stringify([selected, ...lineup, ...view.seats.map(item => item.name)]);
  if (list.dataset.lineup !== lineupKey) {
    list.dataset.lineup = lineupKey;
    list.replaceChildren(...Array.from(lineup, ([id, detail]) => {
      const {seat:participant, historical, tone, crest} = faction(view.seats, id, chapter);
      return factionCard(participant?.name ?? 'Faction', detail, historical?.crest ?? crest, tone, historical?.portraitUrl);
    }));
  }
  $('march-panel').hidden = !hasMarch;
  if (hasMarch) {
    const amount = $('march-amount');
    amount.max = source.troops - 1;
    if (Number(amount.value) > Number(amount.max)) amount.value = amount.max;
    text($('march-count'), amount.value);
    text($('march-route'), regionName(origin) + ' → ' + selection.name + ' · ' + (routeLabels[route.kind] ?? 'Route') + ' · ' + route.seconds + ' s');
    text($('queue-march'), queued ? 'Replace order' : 'Queue march');
    $('queue-march').disabled = pending;
  }
  $('queued-panel').hidden = !queued || !active;
  if (queued) text($('queued-detail'), queued.troops + ' queued · ' + regionName(queued.from) + ' → ' + regionName(queued.to));
  $('cancel-order').disabled = pending;
  $('capital-panel').hidden = !canRelocate;
  $('relocate-capital').disabled = pending;
  $('token-panel').hidden = !active || !seat?.token;
  const canHastenOrder = queued && !queued.hastened && (queued.from === selected || queued.to === selected);
  const canHastenMarch = incoming.some(march => march.seatId === seatId && !march.hastened && march.arrivesAt - now > 1000);
  const available = {
    draft:!blockedSeconds && target.owner === seatId && target.supplied && target.troops < target.naturalRecruitmentCap,
    hasten:canHastenOrder || canHastenMarch,
    brace:target.owner === seatId && !contest && !target.braceUntil
  };
  for (const button of $('token-panel').querySelectorAll('[data-token]')) {
    button.disabled = pending || !available[button.dataset.token];
  }
}

function eventText(event) {
  if (event.text) return event.text;
  const name = factionName(event.seatId ?? event.owner ?? event.playerId);
  const place = regionName(event.territoryId ?? event.regionId ?? event.target ?? event.to);
  switch (event.type) {
    case 'captured': return name + ' captured ' + place + '.';
    case 'capital-lost': return name + ' lost its capital at ' + place + '.';
    case 'capital': return name + ' relocated its capital to ' + place + '.';
    case 'battle': return 'Battle at ' + place + '.';
    case 'claiming': return name + ' is claiming ' + place + '.';
    case 'defended': return name + ' defended ' + place + '.';
    case 'marched': return name + ' marched toward ' + place + '.';
    case 'quiz-recruited': return name + ' recruited ' + event.troops + (event.troops === 1 ? ' troop at ' : ' troops at ') + place + '.';
    case 'quiz-cooldown': return 'Recruiting paused at ' + place + '.';
    case 'eliminated': return name + ' was eliminated.';
    case 'order-canceled': return name + ' could not march toward ' + place + '.';
    default: return '';
  }
}

function renderLog() {
  const logs = view.events.slice(-26).reverse().map(eventText).filter(Boolean).slice(0, 9);
  const key = JSON.stringify(logs);
  if (logKey === key) return;
  logKey = key;
  $('battle-log').replaceChildren(...(logs.length ? logs : ['No battles yet.']).map(item => el('li', item)));
}

function nowForView() {
  if (!view || solo || view.phase !== 'playing') return view?.now ?? 0;
  return Math.min(view.endsAt, view.now + Math.min(1800, performance.now() - receivedAt));
}

function renderArena(now) {
  if (!view || !board || screen !== 'arena') return;
  text($('map-clock'), clock(view.endsAt - now));
  text($('pulse-clock'), view.phase === 'finished' ? '—' : clock(view.nextPulseAt - now));
  renderTerritory(now);
  board.draw(view, {selected, origin, seatId:player(), now});
  renderScores();
  renderLog();
  quiz.refresh(now);
  if (view.phase === 'finished' && $('results-dialog').dataset.round !== round) finishRound();
}

function finishRound() {
  const modal = $('results-dialog');
  modal.dataset.round = round;
  quiz.close();
  $('pause-dialog').close();
  const winner = view.seats.find(seat => seat.id === view.winner);
  text($('results-title'), winner ? winner.id === player() ? 'Victory' : winner.name + ' wins' : 'Draw');
  const ordered = [...view.seats].sort((a,b) => (view.score[b.id]?.land ?? 0) - (view.score[a.id]?.land ?? 0) ||
    (view.score[b.id]?.territorySeconds ?? 0) - (view.score[a.id]?.territorySeconds ?? 0));
  $('results-standings').replaceChildren(...ordered.map(item => {
    const record = view.score[item.id];
    return el('li', item.name + ' · ' + (record?.land ?? 0) + ' territories · ' + Math.round(record?.territorySeconds ?? 0) + ' territory-seconds');
  }));
  $('rematch').hidden = !solo && !room?.self?.isHost;
  text($('return-after-match'), solo ? 'Main menu' : 'Leave room');
  status('results-status');
  showDialog('results-dialog');
}

function schedule() {
  if (!frameRequest) frameRequest = requestAnimationFrame(frame);
}

function frame(now) {
  frameRequest = null;
  if (screen !== 'arena' || !view) return;
  if (view.phase !== 'finished') schedule();
  if (now - lastFrame < 50 && view.phase !== 'finished') return;
  lastFrame = now;
  if (solo && solo.pausedAt === null && view.phase === 'playing') {
    solo.engine.advanceMatch(solo.state, Math.floor(localClock()));
    view = solo.engine.matchView(solo.state);
    expireSoloQuestion(view.now);
  }
  renderArena(nowForView());
}

function syncLobby(data) {
  const {settings, self} = data;
  const members = data.members ?? [];
  const host = Boolean(self?.isHost && settings && data.phase === 'waiting');
  const present = members.filter(member => member.connected && !member.spectating).length;
  text($('room-title'), data.roomName ?? 'Online Conquest');
  $('room-fields').hidden = !host;
  $('room-start').hidden = !host;
  $('room-start').disabled = !settings?.fillBots && present < 2;
  if (settings) {
    for (const [id, value] of [['room-map',settings.mapId], ['room-capacity',settings.capacity],
      ['room-questions',settings.difficulty], ['room-bot-difficulty',settings.botDifficulty]]) {
      if (value !== undefined && $(id).value !== String(value)) $(id).value = value;
    }
    $('room-bots').checked = Boolean(settings.fillBots);
  }
  const key = JSON.stringify(members);
  if (lobbyKey !== key) {
    lobbyKey = key;
    $('room-members').replaceChildren(...members.map(member => {
      const item = el('li');
      item.append(el('strong', member.name + (member.id === self?.memberId ? ' · You' : '')));
      item.append(el('span', member.connected ? member.spectating ? 'Watching' : 'Ready' : 'Reconnecting'));
      return item;
    }));
  }
  if (connection !== 'connected') return;
  status('room-status', host ? !settings.fillBots && present < 2 ? 'Waiting for at least two players.' : '' : 'Waiting for the host to start.');
}

function acceptRoom(data) {
  if (!data) return;
  const wasPlaying = Boolean(player());
  room = data;
  if (!data.match || !['playing', 'finished'].includes(data.phase)) {
    if (screen !== 'online-room') {
      quiz.close();
      $('results-dialog').close();
      $('pause-dialog').close();
      show('online-room');
    }
    syncLobby(data);
    return;
  }
  const key = 'online-' + (data.matchId ?? data.round ?? data.roundId ?? data.match.seed ?? data.mapId);
  receivedAt = performance.now();
  if (key !== round || screen !== 'arena') {
    if (!mountRound(data.match, data.chapterId ?? data.match.chapterId, key)) return;
  }
  view = data.match;
  if (!wasPlaying && player()) {
    const capital = view.seats.find(active => active.id === player())?.capital;
    if (capital) selectTerritory(capital);
  }
  if (data.question && !prompt) showQuestion(data.question);
  showAnswer(data.reveal);
  if (connection === 'connected') status('arena-status', player() ? '' : data.self?.queued ? 'Spectating · queued for a seat' : 'Spectating');
  renderArena(nowForView());
  schedule();
}

function showConnection(type, message) {
  connection = type;
  const labels = {
    connecting:'Connecting to the lobby…',
    connected:'',
    reconnecting:'Connection interrupted. Rejoining…',
    disconnected:'Could not connect to the managed lobby.'
  };
  status(screen === 'arena' ? 'arena-status' : 'room-status', message || labels[type], ['reconnecting','disconnected'].includes(type));
  $('room-reconnect').hidden = type !== 'disconnected';
}

async function startOnline() {
  const attempt = ++onlineAttempt;
  if (online) await online.close();
  solo = room = view = lobbyKey = null;
  $('room-members').replaceChildren();
  $('room-start').hidden = true;
  $('room-fields').hidden = true;
  show('online-room');
  showConnection('connecting');
  try {
    const {connectOnline} = await import('./online-client.mjs');
    if (onlineAttempt !== attempt) return;
    const name = params.get('name') || params.get('username') || (() => {
      try { return sessionStorage.getItem('catnmice-multiplayer-name'); } catch { return null; }
    })();
    online = connectOnline({
      name:name || '',
      onSnapshot:data => { if (onlineAttempt === attempt) acceptRoom(data); },
      onConnection:(type, message) => { if (onlineAttempt === attempt) showConnection(type, message); }
    });
    await online.ready;
  } catch (error) {
    if (onlineAttempt === attempt) showConnection('disconnected', 'Could not open the lobby. ' + error.message);
  }
}

async function roomCommand(type, payload = {}) {
  if (!online) return;
  const result = await online.command(type, payload);
  if (!result.ok) status(type === 'rematch' ? 'results-status' : 'room-status', result.error || 'The room could not make this change.', true);
}

function directory() {
  if (window.CatnmiceServers) return Promise.resolve(window.CatnmiceServers);
  if (!directoryPromise) {
    const urls = [...new Set([new URL('../shared/managed-servers.js', location.href).href, new URL('/shared/managed-servers.js', location.href).href])];
    directoryPromise = (async () => {
      for (const url of urls) {
        const loaded = await new Promise(resolve => {
          const script = el('script');
          script.src = url;
          script.addEventListener('load', () => resolve(Boolean(window.CatnmiceServers)), {once:true});
          script.addEventListener('error', () => { script.remove(); resolve(false); }, {once:true});
          document.head.append(script);
        });
        if (loaded) return window.CatnmiceServers;
      }
      throw new Error('The managed lobby list is unavailable.');
    })().catch(error => { directoryPromise = null; throw error; });
  }
  return directoryPromise;
}

async function browse(live) {
  status('online-status', 'Loading managed lobbies…');
  try {
    const list = await directory();
    if (screen !== 'online-menu') return;
    list.open('historyrush', {live});
    status('online-status');
  } catch {
    status('online-status', 'Could not open the lobby list. Try again or open Live Lobbies from the Arcade.', true);
  }
}

function backToMenu() {
  onlineAttempt += 1;
  const controller = online;
  online = null;
  void controller?.command('leave').finally(() => controller.close());
  if (hosted) {
    location.assign('https://catnmice.com/game/historyrush.html');
    return;
  }
  quiz.set(null, {force:true});
  $('results-dialog').close();
  $('pause-dialog').close();
  board?.destroy();
  board = null;
  requestPending = false;
  solo = exercise = view = room = prompt = reveal = null;
  show('mode-menu');
}

function setPause() {
  if (solo && solo.pausedAt === null && view?.phase === 'playing') solo.pausedAt = performance.now();
  text($('pause-message'), solo ? 'Solo Arena is paused.' : 'The online match continues while this menu is open.');
  showDialog('pause-dialog');
}

function releasePause() {
  if (!solo || solo.pausedAt === null) return;
  solo.startedAt += performance.now() - solo.pausedAt;
  solo.pausedAt = null;
  schedule();
}

for (const exit of document.querySelectorAll('[data-menu]')) exit.addEventListener('click', backToMenu);
$('open-solo').addEventListener('click', () => { show('solo-setup'); cacheSolo(); });
$('open-online').addEventListener('click', () => show('online-menu'));
$('open-practice').addEventListener('click', () => void enterPractice());
$('open-help').addEventListener('click', () => showDialog('help-dialog'));
$('pause-help').addEventListener('click', () => showDialog('help-dialog'));
$('close-help').addEventListener('click', () => $('help-dialog').close());
$('solo-map').addEventListener('change', updatePreview);
$('solo-form').addEventListener('submit', event => { event.preventDefault(); void startSolo(); });
$('practice-form').addEventListener('submit', event => { event.preventDefault(); void beginPractice(); });
$('online-lobbies').addEventListener('click', () => void browse(false));
$('live-join').addEventListener('click', () => void browse(true));
$('room-reconnect').addEventListener('click', () => void startOnline());
$('room-start').addEventListener('click', () => void roomCommand('start'));
$('room-fields').addEventListener('submit', event => event.preventDefault());
for (const [id, key, read] of [
  ['room-map','mapId',input => input.value],
  ['room-capacity','capacity',input => Number(input.value)],
  ['room-questions','difficulty',input => input.value],
  ['room-bots','fillBots',input => input.checked],
  ['room-bot-difficulty','botDifficulty',input => input.value]
]) $(id).addEventListener('change', event => void roomCommand('configure', {[key]:read(event.currentTarget)}));
$('territory-select').addEventListener('change', event => selectTerritory(event.target.value));
$('march-amount').addEventListener('input', event => text($('march-count'), event.target.value));
$('queue-march').addEventListener('click', () => void act('order', {from:origin, to:selected, troops:Number($('march-amount').value)}));
$('cancel-order').addEventListener('click', () => void act('cancel-order'));
$('relocate-capital').addEventListener('click', () => void act('relocate-capital', {target:selected}));
for (const button of $('token-panel').querySelectorAll('[data-token]')) {
  button.addEventListener('click', () => void act('token', {kind:button.dataset.token, target:selected}));
}
$('pause-match').addEventListener('click', setPause);
$('pause-dialog').addEventListener('close', releasePause);
$('resume-match').addEventListener('click', () => $('pause-dialog').close());
$('leave-match').addEventListener('click', backToMenu);
$('return-after-match').addEventListener('click', backToMenu);
$('review-map').addEventListener('click', () => $('results-dialog').close());
$('rematch').addEventListener('click', () => void (solo ? startSolo(true) : roomCommand('rematch')));

configureMaps();
if (hosted) {
  for (const id of screens) $(id).hidden = id !== 'online-room';
  screen = 'online-room';
  void startOnline();
} else if (params.get('gameId')) {
  show('online-menu', false);
  status('online-status', 'History Rush now uses managed lobbies. Browse lobbies or enter your room code to join.');
} else if (params.get('mode') === 'solo') show('solo-setup', false);
else if (params.get('mode') === 'practice') void enterPractice(params.get('topic'));
else if (params.get('online') === '1' || params.get('mode') === 'multi') show('online-menu', false);
else $('mode-menu').hidden = false;

