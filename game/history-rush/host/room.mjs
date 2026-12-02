import { randomBytes, randomInt, randomUUID } from 'node:crypto';
import {
  advanceMatch, cancelOrder, createMatch, grantToken, matchView, relocateCapital,
  setSeatBot, spendToken, submitOrder
} from '../engine.mjs';
import { MAP_BY_ID, selectChapter, selectMap } from '../maps.mjs';
import { createQuestionDeck, drawQuestion, gradeQuestion, publicQuestion } from '../questions.mjs';

const reconnectMs = 45_000;
const connectionMs = 12_000;
const queueLimit = 12;
const maxMembers = 4 + queueLimit;
const lateJoinMs = 120_000;
const matchMs = 900_000;
const firstQuestionMs = 25_000;
const questionIntervalMs = 45_000;
const lobbyRevealMs = 16_000;
const tierNames = ['mixed', 'starter', 'standard', 'challenge'];
const botDifficultyNames = ['starter', 'standard', 'veteran'];
const questionTypeOrder = ['choice', 'timeline', 'choice', 'era', 'map'];
const mixedDifficultyOrder = ['starter', 'starter', 'starter', 'standard', 'starter', 'challenge', 'standard'];
const defaultSettings = Object.freeze({
  mapId: 'random', capacity: 4, difficulty: 'mixed', fillBots: true, botDifficulty: 'standard'
});
const seats = ['faction-1', 'faction-2', 'faction-3', 'faction-4'];
const botNames = ['The Laurel Guard', 'The Bronze Standard', 'The River Wardens', 'The Golden Company'];
const botAccuracy = Object.freeze({ starter: 0.42, standard: 0.67, veteran: 0.84 });

const ok = extra => ({ ok: true, ...extra });
const error = (message, status = 400) => ({ ok: false, error: message, status });

function safeName(input, fallback, max) {
  return typeof input === 'string'
    ? input.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, max) || fallback
    : fallback;
}

function isMapId(value) {
  return value === 'random' || (typeof value === 'string' && Object.hasOwn(MAP_BY_ID, value));
}

function shuffleChoices(question, seed, seatId) {
  const choices = question.choices.slice();
  let state = seed >>> 0;
  for (const char of seatId) state = (Math.imul(state, 33) ^ char.charCodeAt(0)) >>> 0;
  for (let index = choices.length - 1; index > 0; index--) {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    const swap = Math.floor(state / (2 ** 32) * (index + 1));
    [choices[index], choices[swap]] = [choices[swap], choices[index]];
  }
  return { ...question, choices };
}

function randomFraction(seed, wave, index) {
  let value = (seed + Math.imul(wave + 1, 0x9e3779b9) + Math.imul(index + 1, 0x6c8e9cf5)) >>> 0;
  value = Math.imul(value ^ (value >>> 16), 0x21f0aaad);
  value = Math.imul(value ^ (value >>> 15), 0x735a2d97);
  return ((value ^ (value >>> 15)) >>> 0) / (2 ** 32);
}

export function createRoom({
  name, clock = () => performance.now(), seedSource = () => randomInt(2 ** 32), onIdle = () => {}
} = {}) {
  const roomName = safeName(name, 'History Rush', 40);
  const participants = new Map();
  const listeners = new Set();
  let settings = { ...defaultSettings };
  let leader = null;
  let lastActiveAt = null;
  let revision = 0;
  let round = 0;
  let stage = 'waiting';
  let map, chapter, match, seed, deck;
  let matchStartedAt = 0;
  let nextQuestionAt = firstQuestionMs;
  let nextBotTakeoverAt = Infinity;
  let waveNumber = 0;
  let wave = null;
  let recentReveal = null;
  let disposed = false;
  let idleCalled = false;

  function changed() {
    revision++;
    for (const notify of [...listeners]) notify();
  }

  function connected(member, at) {
    return at - member.lastSeenAt < connectionMs;
  }

  function queue() {
    return [...participants.values()].filter(member => !member.seatId && !member.awaitingBot);
  }

  function nonPlayerCount() {
    return [...participants.values()].filter(member => !member.seatId).length;
  }

  function emptySeats() {
    const occupied = new Set([...participants.values()].map(member => member.seatId));
    return seats.slice(0, settings.capacity).filter(seatId => !occupied.has(seatId));
  }

  function updateLeader(at) {
    if (leader && participants.has(leader)) return;
    leader = [...participants.values()].find(member => member.seatId && connected(member, at))?.token
      ?? [...participants.values()].find(member => connected(member, at))?.token ?? null;
  }

  function touch(member, at) {
    if (!connected(member, at)) member.announcedConnected = true;
    member.lastSeenAt = at;
    lastActiveAt = at;
  }

  function waitingFill(at) {
    const available = emptySeats();
    for (const member of participants.values()) {
      if (member.seatId || !connected(member, at) || !available.length) continue;
      member.seatId = available.shift();
      member.awaitingBot = false;
    }
  }

  function release(member, at) {
    participants.delete(member.token);
    if (stage === 'playing' && member.seatId) {
      setSeatBot(match, member.seatId, true, botNames[seats.indexOf(member.seatId)]);
    }
    if (leader === member.token) leader = null;
    if (stage === 'waiting') waitingFill(at);
    updateLeader(at);
  }

  function updateParticipants(at) {
    let dirty = false;
    for (const member of participants.values()) {
      const current = connected(member, at);
      if (member.announcedConnected !== current) {
        member.announcedConnected = current;
        dirty = true;
      }
      if (at - member.lastSeenAt >= reconnectMs) {
        release(member, at);
        dirty = true;
      }
    }
    if (!participants.size && lastActiveAt !== null && at - lastActiveAt >= reconnectMs && !idleCalled) {
      idleCalled = true;
      onIdle();
    }
    if (dirty) changed();
  }

  function snapshot(member, at = clock()) {
    const queueIndex = queue().indexOf(member);
    const publicPrompt = wave && member.seatId && wave.members.get(member.id);
    const reveal = recentReveal && match.now < recentReveal.until && member.seatId
      ? recentReveal.members.get(member.id) ?? null : null;
    const visibleMatch = match ? matchView(match) : null;
    if (visibleMatch) {
      const myOrder = member.seatId && visibleMatch.orders[member.seatId];
      visibleMatch.orders = myOrder ? { [member.seatId]: myOrder } : {};
    }
    return {
      revision, phase: stage, round, roomName,
      settings: { ...settings },
      mapId: map?.id ?? null,
      chapterId: chapter?.id ?? null,
      members: [...participants.values()].map(item => ({
        id: item.id, name: item.name, connected: connected(item, at), seatId: item.seatId
      })),
      self: {
        memberId: member.id, seatId: member.seatId, isHost: member.token === leader,
        spectating: !member.seatId, queued: queueIndex < 0 ? null : queueIndex + 1,
        awaitingBot: member.awaitingBot
      },
      match: visibleMatch,
      question: publicPrompt ? {
        ...publicPrompt.prompt, closesAt: wave.closesAt, regionId: publicPrompt.regionId,
        submitted: publicPrompt.response !== undefined
      } : null,
      reveal
    };
  }

  function chapterQuestion() {
    const level = settings.difficulty === 'mixed'
      ? waveNumber < 4 ? 'starter' : mixedDifficultyOrder[(waveNumber - 4) % mixedDifficultyOrder.length]
      : settings.difficulty;
    const type = questionTypeOrder[waveNumber % questionTypeOrder.length];
    return drawQuestion(deck, { topic: chapter.questionTopic, difficulty: level, type })
      ?? drawQuestion(deck, { topic: chapter.questionTopic, difficulty: level })
      ?? drawQuestion(deck, { topic: chapter.questionTopic });
  }

  function openQuestion(at) {
    const entry = chapterQuestion();
    waveNumber++;
    if (!entry) return;
    const deadline = Math.min(match.endsAt, at + (entry.type === 'timeline' ? 24_000 : 18_000));
    if (deadline - at < 8_000) return;
    const question = publicQuestion(entry);
    const members = new Map();
    const present = matchView(match).seats;
    for (const member of participants.values()) {
      if (!member.seatId || present.find(seat => seat.id === member.seatId)?.eliminated) continue;
      members.set(member.id, {
        prompt: shuffleChoices(question, seed + waveNumber, member.seatId),
        regionId: member.frontier, response: undefined
      });
    }
    wave = { entry, closesAt: deadline, members };
  }

  function closeQuestion(at) {
    const reveal = new Map();
    for (const member of participants.values()) {
      const submission = wave.members.get(member.id);
      if (!submission || !member.seatId) continue;
      const graded = gradeQuestion(wave.entry, submission.response ?? null);
      if (graded.correct) grantToken(match, member.seatId);
      reveal.set(member.id, {
        ...graded, correct: submission.response === undefined ? null : graded.correct,
        questionId: wave.entry.id
      });
    }
    const matchSeats = matchView(match).seats;
    for (const [index, seat] of matchSeats.entries()) {
      if (!seat.bot || seat.eliminated) continue;
      const adjustment = wave.entry.difficulty === 'challenge' ? -0.18 : wave.entry.difficulty === 'starter' ? 0.08 : 0;
      if (randomFraction(seed, waveNumber, index) < botAccuracy[settings.botDifficulty] + adjustment) {
        grantToken(match, seat.id);
      }
    }
    recentReveal = { members: reveal, until: at + lobbyRevealMs };
    wave = null;
  }

  function assignBotSeats(at) {
    const available = matchView(match).seats.filter(seat => seat.bot && !seat.eliminated);
    for (const member of participants.values()) {
      if (!member.awaitingBot) continue;
      member.awaitingBot = false;
      if (!connected(member, at)) continue;
      const bot = available.shift();
      if (!bot) continue;
      member.seatId = bot.id;
      setSeatBot(match, bot.id, false, member.name);
    }
    nextBotTakeoverAt = Infinity;
  }

  function runMatch(at) {
    const target = Math.min(match.endsAt, Math.max(0, Math.floor(at - matchStartedAt)));
    const previous = matchView(match);
    let published = false;
    for (;;) {
      const deadline = wave?.closesAt ?? Infinity;
      const next = Math.min(nextQuestionAt, nextBotTakeoverAt, deadline);
      if (next > target) break;
      const end = next === match.endsAt;
      if (end && deadline === next) closeQuestion(next);
      advanceMatch(match, next);
      if (end || match.phase === 'finished') break;
      if (deadline === next) closeQuestion(next);
      if (nextQuestionAt === next) {
        nextQuestionAt += questionIntervalMs;
        openQuestion(next);
      }
      if (nextBotTakeoverAt === next) assignBotSeats(at);
      published = true;
    }
    advanceMatch(match, target);
    if (match.phase === 'finished') {
      stage = 'finished';
      wave = null;
      for (const member of participants.values()) member.awaitingBot = false;
      published = true;
    }
    const current = matchView(match);
    const lastEvent = view => view.events.at(-1);
    if (published || previous.marches.length !== current.marches.length ||
        previous.nextPulseAt !== current.nextPulseAt ||
        JSON.stringify(lastEvent(previous)) !== JSON.stringify(lastEvent(current))) changed();
  }

  function advance(at = clock()) {
    if (disposed) return;
    updateParticipants(at);
    if (stage === 'playing') runMatch(at);
  }

  function getStatus(at = clock()) {
    const players = [...participants.values()].filter(member => member.seatId && connected(member, at)).length;
    return {
      phase: stage, players, capacity: match?.seats.length ?? settings.capacity,
      queued: queue().length,
      joinable: !disposed && !idleCalled && (stage === 'waiting' && emptySeats().length > 0 || nonPlayerCount() < queueLimit)
    };
  }

  function authenticate(token, at) {
    const member = typeof token === 'string' ? participants.get(token) : null;
    if (!member) return null;
    const wasConnected = connected(member, at);
    touch(member, at);
    if (!wasConnected) changed();
    return member;
  }

  function join({ token, name } = {}, at = clock()) {
    advance(at);
    if (disposed || idleCalled) return error('This lobby has closed.', 410);
    const prior = authenticate(token, at);
    if (prior) return ok({ token: prior.token, snapshot: snapshot(prior, at) });
    const member = {
      id: randomUUID(), token: randomBytes(24).toString('hex'),
      name: safeName(name, 'Commander', 24), seatId: null, awaitingBot: false,
      lastSeenAt: at, announcedConnected: true, frontier: null,
      commandWindow: at, requests: 0
    };
    if (stage === 'waiting') member.seatId = emptySeats()[0] ?? null;
    if (stage === 'playing' && match.now < lateJoinMs) {
      const openings = matchView(match).seats.filter(seat => seat.bot && !seat.eliminated).length;
      const pending = [...participants.values()].filter(item => item.awaitingBot).length;
      member.awaitingBot = openings > pending;
    }
    if ((!member.seatId && nonPlayerCount() >= queueLimit) || participants.size >= maxMembers) {
      return error('The room and spectator queue are full.', 409);
    }
    participants.set(member.token, member);
    if (member.awaitingBot) nextBotTakeoverAt = match.nextPulseAt;
    touch(member, at);
    updateLeader(at);
    changed();
    return ok({ token: member.token, snapshot: snapshot(member, at) });
  }

  function configure(payload, at) {
    const next = { ...settings };
    if (payload.mapId !== undefined) {
      if (!isMapId(payload.mapId)) return error('Choose an available map or Random Map.');
      next.mapId = payload.mapId;
    }
    if (payload.capacity !== undefined) {
      const humans = [...participants.values()].filter(member => member.seatId).length;
      if (!Number.isInteger(payload.capacity) || payload.capacity < 2 || payload.capacity > 4 || payload.capacity < humans) {
        return error('Choose two to four seats and keep a seat for everyone in the room.');
      }
      next.capacity = payload.capacity;
    }
    if (payload.difficulty !== undefined) {
      if (!tierNames.includes(payload.difficulty)) return error('Choose an available question difficulty.');
      next.difficulty = payload.difficulty;
    }
    if (payload.botDifficulty !== undefined) {
      if (!botDifficultyNames.includes(payload.botDifficulty)) return error('Choose an available bot difficulty.');
      next.botDifficulty = payload.botDifficulty;
    }
    if (payload.fillBots !== undefined) {
      if (typeof payload.fillBots !== 'boolean') return error('Choose whether bots should fill empty seats.');
      next.fillBots = payload.fillBots;
    }
    settings = next;
    const assigned = [...participants.values()].filter(member => member.seatId);
    assigned.forEach((member, index) => { member.seatId = seats[index]; });
    waitingFill(at);
    changed();
    return ok();
  }

  function start(at) {
    const assigned = [...participants.values()].filter(member => member.seatId);
    const count = settings.fillBots ? settings.capacity : assigned.length;
    if (count < 2) return error('Invite a second player or enable bot fill.');
    const candidates = assigned.map((member, index) => {
      member.seatId = seats[index];
      member.frontier = null;
      return { id: member.seatId, name: member.name, bot: false };
    });
    for (let index = candidates.length; index < count; index++) {
      candidates.push({ id: seats[index], name: botNames[index], bot: true, difficulty: settings.botDifficulty });
    }
    seed = seedSource();
    map = selectMap({ mapId: settings.mapId, players: count, seed, previousMapId: map?.id });
    chapter = selectChapter(map, { seed: seed + round });
    match = createMatch({
      map, seats: candidates, seed, chapterId: chapter.id, durationMs: matchMs,
      difficulty: settings.botDifficulty, autoBotQuiz: false
    });
    deck = createQuestionDeck({ seed, topics: [chapter.questionTopic], difficulty: settings.difficulty });
    round++;
    matchStartedAt = at;
    nextQuestionAt = firstQuestionMs;
    nextBotTakeoverAt = Infinity;
    waveNumber = 0;
    wave = recentReveal = null;
    stage = 'playing';
    changed();
    return ok();
  }

  function rematch(at) {
    stage = 'waiting';
    match = wave = recentReveal = null;
    for (const member of participants.values()) {
      member.frontier = null;
      member.awaitingBot = false;
    }
    waitingFill(at);
    changed();
    return ok();
  }

  function evaluateAction(member, type, payload) {
    if (type === 'order') return submitOrder(match, member.seatId, payload);
    if (type === 'cancel-order') return cancelOrder(match, member.seatId);
    if (type === 'token') return spendToken(match, member.seatId, payload);
    if (type === 'relocate-capital') return relocateCapital(match, member.seatId, payload.target);
    if (type === 'frontier') {
      if (typeof payload.regionId !== 'string' || !Object.hasOwn(matchView(match).territories, payload.regionId)) {
        return error('Select a territory on the map.');
      }
      member.frontier = payload.regionId;
      return ok();
    }
    if (type === 'answer') {
      const submission = wave?.members.get(member.id);
      if (!submission || payload.questionId !== wave.entry.id || submission.response !== undefined) {
        return error('This question is closed or has already been answered.', 409);
      }
      const choices = submission.prompt.choices.map(choice => choice.id);
      const answer = payload.response;
      const valid = submission.prompt.type === 'timeline'
        ? Array.isArray(answer) && answer.length === choices.length && new Set(answer).size === answer.length &&
          answer.every(entry => choices.includes(entry))
        : typeof answer === 'string' && choices.includes(answer);
      if (!valid) return error('Submit one valid answer for this question.');
      submission.response = answer;
      return ok();
    }
    return error('Unknown match command.');
  }

  function command(member, type, payload, at = clock()) {
    if (at - member.commandWindow >= 1000) {
      member.commandWindow = at;
      member.requests = 0;
    }
    if (++member.requests > 20) return error('Try that again in a moment.', 429);
    if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return error('Expected a command object.');
    if (type === 'leave') {
      release(member, at);
      changed();
      return ok();
    }
    if (type === 'configure' || type === 'start' || type === 'rematch') {
      if (leader !== member.token) return error('Only the lobby host can do this.', 403);
      if (type === 'rematch') return stage === 'finished' ? rematch(at) : error('Finish the match first.', 409);
      if (stage !== 'waiting') return error('The match has already started.', 409);
      return type === 'start' ? start(at) : configure(payload, at);
    }
    if (!member.seatId || stage !== 'playing') return error('An active player seat is required.', 409);
    const result = evaluateAction(member, type, payload);
    if (result.ok) changed();
    return result;
  }

  function subscribe(listener) {
    listeners.add(listener);
    return () => listeners.delete(listener);
  }

  function close() {
    disposed = true;
    listeners.clear();
    participants.clear();
  }

  return { advance, authenticate, snapshot, join, command, getStatus, subscribe, close };
}
