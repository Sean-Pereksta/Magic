import { newQuestions } from './data/new-questions.mjs';
import { legacyQuestions } from './data/legacy-questions.mjs';

export const TOPICS = Object.freeze([
  'Rome', 'Greece', 'Macedonia', 'Ancient China', 'Ancient Inca', 'Ancient Aztec',
  'Ancient Egypt', 'Ancient Mali', 'Sumer', 'Persia', 'Assyria', 'Scandinavia'
]);

export const questionTypes = Object.freeze(['choice', 'timeline', 'map', 'era']);
const tiers = ['starter', 'standard', 'challenge'];
const mixedTiers = ['starter', 'starter', 'standard', 'starter', 'standard', 'starter', 'challenge', 'starter'];
const historicSource = Object.freeze({
  title: 'Original History Rush question bank',
  url: 'https://github.com/Sean-Pereksta/Magic/blob/f33f421edf5591344a40efdf66ecc5dd60525ae9/game/historyrush.html#L1599'
});

const questionsByTopic = Object.fromEntries(TOPICS.map(topic => [topic, {
  modern: newQuestions[topic],
  legacy: legacyQuestions[topic].map(([prompt, answer, wrong, difficulty], index) => ({
    id: `legacy:${TOPICS.indexOf(topic)}:${index}`,
    factIds: [`legacy:${TOPICS.indexOf(topic)}:${index}`], topic, type: 'choice',
    prompt, labels: [answer, ...wrong], correctSlots: [0], difficulty, source: historicSource,
    sources: [historicSource], explanation: `The original question bank gives ${answer} as the answer.`
  }))
}]));

function seededRandom(seed) {
  let state = 2166136261;
  for (const character of String(seed)) {
    state = Math.imul(state ^ character.codePointAt(0), 16777619);
  }
  return () => {
    state = (state + 0x6D2B79F5) | 0;
    let value = Math.imul(state ^ (state >>> 15), state | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

function shuffle(values, random) {
  const shuffled = values.slice();
  for (let index = shuffled.length - 1; index > 0; index--) {
    const swap = Math.floor(random() * (index + 1));
    [shuffled[index], shuffled[swap]] = [shuffled[swap], shuffled[index]];
  }
  return shuffled;
}

export function createQuestionDeck({seed = 0, topics = TOPICS, difficulty = 'mixed', includeLegacy = true} = {}) {
  const requested = typeof topics === 'string' ? [topics] : topics;
  const validTopics = [...new Set(requested.filter(topic => TOPICS.includes(topic)))];
  return {
    topics: validTopics.length ? validTopics : TOPICS,
    difficulty: tiers.includes(difficulty) ? difficulty : 'mixed',
    includeLegacy, random: seededRandom(seed),
    seen: new Set(), facts: new Set(), recentFacts: [],
    draws: 0
  };
}

export function drawQuestion(deck, {topic, difficulty, type} = {}) {
  const topics = topic ? [topic].filter(candidate => TOPICS.includes(candidate)) : deck.topics;
  const groups = topics.map(candidate => questionsByTopic[candidate]);
  const candidates = groups.flatMap(group => deck.includeLegacy ? [...group.modern, ...group.legacy] : group.modern)
    .filter(question => !type || question.type === type)
    .filter(question => !deck.seen.has(question.id));
  const tier = tiers.includes(difficulty) ? difficulty : deck.difficulty === 'mixed'
    ? mixedTiers[deck.draws % mixedTiers.length] : deck.difficulty;
  const targetTier = candidates.filter(question => question.difficulty === tier);
  const avoidRepeatedFacts = pool => pool.filter(question => question.factIds.every(fact => !deck.facts.has(fact)));
  const avoidRecentFacts = pool => pool.filter(question => question.factIds.every(fact => !deck.recentFacts.includes(fact)));
  const pool = (targetTier.length ? targetTier : candidates);
  const fresh = avoidRepeatedFacts(pool);
  const recent = avoidRecentFacts(pool);
  const eligible = fresh.length ? fresh : recent.length ? recent : pool;
  if (!eligible.length) return null;

  const reviewed = eligible.filter(question => !question.id.startsWith('legacy:'));
  const options = reviewed.length && (!deck.includeLegacy || deck.draws % 7 !== 6) ? reviewed : eligible;
  const selected = options[Math.floor(deck.random() * options.length)];
  const choices = shuffle(selected.labels.map((label, slot) => ({id: String(slot), label})), deck.random)
    .map((choice, index) => ({...choice, id: String.fromCharCode(97 + index), slot: Number(choice.id)}));
  const answerIds = selected.correctSlots.map(slot => choices.find(choice => choice.slot === slot).id);
  deck.seen.add(selected.id);
  selected.factIds.forEach(fact => deck.facts.add(fact));
  deck.recentFacts = [...deck.recentFacts, ...selected.factIds].slice(-18);
  deck.draws++;
  return {...selected, answerIds, choices: choices.map(({id, label}) => ({id, label}))};
}

export function publicQuestion(question, {includeHint = false} = {}) {
  if (!question) return null;
  const {id, topic, type, difficulty, prompt, choices, hint} = question;
  return {id, topic, type, difficulty, prompt, choices: choices.map(({id, label}) => ({id, label})),
    ...(includeHint && hint ? {hint} : {})};
}

export function gradeQuestion(question, response) {
  if (!question) return null;
  const actual = Array.isArray(response) ? response : [response];
  const correct = actual.length === question.answerIds.length
    && question.answerIds.every((answer, index) => actual[index] === answer);
  const separator = question.type === 'timeline' ? ' → ' : '';
  return {
    correct,
    answer: question.correctSlots.map(slot => question.labels[slot]).join(separator),
    explanation: question.explanation,
    source: question.source,
    sources: question.sources
  };
}

export function questionBankSummary() {
  return Object.fromEntries(TOPICS.map(topic => {
    const group = questionsByTopic[topic];
    const rows = group.modern;
    return [topic, {
      reviewed: rows.length,
      legacy: group.legacy.length,
      types: Object.fromEntries(questionTypes.map(type => [type, rows.filter(row => row.type === type).length])),
      tiers: Object.fromEntries(tiers.map(tier => [tier, rows.filter(row => row.difficulty === tier).length]))
    }];
  }));
}
