import test from 'node:test';
import assert from 'node:assert/strict';
import { civilizationTopics, questionTypes, createQuestionDeck, drawQuestion, drawTerritoryQuestion, publicQuestion, gradeQuestion, questionBankSummary } from '../questions.mjs';
import { campaignQuestions, campaignTopics } from '../data/campaign-questions.mjs';
import { MAPS } from '../maps.mjs';

test('all twelve modern topic decks have at least 115 sourced questions and every format', () => {
  const summary = questionBankSummary();
  assert.equal(civilizationTopics.length, 12);
  for (const topic of civilizationTopics) {
    assert.ok(summary[topic].reviewed >= 115, topic);
    assert.ok(summary[topic].types.timeline >= 27, topic);
    for (const type of questionTypes) {
      assert.ok(summary[topic].types[type] > 0, `${topic}: ${type}`);
    }
    const deck = createQuestionDeck({ seed: 'quality', topics: [topic], includeLegacy: false });
    const ids = new Set();
    for (let index = 0; index < summary[topic].reviewed; index++) {
      const question = drawQuestion(deck, {topic});
      assert.ok(question, topic);
      assert.ok(!ids.has(question.id), question.id);
      ids.add(question.id);
      assert.equal(question.topic, topic);
      assert.equal(question.labels.length, new Set(question.labels).size, question.id);
      assert.match(question.source.url, /^https:\/\//, question.id);
      assert.ok(question.sources.every(source => source.title && source.url.startsWith('https://')), question.id);
      assert.ok(question.explanation, question.id);
      assert.deepEqual(Object.keys(publicQuestion(question)).sort(),
        ['choices', 'difficulty', 'id', 'prompt', 'topic', 'type'], question.id);
      const response = question.type === 'timeline' ? question.answerIds : question.answerIds[0];
      assert.equal(gradeQuestion(question, response).correct, true, question.id);
      assert.equal(gradeQuestion(question, 'invalid').correct, false, question.id);
      if (question.type === 'timeline') {
        assert.equal(gradeQuestion(question, [...question.answerIds].reverse()).correct, false, question.id);
      }
    }
    assert.equal(drawQuestion(deck, {topic}), null);
  }
});

test('equal match seeds produce the same question and choice order', () => {
  const first = createQuestionDeck({seed: 'parity'});
  const second = createQuestionDeck({seed: 'parity'});
  for (let index = 0; index < 50; index++) {
    assert.deepEqual(drawQuestion(first), drawQuestion(second));
  }
});

test('the optional hint stays local and never includes solution metadata', () => {
  const deck = createQuestionDeck({seed: 'timeline', topics: ['Rome']});
  const question = drawQuestion(deck, {type: 'timeline'});
  assert.ok(publicQuestion(question, {includeHint: true}).hint);
  assert.equal(publicQuestion(question).hint, undefined);
  assert.deepEqual(Object.keys(publicQuestion(question).choices[0]).sort(), ['id', 'label']);
});

test('the seven campaigns add a thousand distinct, playable questions across their factions', () => {
  const normalize = value => value.toLowerCase().normalize('NFKC').replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
  assert.ok(campaignQuestions.length >= 1000);
  assert.equal(new Set(campaignQuestions.map(q => q.id)).size, campaignQuestions.length);
  assert.equal(new Set(campaignQuestions.map(q => normalize(q.prompt))).size, campaignQuestions.length);
  const summary = questionBankSummary();
  for (const board of MAPS) {
    const rows = campaignQuestions.filter(q => q.board === board.id);
    assert.ok(rows.length >= (board.isWarCampaign ? 250 : 100), board.id);
    const topic = campaignTopics[board.id];
    assert.equal(summary[topic].reviewed, rows.length);
    assert.deepEqual(new Set(rows.map(q => q.type)), new Set(questionTypes), topic);
    assert.deepEqual(new Set(rows.map(q => q.difficulty)), new Set(['starter', 'standard', 'challenge']), topic);
    const coveredNations = new Set();
    const territories = new Map(board.territories.map(region => [region.name, region]));
    for (const q of rows) {
      assert.equal(q.topic, topic);
      assert.ok(q.explanation && q.source.title && /^https:\/\//.test(q.source.url), q.id);
      assert.ok(q.labels.every(label => typeof label === 'string' && label.trim()), q.id);
      assert.equal(new Set(q.labels.map(normalize)).size, q.labels.length, q.prompt);
      if (q.type === 'timeline') {
        assert.ok(q.labels.length >= 3 && q.labels.length <= 5, q.id);
        assert.deepEqual(q.correctSlots, q.labels.map((_, i) => i));
      } else assert.equal(q.labels.length, 4, q.prompt);
      if (q.nation) {
        assert.ok(board.nations.some(n => n.name === q.nation), q.nation);
        coveredNations.add(q.nation);
      }
      for (const place of q.places ?? []) {
        assert.ok(territories.has(place), place);
        coveredNations.add(territories.get(place).nation);
      }
    }
    assert.equal(coveredNations.size, 4, board.id);
    if (board.isWarCampaign) {
      const places = new Set(rows.flatMap(question => question.places ?? []));
      for (const name of territories.keys()) assert.ok(places.has(name), `${board.name}: ${name} lacks a local question`);
    }
    const practice = createQuestionDeck({topics: [topic], seed: 'practice'});
    const seen = new Set();
    for (let i = 0; i < rows.length; i++) {
      const question = drawQuestion(practice, {topic});
      assert.ok(!seen.has(question.id));
      seen.add(question.id);
      assert.ok(gradeQuestion(question, question.answerIds).correct);
    }
    assert.equal(drawQuestion(practice, {topic}), null);
  }
});

test('holding questions follow the territory and its historical faction', () => {
  for (const board of MAPS) {
    for (const region of board.territories) {
      const deck = createQuestionDeck({seed: board.id + region.id});
      let sawCampaign = false;
      for (let i = 0; i < 10; i++) {
        const q = drawTerritoryQuestion(deck, board, region.id);
        assert.ok(q, region.name);
        if (q.board) {
          sawCampaign = true;
          assert.equal(q.board, board.id);
          if (q.places?.length || q.nation) {
            assert.ok(q.places?.includes(region.name) || q.nation === region.nation, q.prompt);
          }
        } else {
          assert.equal(board.isWarCampaign, false);
          assert.equal(q.topic, region.topic);
        }
      }
      assert.ok(sawCampaign, region.name);
    }
  }
});

test('faction practice selects only the nation and its historical sites', () => {
  for (const board of MAPS) {
    for (const nation of board.nations.map(entry => entry.name)) {
      const deck = createQuestionDeck({seed: nation});
      const topic = campaignTopics[board.id];
      const places = new Set(board.territories.filter(region => region.nation === nation).map(region => region.name));
      const first = drawQuestion(deck, {board, topic, nation});
      assert.ok(first, board.name + '/' + nation);
      assert.ok(first.nation === nation || first.places?.some(place => places.has(place)));
    }
  }
});

