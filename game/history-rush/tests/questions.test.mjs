import test from 'node:test';
import assert from 'node:assert/strict';
import { TOPICS, questionTypes, createQuestionDeck, drawQuestion, publicQuestion, gradeQuestion, questionBankSummary } from '../questions.mjs';

test('all twelve modern topic decks have at least 115 sourced questions and every format', () => {
  const summary = questionBankSummary();
  assert.equal(TOPICS.length, 12);
  for (const topic of TOPICS) {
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
