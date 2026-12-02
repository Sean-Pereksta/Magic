import {text} from './map-view.mjs';
import {QUIZ_RECRUITMENT_BLOCK_MS} from './engine.mjs';

const LABELS = {choice:'Multiple choice', timeline:'Timeline', map:'Map and landmark', era:'Date window'};
const title = value => typeof value === 'string' ? value.charAt(0).toUpperCase() + value.slice(1) : '';

function element(tag, value, className) {
  const node = document.createElement(tag);
  if (value !== undefined) node.textContent = value;
  if (className) node.className = className;
  return node;
}

export function makeSourceLink(source) {
  if (!source?.url) return null;
  try {
    const url = new URL(source.url);
    if (!['https:', 'http:'].includes(url.protocol)) return null;
    const link = element('a', source.title || 'Source');
    link.href = url.href;
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
    return link;
  } catch {
    return null;
  }
}

export function makeQuizView({onSubmit, onNext}) {
  const $ = id => document.getElementById(id);
  const dialog = $('question-dialog');
  const form = $('question-form');
  const choices = $('question-choices');
  const result = $('question-result');
  const timer = $('question-timer');
  const submit = $('question-submit');
  const hint = $('question-hint');
  const hintToggle = $('question-hint-toggle');
  const scroll = $('question-scroll');
  const directions = $('timeline-directions');
  const finish = $('question-finish');
  let question = null;
  let order = [];
  let tapOrigin = null;
  let radioValue = null;
  let practice = false;
  let submitted = false;
  let revealed = false;
  let recruitmentBlockedUntil = null;

  function refreshSubmit() {
    submit.disabled = !question || submitted || (question.type !== 'timeline' && radioValue === null);
    for (const control of choices.querySelectorAll('input, button')) {
      control.disabled = submitted || control.hasAttribute('data-unavailable');
    }
  }

  function drawTimeline(focusId) {
    const fragment = document.createDocumentFragment();
    for (const [index, item] of order.entries()) {
      const row = element('div', undefined, 'timeline-row');
      row.dataset.choiceId = item.id;
      const indexLabel = element('span', index + 1, 'timeline-number');
      const card = element('button', item.label, 'timeline-item');
      card.type = 'button';
      card.dataset.choice = item.id;
      card.setAttribute('aria-pressed', tapOrigin === index);
      card.addEventListener('click', () => {
        if (tapOrigin === null) tapOrigin = index;
        else {
          const [moving] = order.splice(tapOrigin, 1);
          order.splice(index, 0, moving);
          tapOrigin = null;
        }
        drawTimeline(item.id);
      });
      const controls = [-1, 1].map(direction => {
        const button = element('button', direction === -1 ? '↑' : '↓', 'timeline-move');
        button.type = 'button';
        button.dataset.direction = String(direction);
        button.setAttribute('aria-label', 'Move ' + item.label + (direction === -1 ? ' earlier' : ' later'));
        if (!order[index + direction]) button.dataset.unavailable = '';
        button.addEventListener('click', () => {
          const [moving] = order.splice(index, 1);
          order.splice(index + direction, 0, moving);
          tapOrigin = null;
          drawTimeline(item.id);
        });
        return button;
      });
      row.append(indexLabel, card, ...controls);
      fragment.append(row);
    }
    choices.replaceChildren(fragment);
    refreshSubmit();
    if (focusId !== undefined) Array.from(choices.querySelectorAll('[data-choice]')).find(button => button.dataset.choice === focusId)?.focus();
  }

  function drawChoices() {
    if (question.type === 'timeline') {
      drawTimeline();
      return;
    }
    const rows = question.choices.map((choice, index) => {
      const label = element('label', undefined, 'question-choice');
      const input = element('input');
      input.type = 'radio';
      input.name = 'history-answer';
      input.value = choice.id;
      input.addEventListener('change', () => { radioValue = choice.id; refreshSubmit(); });
      const letter = String.fromCharCode(65 + index);
      const token = element('span', letter, 'choice-letter');
      token.setAttribute('aria-hidden', 'true');
      input.setAttribute('aria-keyshortcuts', letter);
      label.append(input, token, element('span', choice.label, 'choice-writing'));
      return label;
    });
    choices.replaceChildren(...rows);
    refreshSubmit();
  }

  function set(next, options = {}) {
    if (next?.id === question?.id && !options.force && practice === Boolean(options.practice)) return;
    question = next;
    practice = Boolean(options.practice);
    submitted = Boolean(options.submitted);
    revealed = false;
    recruitmentBlockedUntil = null;
    radioValue = null;
    tapOrigin = null;
    order = next?.choices.slice() ?? [];
    result.hidden = true;
    result.replaceChildren();
    $('practice-next').hidden = true;
    finish.hidden = true;
    hint.hidden = true;
    hintToggle.setAttribute('aria-expanded', 'false');
    hintToggle.hidden = !next?.hint;
    timer.hidden = !next?.closesAt;
    timer.textContent = '';
    timer.removeAttribute('data-ending');
    timer.removeAttribute('aria-label');
    timer.removeAttribute('title');
    form.hidden = !next;
    submit.hidden = !next;
    if (!next) {
      dialog.close();
      return;
    }
    hint.textContent = next.hint ?? '';
    hintToggle.textContent = 'Show hint';
    text($('question-format'), LABELS[next.type] ?? 'History question');
    text($('question-place'), next.regionName || next.topic || 'Question practice');
    text($('question-title'), next.prompt);
    text($('question-meta'), [next.regionName && next.topic !== next.regionName ? next.topic : null, title(next.difficulty),
      next.reward ? '+' + next.reward + (next.reward === 1 ? ' troop' : ' troops') : null].filter(Boolean).join(' · '));
    directions.hidden = next.type !== 'timeline';
    if (directions.hidden) choices.removeAttribute('aria-describedby');
    else choices.setAttribute('aria-describedby','timeline-directions');
    drawChoices();
    scroll.scrollTop = 0;
    if (dialog.open) $('question-title').focus({preventScroll:true});
  }

  function reveal(value) {
    if (!value || revealed) return;
    submitted = true;
    revealed = true;
    form.hidden = true;
    submit.hidden = true;
    hintToggle.hidden = true;
    timer.hidden = true;
    result.hidden = false;
    result.dataset.outcome = value.correct === true ? 'correct' : value.correct === false ? 'incorrect' : 'revealed';
    result.replaceChildren(
      element('strong', value.correct ? 'Correct' : value.correct === false ? 'Incorrect' : 'Answer revealed'),
      element('p', value.answer),
      element('p', value.explanation)
    );
    if (value.troopsAdded !== undefined && value.correct) {
      const added = value.troopsAdded;
      const message = added ? '+' + added + (added === 1 ? ' troop at ' : ' troops at ') + value.regionName + '.'
        : value.regionName + ' has a full garrison.';
      result.prepend(element('p', message, 'recruitment-result'));
    } else if (value.recruitmentBlockedUntil) {
      const seconds = QUIZ_RECRUITMENT_BLOCK_MS / 1000;
      recruitmentBlockedUntil = value.recruitmentBlockedUntil;
      result.prepend(element('p', 'Recruiting paused at ' + value.regionName + ' for ' + seconds + ' seconds.', 'recruitment-result'));
      timer.hidden = false;
      timer.dataset.ending = 'true';
      timer.title = 'Time until recruiting resumes';
      text(timer, seconds + 's cooldown');
    }
    const links = (value.sources ?? [value.source]).map(makeSourceLink).filter(Boolean);
    for (const [index, link] of links.entries()) {
      if (index) result.append(document.createTextNode(' · '));
      result.append(link);
    }
    $('practice-next').hidden = !practice;
    finish.hidden = practice;
    scroll.scrollTop = 0;
    if (dialog.open) (practice ? $('practice-next') : finish).focus({preventScroll:true});
  }

  function refresh(now) {
    if (recruitmentBlockedUntil && dialog.open) {
      const seconds = Math.max(0, Math.ceil((recruitmentBlockedUntil - now) / 1000));
      text(timer, seconds ? seconds + 's cooldown' : 'Ready');
      timer.dataset.ending = String(Boolean(seconds));
      return;
    }
    if (!question?.closesAt || revealed || !dialog.open) return;
    const remaining = Math.max(0, Math.ceil((question.closesAt - now) / 1000));
    const message = remaining ? remaining + 's left' : 'Time up';
    text(timer, message);
    timer.dataset.ending = String(remaining <= 5);
    if (!remaining && !submitted) {
      submitted = true;
      refreshSubmit();
    }
  }

  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (submitted || !question || submit.disabled) return;
    const activeId = question.id;
    submitted = true;
    refreshSubmit();
    const response = question.type === 'timeline' ? order.map(item => item.id) : radioValue;
    try {
      const outcome = await onSubmit(question, response);
      if (activeId !== question?.id || revealed) return;
      if (outcome?.ok === false) {
        submitted = false;
        result.hidden = false;
        result.replaceChildren(element('strong', outcome.error || 'Answer could not be submitted. Try again.'));
        refreshSubmit();
      }
    } catch {
      if (activeId !== question?.id) return;
      submitted = false;
      result.hidden = false;
      result.replaceChildren(element('strong', 'Answer could not be submitted. Try again.'));
      refreshSubmit();
    }
  });
  hintToggle.addEventListener('click', () => {
    hint.hidden = !hint.hidden;
    hintToggle.textContent = hint.hidden ? 'Show hint' : 'Hide hint';
    hintToggle.setAttribute('aria-expanded', String(!hint.hidden));
    if (!hint.hidden) hint.scrollIntoView({block:'nearest'});
  });
  $('close-question').addEventListener('click', () => dialog.close());
  finish.addEventListener('click', () => dialog.close());
  dialog.addEventListener('keydown', event => {
    if (submitted || question?.type === 'timeline' || event.repeat || event.altKey || event.ctrlKey || event.metaKey) return;
    if (!/^[a-d]$/i.test(event.key)) return;
    const radios = choices.querySelectorAll('input[type="radio"]');
    const radio = radios[event.key.toLowerCase().charCodeAt(0) - 97];
    if (radio && !radio.disabled) {
      event.preventDefault();
      radio.focus();
      radio.click();
    }
  });
  $('practice-next').addEventListener('click', onNext);
  return {
    set, reveal, refresh,
    open() {
      if (!question || dialog.open) return;
      dialog.showModal();
      if (!revealed) $('question-title').focus({preventScroll:true});
    },
    close() { dialog.close(); }
  };
}
