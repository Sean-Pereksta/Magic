import {text} from './map-view.mjs';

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
  let question = null;
  let order = [];
  let tapOrigin = null;
  let radioValue = null;
  let practice = false;
  let submitted = false;
  let revealed = false;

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
    const rows = question.choices.map(choice => {
      const label = element('label', undefined, 'question-choice');
      const input = element('input');
      input.type = 'radio';
      input.name = 'history-answer';
      input.value = choice.id;
      input.addEventListener('change', () => { radioValue = choice.id; refreshSubmit(); });
      label.append(input, element('span', choice.label));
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
    radioValue = null;
    tapOrigin = null;
    order = next?.choices.slice() ?? [];
    result.hidden = true;
    result.replaceChildren();
    $('practice-next').hidden = true;
    hint.hidden = true;
    hintToggle.hidden = !next?.hint;
    timer.hidden = !next?.closesAt;
    form.hidden = !next;
    if (!next) {
      dialog.close();
      return;
    }
    hint.textContent = next.hint ?? '';
    hintToggle.textContent = 'Show hint';
    text($('question-title'), next.prompt);
    text($('question-meta'), [next.regionName, next.topic, title(next.difficulty), LABELS[next.type],
      next.reward ? '+' + next.reward + (next.reward === 1 ? ' troop' : ' troops') : null].filter(Boolean).join(' · '));
    drawChoices();
  }

  function reveal(value) {
    if (!value || revealed) return;
    submitted = true;
    revealed = true;
    form.hidden = true;
    timer.hidden = true;
    result.hidden = false;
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
      result.prepend(element('p', 'Recruiting paused at ' + value.regionName + ' for 10 seconds.', 'recruitment-result'));
    }
    const links = (value.sources ?? [value.source]).map(makeSourceLink).filter(Boolean);
    for (const [index, link] of links.entries()) {
      if (index) result.append(document.createTextNode(' · '));
      result.append(link);
    }
    $('practice-next').hidden = !practice;
    if (dialog.open && practice) $('practice-next').focus();
  }

  function refresh(now) {
    if (!question?.closesAt || revealed || !dialog.open) return;
    const remaining = Math.max(0, Math.ceil((question.closesAt - now) / 1000));
    const message = remaining ? remaining + ' s to answer' : 'Answer window closed';
    text(timer, message);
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
  });
  $('close-question').addEventListener('click', () => dialog.close());
  $('practice-next').addEventListener('click', onNext);
  return {
    set, reveal, refresh,
    open() { if (question && !dialog.open) dialog.showModal(); },
    close() { dialog.close(); }
  };
}
