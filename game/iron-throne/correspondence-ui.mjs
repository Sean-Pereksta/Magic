import { portraitStyle } from './court-portraits.mjs';
import { displayArtURL } from './asset-manifest.mjs';
import { createTradeCard, tradeForFormal, tradeForProposal } from './trade-card.mjs';
// Presentation only. The original proposal nodes and their delegated handlers
// remain authoritative. This module never evaluates, submits or ratifies a deal.
const tradeHooks = new WeakMap();
const refreshers = new WeakMap();

// The menu and correspondence entry points load independently. Either one
// may be first, including when resuming an online campaign.
export function configureTradeCards(doc, hooks) {
  tradeHooks.set(doc, hooks);
  refreshers.get(doc)?.();
}

export function houseFromLabel(label, houses) {
  const name = String(label || '').replace(/^YOU\s*·\s*/i, '').trim().toLowerCase();
  return houses.find(h => h.id === name || h.name.toLowerCase() === name) || null;
}

export function installCorrespondence(doc, { portraits = {}, houses = [] } = {}) {
  const dialog = doc.getElementById('diplomacy');
  if (!dialog || dialog.dataset.correspondenceReady) return;
  const get = id => doc.getElementById(id);
  const messages = get('messages'), proposals = get('proposals');
  const desk = dialog.querySelector('.treaty-desk'), conversation = dialog.querySelector('.conversation');
  if (!messages || !proposals || !desk || !conversation) return;
  dialog.dataset.correspondenceReady = 'true';
  const win = doc.defaultView;
  const make = (tag, cls, text) => {
    const node = doc.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const button = (label, cls = '') => {
    const node = make('button', cls, label); node.type = 'button'; return node;
  };
  const scroll = make('div', 'correspondence-scroll');
  scroll.setAttribute('role', 'log'); scroll.setAttribute('aria-label', 'Diplomatic correspondence');
  scroll.setAttribute('aria-live', 'polite'); scroll.setAttribute('aria-relevant', 'additions');
  scroll.tabIndex = 0;
  messages.before(scroll); scroll.append(messages);
  messages.removeAttribute('role');
  const cards = make('div', 'correspondence-cards'); scroll.append(cards);
  const latest = button('Latest correspondence ↓', 'correspondence-latest');
  latest.hidden = true; scroll.after(latest);
  // #messages is intentionally not the scroll container: app.mjs resets its
  // scrollTop on each render. Keeping a separate viewport protects readers.
  let pinned = true, savedTop = 0, previousHouse = '', previousLog = '';
  scroll.addEventListener('scroll', () => {
    savedTop = scroll.scrollTop;
    pinned = scroll.scrollHeight - scroll.clientHeight - savedTop < 48;
    if (pinned) latest.hidden = true;
  }, { passive: true });
  latest.addEventListener('click', () => {
    pinned = true; scroll.scrollTop = scroll.scrollHeight; latest.hidden = true;
  });

  desk.id = 'treaty-drawer'; desk.tabIndex = -1;
  desk.setAttribute('role', 'region'); desk.setAttribute('aria-labelledby', 'treaty-drawer-title');
  const heading = make('div', 'treaty-drawer-heading');
  const title = make('h3', '', 'The Treaty Desk'); title.id = 'treaty-drawer-title';
  const close = button('×', 'treaty-drawer-close'); close.setAttribute('aria-label', 'Close Treaty Desk');
  heading.append(title, close); desk.prepend(heading);
  const review = make('section', 'treaty-review');
  review.setAttribute('aria-label', 'Exact proposal terms'); review.append(proposals);
  get('offer-form').before(review);
  // Keep the original records/ambassador controls, listeners and IDs intact.
  if (get('council-records')) desk.append(get('council-records'));
  const actions = ['quick-offer', 'quick-request', 'quick-promises'].map(get).filter(Boolean);
  for (const action of actions) {
    action.setAttribute('aria-controls', desk.id); action.setAttribute('aria-expanded', 'false');
  }
  const narrow = win.matchMedia('(max-width: 760px)');
  let drawerOpen = false, returnFocus = null, forwarding = false;
  const background = [...dialog.children].filter(node => !node.contains(desk));
  // On phones the drawer covers the conversation, so prevent focus behind it.
  const inertNodes = [...background, conversation];
  function syncDrawer() {
    dialog.classList.toggle('treaty-open', drawerOpen);
    desk.inert = !drawerOpen; desk.setAttribute('aria-hidden', String(!drawerOpen));
    for (const action of actions) action.setAttribute('aria-expanded', String(drawerOpen));
    for (const node of inertNodes) node.inert = drawerOpen && narrow.matches;
    desk.setAttribute('role', drawerOpen && narrow.matches ? 'dialog' : 'region');
    if (drawerOpen && narrow.matches) desk.setAttribute('aria-modal', 'true');
    else desk.removeAttribute('aria-modal');
  }
  function openDrawer(trigger, focusTarget, view = '') {
    desk.dataset.view = view;
    title.textContent = view === 'review' ? 'Review trade' : view === 'counter' ? 'Counteroffer' : view === 'records' ? 'The royal ledger' : 'The Treaty Desk';
    desk.scrollTop = 0;
    if (trigger && !desk.contains(trigger)) returnFocus = trigger;
    drawerOpen = true; syncDrawer();
    // Existing quick-action handlers may switch modal/compact mode and update
    // fields synchronously. Focus only after those handlers have finished.
    queueMicrotask(() => {
      if (!drawerOpen || !dialog.open) return;
      const target = focusTarget?.isConnected ? focusTarget : close;
      target.focus({ preventScroll: true });
      target.scrollIntoView?.({ block: 'nearest' });
    });
  }
  function closeDrawer(restore = true) {
    drawerOpen = false; syncDrawer(); delete desk.dataset.view;
    if (restore && dialog.open && dialog.classList.contains('council-terms')) {
      dialog.close();
      return;
    }
    if (restore && dialog.open) {
      const original = returnFocus?.isConnected ? returnFocus : get('quick-offer');
      const target = original?.closest('.chat-options:not([open])')?.querySelector('summary') || original;
      target?.focus({ preventScroll: true });
    }
  }
  close.addEventListener('click', () => closeDrawer());
  narrow.addEventListener('change', () => {
    syncDrawer();
    if (drawerOpen && narrow.matches && !desk.contains(doc.activeElement)) close.focus();
  });
  dialog.addEventListener('cancel', event => {
    if (drawerOpen) { event.preventDefault(); closeDrawer(); }
  });
  dialog.addEventListener('keydown', event => {
    // Stop the game's global Escape handler from redrawing a dialog that is
    // only closing its drawer. Other dialogs (e.g. Diagnostics) are untouched.
    if (event.key === 'Escape' && drawerOpen) {
      event.preventDefault(); event.stopPropagation(); closeDrawer(); return;
    }
    if (event.key !== 'Tab' || !drawerOpen || !narrow.matches) return;
    const focusable = [...desk.querySelectorAll('button, input, select, textarea, summary, [tabindex="0"]')]
      .filter(el => !el.disabled && !el.closest('[hidden]') && el.getClientRects().length);
    const first = focusable[0] || close, last = focusable.at(-1) || close;
    if (event.shiftKey && (doc.activeElement === first || doc.activeElement === desk)) {
      event.preventDefault(); last.focus();
    } else if (!event.shiftKey && doc.activeElement === last) {
      event.preventDefault(); first.focus();
    }
  });
  dialog.addEventListener('close', () => {
    // setCouncilMode closes and immediately reopens the same native dialog.
    // Those mode transitions must not discard the drawer or an unfinished form.
    if (!dialog.open) closeDrawer(false);
  });
  dialog.addEventListener('click', event => {
    const target = event.target.closest('button');
    if (!target || target.disabled || forwarding) return;
    if (proposals.contains(target) && target.hasAttribute('data-reply')) {
      closeDrawer(false);
    } else if (actions.includes(target)) {
      openDrawer(target, target.id === 'quick-promises' ? get('council-records')?.querySelector('summary') : get('offer-type'), target.id === 'quick-promises' ? 'records' : '');
    } else if (proposals.contains(target) && (target.dataset.modify !== undefined || target.dataset.counter !== undefined)) {
      openDrawer(target, target);
    }
  }, true);
  // Incoming trade review buttons live outside this dialog. Let the original
  // handler load its trade ID before revealing the exact terms.
  doc.addEventListener('click', event => {
    const target = event.target.closest('[data-trade-review], [data-trade-counter]');
    if (target && !target.disabled) queueMicrotask(() => {
      if (dialog.open) {
        const editing = target.hasAttribute('data-trade-counter');
        openDrawer(target, editing ? get('give-amount') : proposals.querySelector('button') || close, editing ? 'counter' : 'review');
      }
    });
  });

  function portrait(house, label) {
    const frame = make('span', 'leader-portrait');
    frame.setAttribute('role', 'img'); frame.setAttribute('aria-label', label || house?.name || 'House symbol');
    frame.dataset.houseId = house?.id || '';
    const sigil = make('span', 'leader-sigil', house?.sigil || '♜');
    sigil.setAttribute('aria-hidden', 'true'); frame.append(sigil);
    const mark=get('ruler-mark');
    if(house?.id&&house.id===mark?.dataset.rulerId){
      if(mark.dataset.human!=='true'){
        frame.style.cssText=portraitStyle(house.id,mark.dataset.characterId||undefined);
        frame.classList.add('court-face');
      }
      return frame;
    }
    const url = house && displayArtURL(portraits[house.id]);
    if (url) {
      const image = make('img'); image.alt = ''; image.setAttribute('aria-hidden', 'true');
      image.width = 64; image.height = 64; image.decoding = 'async';
      image.dataset.ironArt = ''; // existing global art fallback convention
      image.addEventListener('error', () => { image.hidden = true; frame.classList.remove('portrait-loaded'); });
      image.addEventListener('load', () => { if (image.naturalWidth) frame.classList.add('portrait-loaded'); });
      image.src = url; frame.append(image);
    }
    return frame;
  }
  function decorateMessages(ruler) {
    const mark = get('ruler-mark');
    if (mark && !mark.querySelector('.leader-portrait')) {
      const symbol = mark.textContent;
      mark.replaceChildren(portrait(ruler || { sigil: symbol }, get('ruler-name')?.textContent));
    }
    let previousSpeaker = null;
    for (const message of messages.children) {
      if (!message.classList.contains('message')) {previousSpeaker=null;continue;}
      const isPlayer = message.classList.contains('player');
      const system = ['council', 'system', 'event'].some(role => message.classList.contains(role));
      const house = isPlayer ? houseFromLabel(message.querySelector('small')?.textContent, houses) : ruler;
      const speaker = system ? null : `${isPlayer ? 'player' : 'ruler'}:${house?.id || 'unknown'}`;
      message.classList.toggle('message-continuation', !!speaker && speaker === previousSpeaker);
      message.classList.toggle('correspondence-player', isPlayer);
      message.classList.toggle('correspondence-system', system);
      if (!message.dataset.correspondenceMessage) {
        message.dataset.correspondenceMessage = 'true';
        const body = make('div', 'correspondence-body');
        while (message.firstChild) body.append(message.firstChild);
        message.append(body);
        if (!system) {
          const name = body.querySelector('small')?.textContent;
          message.prepend(portrait(house, name));
          if (house) { message.dataset.houseId = house.id; message.style.setProperty('--speaker-color', house.color); }
        }
      }
      previousSpeaker = speaker;
    }
  }
  function proposalFingerprint(source) {
    // Terms + status + counteroffer + stable human proposal IDs. A stale card
    // must never resolve by array index to a different live proposal.
    return source.textContent + '\n' + [...source.querySelectorAll('button')].map(b => JSON.stringify(b.dataset)).join('|');
  }
  function reviewSource(source, fingerprint, trigger, counter = false, loadFields = true) {
    if (!proposals.contains(source) || proposalFingerprint(source) !== fingerprint) {
      trigger.disabled = true; trigger.textContent = 'Terms changed — review the latest card'; return;
    }
    const index = [...proposals.children].indexOf(source);
    forwarding = true;
    try {
      if (!loadFields) tradeHooks.get(doc)?.onTradeReview?.();
      openDrawer(trigger, close, loadFields ? '' : 'review');
      if (counter) {
        const original = source.querySelector('[data-counter]');
        if (!original || original.disabled) return;
        original.click(); // original handler validates and stores the counter
        source = proposals.children[index];
      }
      if (loadFields) source?.querySelector('[data-modify]')?.click(); // loads exact terms; never ratifies
    } finally { forwarding = false; }
    if (!source || !proposals.contains(source)) return;
    proposals.querySelectorAll('.reviewing-proposal').forEach(el => el.classList.remove('reviewing-proposal'));
    source.classList.add('reviewing-proposal'); source.tabIndex = -1;
    queueMicrotask(() => {
      if (!drawerOpen || !source.isConnected) return;
      source.focus({ preventScroll: true }); source.scrollIntoView?.({ block: 'start' });
    });
  }
  function tradeContext() {
    const hooks = tradeHooks.get(doc);
    const context = hooks?.tradeContext();
    if (!context?.state || !context.actor || !context.ruler) return null;
    return {...context, getCounter:hooks.getCounter || context.getCounter};
  }
  function proposalTrade(source, position) {
    const c = tradeContext();
    if (!c) return null;
    const index = source.querySelector('[data-modify]')?.dataset.modify;
    if (index !== undefined) return tradeForProposal(c, {index:Number(index), counter:!!source.querySelector('[data-counter]')});
    if (source.querySelector('[data-human-war]')) return null;
    const humanId = source.querySelector('[data-human-decline]')?.dataset.humanDecline ||
      c.state.humanProposals?.filter(p => p.status === 'pending' && p.expires >= c.state.turn &&
        [p.from,p.to].includes(c.actor) && [p.from,p.to].includes(c.ruler))[position]?.id;
    return humanId === undefined ? null : tradeForProposal(c, {humanId});
  }
  function editTrade(trigger, model) {
    // Never invoke the original "review counteroffer" button here. It replaces
    // the stored draft. The Counter action should only populate the editor.
    tradeHooks.get(doc).onTradeCounter(model.intent);
    openDrawer(trigger, get('give-amount'), 'counter');
  }
  function stale(trigger) {
    trigger.disabled = true;
    trigger.textContent = 'Terms changed - review the latest card';
  }
  function proposalCard(source, position, model) {
    if (source.querySelector('[data-human-decline]')) {
      // Human offers are persisted from the sender's perspective. Keep the
      // review drawer consistent with the recipient's card and counter form.
      const summary = source.querySelector('p');
      const amounts = rows => rows.map(x => x.amount + ' ' + x.resource).join(' + ');
      if (summary) summary.textContent = 'You give ' + amounts(model.give) + '. You receive ' + amounts(model.receive) +
        (model.intent.type === 'RECURRING' ? ' each turn for ' + model.intent.duration + ' turns.' : '.');
    }
    const fingerprint = proposalFingerprint(source), terms = JSON.stringify(model);
    return createTradeCard(doc, model, (action, trigger) => {
      if (!proposals.contains(source) || proposalFingerprint(source) !== fingerprint ||
          JSON.stringify(proposalTrade(source, position)) !== terms) return stale(trigger);
      if (action === 'review') return reviewSource(source, fingerprint, trigger, false, false);
      if (action === 'counter') return editTrade(trigger, model);
      const decline = source.querySelector('[data-human-decline]');
      if (decline) decline.click();
      else if (model.decline) tradeHooks.get(doc).onTradeDecline(model.decline);
    });
  }
  // Formal private proposals are separate from the Treaty Desk. Keep their
  // original controls in place for ratification, dismissal and linked replies.
  const formalCards = new WeakMap();
  function decorateFormalTrades() {
    const panel = get('private-formal-proposals'), context = tradeContext();
    if (!panel || !context) return;
    if (panel.parentNode !== scroll) cards.before(panel);
    for (const source of panel.children) {
      const id = source.dataset.formalCard;
      // An actionable counter already shows both sides and the linked decisions.
      if (!id || source.classList.contains('has-revision')) continue;
      const model = tradeForFormal(context, id), last = formalCards.get(source);
      const terms = JSON.stringify(model);
      if (last && source.contains(last.card)) {
        if (terms === last.terms) continue;
        last.card.remove();
        last.review.replaceWith(...last.review.childNodes);
        formalCards.delete(source);
      }
      source.classList.toggle('trade-formal', !!model);
      if (!model) continue;
      const details = make('section', 'trade-review-panel');
      details.hidden = true; details.tabIndex = -1;
      details.append(...source.childNodes);
      const voice = details.querySelector('blockquote');
      if (voice) source.append(voice);
      const card = createTradeCard(doc, model, (action, trigger) => {
        const current = tradeContext();
        if (!current || !panel.contains(source) || !source.contains(card) ||
            JSON.stringify(tradeForFormal(current, id)) !== terms) return stale(trigger);
        if (action === 'review') {
          details.hidden = false;
          details.focus({preventScroll:true}); details.scrollIntoView?.({block:'nearest'});
        } else if (action === 'counter') {
          const edit = details.querySelector('[data-formal-modify]');
          if (edit) edit.click();
          else editTrade(trigger, model);
        } else {
          details.querySelector('[data-formal-dismiss], [data-formal-answer][data-decision="decline"]')?.click();
        }
      });
      source.append(card, details);
      formalCards.set(source, {card, review:details, terms});
    }
  }
  let proposalHTML = '';
  function decorateProposals() {
    // Do not rebuild cards on unrelated header refreshes (preserve focus).
    const sources = [...proposals.children], trades = sources.map(proposalTrade);
    if (desk.dataset.view === 'review' && !sources.length) {
      delete desk.dataset.view;
      title.textContent = 'The Treaty Desk';
      desk.scrollTop = 0;
    }
    const signature = JSON.stringify([sources.map(proposalFingerprint), trades]);
    const sourcesChanged = [...cards.children].some(card => !proposals.contains(card._proposalSource));
    if (signature === proposalHTML && !sourcesChanged) return;
    proposalHTML = signature; cards.replaceChildren();
    for (const [position, source] of sources.entries()) {
      if (!source.classList.contains('proposal')) continue;
      if (trades[position]) {
        const card = proposalCard(source, position, trades[position]);
        card._proposalSource = source;
        cards.append(card);
        continue;
      }
      const originalTitle = source.querySelector('h4')?.textContent || 'Proposed agreement';
      const isPromise = /promise|oath/i.test(originalTitle);
      const label = isPromise ? '◈ Proposed promise' : /marriage/i.test(originalTitle) ? 'Marriage arrangement' : 'Proposed agreement';
      const card = make('article', `correspondence-proposal${isPromise ? ' correspondence-promise' : ''}`);
      card._proposalSource = source;
      card.append(make('h4', '', label), make('small', '', originalTitle));
      // Copy text, not live controls or HTML from the model.
      for (const paragraph of [...source.children].filter(el => el.tagName === 'P').slice(0, 3)) {
        card.append(make('p', '', paragraph.textContent));
      }
      const fingerprint = proposalFingerprint(source), row = make('div', 'button-row');
      const reviewButton = button('Review Terms');
      reviewButton.addEventListener('click', () => reviewSource(source, fingerprint, reviewButton));
      row.append(reviewButton);
      const counter = source.querySelector('[data-counter]');
      if (counter) {
        card.append(make('p', 'correspondence-counter', source.querySelector('.counter-terms p')?.textContent || 'A counteroffer is available.'));
        const counterButton = button('Review counteroffer');
        counterButton.addEventListener('click', () => reviewSource(source, fingerprint, counterButton, true));
        row.append(counterButton);
      }
      card.append(row); cards.append(card);
    }
  }
  let observer;
  function refresh() {
    observer?.disconnect();
    const ruler = houseFromLabel(get('ruler-house')?.textContent, houses);
    const houseKey = ruler?.id || get('ruler-house')?.textContent || '';
    const changedHouse = houseKey !== previousHouse;
    if (changedHouse) {
      previousHouse = houseKey; pinned = true; savedTop = 0;
      // Changing courts should not unexpectedly inherit an open proposal panel.
      closeDrawer(false);
    }
    const logKey = [...messages.children].map(m => (m.querySelector('.correspondence-body') || m).textContent).join('\n') + '\n' + proposals.textContent;
    const changedLog = previousLog !== logKey; previousLog = logKey;
    decorateMessages(ruler); decorateProposals(); decorateFormalTrades();
    if (pinned) scroll.scrollTop = scroll.scrollHeight;
    else {
      scroll.scrollTop = savedTop;
      if (changedLog) latest.hidden = false;
    }
    observe();
  }
  function observe() {
    observer.observe(messages, { childList: true, subtree: true });
    observer.observe(proposals, { childList: true, subtree: true });
    const panel = get('private-formal-proposals');
    if (panel) observer.observe(panel, {childList:true, subtree:true});
    else {
      observer.observe(conversation, {childList:true});
      observer.observe(scroll, {childList:true});
    }
    for (const id of ['ruler-house', 'ruler-mark']) {
      const node = get(id); if (node) observer.observe(node, { childList: true, subtree: true, characterData: true });
    }
  }
  observer = new win.MutationObserver(refresh);
  refreshers.set(doc, refresh);
  syncDrawer(); refresh();
  return { openDrawer, closeDrawer, refresh };
}
