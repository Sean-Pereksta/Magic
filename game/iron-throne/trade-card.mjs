import { normalizePackage, packageTrade, withItems } from './trade-package.mjs';

const title = resource => resource[0].toUpperCase() + resource.slice(1);
const format = n => Number.isInteger(n) ? String(n) : String(Math.round(n * 10) / 10);

// Compute the first exchange, including both legs when a resource appears
// on both sides. Only the viewing player's treasury is ever consulted.
export function tradeCardModel(intent, resources, {reverse=false, note='', sent=false} = {}) {
  if (!packageTrade(intent)) return null;
  const normalized = normalizePackage(intent);
  if (!normalized) return null;
  const local = reverse ? withItems(normalized, normalized.receiveItems, normalized.giveItems) : normalized;
  const net = new Map();
  for (const {resource, amount} of local.giveItems) net.set(resource, -amount);
  for (const {resource, amount} of local.receiveItems) net.set(resource, (net.get(resource) || 0) + amount);
  function row({resource, amount}) {
    const before = resources?.[resource];
    const after = Number.isFinite(before) ? before + net.get(resource) : null;
    const balance = title(resource) + (after === null ? ' unavailable' : ' ' + format(before) + ' → ' + format(after));
    return { resource, amount, balance };
  }
  const cadence = local.type === 'RECURRING' ? `Every turn for ${local.duration} turns · First exchange shown` : '';
  return {
    intent:local, give:local.giveItems.map(row), receive:local.receiveItems.map(row),
    note:[note, cadence].filter(Boolean).join(' · '), sent
  };
}

function modelFor({state, actor, ruler}, intent, options) {
  const viewer = state?.kingdoms.find(k => k.id === actor);
  if (!viewer || viewer.resourcesUnknown || ruler === actor) return null;
  return tradeCardModel(intent, viewer.resources, options);
}

// AI commerce offers and diplomacy drafts already use player-relative terms.
// The original intent (not a displayed counteroffer) identifies a dismissal.
export function tradeForProposal(context, {index, humanId, counter=false}) {
  const {state, actor, ruler, proposals, reviewedTrade, getCounter} = context;
  if (humanId !== undefined) {
    const p = state.humanProposals?.find(p => p.id === humanId && p.status === 'pending' && p.expires >= state.turn &&
      ((p.from === ruler && p.to === actor) || (p.from === actor && p.to === ruler)));
    if (!p) return null;
    const sent = p.from === actor;
    return modelFor(context, p.intent, {reverse:!sent, sent, note:sent ? 'Sent · Awaiting reply' : ''});
  }
  const intent = proposals?.[index];
  if (!packageTrade(intent)) return null;
  const offer = state.commerce?.offers?.find(o => o.from === ruler && (o.to || 'ashen') === actor &&
    o.status === 'pending' && o.expires >= state.turn && (reviewedTrade == null || reviewedTrade === o.id) &&
    sameTrade(o.intent, intent));
  const revised = counter && getCounter?.(intent);
  const model = modelFor(context, revised || intent, {note:revised ? 'Counteroffer' : ''});
  if (model) model.decline = {index, tradeId:offer?.id, intent};
  return model;
}

function sameTrade(a, b) {
  if (a?.type !== b.type || a.tradeKind !== b.tradeKind || a.duration !== b.duration) return false;
  const x = normalizePackage(a), y = normalizePackage(b);
  return !!x && !!y && JSON.stringify([x.giveItems,x.receiveItems]) === JSON.stringify([y.giveItems,y.receiveItems]);
}

// Private formal requests store the requested House's payment as "give".
// A reply can also contain changed terms. Show only actionable offers.
export function tradeForFormal(context, id) {
  const {state, actor, ruler} = context;
  const p = state.cooperation?.formalProposals?.find(p => p.id === id);
  if (!p || p.councilId || p.expires < state.turn || !packageTrade(p.intent) ||
      p.status === 'dismissed' || p.requestedHouses.length !== 1) return null;
  const own = p.proposer === actor, house = own ? ruler : actor;
  if (p.requestedHouses[0] !== house || !own && p.proposer !== ruler) return null;
  const response = p.responses[house], draft = own && p.status === 'draft';
  const counter = own && response?.status === 'counter' && !response.offerAnswered && response.counterIntent;
  if (!draft && !counter && (own || response?.status !== 'awaiting-human')) return null;
  return modelFor(context, counter || p.intent, {
    reverse:p.direction === 'request' ? own : !own,
    note:draft ? 'Draft · Not sent' : counter ? 'Counteroffer' : ''
  });
}

export function createTradeCard(doc, model, onAction) {
  const node = (tag, cls, text) => {
    const el = doc.createElement(tag);
    if (cls) el.className = cls;
    if (text !== undefined) el.textContent = text;
    return el;
  };
  const card = node('article', 'correspondence-proposal trade-card');
  const heading = node('header', 'trade-card-heading');
  heading.append(node('h4', '', 'Trade offer'));
  if (model.note) heading.append(node('small', 'trade-card-kind', model.note));
  const table = node('table', 'trade-card-table'), head = node('thead'), headings = node('tr'), body = node('tbody');
  const sides = ['give', 'receive'];
  for (const side of sides) {
    const th = node('th', 'trade-' + side, 'You ' + side);
    th.scope = 'col';
    headings.append(th);
  }
  head.append(headings);
  for (let i = 0; i < Math.max(model.give.length, model.receive.length); i++) {
    const row = node('tr');
    for (const side of sides) {
      const td = node('td', 'trade-' + side), entry = model[side][i];
      if (entry) {
        const item = node('span', 'trade-item');
        const icon = node('i', 'trade-resource resource-' + entry.resource);
        icon.setAttribute('aria-hidden', 'true');
        item.append(icon, node('strong', 'trade-quantity', entry.amount + ' ' + entry.resource),
          node('span', 'trade-balance', entry.balance));
        td.append(item);
      }
      row.append(td);
    }
    body.append(row);
  }
  table.append(head, body);
  const actions = node('footer', 'button-row trade-card-actions');
  for (const action of model.sent ? ['review'] : ['review', 'counter', 'decline']) {
    const button = node('button', action === 'review' ? 'primary' : '', action === 'review' ? 'Review trade' : title(action));
    button.type = 'button';
    button.dataset.cardAction = action;
    button.addEventListener('click', () => onAction(action, button));
    actions.append(button);
  }
  card.append(heading, table, actions);
  return card;
}
