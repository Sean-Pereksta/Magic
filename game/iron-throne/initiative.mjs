import { alive, armiesOf, atWar, findPath, relation, treaty } from './core.mjs';
import { court, humanControlledHouseIds, isHumanHouse } from './house-control.mjs';
import { contact } from './living.mjs';
import { evaluateDeal } from './diplomacy.mjs';
import { evaluateCouncilProposal } from './formal-proposals.mjs';
import { planningView } from './ai-knowledge.mjs';
import { armyArrivalTurns } from './movement-timing.mjs';
import { storyHistory } from './stories.mjs';

// Only estimate a march from the sender's observations. The first check of a
// new order happens after movement, when finishRound advances the turn.
function checksUntilArrival(view, ruler, tile) {
  let best = Infinity;
  const occupied = new Set(view.armies.filter(a => !a.remembered && atWar(view,ruler,a.owner)).map(a => a.tile));
  for (const army of armiesOf(view, ruler)) {
    if (army.tile === tile) return 1;
    const path = findPath(view, army.tile, tile, ruler);
    // The timing helper stops at first contact. Reaching a hostile army on
    // the way does not establish that the destination itself is reachable.
    if (!path.length || path.some(id => occupied.has(id))) continue;
    const turns = armyArrivalTurns(view, army, path);
    if (turns != null) best = Math.min(best, turns + 1);
  }
  return best;
}

function marchWarning(s, p) {
  const remaining = p.deadline - s.turn;
  if (p.status !== 'pending' || p.operationId || p.triggered === false || remaining < 1 || remaining > 2 ||
      !['POSITION','DEFEND'].includes(p.intent.type) || !Object.hasOwn(s.tiles, p.intent.targetId)) return;
  const tile = p.intent.targetId;
  const checks = checksUntilArrival(planningView(s,p.debtor), p.debtor, tile);
  const hold = p.intent.type === 'DEFEND' && !p.held;
  if (checks + Number(hold) <= remaining) return;
  const issue = hold && remaining === 1
    ? 'The defense requires two consecutive turns on the ground. We have only one left.'
    : 'My captains cannot see a route that puts us in place in time.';
  return { ruler:p.debtor, key:`march-warning-${p.id}-${p.deadline}`, tile, storyId:`pledge:${p.id}`,
    text:`Our orders at hex ${tile} are due on turn ${p.deadline}. ${issue} Can you cover the gap? Our oath still stands.` };
}

const changedConditions = {
  food_shortage:'Our stores can support a march again.',
  no_forces:'I have soldiers available again.',
  military_committed:'The duty that tied up my soldiers has ended.',
  frontier_threat:'My frontier is quiet enough to spare a force now.'
};

function reconsider(s, actor, ruler) {
  const p = s.cooperation?.formalProposals?.findLast(p => p.approved && p.proposer === actor &&
    !p.operationId && p.direction === 'request' && p.requestedHouses.includes(ruler) &&
    ['DEFEND','POSITION'].includes(p.intent?.type));
  const response = p?.responses[ruler], reason = response?.reasonCodes?.[0];
  if (!p || p.conversationCancelled || response?.resolvedTurn >= s.turn ||
      !['alternative','declined'].includes(response?.status) || !Object.hasOwn(changedConditions,reason) ||
      s.turn > p.expires || evaluateCouncilProposal(s,ruler,p).decision !== 'accepted') return;
  const tile = p.intent.targetId;
  const checks = checksUntilArrival(planningView(s,ruler), ruler, tile);
  if (checks + Number(p.intent.type === 'DEFEND') > p.intent.duration) return;
  return { ruler, key:`reconsider-${p.id}`, tile, priority:80, proposal:p.intent,
    text:`${changedConditions[reason]} You asked me to ${p.intent.type === 'DEFEND' ? 'defend' : 'send troops to'} hex ${tile} on turn ${p.created}. Shall we put those terms back on the table?` };
}

// Never inspect the player's stockpile or accept terms for them. A measured
// response to verified past aid can put a real defensive offer on their desk.
function returnFavor(s, actor, house, r) {
  const gift = r.gifts?.findLast(g => g.turn < s.turn && s.turn - g.turn <= 15 && g.amount >= 10);
  if (!gift || r.trust < 25 || r.grievance >= 25 || house.resources.food < 30 ||
      !s.kingdoms.some(k => atWar(s, actor, k.id))) return;
  const alliance = treaty(s, actor, house.id, 'alliance');
  if (!alliance || s.pledges.some(p => p.debtor === house.id && p.status === 'pending') ||
      s.cooperation?.operations?.some(o => ['Preparing','Executing'].includes(o.status) &&
        o.participants.some(p => p.house === house.id && p.status === 'accepted'))) return;
  const key = `return-favor-${gift.turn}`;
  if (r.contacts?.[key] != null) return;
  const view = planningView(s,house.id);
  const capital = Object.values(view.tiles).find(t => t.capital === actor && t.owner === actor && t.fog === 'visible');
  if (!capital) return;
  const tile = capital.id, duration = checksUntilArrival(view,house.id,tile) + 2;
  if (duration > 10 || s.turn + duration >= alliance.expires) return;
  const gratitude = r.personal?.feelings?.gratitude || 0;
  const giftStory = storyHistory(s,house.id,actor).find(e => ['gift','relief'].includes(e.kind) &&
    e.parties[0] === actor && e.turn === gift.turn && e.text.includes(`${gift.amount} ${gift.resource}`));
  return { ruler:house.id, key, tile, storyId:giftStory?.id, priority:50 + 10*house.honor + Math.min(10,gratitude/5),
    proposal:{type:'DEFEND',targetId:tile,duration},
    text:`On turn ${gift.turn} you sent us ${gift.amount} ${gift.resource}. ${house.honor >= .7 ? 'A favor like that deserves an answer.' : 'Keeping your capital safe helps us both.'} With your realm at war, will you let my soldiers defend ${capital.name || 'hex '+tile}?` };
}

export function deliverCourtInitiative(s, actor, candidate) {
  const {ruler, key, text, tile, storyId, proposal} = candidate;
  const {offers, conversations} = court(s,actor);
  let intent;
  if (proposal) {
    const existing = offers[ruler] || [];
    if (existing.length >= 4 || existing.some(i => i.type === proposal.type && i.targetId === proposal.targetId)) return false;
    const verdict = evaluateDeal(s,ruler,proposal,actor,{allowCounter:false});
    if (verdict.status !== 'accept') return false;
    intent = verdict.intent;
  }
  if (!contact(s,ruler,key,text,candidate.cooldown ?? Infinity,actor,storyId)) return false;
  const message = conversations[ruler].at(-1);
  if (tile) message.dispatch.tile = message.tile = tile;
  if (intent) {
    message.proposal = intent;
    offers[ruler] = [intent,...(offers[ruler] || [])];
  }
  return true;
}

export function advanceCourtInitiatives(s,routine = []) {
  if (s.outcome || s.knowledgeView || s.projectionOnly || s.phase === 'founding') return;
  for (const actor of humanControlledHouseIds(s).filter(id => alive(s,id))) {
    const {conversations} = court(s,actor);
    const senders = s.kingdoms.filter(k => !isHumanHouse(s,k.id) && alive(s,k.id) && !atWar(s,actor,k.id));
    for (const p of s.pledges) {
      if (p.creditor !== actor || !senders.some(k => k.id === p.debtor)) continue;
      const warning = marchWarning(s,p);
      if (warning) deliverCourtInitiative(s,actor,warning);
    }
    // Existing political, trade and renewal dispatches share these two slots.
    // A time-sensitive notice about an active oath always gets through.
    let slots = 2 - Object.values(conversations).flat().filter(m => m.turn === s.turn && m.role === 'ruler' &&
      m.dispatch && !m.kind?.startsWith('march-warning-')).length;
    if (slots <= 0) continue;
    const candidates = [];
    for (const k of senders) {
      const history = conversations[k.id] || [];
      const previous = history.findLast(m => m.role === 'ruler' && m.dispatch);
      if (previous?.turn === s.turn) continue;
      const r = relation(s,k.id,actor);
      const choices = routine.filter(m => m.actor === actor && m.ruler === k.id);
      const offer = reconsider(s,actor,k.id) || returnFavor(s,actor,k,r);
      if (offer && r.contacts?.[offer.key] == null) choices.push(offer);
      const silence = previous ? Math.min(8,s.turn - previous.turn) : 8;
      for (const candidate of choices) candidates.push({...candidate,priority:candidate.priority + silence});
    }
    candidates.sort((a,b) => b.priority-a.priority || a.ruler.localeCompare(b.ruler));
    const sent = new Set();
    for (const candidate of candidates) {
      if (sent.has(candidate.ruler) || !deliverCourtInitiative(s,actor,candidate)) continue;
      sent.add(candidate.ruler);
      if (--slots === 0) break;
    }
  }
}
