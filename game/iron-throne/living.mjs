import { hasRoyalDecree } from './opening.mjs';
import { initializeStories, recordSharedDeed, storyById, validateStories } from './stories.mjs';
import { noteArgument } from './convictions.mjs';
import { vassalBond } from './vassal-role.mjs';
import { militaryArmiesOf } from './core.mjs';
import { noteQuote, withoutEvidence } from './intercepts.mjs';
import { initializeCourtIntelligence, recordCourtConversation } from './court-intelligence.mjs';
import { dispatchContext } from './conversation-context.mjs';
import { emotionalEvent, initializeEmotions, personalContext, updateEmotions } from './emotions.mjs';
import { discussMarriage, normalizeMarriageTerms, initializeMarriage, marriageBetween, marriageSupport, strainMarriage } from './marriage.mjs';
import { planningView } from './ai-knowledge.mjs';
import { isHumanHouse, isAiHouse, humanControlledHouseIds, court } from './house-control.mjs';
import { updateAttitudes, politicalAttitude } from './politics.mjs';
import { buildingLevel, productionPlan } from './economy.mjs';
// Political state belongs to the simulation. Model output is never an action.
import { BUILDINGS, INTENT_TYPES, RESOURCES } from './data.mjs';
import { PLAYER, alive, armiesOf, atWar, canAfford, declareWar, distance, kingdom, log, moveCost, neighbors, passable, pay, relation, remember, settlements, strength, treaty } from './core.mjs';
import { applyTradeSpeech, validateNegotiation } from './trade-negotiation.mjs';

export const RELATION_DEFAULTS = { respect: 15, fear: 0, grievance: 0, dependency: 0, wariness: 0, reliability: 50, generosity: 0, aggression: 0 };
export const clamp = (n, low = 0, high = 100) => Math.max(low, Math.min(high, n));
export const capitalOf = (s, owner) => settlements(s, owner).find(t => t.capital === owner) || settlements(s, owner)[0];
const powerOf = (s, owner) => militaryArmiesOf(s, owner).reduce((n, a) => n + strength(a)*(a.confidence??1), 0);
const houseName = (s, id) => kingdom(s, id)?.name || id;

export function initializeLiving(s) {
  initializeStories(s);
  initializeEmotions(s); initializeMarriage(s); initializeCourtIntelligence(s);
  s.ambassadors ||= [];
  s.diplomacy ||= { messages: { turn: s.turn, regular: 0, hosts: {} }, tradeHistory: [], incidents: [], warHistory: [], offers: {}, processedTurn: 0 };
  for (const k of s.kingdoms) {
    k.reputation ||= { kept: 0, broken: 0, envoysKilled: 0 };
    k.priorities ||= []; k.conversationSummary ??= '';
    for (const r of Object.values(k.relations)) {
      for (const [key, value] of Object.entries(RELATION_DEFAULTS)) r[key] ??= value;
      r.history ||= []; r.speech ||= {}; r.wordGain ??= 0; r.unread ??= 0;
      r.contacts ||= {}; r.observations ||= {}; r.gifts ||= []; r.sharedEnemies ||= []; r.movements ||= {}; r.observedArmyTiles ||= {};
    }
  }
  return s;
}

export function appendConversation(s, rulerId, role, text, { unread = false, kind = '', proposal = null, actorHouseId = PLAYER, source = null, storyId = null, formalProposalId = null } = {}) {
  if (role === 'player') recordCourtConversation(s, rulerId, actorHouseId, String(text), { kind });
  const history = court(s, actorHouseId).conversations[rulerId] ||= [];
  const entry = { role, text: String(text).slice(0, 1600), turn: s.turn, kind };
  if (source === 'gemini') entry.source = source;
  if (kind==='formal-proposal'&&/^FORMAL-\d+$/.test(formalProposalId)) entry.formalProposalId=formalProposalId;
  if (proposal) entry.proposal = proposal;
  if(unread&&role==='ruler'&&kind&&!kind.startsWith('human'))entry.dispatch=dispatchContext({text:entry.text,kind},s.turn,rulerId,actorHouseId);
  if(storyId&&storyById(s,actorHouseId,rulerId,storyId)){
    entry.storyId=storyId;
    if(entry.dispatch)entry.dispatch.storyId=storyId;
  }
  history.push(entry);
  // Important actions live in the ledger and structured memory after chat rolls off.
  if (history.length > 50) history.splice(0, history.length - 50);
  if (unread) relation(s, rulerId, actorHouseId).unread = Math.min(99, (relation(s, rulerId, actorHouseId).unread || 0) + 1);
  return entry;
}
export function markRead(s, rulerId, actorHouseId = PLAYER) { relation(s, rulerId, actorHouseId).unread = 0; }
export function changeRelation(s, observer, subject, changes, reason) {
  const r = relation(s, observer, subject);
  if (!r) return;
  const applied = {};
  for (const [key, delta] of Object.entries(changes)) {
    if (!['opinion', 'trust', ...Object.keys(RELATION_DEFAULTS)].includes(key) || !Number.isFinite(delta)) continue;
    const previous = r[key] ?? RELATION_DEFAULTS[key] ?? 0;
    r[key] = clamp(previous + delta, ['opinion', 'trust'].includes(key) ? -100 : 0);
    if (r[key] !== previous) applied[key] = Math.round((r[key] - previous) * 10) / 10;
  }
  if (!Object.keys(applied).length) return;
  r.history ||= [];
  r.history.push({ turn: s.turn, changes: applied, reason: String(reason).slice(0, 220) });
  r.history = r.history.slice(-24);
  if (isHumanHouse(s,subject) && observer !== subject) {
    const significant = Object.entries(applied).filter(([, n]) => Math.abs(n) >= 4);
    if (significant.length) appendConversation(s, observer, 'council', `${significant.map(([key, n]) => `${key.toUpperCase()} ${n > 0 ? '+' : ''}${n}`).join(' · ')} — ${reason}`, { kind: 'relationship', actorHouseId: subject });
  }
}
export function recordPoliticalMemory(s, observer, subject, kind, text, importance = 7, action = '') {
  remember(s, observer, text, importance);
  const memory = kingdom(s, observer).memories.at(-1);
  memory.subject = subject; memory.kind = kind; memory.verified = true;
  // Record the relationship at the event, independent of subsequent changes.
  const r=relation(s,observer,subject);
  if(r)memory.standing={
    trust:Math.round(r.trust??0), opinion:Math.round(r.opinion??0),
    allied:!!treaty(s,observer,subject,'alliance'), atWar:!!atWar(s,observer,subject)
  };
  // The private account of war aid names an enemy. Only sender and recipient share the transfer.
  if(kind!=='war-aid')recordSharedDeed(s,observer,subject,kind,text,action);
}
export function contact(s, rulerId, key, text, cooldown = 4, actorHouseId = PLAYER, storyId = null) {
  if (rulerId === actorHouseId || !alive(s, rulerId)) return false;
  const r = relation(s, rulerId, actorHouseId), last = r.contacts?.[key];
  if (last !== undefined && s.turn - last < cooldown) return false;
  const repeated=(court(s,actorHouseId).conversations[rulerId]||[]).some(m=>m.role==='ruler'&&m.text===text&&s.turn-m.turn<12);
  if(repeated)return false;
  r.contacts ||= {}; r.contacts[key] = s.turn;
  // Keep per-event contact IDs bounded, even in a very long campaign.
  r.contacts = Object.fromEntries(Object.entries(r.contacts).sort((a, b) => b[1] - a[1]).slice(0, 36));
  appendConversation(s, rulerId, s.controllers&&isHumanHouse(s,rulerId)?'council':'ruler', text, { unread: true, kind: key, actorHouseId, storyId });
  return true;
}

export function diplomaticCapacity(s, owner = PLAYER) {
  const towns = settlements(s, owner);
  return (towns.some(t => t.chancery && t.envoyOffice) ? 5 : towns.some(t => t.envoyOffice) ? 4 : 3)+(hasRoyalDecree(s,owner,'influence')?1:0);
}
export function stationedAmbassador(s, owner, host) {
  const capital = capitalOf(s, host);
  return !!capital && s.ambassadors?.some(a => a.owner === owner && a.host === host && a.status === 'stationed' && a.tile === capital.id && !a.path.length);
}
export function messageAllowance(s, rulerId, actorHouseId = PLAYER) {
  const recorded = court(s, actorHouseId).messages;
  const used = recorded?.turn === s.turn ? recorded : { regular: 0, hosts: {} };
  const hosted = stationedAmbassador(s, actorHouseId, rulerId);
  const limit = hosted ? 10 : diplomaticCapacity(s, actorHouseId);
  return { hosted, limit, used: hosted ? used.hosts[rulerId] || 0 : used.regular, remaining: Math.max(0, limit - (hosted ? used.hosts[rulerId] || 0 : used.regular)), regularRemaining: Math.max(0, diplomaticCapacity(s, actorHouseId) - used.regular) };
}
export function consumeMessage(s, rulerId, actorHouseId = PLAYER) {
  if (s.outcome || rulerId === actorHouseId || !alive(s, rulerId)) return { ok: false, error: 'This council is unavailable.' };
  const allowance = messageAllowance(s, rulerId, actorHouseId);
  if (!allowance.remaining) return { ok: false, error: allowance.hosted ? 'Your ambassador has used all 10 messages with this House. End the turn to continue.' : 'Your dispatches are used for this turn. End the turn or station an ambassador.' };
  if (court(s, actorHouseId).messages.turn !== s.turn) court(s, actorHouseId).messages = { turn: s.turn, regular: 0, hosts: {} };
  const used = court(s, actorHouseId).messages;
  if (allowance.hosted) used.hosts[rulerId] = (used.hosts[rulerId] || 0) + 1;
  else used.regular++;
  return { ok: true };
}

export function speechKind(message) {
  const text = message.toLowerCase();
  // Negated threats and apologies are not threats.
  if (/\b(?:destroy you|burn your|crush you|pay or|kneel or)\b/.test(text)) return 'threat';
  if (/\b(?:fool|coward|idiot|worthless)\b/.test(text)) return 'insult';
  if (/\b(?:sorry|apologi[sz]e|forgive me)\b/.test(text)) return 'apology';
  if (/\b(?:no harm|trust me|mean you no|not your enemy)\b/.test(text)) return 'reassurance';
  if (/\b(?:amazing|respect|friend|honou?r|admire|great ruler|wonderful)\b/.test(text)) return 'praise';
  return 'negotiation';
}
export function applySpeech(s, rulerId, message, actorHouseId = PLAYER, storyId = null) {
  noteQuote(s,actorHouseId,rulerId,message);
  message=withoutEvidence(s,actorHouseId,message);
  discussMarriage(s,rulerId,message,actorHouseId);
  const r = relation(s, rulerId, actorHouseId), kind = speechKind(message);
  applyTradeSpeech(s,rulerId,message,actorHouseId,['insult','threat'].includes(kind));
  noteArgument(s,rulerId,actorHouseId,message,storyId);
  if(['praise','apology','reassurance'].includes(kind))emotionalEvent(s,rulerId,actorHouseId,'courtesy',{text:'Respectful conversation, still awaiting deeds.'});
  if(['insult','threat'].includes(kind)){
    emotionalEvent(s,rulerId,actorHouseId,kind,{text:kind==='insult'?'Insulted our ruler in council.':'Threatened our House in council.'});
    if(kind==='insult')strainMarriage(s,rulerId,actorHouseId,'Humiliated our ruler despite our family bond.',{key:`insult:${s.turn}`});
  }
  if (kind === 'negotiation') return;
  r.speech ||= {};
  const old = r.speech[kind] || { count: 0, turn: 0 };
  r.speech[kind] = { count: Math.min(99, old.count + 1), turn: s.turn };
  if (['praise', 'apology', 'reassurance'].includes(kind)) {
    const threatened = borderThreat(s, rulerId, actorHouseId).score >= 20;
    const gain = threatened || r.trust < 0 || r.grievance > 25 ? 0 : Math.max(0, Math.min(2 - old.count, 4 - (r.wordGain || 0)));
    if (gain) { r.wordGain = (r.wordGain || 0) + gain; changeRelation(s, rulerId, actorHouseId, { opinion: gain }, 'Courteous words; deeds are still expected.'); }
  } else {
    // Fear is leverage, never friendship. Words alone cannot create military fear.
    const fear = kind === 'threat' && powerOf(planningView(s,rulerId), actorHouseId) > powerOf(s, rulerId) ? 4 : 0;
    changeRelation(s, rulerId, actorHouseId, { opinion: -3, trust: -2, grievance: 3, fear }, kind === 'threat' ? 'A threat made in council.' : 'An insult made in council.');
    recordPoliticalMemory(s, rulerId, actorHouseId, kind, `${houseName(s, actorHouseId)} ${kind === 'threat' ? 'threatened' : 'insulted'} our House in council: “${message.slice(0, 180)}”`, 8);
  }
}
export function applyGift(s, giver, receiver, resource, amount) {
  const r = relation(s, receiver, giver), k = kingdom(s, receiver);
  r.gifts ||= []; r.gifts = r.gifts.filter(g => s.turn - g.turn < 12);
  // Need is evaluated against stores before the transfer. Repeated gifts saturate.
  const need = k.resources[resource] - amount < 30;
  const factor = 1 / (1 + r.gifts.length * r.gifts.length);
  const opinion = Math.floor(Math.min(need ? 18 : 8, amount / 5) * factor);
  changeRelation(s, receiver, giver, { opinion, trust: need ? Math.floor(4 * factor) : 0, generosity: Math.floor(8 * factor) }, need ? `Relief supplied during a ${resource} shortage.` : 'Foreign aid received.');
  if(factor>=.2){
    emotionalEvent(s,receiver,giver,need?'relief':'aid',{scale:Math.min(1,amount/40)*factor,text:need?`Supplied ${amount} ${resource} when our stores were low.`:`Sent ${amount} ${resource} in aid.`});
    emotionalEvent(s,giver,receiver,'support',{text:'Supported this House with our own resources.'});
  }
  r.gifts.push({ turn: s.turn, resource, amount }); r.gifts = r.gifts.slice(-12);
  if (need) recordPoliticalMemory(s, receiver, giver, 'relief', `${houseName(s, giver)} supplied ${amount} ${resource} during our shortage.`, 9);
  else recordSharedDeed(s,receiver,giver,'gift',`${houseName(s,giver)} sent ${amount} ${resource} to ${houseName(s,receiver)} as a gift.`);
}

export function grossProduction(s,owner) { return productionPlan(s,owner).gross; }
export function recordTrade(s, from, to, resource, amount, kind = 'exchange') {
  if (!amount) return;
  if(kind==='war-aid')recordSharedDeed(s,to,from,kind,`${houseName(s,from)} sent ${amount} ${resource} to ${houseName(s,to)} as war aid.`);
  if(['recurring','ai-trade'].includes(kind)&&amount>=10&&!atWar(s,from,to))emotionalEvent(s,to,from,'cooperation',{text:`A dependable ${resource} shipment arrived.`});
  const history = s.diplomacy.tradeHistory;
  history.push({ turn: s.turn, from, to, resource, amount, kind });
  s.diplomacy.tradeHistory = history.filter(t => s.turn - t.turn < 12).slice(-120);
}
export function economicRelationship(s, observer, subject, production=grossProduction(s,observer)) {
  const trades = (s.diplomacy?.tradeHistory || []).filter(t => s.turn - t.turn < 8 && [observer, subject].includes(t.from) && [observer, subject].includes(t.to));
  const imports = Object.fromEntries(RESOURCES.map(r => [r, trades.filter(t => t.to === observer && t.resource === r).reduce((n, t) => n + t.amount, 0)]));
  const exports = Object.fromEntries(RESOURCES.map(r => [r, trades.filter(t => t.from === observer && t.resource === r).reduce((n, t) => n + t.amount, 0)]));
  const dependency = Math.round(Math.max(0, ...RESOURCES.map(r => imports[r] / Math.max(1, production[r] * 8 + s.diplomacy.tradeHistory.filter(t=>t.to===observer&&t.resource===r&&s.turn-t.turn<8).reduce((n,t)=>n+t.amount,0)) * 100)));
  return { imports, exports, dependency, majorPartner: dependency >= 20, recent: trades.slice(-8), recurring: s.treaties.filter(t => t.type === 'recurring' && t.expires > s.turn && t.parties.includes(observer) && t.parties.includes(subject)).map(t => ({ intent: t.intent, expires: t.expires })) };
}
export function tradeBlocked(s, a, b) {
  return s.treaties.some(t => t.type === 'embargo' && t.expires > s.turn && ((t.parties.includes(a) && t.targetId === b) || (t.parties.includes(b) && t.targetId === a)));
}

export function borderThreat(s, observer, subject, survey=null) {
  s=planningView(s,observer);
  const border = survey?.border??Object.values(s.tiles).filter(t => t.owner === observer);
  const capital = survey?survey.capital:capitalOf(s, observer), forces = armiesOf(s, subject);
  const liege = !!vassalBond(s,subject,observer);
  const permitted = !!(treaty(s, observer, subject, 'alliance') || treaty(s, observer, subject, 'access') || treaty(s, observer, subject, 'vassalage'));
  const shared = s.kingdoms.filter(k => atWar(s, observer, k.id) && atWar(s, subject, k.id)).map(k => k.id);
  const recentCaptures = s.militaryEvents.filter(e => e.attacker === subject && e.action === 'capture' && s.turn-e.turn >= 0 && s.turn-e.turn <= 6 && s.tiles[e.tile]);
  const sharedVictories = permitted ? recentCaptures.filter(e => shared.includes(e.defender) && s.tiles[e.tile].owner === subject) : [];
  const losses = recentCaptures.filter(e => e.defender === observer);
  const previous = relation(s, observer, subject)?.observedArmyTiles || {};
  const borderDistanceOf = t => border.length ? Math.min(...border.map(b => distance(t, b))) : 100;
  const observed = forces.map(a => {
    const t = s.tiles[a.tile], before = s.tiles[previous[a.id]];
    const borderDistance = borderDistanceOf(t), capitalDistance = capital ? distance(t, capital) : 100;
    // Compare positions against the SAME border. A conquered border moves even
    // when an army holds its ground; that is neither approach nor withdrawal.
    const oldDistance = before ? borderDistanceOf(before) : null;
    const movement = a.remembered ? 'uncertain' : oldDistance === null ? 'unobserved'
      : borderDistance < oldDistance ? 'approaching' : borderDistance > oldDistance ? 'withdrawing'
      : 'holding';
    const sharedDestination = !!a.target && shared.includes(s.tiles[a.target]?.owner);
    const cooperating = liege || permitted && t.owner !== observer && (shared.includes(t.owner) || sharedDestination || sharedVictories.some(e => e.tile === a.tile));
    return { id: a.id, tile: a.tile, strength: Math.round(strength(a)*(a.confidence??1)), borderDistance, capitalDistance, inside: t.owner === observer, movement, sharedDestination, cooperating };
  });
  const nearby = observed.filter(a => a.borderDistance <= 3);
  const localPower = Math.max(20, powerOf(s, observer));
  let score = nearby.filter(a => !a.cooperating).reduce((n, a) => n + a.strength / localPower * (a.inside ? 28 : 20 / (1 + a.borderDistance)) * (a.capitalDistance <= 3 ? 1.4 : 1) * (permitted ? .45 : 1) * (a.movement === 'approaching' ? 1.2 : 1), 0);
  // An ally taking our common enemy's land is assistance, not expansion against us.
  const expansion = liege ? 0 : recentCaptures.filter(e => !sharedVictories.includes(e) && capital && distance(s.tiles[e.tile], capital) <= 8).length;
  score += expansion * 8;
  const k = kingdom(s, observer);
  score *= (marriageSupport(s,observer,subject)>0?.7:1) * (.7 + k.paranoia * .7) * (stationedAmbassador(s, subject, observer) ? .9 : 1);
  return { score: Math.round(clamp(score)), nearby, withdrawalObserved: observed.some(a => a.movement === 'withdrawing'),
    relativeStrength: Math.round(powerOf(s, subject) / Math.max(1, powerOf(s, observer)) * 10) / 10,
    permitted, liege, sharedEnemies: shared, recentConquests: expansion,
    losses: losses.map(e => ({tile:e.tile,turn:e.turn,capital:s.tiles[e.tile].capital===observer})),
    sharedVictories: sharedVictories.map(e => ({tile:e.tile,turn:e.turn,defender:e.defender})) };
}
export function diplomaticPriorities(s, owner) {
  s=planningView(s,owner);
  const k = kingdom(s, owner), tasks = [];
  const bond=s.treaties.find(t=>t.type==='vassalage'&&t.vassal===owner&&t.expires>s.turn);
  if(bond)tasks.push(`Serve ${houseName(s,bond.liege)} under our sworn vassalage and prepare forces for their lawful commands.`);
  if(k.resourcesUnknown&&k.confidantConcerns?.length)return k.confidantConcerns;
  if(k.resourcesUnknown)return ['Discuss commitments, trade, or mutual security with our court.'];
  const production = grossProduction(s, owner);
  for (const resource of RESOURCES) if (k.resources[resource] < (resource === 'food' ? 40 : 20)) tasks.push(`Acquire ${resource}; stores are low (${k.resources[resource]}).`);
  const threat = s.kingdoms.filter(o => o.id !== owner && alive(s, o.id)).map(o => ({ id: o.id, r: relation(s, owner, o.id) })).sort((a, b) => b.r.wariness - a.r.wariness)[0];
  if (threat?.r.wariness >= 20) tasks.push(`Protect our frontier from ${houseName(s, threat.id)}.`);
  const enemies = s.kingdoms.filter(o => atWar(s, owner, o.id));
  if (enemies.length > 1) tasks.push('Avoid a war on several fronts; seek peace with one enemy.');
  if (enemies[0]) tasks.push(`Weaken ${enemies[0].name} and obtain military support.`);
  const loss = s.militaryEvents.filter(e => e.defender === owner && e.action === 'capture' && s.tiles[e.tile]?.owner !== owner && !vassalBond(s,e.attacker,owner)).at(-1);
  if (loss) tasks.push(`Recover ${s.tiles[loss.tile].name || loss.tile}.`);
  if (!tasks.length) tasks.push(k.greed > .8 ? 'Secure profitable imports and preserve trade routes.' : k.ambition > .8 ? 'Gain territory and isolate vulnerable rivals.' : 'Preserve peace and dependable alliances.');
  if (production.iron < 8 && k.aggression > .5) tasks.push('Secure iron for a stronger army.');
  return tasks.slice(0, 4);
}
export function updatePoliticalState(s, { sendDispatches = true, deferRoutine = false } = {}) {
  const candidates=[];
  function routine(ruler,key,text,cooldown,actor,priority){
    if(deferRoutine)candidates.push({ruler,actor,key,text,cooldown,priority});
    else contact(s,ruler,key,text,cooldown,actor);
  }
  updateEmotions(s);
  const views=new Map(s.kingdoms.map(k=>[k.id,planningView(s,k.id)]));
  // The border, capital and production in a ruler's observation stay the
  // same throughout this pass. Discard the surveys before resolving orders.
  const surveys=new Map(),land=new Map();
  for(const t of Object.values(s.tiles))if(t.owner){
    if(!land.has(t.owner))land.set(t.owner,[]);
    land.get(t.owner).push(t);
  }
  for(const [id,view] of views)if(alive(s,id))surveys.set(id,{
    capital:capitalOf(view,id),border:Object.values(view.tiles).filter(t=>t.owner===id),
    production:grossProduction(view,id)
  });
  for (const observer of s.kingdoms) for (const subject of s.kingdoms) {
    const survey=surveys.get(observer.id);
    if (observer.id === subject.id || !survey || !surveys.has(subject.id)) continue;
    const view=views.get(observer.id),r=relation(s,observer.id,subject.id);
    const threat=borderThreat(view,observer.id,subject.id,survey);
    const economic=economicRelationship(view,observer.id,subject.id,survey.production);
    const wasWary = r.wariness;
    const newShared = threat.sharedEnemies.filter(id => !(r.sharedEnemies || []).includes(id));
    if (newShared.length) changeRelation(s, observer.id, subject.id, { opinion: 2 }, 'A shared enemy creates a limited common interest.');
    r.sharedEnemies = threat.sharedEnemies;
    r.movements = Object.fromEntries(threat.nearby.filter(a => ['approaching', 'withdrawing'].includes(a.movement)).slice(0, 80).map(a => [a.id, { direction: a.movement, turn: s.turn }]));
    const loss = threat.losses.filter(e=>e.turn===s.turn), victory = threat.sharedVictories.filter(e=>e.turn===s.turn);
    const reason = loss.length ? `${subject.name} captured ${loss.map(e=>s.tiles[e.tile].name||e.tile).join(', ')} from ${observer.name}.`
      : victory.length ? `${subject.name} captured land from our shared enemy in support of the war.`
      : threat.score < wasWary && threat.withdrawalObserved ? `${subject.name} forces withdrew from ${observer.name} territory.`
      : threat.score > wasWary && threat.nearby.some(a=>a.movement==='approaching'&&!a.cooperating) ? `${subject.name} armies approached ${observer.name} territory near ${capitalOf(s, observer.id)?.name || 'the frontier'}.`
      : 'Trade and military circumstances changed; border concern was reassessed.';
    changeRelation(s, observer.id, subject.id, { wariness: threat.score - r.wariness, dependency: economic.dependency - r.dependency, fear: clamp((threat.relativeStrength - 1) * 25 + threat.score * .35) - r.fear }, reason);
    const fresh = isHumanHouse(s,subject.id) && isAiHouse(s,observer.id);
    if (fresh && sendDispatches) {
      if (!threat.liege && loss.length) contact(s, observer.id, 'territory-loss', `Your forces captured ${loss.slice(-3).map(e=>`${s.tiles[e.tile].name||e.tile}${e.capital?', our capital':''}`).join('; ')}. This is a serious military loss for our House. We must confront what this defeat means for the war.`, 1, subject.id);
      else if (threat.score >= 20 && threat.score > wasWary + 8) contact(s, observer.id, 'border', `${subject.name}'s armies stand near ${observer.name}'s territory near ${capitalOf(s, observer.id)?.name || 'the frontier'}. Tell me their current purpose, Regent.`, 4, subject.id);
      else if (victory.length) routine(observer.id, 'shared-victory', `Your capture of ${victory.slice(-3).map(e=>s.tiles[e.tile].name||e.tile).join(', ')} has struck our common enemy. Your forces there are serving our shared war. Let us discuss the next objective.`, 1, subject.id, 75);
      else if (!threat.liege && wasWary >= 20 && threat.score < wasWary - 12) {
        if (threat.withdrawalObserved) routine(observer.id, 'withdrawal', `Our scouts observed ${subject.name}'s forces moving away from our frontier. We recognize that withdrawal.`, 4, subject.id, 35);
        else routine(observer.id, 'border-report', `Our current observations do not confirm the earlier concentration of ${subject.name}'s forces. Their current position is uncertain; we are seeking a fresh report.`, 4, subject.id, 60);
      }

      if (!threat.liege && threat.sharedEnemies.length && r.trust >= 0) routine(observer.id, 'shared-enemy', `${houseName(s, threat.sharedEnemies[0])} threatens us both. Shall we agree on actual military aid?`, 8, subject.id, 35);
      if (!threat.liege && r.trust > 40 && !atWar(s, observer.id, subject.id) && !treaty(s, observer.id, subject.id, 'alliance')) routine(observer.id, 'alliance', 'You have given us reason to rely on your word. Let us discuss an alliance and its obligations.', 10, subject.id, 20);
    }
    r.observedArmyTiles = Object.fromEntries(armiesOf(view, subject.id).slice(0, 80).map(a=>[a.id,a.tile]));
    r.observations = Object.fromEntries(armiesOf(view, subject.id).slice(0, 80).map(a => {
      const border=land.get(observer.id)||[];
      return [a.id, border.length ? Math.min(...border.map(t => distance(t, s.tiles[a.tile]))) : 100];
    }));
  }
  for (const k of s.kingdoms) {
    k.priorities = diplomaticPriorities(views.get(k.id), k.id);
    k.relationshipSummaries ||= {};
    for (const actor of humanControlledHouseIds(s).filter(id=>id!==k.id)) {
      const r=relation(s,k.id,actor),economic=economicRelationship(s,k.id,actor),name=houseName(s,actor);
      k.relationshipSummaries[actor]=`${k.name} views ${name} with ${r.trust<0?'distrust':r.trust>40?'confidence':'caution'}. ${r.wariness>=20?'Their forces threaten our frontier.':'No immediate border concentration.'} ${economic.majorPartner?'An important supplier.':'Trade dependence is limited.'} ${name} has kept ${kingdom(s,actor).reputation.kept} oaths and broken ${kingdom(s,actor).reputation.broken}. ${k.memories.filter(m=>m.subject===actor&&m.importance>=8&&m.verified!==false).slice(-3).map(m=>m.text).join(' ')}`.slice(0,900);
    }
    k.memorySummary = k.relationshipSummaries[PLAYER] || k.memories.filter(m=>m.importance>=8).slice(-3).map(m=>m.text).join(' ').slice(0,900);
  }
  updateAttitudes(s);
  return candidates;
}
export function relationDescriptions(s, rulerId, actorHouseId = PLAYER) {
  const r = relation(s, rulerId, actorHouseId), k = kingdom(s, rulerId), pending = s.pledges.find(p => p.debtor === actorHouseId && p.creditor === rulerId && p.status === 'pending');
  const posture=politicalAttitude(s,rulerId,actorHouseId);
  const personal=personalContext(s,rulerId,actorHouseId),marriage=marriageBetween(s,rulerId,actorHouseId);
  return [ ['Political attitude', posture.label], ['Personal feelings',personal.feelings.join(' · ')||'Still getting to know you'], ...(personal.bonds.length?[['Personal bonds',personal.bonds.join(' · ')]]:[]), ...(marriage?[['Family bond',`Royal marriage · ${marriage.status}`]]:[]), ['Current tone',posture.tone], ['Trust', r.trust < 0 ? 'Broken confidence' : r.trust >= 45 ? 'Dependable' : 'Cautious'], ['Trade', r.dependency >= 20 ? 'Important supplier' : r.dependency > 0 ? 'Occasional partner' : 'Limited exchange'], ['Military', r.wariness >= 50 ? 'Alarmed by your forces' : r.wariness >= 20 ? 'Concerned about the frontier' : 'No immediate border concern'], ['Reputation', r.reliability < 40 ? 'Unreliable promises' : r.reliability > 65 ? 'Proven word' : 'Still being judged'], ['Current interest', k.resourcesUnknown?'Private · Discuss cooperation or gather intelligence':k.priorities?.[0] || diplomaticPriorities(s, rulerId)[0]], ['Promise', pending ? `Awaiting your oath · turn ${pending.deadline}` : 'No outstanding oath'], ['Ambassador', stationedAmbassador(s, actorHouseId, rulerId) ? 'Present at court · 10 messages per turn; border concerns are easier to clarify' : 'No resident envoy'], ...(stationedAmbassador(s, actorHouseId, rulerId) ? [['Envoy report', 'Local shortages and priorities are reported above.']] : []) ];
}

export function ambassadorCapacity(s, owner = PLAYER) {
  const towns=settlements(s,owner);
  return towns.some(t=>t.chancery&&t.envoyOffice)?3:towns.some(t=>t.envoyOffice)?1:0;
}
function civilianPath(s, startId, endId) {
  // Immunity grants passage, not teleportation: mountains and water still block travel.
  const queue = [startId], came = new Map([[startId, null]]);
  for (let n = 0; n < queue.length; n++) {
    const id = queue[n];
    if (id === endId) { const path = []; let step = id; while (step !== startId) { path.unshift(step); step = came.get(step); } return path; }
    for (const t of neighbors(s, s.tiles[id])) if (passable(t) && !came.has(t.id)) { came.set(t.id, id); queue.push(t.id); }
  }
  return [];
}
export function recruitAmbassador(s, owner = PLAYER) {
  const k = kingdom(s, owner), home = capitalOf(s, owner), cost = { gold: 35, wood: 15 };
  if (s.outcome || !home || !ambassadorCapacity(s, owner)) return { ok: false, error: 'Build an Envoy Office in a settlement first.' };
  if (s.ambassadors.filter(a => a.owner === owner && a.status !== 'dead').length >= ambassadorCapacity(s, owner)) return { ok: false, error: 'Your ambassador capacity is full. A Royal Chancery supports three.' };
  if (k.commands < 1 || !canAfford(k, cost)) return { ok: false, error: 'Recruitment needs one order, 35 gold and 15 wood.' };
  pay(k, cost); k.commands--;
  const a = { id: `envoy-${s.nextId++}`, owner, tile: home.id, host: null, target: null, path: [], status: 'idle', detainedBy: null };
  s.ambassadors.push(a); return { ok: true, ambassadorId: a.id };
}
export function assignAmbassador(s, owner, id, host = null) {
  const a = s.ambassadors.find(a => a.id === id && a.owner === owner), capital = capitalOf(s, host || owner);
  if (s.outcome || !a || ['dead', 'detained'].includes(a.status) || !capital || (host && (host === owner || !alive(s, host)))) return { ok: false, error: 'This ambassador cannot take that assignment.' };
  const path = civilianPath(s, a.tile, capital.id);
  if (a.tile !== capital.id && !path.length) return { ok: false, error: 'There is no passable route to that capital.' };
  a.path = path; a.target = capital.id; a.host = host; a.status = path.length ? (host ? 'travelling' : 'returning') : (host ? 'stationed' : 'idle');
  return { ok: true };
}
export function ambassadorIncident(s, actor, id, action, confirmed = false) {
  const a = s.ambassadors.find(a => a.id === id), actions = ['passage', 'turn-away', 'expel', 'detain', 'release', 'execute'];
  if (s.outcome || !a || a.owner === actor || a.status === 'dead' || !actions.includes(action)) return { ok: false, error: 'No foreign ambassador can be addressed here.' };
  const control = a.detainedBy ? a.detainedBy === actor : s.tiles[a.tile]?.owner === actor || armiesOf(s, actor).some(force => distance(s.tiles[force.tile], s.tiles[a.tile]) <= 1);
  if (!control) return { ok: false, error: 'Your officials cannot reach this ambassador.' };
  if (action === 'execute' && !confirmed) return { ok: false, error: 'Execution requires explicit confirmation. Every House will remember this.' };
  if (action === 'release') {
    if (a.detainedBy !== actor) return { ok: false, error: 'This House is not holding that envoy.' };
    a.detainedBy = null; a.status = 'idle'; assignAmbassador(s, a.owner, a.id, null);
  } else if (action === 'detain') {
    if (!atWar(s, actor, a.owner)) return { ok: false, error: 'Ambassadors may only be detained during war.' };
    a.status = 'detained'; a.detainedBy = actor; a.path = [];
    changeRelation(s, a.owner, actor, { opinion: -8, grievance: 8 }, 'Our ambassador was detained during war.');
  } else if (action === 'execute') {
    a.status = 'dead'; a.path = []; a.host = null; a.target = null; a.detainedBy = null;
    kingdom(s, actor).reputation.envoysKilled++;
    s.diplomacy.incidents.push({ turn: s.turn, kind: 'execution', actor, victim: a.owner, ambassadorId: a.id });
    s.diplomacy.incidents = s.diplomacy.incidents.slice(-40);
    for (const observer of s.kingdoms.filter(k => k.id !== actor)) {
      const victim = observer.id === a.owner;
      changeRelation(s, observer.id, actor, { opinion: victim ? -80 : -Math.round(12 + observer.honor * 20), trust: victim ? -90 : -Math.round(15 + observer.honor * 25), grievance: victim ? 75 : 20, aggression: 40, fear: 10 }, `${houseName(s, actor)} executed an ambassador under diplomatic immunity.`);
      recordPoliticalMemory(s, observer.id, actor, 'ambassador-execution', `${houseName(s, actor)} executed ${houseName(s, a.owner)}'s ambassador.`, 10);
      if (isHumanHouse(s,actor)) contact(s, observer.id, `execution-${a.id}`, victim ? 'You killed the envoy who came under my protection. Our treaties are ashes. My banners will answer this crime.' : 'We have heard what happened to the ambassador. Do not expect our courts to forget it.', 100000, actor);
    }
    s.treaties = s.treaties.filter(t => !(t.parties.includes(actor) && t.parties.includes(a.owner)));
    declareWar(s, a.owner, actor);
    s.pledges.filter(p => p.debtor === actor && p.creditor === a.owner && p.status === 'pending').forEach(p => { p.breached = true; });
    log(s, `${houseName(s, actor)} executed ${houseName(s, a.owner)}'s ambassador.`, 'diplomacy');
  } else if (['turn-away', 'expel'].includes(action)) {
    if (a.status === 'detained') return { ok: false, error: 'Release the detained envoy first.' };
    assignAmbassador(s, a.owner, a.id, null);
    changeRelation(s, a.owner, actor, { opinion: -5, wariness: 5 }, 'Our ambassador was turned away.');
  }
  return { ok: true };
}
export function resolveAmbassadors(s) {
  for (const a of s.ambassadors) {
    if (['dead', 'detained'].includes(a.status)) continue;
    if (!alive(s, a.owner)) { a.status = 'idle'; a.path = []; a.host = null; continue; }
    if (a.host && (!alive(s, a.host) || capitalOf(s, a.host)?.id !== a.target)) assignAmbassador(s, a.owner, a.id, null);
    const office=Math.max(1,...settlements(s,a.owner).map(t=>buildingLevel(t,'envoyOffice')));
    const chancery=settlements(s,a.owner).some(t=>t.chancery&&t.envoyOffice);
    let budget = (chancery ? 12 : 9) + (office-1)*2+(hasRoyalDecree(s,a.owner,'influence')?1:0);
    while (a.path.length && budget > 0) {
      const next = s.tiles[a.path[0]], current = s.tiles[a.tile];
      if (!passable(next) || distance(current, next) !== 1) { a.path = []; a.status = 'idle'; a.host = null; break; }
      const cost = moveCost(current, next); if (cost > budget) break;
      a.tile = a.path.shift(); budget -= cost;
    }
    if (!a.path.length && ['travelling', 'returning'].includes(a.status)) {
      a.status = a.host && capitalOf(s, a.host)?.id === a.tile ? 'stationed' : 'idle';
      if (a.status === 'stationed' && isHumanHouse(s,a.owner)) {
        appendConversation(s, a.host, 'council', 'AMBASSADOR ARRIVED — 10 messages per turn with this court.', { unread: true, kind: 'ambassador', actorHouseId: a.owner });
        contact(s, a.host, 'ambassador-arrival', 'Your envoy has arrived safely. There is now a direct channel between our courts.', 2, a.owner);
      }
    }
  }
  // Recruit at most one foreign envoy per resolution; total unit count stays bounded.
  if (s.turn % 3 === 0) {
    const k = s.kingdoms.filter(k=>isAiHouse(s,k.id)).find(k => alive(s, k.id) && ambassadorCapacity(s, k.id) && !s.ambassadors.some(a => a.owner === k.id && a.status !== 'dead'));
    const host = k && s.kingdoms.filter(h=>h.id!==k.id&&alive(s,h.id)&&!atWar(s,k.id,h.id)).sort((a,b)=>relation(s,k.id,b.id).trust-relation(s,k.id,a.id).trust)[0];
    if (host) { const result=recruitAmbassador(s,k.id); if(result.ok)assignAmbassador(s,k.id,result.ambassadorId,host.id); }
  }
  s.ambassadors = s.ambassadors.filter(a => a.status !== 'dead' || s.diplomacy.incidents.slice(-12).some(e => e.ambassadorId === a.id));
}

export function validateLivingSave(s) {
  validateStories(s);
  const fail = () => { throw new Error('Damaged living diplomacy data.'); };
  const number = (v, max = 100000) => Number.isFinite(v) && v >= 0 && v <= max;
  const int = (v, max = 100000) => Number.isInteger(v) && number(v, max);
  const house = id => s.kingdoms.some(h => h.id === id);
  const list = (value, max) => Array.isArray(value) && value.length <= max;
  const object = v => v && typeof v === 'object' && !Array.isArray(v);
  const text = (v, max) => typeof v === 'string' && v.length <= max;
  const d = s.diplomacy;
  if (!object(d) || !object(d.messages) || !int(d.messages.turn) || !int(d.messages.regular, 5) || !object(d.messages.hosts) || Object.keys(d.messages.hosts).some(id => !house(id) || !int(d.messages.hosts[id], 10)) || !list(d.tradeHistory, 120) || !list(d.incidents, 40) || !list(d.warHistory, 80) || !int(d.processedTurn)) fail();
  if (!object(d.offers) || Object.keys(d.offers).some(id => !house(id))) fail();
  for (const offers of Object.values(d.offers)) if (!list(offers, 4) || offers.some(i => !object(i) || !INTENT_TYPES.includes(i.type) || !RESOURCES.includes(i.giveResource) || !RESOURCES.includes(i.receiveResource) || !int(i.giveAmount, 1000) || !int(i.receiveAmount, 1000) || !int(i.duration, 20) || i.duration < 1 || !text(i.targetId, 60))) fail();
  for(const offers of Object.values(d.offers))for(const i of offers)if(i.type==='MARRIAGE'&&!normalizeMarriageTerms(i))fail();
  if (s.presentation !== undefined && (!object(s.presentation) || typeof s.presentation.reducedEffects !== 'boolean')) fail();
  for (const t of d.tradeHistory) if (!object(t) || !int(t.turn) || !house(t.from) || !house(t.to) || !RESOURCES.includes(t.resource) || !int(t.amount, 1000) || !text(t.kind, 30)) fail();
  for (const e of d.warHistory) if (!object(e) || !int(e.id, 10000000) || !int(e.turn) || !house(e.attacker) || !house(e.defender)) fail();
  for (const e of d.incidents) if (!object(e) || !int(e.turn) || e.kind !== 'execution' || !house(e.actor) || !house(e.victim) || !text(e.ambassadorId, 60)) fail();
  for (const k of s.kingdoms) {
    if (!text(k.conversationSummary, 360) || !object(k.reputation) || !['kept', 'broken', 'envoysKilled'].every(key => int(k.reputation[key])) || !list(k.priorities, 4) || k.priorities.some(p => !text(p, 240))) fail();
    for (const r of Object.values(k.relations)) {
      if (!Object.keys(RELATION_DEFAULTS).every(key => number(r[key], 100)) || !list(r.history, 24) || !list(r.gifts, 12) || !int(r.wordGain, 4) || !int(r.unread, 99) || !object(r.speech) || !object(r.contacts) || !object(r.observations) || !list(r.sharedEnemies, s.kingdoms.length-2) || r.sharedEnemies.some(id => !house(id)) || !object(r.movements)) fail();
      if (!validateNegotiation(r.negotiation,s.turn)) fail();
      for (const h of r.history) if (!object(h) || !int(h.turn) || !text(h.reason, 220) || !object(h.changes) || Object.entries(h.changes).some(([key, value]) => !['opinion', 'trust', ...Object.keys(RELATION_DEFAULTS)].includes(key) || !Number.isFinite(value) || Math.abs(value) > 200)) fail();
      if (Object.entries(r.speech).some(([key, v]) => !['praise', 'apology', 'reassurance', 'insult', 'threat'].includes(key) || !object(v) || !int(v.count, 99) || !int(v.turn))) fail();
      if (Object.keys(r.contacts).length > 36 || Object.entries(r.contacts).some(([key, turn]) => !text(key, 100) || !int(turn))) fail();
      if (Object.keys(r.observations).length > 80 || Object.entries(r.observations).some(([key, n]) => !text(key, 60) || !number(n, 100))) fail();
      if (r.observedArmyTiles !== undefined && (!object(r.observedArmyTiles) || Object.keys(r.observedArmyTiles).length > 80 || Object.entries(r.observedArmyTiles).some(([id,tile]) => !text(id,60) || typeof tile !== 'string' || !s.tiles[tile]))) fail();
      if (Object.keys(r.movements).length > 80 || Object.entries(r.movements).some(([id, m]) => !text(id, 60) || !object(m) || !['approaching', 'withdrawing'].includes(m.direction) || !int(m.turn))) fail();
      for (const gift of r.gifts) if (!object(gift) || !int(gift.turn) || !RESOURCES.includes(gift.resource) || !int(gift.amount, 1000)) fail();
    }
    for (const {standing} of k.memories) {
      if(standing===undefined)continue; // Saves before event snapshots.
      if(!standing||![standing.trust,standing.opinion].every(n=>Number.isInteger(n)&&Math.abs(n)<=100)||
         typeof standing.allied!=='boolean'||typeof standing.atWar!=='boolean')fail();
    }
    for (const m of k.memories) if ((m.subject !== undefined && !house(m.subject)) || (m.kind !== undefined && !text(m.kind, 40)) || (m.verified !== undefined && typeof m.verified !== 'boolean')) fail();
  }
  if (!list(s.ambassadors, 40) || new Set(s.ambassadors.map(a => a.id)).size !== s.ambassadors.length) fail();
  for (const a of s.ambassadors) if (!object(a) || !text(a.id, 60) || !house(a.owner) || !s.tiles[a.tile] || (a.host !== null && !house(a.host)) || (a.target !== null && !s.tiles[a.target]) || !list(a.path, s.width*s.height) || a.path.some(id => !s.tiles[id]) || !['idle', 'travelling', 'returning', 'stationed', 'detained', 'dead'].includes(a.status) || (a.detainedBy !== null && !house(a.detainedBy)) || (a.status === 'detained' && !a.detainedBy)) fail();
  for (const t of Object.values(s.tiles)) for (const key of ['envoyOffice', 'chancery']) if (t[key] !== undefined && typeof t[key] !== 'boolean') fail();
  for (const p of s.pledges) {
    if (p.conditionHouseId !== undefined && p.conditionHouseId !== null && !house(p.conditionHouseId)) fail();
    if (p.trackedArmies !== undefined && (!list(p.trackedArmies, 500) || p.trackedArmies.some(id => !text(id, 60)))) fail();
    if (p.eventAfter !== undefined && !int(p.eventAfter, 10000000)) fail();
    if (p.lastVerified !== undefined && !int(p.lastVerified)) fail();
    if (p.triggered !== undefined && typeof p.triggered !== 'boolean') fail();
    if (p.activatedTurn !== undefined && p.activatedTurn !== null && !int(p.activatedTurn)) fail();
  }
  for (const t of s.treaties) {
    if (t.type === 'embargo' && (!house(t.targetId) || t.parties.includes(t.targetId))) fail();
    if (t.type === 'recurring') {
      const i = t.intent;
      if (!object(i) || !RESOURCES.includes(i.giveResource) || !RESOURCES.includes(i.receiveResource) || !int(i.giveAmount, 1000) || !int(i.receiveAmount, 1000) || !i.giveAmount || !i.receiveAmount || !t.parties.includes(t.payer) || !int(t.lastPaid)) fail();
    }
  }
  for (const [id, messages] of Object.entries(s.conversations)) {
    if (!house(id)) fail();
    for (const m of messages) if (m.kind !== undefined && !text(m.kind, 100)) fail();
  }
  if (JSON.stringify(d).length > 60000 || JSON.stringify(s.ambassadors).length > 80000) fail();
}
