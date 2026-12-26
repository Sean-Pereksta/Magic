import { recordPledgeStory, storyById, storyContext } from './stories.mjs';
import { advanceCourtInitiatives } from './initiative.mjs';
import { canPayRepair, finishRepair, retainRepair, repairOptions } from './reparations.mjs';
import { convictionView, stanceFor } from './convictions.mjs';
import { recordKingdomDevelopments } from './kingdom-developments.mjs';
import { normalizeItems } from './trade-package.mjs';
import { vassalBond, vassalMuster, vassalRole } from './vassal-role.mjs';
import { packageTrade, tradeItems, normalizePackage, itemCost, itemText, itemTotal, packageKey, scalePackage } from './trade-package.mjs';
import { resolveFleetMovement } from './naval.mjs';
import { militaryArmiesOf } from './core.mjs';
import { difficulty } from './difficulty.mjs';
import { musterGenerals, refreshGeneralCandidates, prepareGenerals } from './generals.mjs';
import { updateFealty, updateVassalProgress } from './vassals.mjs';
import { runStrategyTurn } from './strategy.mjs';
import { courtBusiness } from './court-business.mjs';
import { intelligenceReply, evaluateIntelligenceSale, commitIntelligenceSale } from './court-intelligence.mjs';
import { conversationWindow, dispatchContext } from './conversation-context.mjs';
import { warDesperation, capitulationCheck, qualitativeWarPosition, warOpening, ensureWarBaselines, desperateDiplomacy } from './war-desperation.mjs';
import { initiateCouncilDiscussions, allianceRenewalOutreach } from './alliance-council.mjs';
import { emotionalEvent, personalContext, personalOpening, personalWillingness } from './emotions.mjs';
import { MARRIAGE_FIELDS } from './marriage-discussion-state.mjs';
import { normalizeMarriageTerms, evaluateMarriage, commitMarriage, marriageContext, marriageReply, marriageSupport, resolveMarriages, advanceMarriageInvitations, strainMarriage } from './marriage.mjs';
import { planningView } from './ai-knowledge.mjs';
import { refreshKnowledge, knowledgeView } from './fog.mjs';
import { operationPledgeProgress, updateOperations, supplyOperation } from './operations.mjs';
import { operationFor, operationMember } from './cooperation-state.mjs';
import { isHumanHouse, isAiHouse, humanControlledHouseIds, court, resetMessages } from './house-control.mjs';
import { finishPlans, recordPlayerPlans } from './plans.mjs';
import { resolveEspionage, knownRelationships, visiblePlans, visibleOperations } from './espionage.mjs';
import { politicalAttitude, updateAttitudes } from './politics.mjs';
import { finishStrategyRound } from './strategy.mjs';
import { CAMPAIGN_HOUSES, UNITS, INTENT_TYPES, RESOURCES, RESOURCE_VALUES } from './data.mjs';
import { appendConversation, applyGift, borderThreat, changeRelation, contact, diplomaticPriorities, economicRelationship, grossProduction, recordPoliticalMemory, recordTrade, resolveAmbassadors, stationedAmbassador, tradeBlocked, updatePoliticalState } from './living.mjs';
import { createPlayerPromise, detectPromise, isPlayerPromise, playerPromiseCheck, promiseProgress } from './promises.mjs';
import { PLAYER, alive, armiesOf, atWar, buildCheck, canAfford, checkVictory, declareWar, distance, findPath, kingdom, log, makePeace, pay, rebuildTerritory, relation, remember, resolveEconomy, resolveMovement, settlements, strategyTurn, strength, treaty } from './core.mjs';
import { pendingEncounter, supportedOfflineCampaign } from './offline-encounters.mjs';
import { COMMERCIAL_TYPES, evaluateCommercial, tradeBriefing, isTradeDiscussion, parseCommercialOffer, explorationReply } from './trade-negotiation.mjs';

export const LABELS = { INTELLIGENCE: 'Purchase private intelligence report', MARRIAGE: 'Royal marriage settlement', ALLIANCE: 'Alliance', PEACE: 'Peace treaty', TRADE: 'Trade agreement', EXCHANGE: 'Resource exchange', AID: 'Gift / military aid', JOINT_WAR: 'Joint war', DEFEND: 'Defend a location', POSITION: 'Position an army', WITHDRAW: 'Withdraw troops', BUILD_DEFENSES: 'Build a fort', TERRITORY: 'Request a province', TRIBUTE: 'Demand tribute', VASSALAGE: 'Request allegiance', PROMISE: 'Promise a later payment', WAR: 'Declare war', BETRAY: 'Break treaties and declare war', RECURRING: 'Recurring resource trade', LOAN: 'Loan with repayment', NON_AGGRESSION: 'Non-aggression pact', ACCESS: 'Open borders / military access', EMBARGO: 'Embargo a third House', GUARANTEE: 'Guarantee independence', PLEDGE_WAR: 'Promise to enter a war', PLEDGE_ATTACK: 'Promise an attack', PLEDGE_DEFEND: 'Promise to defend a location', PLEDGE_WITHDRAW: 'Promise border withdrawal', PLEDGE_BUILD: 'Promise to build a fort', PLEDGE_PEACE: 'Promise not to attack' };
const VALUES = RESOURCE_VALUES;
import { aiResourceTrade, contractAnchors, contractCheck, economicNeeds, scheduleTrade, tradeRoute } from './trade.mjs';
const TYPES = new Set(INTENT_TYPES);
const FIELDS = new Set([...MARRIAGE_FIELDS, 'giveItems','receiveItems','type', 'targetId', 'giveResource', 'giveAmount', 'receiveResource', 'receiveAmount', 'duration', 'conditionHouseId', 'tradeKind']);
export function validateIntent(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value) || !TYPES.has(value.type) || Object.keys(value).some(k => !FIELDS.has(k))) return null;
  const i = { type: value.type, duration: value.duration ?? 10, giveResource: value.giveResource ?? 'gold', giveAmount: value.giveAmount ?? 0, receiveResource: value.receiveResource ?? 'food', receiveAmount: value.receiveAmount ?? 0, targetId: value.targetId ?? '' };
  if(value.type==='MARRIAGE'){if(value.tradeKind!==undefined)return null;const terms=normalizeMarriageTerms(value);if(!terms)return null;Object.assign(i,terms);}
  else if(MARRIAGE_FIELDS.some(key=>value[key]!==undefined))return null;
  if(value.tradeKind!==undefined){if(!['immediate','recurring','purchase','strategic','emergency','preferential'].includes(value.tradeKind))return null;i.tradeKind=value.tradeKind;}
  if (value.conditionHouseId !== undefined) i.conditionHouseId = value.conditionHouseId;
  if (i.conditionHouseId !== undefined && (typeof i.conditionHouseId !== 'string' || !CAMPAIGN_HOUSES.some(h => h.id === i.conditionHouseId) || !['PLEDGE_WAR', 'GUARANTEE'].includes(i.type))) return null;
  if (!Number.isInteger(i.duration) || i.duration < (isPlayerPromise(i) ? 1 : 2) || i.duration > 20 || !RESOURCES.includes(i.giveResource) || !RESOURCES.includes(i.receiveResource) || !Number.isInteger(i.giveAmount) || i.giveAmount < 0 || i.giveAmount > 1000 || !Number.isInteger(i.receiveAmount) || i.receiveAmount < 0 || i.receiveAmount > 1000 || typeof i.targetId !== 'string' || i.targetId.length > 60) return null;
  if(i.type==='AID'&&value.giveItems!==undefined){const items=normalizeItems(value.giveItems);if(!items||value.receiveItems!==undefined||i.receiveAmount)return null;i.giveItems=items;i.giveResource=items[0].resource;i.giveAmount=items[0].amount;return i;}
  if(packageTrade(i)){
    if(value.giveItems!==undefined)i.giveItems=value.giveItems;
    if(value.receiveItems!==undefined)i.receiveItems=value.receiveItems;
    return normalizePackage(i);
  }
  if(value.giveItems!==undefined||value.receiveItems!==undefined)return null;
  return i;
}
export function validateResponse(raw) {
  try {
    const out = typeof raw === 'string' ? JSON.parse(raw) : raw;
    if (!out || typeof out.reply !== 'string' || !out.reply.trim() || out.reply.length > 1600 || !Array.isArray(out.intents) || out.intents.length > 3 || !['warm', 'neutral', 'cold', 'hostile', 'guarded'].includes(out.tone)) return null;
    const intents = out.intents.map(validateIntent);
    if (intents.some(i => !i)) return null;
    const result = { reply: out.reply, intents, tone: out.tone };
    for (const key of ['proposal', 'counterProposal', 'promiseDetected']) {
      if (out[key] !== undefined && out[key] !== null) {
        const i = validateIntent(out[key]);
        if (!i || (key === 'promiseDetected' && !isPlayerPromise(i))) return null;
        result[key] = i;
      }
    }
    if (out.speechAct !== undefined) {
      if (!['statement', 'question', 'accept', 'reject', 'counteroffer', 'promise', 'warning', 'gratitude'].includes(out.speechAct)) return null;
      result.speechAct = out.speechAct;
    }
    for (const key of ['relationshipSignals', 'memoryCandidates']) if (out[key] !== undefined) {
      if (!Array.isArray(out[key]) || out[key].length > 4 || out[key].some(t => typeof t !== 'string' || t.length > 180)) return null;
      result[key] = out[key];
    }
    if (out.relationshipSummary !== undefined) {
      if (typeof out.relationshipSummary !== 'string' || out.relationshipSummary.length > 360) return null;
      result.relationshipSummary = out.relationshipSummary;
    }
    // Unknown model fields are discarded. In particular, no numeric deltas or actions survive.
    return result;
  } catch { return null; }
}
export function describeIntent(i) {
  if(i.type==='PEACE'&&i.targetId)return `Make peace with ${i.targetId} · ${i.duration} turns · Requires both warring Houses to agree`;
  if(i.type==='AID'&&i.giveItems)return `Gift / military aid · ${itemText(i.giveItems)} · Immediate`;
  if(packageTrade(i))return `${LABELS[i.type]} · Proposer gives ${itemText(tradeItems(i,'give'))} · Proposer receives ${itemText(tradeItems(i,'receive'))}${i.type==='RECURRING'?` each turn for ${i.duration} turns`:' now · Immediate'}`;
  if (i.type === 'INTELLIGENCE') return `Private intelligence report · Quote ${i.targetId} · Pay ${i.giveAmount} gold once on ratification · A dated report of approaches, not proof of an agreed conspiracy.`;
  if(i.type==='MARRIAGE')return `Royal marriage: proposer’s ${i.actorMember} and receiving House’s ${i.rulerMember} (adults) · ${i.giveAmount} ${i.giveResource} upfront · mutual peace for ${i.duration} turns${i.shipmentAmount?` · proposer sends ${i.shipmentAmount} ${i.shipmentResource} per turn for ${i.shipmentTurns} turns`:''}${i.defense?' · mutual defense: respond to an attack within 3 turns during the peace term':''}${i.trade?' · trade agreement for the peace term':''}. Breaches can strain or break the family bond.`;
  const timing = i.type === 'RECURRING' ? ' each turn' : isPlayerPromise(i) ? ' by the deadline' : ' now';
  const duration = ['EXCHANGE', 'AID', 'WAR', 'BETRAY', 'TRIBUTE', 'TERRITORY'].includes(i.type) ? 'Immediate' : `${i.duration} turn${i.duration === 1 ? '' : 's'}`;
  return `${LABELS[i.type]}${i.targetId ? ` · ${i.targetId}` : ''}${i.giveAmount ? ` · Proposer gives ${i.giveAmount} ${i.giveResource}${timing}` : ''}${i.receiveAmount ? ` · Proposer receives ${i.receiveAmount} ${i.receiveResource}${i.type === 'LOAN' ? ' on the deadline' : i.type === 'RECURRING' ? ' each turn' : ' now'}` : ''} · ${duration}${i.conditionHouseId || i.type === 'GUARANTEE' ? ` · only if ${i.conditionHouseId || i.targetId} attacks this House` : ''}`;
}
export function dealFactors(s, rulerId, i, actorHouseId = PLAYER) {
  const r = relation(s, rulerId, actorHouseId), k = kingdom(s, rulerId), military = borderThreat(s, rulerId, actorHouseId), economic = economicRelationship(s, rulerId, actorHouseId);
  const position = stanceFor(s,rulerId,actorHouseId,i);
  const factors = position ? [position.explanation] : [];
  if (r.trust < 0) factors.push('Broken confidence makes future obligations costly.');
  if ((r.grievance || 0) > 25) factors.push('Past hostilities have left serious grievances.');
  if (military.score >= 20) factors.push('Your armies are concentrated near our frontier.');
  if (k.resources[i.giveResource] < 40 && i.giveAmount) factors.push(`We need the offered ${i.giveResource}.`);
  if (k.resources[i.receiveResource] < 60 && i.receiveAmount) factors.push(`Our ${i.receiveResource} stores are too scarce to part with cheaply.`);
  if (economic.majorPartner) factors.push('Your House supplies an important share of our imports.');
  if (military.sharedEnemies.length) factors.push('We face a shared enemy.');
  if ((r.reliability ?? 50) > 60) factors.push('Your House has honored its previous promises.');
  if (k.greed > .8) factors.push('Profitable, immediate payment carries great weight at this court.');
  return factors.slice(0, 6);
}
export function evaluateDeal(s, rulerId, raw, actorHouseId = PLAYER, { consentingHuman = false, allowCounter = true, formalSupport = false } = {}) {
  const intent = validateIntent(raw), k = kingdom(s, rulerId), player = kingdom(s, actorHouseId);
  const factors = intent && k && rulerId !== actorHouseId && !COMMERCIAL_TYPES.has(intent.type) ? dealFactors(s, rulerId, intent, actorHouseId) : [];
  const reject = reason => ({ status: 'reject', reason, intent, factors });
  if (s.outcome) return reject('The campaign is over.');
  if (!intent || !k || rulerId === actorHouseId || !alive(s, rulerId)) return reject('The proposed terms are invalid.');
  if(intent.type==='PEACE'&&intent.targetId)return reject('Use Offer / Request to ask this ruler to make peace with a third faction.');
  if (intent.type === 'INTELLIGENCE') return evaluateIntelligenceSale(s, rulerId, intent, actorHouseId);
  if(intent.type==='MARRIAGE')return evaluateMarriage(s,rulerId,intent,actorHouseId,{consentingHuman});
  const wartime=atWar(s,actorHouseId,rulerId), war=wartime?warDesperation(s,rulerId,actorHouseId):null;
  const surrender=wartime&&intent.type==='VASSALAGE'?capitulationCheck(s,rulerId,actorHouseId,intent):null;
  const i = intent, r = relation(s, rulerId, actorHouseId);
  if (!isPlayerPromise(i) && !canAfford(player, packageTrade(i)||i.type==='AID'&&i.giveItems?itemCost(tradeItems(i,'give')):{ [i.giveResource]: i.giveAmount })) return reject('Your treasury cannot cover this offer.');
  if (i.type !== 'LOAN' && !canAfford(k, packageTrade(i)?itemCost(tradeItems(i,'receive')):{ [i.receiveResource]: i.receiveAmount })) return reject('That house does not possess the requested resources.');
  if (!['EXCHANGE', 'TRIBUTE', 'RECURRING', 'LOAN'].includes(i.type) && i.receiveAmount !== 0) return reject('Use an exchange, recurring trade, loan or tribute to specify received resources.');
  if (['WAR', 'BETRAY', 'WITHDRAW', 'TRIBUTE', 'PROMISE'].includes(i.type) && i.type !== 'PROMISE' && i.giveAmount !== 0) return reject('This action does not accept an upfront payment.');
  if (['ALLIANCE', 'TRADE', 'VASSALAGE', 'DEFEND', 'POSITION', 'BUILD_DEFENSES', 'TERRITORY', 'PROMISE', 'RECURRING', 'LOAN', 'NON_AGGRESSION', 'ACCESS', 'EMBARGO', 'GUARANTEE', 'PLEDGE_WAR', 'PLEDGE_ATTACK', 'PLEDGE_DEFEND', 'PLEDGE_WITHDRAW', 'PLEDGE_BUILD', 'PLEDGE_PEACE'].includes(i.type) && wartime && !(i.type==='VASSALAGE'&&surrender?.eligible) && !(i.type==='TERRITORY'&&war?.score>=55)) return reject(i.type==='VASSALAGE'?'Negotiate peace before requesting allegiance. Capitulation requires material military collapse.':'Negotiate peace before making this agreement.');
  if (isPlayerPromise(i)) {
    const error = playerPromiseCheck(s, rulerId, i, actorHouseId);
    return error ? reject(error) : { status: 'accept', reason: `Give your word only after reviewing this oath. It is due on turn ${s.turn + i.duration}; words alone will not fulfill it.`, intent, factors };
  }
  if (['EXCHANGE', 'TRADE', 'RECURRING', 'LOAN'].includes(i.type) && tradeBlocked(s, actorHouseId, rulerId)) return reject('An active embargo prevents this economic agreement.');
  if (['WAR', 'BETRAY'].includes(i.type)) {
    if (atWar(s, actorHouseId, rulerId)) return reject('You are already at war.');
    return { status: 'accept', reason: treaty(s, actorHouseId, rulerId) ? 'This breaks your treaties and damages your reputation with every house.' : 'Hostilities open borders for invasion. Armies still need marching orders.', intent };
  }
  if (i.type === 'PEACE' && !atWar(s, actorHouseId, rulerId)) return reject('You are already at peace.');
  const treatyType = { ALLIANCE: 'alliance', TRADE: 'trade', VASSALAGE: 'vassalage', NON_AGGRESSION: 'non-aggression', ACCESS: 'access', RECURRING: 'recurring' }[i.type];
  if (treatyType && treatyType!=='recurring' && treaty(s, actorHouseId, rulerId, treatyType)) return reject('This agreement is already active.');
  if(surrender){
    if(!surrender.eligible||!consentingHuman&&!surrender.willing)return reject(surrender.reason);
    return {status:'accept',reason:surrender.reason,intent,factors,capitulation:true};
  }
  if (i.type === 'AID') {
    if (i.giveAmount < 10) return reject('A meaningful gift is at least 10 resources.');
    if (k.lastGiftTurn === s.turn && !formalSupport) return reject('This ruler has already received a gift this turn.');
    return { status: 'accept', reason: 'Aid matters most during genuine need. Repeated gifts quickly lose diplomatic influence.', intent };
  }
  if (['EXCHANGE', 'RECURRING'].includes(i.type) && (!tradeItems(i,'give').length||!tradeItems(i,'receive').length||tradeItems(i,'give').some(x=>tradeItems(i,'receive').some(y=>y.resource===x.resource)))) return reject('Offer positive resource amounts on both sides, with each resource on only one side.');
  if(i.type==='EXCHANGE'&&!tradeRoute(s,actorHouseId,rulerId).safe)return reject('No safe trade route is available.');
  if(i.type==='RECURRING'&&s.treaties.some(t=>t.type==='recurring'&&t.expires>s.turn&&t.parties.includes(actorHouseId)&&t.parties.includes(rulerId)&&packageKey(t.intent)===packageKey(i)))return reject('An identical supply agreement is already active.');
  if(i.type==='RECURRING'){
    const why=contractCheck(s,actorHouseId,rulerId,i);
    if(why){
      if(allowCounter&&!consentingHuman&&!['strategic','preferential'].includes(i.tradeKind)){
        const scale=Math.min(1,12/Math.max(itemTotal(tradeItems(i,'give')),itemTotal(tradeItems(i,'receive'))));
        const trial={...scalePackage(i,scale),type:'EXCHANGE',tradeKind:'immediate',duration:2};
        const v=evaluateDeal(s,rulerId,trial,actorHouseId,{allowCounter:false});
        if(v.status==='accept')return {status:'counter',intent,counter:v.intent,factors:[why],reason:`${why} A small immediate exchange is possible instead; it does not create a recurring contract.`};
      }
      return reject(why);
    }
  }
  if(i.tradeKind==='purchase'&&![...tradeItems(i,'give'),...tradeItems(i,'receive')].some(x=>x.resource==='gold'))return reject('A purchase must include gold.');
  if(['strategic','preferential','recurring'].includes(i.tradeKind)&&i.type!=='RECURRING')return reject('These supply terms require a recurring contract.');
  if (i.type === 'LOAN' && (i.giveAmount < 10 || i.receiveResource !== i.giveResource || i.receiveAmount < i.giveAmount || i.receiveAmount > Math.floor(i.giveAmount * 1.5))) return reject('A loan needs at least 10 resources and repayment of 100–150% in the same resource.');
  if (i.type === 'LOAN' && s.pledges.some(p => p.debtor === rulerId && p.creditor === actorHouseId && p.status === 'pending' && p.loan)) return reject('This House must repay its existing loan first.');
  if (i.type === 'EMBARGO') {
    if (!alive(s, i.targetId) || [actorHouseId, rulerId].includes(i.targetId)) return reject('Choose a third surviving House to embargo.');
    if (!consentingHuman && treaty(s, rulerId, i.targetId, 'alliance')) return reject('We will not embargo our ally.');
    if (s.treaties.some(t => t.type === 'embargo' && t.expires > s.turn && t.parties.includes(actorHouseId) && t.parties.includes(rulerId) && t.targetId === i.targetId)) return reject('This embargo is already active.');
  }
  if (i.type === 'TRIBUTE' && !i.receiveAmount) return reject('Specify the tribute you demand.');
  if(COMMERCIAL_TYPES.has(i.type)){
    if(consentingHuman)return {status:'accept',reason:'Both rulers must accept these exact terms.',intent,factors};
    return evaluateCommercial(s,rulerId,i,actorHouseId,candidate=>evaluateDeal(s,rulerId,candidate,actorHouseId,{allowCounter:false}),allowCounter);
  }
  const known=planningView(s,rulerId);
  const playerPower = militaryArmiesOf(known, actorHouseId).reduce((n, a) => n + strength(a), 0), rulerPower = militaryArmiesOf(s, rulerId).reduce((n, a) => n + strength(a), 0);
  if (i.type === 'VASSALAGE' && !consentingHuman && (playerPower < rulerPower * 1.8 || settlements(known, actorHouseId).length < 2)) return reject('Allegiance requires at least two settlements and overwhelming military strength.');
  if (i.type === 'ALLIANCE' && !consentingHuman && r.trust < 0 && (k.honor >= .6 || r.trust < -60)) return reject('Rebuild trust before requesting an alliance.');
  if (i.type === 'TERRITORY') {
    const t = s.tiles[i.targetId];
    if (!t || t.owner !== rulerId || t.capital || !['city', 'town', 'fort'].includes(t.building) || t.project) return reject('Choose a completed frontier town or fort. Capitals cannot be ceded.');
    if (['city', 'town'].includes(t.building) && settlements(s, rulerId).length < 2) return reject('A ruler never sells their last settlement.');
    if (armiesOf(s, rulerId).some(a => a.tile === t.id)) return reject('The ruler will not cede an occupied garrison.');
    if (!Object.values(s.tiles).some(n => n.owner === actorHouseId && distance(n, t) === 1)) return reject('The province must adjoin your land.');
  }
  if (i.type === 'JOINT_WAR') {
    if (!kingdom(s, i.targetId) || [actorHouseId, rulerId].includes(i.targetId) || !alive(s, i.targetId)) return reject('Choose a third surviving house.');
    if (treaty(s, rulerId, i.targetId) || treaty(s, actorHouseId, i.targetId)) return reject('Existing treaties forbid this joint invasion.');
    if (s.pledges.some(p => p.status === 'pending' && p.debtor === rulerId && p.intent.type === i.type)) return reject('This house already has a joint-war commitment.');
    if (!rulerPower) return reject('This ruler has no army to commit.');
  }
  if (['DEFEND', 'POSITION', 'BUILD_DEFENSES'].includes(i.type)) {
    const target = s.tiles[i.targetId];
    if (!target) return reject('Choose a real map tile.');
    if (!treaty(s, actorHouseId, rulerId, 'alliance')&&!treaty(s, actorHouseId, rulerId, 'vassalage')) return reject('An alliance is required for coordinated military orders.');
    if (s.pledges.some(p => p.debtor === rulerId && p.status === 'pending' && ['DEFEND', 'POSITION', 'BUILD_DEFENSES'].includes(p.intent.type))) return reject('This house is already carrying out a military pledge.');
    if (i.type === 'DEFEND' && (target.owner !== actorHouseId)) return reject('Select a location in your territory to defend.');
    if (i.type === 'BUILD_DEFENSES') {
      const why = buildCheck(s, rulerId, target.id, 'fort'); if (why) return reject(why);
    } else {
      const reachable = armiesOf(s, rulerId).some(a => a.tile === target.id || findPath(known, a.tile, target.id, rulerId).length > 0);
      if (!reachable) return reject('No army can legally reach that destination.');
    }
  }
  if (i.type === 'WITHDRAW' && !armiesOf(s, rulerId).some(a => s.tiles[a.tile].owner === actorHouseId)) return reject('There are no troops of this house in your territory.');
  if (consentingHuman) return { status: 'accept', reason: 'Both rulers must accept these exact terms.', intent, factors };
  let threshold = { ALLIANCE: 85, PEACE: 30, TRADE: 32, EXCHANGE: 0, JOINT_WAR: 105, DEFEND: 45, POSITION: 40, WITHDRAW: 0, BUILD_DEFENSES: 80, TRIBUTE: 30, VASSALAGE: 120, TERRITORY: 500, NON_AGGRESSION: 35, ACCESS: 50, RECURRING: 0, LOAN: 0, EMBARGO: 70 }[i.type] ?? 9999;
  const military = borderThreat(s, rulerId, actorHouseId), economic = economicRelationship(s, rulerId, actorHouseId);
  const scarcity = resource => k.resources[resource] < 40 ? 1.8 : k.resources[resource] < 80 ? 1.2 : 1;
  const material = i.giveAmount * VALUES[i.giveResource] * scarcity(i.giveResource) - i.receiveAmount * VALUES[i.receiveResource] * scarcity(i.receiveResource);
  let utility = material * (.7 + k.greed * .35) + r.opinion * .5 + r.trust * (.4 + k.honor * .6) + economic.dependency * .3 - (r.grievance || 0) * k.honor * .4 - military.score * k.paranoia * .4 + ((r.reliability ?? 50) - 50) * k.honor * .35;
  utility += difficulty(s).negotiation;
  if (!consentingHuman) utility += stanceFor(s,rulerId,actorHouseId,i)?.weight || 0;
  utility += ((r.respect ?? 15) - 15) * .1 + (r.generosity || 0) * .1 - (r.aggression || 0) * k.paranoia * .1;
  if(['ALLIANCE','DEFEND','POSITION','BUILD_DEFENSES','JOINT_WAR','ACCESS'].includes(i.type))utility+=personalWillingness(s,rulerId,actorHouseId)+marriageSupport(s,rulerId,actorHouseId);
  if (military.sharedEnemies.length) utility += 12 + k.ambition * 8;
  if (i.type === 'JOINT_WAR') utility += atWar(s, rulerId, i.targetId) ? 25 : -economicRelationship(s, rulerId, i.targetId).dependency;
  if (i.type === 'EMBARGO') utility -= economicRelationship(s, rulerId, i.targetId).dependency * 2;
  if (i.type === 'ALLIANCE') utility += k.honor * 20 - k.paranoia * 12;
  if (i.type === 'PEACE') {utility += (playerPower - rulerPower) * .7;if(war?.score>=55)utility=Math.max(utility,threshold);}
  if(i.type==='TRIBUTE'&&war?.score>=55)utility+=(war.score-30)*2;
  if(i.type==='TERRITORY'&&war?.score>=55)utility+=(war.score-30)*6;
  if (i.type === 'JOINT_WAR') utility += k.aggression * 30;
  if (['TRIBUTE', 'VASSALAGE'].includes(i.type)) utility += (playerPower - rulerPower) * .7 + (r.fear || 0) * .25;
  if (i.type === 'WITHDRAW' && !atWar(s, actorHouseId, rulerId)) utility = 100;
  if (i.type === 'LOAN') utility = i.giveAmount - (i.receiveAmount - i.giveAmount) * (2 + k.greed);
  if (utility >= threshold) return { status: 'accept', reason: `${factors.slice(0, 2).join(' ')} The council accepts these terms; ratification makes them binding.`.trim(), intent, factors };
  if (['TRIBUTE', 'VASSALAGE', 'WITHDRAW'].includes(i.type)) return reject('Your leverage does not justify this demand.');
  const extra = Math.ceil((threshold - utility) / (VALUES[i.giveResource] * (['EXCHANGE', 'RECURRING'].includes(i.type) ? 1 : .7 + k.greed * .35))) + 2;
  const counter = { ...i, giveAmount: i.giveAmount + extra };
  if (counter.giveAmount <= 1000) return { status: 'counter', reason: `${factors.slice(0, 2).join(' ')} We can accept ${counter.giveAmount} ${counter.giveResource}${i.type === 'RECURRING' ? ' each turn' : ' upfront'} for these obligations.`.trim(), intent, counter, factors };
  return reject('The terms are too costly for this house.');
}

function addTreaty(s, a, b, type, duration) {
  s.treaties.push({ id: `treaty-${s.nextId++}`, type, parties: [a, b], expires: s.turn + duration });
}
export function commitDeal(s, rulerId, raw, actorHouseId = PLAYER, options = {}) {
  if (isHumanHouse(s, rulerId) && s.controllers && !options.consentingHuman && !['WAR','BETRAY'].includes(raw?.type)) return {ok:false,error:'The receiving human ruler must accept this proposal.'};
  const verdict = evaluateDeal(s, rulerId, raw, actorHouseId, options);
  if (verdict.status !== 'accept') return { ok: false, error: verdict.reason };
  const i = verdict.intent, k = kingdom(s, rulerId), player = kingdom(s, actorHouseId);
  if(i.type==='MARRIAGE')return commitMarriage(s,rulerId,i,actorHouseId);
  if (i.type === 'INTELLIGENCE') {
    const purchase = commitIntelligenceSale(s, rulerId, i, actorHouseId);
    if (purchase.ok) {
      appendConversation(s, rulerId, 'ruler', purchase.report, { actorHouseId, kind: 'intelligence-report' });
      log(s, `A private intelligence report from ${k.name} was purchased.`, 'diplomacy', { audience: [actorHouseId, rulerId] });
    }
    return purchase;
  }
  if(i.type==='AID'&&i.giveItems){const cost=itemCost(i.giveItems);pay(player,cost);pay(k,cost,1);}
  else if(packageTrade(i)){
    const give=itemCost(tradeItems(i,'give')),receive=itemCost(tradeItems(i,'receive'));
    pay(player,give);pay(k,receive);pay(k,give,1);pay(player,receive,1);
  }
  else if (!isPlayerPromise(i)) { pay(player, { [i.giveResource]: i.giveAmount }); pay(k, { [i.giveResource]: i.giveAmount }, 1); }
  if (!packageTrade(i) && i.receiveAmount && i.type !== 'LOAN') { pay(k, { [i.receiveResource]: i.receiveAmount }); pay(player, { [i.receiveResource]: i.receiveAmount }, 1); }
  if (['WAR', 'BETRAY'].includes(i.type)) declareWar(s, actorHouseId, rulerId);
  if (i.type === 'PEACE') { makePeace(s, actorHouseId, rulerId); addTreaty(s, actorHouseId, rulerId, 'peace', i.duration); }
  const type = { ALLIANCE: 'alliance', TRADE: 'trade', VASSALAGE: 'vassalage', NON_AGGRESSION: 'non-aggression', ACCESS: 'access', RECURRING: 'recurring' }[i.type];
  if (['VASSALAGE','TERRITORY'].includes(i.type)&&atWar(s,actorHouseId,rulerId)) {makePeace(s,actorHouseId,rulerId);addTreaty(s,actorHouseId,rulerId,'peace',i.duration);}
  if (type) addTreaty(s, actorHouseId, rulerId, type, i.duration);
  if(type==='vassalage'){
    Object.assign(s.treaties.at(-1),{liege:actorHouseId,vassal:rulerId});
    changeRelation(s,rulerId,actorHouseId,{wariness:-(relation(s,rulerId,actorHouseId).wariness||0)},'The sworn liege has military access; their presence is not a border threat.');
    updateFealty(s,{allowRebellion:false});updateAttitudes(s);
  }
  if(type==='alliance')for(const observer of s.kingdoms.filter(h=>![actorHouseId,rulerId].includes(h.id)&&atWar(s,h.id,rulerId)))
    if(relation(s,observer.id,actorHouseId)?.personal?.feelings.attachment>=25)emotionalEvent(s,observer.id,actorHouseId,'jealousy',{key:`alliance:${s.turn}:${rulerId}`,text:`Joined in alliance with our rival, ${k.name}.`});
  if (i.type === 'TERRITORY') { stateTransfer(s, i.targetId, actorHouseId); }
  if (i.type === 'AID') { k.lastGiftTurn = s.turn; for(const x of i.giveItems||[{resource:i.giveResource,amount:i.giveAmount}])applyGift(s, actorHouseId, rulerId, x.resource, x.amount); }
  if(packageTrade(i)){for(const x of tradeItems(i,'give'))recordTrade(s,actorHouseId,rulerId,x.resource,x.amount,i.type.toLowerCase());for(const x of tradeItems(i,'receive'))recordTrade(s,rulerId,actorHouseId,x.resource,x.amount,i.type.toLowerCase());}
  if (!packageTrade(i) && !isPlayerPromise(i) && i.giveAmount) for(const x of i.giveItems||[{resource:i.giveResource,amount:i.giveAmount}])recordTrade(s, actorHouseId, rulerId, x.resource, x.amount, i.type.toLowerCase());
  if (!packageTrade(i) && i.receiveAmount && i.type !== 'LOAN') recordTrade(s, rulerId, actorHouseId, i.receiveResource, i.receiveAmount, i.type.toLowerCase());
  if (['TRIBUTE', 'VASSALAGE'].includes(i.type)) emotionalEvent(s,rulerId,actorHouseId,'coercion',{scale:Math.max(.5,Math.min(2,i.receiveAmount/100)),text:'Forced tribute or submission from our House.'});
  if (['TRIBUTE', 'VASSALAGE'].includes(i.type)) changeRelation(s, rulerId, actorHouseId, { fear: 10, trust: -5, opinion: -8, grievance: 10 }, 'Coercion secured concessions, not friendship.');
  if (isPlayerPromise(i)) createPlayerPromise(s, rulerId, i, actorHouseId);
  if (i.type === 'RECURRING') { const route=tradeRoute(s,actorHouseId,rulerId);if(i.tradeKind==='preferential')route.fee=0;Object.assign(s.treaties.at(-1), { intent: i, payer: actorHouseId, lastPaid: s.turn, anchors: contractAnchors(s,actorHouseId,rulerId), legacyRoute:false, routeStatus:route.status });for(const party of [player,k])pay(party,{gold:route.fee}); }
  if (i.type === 'EMBARGO') {
    addTreaty(s, actorHouseId, rulerId, 'embargo', i.duration); s.treaties.at(-1).targetId = i.targetId;
    s.treaties = s.treaties.filter(t => !(['trade', 'recurring'].includes(t.type) && t.parties.includes(i.targetId) && t.parties.some(id => [actorHouseId, rulerId].includes(id))));
    changeRelation(s, i.targetId, actorHouseId, { opinion: -15, grievance: 12 }, 'A ruler organized a trade embargo.');
  }
  if (i.type === 'LOAN') s.pledges.push({ id: `pledge-${s.nextId++}`, debtor: rulerId, creditor: actorHouseId, intent: { ...i, type: 'PROMISE', giveAmount: i.receiveAmount, giveResource: i.giveResource, receiveAmount: 0 }, created: s.turn, deadline: s.turn + i.duration, status: 'pending', delivered: false, held: 0, breached: false, loan: true });
  if (['JOINT_WAR', 'DEFEND', 'POSITION', 'WITHDRAW', 'BUILD_DEFENSES'].includes(i.type)) {
    const pendingWarParties=[];
    if (i.type === 'JOINT_WAR') for(const party of [actorHouseId,rulerId]){
      if(s.sequential&&s.sequential.order[s.sequential.index]!==party&&!atWar(s,party,i.targetId))pendingWarParties.push(party);
      else declareWar(s,party,i.targetId);
    }
    s.pledges.push({ id: `pledge-${s.nextId++}`, debtor: rulerId, creditor: actorHouseId, eventAfter: s.nextId - 1, intent: i, deadline: s.turn + i.duration, status: 'pending', delivered: false, created: s.turn, held: 0, breached: false,...(pendingWarParties.length?{pendingWarParties}:{}) });
  }
  recordPoliticalMemory(s, rulerId, actorHouseId, 'agreement', packageTrade(i)?`${LABELS[i.type]} agreed with ${player.name}; ${itemText(tradeItems(i,'give'))} for ${itemText(tradeItems(i,'receive'))}.`:`${LABELS[i.type]} agreed with ${player.name}; ${i.giveAmount} ${i.giveResource}${i.type === 'PROMISE' ? ' promised' : ' paid'}.`, 7, i.type);
  log(s, `${LABELS[i.type]} with ${k.name} ratified.`, 'diplomacy', {audience:[actorHouseId,rulerId]});
  if(isHumanHouse(s,actorHouseId))court(s,actorHouseId).offers[rulerId]=[];
  return { ok: true };
}
export function activateWarCommitments(s,owner){
  if(s.sequential&&s.sequential.order[s.sequential.index]!==owner)return;
  for(const p of s.pledges.filter(p=>p.formalProposalId&&p.debtor===owner&&p.status==='pending'&&isAiHouse(s,owner))){
    const target=p.intent.type==='PLEDGE_WAR'?p.intent.targetId:p.intent.type==='PLEDGE_ATTACK'?p.targetOwner:null;
    if(target&&!atWar(s,owner,target)&&!['alliance','vassalage','peace','non-aggression'].some(type=>treaty(s,owner,target,type)))declareWar(s,owner,target);
    if(p.intent.type==='PROMISE'&&!p.delivered)deliverPledge(s,p.id,owner);
  }
  for(const p of s.pledges.filter(p=>p.status==='pending'&&p.pendingWarParties?.includes(owner))){
    p.pendingWarParties=p.pendingWarParties.filter(id=>id!==owner);
    const target=p.intent.targetId;
    if(atWar(s,owner,target))continue;
    const protectedTarget=['alliance','vassalage','peace','non-aggression'].some(type=>treaty(s,owner,target,type));
    const joined=!protectedTarget&&alive(s,target)&&declareWar(s,owner,target);
    appendConversation(s,p.creditor===owner?p.debtor:p.creditor,'council',joined?'Our House entered the agreed joint war during its activation. Army orders still need execution.':'A changed treaty or unavailable target prevents our deferred declaration. Review the joint-war commitment.',{actorHouseId:owner,unread:true,kind:'joint-war'});
  }
}
function stateTransfer(s, tileId, owner) { s.tiles[tileId].owner = owner; rebuildTerritory(s); }
// A saved draft may have lost the UI's selection. Bind it to commerce by
// its terms, sender and recipient, never just the currently open ruler.
export function incomingTrade(s,actor,other,intent,tradeId=null) {
  const key=intent&&JSON.stringify(validateIntent(intent));
  return s.commerce.offers.find(o=>o.from===other&&(o.to||PLAYER)===actor&&
    o.status==='pending'&&o.expires>=s.turn&&(tradeId==null||o.id===tradeId)&&
    (!intent||key===JSON.stringify(validateIntent(o.intent))));
}

export function ratifyDeal(s,other,intent,actor,tradeId) {
  const offer=tradeId!=null?incomingTrade(s,actor,other,null,tradeId):null;
  if(tradeId!=null){
    const accepted=validateIntent(intent);
    const matches=i=>accepted&&JSON.stringify(accepted)===JSON.stringify(validateIntent(i));
    if(!offer||!matches(offer.intent)&&!matches(disclosedDeal(s,other,offer.intent,actor).counter))
      return {ok:false,error:'The trade changed. Review the latest terms.'};
  }
  const result=commitDeal(s,other,intent,actor);
  if(result.ok&&offer)offer.status='accepted';
  return result;
}

// Declining closes only the named, current trade and any matching copy in
// that pair's private proposals. Never let an array index select a new offer.
export function declineTrade(s,actor,{id,targetHouseId,intent}) {
  const unavailable=()=>({ok:false,error:'Those trade terms are no longer available.'});
  const incoming=id!=null&&s.commerce.offers.find(o=>o.id===id&&(o.to||'ashen')===actor&&o.status==='pending'&&o.expires>=s.turn);
  if(id!=null&&!incoming)return unavailable();
  const other=incoming?.from||targetHouseId, terms=incoming?.intent||intent;
  if(!other||!kingdom(s,other)||other===actor||(targetHouseId&&targetHouseId!==other)||!terms)return unavailable();
  const valid=validateIntent(terms);
  if(!valid||(!incoming&&!['EXCHANGE','RECURRING'].includes(valid.type)))return unavailable();
  const key=JSON.stringify(valid),same=i=>JSON.stringify(validateIntent(i))===key;
  const offers=court(s,actor).offers, rows=offers[other]||[];
  if(intent&&!same(intent)||!incoming&&!rows.some(same))return unavailable();
  if(incoming)incoming.status='declined';
  offers[other]=rows.filter(i=>!same(i));
  return {ok:true};
}

export function deliverPledge(s, id, actorHouseId = PLAYER) {
  const p = s.pledges.find(p => p.id === id && p.debtor === actorHouseId && p.status === 'pending');
  if(p?.repairOf && !canPayRepair(s,p))return {ok:false,error:'This settlement is blocked.'};
  if(p?.operationId)return supplyOperation(s,actorHouseId,p.operationId);
  if (s.outcome || !p || p.intent.type !== 'PROMISE') return { ok: false, error: 'That promise is no longer pending.' };
  const cost = { [p.intent.giveResource]: p.intent.giveAmount }, player = kingdom(s, actorHouseId);
  if (!canAfford(player, cost)) return { ok: false, error: 'You cannot afford this delivery yet.' };
  pay(player, cost); pay(kingdom(s, p.creditor), cost, 1); p.delivered = true;
  recordTrade(s, actorHouseId, p.creditor, p.intent.giveResource, p.intent.giveAmount, 'pledge');
  finishPledge(s, p, true); return { ok: true };
}
function swornDuty(s,i){
  const target=s.kingdoms.find(k=>k.id===i.targetId)?.name||s.tiles[i.targetId]?.name||i.targetId;
  if(i.type==='PROMISE'&&i.giveAmount)return `the promised delivery of ${i.giveAmount} ${i.giveResource}`;
  if(i.type==='LOAN')return 'the loan repayment';
  if(target){
    if(['DEFEND','PLEDGE_DEFEND'].includes(i.type))return 'the defense of '+target;
    if(i.type==='PLEDGE_ATTACK')return 'the attack on '+target;
    if(['PLEDGE_WAR','JOINT_WAR'].includes(i.type))return 'the campaign against '+target;
    if(i.type==='PLEDGE_PEACE')return 'the peace with '+target;
    if(i.type==='POSITION')return 'the march to '+target;
  }
  return 'our agreement on '+(LABELS[i.type]||'the terms').toLowerCase();
}
function finishPledge(s, p, fulfilled) {
  p.status = fulfilled ? 'fulfilled' : 'broken';
  p.resolvedTurn=s.turn;
  const observer = kingdom(s, p.creditor), debtor = kingdom(s, p.debtor);
  const duty=swornDuty(s,p.intent),verb=fulfilled?'kept':'broke';
  const account=`${debtor.name} ${verb} its word on ${duty}.`;
  debtor.reputation[fulfilled ? 'kept' : 'broken']++;
  const militaryPromise=['JOINT_WAR','DEFEND','PLEDGE_WAR','PLEDGE_ATTACK','PLEDGE_DEFEND','GUARANTEE'].includes(p.intent.type);
  emotionalEvent(s,p.creditor,p.debtor,fulfilled?'promise':militaryPromise?'betrayal':'abandonment',{key:p.id,scale:militaryPromise?1.5:p.intent.type==='PROMISE'?Math.min(1,p.intent.giveAmount/60):.7,text:account});
  if(!fulfilled)strainMarriage(s,p.creditor,p.debtor,'Failed a sworn obligation to the House joined to our family.',{key:p.id});
  const trust = fulfilled ? Math.round(6 + observer.honor * 6) : -Math.ceil(13 + observer.honor * 12);
  changeRelation(s, p.creditor, p.debtor, { opinion: fulfilled ? 8 : -18, trust, respect: fulfilled ? 8 : -10, grievance: fulfilled ? -3 : 20, reliability: fulfilled ? 8 : -18 }, account);
  if (!fulfilled && !p.operationId) for (const k of s.kingdoms.filter(k => ![p.creditor, p.debtor].includes(k.id))) changeRelation(s, k.id, p.debtor, { opinion: -5, trust: -7, reliability: -4 }, 'A public oath to another House was broken.');
  recordPoliticalMemory(s, p.creditor, p.debtor, `promise-${p.status}`, account, 10);
  if(!p.operationId)recordPoliticalMemory(s,p.debtor,p.creditor,'promise-'+p.status,`We ${verb} our word to ${observer.name} on ${duty}.`, 8);
  if(p.repairOf) finishRepair(s,p);
  recordPledgeStory(s,p);
  if (isHumanHouse(s, p.debtor)) contact(s, p.creditor, `oath-${p.id}`, fulfilled ? 'Your word was followed by deeds. We remember who stood by us when it mattered.' : `You gave your word on ${duty}. The deadline passed without your help. Do not expect another courteous speech to repair this.`, 100000, p.debtor, 'pledge:'+p.id);
  else if (isHumanHouse(s, p.creditor)) contact(s, p.debtor, `oath-${p.id}`, fulfilled ? 'Our council has fulfilled the terms we agreed. Let the record show that our word was kept.' : 'We have failed to meet our obligation. I will not pretend otherwise.', 100000, p.creditor, 'pledge:'+p.id);
  if(!p.operationId)log(s, account, 'diplomacy', {audience:[p.debtor,p.creditor]});
  if(p.operationId&&!fulfilled&&relation(s,p.creditor,p.debtor).trust<0)s.treaties=s.treaties.filter(t=>!(['alliance','access'].includes(t.type)&&t.parties.includes(p.creditor)&&t.parties.includes(p.debtor)));
}
export function verifyPledges(s,{operationsOnly=false,skipOperations=false}={}) {
  for (const p of s.pledges.filter(p => p.status === 'pending'&&(!operationsOnly||p.operationId)&&(!skipOperations||!p.operationId))) {
    const i = p.intent, forces = armiesOf(s, p.debtor), target = s.tiles[i.targetId];
    if (p.loan && !p.delivered && (!p.repairOf || canPayRepair(s,p)) && s.turn >= p.deadline && canAfford(kingdom(s, p.debtor), { [i.giveResource]: i.giveAmount })) {
      pay(kingdom(s, p.debtor), { [i.giveResource]: i.giveAmount }); pay(kingdom(s, p.creditor), { [i.giveResource]: i.giveAmount }, 1); p.delivered = true;
      recordTrade(s, p.debtor, p.creditor, i.giveResource, i.giveAmount, 'repayment');
    }
    if(p.operationId){
      const progress=operationPledgeProgress(s,p);
      if(progress==='released'){p.status='released';recordPledgeStory(s,p);}
      else if(progress!=='pending')finishPledge(s,p,progress==='fulfilled');
    } else if (isPlayerPromise(i)) {
      const triggered = p.triggered, progress = promiseProgress(s, p);
      if (!triggered && p.triggered) contact(s, p.creditor, `called-${p.id}`, `${kingdom(s, p.conditionHouseId).name} has attacked us. Your oath is now called. We expect your banners by turn ${p.deadline}.`, 100000, p.debtor);
      if (progress === 'released') { p.status = 'released'; recordPledgeStory(s,p); appendConversation(s, p.creditor, 'council', 'Conditional oath expired without its trigger. No penalty or reward.', { kind: 'pledge', actorHouseId: p.debtor }); }
      else if (progress !== 'pending') finishPledge(s, p, progress === 'fulfilled');
    } else {
      let complete = p.delivered;
      if (i.type === 'POSITION') complete = forces.some(a => a.tile === i.targetId);
      if (i.type === 'DEFEND') {
        if (p.lastVerified !== s.turn) { p.held = forces.some(a => a.tile === i.targetId) && target?.owner === p.creditor ? Math.min(2, p.held + 1) : 0; p.lastVerified = s.turn; }
        complete = p.held >= 2;
      }
      if (i.type === 'WITHDRAW') complete = !forces.some(a => s.tiles[a.tile].owner === p.creditor);
      if (i.type === 'BUILD_DEFENSES') complete = target?.owner === p.debtor && target.building === 'fort';
      if (i.type === 'JOINT_WAR') complete = s.militaryEvents.some(e => e.turn >= p.created && (p.eventAfter === undefined || (e.id || 0) > p.eventAfter) && e.attacker === p.debtor && e.defender === i.targetId);
      if (!alive(s, p.debtor) || p.breached) finishPledge(s, p, false);
      else if (complete) finishPledge(s, p, true);
      else if (s.turn >= p.deadline) finishPledge(s, p, false);
    }
    if (p.status === 'pending' && isHumanHouse(s, p.debtor) && p.deadline - s.turn <= 2 && p.triggered !== false) {
      contact(s, p.creditor, `reminder-${p.id}`, `${p.deadline - s.turn} turns remain on your word: ${LABELS[i.type]}. Our council is watching for action.`, 2, p.debtor);
      if (p.lastReminder !== s.turn) { appendConversation(s, p.creditor, 'council', `PROMISE DUE IN ${p.deadline - s.turn} TURNS`, { kind: 'pledge', actorHouseId: p.debtor }); p.lastReminder = s.turn; }
    }
  }
  s.pledges = s.pledges.filter((p, i, all) => p.operationId || p.status === 'pending' || retainRepair(s,p) || i >= all.length - 60);
}
export function resolveRecurringTrade(s) {
  for (const t of s.treaties.filter(t => t.type === 'recurring' && t.expires > s.turn && t.lastPaid < s.turn)) {
    const [payer, receiver] = [kingdom(s, t.payer), kingdom(s, t.parties.find(id => id !== t.payer))], i = t.intent;
    if (!alive(s, payer.id) || !alive(s, receiver.id) || atWar(s, payer.id, receiver.id) || tradeBlocked(s, payer.id, receiver.id)) { t.expires = s.turn; continue; }
    const route=t.legacyRoute?{fee:0,status:'Legacy supply'}:tradeRoute(s,payer.id,receiver.id);
    const blocked=t.legacyRoute?null:contractCheck(s,payer.id,receiver.id,i,{existing:true,anchors:t.anchors||[]});
    if(i.tradeKind==='preferential')route.fee=0;
    t.routeStatus=blocked||route.status;
    if(blocked){t.lastPaid=s.turn;t.disrupted=(t.disrupted||0)+1;if(t.disrupted>=3)t.expires=s.turn;continue;}
    t.disrupted=0;
    const give = itemCost(tradeItems(i,'give')), receive = itemCost(tradeItems(i,'receive'));
    give.gold=(give.gold||0)+route.fee;receive.gold=(receive.gold||0)+route.fee;
    if (!canAfford(payer, give) || !canAfford(receiver, receive)) {
      const failed = !canAfford(payer, give) ? payer : receiver, harmed = failed === payer ? receiver : payer;
      changeRelation(s, harmed.id, failed.id, { trust: -8, grievance: 8 }, 'A recurring shipment failed; the agreement ended.');
      recordPoliticalMemory(s, harmed.id, failed.id, 'trade-interrupted', `${failed.name} could not supply the agreed shipment.`, 8);
      for (const [ruler, actor] of [[receiver.id,payer.id],[payer.id,receiver.id]]) if (isHumanHouse(s,actor)) contact(s, ruler, `trade-${t.id}`, 'The agreed shipment could not be made. Our trade agreement has ended; we must negotiate terms our treasuries can sustain.', 100000, actor);
      t.expires = s.turn; continue;
    }
    // Both sides are checked before either is charged. No partial or repeated payment.
    pay(payer, give);pay(receiver,receive);pay(receiver,itemCost(tradeItems(i,'give')),1);pay(payer,itemCost(tradeItems(i,'receive')),1); t.lastPaid = s.turn;
    for(const x of tradeItems(i,'give'))recordTrade(s,payer.id,receiver.id,x.resource,x.amount,'recurring');for(const x of tradeItems(i,'receive'))recordTrade(s,receiver.id,payer.id,x.resource,x.amount,'recurring');
    for (const [a, b] of [[payer, receiver], [receiver, payer]]) changeRelation(s, a.id, b.id, { opinion: relation(s, a.id, b.id).opinion < 45 ? 1 : 0, trust: relation(s, a.id, b.id).trust < 35 ? 1 : 0 }, 'A reciprocal trade shipment arrived.');
  }
}
function aiDiplomacy(s,onlyOwner=null) {
  // A losing AI court can offer an actual concession for peace to another AI.
  // Human rulers still receive an invitation and must ratify their own terms.
  for(const war of [...s.wars]){
    const [a,b]=war.split(':');if(![a,b].every(id=>isAiHouse(s,id)&&alive(s,id)))continue;
    const losing=[a,b].map(id=>warDesperation(s,id,id===a?b:a)).filter(w=>w?.score>=55).sort((x,y)=>y.score-x.score)[0];
    if(losing&&(!onlyOwner||losing.house===onlyOwner))commitDeal(s,losing.enemy,{type:'PEACE',duration:8,giveResource:'gold',giveAmount:Math.min(150,Math.floor(kingdom(s,losing.house).resources.gold*.4))},losing.house);
  }
  if (s.turn % 6 !== 0) return;
  for (const k of s.kingdoms.filter(k => isAiHouse(s,k.id) && alive(s,k.id)&&(!onlyOwner||k.id===onlyOwner))) {
    for (const enemy of s.kingdoms.filter(o=>o.id!==k.id && alive(s,o.id))) {
      if(relation(s,k.id,enemy.id).grievance>=50 && k.resources.food>=80){
        const recipient=s.kingdoms.find(o=>![enemy.id,k.id].includes(o.id)&&alive(s,o.id)&&atWar(s,o.id,enemy.id)&&!atWar(s,o.id,k.id)&&!tradeBlocked(s,o.id,k.id));
        if(recipient){pay(k,{food:15});pay(recipient,{food:15},1);recordTrade(s,k.id,recipient.id,'food',15,'war-aid');recordPoliticalMemory(s,k.id,enemy.id,'war-aid',`We supplied ${recipient.name} against ${enemy.name}.`,8);}
      }
      // An exposed ally is not a cause for war. Active alliances are
      // reviewed with the House's own observations in runStrategyTurn.
    }

  }
}
export function prepareRound(s) {
  if(s.roundPrepared===s.turn)return;
  s.roundPrepared=s.turn;ensureWarBaselines(s);
  s.treaties=s.treaties.filter(t=>t.expires>s.turn);
  refreshKnowledge(s);updatePoliticalState(s,{sendDispatches:false});
}
// Used by the canonical online controller. Only this House plans and moves.
export function resolveHouseActivation(s,owner) {
  if(s.outcome||s.phase==='founding')return s;
  prepareRound(s);
  activateWarCommitments(s,owner);
  if(isAiHouse(s,owner)){
    updateFealty(s);aiDiplomacy(s,owner);aiResourceTrade(s,owner);runStrategyTurn(s,()=>{},owner);
  } else recordPlayerPlans(s,owner);
  resolveFleetMovement(s,owner);resolveMovement(s,owner);verifyPledges(s,{operationsOnly:true});updateOperations(s,{afterMovement:true});updateVassalProgress(s);finishPlans(s);refreshKnowledge(s);
  return s;
}
export function finishRound(s) {
  if(pendingEncounter(s))return s;
  if(s.roundFinished===s.turn)return s;
  s.roundFinished=s.turn;
  resolveEspionage(s);resolveEconomy(s);musterGenerals(s);resolveAmbassadors(s);
  finishStrategyRound(s);refreshKnowledge(s);
  s.turn++;resolveRecurringTrade(s);resolveMarriages(s);verifyPledges(s,{skipOperations:true});
  const routine=updatePoliticalState(s,{deferRoutine:true});
  for(const actor of humanControlledHouseIds(s))scheduleTrade(s,actor);
  resetMessages(s);s.proposalFollowups={};s.diplomacy.processedTurn=s.turn;
  const expiredAlliances=s.treaties.filter(t=>t.type==='alliance'&&t.expires===s.turn);
  allianceRenewalOutreach(s,expiredAlliances,routine);
  s.treaties=s.treaties.filter(t=>t.expires>s.turn&&t.parties.every(id=>alive(s,id)));
  updateFealty(s,{allowRebellion:!s.sequential});refreshGeneralCandidates(s);
  checkVictory(s);rebuildTerritory(s);refreshKnowledge(s);recordKingdomDevelopments(s);
  if(!s.outcome){desperateDiplomacy(s);advanceCourtInitiatives(s,routine);advanceMarriageInvitations(s);initiateCouncilDiscussions(s);}
  return s;
}
export function endTurn(s,onProgress=()=>{}) {
  if(s.outcome||s.phase==='founding')return s;
  if(pendingEncounter(s)){onProgress({phase:'battle'});return s;}
  const resumable=supportedOfflineCampaign(s)&&(s.offlineBattles?.enabled||!!s.offlineTurn);
  if(!resumable||!s.offlineTurn){
    onProgress({phase:'preparing'});prepareRound(s);
    for(const actor of humanControlledHouseIds(s).filter(id=>!isAiHouse(s,id)))recordPlayerPlans(s,actor);
    aiDiplomacy(s);aiResourceTrade(s);strategyTurn(s,onProgress);onProgress({phase:'resolving'});
    resolveFleetMovement(s);
    if(resumable)s.offlineTurn={turn:s.turn,phase:'movement'};
  }else onProgress({phase:'resolving'});
  if(!resumable||s.offlineTurn.phase==='movement'){
    resolveMovement(s);
    if(pendingEncounter(s)){onProgress({phase:'battle'});return s;}
    if(resumable)s.offlineTurn.phase='aftermath';
  }
  verifyPledges(s,{operationsOnly:true});updateOperations(s,{afterMovement:true});updateVassalProgress(s);finishPlans(s);
  finishRound(s);
  if(resumable)delete s.offlineTurn;
  for(const actor of humanControlledHouseIds(s).filter(id=>!isAiHouse(s,id)))prepareGenerals(s,actor);
  onProgress({phase:'complete'});return s;
}
export function retrieveMemories(s, rulerId, message, actorHouseId = PLAYER) {
  const words = new Set(message.toLowerCase().split(/\W+/).filter(w => w.length > 3));
  const house=kingdom(s,rulerId),current=house.relations[actorHouseId];
  const weight=m=>{
    const matches=new Set(m.text.toLowerCase().split(/\W+/).filter(w=>words.has(w)));
    const lasting=['promise-broken','promise-fulfilled','war','marriage','relief'].includes(m.kind);
    return .5*Math.exp(-(s.turn-m.turn)/20)+.3*m.importance/10+.2*matches.size+(lasting ? .25 : 0);
  };
  return house.memories.filter(m=>!m.subject||m.subject===actorHouseId)
    .map(m=>({m,score:weight(m)})).sort((a,b)=>b.score-a.score||b.m.turn-a.m.turn)
    .slice(0,5).map(({m})=>{
      const then=m.subject===actorHouseId&&m.verified&&m.standing;
      const detail=then&&current?' ['+(then.atWar?'at war':then.allied?'allied':'unaligned')+
        ' then, trust '+then.trust+' then / '+Math.round(current.trust)+' now, opinion '+then.opinion+' then / '+Math.round(current.opinion)+' now]':'';
      return 'Turn '+m.turn+detail+': '+m.text;
    });
}
export const negotiationKey=(rulerId,raw)=>`${rulerId}:${JSON.stringify(validateIntent(raw))}`;
export function disclosedDeal(s,rulerId,raw,actorHouseId=PLAYER) {
  if(s.knowledgeView)return s.negotiationVerdicts?.[negotiationKey(rulerId,raw)]||{status:'pending',intent:validateIntent(raw),reason:'Awaiting the court’s review.',factors:[]};
  const v=evaluateDeal(s,rulerId,raw,actorHouseId);
  if(COMMERCIAL_TYPES.has(v.intent?.type) || v.intent?.type === 'INTELLIGENCE')return v;
  if(v.intent?.type==='MARRIAGE')return {...v,factors:[]};
  // Disclose the objection, never private stock counts, unobserved garrisons or power ratios.
  let reason=v.reason;
  for(const factor of v.factors||[])if(/stores|scarce|need the offered/i.test(factor))reason=reason.replace(factor,'').trim();
  if(/Missing |Need an order|population|stores|possess the requested/.test(reason))reason='We cannot currently support those resource obligations. Reduce the demand or offer a smaller immediate commitment.';
  if(/occupied garrison/.test(reason))reason='We will not cede that position. Discuss a different frontier holding.';
  if(/overwhelming military strength/.test(reason))reason='We are not convinced your House can protect us. A stronger, established realm or a different agreement could change that.';
  if(v.status==='reject'&&/leverage|too costly/.test(reason))reason=relation(s,rulerId,actorHouseId).grievance>25?'Our unresolved grievances are the main obstacle. Honor existing obligations before demanding greater concessions.':'The obligations outweigh the benefit to our House. Reduce the scope or propose a shorter commitment.';
  const publicFactors=(v.factors||[]).filter(f=>!/(?:stores|scarce|need the offered)/i.test(f));
  return {...v,factors:publicFactors,reason};
}
export function commercialDiscussion(s,rulerId,message,{proposal=null,event=null,actorHouseId=PLAYER}={}) {
  if(event||proposal&&!COMMERCIAL_TYPES.has(proposal.type)||s.controllers&&isHumanHouse(s,rulerId))return null;
  if(!proposal&&/\b(?:marriage|marry|wedding|betroth\w*|join(?:ing)? our families)\b/i.test(message))return null;
  let terms=proposal||parseCommercialOffer(message);
  if(!terms){
    if(!isTradeDiscussion(s,rulerId,message,actorHouseId)||detectPromise(s,rulerId,message,actorHouseId))return null;
    // Only revisit exact terms discussed within the active conversation. Old
    // offers are not a new request, and an exploratory needs question is not a charter.
    const recent=(court(s,actorHouseId).conversations[rulerId]||[]).filter(m=>m.role==='player'&&Number.isInteger(m.turn)&&m.turn>=s.turn-2&&m.turn<=s.turn);
    if(!/\b(?:what|which|anything)\b.{0,60}\b(?:need|seek|lack|interest)\b/i.test(message))
      terms=(court(s,actorHouseId).offers?.[rulerId]||[]).find(i=>COMMERCIAL_TYPES.has(i.type)&&recent.some(m=>m.text===describeIntent(i)||m.proposal&&JSON.stringify(validateIntent(m.proposal))===JSON.stringify(validateIntent(i))||JSON.stringify(validateIntent(parseCommercialOffer(m.text)))===JSON.stringify(validateIntent(i))));
  }
  const briefing=tradeBriefing(s,rulerId,actorHouseId);
  const verdict=terms?disclosedDeal(s,rulerId,terms,actorHouseId):null;
  const reply=verdict&&verdict.status!=='pending'?`${verdict.reason}${verdict.counter?` Proposed alternative: ${describeIntent(verdict.counter)}. Review and ratify these revised terms separately.`:''}`:explorationReply(briefing);
  return {phase:terms?'negotiation':'exploration',briefing,proposal:terms?validateIntent(terms):null,verdict,reply};
}
function commercialVoice(response,discussion) {
  const v=discussion.verdict, act=v.status==='counter'?'counteroffer':v.status;
  // Retain the model's character voice only when it explicitly agrees with the
  // ruling and introduces no different structured terms or numbered payments.
  // The exact engine reason and counter remain visible and binding on the UI.
  const proposals=[...response.intents,...['proposal','counterProposal','promiseDetected'].map(k=>response[k]).filter(Boolean)];
  const legal=[v.intent,v.counter].filter(Boolean).map(i=>JSON.stringify(validateIntent(i)));
  const monetaryNumbers=[...response.reply.matchAll(/\b(\d+)\s+(food|grain|wood|timber|stone|iron|gold|coins?|horses|tools|arms|weapons)\b/gi)];
  const aliases={grain:'food',timber:'wood',coin:'gold',coins:'gold',weapons:'arms'};
  const amounts=[v.intent,v.counter].filter(Boolean).flatMap(i=>packageTrade(i)?[...tradeItems(i,'give'),...tradeItems(i,'receive')].map(x=>[x.amount,x.resource]):[[i.giveAmount,i.giveResource],[i.receiveAmount,i.receiveResource]]);
  const forbidden=/\b(?:already (?:sent|paid|signed|ratified|delivered)|payment (?:is )?required before|initiation fee|entrance fee|permission fee)\b/i;
  if(response.speechAct!==act||proposals.some(i=>!legal.includes(JSON.stringify(validateIntent(i))))||forbidden.test(response.reply)
    ||monetaryNumbers.some(m=>!amounts.some(([n,r])=>n===Number(m[1])&&r===(aliases[m[2].toLowerCase()]||m[2].toLowerCase()))))return discussion.reply;
  const voice=response.reply.trim();
  if(!voice||voice===discussion.reply)return discussion.reply;
  const budget=Math.max(0,1598-discussion.reply.length);
  return budget>=80?`${voice.slice(0,Math.min(600,budget))}\n\n${discussion.reply}`:discussion.reply;
}
function commercialResponse(s,rulerId,message,response,options){
  const discussion=commercialDiscussion(s,rulerId,message,options);
  if(!discussion)return response;
  const out={...response,intents:[]};
  // An exploratory question is not an offer of a gift, loan, oath or charter.
  for(const key of ['proposal','counterProposal','promiseDetected'])delete out[key];
  if(discussion.verdict&&discussion.verdict.status!=='pending'){
    const v=discussion.verdict;
    return {...out,reply:commercialVoice(response,discussion),intents:v.intent?[v.intent]:[],speechAct:v.status==='counter'?'counteroffer':v.status,tone:v.status==='accept'?'warm':'guarded',...(v.counter?{counterProposal:v.counter}:{})};
  }
  // A provider on an older prompt must not reintroduce a mandatory entrance fee.
  // Keep free-form character dialogue otherwise; factual briefs guide its wording.
  const text=response.reply;
  const entryFee=/words? (?:without|with no) coin|(?:upfront|initiation|entrance|entry|permission).{0,50}(?:gold|coin|pay|fee)|(?:pay|payment|fee).{0,70}(?:before|to open|to trade|permission)|(?:gold|coins?).{0,50}(?:upfront|before we trade)/i.test(text);
  const unsupportedGold=/\b(?:need|require|demand|pay|payment)\b.{0,40}\b(?:gold|coin)\b/i.test(text)&&!discussion.briefing?.imports.includes('gold');
  if(entryFee||unsupportedGold)out.reply=discussion.reply;
  return out;
}
export function makeContext(s, rulerId, message, { proposal = null, event = null, actorHouseId = PLAYER, formalDecision = null, storyId = null } = {}) {
  const source=s,commerce=commercialDiscussion(s,rulerId,message,{proposal,event,actorHouseId});s=knowledgeView(s,actorHouseId,{refresh:false});
  const k = kingdom(s, rulerId), r = relation(s, rulerId, actorHouseId), military = borderThreat(s, rulerId, actorHouseId), economy = economicRelationship(s, rulerId, actorHouseId);
  const interpretation = s.controllers ? k.conversationSummaries?.[actorHouseId] || '' : k.conversationSummary;
  const rows = s.kingdoms.filter(h => alive(s, h.id));
  // Dialogue receives only the viewer’s observations and disclosed agreements.
  // The authoritative court can judge terms without disclosing its private inputs.
  const houses = rows.map(h => ({ id: h.id, name: h.name, observedArmyStrength: Math.round(armiesOf(s, h.id).reduce((n, a) => n + strength(a), 0) / 10) * 10, knownCapital:s.founding?.houses[h.id]?.capital||Object.values(s.tiles).find(t=>t.capital===h.id)?.id||null, settlements: settlements(s, h.id).slice(0, 8).map(t => ({ id: t.id, name: String(t.name || '').slice(0, 45), capital: t.capital === h.id })), atWarWith: rows.filter(o => atWar(s, h.id, o.id)).map(o => o.id), allies: rows.filter(o => o.id !== h.id && treaty(s, h.id, o.id, 'alliance')).map(o => o.id) }));
  const self = {knowledge:'Only player-observed forces and dated reports may be discussed. Private strategy and treasury are unknown.',buildings:[],armies:armiesOf(s,rulerId).map(a=>({id:a.id,tile:a.tile,strength:Math.round(strength(a))})),priorities:[]};
  if(commerce?.briefing){self.economicNeeds={imports:commerce.briefing.imports,exports:commerce.briefing.exports};self.tradeBriefing=commerce.briefing;}
  const relationship = Object.fromEntries(['opinion', 'trust', 'respect', 'fear', 'wariness', 'dependency', 'grievance', 'reliability', 'generosity', 'aggression'].map(key => [key, r[key] ?? 0]));
  const window=conversationWindow(court(s,actorHouseId).conversations[rulerId]||[],s.turn);
  const dispatch=dispatchContext(event,s.turn,rulerId,actorHouseId);
  const query=dispatch?.text||message;
  const selected=storyById(s,rulerId,actorHouseId,storyId||event?.storyId);
  const history=storyContext(s,rulerId,actorHouseId,{message:query,storyId:selected?.id});
  const stories=history.map(m=>m.text.slice(0,500));
  const recent=window.historical.at(-1);
  const memories=[...stories.slice(0,4),...(recent?[recent]:[]),...stories.slice(4)];
  for(const row of retrieveMemories(s,rulerId,query,actorHouseId)){
    if(memories.length>=5)break;
    if(!memories.some(text=>text.includes(row.slice(-60))))memories.push(row.slice(0,500));
  }
  // Keep the focused record last so that prompt trimming removes it last.
  const focus=selected?.pledgeId||history.find(m=>m.pledgeId)?.pledgeId;
  const relevant=s.pledges.filter(p=>[p.debtor,p.creditor].includes(rulerId)&&[p.debtor,p.creditor].includes(actorHouseId)&&
    (!p.operationId||operationMember(operationFor(s,p.operationId),actorHouseId)?.status==='accepted'));
  const rank=p=>p.id===focus?3:p.status==='pending'||p.status==='broken'&&p.intent.type==='PROMISE'&&!p.repair?2:1;
  const pledges=relevant.sort((a,b)=>rank(a)-rank(b)).slice(-8).map(p=>({
    id:p.id, debtor:p.debtor, creditor:p.creditor, intent:p.intent, deadline:p.deadline, status:p.status, triggered:p.triggered, held:p.held,
    ...(p.repair?{repair:p.repair}:{}),...(p.repairOf?{repairOf:p.repairOf}:{}),
    ...(p.status==='broken'&&p.creditor===actorHouseId?{availableSettlements:repairOptions(s,actorHouseId,p.id).map(o=>o.label)}:{})
  }));
  const positions=convictionView(s,rulerId,actorHouseId).slice(0,4).map(({title,leaning,reason,next,through})=>({title,leaning,reason,next,through}));
  const context = {
    turn: s.turn, rulerId, actorHouseId, targetHouseId: rulerId, message: message.slice(0, 600),
    history: window.history,
    memories, summary: (k.relationshipSummaries?.[actorHouseId] || k.memorySummary).slice(0, 900),
    world: {
      characterId:s.cast?.byHouse?.[rulerId],positions,
      ...(selected?{focusedStory:selected.id}:{}),
      conversationMode:dispatch?'ai-initiated-dispatch':'player-message',
      ...(commerce?{tradeDiscussion:{phase:commerce.phase,verdict:commerce.verdict}}:{}),
      vassalRelationship:vassalRole(source,actorHouseId,rulerId),
      vassalMuster:isAiHouse(source,rulerId)?vassalMuster(source,actorHouseId,rulerId):null,
      vassalCommands:(s.cooperation?.vassalOrders||[]).filter(o=>[o.liege,o.vassal].includes(actorHouseId)&&[o.liege,o.vassal].includes(rulerId)).slice(-2).map(o=>({kind:o.kind,target:o.target,status:o.status,reason:o.reason,updated:o.updated})),
      currentTurn:s.turn,activeConversationSince:Math.max(0,s.turn-2),
      warPosition: qualitativeWarPosition(source,rulerId,actorHouseId),
      knowledge: 'Fog of war. Army totals include only currently observed troops, never the whole enemy military. Capital locations are public; unobserved ownership, resources, buildings, troops and private plans are unknown. Dated reports may be stale.',
      houses, self, relationship, economicRelationship: economy,
      personalRelationship: {...personalContext(s,rulerId,actorHouseId),confidantConcerns:k.confidantConcerns||[]},
      familyRelationship: marriageContext(s,rulerId,actorHouseId),
      marriageDiscussion: marriageReply(source,rulerId,message,actorHouseId,proposal),
      courtIntelligence: intelligenceReply(source,rulerId,message,actorHouseId,proposal),
      politicalPosture: politicalAttitude(s,rulerId,actorHouseId),
      disclosedPlans: visiblePlans(s,actorHouseId,rulerId).slice(0,3).map(r=>({planId:r.planId,observedTurn:r.turn,...r.snapshot})),
      sharedOperations: (s.cooperation?.operations||[]).filter(o=>[rulerId,actorHouseId].every(id=>operationMember(o,id)?.status==='accepted')).slice(-2).map(o=>({name:o.name,status:o.status,target:o.target,targetTile:o.targetTile,objectiveType:o.objectiveType||'attack',targetHouse:o.targetHouse??o.target,attackStart:o.attackStart,attackEnd:o.attackEnd,roles:o.participants.filter(p=>p.status==='accepted').map(p=>({house:p.house,role:p.role,rally:p.rally,progress:p.reportedProgress||null}))})),
      discoveredOperations: visibleOperations(s,actorHouseId).filter(r=>r.house===rulerId).slice(0,2).map(r=>({observedTurn:r.turn,...r.snapshot})),
      intelligenceIncidents: (s.intelligence?.incidents||[]).filter(i=>[i.owner,i.actor].includes(rulerId)&&[i.owner,i.actor].includes(actorHouseId)).slice(-4),
      conversationInterpretation: interpretation ? `Unverified ruler interpretation: ${interpretation}` : '',
      knownPlayerConstruction: Object.values(s.tiles).filter(t => t.owner === actorHouseId && (t.building || t.project)).slice(0, 16).map(t => ({ tile: t.id, building: t.building, construction: t.project?.type || null })),
      militaryRelationship: { ...military, armyOwner:actorHouseId,territoryOwner:rulerId,nearby: military.nearby.slice(0, 12) },
      recentChanges: (r.history || []).slice(-5),
      playerReputation: { ...kingdom(s, actorHouseId).reputation },
      openNegotiations: (court(s, actorHouseId).offers?.[rulerId] || []).slice(0, 3).map(i => { const v = disclosedDeal(source, rulerId, i, actorHouseId); return { proposal: v.intent, status: v.status, reason: v.reason, counter: v.counter || null }; }),
      wars: s.wars.slice(0, 15), treaties: s.treaties.filter(t => t.parties.includes(rulerId) && t.expires > s.turn).slice(-12).map(t => ({ type: t.type, parties: t.parties, expires: t.expires, targetId: t.targetId })),
      pledges,
      recentMilitaryEvents: s.militaryEvents.filter(e => [e.attacker, e.defender].includes(rulerId) || e.attacker === actorHouseId).slice(-6),
      otherHouseRelations: knownRelationships(s,actorHouseId,rulerId),
      ambassadorPresent: stationedAmbassador(s, actorHouseId, rulerId),
      persuasion: { kind: message ? message.toLowerCase().includes('sorry') ? 'apology' : 'conversation' : 'event', repeated: Object.entries(r.speech || {}).filter(([, value]) => value.count >= 2).map(([key]) => key) }
    }
  };
  if (proposal) {
    const v = disclosedDeal(source, rulerId, proposal, actorHouseId);
    if(v.status==='pending')context.world.proposedTerms=v.intent;
    else context.world.negotiation = { proposal: v.intent, status: v.status, counter: v.counter || null, reason: v.reason, factors: v.factors || [] };
  }
  if (formalDecision) {
    const p=source.cooperation?.formalProposals?.find(p=>p.id===formalDecision.proposalId&&p.proposer===actorHouseId),row=p?.responses[rulerId];
    if(!p||p.councilId||!row||['waiting','awaiting-human'].includes(row.status))return null;
    context.world.formalDecision={house:rulerId,status:row.status,reasonCodes:row.reasonCodes,reason:row.message,targetTile:p.targetTile,intent:p.intent,alternativeIntents:row.alternativeIntents||[],counterIntent:row.counterIntent||null};
  }
  if (dispatch) context.world.dispatch = dispatch;
  const business=courtBusiness(s,actorHouseId,rulerId,dispatch?'':context.message);
  if(business){
    context.world.courtBusiness=business;
    // Never displace a required dispatch, verdict or recent message.
    if(JSON.stringify(context.world).length>13000||new TextEncoder().encode(JSON.stringify(context)).length>22000)
      delete context.world.courtBusiness;
  }
  // Fixed collections plus a final whole-payload bound prevent save growth from
  // ever expanding model prompts. Drop old context first, never the current terms.
  while (JSON.stringify(context.world).length > 13000 && context.world.recentMilitaryEvents.length) context.world.recentMilitaryEvents.shift();
  while (JSON.stringify(context.world).length > 13000 && context.world.pledges.length>1) context.world.pledges.shift();
  if (JSON.stringify(context.world).length > 13000) { context.world.self.buildings = []; context.world.recentChanges = []; context.world.economicRelationship.recent = []; }
  const bytes = () => new TextEncoder().encode(JSON.stringify(context)).length;
  while (bytes() > 22000 && context.history.length) context.history.shift();
  while (bytes() > 22000 && context.memories.length>1) context.memories.pop();
  if (bytes() > 22000) { context.world.recentMilitaryEvents = []; context.world.recentChanges = []; context.world.self.buildings = []; context.world.knownPlayerConstruction = []; }
  // An imported save may have arbitrarily verbose optional event metadata. Only
  // the compact canonical projections above are required for a useful council.
  const tooBig=()=>bytes()>22000||JSON.stringify(context.world).length>13950;
  if(tooBig()){
    context.world.economicRelationship.recurring=[];
    for(const h of houses)h.settlements=[];
    for(const field of ['recentChanges','knownPlayerConstruction','discoveredOperations','intelligenceIncidents','sharedOperations','disclosedPlans']){
      if(!tooBig())break;
      context.world[field]=[];
    }
    while(tooBig()&&context.world.pledges.length>1)context.world.pledges.shift();
    if(tooBig())return null;
  }
  return context;
}
export function acceptRulerMemories(s, rulerId, response, actorHouseId = PLAYER) {
  // These are interpretations of the conversation, explicitly not verified facts.
  // Board-derived memory always takes priority in the rolling summary.
  if (response.relationshipSummary) {
    const k=kingdom(s,rulerId);
    if(s.controllers){k.conversationSummaries||={};k.conversationSummaries[actorHouseId]=response.relationshipSummary;}
    else k.conversationSummary=response.relationshipSummary;
  }
  for (const text of (response.memoryCandidates || []).slice(0, 2)) {
    remember(s, rulerId, `Council interpretation (unverified): ${text}`, 3);
    Object.assign(kingdom(s, rulerId).memories.at(-1), { subject: actorHouseId, kind: 'interpretation', verified: false });
  }
}
export function scriptedReply(s, rulerId, message, options = {}) {
  const actorHouseId = options.actorHouseId || PLAYER;
  if(options.event){const dispatch=dispatchContext(options.event,s.turn,rulerId,actorHouseId);return {reply:dispatch.text,tone:'guarded',intents:[]};}
  const musterReply=swornVassalReply(s,rulerId,message,actorHouseId,options);
  if(musterReply)return musterReply;
  const courtReply = intelligenceReply(s,rulerId,message,actorHouseId,options.proposal);
  if (courtReply) return courtReply;
  const warPosition=qualitativeWarPosition(s,rulerId,actorHouseId);
  const familyReply=marriageReply(s,rulerId,message,actorHouseId,options.proposal);
  if(familyReply)return familyReply;
  const commerce=commercialDiscussion(s,rulerId,message,options);
  if(commerce){
    const v=commerce.verdict;
    return {reply:commerce.reply,intents:v?.intent?[v.intent]:[],tone:v?.status==='accept'?'warm':'guarded',speechAct:v?.status==='counter'?'counteroffer':v?.status==='accept'?'accept':v?.status==='reject'?'reject':'question',...(v?.counter?{counterProposal:v.counter}:{})};
  }
  const source=s;s=knowledgeView(s,actorHouseId,{refresh:false});
  const k = kingdom(s, rulerId), r = relation(s, rulerId, actorHouseId), text = message.toLowerCase();
  const proposedPromise = detectPromise(s, rulerId, message, actorHouseId);
  if (proposedPromise) return { reply: `Then let us be precise. ${describeIntent(proposedPromise)}. The deadline is turn ${s.turn + proposedPromise.duration}. Is that your word?`, tone: 'guarded', intents: [], promiseDetected: proposedPromise, speechAct: 'promise' };
  if (/\b(?:might|maybe|perhaps|could|would)\b/.test(text) && /help|promise|aid|join|send/.test(text)) return { reply: 'Are you offering a firm commitment, Regent? Name what you will do, where, and by which turn. I will not mistake a possibility for your oath.', tone: 'guarded', intents: [], speechAct: 'question' };
  if (options.proposal) {
    const verdict = disclosedDeal(source, rulerId, options.proposal, actorHouseId), i = verdict.intent;
    const opening = warOpening(warPosition) || (k.greed > .8 ? 'Let us speak of terms that profit both courts.' : k.honor > .8 ? 'I weigh the obligations as carefully as the payment.' : 'There is a price to committing my House.');
    return { reply: `${opening} ${verdict.reason}`, tone: verdict.status === 'reject' ? 'cold' : 'guarded', intents: i ? [i] : [], speechAct: verdict.status === 'counter' ? 'counteroffer' : verdict.status, ...(verdict.counter ? { counterProposal: verdict.counter } : {}) };
  }
  if(warPosition&&warOpening(warPosition)){
    const type=/vassal|allegiance|capitulat|bend the knee|submit to/i.test(message)?'VASSALAGE':/peace|truce|terms|surrender/i.test(message)?'PEACE':null;
    const intent=type?validateIntent({type,duration:10}):null;
    const verdict=intent?disclosedDeal(source,rulerId,intent,actorHouseId):null;
    return {reply:`${warOpening(warPosition)} ${verdict?.reason||'Put serious terms before me.'}`,tone:'guarded',intents:intent?[intent]:[]};
  }
  const posture=politicalAttitude(s,rulerId,actorHouseId);
  if (/\b(?:spy|spies|espionage|intelligence)\b/.test(text) && !/allian|peace|truce|trade|gift|aid|declar.*war|attack you/.test(text)) {
    const incident=(s.intelligence?.incidents||[]).filter(i=>[i.owner,i.actor].includes(rulerId)&&[i.owner,i.actor].includes(actorHouseId)).at(-1);
    return {reply:incident?`Our courts remember the ${incident.action} incident from turn ${incident.turn}. Such actions affect confidence between our Houses.`:'Our secrets remain our own. We can discuss the concerns and obligations between our courts.',tone:'guarded',intents:[]};
  }
  if (/\b(?:plans?|schemes?|intentions?|priority|priorities)\b/.test(text) && !/allian|peace|truce|trade|gift|aid|declar.*war|attack you/.test(text)) {
    const known=visiblePlans(s,actorHouseId,rulerId)[0];
    return {reply:known?`Your report from turn ${known.turn} concerns ${known.text} Intentions can change when circumstances do.`:`${posture.label}: ${diplomaticPriorities(s,rulerId)[0]} I will not disclose private military preparations.`,tone:'guarded',intents:[]};
  }
  const military = borderThreat(s, rulerId, actorHouseId), economic = economicRelationship(s, rulerId, actorHouseId);
  const third = s.kingdoms.find(h => ![actorHouseId, rulerId].includes(h.id) && text.includes(h.id));
  if (third && /think|feel|why|abandon|enemy|tell|opinion/.test(text)) {
    const other = relation(s, rulerId, third.id);
    const stance = atWar(s, rulerId, third.id) ? 'Their banners threaten us; aid against them would have weight.' : treaty(s, rulerId, third.id, 'alliance') ? 'We have a sworn alliance. I will not discard it for a pleasant conversation.' : other.opinion < 0 ? 'We have cause to distrust them.' : 'There is room for cooperation when our interests align.';
    return { reply: `${third.name}? ${stance}${r.trust < 0 ? ' You have not earned the rest of my confidence.' : ` ${k.priorities?.[0] || diplomaticPriorities(s, rulerId)[0]}`}`, intents: [], tone: 'guarded' };
  }
  if (/your (?:army|armies|soldiers|troops|banners)/.test(text) && /border|near/.test(text)) {
    const forces = borderThreat(s, actorHouseId, rulerId).nearby;
    const pledge = s.pledges.find(p => p.debtor === rulerId && p.creditor === actorHouseId && p.status === 'pending');
    return { reply: forces.length ? `Our banners stand at ${forces.slice(0, 3).map(a => a.tile).join(', ')}. ${pledge ? 'Their orders serve the military obligation we agreed.' : atWar(s, rulerId, actorHouseId) ? 'We are at war, Regent. Their purpose should be clear.' : 'My captains are protecting the interests of this House. We can discuss access or a withdrawal on exact terms.'}` : 'You have no current observation of our forces here. If you have a particular destination in mind, name it.', tone: 'guarded', intents: [] };
  }
  if (/need|want|concern|soldiers near|army near/.test(text)) return { reply: `${diplomaticPriorities(s, rulerId).join(' ')}${economic.majorPartner ? ' Your shipments matter to us; I would prefer to preserve them.' : ''}`, intents: [], tone: 'neutral' };
  let type = /allian|ally|friend/.test(text) ? 'ALLIANCE' : /peace|truce/.test(text) ? 'PEACE' : /trade|commerce/.test(text) ? 'TRADE' : /gift|aid|donat/.test(text) ? 'AID' : (/declar.*war|attack you/.test(text) && !/\b(?:not|won't|never)\b/.test(text)) ? 'WAR' : null;
  const amount = Number(text.match(/\b(\d{1,4})\s*(?:gold|coins)\b/)?.[1] || (type === 'AID' ? 25 : 0));
  const intent = type ? validateIntent({ type, giveAmount: amount, duration: 10 }) : null;
  const repeated = Object.entries(r.speech || {}).some(([kind, value]) => ['praise', 'reassurance', 'apology'].includes(kind) && value.count >= 3);
  const sworn=!!vassalBond(source,actorHouseId,rulerId);
  const opening = sworn ? 'My liege, I stand ready to carry out your commands.' : (military.score<20&&!(repeated&&!r.personal?.deedTurns.length)?personalOpening(s,rulerId,actorHouseId):'') || (military.score >= 20 ? `Your soldiers stand close to ${settlements(s, rulerId)[0]?.name || 'our frontier'}. Explain their purpose before you speak of friendship.` : r.trust < 0 ? 'We remember the word you failed to keep. What deed will follow this speech?' : repeated ? 'You have praised our honor often enough, Regent. I would prefer to hear concrete terms.' : k.honor > .8 ? 'Your deeds give weight to your word in this hall.' : k.greed > .8 ? 'Prosperity is a language we both understand.' : k.aggression > .7 ? 'Speak plainly. My captains are waiting.' : 'I am listening, Regent.');
  return { reply: `${opening} ${intent ? disclosedDeal(source, rulerId, intent, actorHouseId).reason : sworn ? 'Name the objective and I will report our readiness and any practical obstacles.' : economic.majorPartner ? 'Our people benefit from your trade. Tell me what you seek in return.' : diplomaticPriorities(s, rulerId)[0]}`, intents: intent ? [intent] : [], tone: military.score >= 20 || r.trust < 0 ? 'guarded' : r.opinion > 0 ? 'neutral' : 'cold' };
}

function continuingTerms(s,rulerId,message,actor){
  if(!/\b(?:terms|offer|proposal|why|instead|agree|accept|counter|that|those)\b/i.test(message)||/\b(?:marriage|marry|spy|spies|intelligence)\b/i.test(message))return null;
  const history=court(s,actor).conversations[rulerId]||[],last=history.filter(m=>m.role==='player'&&m.turn>=s.turn-2).at(-1);
  if(!last)return null;
  const offers=court(s,actor).offers[rulerId]||[];
  return offers.find(i=>!COMMERCIAL_TYPES.has(i.type)&&!['INTELLIGENCE','MARRIAGE','WAR','BETRAY'].includes(i.type))||null;
}
function groundedCommitment(s,rulerId,actor,message){
  if(!/progress|stopped|approach|rally|how.*(?:army|campaign)|where.*(?:army|forces)|obey|command/i.test(message))return null;
  const view=knowledgeView(s,actor),o=view.cooperation?.vassalOrders?.find(o=>o.liege===actor&&o.vassal===rulerId&&o.status!=='Completed');
  if(o)return `${o.status}: ${o.reason}`;
  const operation=view.cooperation?.operations.find(o=>o.participants.some(p=>p.house===rulerId&&p.status==='accepted')&&o.participants.some(p=>p.house===actor&&p.status==='accepted'));
  if(operation){const p=operation.participants.find(p=>p.house===rulerId),progress=p.reportedProgress;return `${operation.name}: ${operation.status}. ${operation.reason} ${progress?`${progress.troops} troops and ${progress.siege} siege engines verified at the rally; ${progress.supplyReady?'supply obligation ready':'supply delivery still outstanding'}.`:''} Orders are preparations; arrival and combat are verified separately.`;}
  return null;
}
function swornVassalReply(s,rulerId,message,actor,options={}) {
  if(options.event||options.proposal||!vassalBond(s,actor,rulerId)||!isAiHouse(s,rulerId))return null;
  if(/\b(?:forces?|troops?|soldiers?|arm(?:y|ies)|muster)\b/i.test(message)&&/how many|numbers?|full|total|strength|muster/i.test(message)){
    const report=vassalMuster(s,actor,rulerId);
    if(!report)return {reply:'My liege, I owe you an accurate muster. A current force report is unavailable; I will not invent a number.',tone:'neutral',intents:[]};
    const detail=Object.entries(report.units).filter(([,n])=>n).map(([id,n])=>`${n} ${UNITS[id].name}`).join(', ');
    return {reply:`My liege, our current muster is ${report.troops} troops across ${report.armies} armies${detail?`: ${detail}`:''}. I stand ready to receive your military commands.`,tone:'neutral',intents:[]};
  }
  const progress=groundedCommitment(s,rulerId,actor,message);
  return progress?{reply:`My liege, ${progress}`,tone:'neutral',intents:[]}:null;
}
export function relationshipResponse(s,rulerId,message,response,options={}) {
  const swornReply=swornVassalReply(s,rulerId,message,options.actorHouseId||PLAYER,options);
  if(swornReply)return swornReply;
  if(!options.event&&!options.proposal&&isAiHouse(s,rulerId)&&vassalBond(s,options.actorHouseId||PLAYER,rulerId)&&/explain (?:their|your) purpose|(?:your|foreign) (?:soldiers|armies|troops).{0,90}(?:frontier|border)|before you speak of friendship/i.test(response.reply))return scriptedReply(s,rulerId,message,options);
  const actor=options.actorHouseId||PLAYER;
  if (!options.event) {
    const courtReply = intelligenceReply(s,rulerId,message,actor,options.proposal);
    if (courtReply) return courtReply;
  }
  if(options.event){
    const recent=conversationWindow(court(s,actor).conversations[rulerId]||[],s.turn).history.some(m=>m.role==='player');
    if(!recent&&/\byou (?:ask|speak of|just offered|have just offered|propose|suggest|offered)\b/i.test(response.reply))response={...response,reply:dispatchContext(options.event,s.turn,rulerId,actor).text};
  }
  const war=qualitativeWarPosition(s,rulerId,options.actorHouseId||PLAYER);
  if(war&&['broken','collapsing'].includes(war.desperation)&&/shatter.{0,60}walls|(?:we|our armies|my captains) (?:will|shall) (?:crush|destroy|annihilate)|war is (?:even|undecided)|victory is (?:certain|assured)/i.test(response.reply))response={...response,reply:warOpening(war)+' State the terms under which you would end this war.',tone:'guarded'};
  const family=marriageReply(s,rulerId,message,options.actorHouseId||PLAYER,options.proposal);
  // Marriage is a rule-backed option. The voice must not deny a legal match,
  // announce an unratified wedding, or attach unrelated gifts or obligations.
  if (family) return family;
  const out={...response,intents:response.intents.filter(i=>!['MARRIAGE','INTELLIGENCE'].includes(i.type))};
  for(const key of ['proposal','counterProposal'])if(['MARRIAGE','INTELLIGENCE'].includes(out[key]?.type))delete out[key];
  const commercial=commercialDiscussion(s,rulerId,message,options);
  if(commercial)return commercialResponse(s,rulerId,message,out,options);
  const progress=!options.event&&groundedCommitment(s,rulerId,actor,message);
  if(progress)return {...out,reply:progress,intents:[]};
  const terms=!options.event&&(options.proposal||continuingTerms(s,rulerId,message,actor));
  if(terms){const v=disclosedDeal(s,rulerId,terms,actor);if(v.status!=='pending')return {...out,reply:`${options.proposal?'These are the terms before us.':'We are still discussing the same terms.'} ${v.reason}${v.counter?` Revised terms: ${describeIntent(v.counter)}.`:''}`,intents:[v.intent],...(v.counter?{counterProposal:v.counter}:{}),speechAct:v.status==='counter'?'counteroffer':v.status};}
  return out;
}

// Gemini remains the sole author of displayed ruler speech. Keep the existing
// rule-backed metadata, while rejecting concrete contradictions instead of
// replacing a model's character voice with a locally authored explanation.
export function geminiRelationshipResponse(s,rulerId,message,response,options={}) {
  const actor=options.actorHouseId||PLAYER, text=response.reply;
  const sworn=!options.event&&!options.proposal&&isAiHouse(s,rulerId)&&vassalBond(s,actor,rulerId);
  if(sworn&&/explain (?:their|your) purpose|(?:your|foreign) (?:soldiers|armies|troops).{0,90}(?:frontier|border)|before you speak of friendship/i.test(text))return null;
  if(options.event){
    const recent=conversationWindow(court(s,actor).conversations[rulerId]||[],s.turn).history.some(m=>m.role==='player');
    if(!recent&&/\byou (?:ask|speak of|just offered|have just offered|propose|suggest|offered)\b/i.test(text))return null;
  }
  const war=qualitativeWarPosition(s,rulerId,actor);
  if(war&&['broken','collapsing'].includes(war.desperation)&&/shatter.{0,60}walls|(?:we|our armies|my captains) (?:will|shall) (?:crush|destroy|annihilate)|war is (?:even|undecided)|victory is (?:certain|assured)/i.test(text))return null;
  if(sworn&&/\b(?:forces?|troops?|soldiers?|arm(?:y|ies)|muster)\b/i.test(message)&&/how many|numbers?|full|total|strength|muster/i.test(message)){
    const report=vassalMuster(s,actor,rulerId);
    for(const match of text.matchAll(/\b(\d+)\s+(troops|armies)\b/gi))if(!report||Number(match[1])!==report[match[2].toLowerCase()])return null;
  }
  const discussion=commercialDiscussion(s,rulerId,message,options);
  if(discussion){
    if(discussion.verdict&&discussion.verdict.status!=='pending'){
      if(commercialVoice(response,discussion)===discussion.reply&&text.trim()!==discussion.reply)return null;
    }else if(commercialResponse(s,rulerId,message,response,options).reply!==text)return null;
  }
  const intelligence=!options.event&&intelligenceReply(s,rulerId,message,actor,options.proposal);
  if(intelligence){
    // An unknown or withheld report is never evidence that no approach occurred.
    if(/\b(?:no one|nobody|not a soul)\s+(?:has\s+)?(?:ever\s+)?(?:spoken|approached|conspired|plotted)|\bthere (?:is|are) no (?:plots|schemes|threats|conspiracies)\b/i.test(text))return null;
    const prices=intelligence.intents.filter(i=>i.type==='INTELLIGENCE').map(i=>i.giveAmount);
    if([...text.matchAll(/\b(\d+)\s+(?:gold|coins?)\b/gi)].some(m=>!prices.includes(Number(m[1]))))return null;
  }
  const family=marriageReply(s,rulerId,message,actor,options.proposal);
  if(family){
    const current=marriageContext(s,rulerId,actor).marriage;
    if(!current&&/\b(?:we (?:are|have become) (?:now )?(?:married|wed)|our families (?:are|have been) (?:now )?(?:joined|united)|the wedding (?:is complete|has (?:occurred|taken place)))\b/i.test(text))return null;
    if(family.speechAct&&['accept','counteroffer'].includes(response.speechAct)&&response.speechAct!==family.speechAct)return null;
    if(family.speechAct==='accept'&&response.speechAct==='reject')return null;
  }
  const guarded=relationshipResponse(s,rulerId,message,response,options);
  return {...guarded,reply:text};
}
