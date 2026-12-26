import { confirmAction } from './confirmation.mjs';
import { SAVE_LIMIT, unpackSave, writeLocalSave } from './local-save.mjs';
import { installCampaignAudio } from './audio-ui.mjs';
import { configureTradeCards } from './correspondence-ui.mjs';
import { councilParticipants as alliedSeats } from './council-state.mjs';
import { installCourts, chronicle } from './courts-ui.mjs';
import { repairPledge } from './reparations.mjs';
import { letterVersion, pendingLetter, deliverLetter } from './letter-delivery.mjs';
import { noteArgument } from './convictions.mjs';
import { portrait, bannerStyle } from './court-portraits.mjs';
import { createEastBridge } from './east-bridge.mjs';
import { installCastPreview, launchProgress, launchMenu, launchFailure, paintLaunch } from './launch.mjs';
import { diplomaticActions, installDiplomaticActionSearch } from './diplomatic-action-search.mjs';
import { installTable, routePreview } from './table.mjs';
import { installFieldReport } from './field-report.mjs';
import { configureOfflineBattles, pendingEncounter, resolveEncounterAutomatically, returnFromEncounter } from './offline-encounters.mjs';
import { courtBrief, compareBriefs } from './court-brief.mjs';
import { installPost } from './intercept-ui.mjs';
import { followCourier } from './intercepts.mjs';
import { installAudience } from './audience.mjs';
import { installPrivateChatWorkspace } from './chat-workspace.mjs';
import { installFormalProposalUI } from './formal-proposal-ui.mjs';
import { defaultProposalDirection, cancelFormalConversation, isFormalCouncilBusy, retryFormalVoice, submitFormalProposal, ratifyFormalProposal, dismissFormalProposal, markFormalConsidering, resolveFormalResponse, answerFormalProposal, recordFormalVoice, stageConversationProposal } from './formal-proposals.mjs';
import { installStrategicMapPicker } from './strategic-map-picker.mjs';
import { mountTradeItems } from './trade-package-ui.mjs';
import { nextCouncilDispatch, councilDispatchKey, councilDispatchCurrent, applyCouncilDispatch } from './council-dispatch.mjs';
import { installArmySortUI } from './army-sort-ui.mjs';
import { armyCards } from './army-card.mjs';
import { armyName } from './army-organization.mjs';
import { armyShipClick } from './ship-click.mjs';
import { fleetPanel, shipyardPanel, navalOverview } from './naval-ui.mjs';
import { boardingPlan, queueShip, cancelShip, orderEmbark, orderFleet, mergeFleets } from './naval.mjs';
import { difficultyOptions } from './difficulty.mjs';
import { generalRoster, vassalPanel, installCommandUI } from './command-ui.mjs';
import { renderCourtOptions } from './court-options-ui.mjs';
import { prepareCourtInquiry } from './court-intelligence.mjs';
import { dispatchTitle } from './conversation-context.mjs';
import { installAllianceCouncil, allianceButtons } from './alliance-council-ui.mjs';
import { councilForActor, beginCouncilMessage, considerCouncilSpeaker, commitCouncilSpeaker, retryCouncilSpeakers, finalizeCouncilMessage, councilSequenceValid, announceCouncilAgreement } from './alliance-council.mjs';
import { consumeDiplomaticMessage, grantFollowup, followupCredit, privateConversation } from './proposal-followup.mjs';
import { MARRIAGE_FIELDS, marriageContext, continueMarriageReview, declineMarriageInvitation } from './marriage.mjs';
import { resolveTurnInWorker, showTurnProgress } from './turn-progress.mjs';
import { knowledgeView, refreshKnowledge } from './fog.mjs';
import { warRoomPanel } from './war-room.mjs';
import { createOperation, respondOperation, supplyOperation, leaveOperation } from './operations.mjs';
import { respondCooperation } from './strategic-diplomacy.mjs';
import { foundingPanel } from './founding-ui.mjs';
import { foundCity, foundAIKingdoms } from './founding.mjs';
import { mapOptions } from './map-profiles.mjs';
import { localHouseId, isHumanHouse } from './house-control.mjs';
import { populationBreakdown } from './population.mjs';
import { FirebaseCampaign, multiplayerRoute } from './multiplayer-firebase.mjs';
import { MultiplayerUI, humanProposals } from './multiplayer-ui.mjs';
import { intelligencePanel, politicalCard, structureActions } from './intelligence-ui.mjs';
import { assignSpy, paySpyRansom, recruitSpy, resolveCaptive } from './espionage.mjs';
import { ART, preloadAllArt, installArtFallbacks } from './asset-manifest.mjs';
import { buildingLevel } from './economy.mjs';
import { setFormation } from './warfare.mjs';
import { battlePreview } from './battle-preview.mjs';
import { art, battleReports, buildingInspection, commercialConnections, constructionBrowser, economySummary, foreignEconomy, musterBrowser, rivalTurnReports, systemTitle, tradePanel } from './expansion-ui.mjs';
import { BUILDINGS, RESOURCE_ICONS, RESOURCES, TERRAINS } from './data.mjs';
import { populationProjection, alive, armiesOf, atWar, build, buildHighway, buildCheck, commandLimit, createGame, economyProjection, kingdom, mergeArmies, orderArmy, orderStructureAttack, parseSave, recruit, settlements, sizeOf, splitArmy, treaty } from './core.mjs';
import { appendConversation, applySpeech, ambassadorCapacity, ambassadorIncident, assignAmbassador, diplomaticCapacity, economicRelationship, markRead, messageAllowance, recruitAmbassador, relationDescriptions } from './living.mjs';
import { isPlayerPromise } from './promises.mjs';
import { acceptRulerMemories, LABELS, incomingTrade, ratifyDeal, declineTrade, deliverPledge, describeIntent, disclosedDeal, validateIntent } from './diplomacy.mjs';
import { DiplomacyClient } from './chat.mjs';
import { createCouncilSequenceRunner, runCouncilSequence, COUNCIL_RESPONSE_GAP_MS } from './council-sequence.mjs';
import { CHECK_NAMES, CHECK_LABELS, diagnosticDetails, diagnosticReport } from './diagnostics.mjs';
import { WorldMap } from './map.mjs';
import { chooseRoyalDecree, openingActive } from './opening.mjs';
import { royalOpeningPanel, openingBriefingPanel, premiumRegionPanel, kingdomDevelopmentsPanel } from './ambition-ui.mjs';
import { kingdomDevelopments } from './kingdom-developments.mjs';

const $ = id => document.getElementById(id), SAVE_KEY = 'catnmice.iron-throne.v1';
const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const costText = cost => Object.entries(cost).map(([r, n]) => `${n} ${r}`).join(' · ');
const onlineOptions=multiplayerRoute(location.search);
function applyLobbyReturnUrl(){
  try{const value=new URLSearchParams(location.search).get('returnUrl');if(!value)return;const url=new URL(value,location.href);if(url.origin===location.origin)document.querySelectorAll('a[href="../../lobby/lobby.html"]').forEach(a=>a.href=url.href);}catch{}
}
applyLobbyReturnUrl();
$('preset').innerHTML=mapOptions();$('difficulty').innerHTML=difficultyOptions();
let commandUI=null, navalOrder=null;
const generalControlHomes=new Map();
function showGeneralVerification(host){
  const settings=document.createElement('details');
  const summary=document.createElement('summary');
  summary.textContent='Conversation settings';
  settings.append(summary);
  host.replaceChildren(settings);
  for(const node of [$('use-gemini').closest('label'),$('turnstile'),$('chat-notice'),$('privacy')]){
    if(!generalControlHomes.has(node))generalControlHomes.set(node,{parent:node.parentNode,next:node.nextSibling});
    (node.id==='turnstile'?host:settings).append(node);
  }
  enableGemini();
}
function restoreGeneralVerification(){
  for(const [node,{parent,next}] of [...generalControlHomes].reverse())parent.insertBefore(node,next?.parentNode===parent?next:null);
  generalControlHomes.clear();
}
let online=null,onlineUI=null,onlineStatus=null,localHouse='ashen';
let state = createGame(), selected = '5,6', selectedArmy = null, tab = 'land', orderMode = null, activeRuler = 'wintermere', proposals = [], epoch = 0, toastTimer, outcomeShown = false;
const COAST_KEY = SAVE_KEY + '.east-bridge';
let activeSaveKey = SAVE_KEY;
let loadError = null, launchBusy = false, lastSavedCampaign = null;
let restored = false, config = {}, client = new DiplomacyClient(), turnstileWidget = null, challengeToken = '';
let turnBusy = false;
// Resume older saves at the exact tactical checkpoint, once, before resuming orders.
function boardCampaign(next) {
  if(!onlineOptions){
    if(pendingEncounter(next)){resolveEncounterAutomatically(next);returnFromEncounter(next);}
    configureOfflineBattles(next,{enabled:true,preference:'auto'});
  }
  return next;
}
const battlePending = () => !onlineOptions && !!pendingEncounter(state);
const offlineResolutionPending = () => !onlineOptions && !!state.offlineTurn;
const planningLocked = () => turnBusy || battlePending() || offlineResolutionPending();
let proposalConversation = null;
let allianceUI = null, formalUI=null;
let sending = false, compactCouncil = false, reviewedTrade = null;
let configReady = false, verificationLoad = null, geminiChoiceMade = false;
let configurationFailure = false;
const replyDiagnostics = new Map();
const councilJobs = new Map();
const councilSequences = createCouncilSequenceRunner();
const interruptedCouncilSequences = new Map();
const failedPrivateReplies = new Map();
const privateDispatchJobs = new Set(), quietLetters = new Map();
let cancellingInterruptedCouncils = false;
function takeCouncilChallenge() { const token=challengeToken;challengeToken='';return token; }
async function cancelInterruptedCouncilSequences() {
  if(cancellingInterruptedCouncils||!onlineOptions||!online?.online||onlineStatus?.meta?.activeHouse!==localHouse||onlineStatus?.meta?.ready[localHouse])return;
  cancellingInterruptedCouncils=true;
  try {
    for(const [id,start] of interruptedCouncilSequences) {
      if(councilSequences.busy(id))continue;
      if(!councilSequenceValid(state,localHouse,start)){interruptedCouncilSequences.delete(id);continue;}
      try{await online.submit('councilFinalize',{start,cancelled:true},{waitForApplied:true});interruptedCouncilSequences.delete(id);}
      catch{break;} // Reconnection will try closing the anchor again, never Gemini.
    }
  } finally { cancellingInterruptedCouncils=false;allianceUI?.render(); }
}
const councilCampaignIdentity = () => onlineOptions
  ? `${onlineOptions.lobbyId}:${onlineStatus?.meta?.epoch}:${onlineStatus?.meta?.activationId}:${localHouse}` : state;
const normalCouncilBusy = id => councilSequences.busy(id) || state.allianceCouncils?.some(c => c.id===id && c.activeSequence && councilSequenceValid(state,c.activeSequence.actor,{councilId:id,entryId:c.activeSequence.anchorId,turn:c.activeSequence.turn,seed:c.activeSequence.seed}));
const formalCouncilBusy = id => isFormalCouncilBusy(state,id);
function abandonRestoredCouncilSequences() {
  for (const c of state.allianceCouncils || []) if (c.activeSequence?.status === 'pending') {
    c.activeSequence.status = 'cancelled'; c.activeSequence.currentSpeaker = null;
  }
}
function refreshCouncilConversation() { save(); allianceUI?.render(); formalUI?.render(); renderDispatches(); }
function councilDiagnosticFor(id) {
  const cached=replyDiagnostics.get(`council:${id}`);if(cached)return cached;
  const c=state.allianceCouncils?.find(c=>c.id===id),q=c?.activeSequence;
  return Object.values(q?.failed||{}).findLast(r=>r.diagnostic)?.diagnostic
    ||q?.failureHistory?.findLast(r=>r.diagnostic)?.diagnostic
    ||state.cooperation?.formalProposals?.filter(p=>p.councilId===id).flatMap(p=>Object.values(p.responses)).findLast(r=>r.diagnostic)?.diagnostic;
}
function recordCouncilDiagnostic(id,response) {
  // A later ruler succeeding must not erase an earlier ruler's timeout.
  if (response?.diagnostic) recordReplyDiagnostic(`council:${id}`,response);
}
let queueVerificationPending = false;
function resumeCouncilVerification(status) {
  if (status !== 'verification' || queueVerificationPending) return;
  queueVerificationPending = true;
  queueMicrotask(() => {
    queueVerificationPending = false;
    if (!client.hasSession() && !client.sessionRequest) enableGemini();
  });
}
const queueNotice = status => status === 'verification' ? 'Queued for Gemini. Complete verification below to send.'
  : status === 'cooldown' ? 'Queued for Gemini. Sending automatically when the cooldown ends.'
  : status === 'sending' ? 'The council is composing a reply…' : 'Waiting for the current conversation…';
try {
  if (!onlineOptions && localStorage.getItem(COAST_KEY)) $('coast-label').textContent = 'Continue East Bridge';
  const saved = onlineOptions ? null : localStorage.getItem(SAVE_KEY);
  if (saved) { state = parseSave(unpackSave(saved)); abandonRestoredCouncilSequences(); restored = true; lastSavedCampaign = saved; }
} catch (error) { loadError = error; $('load-warning').hidden = false; $('load-warning').textContent = `Your saved campaign could not be loaded: ${error.message} Starting a new reign will replace it.`; }
installArtFallbacks(document);
$('resume').disabled = !restored;
$('welcome').addEventListener('cancel', event => { event.preventDefault(); });
launchProgress('Preparing the main menu', 2);
// Decorative images load alongside the interactive menu and board.
void preloadAllArt().then(() => map.draw()).catch(() => {});
let displayedState=knowledgeView(state,localHouse);
const sound=installCampaignAudio();
const map = new WorldMap($('map'), { getState: () => displayedState, onSelect: selectTile, onStrategicMarker: marker => {sound.selected();if(marker.letterId)post.read(marker.letterId);else if(marker.operationId){table.open();tab='war-room';render();document.querySelector(`[data-operation-card="${marker.operationId}"]`)?.scrollIntoView({block:'center'});}else if(marker.councilId)allianceUI?.open(marker.councilId);else if(marker.ruler)openDiplomacy(marker.ruler);} });
const table=installTable({
  map,state:()=>displayedState,owner:()=>localHouse,select:goTo,talk:openDiplomacy,notify:toast,
  cancel:()=>{orderMode=null;navalOrder=null;},refresh:render,
  issue:decree=>perform('royalDecree',{decree},()=>chooseRoyalDecree(state,localHouse,decree)),
  commit:r=>{
    orderMode=null;
    const ok=perform('order',{army:r.id,tile:r.to,order:r.order},()=>orderArmy(state,localHouse,r.id,r.to,r.order));
    render();
    if(ok)toast('Order queued for turn end.');
  }
});
const strategicPicker=installStrategicMapPicker(document,{getState:()=>currentView(),getViewer:()=>localHouse,getCamera:()=>map,onError:toast});
commandUI=installCommandUI({getState:()=>state,getView:()=>currentView(),getOwner:()=>localHouse,perform,toast,onOpen:showGeneralVerification,onClose:restoreGeneralVerification,canAct:()=>!planningLocked()&&(!onlineOptions||onlineStatus?.online&&onlineStatus?.meta?.activeHouse===localHouse&&onlineStatus?.meta?.phase==='planning'&&!onlineStatus?.meta?.ready[localHouse]),send:(id,message)=>{const campaign=state,requestEpoch=epoch;return client.send(campaign,localHouse,message,challengeToken,$('use-gemini').checked,{generalId:id,actorHouseId:localHouse,isCurrent:()=>state===campaign&&epoch===requestEpoch});}});

function currentView() { displayedState=knowledgeView(state,localHouse);return displayedState; }
async function confirmOrder(...args){
  const version=epoch;
  if(!await confirmAction(...args))return false;
  if(turnBusy||epoch!==version){
    toast('The campaign has changed. Review your order again.');
    return false;
  }
  return true;
}
function toast(message) { $('toast').textContent = message; $('toast').hidden = false; clearTimeout(toastTimer); toastTimer = setTimeout(() => { $('toast').hidden = true; }, 4200); }
const armySortUI=installArmySortUI({getState:()=>state,getOwner:()=>localHouse,perform,toast,canAct:()=>!planningLocked()&&(!onlineOptions||onlineStatus?.online&&onlineStatus?.meta?.activeHouse===localHouse&&onlineStatus?.meta?.phase==='planning'&&!onlineStatus?.meta?.ready[localHouse])});
function save() {
  if(onlineOptions)return !!online?.online;
  try { state.presentation ??= { reducedEffects: false };
    state.presentation.board = { x: map.x, y: map.y, zoom: map.zoom, selected, selectedArmy, tab };
    const serialized = JSON.stringify(state);
    lastSavedCampaign = writeLocalSave(localStorage, activeSaveKey, serialized);
    if (activeSaveKey === COAST_KEY) $('coast-label').textContent = 'Continue East Bridge';
    else { restored = true; $('resume').disabled = false; }
    $('save-status').textContent = state.phase==='founding'?'Founding progress saved on this device':`Saved on this device · turn ${state.turn}`; return true; }
  catch { $('save-status').textContent = 'Save unavailable · export a copy'; return false; }
}
function changed(preserveOffers=false) { if(!turnBusy)showTurnProgress(null); refreshKnowledge(state); if(onlineOptions){render();return;} epoch++; proposals = []; /* Exact unresolved terms remain available and are revalidated on acceptance. */ save(); render(); }
function perform(type,args,localAction) {
  if(planningLocked())return false;
  if(state.phase==='founding'&&type!=='found'){toast('Found all kingdoms before issuing orders.');return false;}
  if(onlineOptions){if(onlineStatus?.meta?.phase==='planning'&&!['read','councilRead','takeover'].includes(type)&&(onlineStatus.meta.activeHouse!==localHouse||onlineStatus.meta.ready[localHouse])){toast('Wait for your House’s activation. You can inspect the realm and prepare drafts.');return false;}if(!online){toast('Connecting to the campaign…');return false;} if(type==='generalChat')return online.submit(type,args,{waitForApplied:true}).then(()=>true).catch(e=>{toast(e.message);return false;}); online.submit(type,args).then(()=>sound.accepted(type,args)).catch(e=>toast(e.message));return true;}
  const ok=result(localAction());
  if(ok)sound.accepted(type,args);
  return ok;
}
function result(action) { if (!action.ok) toast(action.error); else changed(); return action.ok; }
let pendingBoarding=null;
function requestBoarding(armyId,fleetId) {
  const view=currentView(),plan=boardingPlan(view,localHouse,armyId,fleetId);
  if(!plan.ok){toast(plan.error);return false;}
  const args={army:armyId,fleet:fleetId,count:plan.count};
  if(plan.remaining){
    pendingBoarding=args;map.previewBoarding=args;map.draw();
    $('boarding-preview-counts').textContent=`${plan.count+plan.remaining} troops selected · ${plan.count} will board · ${plan.remaining} will remain ashore.`;
    $('boarding-preview').showModal();return false;
  }
  return submitBoarding(args);
}
function submitBoarding(args) {
  const ok=perform('fleetEmbark',args,()=>orderEmbark(state,localHouse,args.army,args.fleet,args.count));
  if(ok){orderMode=null;toast('Boarding order queued. Troops will march to the transport and board automatically.');}
  return ok;
}
$('boarding-preview-confirm').addEventListener('click',()=>{
  const args=pendingBoarding;pendingBoarding=null;$('boarding-preview').close();if(args)submitBoarding(args);render();
});
$('boarding-preview').addEventListener('close',()=>{pendingBoarding=null;map.previewBoarding=null;map.draw();});
const hideFieldReport=installFieldReport(map);
function selectTile(id) {
  if(navalOrder){
    const {fleet,order}=navalOrder;
    if(perform('fleetOrder',{fleet,tile:id,order},()=>orderFleet(state,localHouse,fleet,id,order))){
      navalOrder=null;
      selected=map.selected=id;
      toast('Fleet orders issued for turn end.');
    }
    render();
    return;
  }
  sound.selected();
  table.open();

  const shipAction=selectedArmy&&(orderMode||state.armies.some(a=>a.id===selectedArmy&&a.tile===selected))?armyShipClick(currentView(),localHouse,selectedArmy,id,orderMode):null;
  if(shipAction){
    const p=shipAction.args;const ok=shipAction.type==='fleetEmbark'?requestBoarding(p.army,p.fleet):perform(shipAction.type,p,()=>orderArmy(state,localHouse,p.army,p.tile,p.order));
    if(ok){orderMode=null;if(shipAction.type!=='fleetEmbark')toast('Ranged attack queued for the end of your turn.');}
    selected=id;map.selected=id;tab='land';render();return;
  }
  if (orderMode && selectedArmy) {
    const preview=routePreview(displayedState,localHouse,selectedArmy,id,orderMode);
    if(preview){table.preview(preview);return;}
    const ok = perform('order',{army:selectedArmy,tile:id,order:orderMode},()=>orderArmy(state,localHouse,selectedArmy,id,orderMode));
    if (ok) { toast('Army orders issued. They resolve when you end the turn.'); orderMode = null; }
  }
  selected = id; map.selected = id;
  const army = state.armies.find(a => a.tile === id && a.owner === localHouse);
  if (!orderMode && army) selectedArmy = army.id;
  tab = 'land'; $('panel').scrollTop = 0; render();
}
function goTo(id, armyId) { sound.selected();table.open();selected = id; selectedArmy = armyId || state.armies.find(a => a.tile === id && a.owner === localHouse)?.id || null; tab = 'land'; map.selected = id; map.center(id); $('panel').scrollTop = 0; render();
  if(armyId){
    // An explicit army selection should open on its orders, including in the phone sheet.
    const panel=$('panel'),card=panel.querySelector('.field-army.selected');
    if(card&&card.getBoundingClientRect().bottom>panel.getBoundingClientRect().bottom){
      panel.scrollTop+=card.getBoundingClientRect().top-panel.getBoundingClientRect().top-5;
    }
  }
}
function render() {
  hideFieldReport();
  if(!onlineOptions)configureOfflineBattles(state,{enabled:true,preference:'auto'});
  refreshKnowledge(state);displayedState=knowledgeView(state,localHouse);
  const view=displayedState;
  sound.board(view,localHouse);
  const k = kingdom(state,localHouse),{income}=economyProjection(state,localHouse),population=populationProjection(state,localHouse);
  $('turn').textContent = state.phase==='founding'?'Founding':`Turn ${state.turn}`;
  $('season').textContent = state.phase==='founding'?'BEFORE TURN 1':`${['SPRING', 'SUMMER', 'AUTUMN', 'WINTER'][(state.turn - 1) % 4]} · YEAR ${Math.floor((state.turn - 1) / 4) + 1}`;
  const founding=state.phase==='founding';
  $('resources').innerHTML = RESOURCES.map(r => `<div class="resource" title="${founding?'Starting supplies':`${escape(r)}: ${income[r]>=0?'+':''}${income[r]} next turn`}"><span class="resource-icon"><i class="trade-resource resource-${r}" aria-hidden="true"></i></span><div><small>${r}</small><b>${k.resources[r]}</b><span class="income ${!founding&&income[r]<0?'negative':''}">${founding?'Starting supplies':`${income[r]>=0?'+':''}${income[r]} / turn`}</span></div></div>`).join('') + `<div class="resource population-resource" title="${founding?'Population growth begins on Turn 1.':escape(populationBreakdown(population))}"><span class="resource-icon">♟</span><div><b class="population-label">${founding?`Population: ${k.population} · ready to settle`:`Population: ${k.population}/${population.capacity} · ${population.change>=0?'+':''}${population.change} next turn`}</b><small>${k.happiness}% content · ${founding?'Awaiting Turn 1':'breakdown in Realm'}</small></div></div>`;
  for(const r of ['food','gold']){
    const amount=Number(income[r]||0);
    const name=r==='food'?'Food':'Gold';
    const total=$(r+'-total');
    total.title=name+' in storage'+(founding?'':', '+(amount>=0?'+':'')+amount+' projected next turn');
    total.setAttribute('aria-label',name+' '+k.resources[r]+(founding?'':', '+(amount>=0?'+':'')+amount+' next turn'));
    total.innerHTML='<i class="trade-resource resource-'+r+'" aria-hidden="true"></i><small>'+name+'</small> '+Number(k.resources[r])+(founding?'':' <em class="'+(amount<0?'loss':'')+'">'+(amount>=0?'+':'')+amount+'</em>');
  }
  const rivals = state.kingdoms.filter(h => h.id !== localHouse && alive(state, h.id)), allies = rivals.filter(h => treaty(state, localHouse, h.id, 'alliance') || treaty(state, localHouse, h.id, 'vassalage'));
  const held=settlements(state,localHouse).length;
  $('objective').textContent = state.phase==='founding'?`${Object.values(state.founding.houses).filter(h=>h.founded).length}/${state.kingdoms.length} capitals founded · choose your region`:`${held} settlement${held===1?'':'s'} · crown requires 60% of the realm · ${allies.length}/${Math.floor(rivals.length / 2) + 1} allies · Accord ${(state.crownProgress?.[localHouse]??state.diplomaticTurns)}/3 turns`;
  $('end-turn').disabled = turnBusy || battlePending() || !!state.outcome || state.phase==='founding';
  if(!onlineOptions)$('end-turn').textContent=battlePending()?'Battle pending':offlineResolutionPending()?'Resume turn':state.phase==='founding'?'Found all kingdoms':'End turn';
  document.querySelectorAll('[data-tab]').forEach(b => { b.disabled=state.phase==='founding'; b.classList.toggle('active', b.dataset.tab === tab); b.setAttribute('aria-current', b.dataset.tab === tab ? 'page' : 'false'); });
  const scroll = $('panel').scrollTop;
  $('panel').innerHTML = state.phase==='founding'?foundingPanel(view,localHouse,selected):tab === 'land' ? landPanel() : tab === 'realm' ? realmPanel() : tab === 'council' ? councilPanel() : tab === 'intelligence' ? intelligencePanel(view) : tab === 'war-room' ? warRoomPanel(view)+vassalPanel(view,localHouse) : ledgerPanel();
  $('panel').scrollTop = scroll;
  $('latest-events').innerHTML = chronicle(view,localHouse)+view.events.map(e => `<div class="event"><b>T${e.turn}</b>${escape(e.message)}</div>`).join('');
  $('developments-body').innerHTML = kingdomDevelopmentsPanel(view,localHouse,12);
  const developments=kingdomDevelopments(view,localHouse,24),recent=developments.filter(e=>e.turn===state.turn).length;
  $('developments-button').textContent=`Developments${recent?` · ${recent}`:''}`;
  $('developments-button').classList.toggle('has-developments',recent>0);
  $('developments-button').disabled=founding;
  const t = view.tiles[selected]; $('coordinates').textContent = `${t.name || TERRAINS[t.terrain].name} · ${t.id}`;
  $('order-hint').hidden = !orderMode&&!navalOrder;
  $('target-prompt').textContent = navalOrder ? ({
    move:'Choose a water or river destination',attack:'Choose an enemy ship or coastal target',
    intercept:'Select waters to patrol',blockade:'Choose waters beside the port',unload:'Choose a landing on shore'
  }[navalOrder.order]) : orderMode==='attack'?'Select an enemy tile':'Choose a destination';
  map.aiming=!!(orderMode||navalOrder);map.armyId = selectedArmy; map.selected = selected; map.reducedEffects = !!state.presentation?.reducedEffects; map.draw();
  renderDispatches(view);
  table.draw(view,tab);
  onlineUI?.render(onlineStatus,state);
  if ($('diplomacy').open) renderDiplomacy();
  allianceUI?.render();commandUI?.update();
  if (state.outcome && !outcomeShown) {
    outcomeShown = true; $('outcome-title').textContent = state.outcome.won ? 'The crown is yours.' : 'A dynasty falls.';
    $('outcome-reason').textContent = state.outcome.reason;
    if (!$('welcome').open) $('outcome').showModal();
  }
}
function landPanel() {
  const state=displayedState;
  const t = state.tiles[selected], k = kingdom(state, localHouse), owner = kingdom(state, t.owner), armies = state.armies.filter(a => a.tile === selected).sort((a,b) => Number(b.owner === localHouse)-Number(a.owner === localHouse) || Number(b.id === selectedArmy)-Number(a.id === selectedArmy));
  let html = `<span class="eyebrow">${escape(owner?.name || 'THE UNCLAIMED MARCHES')}</span><div class="selection-title"><h2>${escape(t.name || TERRAINS[t.terrain].name)}</h2><span class="badge">${escape(t.id)}</span></div><div class="tile-meta">${TERRAINS[t.terrain].name}${t.resource ? ` · ${t.quality} ${t.resource} deposit` : ''}${t.river ? ' · River crossing' : ''}${t.road ? ' · Road' : ''}</div>`;
  if(t.terrain==='water'&&t.fog==='visible'){
    const ships=fleetPanel(state,selected,localHouse);
    if(ships)return ships;
    return '<span class="eyebrow">Open water</span><div class="selection-title"><h2>Sea</h2><span class="badge">'+escape(t.id)+'</span></div><p class="fine">Select a fleet to sail here. Coastal towns and shipyards must stand on land.</p>';
  }
  if(t.owner===localHouse&&['city','town','fort'].includes(t.building)){
    html+='<div class="button-row"><button data-jump="muster">Recruit troops</button><button data-jump="works">Build or upgrade</button></div>';
  }
  html+=premiumRegionPanel(state,t);
  const observations=(state.lastSeenArmies||[]).filter(a=>a.tile===selected).map(a=>`<article class="realm-card last-seen"><strong>${escape(kingdom(state,a.owner).name)} army · Last seen T${a.turn}</strong><p>${state.turn-a.turn} turns ago · Estimated strength when observed: ${a.minimum}–${a.maximum}${a.intelligenceFresh?' · Recent spy report':''}</p>${a.objective?`<p>Reported objective: ${escape(a.objective)} (T${a.turn})</p>`:''}<p class="fine">The army may have moved or changed strength.</p></article>`).join('');
  if(t.fog!=='visible')return html+`<p class="fog-notice">${t.fog==='unknown'?'UNEXPLORED · Scout this region to discover resources and settlements.':`LAST OBSERVED TURN ${t.observedTurn} · Geography and structures are remembered. Ownership and defenses may have changed.${t.intelligenceFresh?' Recent spy access.':''}`}</p>${t.knownCapital?`<p>Known starting capital of ${escape(kingdom(state,t.knownCapital).name)}. Current ownership, buildings and garrison are unknown.</p>`:t.building?`<p>Last known structure: ${escape(BUILDINGS[t.building].name)}</p>`:''}${observations}${fleetPanel(state,selected,localHouse)}<p class="fine">Send a force here to scout. Current battle losses and structure targets require observation.</p>`;
  html += battlePreview(state,selectedArmy,selected);
  html += observations + fleetPanel(state,selected,localHouse) + shipyardPanel(state,selected,localHouse);
  html += armyCards(state,armies,localHouse,selectedArmy);
  html += buildingInspection(state,t);
  html += structureActions(state,t,selectedArmy);
  if (t.owner === localHouse && ['city', 'town', 'fort'].includes(t.building)) {
    html += '<section tabindex="-1" id="muster">'+musterBrowser(state,t)+'</section>';
  }
  if (t.owner === localHouse || !t.owner) {
    html += '<section tabindex="-1" id="works">'+constructionBrowser(state,t)+'</section>';
  } else html += `<div class="realm-card"><p class="fine">${atWar(state, localHouse, t.owner) ? 'Enemy territory. March an army here to invade.' : 'Neutral borders. Negotiate an alliance for military access, or declare war.'}</p><button class="full" data-talk="${t.owner}">Visit ${escape(owner.name)}</button></div>`;
  if(t.owner===localHouse && (['city','town','tradeOutpost'].includes(t.building)||t.market))html+=tradePanel(state,t)+commercialConnections(state,t);
  html += ambassadorCards(state.ambassadors.filter(a => a.tile === selected && a.status !== 'dead'));
  return html;
}
function populationPanel(){
  const p=populationProjection(state,localHouse);
  return `<details class="population-details" open><summary>Population: ${p.population}/${p.capacity} · ${p.change>=0?'+':''}${p.change} next turn</summary><ul>${[...p.bonuses,...p.penalties].filter(b=>b.amount).map(b=>`<li>${escape(b.label)}: ${b.amount>0?'+':''}${b.amount}</li>`).join('')}</ul>${p.blockers.map(b=>`<p class="negative">${escape(b)}</p>`).join('')}<p class="fine">Capacity: 150 per city +50 per city upgrade, 80 per town, +8 per farm level. Growth is capped at ${p.limit} per turn.${p.nextCapacity!==p.capacity?` Capacity after construction: ${p.nextCapacity}.`:''} Forecast assumes current orders and resources; battles or new orders can change it.</p></details>`;
}
function realmPanel() {
  const state=displayedState;
  const k = kingdom(state, localHouse), { income, routes } = economyProjection(state, localHouse);
  return `<span class="eyebrow">${escape(k.name.toUpperCase())}</span><h2>Your realm</h2>${royalOpeningPanel(state,localHouse)}${openingBriefingPanel(state,localHouse)}${kingdomDevelopmentsPanel(state,localHouse)}<div class="stat-grid"><span>Build / recruit orders</span><b>${k.commands}/${commandLimit(state, localHouse)}</b><span>Population happiness</span><b>${k.happiness}%</b><span>Connected trade routes</span><b>${routes}</b><span>Settlements</span><b>${settlements(state, localHouse).length}</b></div><div class="section-label">TAX POLICY</div><label>Balance income and growth<select id="tax">${['low', 'medium', 'high'].map(t => `<option ${k.tax === t ? 'selected' : ''}>${t}</option>`).join('')}</select></label><p class="fine">Low taxes grow population and happiness. High taxes produce gold but reduce happiness.</p><div class="section-label">NET CHANGE NEXT TURN</div><div class="stat-grid realm-income">${RESOURCES.map(r => `<span><i class="trade-resource resource-${r}" aria-hidden="true"></i>${r}</span><b class="${income[r] < 0 ? 'negative' : ''}">${income[r] >= 0 ? '+' : ''}${income[r]}</b>`).join('')}</div><div class="section-label">YOUR SETTLEMENTS</div>${settlements(state, localHouse).map(t => `<button class="full" data-goto="${t.id}"><i class="court-icon keep" aria-hidden="true"></i>${escape(t.name)} · ${t.id}</button>`).join('')}<div class="section-label">YOUR ARMIES</div>${armiesOf(state, localHouse).map(a => `<button class="full" data-goto="${a.tile}" data-army="${a.id}"><i class="court-icon blades" aria-hidden="true"></i>${escape(armyName(a))} · ${sizeOf(a)} troops · ${a.tile}</button>`).join('')}${navalOverview(state,localHouse)}${generalRoster(state,localHouse)}${vassalPanel(state,localHouse)}${populationPanel()}${economySummary(state)}${rivalTurnReports(state)}${tradePanel(state)}${battleReports(state)}${ambassadorPanel()}<p class="fine">Roads must connect every hex between settlements to earn trade income. Trade agreements permit economic routes through your partners' land; alliances permit army passage.</p>`;
}
function sharedRecord(house) {
  const entries=house.memories.filter(m=>m.subject===localHouse&&m.verified&&m.standing).slice(-3).reverse();
  if(!entries.length)return '';
  return '<details class="shared-record"><summary>Shared history</summary>'+entries.map(m=>
    '<p><b>Turn '+m.turn+'</b> '+escape(m.text)+'<br><small>Trust then '+m.standing.trust+' · Now '+house.relations[localHouse].trust+'</small></p>'
  ).join('')+'</details>';
}
function councilPanel() {
  const state=displayedState;
  return `${systemTitle('diplomacy')}${allianceButtons(state,localHouse)}${vassalPanel(state,localHouse)}${tradePanel(state)}<span class="eyebrow">${state.kingdoms.length-1} RULERS. MANY AMBITIONS.</span><h2>The great houses</h2><p class="fine">Send exact terms for each ruler to consider. Accepted terms take effect immediately. Ratify any offer drafted from a letter.</p>${state.kingdoms.filter(k => k.id !== localHouse).map(k => { const r = k.relations[localHouse], status = !alive(state, k.id) ? 'Fallen' : atWar(state, localHouse, k.id) ? 'At war' : treaty(state, localHouse, k.id, 'alliance') ? 'Allied' : 'At peace'; return `<article class="house-card" style="--house:${k.color}">${portrait(state,k.id,'house-sigil')}<h3>${escape(k.name)}</h3><p>${escape(state.controllers?.[k.id]?.kind==='human'?state.controllers[k.id].name+' · HUMAN':k.ruler)} · ${status}</p><p>Opinion ${r.opinion > 0 ? '+' : ''}${r.opinion} · Trust ${r.trust > 0 ? '+' : ''}${r.trust}<br>${k.honor > .8 ? 'Honorable' : k.honor < .4 ? 'Unpredictable' : 'Pragmatic'} · ${k.aggression > .7 ? 'Warlike' : k.greed > .8 ? 'Mercantile' : 'Watchful'}</p>${sharedRecord(k)}${politicalCard(state,k.id)}${foreignEconomy(state,k.id)}<button data-talk="${k.id}" ${!alive(state, k.id) ? 'disabled' : ''}>Enter the council chamber →</button></article>`; }).join('')}`;
}
function ledgerPanel(rulerId = null) {
  const state=displayedState;
  const pledges = state.pledges.filter(p => [p.debtor, p.creditor].includes(localHouse) && (!rulerId || [p.debtor, p.creditor].includes(rulerId)));
  const treaties = state.treaties.filter(t => t.parties.includes(localHouse) && (!rulerId || t.parties.includes(rulerId)));
  const marriages=(state.royalBonds?.marriages||[]).filter(m=>m.parties.includes(localHouse)&&(!rulerId||m.parties.includes(rulerId)));
  const familyCards=marriages.map(m=>`<div class="pledge-card"><strong>Royal marriage · ${escape(m.status)}</strong><p>${m.members.map(x=>`${escape(kingdom(state,x.house).name)}: ${escape(x.role)}`).join(' &amp; ')}</p><p>${escape(describeIntent(m.terms))}</p><p>Joined on turn ${m.turn} · peace/defense term ends on turn ${m.turn+m.terms.duration}${m.terms.shipmentAmount?` · ${Math.max(0,m.terms.shipmentTurns-m.shipmentsPaid)} scheduled shipments remain`:''}</p></div>`).join('');
  return `${familyCards}<span class="eyebrow">A WORD IS A DEBT</span><h2>Oaths & treaties</h2><p class="fine">Allies must travel, gather troops and finish construction. Delays can break a promise. Defenders must stay on station for two turns.</p>${treaties.map(t => `<div class="pledge-card"><strong>${escape(t.type)} · ${escape(kingdom(state, t.parties.find(p => p !== localHouse)).name)}</strong><p>Expires on turn ${t.expires} (${t.expires - state.turn} left)</p></div>`).join('')}${pledges.length ? pledges.slice().reverse().map(p => `<div class="pledge-card"><strong>${escape(LABELS[p.intent.type])}</strong><p>${escape(kingdom(state, p.debtor).name)} → ${escape(kingdom(state, p.creditor).name)}</p><p>${escape(describeIntent(p.intent))}</p><p class="${p.status}">${escape(p.status.toUpperCase())} · Due turn ${p.deadline}${['DEFEND', 'PLEDGE_DEFEND'].includes(p.intent.type) ? ` · On station ${p.held}/2` : ''}</p>${p.status === 'pending' && p.debtor === localHouse && p.intent.type === 'PROMISE' ? `<button class="full" data-deliver="${p.id}">Deliver promised resources</button>` : ''}</div>`).join('') : '<p class="empty">No military or payment pledges yet. Negotiate one with a ruler.</p>'}`;
}

$('panel').addEventListener('click', async e => {
  const b = e.target.closest('button'); if (!b || b.disabled) return;
  const d = b.dataset;
  if(d.board)return;
  if(d.jump){
    const target=$(d.jump);
    target?.focus({preventScroll:true});
    const anchor=target?.querySelector('.keep-tiers')||target;
    const panel=$('panel');
    if(anchor)panel.scrollTop+=anchor.getBoundingClientRect().top-panel.getBoundingClientRect().top-10;
    return;
  }
  if(d.decree){perform('royalDecree',{decree:d.decree},()=>chooseRoyalDecree(state,localHouse,d.decree));return;}
  if(d.navalAction){
    const action=d.navalAction,fleet=d.fleet;
    if(!['embark','merge','escort','build','cancel'].includes(action))sound.selected();
    if(['move','attack','unload','intercept','blockade'].includes(action)){orderMode=null;selectedArmy=null;navalOrder={fleet,order:action};table.fold();$('toast').hidden=true;render();return;}
    if(action==='build')perform('shipBuild',{tile:d.tile,ship:d.ship},()=>queueShip(state,localHouse,d.tile,d.ship));
    if(action==='cancel')perform('shipCancel',{id:d.id},()=>cancelShip(state,localHouse,d.id));
    if(action==='embark')requestBoarding(d.army,fleet);
    if(action==='hold'){navalOrder=null;perform('fleetOrder',{fleet,order:'hold'},()=>orderFleet(state,localHouse,fleet,null,'hold'));}
    if(action==='escort'||action==='merge'){const partner=document.querySelector(`[data-fleet-partner="${fleet}"]`)?.value;if(partner){if(action==='escort')perform('fleetOrder',{fleet,tile:partner,order:'escort'},()=>orderFleet(state,localHouse,fleet,partner,'escort'));else perform('fleetMerge',{fleet,other:partner},()=>mergeFleets(state,localHouse,fleet,partner));}}
    return;
  }
  if(d.foundCity){
    perform('found',{tile:d.foundCity},()=>{
      const next=structuredClone(state);let r=foundCity(next,localHouse,d.foundCity);
      if(r.ok)r=foundAIKingdoms(next);
      if(r.ok){state=next;selectedArmy=state.armies.find(a=>a.owner===localHouse)?.id||null;currentView();map.home();table.open('queue');if(state.phase==='playing')toast('THE REALM IS FOUNDED. Turn 1 begins.');}
      return r;
    });return;
  }
  if(d.legacyOrder){const a=state.armies.find(a=>a.id===d.legacyOrder&&a.owner===localHouse);if(a?.legacyOrder&&await confirmOrder('Restore this order?',`Your army will ${a.legacyOrder.order} toward ${a.legacyOrder.target}. The route and current borders will be checked again.`,'Restore order'))perform('order',{army:a.id,tile:a.legacyOrder.target,order:a.legacyOrder.order==='bombard'?'attack':a.legacyOrder.order},()=>orderArmy(state,localHouse,a.id,a.legacyOrder.target,a.legacyOrder.order==='bombard'?'attack':a.legacyOrder.order));return;}
  if(d.operationAnswer)perform('operationAnswer',{id:d.operationAnswer,decision:d.decision,member:d.member||localHouse},()=>respondOperation(state,localHouse,d.operationAnswer,d.decision,d.member||localHouse));
  if(d.cooperationAnswer)perform('cooperationAnswer',{id:d.cooperationAnswer,decision:d.decision},()=>respondCooperation(state,localHouse,d.cooperationAnswer,d.decision));
  if(d.operationSupply)perform('operationSupply',{id:d.operationSupply},()=>supplyOperation(state,localHouse,d.operationSupply));
  if(d.operationLeave)perform('operationLeave',{id:d.operationLeave},()=>leaveOperation(state,localHouse,d.operationLeave));
  if(d.openIntelligence){tab='intelligence';render();}
  if('recruitSpy' in d)perform('recruitSpy',{},()=>recruitSpy(state,localHouse));
  if(d.assignSpy)perform('assignSpy',{spy:d.assignSpy,host:document.querySelector(`[data-spy-host="${d.assignSpy}"]`).value,mission:document.querySelector(`[data-spy-mission="${d.assignSpy}"]`).value},()=>assignSpy(state,localHouse,d.assignSpy,document.querySelector(`[data-spy-host="${d.assignSpy}"]`).value,document.querySelector(`[data-spy-mission="${d.assignSpy}"]`).value));
  if(d.recallSpy)perform('assignSpy',{spy:d.recallSpy,host:null},()=>assignSpy(state,localHouse,d.recallSpy,null));
  if(d.payRansom)perform('ransom',{spy:d.payRansom},()=>paySpyRansom(state,localHouse,d.payRansom));
  if(d.captiveSpy && (d.captiveAction!=='execute'||await confirmOrder('Execute this spy?','Their House will remember this. Executing an allied spy in peacetime causes a major diplomatic incident.','Execute spy',{danger:true,section:'Royal intelligence'})))perform('captive',{spy:d.captiveSpy,action:d.captiveAction},()=>resolveCaptive(state,localHouse,d.captiveSpy,d.captiveAction));
  if(d.structureArmy)perform('structure',{army:d.structureArmy,tile:d.structureTile,structure:d.structureType,mode:d.structureMode},()=>orderStructureAttack(state,localHouse,d.structureArmy,d.structureTile,d.structureType,d.structureMode));
  if(d.order||d.attackOrder||d.hold)sound.selected();
  if(d.attackOrder){selectedArmy=d.attackOrder;orderMode='attack';table.fold();map.armyId=selectedArmy;render();$('toast').hidden=true;}
  if(d.tradeDecline)perform('declineTrade',{id:Number(d.tradeDecline)},()=>declineTrade(state,localHouse,{id:Number(d.tradeDecline)}));
  if(d.tradeReview||d.tradeCounter){const offer=state.commerce.offers.find(o=>o.id===Number(d.tradeReview||d.tradeCounter)&&(o.to||'ashen')===localHouse&&o.expires>=state.turn&&o.status==='pending');if(offer){openDiplomacy(offer.from,false);reviewedTrade=offer.id;proposals=[offer.intent];storeOffers();save();renderProposals();if(d.tradeCounter)loadOffer(offer.intent);}}

  if(d.highwayFrom){const copy=structuredClone(state),preview=buildHighway(copy,localHouse,d.highwayFrom,d.highwayTo);if(!preview.ok)toast(preview.error);else if(await confirmOrder('Build a Royal Highway?',`Upgrading ${preview.tiles} road hexes costs ${costText(preview.cost)}. Construction takes up to five turns.`,'Upgrade road',{section:'Royal works'}))perform('highway',{from:d.highwayFrom,to:d.highwayTo},()=>buildHighway(state,localHouse,d.highwayFrom,d.highwayTo));}
  if (d.build) perform('build',{tile:selected,building:d.build},()=>build(state,localHouse,selected,d.build));
  if(d.recruit)perform('recruit',{tile:selected,unit:d.recruit},()=>{const r=recruit(state,localHouse,selected,d.recruit);if(r.ok)selectedArmy=r.armyId;return r;});
  if (d.order) { selectedArmy = d.order; orderMode = 'move'; table.fold(); map.armyId = selectedArmy; render(); $('toast').hidden=true; }
  if (d.hold) { orderMode = null; perform('order',{army:d.hold,tile:selected,order:'hold'},()=>orderArmy(state,localHouse,d.hold,selected,'hold')); }
  if (d.split) perform('split',{army:d.split},()=>splitArmy(state,localHouse,d.split));
  if (d.merge) armySortUI.merge(selected);
  if (d.goto) goTo(d.goto, d.army);
  if (d.talk) openDiplomacy(d.talk);
  if (d.deliver) perform('deliver',{pledge:d.deliver},()=>deliverPledge(state,d.deliver,localHouse));
});
$('panel').addEventListener('submit',e=>{
  if(e.target.id!=='operation-form')return;e.preventDefault();
  const form=e.target,field=name=>form.elements.namedItem(name).value;
  const participants=[...form.querySelectorAll('[data-operation-house]')].filter(row=>row.dataset.operationHouse===localHouse||row.querySelector('[name=include]').checked).map(row=>{const value=name=>row.querySelector(`[name=${name}]`).value;return {house:row.dataset.operationHouse,role:value('role'),rally:value('rally'),requiredTroops:Number(value('troops')),requiredSiege:Number(value('siege')),food:Number(value('food'))};});
  const terms={name:field('operationName'),targetTile:field('objective'),objectiveType:field('objectiveType'),attackStart:Number(field('attackStart')),attackEnd:Number(field('attackEnd')),participants};
  perform('operationCreate',terms,()=>createOperation(state,localHouse,terms));
});
$('panel').addEventListener('change', e => {
  if(e.target.name==='role'&&e.target.closest('[data-operation-house]')){const row=e.target.closest('[data-operation-house]');if(e.target.value==='supply'){row.querySelector('[name=troops]').value=0;row.querySelector('[name=food]').value=30;}else{if(Number(row.querySelector('[name=troops]').value)===0)row.querySelector('[name=troops]').value=20;if(e.target.value==='siege'&&Number(row.querySelector('[name=siege]').value)===0)row.querySelector('[name=siege]').value=2;}return;}
  if(e.target.dataset.formation){perform('formation',{army:e.target.dataset.formation,formation:e.target.value},()=>setFormation(state,localHouse,e.target.dataset.formation,e.target.value));return;} if (e.target.id === 'tax' && !state.outcome) { perform('tax',{policy:e.target.value},()=>{kingdom(state,localHouse).tax=e.target.value;return {ok:true};}); } });
document.querySelectorAll('[data-tab]').forEach(b => b.addEventListener('click', () => { table.open(); tab = b.dataset.tab; orderMode = null;navalOrder=null; $('panel').scrollTop = 0; render(); }));
// Prevent orders, imports, or a second turn while a worker owns the round snapshot.
for (const type of ['click','submit','change','keydown']) document.addEventListener(type, event => {
  const battleControl=event.target.closest?.('[data-battle-ui],#welcome,#menu,#menu-button');
  const resumeControl=offlineResolutionPending()&&!battlePending()&&event.target.closest?.('#end-turn');
  if (turnBusy || (battlePending()||offlineResolutionPending()) && !battleControl && !resumeControl) { event.preventDefault(); event.stopImmediatePropagation(); }
}, true);
async function advanceOfflineTurn() {
  if(turnBusy || battlePending() || state.outcome || state.phase==='founding')return;
  orderMode=null;navalOrder=null;
  if(onlineOptions)return;
  turnBusy=true; epoch++; client.cancel(); abandonRestoredCouncilSequences(); cancelFormalConversation(state,localHouse); $('end-turn').disabled=true;
  showTurnProgress({phase:'preparing'});
  try {
    const next = await resolveTurnInWorker(state, showTurnProgress);
    const previous=state;state=next;
    if(!save()){state=previous;throw new Error('Saving the new campaign position failed. Free device storage before retrying.');}
    changed(true);
    showTurnProgress(battlePending()?null:{phase:'complete',ended:!!state.outcome});
    const completed=state;
    setTimeout(()=>{if(!turnBusy&&state===completed)showTurnProgress(null);},1600);
  } catch(error) {
    showTurnProgress(null);
    toast(`Turn could not finish. Your campaign is unchanged; try End turn again. ${error.message}`);
  } finally {
    turnBusy=false; render();
  }
  voiceNextDispatch();
}
$('end-turn').addEventListener('click', async () => {
  if(map.previewPath){toast('Confirm the route or close the preview before ending the turn.');return;}
  if(onlineOptions){perform('endActivation',{},()=>({ok:true}));return;}
  await advanceOfflineTurn();
});
$('zoom-in').onclick = () => map.setZoom(map.zoom * 1.25);
$('zoom-out').onclick = () => map.setZoom(map.zoom / 1.25);
$('home').onclick = () => map.home(); $('fit-map').onclick = () => map.fit();
function cancelTarget(){
  table.clearRoute();
  orderMode=null;
  navalOrder=null;
  render();
}
$('cancel-target').onclick=()=>{cancelTarget();$('map').focus();};
document.addEventListener('keydown', e => { if (e.key === 'Escape' && !strategicPicker.dialog.open) cancelTarget(); });
$('chronicle-button').onclick = () => $('chronicle-dialog').showModal();
$('developments-button').onclick = () => $('developments-dialog').showModal();
$('developments-body').addEventListener('click',e=>{
  const button=e.target.closest('button');if(!button)return;
  if(button.dataset.goto){$('developments-dialog').close();goTo(button.dataset.goto);}
  else if(button.dataset.talk){$('developments-dialog').close();openDiplomacy(button.dataset.talk);}
});
document.querySelectorAll('[data-close]').forEach(b => b.addEventListener('click', () => $(b.dataset.close).close()));
$('menu-button').onclick = () => $('menu').showModal();
$('help').onclick = () => $('help-dialog').showModal();
$('save-now').onclick = () => toast(save() ? 'Campaign saved on this device.' : 'Local storage is unavailable. Export a save file.');
function showNewCampaign() {
  if (onlineOptions || launchBusy) return;
  sound.stop();
  document.querySelectorAll('dialog[open]').forEach(d => d.close());
  launchMenu();
  $('launch-menu').hidden = true;
  $('new-game-form').hidden = false;
  $('start-game').textContent = restored ? 'Replace save & begin a new reign' : 'Begin your reign';
  $('welcome').showModal();
  $('preset').focus();
}
function restoreBoardPosition() {
  const board = state.presentation?.board;
  selected = state.tiles[board?.selected] ? board.selected : settlements(state, localHouse)[0]?.id || '5,6';
  selectedArmy = state.armies.some(a => a.id === board?.selectedArmy && a.owner === localHouse) ? board.selectedArmy : null;
  tab = ['land','realm','council','ledger','intelligence','war-room'].includes(board?.tab) ? board.tab : 'land';
  if (board && [board.x,board.y,board.zoom].every(Number.isFinite) && board.zoom >= .08 && board.zoom <= 10) {
    map.x = board.x; map.y = board.y; map.zoom = board.zoom;
  } else map.home();
}
async function loadCampaign(kind) {
  if (onlineOptions || launchBusy) return;
  launchBusy = true;
  sound.start();
  const settings = { seed: Number($('seed').value), preset: $('preset').value, size: Number($('game-size').value), difficulty: $('difficulty').value };
  const coast = kind === 'coast' || kind === 'restart-coast';
  const slot = coast ? COAST_KEY : SAVE_KEY;
  launchProgress(coast ? 'Opening East Bridge' : kind === 'new' ? 'Generating terrain' : 'Restoring your campaign', 0, 3);
  await paintLaunch();
  try {
    const saved = (kind === 'continue' || kind === 'coast') ? localStorage.getItem(slot) : null;
    if (kind === 'continue' && !saved) throw new Error('No saved campaign was found on this device.');
    const next = saved ? parseSave(unpackSave(saved)) : coast ? createEastBridge(innerWidth,innerHeight)
      : createGame(settings.seed, settings.preset, settings.size, settings.difficulty, $('cast-mode').value);
    launchProgress(kind === 'new' ? 'Preparing your founding expedition' : 'Restoring your saved position', 1, 3);
    await paintLaunch();
    client.cancel(); councilJobs.clear(); councilSequences.clear(); replyDiagnostics.clear();
    courts.reset(); quietLetters.clear(); failedPrivateReplies.clear(); state = boardCampaign(next);
    activeSaveKey = slot;
    lastSavedCampaign = saved;
    $('restart-coast').hidden = !coast;
    $('reduced-effects').checked = !!state.presentation?.reducedEffects;
    table.clearRoute(); navalOrder = null;
    if (coast) table.fold(); else table.open();
    abandonRestoredCouncilSequences(); epoch++; selectedArmy = null; tab = 'land'; orderMode = null; outcomeShown = false;
    displayedState = knowledgeView(state, localHouse);
    if (saved || coast) restoreBoardPosition();
    else { selected = '5,6'; map.home(); }
    render();
    launchProgress('Your realm is ready', 3, 3);
    if (!saved && !save()) toast('Changes cannot be saved here. Export a copy from the campaign menu.');
    $('welcome').close(); $('load-warning').hidden = true;
    $('map').focus();
    if (state.offlineTurn) void advanceOfflineTurn();
    else if (state.outcome) $('outcome').showModal();
  } catch (error) {
    sound.stop();
    launchFailure(error, () => loadCampaign(kind), launchMenu);
  } finally { launchBusy = false; }
}
$('new-campaign').onclick = showNewCampaign; $('play-again').onclick = showNewCampaign;
$('launch-new').onclick = showNewCampaign;
$('launch-coast').onclick = () => loadCampaign('coast');
$('restart-coast').onclick = async () => {
  if (onlineOptions || activeSaveKey !== COAST_KEY || planningLocked()) return;
  if (!await confirmOrder('Restart East Bridge?','You will lose the current East Bridge campaign. Your regular kingdom will keep its separate save.','Restart campaign',{danger:true,section:'East Bridge'})) return;
  $('menu').close(); $('welcome').showModal();
  void loadCampaign('restart-coast');
};
$('return-to-main').onclick = () => {
  if (onlineOptions || planningLocked()) return;
  if (!save()) { toast('Save unavailable. Export your campaign before returning to the menu.'); return; }
  sound.stop();$('menu').close(); launchMenu(); $('welcome').showModal();
};
$('return-to-main').hidden = !!onlineOptions;
$('launch-back').onclick = launchMenu;
installCastPreview();
$('new-game-form').addEventListener('submit', e => { e.preventDefault(); void loadCampaign('new'); });
$('resume').onclick = () => loadCampaign('continue');
window.addEventListener('pagehide', () => {
  if (!lastSavedCampaign || onlineOptions || $('welcome').open) return;
  // Closing an older tab must not replace a newer or externally restored save.
  try { if (localStorage.getItem(activeSaveKey) === lastSavedCampaign) save(); } catch {}
});
function downloadSave() {
  if(onlineOptions)return;
  const blob = new Blob([JSON.stringify(state)], { type: 'application/json' }), url = URL.createObjectURL(blob), a = document.createElement('a');
  a.href = url; a.download = `iron-throne-turn-${state.turn}.json`; a.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
}
$('export-save').onclick = downloadSave;
$('import-save').addEventListener('change', async e => {
  if(onlineOptions)return; const file = e.target.files[0]; if (!file) return;
  try {
    // UTF-8 exports may take up to three bytes per UTF-16 code unit. The
    // parsed JSON still obeys the same uncompressed campaign size limit.
    if (file.size > 3*SAVE_LIMIT) throw new Error('This campaign file is too large.');
    const importEpoch = epoch;
    const imported = parseSave(await file.text());
    if(turnBusy || epoch!==importEpoch)return;
    if (!await confirmOrder('Replace this campaign?','Loading the imported file will replace the current save. To keep a copy, cancel and export your campaign first.','Load save',{danger:true,section:'Campaign records'})) return;
    sound.stop();sound.start();
    client.cancel(); councilJobs.clear(); councilSequences.clear(); replyDiagnostics.clear(); state = boardCampaign(imported); table.open();abandonRestoredCouncilSequences(); displayedState = knowledgeView(state, localHouse); restoreBoardPosition(); outcomeShown = false; epoch++; $('menu').close(); changed(); toast('Campaign imported.');
    if(offlineResolutionPending())void advanceOfflineTurn();
  } catch (error) { toast(`Import failed: ${error.message}`); }
  finally { e.target.value = ''; }
});

function openDiplomacy(id, compact = false) {
  if(state.phase==='founding')return;
  if(!alive(state,id)||id===localHouse)return;
  if(onlineOptions)perform('read',{targetHouseId:id},()=>({ok:true}));
  proposalConversation=null; $('diplomacy').classList.remove('council-terms');
  document.getElementById('toast').hidden=true;
  audience.reset();courts.switchTo(id);
  reviewedTrade=null; activeRuler = id; proposals = state.diplomacy.offers?.[id] || []; state.conversations[id] ||= [];
  const incoming=incomingTrade(state,localHouse,id);if(incoming&&!proposals.length){proposals=[incoming.intent];reviewedTrade=incoming.id;}
  markRead(state, id, localHouse); compactCouncil = compact;
  $('give-amount').value = '60'; $('receive-amount').value = '0'; $('offer-type').value = atWar(state, localHouse, id) ? 'PEACE' : 'ALLIANCE';
  updateOfferFields(); setCouncilMode(compact); renderDiplomacy(); renderDispatches(); save();
  if (configReady) enableGemini();
}
function renderDiplomacy() {
  let subordinate=document.getElementById('vassal-conversation');if(!subordinate){subordinate=document.createElement('div');subordinate.id='vassal-conversation';$('proposals').before(subordinate);}subordinate.innerHTML=vassalPanel(displayedState,localHouse,activeRuler);
  const state=currentView();
  const k = kingdom(state, activeRuler), r = k.relations[localHouse];
  $('diplomacy').style.setProperty('--house', k.color);
  $('ruler-mark').parentElement.style.cssText=bannerStyle(state,k.id);
  Object.assign($('ruler-mark').dataset,{rulerId:k.id,characterId:state.cast?.byHouse?.[k.id]||'',human:String(isHumanHouse(state,k.id))});
  $('ruler-mark').textContent = k.sigil; $('ruler-house').textContent = k.name; $('ruler-name').textContent=onlineOptions&&isHumanHouse(state,k.id)?`${state.controllers[k.id].name} · HUMAN`:k.ruler; $('ruler-motto').textContent = `“${k.motto}”`;
  const allegiance = treaty(state, localHouse, k.id, 'vassalage');
  const statuses = atWar(state, localHouse, k.id) ? ['Enemy · At war'] : [
    allegiance && (allegiance.vassal === k.id ? 'Your vassal' : allegiance.liege === k.id ? 'Your liege' : 'Vassalage pact'),
    treaty(state, localHouse, k.id, 'alliance') && 'Ally',
    treaty(state, localHouse, k.id, 'non-aggression') && 'Non-aggression pact',
    treaty(state, localHouse, k.id, 'peace') && 'Peace treaty',
    treaty(state, localHouse, k.id, 'trade') && 'Trade partner',
    treaty(state, localHouse, k.id, 'access') && 'Military access'
  ].filter(Boolean);
  const relationLabel=statuses[0]||'At peace', trust=r.trust>0?'+'+r.trust:String(r.trust);
  const badge=$('ruler-relation');
  badge.title=(statuses.join(' · ')||relationLabel)+' · Opinion '+r.opinion+' · Trust '+trust;
  badge.setAttribute('aria-label',badge.title);
  badge.innerHTML=escape(relationLabel)+' <span>·</span> Trust <b class="'+(r.trust<0?'wary':'')+'">'+escape(trust)+'</b>';
  $('chat-message').placeholder='Write to '+(isHumanHouse(state,k.id)?state.controllers?.[k.id]?.name||k.name:k.ruler.split(' ').at(-1))+'…';
  courts.draw(state,localHouse,k);
  $('messages').scrollTop = $('messages').scrollHeight;
  if ($('diplomacy').open) markRead(state, activeRuler, localHouse);
  $('relations-summary').innerHTML = relationDescriptions(state, activeRuler, localHouse).map(([label, text]) => `<div><b>${escape(label)}</b><span>${escape(text)}</span></div>`).join('');
  const economics = economicRelationship(state, activeRuler, localHouse);
  $('council-records-body').innerHTML = ledgerPanel(activeRuler) + '<h3>Recent shipments</h3>' + (economics.recent.map(t => `<p class="fine">Turn ${t.turn} · ${escape(kingdom(state, t.from).name)} → ${escape(kingdom(state, t.to).name)} · ${t.amount} ${escape(t.resource)}</p>`).join('') || '<p class="fine">No recent resource shipments.</p>') + ambassadorPanel();
  renderProposals(); updateChatControls(); audience.refresh(state);
}
function updateChatControls() {
  const a = messageAllowance(state, activeRuler, localHouse);
  $('message-allowance').textContent = a.hosted ? `Ambassador: ${a.remaining}/10 · shared dispatches: ${a.regularRemaining}/${diplomaticCapacity(state, localHouse)}` : `Shared dispatches: ${a.remaining}/${a.limit} this turn`;
  $('send-chat').disabled = sending || !!state.outcome || a.remaining === 0;
  $('send-chat').textContent = sending ? 'Envoy travelling…' : 'Send envoy →';
  const credit=followupCredit(state,localHouse,activeRuler,proposalConversation||privateConversation(activeRuler));
  if(credit)$('message-allowance').textContent+=' · Requested proposal: no extra envoy';
  $('offer-form').querySelector('button[type="submit"]').disabled = sending || !!state.outcome || a.remaining === 0 && !credit;
  const failed=failedPrivateReplies.get(activeRuler);retryPrivateButton.hidden=!failed||failed.turn!==state.turn;retryPrivateButton.disabled=sending;
  retryPrivateDispatchButton.hidden=!(state.conversations[activeRuler]||[]).some(m=>m.turn===state.turn&&(m.voiceFailed||quietLetters.has(letterVersion(state,localHouse,activeRuler,m))));retryPrivateDispatchButton.disabled=sending||!client.hasSession();
  updateDiagnostics();
}
function recordReplyDiagnostic(rulerId, response) {
  // Verification alone never exposes diagnostics; only a failed council reply does.
  const record = response.source !== 'gemini' && (response.diagnostic || (configurationFailure && client.lastDiagnostic));
  if (record) replyDiagnostics.set(rulerId, record);
  else replyDiagnostics.delete(rulerId);
}
function updateDiagnostics() {
  const record = replyDiagnostics.get(activeRuler);
  $('gemini-diagnostics').hidden = sending || !record || isHumanHouse(state, activeRuler);
}
let displayedDiagnostic=null,diagnosticTestVersion=0;
function fillDiagnostics(record = replyDiagnostics.get(activeRuler)) {
  if (!record) return;
  displayedDiagnostic=record;diagnosticTestVersion++;
  $('gemini-test-result').textContent='';$('test-gemini-connection').disabled=false;
  const info = diagnosticDetails(record);
  $('diagnostics-stage').textContent = info.stage;
  $('diagnostics-reason').textContent = info.reason;
  $('diagnostics-action').textContent = info.action;
  for (const name of CHECK_NAMES) {
    const cell = $(`diagnostics-${name}`);
    cell.textContent = CHECK_LABELS[record.checks[name]]; cell.dataset.state = record.checks[name];
  }
  $('diagnostics-report').value = diagnosticReport(record, client.endpoint, location.origin, { endpoint: !!client.endpoint, siteKey: !!config.turnstileSiteKey });
  $('diagnostics-copy-status').textContent = '';
}
$('gemini-diagnostics').onclick = () => {
  if (!replyDiagnostics.has(activeRuler)) return;
  fillDiagnostics(); $('gemini-diagnostics-dialog').showModal();
};
$('test-gemini-connection').onclick=async()=>{
  if(!displayedDiagnostic)return;
  const version=++diagnosticTestVersion,mode=displayedDiagnostic.clientRequest?.mode||'private',button=$('test-gemini-connection');
  button.disabled=true;$('gemini-test-result').textContent='Testing Gemini with minimal context…';
  try{
    const result=await client.testConnection({mode,actorHouseId:localHouse,rulerId:activeRuler});
    if(version!==diagnosticTestVersion)return;
    const metrics=result.clientRequest,detail=metrics?` (${metrics.bodyBytes} game-context bytes, ${metrics.durationMs??0} ms)`:'',summary=result.retryBlocked?`No new connection test was sent. ${result.notice}`:result.ok
      ?`Minimal ${mode} test succeeded${detail}. Gemini can answer this small request. The original failure may be intermittent or depend on its request; its cause is not proven.`
      :`Minimal ${mode} test failed${detail}. ${result.diagnostic?`${diagnosticDetails(result.diagnostic).reason} [${result.diagnostic.code}]`:result.notice||'No response.'}${result.diagnostic?.providerStatus===503?' Google also returned 503 without campaign context. Large game history is not required to reproduce this failure.':''}`;
    $('gemini-test-result').textContent=summary;
    $('diagnostics-report').value+=`\n\nManual connection test: ${summary}${result.diagnostic?`\n${diagnosticReport(result.diagnostic,client.endpoint,location.origin,{endpoint:!!client.endpoint,siteKey:!!config.turnstileSiteKey})}`:''}`;
  }finally{if(version===diagnosticTestVersion)button.disabled=false;}
};
$('copy-diagnostics').onclick = async () => {
  const report = $('diagnostics-report'); let copied = false;
  try { await navigator.clipboard.writeText(report.value); copied = true; }
  catch {
    report.focus(); report.select();
    try { copied = document.execCommand('copy'); } catch { /* Leave the report selected for manual copy. */ }
  }
  $('diagnostics-copy-status').textContent = copied ? 'Report copied.' : 'Copy unavailable. The report is selected; use your device’s Copy command.';
};
function enableMarriageOffer(){
  if(!$('offer-type').querySelector('option[value="MARRIAGE"]')){const option=document.createElement('option');option.value='MARRIAGE';option.textContent='Discussed marriage settlement';$('offer-type').append(option);}
}
function privateTerms(intent) {
  const words=describeIntent(intent);
  return ['EXCHANGE','RECURRING'].includes(intent.type)
    ? words.replace('Proposer gives','You give').replace('Proposer receives','You receive') : words;
}
function renderProposals() {
  formalUI?.render();
  renderCourtOptions(state,activeRuler,localHouse);
  const family=marriageContext(currentView(),activeRuler,localHouse);
  if(family.discussion)enableMarriageOffer();
  else{const option=$('offer-type').querySelector('option[value="MARRIAGE"]');if(option){option.remove();updateOfferFields();}}
  if(onlineOptions&&isHumanHouse(state,activeRuler)){
    $('proposals').innerHTML=humanProposals(state,activeRuler,localHouse)+proposals.filter(i=>['WAR','BETRAY'].includes(i.type)).map((i,index)=>`<div class="proposal"><p>${escape(describeIntent(i))}</p><button class="danger" data-human-war="${index}">Declare war with these consequences</button></div>`).join('');return;
  }
  $('proposals').innerHTML = proposals.map((i, index) => {
    if(state.cooperation?.formalProposals?.some(p=>p.source==='conversation_inferred'&&p.created===state.turn&&p.requestedHouses.includes(activeRuler)&&p.intent?.type===i.type&&p.intent.targetId===i.targetId))return '';
    const v = disclosedDeal(state,activeRuler,i,localHouse), promise = isPlayerPromise(i);
    return `<div class="proposal ${v.status}"><h4>${promise ? 'PROPOSED PROMISE' : escape(LABELS[i.type])} · ${v.status.toUpperCase()}</h4><p>${escape(privateTerms(i))}</p>${promise ? `<p><strong>Deadline: Turn ${state.turn + i.duration}</strong></p>` : ''}<p>${escape(v.reason)}</p>${v.status === 'accept' ? `<button data-ratify="${index}" class="${['WAR', 'BETRAY'].includes(i.type) ? 'danger' : 'primary'}">${promise ? 'Give My Word' : ['WAR', 'BETRAY'].includes(i.type) ? 'Declare war with these consequences' : 'Accept & Ratify'}</button>` : v.status === 'counter' ? `<div class="counter-terms"><strong>${escape(kingdom(state, activeRuler).name)} counteroffer</strong><p>${escape(privateTerms(v.counter))}</p><button class="primary" data-ratify-counter="${index}">Accept & Ratify</button><button data-counter="${index}">Review counteroffer</button></div>` : ''}<div class="button-row"><button data-modify="${index}">${promise ? 'Clarify' : 'Modify Offer'}</button><button data-reply="${index}">${promise ? 'I Make No Such Promise' : 'Reply'}</button></div></div>`;
  }).join('');
}
function storeOffers() { state.diplomacy.offers ||= {}; state.diplomacy.offers[activeRuler] = proposals.slice(0, 4); }
function loadOffer(i) {
  if(i.type==='INTELLIGENCE'){toast('A report quote is not editable. Ask the ruler for different disclosure terms, or ratify the exact quoted report.');return;}
  if(i.type==='MARRIAGE')enableMarriageOffer();
  setCouncilMode(false); $('offer-type').value = i.type; updateOfferFields();
  $('give-resource').value = i.giveResource; $('give-amount').value = i.giveAmount;
  $('receive-resource').value = i.receiveResource; $('receive-amount').value = i.receiveAmount;
  if(['EXCHANGE','RECURRING'].includes(i.type))tradeRows.load(i);
  $('trade-kind').value=i.tradeKind||(i.type==='RECURRING'?'recurring':'immediate');
  if(i.type==='MARRIAGE')for(const key of MARRIAGE_FIELDS){const el=$(`marriage-${key}`);if(el.type==='checkbox')el.checked=i[key];else el.value=i[key];}
  $('duration').value = i.duration; $('offer-target').value = i.targetId;
  if (i.conditionHouseId) $('condition-target').value = i.conditionHouseId;
  $('offer-form').scrollIntoView({ block: 'nearest' });
}
$('proposals').addEventListener('click', e => {
  const b = e.target.closest('button'); if (!b) return;
  if(b.dataset.humanAccept||b.dataset.humanDecline){perform('respondProposal',{id:b.dataset.humanAccept||b.dataset.humanDecline,decision:b.dataset.humanAccept?'accept':'decline'},()=>({ok:true}));return;}
  if(b.dataset.humanWar!==undefined){perform('ratify',{targetHouseId:activeRuler,intent:proposals.filter(i=>['WAR','BETRAY'].includes(i.type))[Number(b.dataset.humanWar)]},()=>({ok:true}));return;}
  if (b.dataset.counter !== undefined) {
    const index = Number(b.dataset.counter), v = disclosedDeal(state,activeRuler,proposals[index],localHouse);
    if (v.counter) proposals[index] = v.counter; storeOffers(); save(); renderProposals();
  }
  if (b.dataset.modify !== undefined) loadOffer(proposals[Number(b.dataset.modify)]);
  if (b.dataset.reply !== undefined) {
    const i = proposals[Number(b.dataset.reply)];
    if (isPlayerPromise(i)) { sendDiplomatic('I make no such promise. Let us clarify what you need.'); }
    else { $('chat-message').value = 'Let us discuss those terms. '; $('chat-message').focus(); }
  }
  if (b.dataset.ratify !== undefined || b.dataset.ratifyCounter !== undefined) {
    const index = Number(b.dataset.ratify ?? b.dataset.ratifyCounter);
    const proposal = b.dataset.ratifyCounter !== undefined ? disclosedDeal(state,activeRuler,proposals[index],localHouse).counter : proposals[index];
    const tradeId=incomingTrade(state,localHouse,activeRuler,proposals[index],reviewedTrade)?.id??null;
    if(onlineOptions){perform('ratify',{targetHouseId:activeRuler,intent:proposal,tradeId,conversationId:proposalConversation},()=>({ok:true}));return;}
    const r = ratifyDeal(state,activeRuler,proposal,localHouse,tradeId);
    if (r.ok) { state.diplomacy.offers[activeRuler]=[];proposals=[];announceCouncilAgreement(state,localHouse,activeRuler,proposalConversation,proposal); reviewedTrade=null; appendMessage(activeRuler, 'council', `${describeIntent(proposal)} — ratified on turn ${state.turn}.`); toast('Your word is recorded. The ledger tracks what happens next.'); }
    result(r);

  }
});
function appendMessage(rulerId, role, text, extra={}) { return appendConversation(state,rulerId,role,text,{actorHouseId:localHouse,...extra}); }
$('offer-type').innerHTML = Object.entries(LABELS).filter(([id])=>!['MARRIAGE','INTELLIGENCE'].includes(id)).map(([id, label]) => `<option value="${id}">${label}</option>`).join('');
for (const id of ['give-resource', 'receive-resource']) $(id).innerHTML = RESOURCES.map(r => `<option>${r}</option>`).join('');
$('give-resource').value = 'gold';
const tradeRows=mountTradeItems($('offer-form'));
configureTradeCards(document,{
  tradeContext:()=>({state,actor:localHouse,ruler:activeRuler,proposals,reviewedTrade}),
  getCounter:intent=>disclosedDeal(state,activeRuler,intent,localHouse).counter,
  onTradeReview:()=>{if(compactCouncil&&window.innerWidth>760)setCouncilMode(false);},
  onTradeCounter:intent=>loadOffer(intent),
  onTradeDecline:({index,tradeId,intent})=>{
    if(proposals[index]!==intent)return toast('The offer changed. Review the latest terms.');
    const args={targetHouseId:activeRuler,intent,...(tradeId!=null?{id:tradeId}:{})};
    if(!perform('declineTrade',args,()=>declineTrade(state,localHouse,args)))return;
    reviewedTrade=null;
    if(!onlineOptions){
      proposals=state.diplomacy.offers[activeRuler]||[];
      renderDiplomacy();renderDispatches();
    }
  }
});
const offerMapButton=document.createElement('button');offerMapButton.type='button';offerMapButton.dataset.selectMap='Select strategic location';offerMapButton.textContent='Select on Map';$('target-label').append(offerMapButton);
function updateOfferFields() {
  const state=currentView();
  const type = $('offer-type').value;
  offerMapButton.hidden=!['DEFEND','POSITION','BUILD_DEFENSES','PLEDGE_ATTACK','PLEDGE_DEFEND','PLEDGE_BUILD'].includes(type);
  tradeRows.mode(['EXCHANGE','RECURRING'].includes(type));
  $('marriage-fields').hidden=type!=='MARRIAGE';
  $('duration').min=type==='MARRIAGE'?'10':'1';
  if(type==='MARRIAGE'&&Number($('duration').value)<10)$('duration').value=12;
  $('trade-kind-label').hidden=!['EXCHANGE','RECURRING'].includes(type);
  $('receive-fields').hidden = !['EXCHANGE', 'TRIBUTE', 'RECURRING', 'LOAN'].includes(type);
  if ($('receive-fields').hidden) $('receive-amount').value = '0';
  if ((['WAR', 'BETRAY', 'WITHDRAW', 'TRIBUTE'].includes(type) || (isPlayerPromise({type}) && type !== 'PROMISE'))) $('give-amount').value = '0';
  $('give-amount').disabled = (['WAR', 'BETRAY', 'WITHDRAW', 'TRIBUTE'].includes(type) || (isPlayerPromise({type}) && type !== 'PROMISE'));
  $('target-label').hidden = !['JOINT_WAR', 'DEFEND', 'POSITION', 'BUILD_DEFENSES', 'TERRITORY', 'EMBARGO', 'GUARANTEE', 'PLEDGE_WAR', 'PLEDGE_ATTACK', 'PLEDGE_DEFEND', 'PLEDGE_BUILD', 'PLEDGE_PEACE'].includes(type);
  let choices = [];
  if (['JOINT_WAR', 'EMBARGO', 'GUARANTEE', 'PLEDGE_WAR', 'PLEDGE_PEACE'].includes(type)) choices = state.kingdoms.filter(k => ![localHouse, activeRuler].includes(k.id) && alive(state, k.id)).map(k => [k.id, k.name]);
  if (type === 'DEFEND') choices = Object.values(state.tiles).filter(t => t.owner === localHouse && ['city', 'town', 'fort'].includes(t.building)).map(t => [t.id, `${t.name || 'Fort'} (${t.id})`]);
  if (type === 'POSITION') choices = [[selected, `Selected map tile (${selected})`], ...settlements(state).filter(t => [localHouse, activeRuler].includes(t.owner) && t.id !== selected).map(t => [t.id, `${t.name} (${t.id})`])];
  if (type === 'BUILD_DEFENSES') choices = Object.values(state.tiles).filter(t => t.owner === activeRuler && !t.building && Number.isFinite(TERRAINS[t.terrain].cost)).slice(0, 60).map(t => [t.id, `${TERRAINS[t.terrain].name} (${t.id})`]);
  if (type === 'TERRITORY') choices = Object.values(state.tiles).filter(t => t.owner === activeRuler && ['city', 'town', 'fort'].includes(t.building) && !t.capital).map(t => [t.id, `${t.name || 'Fort'} (${t.id})`]);
  if (type === 'PLEDGE_DEFEND') choices = Object.values(state.tiles).filter(t => t.owner === activeRuler && ['city', 'town', 'fort'].includes(t.building)).map(t => [t.id, `${t.name || 'Fort'} (${t.id})`]);
  if (type === 'PLEDGE_BUILD') choices = Object.values(state.tiles).filter(t => t.owner === localHouse && !t.building && !t.project && Number.isFinite(TERRAINS[t.terrain].cost)).slice(0, 60).map(t => [t.id, `Fort at ${t.id}`]);
  if (type === 'PLEDGE_ATTACK') choices = [...state.armies.filter(a => ![localHouse, activeRuler].includes(a.owner)).map(a => [a.id, `${kingdom(state, a.owner).name} army at ${a.tile}`]), ...settlements(state).filter(t => ![localHouse, activeRuler].includes(t.owner)).map(t => [t.id, `${t.name} (${t.id})`])];
  $('condition-label').hidden = type !== 'PLEDGE_WAR';
  $('condition-target').innerHTML = '<option value="">Unconditional commitment</option>' + state.kingdoms.filter(k => ![localHouse, activeRuler].includes(k.id) && alive(state, k.id)).map(k => `<option value="${k.id}">Only if ${escape(k.name)} attacks this House</option>`).join('');
  $('offer-target').innerHTML = choices.map(([id, label]) => `<option value="${escape(id)}">${escape(label)}</option>`).join('');
}
$('offer-type').onchange = updateOfferFields;
$('trade-kind').onchange=()=>{const kind=$('trade-kind').value;$('offer-type').value=['recurring','strategic','preferential'].includes(kind)?'RECURRING':'EXCHANGE';if(kind==='purchase')$('give-resource').value='gold';updateOfferFields();};
$('offer-form').addEventListener('submit', e => {
  e.preventDefault();
  if(['WAR','BETRAY'].includes($('offer-type').value)){
    if(proposalConversation){toast('Declare war in a private audience.');return;}
    formalUI.open({ruler:activeRuler,intent:{type:'WAR'}});
    return;
  }
  const raw = { type: $('offer-type').value, giveResource: $('give-resource').value, giveAmount: Number($('give-amount').value), receiveResource: $('receive-resource').value, receiveAmount: Number($('receive-amount').value), targetId: $('target-label').hidden ? '' : $('offer-target').value, duration: Number($('duration').value) };
  if(['EXCHANGE','RECURRING'].includes(raw.type)){raw.giveItems=tradeRows.read('give');raw.receiveItems=tradeRows.read('receive');}
  if(raw.type==='MARRIAGE')for(const key of MARRIAGE_FIELDS){const el=$(`marriage-${key}`);raw[key]=el.type==='checkbox'?el.checked:el.type==='number'?Number(el.value):el.value;}
  if(!$('trade-kind-label').hidden) raw.tradeKind=$('trade-kind').value;
  if (!$('condition-label').hidden && $('condition-target').value) raw.conditionHouseId = $('condition-target').value;
  const i = validateIntent(raw);
  if (!i) { toast('Use whole resource amounts and valid terms (1–20 turns for a promise, 2–20 for agreements).'); return; }
  formalUI.submit({intent:i,direction:defaultProposalDirection(i),councilId:proposalConversation||null,requestedHouses:[activeRuler]});
});
const retryPrivateButton=document.createElement('button');retryPrivateButton.type='button';retryPrivateButton.id='retry-private-gemini';retryPrivateButton.textContent='Retry Gemini';retryPrivateButton.hidden=true;$('chat-form').after(retryPrivateButton);
const retryPrivateDispatchButton=document.createElement('button');retryPrivateDispatchButton.type='button';retryPrivateDispatchButton.id='retry-private-dispatch-gemini';retryPrivateDispatchButton.textContent='Retry Gemini dispatch';retryPrivateDispatchButton.hidden=true;retryPrivateButton.after(retryPrivateDispatchButton);
retryPrivateDispatchButton.onclick=()=>{for(const m of state.conversations[activeRuler]||[])if(m.turn===state.turn){quietLetters.delete(letterVersion(state,localHouse,activeRuler,m));delete m.voiceFailed;}void voiceNextDispatch();renderDiplomacy();};
retryPrivateButton.onclick=()=>{const r=failedPrivateReplies.get(activeRuler);if(r)sendDiplomatic(r.message,r.proposal,r,r.separate);};
$('chat-form').addEventListener('submit', e => { e.preventDefault(); sendDiplomatic($('chat-message').value.trim()); });
async function sendDiplomatic(message, proposal = null, retry = null, separate = false) {
  const storyId=proposal||separate?null:retry?retry.storyId:courts.storyId();
  if(onlineOptions){
    if(!online?.online||!message||sending||state.outcome)return;
    if(isHumanHouse(state,activeRuler)){
      if(proposal&&['WAR','BETRAY'].includes(proposal.type)){proposals=[proposal];renderProposals();return;}
      try{await online.submit(proposal?'humanProposal':'chat',proposal?{targetHouseId:activeRuler,intent:proposal,conversationId:proposalConversation||privateConversation(activeRuler)}:{targetHouseId:activeRuler,message});if(!separate&&!proposal)courts.clear(activeRuler);}catch(e){toast(e.message);}return;
    }
    sending=true;const rulerId=activeRuler,turn=state.turn,activation=onlineStatus?.meta?.activationId;updateChatControls();
    try{
      const preview=proposal?state:structuredClone(state);
      if(!proposal)noteArgument(preview,rulerId,localHouse,message,storyId);
      const response=await client.send(preview,rulerId,message,challengeToken,$('use-gemini').checked,{proposal,storyId,actorHouseId:localHouse,bypassCache:!!retry,isCurrent:()=>state.turn===turn&&onlineStatus?.meta?.activationId===activation&&onlineStatus?.meta?.activeHouse===localHouse});
      recordReplyDiagnostic(rulerId, response);
      if(state.turn!==turn||onlineStatus?.meta?.activationId!==activation||onlineStatus?.meta?.activeHouse!==localHouse){toast('The round advanced. Review your message before sending again.');return;}
      if(response.source!=='gemini'){failedPrivateReplies.set(rulerId,{message,proposal,storyId,turn,campaign:state,online:true,separate});$('chat-notice').textContent=response.notice||'Gemini did not deliver a reply. Retry when the connection is ready.';return;}
      failedPrivateReplies.delete(rulerId);
      const {reply,intents,tone,counterProposal,promiseDetected,relationshipSummary,memoryCandidates}=response;
      const model=Object.fromEntries(Object.entries({reply,intents,tone,counterProposal,promiseDetected,relationshipSummary,memoryCandidates,source:'gemini'}).filter(([,v])=>v!==undefined));
      await online.submit('chat',{targetHouseId:rulerId,message,proposal,storyId,response:model,conversationId:proposal?proposalConversation||privateConversation(rulerId):privateConversation(rulerId)});
      if(!proposal&&!separate)courts.clear(rulerId);$('chat-notice').textContent=response.notice;
    }catch(e){toast(e.message);}finally{sending=false;challengeToken='';if($('diplomacy').open)renderDiplomacy();}return;
  }
  if (!message || sending || planningLocked() || state.outcome) return;
  if(!proposal)proposalConversation=null;
  const conversation=proposalConversation||privateConversation(activeRuler);
  if(retry&&(retry.campaign!==state||retry.turn!==state.turn)){failedPrivateReplies.delete(activeRuler);toast('This conversation changed. Send a new message.');return;}
  const spent = retry?retry.spent:consumeDiplomaticMessage(state,activeRuler,localHouse,proposal,conversation); if (!spent.ok) { toast(spent.error); return; }
  const rulerId = activeRuler, requestEpoch = epoch, campaign = state;
  if (!retry&&!proposal){applySpeech(campaign,rulerId,message,localHouse,storyId);stageConversationProposal(campaign,localHouse,message,{ruler:rulerId});}
  else if(!retry&&proposal?.type==='MARRIAGE')continueMarriageReview(campaign,rulerId,localHouse);
  sending = true;
  prepareCourtInquiry(campaign,rulerId,message,localHouse);
  const pending = client.send(campaign, rulerId, message, challengeToken, $('use-gemini').checked, { proposal, storyId, actorHouseId:localHouse, bypassCache:!!retry,isCurrent:()=>campaign===state&&epoch===requestEpoch });
  if(!retry)appendMessage(rulerId, 'player', message,{storyId}); if(!proposal&&!retry&&!separate)courts.clear(rulerId); save(); renderDiplomacy(); renderDispatches();
  try {
    const response = await pending;
    if (epoch !== requestEpoch || campaign !== state) {
      if (!planningLocked() && campaign === state) { appendMessage(rulerId, 'council', 'Circumstances changed while the envoy travelled. These terms require a fresh discussion.'); save(); }
      return;
    }
    recordReplyDiagnostic(rulerId, response);
    if(response.source!=='gemini'){
      if(response.source!=='cancelled')failedPrivateReplies.set(rulerId,{message,proposal,storyId,spent,campaign,turn:state.turn,separate});
      $('chat-notice').textContent=response.notice||'Gemini did not deliver a reply. Retry when the connection is ready.';save();return;
    }
    failedPrivateReplies.delete(rulerId);
    appendMessage(rulerId, 'ruler', response.reply,{source:'gemini',storyId});
    grantFollowup(state,localHouse,rulerId,conversation,message,response,{paid:!proposal&&!spent.free,requestedIntent:response.proposal||response.intents[0]});
    if (response.source === 'gemini') acceptRulerMemories(state,rulerId,response,localHouse);
    const candidates = [proposal, ...response.intents, response.proposal, response.counterProposal, response.promiseDetected].filter(Boolean);
    const unique = [...new Map(candidates.map(i => [JSON.stringify(i), i])).values()].slice(0, 4);
    state.diplomacy.offers ||= {}; state.diplomacy.offers[rulerId] = unique;
    if (rulerId === activeRuler) { proposals = unique; $('chat-notice').textContent = response.notice + (configurationFailure ? ' Open Diagnostics for connection details.' : ''); }
    if (rulerId !== activeRuler || !$('diplomacy').open) kingdom(state, rulerId).relations[localHouse].unread = Math.min(99, kingdom(state, rulerId).relations[localHouse].unread + 1);
    $('ai-status').textContent = response.source === 'gemini' ? 'Gemini council connected' : 'Gemini reply unavailable';
    save();
  } finally {
    sending = false; challengeToken = '';
    if ($('diplomacy').open) renderDiplomacy(); renderDispatches();
    // Preserve the captured failure. Reopening the council retries verification;
    // a failed message must not immediately reset the widget and hide its cause.
  }
}
function loadVerification() {
  if (typeof globalThis.turnstile?.render === 'function') return Promise.resolve();
  if (verificationLoad) return verificationLoad;
  verificationLoad = new Promise((resolve, reject) => {
    document.getElementById('turnstile-script')?.remove();
    const script = document.createElement('script');
    script.id = 'turnstile-script'; script.src = 'https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit'; script.async = true;
    const timeout = setTimeout(() => { script.remove(); reject(new Error('Verification timed out')); }, 12000);
    script.onload = () => { clearTimeout(timeout); resolve(); };
    script.onerror = () => { clearTimeout(timeout); script.remove(); reject(new Error('Verification unavailable')); };
    document.head.append(script);
  }).finally(() => { verificationLoad = null; });
  return verificationLoad;
}
async function enableGemini() {
  if (!$('use-gemini').checked) { client.cancel(); councilJobs.clear(); }
  else voiceNextDispatch();
  const enabled = ($('general-orders')?.open || allianceUI?.dialog.open || !(onlineOptions&&isHumanHouse(state,activeRuler))) && $('use-gemini').checked && !!client.endpoint && !!config.turnstileSiteKey;
  $('privacy').hidden = !enabled; $('turnstile').hidden = !enabled || client.hasSession();
  $('ai-status').textContent = enabled ? 'Gemini council enabled' : 'Gemini conversation disabled';
  if (!enabled) {
    challengeToken = '';
    $('chat-notice').textContent = 'Enable and verify Gemini to receive AI dialogue. Formal decisions remain available in the tracker.';
    return;
  }
  // Verification starts when a visible council opens, not behind the welcome dialog.
  // After verification, an eligible automatic dispatch may also be voiced.
  if (!($('diplomacy').open || allianceUI?.dialog.open || $('general-orders')?.open)) return;
  if (client.hasSession()) { $('turnstile').hidden = true; $('chat-notice').textContent = 'Gemini ready. Your diplomacy session is active.'; return; }
  $('chat-notice').textContent = client.now() < client.cooldownUntil ? 'Gemini reported a rate limit. The next request will respect its reset time.' : challengeToken ? 'Gemini ready. Send your envoy to begin.' : 'Gemini is enabled. Preparing verification…';
  try {
    await loadVerification();
    if (!$('use-gemini').checked || !($('diplomacy').open || allianceUI?.dialog.open || $('general-orders')?.open)) return;
    if (turnstileWidget === null) turnstileWidget = globalThis.turnstile.render($('turnstile'), {
      sitekey: config.turnstileSiteKey, action: 'iron-throne', theme: 'dark', appearance: 'interaction-only',
      callback: async token => {
        challengeToken = token;
        const ready = await client.openSession(token);
        challengeToken = '';
        $('turnstile').hidden = ready || !$('use-gemini').checked;
        $('ai-status').textContent = ready ? 'Gemini council connected' : 'Gemini verification unavailable';
        if(ready)voiceNextDispatch();
        $('chat-notice').textContent = ready ? 'Gemini ready. Your diplomacy session is active.' : `${diagnosticDetails(client.lastDiagnostic).reason} No AI reply was generated; reopen the council to retry verification.`;
        updateDiagnostics();
      },
      'expired-callback': () => {
        challengeToken = '';
        if ($('use-gemini').checked && ($('diplomacy').open || allianceUI?.dialog.open || $('general-orders')?.open) && !client.hasSession()) {
          $('chat-notice').textContent = 'Verification expired. Preparing a new challenge…';
          globalThis.turnstile?.reset(turnstileWidget);
        }
      },
      'error-callback': () => {
        challengeToken = ''; client.recordFailure('TURNSTILE_WIDGET_FAILED', {}, '/verification');
        $('chat-notice').textContent = 'Verification unavailable. No AI dialogue will be generated until Gemini is connected.'; updateDiagnostics();
      }
    });
    else if (!challengeToken) globalThis.turnstile.reset(turnstileWidget);
  } catch {
    if (!$('use-gemini').checked || !($('diplomacy').open || allianceUI?.dialog.open || $('general-orders')?.open)) return;
    client.recordFailure('TURNSTILE_LOAD_FAILED', {}, '/verification'); updateDiagnostics();
    $('chat-notice').textContent = 'Verification could not load. Reopen the council to retry Gemini verification.';
    $('ai-status').textContent = 'Gemini verification unavailable';
  }
}
$('use-gemini').onchange = () => { geminiChoiceMade = true; enableGemini(); };
let configStatus;
fetch('./config.json', { cache: 'no-store' }).then(r => { configStatus = r.status; if (!r.ok) throw new Error('config'); return r.json(); }).catch(() => { configurationFailure = true; return {}; }).then(data => {
  config = data || {}; client = new DiplomacyClient({ endpoint: config.diplomacyEndpoint }); configReady = true;
  const available = !!client.endpoint && !!config.turnstileSiteKey;
  if (configurationFailure) client.recordFailure('CONFIG_LOAD_FAILED', { httpStatus: configStatus }, '/config.json');
  else if (!available && (config.diplomacyEndpoint || config.turnstileSiteKey)) { configurationFailure = true; client.recordFailure('CLIENT_CONFIG', {}, '/config.json'); }
  $('use-gemini').disabled = !available;
  if (!geminiChoiceMade) $('use-gemini').checked = available;
  enableGemini();
});
function renderDispatches(view) {
  formalUI?.render();
  const state=view||currentView();
  const shortcut=$('allies-chat');
  const allies=alliedSeats(state,localHouse).filter(id=>id!==localHouse);
  shortcut.hidden=state.phase==='founding'||!allies.length;
  if(shortcut.hidden)delete shortcut.dataset.alliance;
  else {
    shortcut.dataset.alliance='';
    shortcut.innerHTML=allies.slice(0,3).map(id=>portrait(state,id)).join('')+'<span>Alliance Council</span>';
  }
  const inbox=state.kingdoms.filter(k=>k.id!==localHouse&&alive(state,k.id)).map(k=>({k,brief:courtBrief(state,localHouse,k.id)}));
  inbox.sort((a,b)=>compareBriefs(a.brief,b.brief));
  $('dispatch-bar').innerHTML = allianceButtons(state,localHouse) + inbox.map(({k,brief}) => {
    const r = k.relations[localHouse], messages = state.conversations[k.id] || [], last = messages.filter(m => m.role === 'ruler'&&(m.dispatch||isHumanHouse(state,k.id)||m.source==='gemini'||m.voiced===true)).at(-1);
    const urgent=brief.urgent;
    return `<button class="dispatch-house ${urgent ? 'urgent' : ''}" data-dispatch="${k.id}" style="--house:${k.color}" aria-label="Open ${escape(k.name)} conversation${r.unread ? `, ${r.unread} unread` : ''}">${portrait(state,k.id,'dispatch-sigil medallion')}<span><b>${escape(k.name.replace('House ', ''))}<i class="relation-dot ${r.trust < 0 ? 'distrust' : r.opinion > 25 ? 'friendly' : ''}"></i>${r.unread ? `<em>${r.unread}</em>` : ''}</b><small>${escape(brief.text||(last?.dispatch&&!last.voiced?dispatchTitle(last.kind):last?.text.slice(0,64))||state.controllers?.[k.id]?.name||k.ruler)}</small></span></button>`;
  }).join('');
}
function setCouncilMode(compact) {
  compactCouncil = compact;
  const dialog = $('diplomacy'); if (dialog.open) dialog.close();
  dialog.classList.toggle('compact', compact); $('expand-council').textContent = compact ? 'Expand' : 'Compact';
  if (compact) dialog.show(); else dialog.showModal();
}
$('dispatch-bar').addEventListener('click', e => { const b = e.target.closest('[data-dispatch]'); if (b) openDiplomacy(b.dataset.dispatch, true); });
$('expand-council').onclick = () => { setCouncilMode(!compactCouncil); renderDiplomacy(); };
$('quick-offer').onclick = () => { setCouncilMode(false); $('offer-type').value = 'EXCHANGE'; updateOfferFields(); $('offer-form').scrollIntoView({ block: 'nearest' }); };
$('quick-request').onclick = () => { setCouncilMode(false); $('offer-type').value = 'DEFEND'; updateOfferFields(); $('offer-form').scrollIntoView({ block: 'nearest' }); };
$('quick-promises').onclick = () => { setCouncilMode(false); $('council-records').open = true; $('council-records').scrollIntoView({ block: 'start' }); };
$('diplomacy').addEventListener('close', () => { save(); renderDispatches(); if(!turnBusy&&document.querySelector('main.custom-panel'))table.draw(displayedState,tab); });
$('council-records-body').addEventListener('click', e => { const b = e.target.closest('[data-deliver]'); if (b) perform('deliver',{pledge:b.dataset.deliver},()=>deliverPledge(state,b.dataset.deliver,localHouse)); });

function ambassadorCards(envoys) {
  const state=displayedState;
  return envoys.map(a => `<article class="envoy-card"><strong>⚜ ${escape(kingdom(state, a.owner).name)} ambassador</strong><p class="fine">${escape(a.status)} · ${escape(a.tile)}${a.host ? ` · Assigned to ${escape(kingdom(state, a.host).name)}` : ''}${a.status === 'detained' ? ` · Held by ${escape(kingdom(state, a.detainedBy)?.name)}` : ''}</p>${a.owner === localHouse ? `<div class="button-row"><button data-envoy-goto="${a.tile}">Locate</button><button data-envoy-recall="${a.id}" ${a.status === 'detained' ? 'disabled' : ''}>Recall</button></div><label>Assign to a capital<select data-envoy-destination="${a.id}">${state.kingdoms.filter(k => k.id !== localHouse && alive(state, k.id)).map(k => `<option value="${k.id}" ${a.host === k.id ? 'selected' : ''}>${escape(k.name)}</option>`).join('')}</select></label><button class="full" data-envoy-assign="${a.id}" ${a.status === 'detained' ? 'disabled' : ''}>Send ambassador</button>` : `<div class="button-row">${['passage', 'turn-away', 'expel', 'detain', 'release', 'execute'].map(action => `<button class="${action === 'execute' ? 'danger' : ''}" data-envoy-incident="${a.id}" data-incident="${action}">${{passage:'Allow passage','turn-away':'Turn away',expel:'Expel',detain:'Detain',release:'Release',execute:'Execute…'}[action]}</button>`).join('')}</div>`}</article>`).join('');
}
function ambassadorPanel() {
  const state=displayedState;
  const envoys = state.ambassadors.filter(a => a.status !== 'dead' && (a.owner === localHouse || state.tiles[a.tile]?.owner === localHouse));
  return `<div class="section-label">AMBASSADORS · ${state.ambassadors.filter(a => a.owner === localHouse && a.status !== 'dead').length}/${ambassadorCapacity(state, localHouse)}</div><p class="fine">${diplomaticCapacity(state, localHouse)} shared dispatches per turn. A resident ambassador grants 10 separate messages with their host.</p><button class="full" data-envoy-recruit="true" ${!ambassadorCapacity(state, localHouse) || state.outcome ? 'disabled' : ''}>Recruit ambassador · 35 gold, 15 wood, 1 order</button>${ambassadorCards(envoys)}`;
}
document.addEventListener('click', async e => {
  const b = e.target.closest('button'); if (!b || b.disabled) return;
  if (b.dataset.envoyRecruit) perform('recruitAmbassador',{},()=>recruitAmbassador(state,localHouse));
  if (b.dataset.envoyGoto) { if ($('diplomacy').open) $('diplomacy').close(); goTo(b.dataset.envoyGoto); }
  if (b.dataset.envoyRecall) perform('assignAmbassador',{envoy:b.dataset.envoyRecall,host:null},()=>assignAmbassador(state,localHouse,b.dataset.envoyRecall));
  if (b.dataset.envoyAssign) perform('assignAmbassador',{envoy:b.dataset.envoyAssign,host:b.closest('.envoy-card').querySelector('select').value},()=>assignAmbassador(state,localHouse,b.dataset.envoyAssign,b.closest('.envoy-card').querySelector('select').value));
  if (b.dataset.envoyIncident) {
    const action = b.dataset.incident;
    const confirmed = action !== 'execute' || await confirmOrder('Execute this ambassador?','Their House will declare war and cancel its treaties. You will lose their trust. Every court will remember this breach of diplomatic immunity.','Execute envoy',{danger:true,section:'Foreign affairs'});
    if (confirmed) perform('ambassadorIncident',{envoy:b.dataset.envoyIncident,action,confirmed:action==='execute'},()=>ambassadorIncident(state,localHouse,b.dataset.envoyIncident,action,action==='execute'));
  }
});
async function sendCouncilConversation(id,message,location,retryStart=null) {
    if(planningLocked()||normalCouncilBusy(id)||formalCouncilBusy(id))return {ok:false,error:'This council is already considering an envoy.'};
    const lock=councilSequences.acquire(id),identity=councilCampaignIdentity(),turn=state.turn;
    if(!lock)return {ok:false,error:'This council is already considering an envoy.'};
    let start;
    const sameCampaign=()=>councilCampaignIdentity()===identity&&state.turn===turn&&!planningLocked();
    const action=async(type,args)=>{
      if(!sameCampaign())return {ok:false,error:'The campaign changed.'};
      if(onlineOptions)return online.submit(type,args,{waitForApplied:true});
      return type==='councilConsider'?considerCouncilSpeaker(state,localHouse,args.start,args.house)
        :type==='councilCommit'?commitCouncilSpeaker(state,localHouse,args.start,args.house,args.response)
        :finalizeCouncilMessage(state,localHouse,args.start,{cancelled:args.cancelled});
    };
    try{
      if(retryStart){
        const r=onlineOptions?await online.submit('councilRetry',{start:retryStart},{waitForApplied:true}):retryCouncilSpeakers(state,localHouse,retryStart);
        if(!r.ok)return r;start={...retryStart,ok:true};
      }else if(onlineOptions){
        await online.submit('councilBegin',{councilId:id,message,location},{waitForApplied:true});
        const sequence=state.allianceCouncils?.find(c=>c.id===id)?.activeSequence;
        if(!sameCampaign()||!sequence||sequence.actor!==localHouse)return {ok:false,error:'The council changed.'};
        start={ok:true,councilId:id,entryId:sequence.anchorId,turn:sequence.turn,seed:sequence.seed};
      }else start=beginCouncilMessage(state,localHouse,id,message,location);
      if(!start.ok)return start;
      replyDiagnostics.delete(`council:${id}`);refreshCouncilConversation();
      const isCurrent=()=>sameCampaign()&&councilSequenceValid(state,localHouse,start);
      const next=()=>{const q=state.allianceCouncils?.find(c=>c.id===id)?.activeSequence;return q?.speakers.find(h=>!q.completed[h]&&!q.failed?.[h]);};
      const options=house=>({councilId:id,location,actorHouseId:localHouse,speakerHouseId:house,getState:()=>state,bypassCache:!!retryStart,isCurrent,
        onStatus:status=>{if(!isCurrent())return;const name=kingdom(state,house)?.name||house;allianceUI.setStatus(`${name} is considering your message…${status==='verification'||status==='cooldown'?' '+queueNotice(status):''}`);resumeCouncilVerification(status);},
        onDiagnostic:diagnostic=>{recordCouncilDiagnostic(id,{source:'failed',diagnostic});allianceUI.render();}});
      const result=await runCouncilSequence({isCurrent,next,
        consider:async house=>{const r=await action('councilConsider',{start,house});refreshCouncilConversation();return r;},
        request:house=>client.sendCouncilSpeaker(state,house,message,takeCouncilChallenge(),$('use-gemini').checked,options(house)),
        fallback:async()=>({source:'failed',responses:[],diagnostic:client.recordFailure('NETWORK_UNREADABLE',{},'/diplomacy')}),
        commit:async(house,response)=>{recordCouncilDiagnostic(id,response);return action('councilCommit',{start,house,response:{responses:response.responses,source:response.source,diagnostic:response.diagnostic}});},
        onCommit:()=>{allianceUI.setStatus('');refreshCouncilConversation();},
        finish:()=>action('councilFinalize',{start}),gapMs:state.presentation?.reducedEffects?0:COUNCIL_RESPONSE_GAP_MS});
      return {...result,notice:result.ok?(Object.keys(state.allianceCouncils?.find(c=>c.id===id)?.activeSequence?.failed||{}).length?'Some Gemini replies were not delivered. You can retry the missing answers.':'The council has heard your envoy. Gemini replies are recorded.'):undefined};
    }finally{
      if(start?.ok&&sameCampaign()&&councilSequenceValid(state,localHouse,start)) {
        try{await action('councilFinalize',{start,cancelled:true});}
        catch{if(onlineOptions)interruptedCouncilSequences.set(id,start);}
      }
      councilSequences.release(lock);challengeToken='';refreshCouncilConversation();void cancelInterruptedCouncilSequences();
    }
}
function chatConnection({council=false}={}){
  const enabled=$('use-gemini').checked,available=!!client.endpoint&&!!config.turnstileSiteKey,failed=!council&&(!$('gemini-diagnostics').hidden||!retryPrivateButton.hidden);
  return {text:!available?'Gemini · Not configured':!enabled?'Gemini · Off':failed?'Gemini · Reply unavailable':client.hasSession()?'Gemini · Connected':'Gemini · Verification needed',detail:$('chat-notice').textContent,attention:failed||enabled&&available&&!client.hasSession()};
}
const verificationHome=document.createComment('Shared diplomacy verification');
$('turnstile').before(verificationHome);
allianceUI=installAllianceCouncil(document,{
  pickLocation:options=>strategicPicker.openStrategicMapPicker(options),
  planLocation:location=>{allianceUI.dialog.close();table.open();tab='war-room';render();const form=$('operation-form');if(!form){toast('Form an alliance before planning an operation.');return;}form.closest('details').open=true;form.elements.objectiveType.value=location.objectiveType;const select=form.elements.objective;let option=[...select.options].find(o=>o.value===location.targetTile);if(!option){option=document.createElement('option');option.value=location.targetTile;option.textContent=`Hex ${location.targetTile}`;select.append(option);}select.value=location.targetTile;form.scrollIntoView({block:'start'});},
  offerRequest:id=>formalUI.open({councilId:id}),
  getState:()=>state,getActor:()=>localHouse,isBusy:id=>planningLocked()||normalCouncilBusy(id)||formalCouncilBusy(id),
  connection:()=>chatConnection({council:true}),
  gemini:()=>({enabled:$('use-gemini').checked,available:!$('use-gemini').disabled}),
  setGemini:enabled=>{$('use-gemini').checked=enabled;geminiChoiceMade=true;enableGemini();allianceUI.render();},
  queued:(id,messageId)=>[...councilJobs.values()].some(j=>j.pending&&j.dispatch.councilId===id&&j.dispatch.entries.some(e=>e.id===messageId)),
  diagnostic:councilDiagnosticFor,
  cooldown:()=>Math.max(0,Math.ceil((client.cooldownUntil-client.now())/1000)),
  openDiagnostics:id=>{const record=councilDiagnosticFor(id);if(record){fillDiagnostics(record);$('gemini-diagnostics-dialog').showModal();}},
  error:toast,changed:()=>{save();renderDispatches();},
  onOpen:holder=>{holder.append($('turnstile'));formalUI?.render();if(configReady)enableGemini();voiceNextDispatch(true);},
  onClose:()=>{verificationHome.after($('turnstile'));save();renderDispatches();},
  open:async id=>{
    if(planningLocked()||state.phase==='founding')return null;
    if(onlineOptions){await online.submit('councilOpen',id?{councilId:id}:{});}
    const c=councilForActor(state,localHouse,id||null,!onlineOptions);
    if(!c)throw Error('The coalition changed. Open its current council.');
    c.read[localHouse]=c.sequence;save();return c.id;
  },
  read:async id=>{
    const c=state.allianceCouncils?.find(c=>c.id===id);if(!c||c.read[localHouse]>=c.sequence)return;
    if(onlineOptions)await online.submit('councilRead',{councilId:id});
    else{c.read[localHouse]=c.sequence;save();}
  },
  send:sendCouncilConversation,
  retry:async id=>{
    const c=councilForActor(state,localHouse,id),q=c?.activeSequence,anchor=c?.messages.find(m=>m.id===q?.anchorId);
    if(!q||!anchor)return {ok:false,error:'The original council message is no longer available.'};
    return sendCouncilConversation(id,anchor.message,anchor.location||null,{councilId:id,entryId:q.anchorId,turn:q.turn,seed:q.seed});
  },
  openTerms:(ruler,id,intent)=>{
    openDiplomacy(ruler,false);proposalConversation=id;
    const credit=followupCredit(state,localHouse,ruler,id);
    if(!intent&&credit)intent=validateIntent({type:credit.type,targetId:credit.targetId});
    $('diplomacy').classList.add('council-terms');allianceUI.dialog.classList.add('has-terms');
    // Reuse the exact Treaty Desk controls and authoritative submission path.
    setTimeout(()=>{$('quick-offer').click();if(intent)loadOffer(intent);updateChatControls();},0);
  }
});

const formalActions={formalSubmit:submitFormalProposal,formalRatify:ratifyFormalProposal,formalDismiss:dismissFormalProposal,formalRetryVoice:retryFormalVoice,formalConsider:markFormalConsidering,formalResolve:resolveFormalResponse,formalAnswer:answerFormalProposal,formalVoice:recordFormalVoice};
formalUI=installFormalProposalUI(document,{
  getState:()=>currentView(),getActor:()=>localHouse,getRuler:()=>activeRuler,
  canAct:()=>!planningLocked()&&(!onlineOptions||onlineStatus?.online&&onlineStatus?.meta?.activeHouse===localHouse&&!onlineStatus?.meta?.ready[localHouse]),
  isCouncilBusy:normalCouncilBusy,getCampaignIdentity:councilCampaignIdentity,
  hasVoice:()=>!!client.endpoint&&!!config.turnstileSiteKey&&$('use-gemini').checked,
  reviewMarriage:(intent,reply)=>audience.reviewSettlement(intent,reply),
  declareWar:async(id,breaksTreaty)=>{
    if(planningLocked()||id!==activeRuler||!alive(state,id)||atWar(state,localHouse,id)||
        !!treaty(state,localHouse,id)!==breaksTreaty)return {ok:false,error:'Relations changed. Review this House again.'};
    const intent=validateIntent({type:breaksTreaty?'BETRAY':'WAR'});
    if(onlineOptions){
      try{return await online.submit('ratify',{targetHouseId:id,intent},{waitForApplied:true});}
      catch(error){return {ok:false,error:error.message};}
    }
    const action=ratifyDeal(state,id,intent,localHouse);
    if(action.ok){
      state.diplomacy.offers[id]=[];
      appendMessage(id,'council','War declared against '+kingdom(state,id).name+' on turn '+state.turn+'.');
      changed();
    }
    return action;
  },
  action:async(type,p)=>{if(planningLocked())return {ok:false,error:'Wait for the current turn.'};if(onlineOptions){try{return await online.submit(type,p,{waitForApplied:true});}catch(e){return {ok:false,error:e.message};}}const args=type==='formalSubmit'?[p]:['formalResolve','formalConsider','formalRetryVoice'].includes(type)?[p.id,p.house]:type==='formalAnswer'?[p.id,p.house,p.decision]:type==='formalVoice'?[p.id,p.house,p.message,p.source,p.diagnostic]:[p.id];const r=formalActions[type](state,localHouse,...args);if(r.ok){save();render();}return r;},
  voice:async(p,house)=>{
    const identity=councilCampaignIdentity(),turn=state.turn,row=p.responses[house];
    const isCurrent=()=>councilCampaignIdentity()===identity&&state.turn===turn&&!planningLocked()&&state.cooperation?.formalProposals?.some(x=>x.id===p.id&&x.status!=='dismissed'&&x.responses[house]?.status===row.status&&!x.responses[house]?.spoken);
    const send=p.councilId?client.sendCouncilSpeaker.bind(client):client.send.bind(client);
    const response=await send(state,house,`Voice the recorded ${row.status} decision.`,takeCouncilChallenge(),$('use-gemini').checked,{councilId:p.councilId,speakerHouseId:house,getState:()=>state,bypassCache:true,actorHouseId:localHouse,formalDecision:{proposalId:p.id,house},onStatus:resumeCouncilVerification,isCurrent});
    if(response.source==='cancelled'||!isCurrent())return null;
    if(p.councilId)recordCouncilDiagnostic(p.councilId,response);else recordReplyDiagnostic(house,response);
    return {message:response.source==='gemini'?(response.responses?.find(r=>r.speakerHouseId===house)?.message||response.reply||''):'',source:response.source,diagnostic:response.diagnostic};
  },
  error:toast,changed:refreshCouncilConversation
});

installPrivateChatWorkspace(document,{connection:chatConnection});
const courts=installCourts({
  getView:currentView,getActor:()=>localHouse,getRuler:()=>activeRuler,openRuler:openDiplomacy,toast,
  settle:(pledge,choice)=>{
    if(perform('repair',{pledge,choice},()=>repairPledge(state,localHouse,pledge,choice))&&!onlineOptions){
      if($('diplomacy').open)renderDiplomacy();
      toast('Settlement recorded in the Chronicle.');
    }
  }
});
const post=installPost(document,{
  getState:currentView,
  canAct:()=>!planningLocked()&&!state.outcome&&(!onlineOptions||onlineStatus?.online&&onlineStatus?.meta?.activeHouse===localHouse&&!onlineStatus?.meta?.ready[localHouse]),
  track:(agent,thread)=>perform('followCourier',{agent,thread},()=>followCourier(state,localHouse,agent,thread)),
  act:id=>{if(id){orderMode=null;navalOrder=null;table.clearRoute();selected=id;selectedArmy=null;tab='land';map.selected=id;map.center(id);}table.fold();render();},
  send:(id,text)=>{openDiplomacy(id,true);sendDiplomatic(text,null,null,true);}
});
const audience=installAudience(document,{getState:currentView,getActor:()=>localHouse,getRuler:()=>activeRuler,
  declineInvitation:(targetHouseId,turn)=>perform('declineMarriage',{targetHouseId,turn},()=>declineMarriageInvitation(state,localHouse,targetHouseId,turn)),
  formal:formalUI,toast,sendLetter:text=>sendDiplomatic(text,null,null,true)});
for (const details of [$('private-chat-options'), allianceUI.dialog.querySelector('.chat-options')]) {
  const scope = () => ({ actor: localHouse, ruler: activeRuler, councilId: details.id === 'private-chat-options' ? null : allianceUI.dialog.dataset.councilId });
  installDiplomaticActionSearch(details, {
    getActions: () => diplomaticActions(state, scope()),
    select: action => {
      if (planningLocked()) return;
      if(action.type==='MARRIAGE')return audience.family();
      if(action.type==='INTELLIGENCE')return $('court-intelligence').click();
      if (action.terms) {
        $('quick-offer').click();
        $('offer-type').value = action.type;
        $('offer-type').dispatchEvent(new Event('change', { bubbles: true }));
      } else formalUI.open(action);
    }
  });
}

document.addEventListener('click',e=>{const b=e.target.closest('[data-alliance]');if(b&&!b.disabled)allianceUI.open(b.dataset.alliance);});
document.addEventListener('click',e=>{if(e.target.closest('.treaty-drawer-close')&&$('diplomacy').classList.contains('council-terms'))$('diplomacy').close();});
$('diplomacy').addEventListener('close',()=>{
  if(!$('diplomacy').open){$('diplomacy').classList.remove('council-terms');allianceUI.dialog.classList.remove('has-terms');proposalConversation=null;allianceUI.render();}
});
$('reduced-effects').checked = !!state.presentation?.reducedEffects;
$('reduced-effects').onchange = () => { state.presentation = { ...state.presentation, reducedEffects: $('reduced-effects').checked }; map.reducedEffects = state.presentation.reducedEffects; save(); map.draw(); };

async function voiceNextDispatch(retry = false) {
  if(planningLocked())return;
  if (!$('use-gemini').checked || !client.endpoint) return;
  const active = () => !onlineOptions || onlineStatus?.online && onlineStatus?.meta?.phase === 'planning' && onlineStatus.meta.activeHouse === localHouse && !onlineStatus.meta.ready[localHouse];
  if (!active()) return;
  for (const [key,job] of councilJobs) if (!job.pending && (retry || job.dispatch.turn !== state.turn)) councilJobs.delete(key);
  let dispatch;
  const excluded = new Set(councilJobs.keys());
  while ((dispatch = nextCouncilDispatch(state,localHouse,excluded))) {
    const initialDispatch=dispatch,key=councilDispatchKey(dispatch);excluded.add(key);
    if(normalCouncilBusy(dispatch.councilId)||formalCouncilBusy(dispatch.councilId))continue;
    const lock=councilSequences.acquire(dispatch.councilId,'dispatch');if(!lock)continue;
    const identity=councilCampaignIdentity(),job={dispatch,pending:true};councilJobs.set(key,job);
    let index=0;
    const currentDispatch=()=>({...initialDispatch,entries:[initialDispatch.entries[index]]});
    const isCurrent=()=>councilCampaignIdentity()===identity&&$('use-gemini').checked&&active()&&state.turn===initialDispatch.turn&&!!councilForActor(state,localHouse,initialDispatch.councilId);
    const options=()=>({actorHouseId:localHouse,speakerHouseId:initialDispatch.entries[index].speakerHouseId,getState:()=>state,background:true,
      isCurrent:()=>isCurrent()&&councilDispatchCurrent(state,localHouse,currentDispatch()),councilId:initialDispatch.councilId,councilDispatch:currentDispatch(),
      onStatus:resumeCouncilVerification,onDiagnostic:diagnostic=>{recordCouncilDiagnostic(initialDispatch.councilId,{source:'failed',diagnostic});allianceUI?.render();}});
    runCouncilSequence({isCurrent,next:()=>initialDispatch.entries[index]?.speakerHouseId,
      consider:()=>({ok:councilDispatchCurrent(state,localHouse,currentDispatch())}),
      request:house=>client.sendCouncilSpeaker(state,house,'Deliver the supplied diplomatic dispatch in your own voice.','',true,options()),
      fallback:()=>({source:'failed',responses:[],diagnostic:client.recordFailure('NETWORK_UNREADABLE',{},'/diplomacy')}),
      commit:async(house,response)=>{
        recordCouncilDiagnostic(initialDispatch.councilId,response);
        const args={dispatch:currentDispatch(),response:{responses:response.responses,source:response.source,diagnostic:response.diagnostic}};
        if(onlineOptions)await online.submit('councilVoice',args,{waitForApplied:true});
        else if(!applyCouncilDispatch(state,localHouse,args.dispatch,args.response))return {ok:false,error:'The council dispatch changed.'};
        index++;return {ok:true};
      },onCommit:refreshCouncilConversation,gapMs:state.presentation?.reducedEffects?0:COUNCIL_RESPONSE_GAP_MS
    }).catch(error=>toast(error.message)).finally(()=>{
      job.pending=false;councilSequences.release(lock);
      if(councilJobs.get(key)===job&&!isCurrent())councilJobs.delete(key);
      refreshCouncilConversation();queueMicrotask(()=>voiceNextDispatch());
    });
  }
  allianceUI?.render();
  // Each private dispatch has its own direct lifecycle and never waits behind
  // a council sequence. A failed voice remains an event fact, not AI dialogue.
  if (!client.hasSession() || client.now() < client.cooldownUntil) return;
  for(const [key,turn] of quietLetters) if(turn!==state.turn) quietLetters.delete(key);
  for(const k of state.kingdoms.filter(k=>k.id!==localHouse&&!isHumanHouse(state,k.id))) {
    const actor=localHouse,id=k.id,activation=onlineStatus?.meta?.activationId;
    if(privateDispatchJobs.has(id))continue;
    const entry=state.conversations[id]?.find(m=>{
      const key=letterVersion(state,actor,id,m);
      return key&&!m.voiceFailed&&!m.superseded&&!quietLetters.has(key);
    });
    if(!entry)continue;
    const campaign=state,turn=state.turn,version=letterVersion(state,actor,id,entry);
    const isCurrent=()=>actor===localHouse&&active()&&!planningLocked()&&
      (onlineOptions?activation===onlineStatus?.meta?.activationId:state===campaign)&&
      !!pendingLetter(state,actor,id,version);
    privateDispatchJobs.add(id);
    client.send(campaign,id,'Deliver the supplied diplomatic dispatch in your own voice.','',true,
      {actorHouseId:actor,background:true,isCurrent,event:entry.dispatch})
      .then(async response=>{
        if(!isCurrent()||response.source==='cancelled'){
          if(state.turn===turn&&entry.storyId&&letterVersion(state,actor,id,entry)!==version)entry.superseded=true;
          return;
        }
        recordReplyDiagnostic(id,response);
        if(response.source==='gemini'){
          if(onlineOptions){
            quietLetters.set(version,turn);
            await online.submit('chat',{targetHouseId:id,letterVersion:version,
              response:{source:'gemini',reply:response.reply,tone:response.tone,intents:[]}},{waitForApplied:true});
          }else deliverLetter(entry,response.reply);
        }else{
          quietLetters.set(version,turn);
          entry.voiceFailed=true;entry.voiceDiagnostic=response.diagnostic;
        }
      }).catch(()=>{quietLetters.set(version,turn);entry.voiceFailed=true;})
      .finally(()=>{
        privateDispatchJobs.delete(id);
        if(actor!==localHouse||(!onlineOptions&&campaign!==state))return;
        save();renderDispatches();
        if($('diplomacy').open&&activeRuler===id)renderDiplomacy();
        if(state.turn===turn&&!planningLocked()&&(entry.voiced||entry.voiceFailed||quietLetters.has(version)))queueMicrotask(()=>voiceNextDispatch());
      });
  }
}

let lastSessionActivity = 0;
document.addEventListener('pointerdown', () => {
  if ($('use-gemini').checked && client.hasSession() && Date.now() - lastSessionActivity > 60000) {
    lastSessionActivity = Date.now(); client.openSession();
  }
}, { passive: true });

$('resume').disabled = !restored;
if (restored) $('start-game').textContent = 'Replace save & begin a new reign';
render();
if (!onlineOptions) {
  if (!$('welcome').open) $('welcome').showModal();
  launchMenu();
  if (loadError) launchFailure(loadError, () => loadCampaign('continue'), launchMenu);
} else launchProgress('Connecting to your campaign', 2);


if(onlineOptions){
  document.body.classList.add('online-campaign');
  for(const id of ['new-campaign','import-save','export-save','play-again'])$(id).disabled=true;
  $('save-now').textContent='Campaign saves automatically';$('save-now').disabled=true;
  let received=false;
  online=new FirebaseCampaign({...onlineOptions,onState:next=>{
    const changedHouse=localHouse!==localHouseId(next),newCapital=!state.founding?.houses[localHouse]?.founded&&next.founding?.houses[localHouse]?.founded,realmFounded=received&&state.phase==='founding'&&next.phase==='playing';localHouse=localHouseId(next);state=next;epoch++;
    if(changedHouse){courts.reset();quietLetters.clear();failedPrivateReplies.clear();}
    if(!received)sound.start();
    if(!received||changedHouse||newCapital||realmFounded){table.open(realmFounded?'queue':'');currentView();selected=settlements(state,localHouse)[0]?.id||'5,6';selectedArmy=state.armies.find(a=>a.owner===localHouse)?.id||null;activeRuler=state.kingdoms.find(k=>k.id!==localHouse).id;map.home();received=true;}
    if(!state.armies.some(a=>a.id===selectedArmy))selectedArmy=state.armies.find(a=>a.owner===localHouse&&a.tile===selected)?.id||null;
    proposals=state.diplomacy.offers[activeRuler]||[];render();$('welcome').close();if(realmFounded)toast('THE REALM IS FOUNDED. Turn 1 begins.');
  },onStatus:status=>{onlineStatus=status;onlineUI?.render(status,state);void cancelInterruptedCouncilSequences();voiceNextDispatch();},onError:message=>{
    toast(message);
    if(!received)launchFailure(new Error(message),()=>location.reload(),()=>location.assign(new URL('./index.html',location.href)));
  }});
  onlineUI=new MultiplayerUI(online,toast);applyLobbyReturnUrl();
  onlineUI.render({online:false,pending:0,presence:{}},state);
  online.connect().catch(e=>{toast(e.message);launchFailure(e,()=>location.reload(),()=>location.assign(new URL('./index.html',location.href)));});
  window.addEventListener('pagehide',()=>online.close(),{once:true});
}
