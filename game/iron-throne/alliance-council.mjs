import { normalizeLocation, OBJECTIVE_TYPES } from './strategic-locations.mjs';
import { vassalBond } from './vassal-role.mjs';
import { worstWarPosition, qualitativeWarPosition } from './war-desperation.mjs';
import { alive, atWar, kingdom, relation, treaty } from './core.mjs';
import { knowledgeView } from './fog.mjs';
import { isAiHouse, isHumanHouse, humanControlledHouseIds, court } from './house-control.mjs';
import { diplomaticCapacity, borderThreat } from './living.mjs';
import { deliverCourtInitiative } from './initiative.mjs';
import { validateIntent, describeIntent } from './diplomacy.mjs';
import { councilParticipants, councilActive, ownCouncil, appendCouncil, councilDiagnostic } from './council-state.mjs';
import { expireFollowups, grantFollowup, topicIntent } from './proposal-followup.mjs';
import { stageConversationProposal, isFormalCouncilBusy } from './formal-proposals.mjs';
import { makeDiagnostic } from './diagnostics.mjs';

export const COUNCIL_MOODS = ['Cooperative','Cordial','Uneasy','Somber','Heated','Uncontrolled'];
const relationFields = ['opinion','trust','reliability','respect','grievance','fear','wariness'];
const ongoing = p => p.status === 'pending';
const name = (s,id) => kingdom(s,id)?.name || id;
const fail = error => ({ok:false,error});

export function councilMood(s, participants, events = []) {
  const pairs = participants.flatMap(a => participants.filter(b => a !== b).map(b => ({a,b,r:relation(s,a,b)})));
  if (pairs.some(({a,b,r}) => atWar(s,a,b) || r.grievance >= 80 && r.trust <= -45)) return 'Uncontrolled';
  if (pairs.some(({r}) => r.grievance >= 45 || r.opinion <= -40)) return 'Heated';
  if (events.some(e => s.turn-e.turn <= 2 && participants.includes(e.defender) && e.winner !== e.defender ||
    s.turn-e.turn <= 2 && participants.includes(e.attacker) && e.winner !== e.attacker)) return 'Somber';
  if (pairs.some(({r}) => r.trust < 0 || r.wariness >= 40)) return 'Uneasy';
  if (pairs.length && pairs.every(({r}) => r.trust >= 30 && r.opinion >= 20 && r.grievance < 20)) return 'Cooperative';
  return 'Cordial';
}

// Only observations already available to EVERY recipient enter a group model
// request. Private spy reports, court histories, stores and army orders never do.
// An ally may voluntarily disclose a coarse concern about its own realm.
export function councilFacts(s, c) {
  if (s.knowledgeView) return s.councilFacts?.[c.id] || null;
  const views = c.participants.map(id => knowledgeView(s,id));
  const events = (s.militaryEvents || []).filter(e => views.every(v => v.militaryEvents.some(x => x.id === e.id))).slice(-5);
  const visibleTiles = Object.values(s.tiles).filter(t => views.every(v => v.tiles[t.id]?.fog === 'visible'));
  const relationships = c.participants.flatMap(a => c.participants.filter(b => b !== a).map(b => {
    const r = relation(s,a,b);
    return [a,b,...relationFields.map(f => r[f] || 0),r.political?.label || 'Cautious'];
  }));
  const participants = c.participants.map(id => {
    const k = kingdom(s,id), own = views[c.participants.indexOf(id)];
    const wars = s.kingdoms.filter(o => atWar(s,id,o.id)).map(o => o.id);
    const frontierThreats = wars.filter(enemy => borderThreat(own,id,enemy).score >= 12);
    const committed = s.pledges.some(p => p.debtor === id && ongoing(p) && ['JOINT_WAR','DEFEND','POSITION','BUILD_DEFENSES','PLEDGE_WAR','PLEDGE_ATTACK','PLEDGE_DEFEND'].includes(p.intent.type)) || s.cooperation?.operations.some(o => ['Preparing','Executing'].includes(o.status) && o.participants.some(p => p.house === id && p.status === 'accepted'));
    return {id,name:k.name,ruler:k.ruler,ai:isAiHouse(s,id),...(s.cast?.byHouse?.[id]?{characterId:s.cast.byHouse[id]}:{}),
      personality:{honor:k.honor,aggression:k.aggression,ambition:k.ambition,greed:k.greed,paranoia:k.paranoia},wars,frontierThreats,
      warPositions:wars.map(enemy=>({enemy,...qualitativeWarPosition(s,id,enemy)})),
      concern:worstWarPosition(s,id)?.score>=55?'war survival':frontierThreats.length?'frontier threatened':k.resources.food < 20?'food shortage':committed?'forces committed elsewhere':'available to discuss support'};
  });
  return {mood:councilMood(s,c.participants,events),participants,relationshipFields:relationFields,relationships,
    wars:s.wars, treaties:s.treaties.filter(t => t.parties.every(id => c.participants.includes(id))).slice(-16).map(t => ({type:t.type,parties:t.parties,expires:t.expires,...(t.type==='vassalage'?{liege:t.liege,vassal:t.vassal}:{})})),
    family:(s.royalBonds?.marriages||[]).filter(m => m.parties.every(id => c.participants.includes(id))).map(m => ({parties:m.parties,status:m.status})).slice(-6),
    commitments:s.pledges.filter(p => c.participants.every(id => [p.debtor,p.creditor].includes(id)) ||
      p.operationId && s.cooperation?.operations.some(o => o.id === p.operationId && c.participants.every(id => o.participants.some(p => p.house === id && p.status === 'accepted'))))
      .slice(-8).map(p => ({id:p.id,debtor:p.debtor,creditor:p.creditor,type:p.intent.type,status:p.status,deadline:p.deadline,
        ...(p.repair?{repairStatus:p.repair.status}:{})})),
    operations:(s.cooperation?.operations||[]).filter(o => c.participants.every(id => o.participants.some(p => p.house === id && p.status === 'accepted'))).slice(-3)
      .map(o => ({id:o.id,name:o.name,status:o.status,targetTile:o.targetTile,targetHouse:o.targetHouse??o.target,objectiveType:o.objectiveType||'attack',attackStart:o.attackStart,attackEnd:o.attackEnd,roles:o.participants.filter(p => p.status === 'accepted').map(p => ({house:p.house,role:p.role}))})),
    events:events.map(e => ({turn:e.turn,attacker:e.attacker,defender:e.defender,winner:e.winner,action:e.action})),
    observedForces:s.armies.filter(a => views.every(v => v.armies.some(x => x.id === a.id))).slice(0,12).map(a => ({owner:a.owner,tile:a.tile})),
    locations:visibleTiles.filter(t => t.building).slice(0,16).map(t => ({id:t.id,owner:t.owner,building:t.building,name:t.name})),
    knowledge:'Only listed observations are shared knowledge. Never reveal stores, spy reports, exact troop totals, private conversations, or unlisted plans. Player claims are unverified. Concerns are voluntary coarse disclosures by their owner.'};
}

export function makeCouncilContext(s, c, actor, message, location=null, formalDecision=null) {
  const facts = councilFacts(s,c);
  if (!facts) return null;
  const spoken=c.messages.filter(m=>m.source==='gemini'||!isAiHouse(s,m.speakerHouseId));
  const context = {mode:'allianceCouncil',turn:s.turn,actorHouseId:actor,councilId:c.id,participants:c.participants,
    message:message.slice(0,600),history:spoken.filter(m=>m.turn>=s.turn-2).slice(-10).map(m => ({speakerHouseId:m.speakerHouseId,turn:m.turn,message:m.message.slice(0,450),...(m.location?{location:normalizeLocation(s,m.location)}:{})})),world:{...structuredClone(facts),locationProposal:normalizeLocation(s,location),historicalDiscussion:spoken.filter(m=>m.turn<s.turn-2).slice(-3).map(m=>({speakerHouseId:m.speakerHouseId,turn:m.turn,message:m.message.slice(0,180)}))}};
  if(formalDecision){
    const proposal=s.cooperation?.formalProposals?.find(p=>p.id===formalDecision.proposalId&&p.councilId===c.id&&p.proposer===actor),row=proposal?.responses[formalDecision.house];
    if(!row||!proposal.approved||['waiting','awaiting-human'].includes(row.status))return null;
    context.world.formalDecision={house:formalDecision.house,status:row.status,reason:row.message,reasonCodes:row.reasonCodes,targetTile:proposal.targetTile,intent:proposal.intent,alternativeIntents:row.alternativeIntents||[],counterIntent:row.counterIntent||null};
    for(const participant of context.world.participants)participant.ai=participant.id===formalDecision.house&&participant.ai;
  }
  // Each leader receives this same bounded shared context.
  const bytes = () => new TextEncoder().encode(JSON.stringify(context)).length;
  while (bytes() > 22000 && context.history.length) context.history.shift();
  // Many simultaneous wars can outweigh chat history in a twelve-House game.
  // Keep each ruler's worst position, then omit optional detail before allowing
  // an oversized request to consume the shared model budget.
  for (const p of context.world.participants) {
    if (bytes() <= 22000) break;
    p.warPositions = p.warPositions.sort((a,b) => ['confident','concerned','desperate','collapsing','broken'].indexOf(b.desperation)-['confident','concerned','desperate','collapsing','broken'].indexOf(a.desperation)).slice(0,1);
  }
  for (const field of ['historicalDiscussion','locations','observedForces','family','events','operations'])
    while (bytes() > 22000 && context.world[field].length) context.world[field].shift();
  return bytes() <= 22000 ? context : null;
}
export function validateCouncilResponse(raw, participants, aiIds = participants) {
  try {
    const value = typeof raw === 'string' ? JSON.parse(raw) : raw;
    if (!value || !Array.isArray(value.responses) || value.responses.length < 1 || value.responses.length > Math.min(12,aiIds.length)) return null;
    const responses = [];
    for (const r of value.responses) {
      if (!r || !participants.includes(r.speakerHouseId) || !aiIds.includes(r.speakerHouseId) || responses.some(x=>x.speakerHouseId===r.speakerHouseId) || typeof r.message !== 'string' || !r.message.trim() || r.message.length > 900) return null;
      const intent = r.requestedIntent == null ? null : validateIntent(r.requestedIntent);
      if (r.requestedIntent != null && !intent) return null;
      responses.push({speakerHouseId:r.speakerHouseId,message:r.message,...(intent?{requestedIntent:intent}:{})});
    }
    return {responses};
  } catch { return null; }
}

export function scriptedCouncil(s,c,actor,message,location=null,speakerHouseId=null) {
  return councilReplies(s,c,actor,message,location,speakerHouseId,councilFacts(s,c));
}
function councilReplies(s,c,actor,message,location,speakerHouseId,facts) {
  location=normalizeLocation(s,location)||c.messages.findLast(m=>m.speakerHouseId===actor&&m.message===message&&m.turn===s.turn)?.location||null;
  const intent = location?(['defend','hold','reinforce','rally','flank','move'].includes(location.objectiveType)?validateIntent({type:'POSITION',targetId:location.targetTile}):null):topicIntent(s,message), responses = [];
  if (!facts) return {responses};
  const eligible = facts.participants.filter(p => p.ai && p.id !== actor);
  const rel = (a,b) => { const row = facts.relationships.find(r => r[0] === a && r[1] === b); return Object.fromEntries(relationFields.map((f,i) => [f,row?.[i+2] || 0])); };
  const candidates = eligible.map(p => {
    const r = rel(p.id,actor), rival = facts.participants.find(o => o.id !== p.id && o.id !== actor && (rel(p.id,o.id).grievance >= 40 || rel(p.id,o.id).trust < -20));
    let stance = 'discuss', text;
    if (intent?.targetId === p.id) {stance='refuse';text='You invite me to council to plan an attack on my own House? I will hear no such terms.';}
    else if (intent?.type === 'JOINT_WAR' && treaty(s,p.id,intent.targetId,'alliance')) {stance='refuse';text=`I am also sworn to ${name(s,intent.targetId)}. I will not betray that pact for this campaign.`;}
    else if (vassalBond(s,actor,p.id)) {stance='support';text='My liege, I acknowledge your objective. I will prepare to serve it and report any practical obstacle; formal military orders await your command.';}
    else if (r.grievance >= 45 || r.trust < -25) {stance='refuse';text='Our grievances remain unanswered. I will not promise more soldiers on the strength of words.';}
    else if (intent && ['war survival','frontier threatened','forces committed elsewhere','food shortage'].includes(p.concern)) {stance='constrained';text=p.concern==='war survival'?'My realm is fighting for its survival. I need help defending what remains, not another offensive.':p.concern==='frontier threatened'?'My frontier is threatened. I cannot strip its defenses for another offensive.':p.concern==='food shortage'?'My people need food before I can sustain another campaign. Can this council arrange supplies?':'My forces already have sworn duties. We must account for those before adding another campaign.';}
    else if (rival) {stance='conditional';text=`I want assurances from ${name(s,rival.id)} first. Our history gives me little confidence that their banners will move when ours do.`;}
    else if (intent) {stance='support';text=p.personality.honor >= .7?'I will consider a shared duty, but a ruler must know what is being promised. Put the terms before me.':'There may be advantage for my House in this. Send me your proposal; the burden and reward must be clear.';}
    else {text=facts.mood==='Somber'?'We have suffered enough to weigh our next move carefully. Which frontier needs our help first?':'Name the objective and the part you ask my House to play. Our common cause still leaves each of us duties at home.';}
    if(location)text=`${OBJECTIVE_TYPES[location.objectiveType]} at Hex ${location.targetTile}: ${text} This identifies a position; its unseen conditions remain unknown.`;
    return {speakerHouseId:p.id,message:text,stance,...(stance==='support'?{requestedIntent:intent}:{})};
  });
  // A failed independent request still needs this ruler's own personality and
  // circumstances, even when the group diversity chooser would omit them.
  if (speakerHouseId) return {responses:candidates.filter(p=>p.speakerHouseId===speakerHouseId).map(({stance,...r})=>r)};
  // Prefer different positions; do not make every ruler repeat assent.
  for (const p of candidates) if (!responses.length || !responses.some(r => r.stance === p.stance)) {responses.push(p);if(responses.length===3)break;}
  const challenger = responses.find(r => r.stance === 'conditional');
  if (challenger && responses.length < 3) {
    const target = eligible.find(p => p.id !== challenger.speakerHouseId && (rel(challenger.speakerHouseId,p.id).grievance >= 40 || rel(challenger.speakerHouseId,p.id).trust < -20));
    if (target) responses.push({speakerHouseId:target.id,message:`${name(s,challenger.speakerHouseId)}, accusations will not defend either realm. State the assurance you want, and let us judge the same terms.`});
  }
  return {responses:responses.map(({stance,...r})=>r)};
}

export function councilForActor(s,actor,id,create=false) {
  const c = id ? s.allianceCouncils?.find(c=>c.id===id) : ownCouncil(s,actor,create);
  return c && c.participants.includes(actor) && councilActive(s,c) ? c : null;
}
export function beginCouncilMessage(s,actor,id,message,location=null) {
  const c = councilForActor(s,actor,id,true);
  if (!c || s.outcome || s.phase==='founding' || !alive(s,actor)) return fail('This alliance council is no longer active.');
  const prior=c.activeSequence;
  if (prior?.status==='pending') {
    if (councilSequenceValid(s,prior.actor,{councilId:c.id,entryId:prior.anchorId,turn:prior.turn,seed:prior.seed})) return fail('Wait for the current council speakers to finish.');
    prior.status='cancelled';prior.currentSpeaker=null;
  }
  if (isFormalCouncilBusy(s,c.id)) return fail('Wait for the current proposal responses to finish.');
  if (typeof message !== 'string' || !message.trim() || message.length > 600) return fail('Enter a message of up to 600 characters.');
  const attached=location==null?null:normalizeLocation(s,location);if(location!=null&&!attached)return fail('Choose a valid action and map location.');
  const record = court(s,actor), used = record.messages.turn===s.turn?record.messages:{turn:s.turn,regular:0,hosts:{}};
  if (used.regular >= diplomaticCapacity(s,actor)) return fail('Your shared dispatches are used for this turn.');
  record.messages = used; if (!s.controllers) s.diplomacy.messages = used; used.regular++;
  // A council uses one shared dispatch, never one per recipient or an unrelated
  // resident ambassador's private allowance.
  for (const member of c.participants) expireFollowups(s,member,c.id);
  const entry = appendCouncil(s,c,actor,message.trim(),attached?{location:attached}:{}); c.read[actor]=c.sequence;
  const speakers=s.kingdoms.filter(k=>k.id!==actor&&c.participants.includes(k.id)&&isAiHouse(s,k.id)).map(k=>k.id);
  c.activeSequence={anchorId:entry.id,actor,turn:s.turn,seed:s.seed,participants:[...c.participants],speakers,completed:{},failed:{},failureHistory:[],retryCount:0,currentSpeaker:null,status:'pending'};
  stageConversationProposal(s,actor,message,{councilId:c.id,location:attached});
  return {ok:true,councilId:c.id,entryId:entry.id,turn:s.turn,seed:s.seed,speakers:[...speakers]};
}
function councilSequenceRecord(s,actor,start) {
  if (!start || !Number.isSafeInteger(start.entryId) || start.turn!==s.turn || start.seed!==s.seed || s.outcome || s.phase==='founding' || !alive(s,actor)) return null;
  const c=councilForActor(s,actor,start.councilId),q=c?.activeSequence;
  if (!q || q.actor!==actor || q.anchorId!==start.entryId || q.turn!==s.turn || q.seed!==s.seed || JSON.stringify(q.participants)!==JSON.stringify(c.participants) || !c.messages.some(m=>m.id===q.anchorId&&m.speakerHouseId===actor&&m.turn===q.turn)) return null;
  return {c,q};
}
export function councilSequenceValid(s,actor,start) {
  return councilSequenceRecord(s,actor,start)?.q.status==='pending';
}
const speakerFinished=(q,house)=>!!(q.completed[house]||q.failed?.[house]);
const duplicateSpeaker=(q,house)=>({ok:true,duplicate:true,...(q.completed[house]?{entryId:q.completed[house]}:{failed:true,diagnostic:q.failed[house].diagnostic})});
export function considerCouncilSpeaker(s,actor,start,house) {
  const record=councilSequenceRecord(s,actor,start);
  if (!record || record.q.status!=='pending') return fail('The council conversation is no longer current.');
  const {q}=record;
  if (!q.speakers.includes(house)) return fail('This ruler is not part of the council response sequence.');
  if (speakerFinished(q,house)) return duplicateSpeaker(q,house);
  if (q.speakers.find(id=>!speakerFinished(q,id))!==house || !isAiHouse(s,house)) return fail('Council rulers must respond one at a time in order.');
  if (q.currentSpeaker && q.currentSpeaker!==house) return fail('Another ruler is currently considering this message.');
  q.currentSpeaker=house;return {ok:true,house};
}
export function failCouncilSpeaker(s,actor,start,house,diagnostic) {
  const record=councilSequenceRecord(s,actor,start);
  if(!record)return fail('The council changed while the envoy travelled.');
  const {q}=record;
  if(!q.speakers.includes(house))return fail('This ruler is not part of the council response sequence.');
  if(speakerFinished(q,house))return duplicateSpeaker(q,house);
  if(q.status!=='pending'||q.currentSpeaker!==house||q.speakers.find(id=>!speakerFinished(q,id))!==house||!isAiHouse(s,house))return fail('This ruler is not awaiting a council response.');
  const safe=councilDiagnostic(diagnostic)||makeDiagnostic('GEMINI_RESPONSE_INVALID');
  q.failed??={};q.failed[house]={diagnostic:safe};q.currentSpeaker=null;
  q.failureHistory=[...(q.failureHistory||[]),{house,diagnostic:safe}].slice(-24);
  return {ok:true,house,failed:true,diagnostic:safe};
}
export function retryCouncilSpeakers(s,actor,start) {
  const record=councilSequenceRecord(s,actor,start);
  if(!record||record.q.status!=='complete'||!Object.keys(record.q.failed||{}).length)return fail('No failed Gemini replies in this current council are available to retry.');
  if(isFormalCouncilBusy(s,record.c.id))return fail('Wait for the current proposal responses to finish.');
  const {c,q}=record;
  q.failed={};q.currentSpeaker=null;q.status='pending';q.retryCount=(q.retryCount||0)+1;
  return {ok:true,councilId:c.id,entryId:q.anchorId,turn:q.turn,seed:q.seed,speakers:q.speakers.filter(h=>!q.completed[h])};
}
export function commitCouncilSpeaker(s,actor,start,house,raw) {
  const record=councilSequenceRecord(s,actor,start);
  if (!record) return fail('The council changed while the envoy travelled.');
  const {c,q}=record;
  if (!q.speakers.includes(house)) return fail('This ruler is not part of the council response sequence.');
  if (speakerFinished(q,house)) return duplicateSpeaker(q,house);
  if (q.status!=='pending' || q.currentSpeaker!==house || q.speakers.find(id=>!speakerFinished(q,id))!==house || !isAiHouse(s,house)) return fail('This ruler is not awaiting a council response.');
  if (raw?.source==='cancelled') return fail('The council response was cancelled.');
  const anchor=c.messages.find(m=>m.id===q.anchorId),validated=validateCouncilResponse(raw,c.participants,[house]);
  if(raw?.source!=='gemini'||!validated)return failCouncilSpeaker(s,actor,start,house,raw?.diagnostic);
  const r=validated.responses[0],source='gemini';
  const diagnostic=councilDiagnostic(raw?.diagnostic);
  const entry=appendCouncil(s,c,house,r.message,{anchorMessageId:q.anchorId,source,...(diagnostic?{diagnostic}:{}),...(r.requestedIntent?{requestedIntent:r.requestedIntent}:{})});
  q.completed[house]=entry.id;q.currentSpeaker=null;
  grantFollowup(s,actor,house,c.id,anchor.message,r,{paid:true,requestedIntent:r.requestedIntent});
  return {ok:true,entryId:entry.id,house,source};
}
export function finalizeCouncilMessage(s,actor,start,{cancelled=false}={}) {
  // Cancellation may occur after a turn or coalition changes. It only closes
  // this exact anchor and never removes already committed replies.
  const c=s.allianceCouncils?.find(c=>c.id===start?.councilId),q=c?.activeSequence;
  if (!q || q.actor!==actor || q.anchorId!==start?.entryId || q.turn!==start.turn || q.seed!==start.seed) return fail('The council sequence changed.');
  if (q.status!=='pending') return {ok:true,duplicate:true};
  if (!cancelled && (!councilSequenceValid(s,actor,start) || q.speakers.some(id=>!speakerFinished(q,id)))) return fail('Council rulers are still awaiting their responses.');
  q.status=cancelled?'cancelled':'complete';q.currentSpeaker=null;return {ok:true};
}
// Compatibility for synchronous callers and old saved command payloads. The
// game UI uses the per-speaker functions above and commits before continuing.
export function finishCouncilMessage(s,actor,start,message,raw) {
  const record=councilSequenceRecord(s,actor,start);
  if (!record || record.q.status!=='pending') return fail('The council changed while the envoy travelled.');
  const {c,q}=record,validated=validateCouncilResponse(raw,c.participants,q.speakers);
  if(validated)q.speakers=validated.responses.map(r=>r.speakerHouseId);
  for (const house of q.speakers) {
    const r=validated?.responses.find(r=>r.speakerHouseId===house);
    const considering=considerCouncilSpeaker(s,actor,start,house);if(!considering.ok)return considering;
    const result=commitCouncilSpeaker(s,actor,start,house,{responses:r?[r]:[],source:validated?(raw?.source==='mixed'?raw.responses.find(x=>x.speakerHouseId===house)?.source:raw?.source):'failed',diagnostic:raw?.diagnostic});
    if(!result.ok)return result;
  }
  c.read[actor]=c.sequence;
  return finalizeCouncilMessage(s,actor,start);
}
export function sendCouncilMessage(s,actor,id,message,response=null,location=null) {
  const start=beginCouncilMessage(s,actor,id,message,location);return start.ok?finishCouncilMessage(s,actor,start,message,response):start;
}

// Score every possible opening using only the facts available to this council.
// An unresolved event stays in the record, but it does not start a new debate
// every five rounds. An altered deadline, opponent or objective creates a new key.
function chooseOpening(s,c,facts,speakers) {
  const candidates=[];
  const operation=facts.operations.find(o=>o.status==='Preparing' && o.attackStart>=s.turn && o.attackStart<=s.turn+1);
  for (const p of speakers) {
    const previous=c.messages.findLast(m=>m.speakerHouseId===p.id);
    const silence=previous ? Math.min(6,s.turn-previous.turn) : 6;
    const {honor,paranoia,ambition,aggression}=p.personality;
    function add(key,priority,text,extra={}) {
      if (!Object.hasOwn(c.topics,key)) candidates.push({key,speaker:p.id,score:priority+silence,text,...extra});
    }
    if (p.concern==='war survival') add(`survival:${p.id}:${p.wars.join(',')}`,110+paranoia*5,
      'Our losses threaten the survival of my realm. I ask this council for immediate defense and relief.');
    const loss=facts.events.findLast(e=>s.turn-e.turn<=1 && [e.attacker,e.defender].includes(p.id) && e.winner && e.winner!==p.id);
    if (loss) add(`loss:${loss.turn}:${p.id}`,88+paranoia*6,
      `We suffered a defeat on turn ${loss.turn}. Where can our remaining strength hold?`);
    if (p.concern==='frontier threatened') add(`frontier:${p.id}:${p.frontierThreats.join(',')}`,84+paranoia*7,
      `We see ${p.frontierThreats.map(id=>name(s,id)).join(' and ')} forces near ${name(s,p.id)} territory. Who can help defend our frontier?`);
    const broken=facts.commitments.findLast(o=>o.creditor===p.id && o.status==='broken' &&
      !['agreed','settled','forgiven'].includes(o.repairStatus) && s.turn-o.deadline<=3);
    if (broken) add(`promise:${broken.id}:${broken.deadline}`,70+honor*12,
      `${name(s,broken.debtor)}, our agreement due on turn ${broken.deadline} went unfulfilled. How will you make amends?`,
      {respondent:broken.debtor,storyId:`pledge:${broken.id}`});
    if (p.concern==='food shortage') add(`food:${p.id}`,76+paranoia*6,
      'My realm is short of food. Can we arrange relief before our armies are forced to stand down?');
    const hostile=facts.relationships.find(r=>r[0]===p.id && (r[6]>=45 || r[3]<-25));
    if (hostile) add(`friction:${p.id}:${hostile[1]}`,45+paranoia*8,
      `We cannot coordinate while these grievances with ${name(s,hostile[1])} remain. I want assurances before our next campaign.`, {respondent:hostile[1]});
    const opening=facts.locations.find(t=>t.owner && p.wars.includes(t.owner) && !c.participants.includes(t.owner));
    if (opening) add(`opening:${p.id}:${opening.id}:${opening.owner}`,40+aggression*10,
      `Our scouts can see ${opening.name||opening.id}. Shall we discuss a coordinated advance?`, {location:{objectiveType:'attack',targetTile:opening.id}});
    if (operation) {
      const threatened=['war survival','frontier threatened','food shortage'].includes(p.concern);
      const role=operation.roles.find(r=>r.house===p.id)?.role;
      const opening=threatened
        ? `My ${role||'assigned'} duties in ${operation.name} may be at risk. Can we agree on a reserve before turn ${operation.attackStart}?`
        : `${operation.name} starts on turn ${operation.attackStart}. Can each banner still carry out its part?`;
      add(`operation:${operation.id}:${operation.attackStart}`,92+ambition*5+(threatened?9:0),opening,
        {location:normalizeLocation(s,operation),operationId:operation.id,attackStart:operation.attackStart});
    }
    const expiry=treaty(s,c.host,p.id,'alliance');
    if (expiry && expiry.expires-s.turn<=2) add(`expiry:${p.id}:${expiry.expires}`,60+honor*8,
      `Our alliance ends on turn ${expiry.expires}. Shall we renew it?`,{allianceExpiry:expiry.expires});
  }
  return candidates.sort((a,b)=>b.score-a.score || a.key.localeCompare(b.key) || a.speaker.localeCompare(b.speaker))[0];
}

export function initiateCouncilDiscussions(s) {
  s.councilInitiationTurns ||= {};
  for (const host of humanControlledHouseIds(s).filter(id=>alive(s,id))) {
    const c = ownCouncil(s,host,true); if (!c || c.initiatedTurn===s.turn || c.participants.some(id=>s.councilInitiationTurns[id]===s.turn)) continue;
    const facts=councilFacts(s,c);
    const speakers=facts.participants.filter(p=>p.ai && !isHumanHouse(s,p.id));
    const topic=chooseOpening(s,c,facts,speakers);
    if (!topic) continue;
    for (const id of c.participants) {expireFollowups(s,id,c.id);if(isHumanHouse(s,id))s.councilInitiationTurns[id]=s.turn;}
    appendCouncil(s,c,topic.speaker,topic.text,{initiated:true,anchored:true,source:'scripted',reason:topic.key.split(':')[0],
      ...(topic.operationId?{operationId:topic.operationId,attackStart:topic.attackStart}:{}),
      ...(topic.allianceExpiry?{allianceExpiry:topic.allianceExpiry}:{}),
      ...(topic.location?{location:topic.location}:{}),...(topic.storyId?{storyId:topic.storyId}:{})});
    c.initiatedTurn=s.turn;c.topics[topic.key]=s.turn;
    c.topics=Object.fromEntries(Object.entries(c.topics).sort((a,b)=>b[1]-a[1]).slice(0,20));
    // Give an affected or dissenting ruler the floor, even if they appear last
    // in the participant list. Reuse the same audience-filtered observations.
    const other=speakers.filter(p=>p.id!==topic.speaker);
    const respondent=other.find(p=>p.id===topic.respondent) ||
      other.find(p=>facts.relationships.some(r=>r[0]===p.id && r[1]===topic.speaker && (r[6]>=45 || r[3]<-25))) ||
      other.find(p=>['food shortage','frontier threatened','war survival'].includes(p.concern)) || other[0];
    if (!respondent) continue;
    const answer=councilReplies(s,c,topic.speaker,topic.text,topic.location,respondent.id,facts).responses[0];
    if(answer)appendCouncil(s,c,answer.speakerHouseId,answer.message,{source:'scripted',anchorMessageId:c.sequence});
  }
}

export function allianceRenewalOutreach(s, expired, routine=null) {
  for (const t of expired) for (const actor of t.parties.filter(id=>humanControlledHouseIds(s).includes(id))) {
    const ruler=t.parties.find(id=>id!==actor),r=relation(s,ruler,actor);
    if (isHumanHouse(s,ruler)||!alive(s,ruler)||!alive(s,actor)||atWar(s,actor,ruler)||treaty(s,actor,ruler,'alliance')||
      r.trust<55||r.opinion<50||r.reliability<65||r.grievance>15) continue;
    const candidate={ruler,actor,key:'alliance-renewal',priority:72,cooldown:1,
      text:`Our pact ended on turn ${t.expires}. Our banners served one another well. Shall we renew for ten turns?`,
      proposal:validateIntent({type:'ALLIANCE',duration:10})};
    if (routine) routine.push(candidate);
    else deliverCourtInitiative(s,actor,candidate);
  }
}

export function announceCouncilAgreement(s,actor,ruler,conversation,intent) {
  const c=councilForActor(s,actor,conversation);
  if(!conversation||!c||!c.participants.includes(ruler))return;
  appendCouncil(s,c,actor,`${name(s,actor)} and ${name(s,ruler)} have ratified: ${describeIntent(intent)}`,{agreement:true});
}
