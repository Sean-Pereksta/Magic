import { hash } from './world-hex.mjs';
import { initializeCast } from './cast.mjs';
import { MAP_PROFILES } from './map-profiles.mjs';
import { HOUSES } from './data.mjs';
import { alive, createGame } from './core.mjs';
import { finishRound, resolveHouseActivation, activateWarCommitments } from './diplomacy.mjs';
import { initializeSequential, syncSequential, activeHouse } from './sequential.mjs';
import { prepareGenerals } from './generals.mjs';
import { DIFFICULTIES } from './difficulty.mjs';
import { court } from './house-control.mjs';
import { cancelFormalConversation } from './formal-proposals.mjs';

export const LEASE_MS = 30000, HEARTBEAT_MS = 10000, ONLINE_MS = 35000, GRACE_MS = 90000;
export const houseIds = HOUSES.map(h => h.id);
export const millis = value => typeof value?.toMillis === 'function' ? value.toMillis() : Number(value || 0);
export const present = (p, now) => !!p && now - millis(p.at) < ONLINE_MS;
export const seatFor = (meta, uid) => houseIds.find(id => meta?.seats[id]?.uid === uid && meta.seats[id].kind === 'human');
export const ownsLease = (meta, uid, token, now) => meta?.lease?.uid === uid && meta.lease.token === token && millis(meta.lease.expiresAt) > now;
export function setupMeta(lobby, now) {
  return { schema:2,activeHouse:null,activationId:0,turnOrder:[], phase:'setup', turn:0, stateVersion:0, epoch:0, hostUid:lobby.hostUid,
    seats:Object.fromEntries(houseIds.map(id=>[id,{kind:'open',uid:null,name:''}])), ready:{}, sequences:{},
    options:{seed:hash(now,'online-world',lobby.hostUid)||8147,preset:'random',difficulty:'medium',castMode:'classic',timerSeconds:0,absent:'hold'}, planningAt:now, deadline:0, lease:null };
}
export function claimSeat(meta, uid, name, houseId) {
  if(meta.phase!=='setup'||!houseIds.includes(houseId))throw new Error('House selection is locked.');
  const seat=meta.seats[houseId];
  if(seat.kind==='ai'||seat.uid&&seat.uid!==uid)throw new Error('That House is already claimed.');
  const before=seatFor(meta,uid);
  if(before)meta.seats[before]={kind:'open',uid:null,name:''};
  meta.seats[houseId]={kind:'human',uid,name:String(name||'Ruler').slice(0,40),substitute:false};
  meta.ready={};return meta;
}
export function configureSeat(meta, uid, houseId, kind) {
  if(meta.phase!=='setup'||meta.hostUid!==uid||!houseIds.includes(houseId)||!['ai','open'].includes(kind)||meta.seats[houseId].uid)throw new Error('Only the host can change an unclaimed seat.');
  meta.seats[houseId]={kind,uid:null,name:''};return meta;
}
export function configureCampaign(meta, uid, options) {
  if(meta.phase!=='setup'||meta.hostUid!==uid)throw new Error('Only the host can configure this campaign.');
  const {seed,preset,timerSeconds,absent}=options;const difficulty=options.difficulty||'medium';
  if(!Object.hasOwn(DIFFICULTIES,difficulty)||!Number.isInteger(seed)||seed<1||seed>4294967295||!['random','crossroads','highlands',...Object.keys(MAP_PROFILES)].includes(preset)||![0,120,300,600].includes(timerSeconds)||!['hold','ai'].includes(absent))throw new Error('Choose a valid seed, map and round timer.');
  const castMode = options.castMode ?? 'classic';
  if (!['classic', 'changing'].includes(castMode)) throw new Error('Choose Classic or Changing Courts.');
  meta.options={seed,preset,timerSeconds,absent,difficulty,castMode};return meta;
}
export function startCampaign(meta, uid, now) {
  if(meta.phase!=='setup'||meta.hostUid!==uid||!seatFor(meta,uid))throw new Error('The host must choose a House before starting.');
  for(const id of houseIds)if(meta.seats[id].kind==='open')meta.seats[id]={kind:'ai',uid:null,name:''};
  const state=createGame(meta.options.seed,meta.options.preset,6,meta.options.difficulty||'medium');
  state.controllers=structuredClone(meta.seats);state.courts={};state.humanProposals=[];
  // Only the host draws the roster, after all human seats are known. The
  // assignment then travels in every saved state and player projection.
  initializeCast(state, meta.options.castMode);
  for(const id of houseIds)court(state,id);
  meta.phase='founding';meta.mapProfile=state.mapProfile;meta.seed=state.seed;meta.turn=state.turn;meta.stateVersion=1;meta.ready={};
  meta.startedAt=now;meta.planningAt=now;meta.deadline=0;
  return state;
}
export function requiredRulers(meta, presence, now, state) {
  return houseIds.filter(id=>{
    const seat=meta.seats[id];
    if(seat.kind!=='human'||seat.substitute||state&&!alive(state,id))return false;
    // The seat is reserved even after the grace expires. Only readiness is waived.
    return now-Math.max(millis(presence[seat.uid]?.at),meta.startedAt??meta.planningAt)<GRACE_MS;
  });
}
export function resolutionDue(meta,presence,now,state) {
  if(meta.phase!=='planning'||state.outcome)return false;
  const humans=houseIds.filter(id=>meta.seats[id].kind==='human'&&alive(state,id));
  if(!humans.some(id=>present(presence[meta.seats[id].uid],now)))return false;
  if(!state.sequential||!meta.activeHouse)return true;
  const seat=meta.seats[meta.activeHouse];
  if(!alive(state,meta.activeHouse)||seat.kind==='ai'||seat.substitute)return true;
  if(meta.ready[meta.activeHouse])return true;
  if(meta.deadline&&now>=meta.deadline)return true;
  return now-Math.max(millis(presence[seat.uid]?.at),meta.planningAt)>=GRACE_MS;
}
export function resolveRound(state,meta,presence,now) {
  if(state.phase==='founding'||meta.phase!=='resolving'||meta.turn!==state.turn)throw new Error('This activation is not locked for resolution.');
  if(!state.sequential){
    initializeSequential(state,meta,{migrate:true});meta.phase='planning';meta.planningAt=now;meta.deadline=meta.options.timerSeconds?now+meta.options.timerSeconds*1000:0;return state;
  }
  if(meta.activationId!==state.sequential.id||meta.activeHouse!==activeHouse(state))throw new Error('The active House changed.');
  const actor=activeHouse(state),seat=meta.seats[actor];
  // Both an explicit end and an expired activation timer close the outgoing
  // ruler's conversation producers. Already delivered speech and commitments
  // remain authoritative; the next human must not inherit a locked council.
  for(const c of state.allianceCouncils||[])if(c.activeSequence?.actor===actor&&c.activeSequence.status==='pending'){
    c.activeSequence.status='cancelled';c.activeSequence.currentSpeaker=null;
  }
  cancelFormalConversation(state,actor);
  if(seat.kind==='human'){
    seat.substitute=!!seat.forcedSubstitute||!present(presence[seat.uid],now)&&meta.options.absent==='ai';delete seat.forcedSubstitute;
  }
  state.controllers=structuredClone(meta.seats);
  if(alive(state,actor))resolveHouseActivation(state,actor);
  const q=state.sequential;q.id++;q.index++;
  if(q.index>=q.order.length){q.index=0;finishRound(state);q.round=state.turn;}
  // Eliminated Houses are skipped without creating another economy boundary.
  let checked=0;while(!alive(state,activeHouse(state))&&checked++<q.order.length&&!state.outcome){q.index++;if(q.index>=q.order.length){q.index=0;finishRound(state);q.round=state.turn;}}
  const next=meta.seats[activeHouse(state)];
  if(next.kind==='human'&&present(presence[next.uid],now)&&!next.forcedSubstitute)next.substitute=false;
  state.controllers=structuredClone(meta.seats);
  state.humanProposals=(state.humanProposals||[]).filter(p=>p.status==='pending'&&p.expires>=state.turn||p.resolvedTurn>=state.turn-3).slice(-60);
  syncSequential(state,meta);meta.turn=state.turn;meta.phase=state.outcome?'ended':'planning';meta.ready={};meta.planningAt=now;
  meta.deadline=next.kind==='human'&&!next.substitute&&meta.options.timerSeconds?now+meta.options.timerSeconds*1000:0;
  activateWarCommitments(state,activeHouse(state));prepareGenerals(state,activeHouse(state));return state;
}
export function requestTakeover(meta, uid, houseId, presence, now, permanent=false) {
  const seat=meta.seats[houseId];
  if(uid!==meta.hostUid||meta.phase!=='planning'||seat?.kind!=='human'||now-Math.max(millis(presence[seat.uid]?.at),meta.startedAt??meta.planningAt)<GRACE_MS)throw new Error('AI takeover requires an absent ruler and a 90-second grace period.');
  seat.takeover=permanent?'permanent':'temporary';
  meta.ready[houseId]=true;
}
export function applyBoundaryTakeovers(meta) {
  for(const id of houseIds){
    const s=meta.seats[id];
    if(s.takeover==='permanent')meta.seats[id]={kind:'ai',uid:null,name:''};
    else if(s.takeover==='temporary'){s.substitute=true;s.forcedSubstitute=true;delete s.takeover;}
  }
}
