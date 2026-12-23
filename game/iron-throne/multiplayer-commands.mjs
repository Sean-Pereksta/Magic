import { pendingLetter, deliverLetter } from './letter-delivery.mjs';
import { repairPledge } from './reparations.mjs';
import { chooseRoyalDecree } from './opening.mjs';
import { reorganizeArmy } from './army-organization.mjs';
import { applyCouncilDispatch } from './council-dispatch.mjs';
import { queueShip, cancelShip, orderEmbark, orderFleet, mergeFleets } from './naval.mjs';
import { initializeSequential } from './sequential.mjs';
import { hireGeneral, assignGeneral, detachGeneral, approveGeneralOrder, recordGeneralConversation } from './generals.mjs';
import { issueVassalCommand, acceptVassalRequest } from './vassals.mjs';
import { councilForActor, sendCouncilMessage, announceCouncilAgreement, beginCouncilMessage, considerCouncilSpeaker, commitCouncilSpeaker, finalizeCouncilMessage, retryCouncilSpeakers } from './alliance-council.mjs';
import { consumeDiplomaticMessage, expireFollowups, grantFollowup, privateConversation } from './proposal-followup.mjs';
import { geminiRelationshipResponse } from './diplomacy.mjs';
import { discussMarriage, continueMarriageReview } from './marriage.mjs';
import { createOperation, respondOperation, supplyOperation, leaveOperation } from './operations.mjs';
import { respondCooperation } from './strategic-diplomacy.mjs';
import { foundCity, foundAIKingdoms } from './founding.mjs';
import { build, buildHighway, recruit, orderArmy, orderStructureAttack, splitArmy, mergeArmies, kingdom, alive } from './core.mjs';
import { setFormation } from './warfare.mjs';
import { recruitSpy, assignSpy, paySpyRansom, resolveCaptive } from './espionage.mjs';
import { recruitAmbassador, assignAmbassador, ambassadorIncident, appendConversation, applySpeech, markRead } from './living.mjs';
import { commitDeal, deliverPledge, validateIntent, validateResponse, acceptRulerMemories, describeIntent } from './diplomacy.mjs';
import { court, isHumanHouse } from './house-control.mjs';
import { houseIds, requestTakeover } from './multiplayer-rounds.mjs';
import { submitFormalProposal, ratifyFormalProposal, dismissFormalProposal, markFormalConsidering, resolveFormalResponse, answerFormalProposal, recordFormalVoice, retryFormalVoice, stageConversationProposal } from './formal-proposals.mjs';

const ok=()=>({ok:true}), fail=error=>({ok:false,error});
const TEXT_LIMIT=600;
export const COMMAND_TYPES=['royalDecree','formalSubmit','formalRatify','formalDismiss','formalConsider','formalResolve','formalAnswer','formalRetryVoice','formalVoice','shipBuild','shipCancel','fleetEmbark','fleetOrder','fleetMerge','reorganize','generalHire','generalAssign','generalDetach','generalOrder','generalChat','vassalCommand','vassalAccept','endActivation','councilOpen','councilBegin','councilConsider','councilCommit','councilRetry','councilFinalize','councilChat','councilVoice','councilRead','operationCreate','operationAnswer','operationSupply','operationLeave','cooperationAnswer','found','build','highway','recruit','order','structure','split','merge','formation','tax','recruitSpy','assignSpy','ransom','captive','recruitAmbassador','assignAmbassador','ambassadorIncident','deliver','repair','ratify','declineTrade','chat','humanProposal','respondProposal','read','ready','takeover'];
export function commandError(s, meta, command) {
  if(!command||!COMMAND_TYPES.includes(command.type)||!command.args||Array.isArray(command.args)||typeof command.args!=='object'||JSON.stringify(command.args).length>14000)return 'Invalid command.';
  if(typeof command.id!=='string'||command.id.length>120||typeof command.clientId!=='string'||!/^[a-zA-Z0-9_-]{8,64}$/.test(command.clientId)||!Number.isSafeInteger(command.sequence)||command.sequence<1)return 'Invalid command identity.';
  const seat=meta.seats[command.actorHouseId];
  if(!seat||seat.kind!=='human'||seat.uid!==command.uid||seat.substitute)return 'You do not control that House.';
  if(command.epoch!==meta.epoch)return 'The controller changed. Review and submit this order again.';
  if(command.turn!==s.turn)return 'This order belongs to an earlier round.';
  if(!Number.isSafeInteger(command.stateVersion)||command.stateVersion<1||command.stateVersion>meta.stateVersion)return 'Invalid campaign version.';
  if(['shipBuild','shipCancel','fleetEmbark','fleetOrder','fleetMerge','reorganize'].includes(command.type)&&command.stateVersion!==meta.stateVersion)return 'The fleet state changed. Refresh and submit your order again.';
  if(s.outcome)return 'This campaign has ended.';
  if(meta.phase==='founding'){
    if(s.phase!=='founding'||command.type!=='found')return 'Found all six kingdoms before issuing orders.';
  }else if(meta.phase!=='planning'||command.type==='found')return 'Orders are closed for this campaign phase.';
  if(meta.phase==='planning'){
    const readOnly=['read','councilRead','takeover'].includes(command.type);
    if(!readOnly&&(!s.sequential||command.activationId!==meta.activationId||command.activationId!==s.sequential.id||meta.activeHouse!==command.actorHouseId))return 'Wait for your active House turn, then review and submit this order again.';
    if(!readOnly&&meta.ready[command.actorHouseId])return 'Your activation has been committed.';
  }
  if(meta.phase!=='founding'&&!alive(s,command.actorHouseId))return 'This House has lost its last settlement.';
  if((meta.sequences[`${command.uid}:${command.clientId}`]||0)>=command.sequence)return 'This command has already been processed.';
  return null;
}
// Called only by the controller with the authenticated envelope from Firestore.
// No command can set resources, results, RNG, or replacement state.
export function applyCommand(s, meta, c, {presence={},now=0}={}) {
  const error=commandError(s,meta,c);if(error)return fail(error);
  const a=c.actorHouseId,p=c.args,target=p.targetHouseId;
  let result;
  const validTarget=()=>houseIds.includes(target)&&target!==a&&alive(s,target);
  switch(c.type){
    case 'royalDecree':result=chooseRoyalDecree(s,a,p.decree);break;
    case 'formalSubmit':result=submitFormalProposal(s,a,p);break;
    case 'formalRatify':result=ratifyFormalProposal(s,a,p.id);break;
    case 'formalDismiss':result=dismissFormalProposal(s,a,p.id);break;
    case 'formalConsider':result=markFormalConsidering(s,a,p.id,p.house);break;
    case 'formalResolve':result=resolveFormalResponse(s,a,p.id,p.house);break;
    case 'formalAnswer':result=answerFormalProposal(s,a,p.id,p.house,p.decision);break;
    case 'formalVoice':result=recordFormalVoice(s,a,p.id,p.house,p.message,p.source,p.diagnostic);break;
    case 'formalRetryVoice':result=retryFormalVoice(s,a,p.id,p.house);break;
    case 'shipBuild':result=queueShip(s,a,p.tile,p.ship);break;
    case 'shipCancel':result=cancelShip(s,a,p.id);break;
    case 'fleetEmbark':result=orderEmbark(s,a,p.army,p.fleet,p.count??null);break;
    case 'fleetOrder':result=orderFleet(s,a,p.fleet,p.tile,p.order);break;
    case 'fleetMerge':result=mergeFleets(s,a,p.fleet,p.other);break;
    case 'reorganize':result=reorganizeArmy(s,a,p);break;
    case 'generalHire':result=hireGeneral(s,a,p.id);break;
    case 'generalAssign':result=assignGeneral(s,a,p.id,p.army,p.transfer===true);break;
    case 'generalDetach':result=detachGeneral(s,a,p.id,p.army||null,p.dismiss===true,p.confirmed===true);break;
    case 'generalOrder':result=approveGeneralOrder(s,a,p.id,p.order);break;
    case 'generalChat':result=recordGeneralConversation(s,a,p.id,p.message,p.response);break;
    case 'vassalCommand':result=issueVassalCommand(s,a,p.vassal,p.order);break;
    case 'vassalAccept':result=acceptVassalRequest(s,a,p.id);break;
    case 'endActivation':meta.ready[a]=true;result=ok();break;
    case 'councilOpen': {
      const council=councilForActor(s,a,p.councilId,true);
      if(!council)return fail('This council is unavailable.');
      council.read[a]=council.sequence;result=ok();break;
    }
    case 'councilRead': {
      const council=s.allianceCouncils?.find(x=>x.id===p.councilId&&x.participants.includes(a));
      if(!council)return fail('This council is unavailable.');
      council.read[a]=council.sequence;result=ok();break;
    }
    case 'councilChat': result=sendCouncilMessage(s,a,p.councilId,p.message,p.response,p.location);break;
    case 'councilBegin': result=beginCouncilMessage(s,a,p.councilId,p.message,p.location);break;
    case 'councilConsider': result=considerCouncilSpeaker(s,a,p.start,p.house);break;
    case 'councilCommit': result=commitCouncilSpeaker(s,a,p.start,p.house,p.response);break;
    case 'councilFinalize': result=finalizeCouncilMessage(s,a,p.start,{cancelled:p.cancelled===true});break;
    case 'councilRetry': result=retryCouncilSpeakers(s,a,p.start);break;
    case 'councilVoice': result=applyCouncilDispatch(s,a,p.dispatch,p.response)?ok():fail('The council dispatch changed.');break;
    case 'found':{
      // Work on a copy: any placement/AI failure leaves the authoritative state untouched.
      const next=structuredClone(s);result=foundCity(next,a,p.tile);
      if(result.ok)result=foundAIKingdoms(next);
      if(result.ok){
        Object.assign(s,next);
        if(s.phase==='playing'){
          initializeSequential(s,meta);meta.phase='planning';meta.turn=1;meta.ready={};meta.planningAt=now;
          meta.deadline=meta.options.timerSeconds?now+meta.options.timerSeconds*1000:0;
        }
      }
      break;
    }
    case 'operationCreate':result=createOperation(s,a,p);break;
    case 'operationAnswer':result=respondOperation(s,a,p.id,p.decision,p.member||a);break;
    case 'operationSupply':result=supplyOperation(s,a,p.id);break;
    case 'operationLeave':result=leaveOperation(s,a,p.id);break;
    case 'cooperationAnswer':result=respondCooperation(s,a,p.id,p.decision);break;
    case 'build':result=build(s,a,p.tile,p.building);break;
    case 'highway':result=buildHighway(s,a,p.from,p.to);break;
    case 'recruit':result=recruit(s,a,p.tile,p.unit);break;
    case 'order':result=orderArmy(s,a,p.army,p.tile,p.order);break;
    case 'structure':result=orderStructureAttack(s,a,p.army,p.tile,p.structure,p.mode);break;
    case 'split':result=splitArmy(s,a,p.army);break;
    case 'merge':result=mergeArmies(s,a,p.tile,'player',p.generalId);break;
    case 'formation':result=setFormation(s,a,p.army,p.formation);break;
    case 'tax':if(!['low','medium','high'].includes(p.policy))return fail('Invalid tax policy.');kingdom(s,a).tax=p.policy;result=ok();break;
    case 'recruitSpy':result=recruitSpy(s,a);break;
    case 'assignSpy':result=assignSpy(s,a,p.spy,p.host,p.mission);break;
    case 'ransom':result=paySpyRansom(s,a,p.spy);break;
    case 'captive':result=resolveCaptive(s,a,p.spy,p.action);break;
    case 'recruitAmbassador':result=recruitAmbassador(s,a);break;
    case 'assignAmbassador':result=assignAmbassador(s,a,p.envoy,p.host);break;
    case 'ambassadorIncident':result=ambassadorIncident(s,a,p.envoy,p.action,p.confirmed===true);break;
    case 'repair':result=repairPledge(s,a,p.pledge,p.choice);break;
    case 'deliver':result=deliverPledge(s,p.pledge,a);break;
    case 'read':if(!validTarget())return fail('Unknown ruler.');markRead(s,target,a);result=ok();break;
    case 'ratify':{
      if(!validTarget())return fail('Unknown ruler.');
      const i=validateIntent(p.intent);if(!i)return fail('Invalid terms.');
      result=commitDeal(s,target,i,a);
      if(result.ok){
        const offer=s.commerce.offers.find(o=>o.id===p.tradeId&&o.from===target&&(o.to||'ashen')===a);
        if(offer)offer.status='accepted';
        appendConversation(s,target,'council',`${describeIntent(i)} — ratified on turn ${s.turn}.`,{actorHouseId:a});
        announceCouncilAgreement(s,a,target,p.conversationId,i);
        court(s,a).offers[target]=[];
      }break;
    }
    case 'declineTrade':{
      const offer=s.commerce.offers.find(o=>o.id===p.id&&(o.to||'ashen')===a&&o.status==='pending');
      if(!offer)return fail('Offer no longer available.');offer.status='declined';result=ok();break;
    }
    case 'chat':{
      if(p.letterVersion!==undefined){
        const entry=validTarget()&&pendingLetter(s,a,target,p.letterVersion);
        const model=entry&&p.response?.source==='gemini'&&validateResponse(p.response);
        if(!model||p.message||p.proposal||model.intents.length||model.proposal||model.counterProposal||model.promiseDetected||
          !geminiRelationshipResponse(s,target,'',model,{actorHouseId:a,event:entry.dispatch}))return fail('The dispatch is no longer awaiting this reply.');
        deliverLetter(entry,model.reply);
        result=ok();break;
      }
      if(!validTarget()||typeof p.message!=='string'||!p.message.trim()||p.message.length>TEXT_LIMIT)return fail('Enter a message of up to 600 characters.');
      if(p.proposal&&(!validateIntent(p.proposal)||p.message!==describeIntent(validateIntent(p.proposal))))return fail('Submit the requested structured terms without a separate chat message.');
      const human=isHumanHouse(s,target),options={actorHouseId:a,proposal:p.proposal||null};
      const model=!human&&p.response?.source==='gemini'&&validateResponse(p.response);
      if(!human&&!model)return fail('A valid Gemini reply is required before this envoy can be delivered.');
      // The player's inquiry may create rule-backed offers before its reply is
      // validated. Stage the whole AI exchange so a rejected voice spends no
      // dispatch and cannot partially alter private court state.
      const chatState=human?s:structuredClone(s);
      const spent=consumeDiplomaticMessage(chatState,target,a,p.proposal||null,p.conversationId||privateConversation(target));if(!spent.ok)return spent;
      if(!p.proposal){expireFollowups(chatState,a,privateConversation(target));stageConversationProposal(chatState,a,p.message,{ruler:target});}
      appendConversation(chatState,target,'player',p.message,{actorHouseId:a,kind:p.proposal?'proposal':'',storyId:human?null:p.storyId});
      if(human){
        discussMarriage(s,target,p.message,a);
        appendConversation(s,a,'ruler',p.message,{actorHouseId:target,unread:true,kind:'human'});
        const prior=court(s,target).conversations[a]?.findLast(m=>m.role==='player'&&m.turn===s.turn);
        if(prior&&!prior.kind&&!prior.followupGranted&&grantFollowup(s,target,a,privateConversation(a),prior.text,{reply:p.message},{paid:true}))prior.followupGranted=true;
      }else{
        if(!p.proposal)applySpeech(chatState,target,p.message,a,p.storyId);
        else if(p.proposal.type==='MARRIAGE')continueMarriageReview(chatState,target,a);
        const response=geminiRelationshipResponse(chatState,target,p.message,model,options);
        if(!response)return fail('The Gemini reply conflicts with the current diplomacy facts. Retry Gemini.');
        // A model reply is untrusted dialogue/proposals. Rule checks run only on ratification.
        appendConversation(chatState,target,'ruler',response.reply,{actorHouseId:a,unread:true,source:'gemini',storyId:p.storyId});
        grantFollowup(chatState,a,target,p.conversationId||privateConversation(target),p.message,response,{paid:!p.proposal&&!spent.free,requestedIntent:response.proposal||response.intents[0]});
        acceptRulerMemories(chatState,target,response,a);
        const candidates=[p.proposal,...response.intents,response.proposal,response.counterProposal,response.promiseDetected].filter(Boolean);
        court(chatState,a).offers[target]=[...new Map(candidates.map(i=>[JSON.stringify(i),i])).values()].slice(0,4);
        Object.assign(s,chatState);
      }
      result=ok();break;
    }
    case 'humanProposal':{
      if(!validTarget()||!isHumanHouse(s,target))return fail('Select a human ruler.');
      const intent=validateIntent(p.intent);if(!intent||['WAR','BETRAY'].includes(intent.type))return fail('Declare war directly from the council.');
      s.humanProposals||=[];
      if(s.humanProposals.filter(o=>o.status==='pending'&&o.from===a).length>=10)return fail('Resolve outstanding proposals before sending more.');
      const spent=consumeDiplomaticMessage(s,target,a,intent,p.conversationId||privateConversation(target));if(!spent.ok)return spent;
      if(intent.type==='MARRIAGE')continueMarriageReview(s,target,a);
      s.humanProposals.push({id:c.id,from:a,to:target,intent,turn:s.turn,expires:s.turn+3,status:'pending',conversationId:typeof p.conversationId==='string'?p.conversationId:null});
      for(const [actor,other] of [[a,target],[target,a]])appendConversation(s,other,'council',`Proposal from ${kingdom(s,a).name}: ${describeIntent(intent)}. Awaiting ${kingdom(s,target).name}.`,{actorHouseId:actor,unread:actor===target,kind:'human-proposal'});
      result=ok();break;
    }
    case 'respondProposal':{
      const offer=(s.humanProposals||[]).find(o=>o.id===p.id&&o.to===a&&o.status==='pending'&&o.expires>=s.turn);
      if(!offer||!['accept','decline'].includes(p.decision))return fail('This proposal is no longer available.');
      if(p.decision==='accept'){
        result=commitDeal(s,a,offer.intent,offer.from,{consentingHuman:true});if(!result.ok)return result;
        announceCouncilAgreement(s,offer.from,a,offer.conversationId,offer.intent);
      }
      offer.status=p.decision==='accept'?'accepted':'declined';offer.resolvedTurn=s.turn;
      for(const [actor,other] of [[a,offer.from],[offer.from,a]])appendConversation(s,other,'council',`${describeIntent(offer.intent)} — ${offer.status}.`,{actorHouseId:actor,unread:true});
      result=ok();break;
    }
    case 'ready':return fail('This campaign uses sequential turns. Review your orders, then end your activation.');
    case 'takeover':try{requestTakeover(meta,c.uid,p.houseId,presence,now,p.permanent===true);result=ok();}catch(e){return fail(e.message);}break;
    default:return fail('Unknown order.');
  }
  if(result.ok){
    meta.sequences[`${c.uid}:${c.clientId}`]=c.sequence;
    // Immutable command receipts also prevent replay after an old session is pruned.
    const entries=Object.entries(meta.sequences);if(entries.length>48)delete meta.sequences[entries[0][0]];
  }
  return result;
}
