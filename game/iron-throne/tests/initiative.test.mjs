import test from 'node:test';
import assert from 'node:assert/strict';
import { createGame } from './fixtures/legacy-game.mjs';
import { onlineGame } from './fixtures/online-game.mjs';
import { kingdom, relation, parseSave } from '../core.mjs';
import { commitDeal, evaluateDeal } from '../diplomacy.mjs';
import { advanceCourtInitiatives } from '../initiative.mjs';
import { submitFormalProposal, resolveFormalResponse } from '../formal-proposals.mjs';
import { court } from '../house-control.mjs';
import { splitCampaign } from '../multiplayer-state.mjs';
import { updatePoliticalState } from '../living.mjs';
import { ownCouncil, appendCouncil } from '../council-state.mjs';
import { initiateCouncilDiscussions, councilFacts, allianceRenewalOutreach } from '../alliance-council.mjs';
import { initializeCast } from '../cast.mjs';
import { nextCouncilDispatch, applyCouncilDispatch, makeCouncilDispatchContext } from '../council-dispatch.mjs';

const actor='ashen', ruler='wintermere', tile='5,6';
const defend={type:'DEFEND',targetId:tile,duration:10};
function ally(s,id,expires=s.turn+16) {
  s.treaties.push({type:'alliance',parties:[actor,id],expires});
  Object.assign(relation(s,id,actor),{trust:85,opinion:95});
  relation(s,actor,id).trust=80;
}
function setup(){
  const s=createGame();
  s.turn=6;
  ally(s,ruler);
  return s;
}
const letters = s => Object.values(court(s,actor).conversations).flat().filter(m=>m.dispatch);

test('a route warning survives reload, bypasses routine limits and never decides the pledge',()=>{
  const s=setup();
  assert.equal(commitDeal(s,ruler,{...defend,duration:2}).ok,true);
  const p=structuredClone(s.pledges.at(-1));
  const routine=['thornwall','vesper','sunspire'].map((id,index)=>({actor,ruler:id,key:'alliance',cooldown:4,text:'Let us talk.',priority:index}));
  advanceCourtInitiatives(s,routine);
  const warning=letters(s).find(m=>m.kind.startsWith('march-warning-'));
  assert.equal(letters(s).length,3);
  assert.deepEqual(letters(s).map(m=>m.dispatch.speakerHouseId).sort(),['sunspire','vesper',ruler]);
  assert.equal(warning.storyId,`pledge:${p.id}`);
  assert.equal(warning.dispatch.storyId,warning.storyId);
  assert.equal(warning.dispatch.tile,tile);
  assert.match(warning.text,/turn 8/);
  const restored=parseSave(JSON.stringify(s));
  advanceCourtInitiatives(restored,routine);
  restored.turn++;
  advanceCourtInitiatives(restored);
  assert.deepEqual(restored.pledges.at(-1),p);
  assert.equal(letters(restored).length,3);
});

test('a reachable march, a released order and an operation never produce a private warning',()=>{
  const s=setup();
  assert.equal(commitDeal(s,ruler,defend).ok,true);
  const p=s.pledges.at(-1);
  p.deadline=s.turn+2;
  const army=s.armies.find(a=>a.owner===ruler),start=army.tile;
  army.tile=tile;
  advanceCourtInitiatives(s);
  army.tile=start;
  p.operationId='private';
  advanceCourtInitiatives(s);
  delete p.operationId;
  p.status='released';
  advanceCourtInitiatives(s);
  assert.deepEqual(letters(s),[]);
});

test('verified aid can earn an actionable defense proposal during war, with no automatic ratification',()=>{
  const s=setup();
  assert.equal(commitDeal(s,ruler,{type:'AID',giveAmount:20,giveResource:'food'}).ok,true);
  s.turn++;
  advanceCourtInitiatives(s);
  assert.equal(letters(s).length,0);
  s.wars.push('ashen:thornwall');
  const before=structuredClone(kingdom(s,ruler).resources);
  advanceCourtInitiatives(s);
  const offer=letters(s)[0];
  assert.match(offer.text,/20 food/);
  assert.match(offer.storyId,/^gift:/);
  assert.equal(offer.tile,tile);
  assert.equal(offer.proposal.type,'DEFEND');
  assert.equal(evaluateDeal(s,ruler,offer.proposal).status,'accept');
  assert.deepEqual(court(s,actor).offers[ruler],[offer.proposal]);
  assert.equal(s.pledges.length,0);
  assert.deepEqual(kingdom(s,ruler).resources,before);
  const restored=parseSave(JSON.stringify(s));
  restored.turn++;
  advanceCourtInitiatives(restored);
  assert.equal(letters(restored).length,1);
  assert.equal(commitDeal(restored,ruler,offer.proposal).ok,true);
  assert.equal(restored.pledges.at(-1).debtor,ruler);
  assert.equal(restored.pledges.at(-1).creditor,actor);
});

test('a formal defense request returns only when its verified refusal condition clears',()=>{
  const s=setup();
  const k=kingdom(s,ruler);
  k.resources.food=1;
  const {proposalId}=submitFormalProposal(s,actor,{direction:'request',requestedHouses:[ruler],intent:defend});
  assert.equal(resolveFormalResponse(s,actor,proposalId,ruler).ok,true);
  s.turn++;
  advanceCourtInitiatives(s);
  assert.deepEqual(letters(s),[]);
  k.resources.food=100;
  const expired=structuredClone(s);
  expired.turn+=4;
  advanceCourtInitiatives(expired);
  assert.deepEqual(letters(expired),[]);
  advanceCourtInitiatives(s);
  assert.equal(letters(s).length,1);
  assert.equal(letters(s)[0].kind,'reconsider-'+proposalId);
  assert.match(letters(s)[0].text,/stores/);
  assert.equal(letters(s)[0].proposal.targetId,tile);
  assert.equal(s.pledges.length,0);
});

test('old ambient prompts share the same cap and respect their own cooldowns',()=>{
  const s=createGame();
  for (const k of s.kingdoms.slice(1)) relation(s,k.id,actor).trust=60;
  const routine=updatePoliticalState(s,{deferRoutine:true});
  assert.ok(routine.length>=4);
  advanceCourtInitiatives(s,routine);
  assert.equal(letters(s).length,2);
  s.turn++;
  advanceCourtInitiatives(s,routine);
  assert.equal(letters(s).length,4);
  assert.equal(new Set(letters(s).map(m=>m.dispatch.speakerHouseId)).size,4);
});

test('simultaneous alliance renewals compete for the same two slots without renewing automatically',()=>{
  const s=setup(),routine=[];
  ally(s,'thornwall');
  ally(s,'sunspire');
  for (const t of s.treaties) {
    t.expires=s.turn;
    relation(s,t.parties[1],actor).reliability=80;
  }
  allianceRenewalOutreach(s,s.treaties,routine);
  assert.equal(routine.length,3);
  advanceCourtInitiatives(s,routine);
  assert.equal(letters(s).length,2);
  assert.ok(letters(s).every(m=>m.proposal.type==='ALLIANCE'));
  assert.ok(s.treaties.every(t=>t.expires===s.turn));
});

test('private warnings are sent only to the entitled human seat and AI never speaks for a substitute',()=>{
  const {state:s}=onlineGame(2);
  const target=s.armies.find(a=>a.owner===ruler).tile;
  const pending={type:'DEFEND',targetId:target,duration:2,giveResource:'gold',giveAmount:0};
  s.pledges.push({id:'pledge-991',debtor:'thornwall',creditor:ruler,deadline:s.turn+1,created:s.turn-1,status:'pending',held:0,intent:pending});
  s.controllers[actor].substitute=true;
  advanceCourtInitiatives(s,[{actor:ruler,ruler:actor,key:'alliance',text:'Substitute',priority:20}]);
  assert.deepEqual(Object.keys(court(s,ruler).conversations),['thornwall']);
  const {privateByHouse,world}=splitCampaign(s);
  const key='march-warning-pledge-991';
  assert.ok(JSON.stringify(privateByHouse[ruler]).includes(key));
  assert.ok(!JSON.stringify(privateByHouse[actor]).includes(key));
  assert.ok(!JSON.stringify(world).includes(key));
});

test('a hungry ally outranks an earlier routine speaker and unchanged evidence stays quiet',()=>{
  const s=setup();
  ally(s,'thornwall',s.turn+1);
  kingdom(s,ruler).resources.food=0;
  initializeCast(s,'changing');
  const c=ownCouncil(s,actor,true);
  initiateCouncilDiscussions(s);
  assert.equal(c.messages[0].speakerHouseId,ruler);
  assert.equal(c.messages[0].reason,'food');
  assert.equal(councilFacts(s,c).participants.find(p=>p.id===ruler).characterId,s.cast.byHouse[ruler]);
  const n=c.messages.length;
  initiateCouncilDiscussions(s);
  assert.equal(c.messages.length,n);
  s.treaties.find(t=>t.parties.includes('thornwall')).expires=s.turn+20;
  s.turn+=6;
  initiateCouncilDiscussions(s);
  assert.equal(c.messages.length,n);
});

test('council debates use only a shared objective and a single anchored answer',()=>{
  const s=setup();
  ally(s,'thornwall');
  const c=ownCouncil(s,actor,true);
  const op={id:'op-57',name:'North Road',status:'Preparing',targetTile:tile,objectiveType:'defend',attackStart:s.turn+1,
    participants:c.participants.map(house=>({house,role:'support',status:'accepted',rally:tile}))};
  s.cooperation.operations=[op];
  initiateCouncilDiscussions(s);
  assert.equal(c.messages[0].reason,'operation');
  assert.equal(c.messages[0].location.targetTile,tile);
  const dispatch=nextCouncilDispatch(s,actor);
  assert.equal(dispatch.entries.length,2);
  appendCouncil(s,c,ruler,'An unrelated discussion.',{source:'scripted'});
  const context=makeCouncilDispatchContext(s,c,actor,dispatch);
  assert.equal(context.world.locationProposal.targetTile,tile);
  op.status='Abandoned';
  assert.equal(applyCouncilDispatch(s,actor,dispatch,{source:'gemini',responses:dispatch.entries.map(e=>({speakerHouseId:e.speakerHouseId,message:'Late.'}))}),false);
});
