import {test} from 'node:test';
import assert from 'node:assert/strict';
import {activate,shortage,ruler,debtor,supplier} from './fixtures/pact.mjs';
import {createGame} from '../core.mjs';
import {foundCity,foundAIKingdoms,planFoundings} from '../founding.mjs';
import {makeContext} from '../diplomacy.mjs';
import {knowledgeView} from '../fog.mjs';
import {planningView} from '../ai-knowledge.mjs';
import {recoverLetter} from '../intercepts.mjs';
import {courtBusiness} from '../court-business.mjs';
import {ratifyFormalProposal,resolveFormalResponse,stageConversationProposal} from '../formal-proposals.mjs';
import {callGemini,sanitizeContext} from '../worker/worker.mjs';

function exchange(){
  const s=shortage();
  for(let i=0;i<4;i++){activate(s);activate(s,supplier);s.turn++;}
  return s;
}

test('a bilateral warning reaches the real worker serializer without any third-party bargain',async()=>{
  const s=exchange(),raw=makeContext(s,ruler,'How much grain have you asked for?');
  const context=sanitizeContext(raw);
  assert(context?.world?.courtBusiness);
  assert.equal(context.world.courtBusiness.relief.remaining,40);
  assert.equal(context.world.courtBusiness.relief.warningIssued,14);
  const original=JSON.stringify(s);
  let requests=0;
  await callGemini(context,{GEMINI_API_KEY:'test'},async(_url,init)=>{
    requests++;
    const prompt=JSON.parse(init.body).contents[0].parts[0].text;
    assert(!/break with|march on Westmere|must still suffice|folio-|schemes|proposed supplier/.test(prompt));
    assert.equal(JSON.parse(prompt).world.courtBusiness.relief.from,ruler);
    return Response.json({candidates:[{finishReason:'STOP',content:{parts:[{text:JSON.stringify({
      reply:'Forty measures of grain would answer our plea.',tone:'neutral',intents:[]})}]}}]});
  });
  assert.equal(requests,1);assert.equal(JSON.stringify(s),original);
  assert.equal(makeContext(s,supplier,'How are the crops?').world.courtBusiness,undefined);
  const publicView=knowledgeView(s,'public');
  assert.equal(publicView.cooperation.petitions,undefined);
  assert.equal(publicView.conversations[ruler],undefined);
  assert.equal(planningView(s,'redharbor').cooperation.petitions,undefined);
});

test('only an exact quotation sent in this exchange is supplied, without the carrier or a later answer',()=>{
  const s=exchange(),letter=s.cooperation.mail.threads.at(-1).messages[0];
  recoverLetter(s,debtor,ruler,letter);
  assert.equal(makeContext(s,ruler,'Are you looking for grain?').world.courtBusiness.quotation,undefined);
  const reply=makeContext(s,ruler,'What does this mean? '+letter.text);
  assert.equal(reply.world.courtBusiness.quotation.kind,'offer');
  assert.equal(reply.world.courtBusiness.quotation.turn,letter.turn);
  assert(!/must still suffice|spy-|folio-|release 40 food/.test(JSON.stringify(reply)));
  assert.equal(courtBusiness(s,debtor,ruler,letter.text),null);
});
test('a private draft stays out of context and a sent proposal is pending until answered',()=>{
  const s=shortage();
  const x=stageConversationProposal(s,debtor,'I can send you 40 food.',{ruler});
  assert(x?.ok,x?.error);
  const draft=s.cooperation.formalProposals.find(p=>p.id===x.proposalId);
  assert(draft&&!draft.approved&&draft.intent.giveAmount===40);
  assert.equal(makeContext(s,ruler,'How are the crops?').world.courtBusiness,undefined);
  assert(ratifyFormalProposal(s,debtor,x.proposalId).ok);
  assert.equal(makeContext(s,ruler,'Have you read my letter?').world.courtBusiness.lastProposal.reply,'waiting');
  assert(resolveFormalResponse(s,debtor,x.proposalId,ruler).ok);
  const context=sanitizeContext(makeContext(s,ruler,'Did the wagons arrive?'));
  const item=context.world.courtBusiness.lastProposal;
  assert.equal(item.kind,'AID');assert.equal(item.reply,'accepted');assert.equal(item.direction,'offer');
  assert.equal(item.from,debtor);
  assert.equal(makeContext(s,supplier,'Did the wagons arrive?').world.courtBusiness,undefined);
});

test('a large realm still fits the established Gemini payload and worker limits',()=>{
  const s=createGame(8147,'heartlands',12);
  assert(foundCity(s,debtor,planFoundings(s)[0].capital).ok&&foundAIKingdoms(s).ok);
  for(const k of s.kingdoms.slice(1)){
    const message='When should we discuss terms?';
    const request=makeContext(s,k.id,message);
    assert(sanitizeContext(request),k.id);
    assert(JSON.stringify(request.world).length<=13950);
    assert(Buffer.byteLength(JSON.stringify(request))<=22000);
  }
});
