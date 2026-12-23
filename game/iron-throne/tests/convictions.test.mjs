import test from 'node:test';
import assert from 'node:assert/strict';
import { createGame } from './fixtures/legacy-game.mjs';
import { onlineGame, activateForTest } from './fixtures/online-game.mjs';
import { parseSave, kingdom, relation } from '../core.mjs';
import { applyGift, applySpeech, contact } from '../living.mjs';
import { evaluateDeal, makeContext } from '../diplomacy.mjs';
import { knowledgeView } from '../fog.mjs';
import { convictionView, stanceFor } from '../convictions.mjs';
import { splitCampaign, playerView, joinCampaign } from '../multiplayer-state.mjs';
import { applyCommand } from '../multiplayer-commands.mjs';
import { letterVersion } from '../letter-delivery.mjs';
import { court } from '../house-control.mjs';
import { initializeCast, castProfile } from '../cast.mjs';
import { sanitizeContext, councilSystemPrompt, systemPrompt } from '../worker/worker.mjs';

const actor='ashen',ruler='wintermere',other='thornwall';
const offer={type:'ALLIANCE',giveResource:'gold',giveAmount:38,duration:12};
const pitch='I sent you food. Let us form an alliance.';
const position=s=>stanceFor(s,ruler,actor,offer);

test('citing verified aid can turn a counter into acceptance without creating a treaty or stacking',()=>{
  const s=createGame();
  applyGift(s,actor,ruler,'food',30);
  assert.equal(evaluateDeal(s,ruler,offer).status,'counter');
  const treasury=structuredClone(kingdom(s,actor).resources);
  applySpeech(s,ruler,pitch);
  const v=evaluateDeal(s,ruler,offer);
  assert.equal(v.status,'accept');
  assert.match(v.factors[0],/supplies/);
  const first=position(s);
  assert.ok(first.weight>0);
  applySpeech(s,ruler,pitch);
  assert.deepEqual(position(s),first);
  assert.deepEqual(kingdom(s,actor).resources,treasury);
  assert.equal(s.treaties.length,0);
  assert.equal(stanceFor(s,ruler,actor,{type:'ACCESS'}),null);
  const loaded=parseSave(JSON.stringify(s));
  assert.deepEqual(position(loaded),first);
  loaded.turn++;
  applySpeech(loaded,ruler,pitch);
  assert.ok(position(loaded).weight<first.weight);
  assert.equal(position(loaded).turn,first.turn);
  assert.equal(makeContext(loaded,ruler,'Terms?').world.positions[0].leaning,'More receptive');
  loaded.turn+=4;
  assert.equal(position(loaded),null);
  assert.equal(evaluateDeal(loaded,ruler,offer).status,'counter');
});
test('unsupported claims, fresh opposition and unratified decisions stay separate',()=>{
  const s=createGame();
  applySpeech(s,ruler,pitch);
  assert.equal(position(s).weight,0);
  assert.equal(evaluateDeal(s,ruler,offer).status,'counter');
  const fair={...offer,giveAmount:46};
  assert.equal(evaluateDeal(s,ruler,fair).status,'accept');
  applySpeech(s,ruler,'I oppose this alliance.');
  assert.ok(position(s).weight<0);
  assert.equal(evaluateDeal(s,ruler,fair).status,'counter');
  assert.deepEqual(convictionView(s,other,actor),[]);
  assert.equal(relation(knowledgeView(s,other),ruler,actor).convictions,undefined);
  assert.deepEqual(makeContext(s,other,'Hello').world.positions,[]);
  assert.throws(()=>{relation(s,ruler,actor).convictions.ALLIANCE.reason='forged';parseSave(JSON.stringify(s));},/positions/);
});
test('war arguments name one target and never buy an illegal order',()=>{
  const s=createGame(),attack={type:'JOINT_WAR',targetId:other};
  applySpeech(s,ruler,'I oppose war against Thornwall. Hold the gate instead.');
  assert.ok(stanceFor(s,ruler,actor,attack).weight<0);
  assert.equal(stanceFor(s,ruler,actor,{...attack,targetId:'sunspire'}),null);
  applyGift(s,actor,ruler,'food',30);
  applySpeech(s,ruler,pitch);
  s.wars.push('ashen:wintermere');
  assert.equal(evaluateDeal(s,ruler,offer).status,'reject');
});
test('a saved cast drives both voices and foreign character identifiers are refused',()=>{
  const s=createGame();initializeCast(s,'changing');
  const ctx=makeContext(s,ruler,'What do you seek?');
  const id=ctx.world.characterId,profile=castProfile(ruler,id);
  assert.ok(sanitizeContext(ctx));
  assert.ok(systemPrompt(ruler,actor,id).includes(profile.voice));
  assert.ok(councilSystemPrompt([{id:ruler,characterId:id,ai:true}]).includes(profile.voice));
  ctx.world.characterId=s.cast.byHouse[other];
  assert.equal(sanitizeContext(ctx),null);
});
test('lobby narration replaces a single active report with no order, second dispatch, or replay',()=>{
  const {state:s,meta}=onlineGame(1);activateForTest(s,meta,actor);
  contact(s,ruler,'border','Our scouts observed movement at the border.',4,actor);
  const {canonical,world,privateByHouse}=splitCampaign(s);
  const view=playerView(world,privateByHouse[actor],actor);
  assert.equal(makeContext(view,ruler,'What happened?').history.some(m=>m.initiated),false);
  const entry=view.conversations[ruler].at(-1);
  const version=letterVersion(view,actor,ruler,entry);
  assert.ok(version);
  const host=joinCampaign(canonical,privateByHouse);
  const before=structuredClone(court(host,actor).messages);
  const cmd={id:'voice-new',clientId:'test-client',sequence:1,uid:'u0',actorHouseId:actor,turn:s.turn,
    epoch:meta.epoch,stateVersion:meta.stateVersion,activationId:meta.activationId,type:'chat',
    args:{targetHouseId:ruler,letterVersion:version,response:{source:'gemini',tone:'guarded',intents:[],reply:'My scouts saw movement. Is your march necessary?'}}};
  assert.equal(applyCommand(host,meta,{...cmd,args:{...cmd.args,letterVersion:version+'x'}}).ok,false);
  assert.equal(applyCommand(host,meta,{...cmd,args:{...cmd.args,proposal:offer}}).ok,false);
  assert.equal(applyCommand(host,meta,cmd).ok,true);
  assert.equal(applyCommand(host,meta,{...cmd,id:'replay',sequence:2}).ok,false);
  assert.deepEqual(court(host,actor).messages,before);
  assert.equal(makeContext(host,ruler,'What happened?').history.filter(m=>m.initiated).length,1);
});

test('a specific fulfilled pledge can be cited after a later breach, but a false amount cannot',()=>{
  const s=createGame();
  const oath={id:'aid1',debtor:actor,creditor:ruler,created:0,deadline:1,status:'fulfilled',held:0,
    intent:{type:'PROMISE',giveAmount:20,giveResource:'food'}};
  s.pledges.push(oath,{...oath,id:'aid2',status:'broken'});
  const letter='I kept my word. Would you consider an alliance?';
  applySpeech(s,ruler,letter);
  assert.ok(position(s).weight<0);
  s.turn++;
  applySpeech(s,ruler,letter,actor,'pledge:aid1');
  assert.ok(position(s).weight>0);
  const otherGame=createGame();
  applyGift(otherGame,actor,ruler,'food',15);
  applySpeech(otherGame,ruler,'I sent 100 food. Let us consider an alliance.');
  assert.equal(position(otherGame).weight,0);
});
