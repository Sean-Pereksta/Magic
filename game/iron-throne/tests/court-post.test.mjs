import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createGame} from './fixtures/legacy-game.mjs';
import {onlineGame} from './fixtures/online-game.mjs';
import {planningView} from '../ai-knowledge.mjs';
import {assignSpy, captureSpy, detectionRisk, gatherIntelligence, recruitSpy, resolveEspionage} from '../espionage.mjs';
import {kingdom, parseSave, relation, settlements, treaty} from '../core.mjs';
import {splitCampaign, joinCampaign, playerView} from '../multiplayer-state.mjs';
import {beginThread, latest, ordinaryLetters, trimPost, validatePost, writeLetter} from '../court-post.mjs';
import {recoverMail, recoveredThreads, followCourier, noteQuote, courierExposure, recoverLetter} from '../intercepts.mjs';
import {proposeCooperation, respondCooperation} from '../strategic-diplomacy.mjs';
import {applySpeech} from '../living.mjs';
import {stageConversationProposal} from '../formal-proposals.mjs';
import {witnessApproach,prepareCourtInquiry,intelligenceReply,evaluateIntelligenceSale,commitIntelligenceSale} from '../court-intelligence.mjs';

const player='ashen',host='wintermere',other='thornwall';
function prepare(s=createGame(187),court=host,network=85){
  const base=settlements(s,player)[0];
  base.intelligenceOffice=true;base.levels.intelligenceOffice=3;
  kingdom(s,player).resources.gold=450;kingdom(s,player).commands=4;
  const id=recruitSpy(s,player).spyId;
  assert.ok(assignSpy(s,player,id,court,'diplomacy').ok);
  const a=s.intelligence.agents.find(a=>a.id===id);
  Object.assign(a,{status:'Embedded',network,arrivalTurn:null});s.turn=12;
  return {s,a};
}
const first=s=>recoveredThreads(s,player)[0];
const roundtrip=s=>parseSave(JSON.stringify(s));

test('a spy intercepts a pending proposal without an operation and never learns a missed acceptance',()=>{
  const {s,a}=prepare();
  const p=proposeCooperation(s,host,other,'alliance',{target:player});
  assert.ok(p);assert.equal(p.planId,null);
  const t=s.cooperation.mail.threads[0],opening=structuredClone(latest(t));
  assert.deepEqual(s.cooperation.operations,[]);
  gatherIntelligence(s,a);
  assert.equal(first(s).last.text,opening.text);
  assert.equal(first(s).last.terms,undefined);
  assert.equal(treaty(s,host,other,'alliance'),undefined);
  s.turn++;assert.ok(respondCooperation(s,other,p.id,'counter').ok);
  s.turn++;assert.ok(respondCooperation(s,host,p.id,'accept').ok);
  assert.equal(treaty(s,host,other,'alliance').expires,s.turn+6);
  assert.deepEqual(t.messages[0],opening);
  assert.deepEqual(t.messages.map(m=>[m.intent,m.version,m.terms.duration]),[['offer',1,12],['counter',2,6],['accepted',2,6]]);
  assert.equal(t.messages[2].parent,t.messages[1].id);
  recoverMail(s,a);assert.equal(first(s).last.intent,'offer');
  assert.equal(first(roundtrip(s)).last.intent,'offer');
  s.turn++;gatherIntelligence(s,a);
  assert.equal(first(s).messages.length,3);
  assert.equal(first(s).assessment,'Acceptance intercepted.');
  s.turn+=22;trimPost(s);assert.equal(s.cooperation.mail.threads.length,0);
  const copy=first(roundtrip(s));
  assert.equal(copy.stale,true);assert.equal(copy.messages[0].text,opening.text);
});

test('a smaller network sees only the last refusal. A later find fills the gap without changing the conclusion',()=>{
  const {s,a}=prepare(undefined,host,45);
  const p=proposeCooperation(s,host,other,'alliance');
  s.turn++;respondCooperation(s,other,p.id,'decline');
  gatherIntelligence(s,a);
  assert.equal(first(s).messages.length,1);
  assert.equal(first(s).missing,true);assert.equal(first(s).assessment,'Terms refused.');
  s.turn+=3;gatherIntelligence(s,a);
  assert.equal(first(s).missing,false);assert.equal(first(s).assessment,'Terms refused.');
  assert.deepEqual(s.wars,[]);
});

test('following and quoting each raise exposure for only the next eligible investigation',()=>{
  const {s,a}=prepare();
  const t=beginThread(s,host,other,'rescue','request','I want you to attack Solstice within ten turns.');
  gatherIntelligence(s,a);
  assert.equal(followCourier(s,other,a.id,t.id).ok,false);
  assert.equal(followCourier(s,player,a.id,'folio-999').ok,false);
  assert.equal(followCourier(s,player,a.id,t.id).ok,true);
  noteQuote(s,player,other,latest(t).text);
  noteQuote(s,player,host,'Is there any news of the agreement?');
  assert.equal(a.quotedSource,undefined);
  const quoted='I have read these words. “'+latest(t).text+'” What was agreed?';
  applySpeech(s,host,quoted,player);
  assert.equal(stageConversationProposal(s,player,quoted,{ruler:host}),null);
  assert.equal(a.quotedSource,true);assert.equal(courierExposure(s,a),0);
  s.turn+=2;assert.equal(courierExposure(s,a),0);
  writeLetter(s,t,other,'refused','We will have no part of it.',{close:true});
  beginThread(s,host,'sunspire','rescue','distractor','House Ashen concerns us.');
  s.turn++;
  assert.equal(courierExposure(s,a),.13);
  assert.ok(Math.abs(detectionRisk(s,a)-detectionRisk(s,{...a,quotedSource:false,followThread:null})-.13)<1e-8);
  assert.equal(roundtrip(s).intelligence.agents[0].followThread,t.id);
  gatherIntelligence(s,a);
  assert.equal(a.quotedSource,undefined);assert.equal(a.followThread,undefined);
  assert.equal(first(s).last.intent,'refused');
  noteQuote(s,player,host,quoted);assert.equal(a.quotedSource,undefined);
  assert.equal(followCourier(s,player,a.id,t.id).ok,true);
  captureSpy(s,a);
  assert.equal(a.followThread,undefined);
  assert.equal(followCourier(s,player,a.id,t.id).ok,false);
  assert.equal(first(roundtrip(s)).last.intent,'refused');
});

test('a failed search consumes the pursuit and capture withholds a new letter',()=>{
  const {s,a}=prepare();
  const t=beginThread(s,host,other,'rescue','appeal','Has the grain arrived?');
  gatherIntelligence(s,a);s.turn+=3;
  writeLetter(s,t,other,'withdrawn','Call the ships home.',{close:true});
  followCourier(s,player,a.id,t.id);a.network=40;a.skill=10;
  resolveEspionage(s,{roll:()=>.999});
  assert.equal(a.followThread,undefined);assert.equal(first(s).last.intent,'offer');
  followCourier(s,player,a.id,t.id);
  s.turn++;resolveEspionage(s,{roll:()=>0});
  assert.equal(a.status,'Captured');assert.equal(a.followThread,undefined);
  assert.equal(first(s).last.intent,'offer');
});

test('private human chat and other Houses’ mail never enter public, remote or planning views',()=>{
  const {state:s}=onlineGame(2);
  const [one,two]=s.kingdoms.filter(k=>s.controllers[k.id].kind==='human').map(k=>k.id);
  const [left,right]=s.kingdoms.filter(k=>s.controllers[k.id].kind==='ai').map(k=>k.id);
  assert.equal(one,player);const {a}=prepare(s,left);
  assert.equal(beginThread(s,one,right,'business','test','Private chat'),null);
  const t=beginThread(s,left,right,'rescue','appeal','The silver hawk returns at dusk.');
  gatherIntelligence(s,a);followCourier(s,player,a.id,t.id);
  s.turn++;writeLetter(s,t,right,'refused','The gate stays shut.',{close:true});
  const {canonical,world,privateByHouse}=splitCampaign(s);
  for(const v of [world,privateByHouse[two],planningView(s,right),planningView(s,two)]){
    const json=JSON.stringify(v);assert.doesNotMatch(json,/silver hawk|gate stays shut|folio-/);
  }
  const v=playerView(world,privateByHouse[one],one);
  assert.equal(v.cooperation.mail,undefined);
  assert.equal(first(v).last.text,t.messages[0].text);
  assert.doesNotMatch(JSON.stringify(v),/gate stays shut/);
  assert.equal(followCourier(v,one,a.id,t.id).ok,false);
  assert.deepEqual(joinCampaign(canonical,privateByHouse).cooperation.mail,s.cooperation.mail);
});

test('first-hand offers are one source, never two purchases or an automatic penalty for the recipient',()=>{
  for(const spyFirst of [false,true]){
    const {s,a}=prepare();
    kingdom(s,host).greed=.95;Object.assign(relation(s,host,player),{trust:15,opinion:5});
    const t=beginThread(s,other,host,'rescue','request','Give us grain if we march against House Ashen.');
    const attitude=structuredClone(relation(s,player,host));
    witnessApproach(s,latest(t),player);witnessApproach(s,latest(t),player);
    assert.equal(s.courtIntelligence.facts.length,1);
    const ask='Who is plotting against us?';
    prepareCourtInquiry(s,host,ask,player);
    const offer=intelligenceReply(s,host,ask,player).intents[0];
    assert.ok(offer);const gold=kingdom(s,player).resources.gold;
    if(spyFirst){
      gatherIntelligence(s,a);
      assert.match(evaluateIntelligenceSale(s,host,offer,player).reason,/already/);
      prepareCourtInquiry(s,host,ask,player);
      assert.equal(intelligenceReply(s,host,ask,player).intents.length,0);
      assert.equal(kingdom(s,player).resources.gold,gold);
    }else{
      assert.equal(commitIntelligenceSale(s,host,offer,player).ok,true);
      gatherIntelligence(s,a);
      assert.equal(kingdom(s,player).resources.gold,gold-offer.giveAmount);
    }
    assert.equal(first(s).messages.length,1);
    assert.equal(first(s).last.text,latest(t).text);
    assert.equal(commitIntelligenceSale(s,host,offer,player).ok,false);
    assert.equal(first(roundtrip(s)).last.text,latest(t).text);
    assert.deepEqual(relation(s,player,host),attitude);
    assert.deepEqual(s.wars,[]);assert.deepEqual(s.treaties,[]);
  }
});

test('one ordinary exchange is independent of a real lead and never carries an unobserved map position',()=>{
  const {s,a}=prepare();
  const gossip=beginThread(s,host,other,'social','bees','The bees are out.',{intent:'note'});
  const unseen=Object.keys(s.tiles).find(id=>!s.fog.houses[player]?.tiles?.[id]&&!s.tiles[id].owner);
  const secret=beginThread(s,host,'sunspire','rescue','request','Who will supply our army?',{place:unseen});
  gatherIntelligence(s,a);
  assert.ok(unseen);
  assert.equal(s.intelligence.letters.length,2);
  assert.equal(first(s).id,secret.id);
  assert.equal(first(s).last.place,null);
  assert.equal(followCourier(s,player,a.id,gossip.id).ok,false);
  assert.equal(recoverLetter(s,player,other,latest(gossip),{casual:true}),false);
  assert.equal(roundtrip(s).intelligence.letters.length,2);
});

test('tampered archives fail validation and older saves initialize empty records',()=>{
  const {s,a}=prepare();
  const t=beginThread(s,host,other,'rescue','request','Who goes there?');
  gatherIntelligence(s,a);
  for(const corrupt of [
    x=>x.intelligence.letters[0].text='Another message',
    x=>x.intelligence.letters[0].id=t.id+'.9',
    x=>x.intelligence.letters[0].seen=s.turn+1,
    x=>x.cooperation.mail.threads[0].messages[0].parent='unknown',
    x=>x.cooperation.mail.threads[0].version=2,
    x=>x.cooperation.mail.threads[0].messages[0].place='missing'
  ]){
    const x=structuredClone(s);corrupt(x);assert.throws(()=>roundtrip(x));
  }
  delete s.intelligence.letters;delete s.cooperation.mail;
  const x=roundtrip(s);assert.deepEqual(x.intelligence.letters,[]);assert.deepEqual(x.cooperation.mail.threads,[]);
});

test('routine court life is deterministic and bounded, skips war and spends no game randomness',()=>{
  const s=createGame(567),others=s.kingdoms.slice(1).map(k=>k.id);
  s.wars.push([host,other].sort().join(':'));
  const rng=s.rng,economy=structuredClone(s.kingdoms),known=new Map(),topics=new Map();
  for(s.turn=1;s.turn<=100;s.turn++){
    for(const h of others)ordinaryLetters(s,h,others);
    const fresh=s.cooperation.mail.threads.filter(t=>t.created===s.turn);
    assert.ok(fresh.length<=2);assert.equal(new Set(fresh.map(t=>t.from)).size,fresh.length);
    for(const t of fresh){
      const key=[t.from,t.to].sort().join(':');
      assert.ok(!s.wars.includes(key));
      assert.ok(s.turn-(known.get(key)||-100)>=8);known.set(key,s.turn);
      for(const id of [t.from,t.to]){
        const topic=id+':'+t.cause;
        assert.ok(s.turn-(topics.get(topic)||-100)>=20);topics.set(topic,s.turn);
      }
    }
    validatePost(s);
  }
  assert.ok(known.size>4);
  assert.deepEqual(s.kingdoms,economy);assert.equal(s.rng,rng);
});
