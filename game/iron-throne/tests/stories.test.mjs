import test from 'node:test';
import assert from 'node:assert/strict';
import { createGame } from './fixtures/legacy-game.mjs';
import { declareWar, parseSave, relation } from '../core.mjs';
import { appendConversation, changeRelation, contact, recordPoliticalMemory, recordTrade, updatePoliticalState } from '../living.mjs';
import { emotionalEvent } from '../emotions.mjs';
import { knowledgeView } from '../fog.mjs';
import { makeContext, verifyPledges } from '../diplomacy.mjs';
import { repairPledge } from '../reparations.mjs';
import { leaveOperation } from '../operations.mjs';
import { recordPledgeStory, storyById, storyHistory, storyMemories } from '../stories.mjs';

const A='ashen',B='wintermere',C='thornwall';
const reload=s=>parseSave(JSON.stringify(s));
function pledge(s,status='pending',amount=20){
  const p={id:`pledge-${s.nextId++}`,debtor:B,creditor:A,created:s.turn,deadline:s.turn+2,
    intent:{type:'PROMISE',giveAmount:amount,giveResource:'food',targetId:''},
    status,delivered:status==='fulfilled',held:0,breached:false};
  s.pledges.push(p);
  return p;
}

test('both parties recall original terms after save, eight newer deals and more than a window of chat',()=>{
  const s=createGame(),original=pledge(s);
  s.turn=original.deadline;
  original.status='broken';
  const id=recordPledgeStory(s,original);
  for(let i=0;i<8;i++){
    s.turn++;
    recordPledgeStory(s,pledge(s,'fulfilled',32+i));
  }
  for(let i=0;i<60;i++)appendConversation(s,B,'player','Beautiful weather today.');
  const loaded=reload(s);
  for(const [viewer,other] of [[A,B],[B,A]]){
    const byQuestion=storyMemories(loaded,viewer,other,{message:'What became of those 20 food?'});
    assert.match(byQuestion[0],/Wintermere promised House Ashen.*20 food by turn 3.*broken on turn 3/);
    const byId=storyMemories(loaded,viewer,other,{storyId:id});
    assert.ok(byId.length<=5);
    assert.match(byId[0],/20 food by turn 3.*broken/);
    assert.equal(storyHistory(loaded,viewer,other).filter(e=>e.id===id).length,1);
  }
  assert.equal(storyById(loaded,C,B,id),null);
});

test('a repaired oath keeps the breach, cause and original ID and never presents forgiveness as payment',()=>{
  const s=createGame(),p=pledge(s,'broken');
  s.turn=3;
  const id=recordPledgeStory(s,p);
  s.turn=5;
  p.repair={status:'agreed',paid:12,deadline:7,turn:5};
  recordPledgeStory(s,p);
  assert.match(storyById(s,A,B,id).text,/broken on turn 3.*12 food paid.*8 due by turn 7/);
  for(const [status,paid,pattern] of [['failed',12,/8 outstanding/],['forgiven',12,/8 excused/],['settled',20,/20 food paid/]]){
    s.turn=7;
    Object.assign(p.repair,{status,paid,turn:7});
    recordPledgeStory(s,p);
    const row=storyById(s,A,B,id);
    assert.match(row.text,pattern);
    assert.equal(row.status,'broken');
    assert.equal(row.open,status==='failed');
    assert.equal(storyHistory(s,A,B).length,1);
  }
  s.pledges.length=0;
  assert.match(storyById(s,B,A,id).text,/broken on turn 3.*settled.*20 food paid/);
});

test('old saves derive open and released oaths from the ledger without inventing a resolution date',()=>{
  const s=createGame(),p=pledge(s);
  p.intent.type='GUARANTEE';p.intent.targetId=C;p.conditionHouseId=C;p.triggered=false;
  delete s.stories;
  const old=reload(s),id=`pledge:${p.id}`;
  assert.match(storyById(old,B,A,id).text,/Thornwall.*not called.*pending/);
  old.pledges[0].status='released';
  assert.match(storyById(old,B,A,id).text,/never called.*released\./);
  assert.doesNotMatch(storyById(old,B,A,id).text,/broken|released on turn/);
});

test('a commander cancelling a campaign releases a partner’s unfinished task without a breach',()=>{
  const s=createGame(),p=pledge(s);
  p.operationId='operation-12';
  p.operationTask='supply';
  s.cooperation.operations.push({id:p.operationId,owner:A,status:'Preparing',
    participants:[A,B].map(house=>({house,status:'accepted'}))});
  s.turn++;
  assert.ok(leaveOperation(s,A,p.operationId).ok);
  s.pledges.length=0;
  const row=storyById(s,B,A,`pledge:${p.id}`);
  assert.equal(row.status,'released');
  assert.match(row.text,/released on turn 2/);
});

test('a live split settlement keeps distinct dates after the breach leaves the book and survives reload',()=>{
  const s=createGame(),p=pledge(s),id=`pledge:${p.id}`;
  s.turn=p.deadline;
  verifyPledges(s);
  assert.equal(p.status,'broken');
  for(let i=0;i<20;i++){
    s.turn++;
    recordPledgeStory(s,pledge(s,'broken',35+i));
  }
  assert.ok(!s.stories.pairs['ashen:wintermere'].events.some(e=>e.id===id));
  const v=knowledgeView(s,A);
  assert.ok(v.pledges[0].repairOptions.some(o=>o.choice==='split'));
  assert.equal(knowledgeView(s,B).pledges[0].repairOptions,undefined);
  assert.ok(repairPledge(s,A,p.id,'split').ok);
  const saved=reload(s);
  saved.turn+=2;
  verifyPledges(saved);
  const loaded=reload(saved);
  const row=storyById(loaded,B,A,id);
  assert.match(row.text,/broken on turn 3.*Turn 23: 12 food arrived.*8 due by turn 25.*Turn 25: repair settled.*20 food paid/);
  for(const opts of [{storyId:id},{event:{storyId:id,kind:'oath',text:'A settlement was recorded.'}}]){
    const ctx=makeContext(loaded,B,'What happened?',opts);
    assert.match(ctx.memories[0],/broken on turn 3.*20 food paid/);
    assert.ok(ctx.world.pledges.some(row=>row.id===p.id));
  }
});

test('a shared rescue survives lower stakes incidents while the book and archive stay bounded',()=>{
  const s=createGame(),before=s.nextId;
  emotionalEvent(s,B,A,'rescue',{text:'Broke the enemy army threatening our capital, Frostwatch.'});
  const rescue=storyHistory(s,A,B)[0];
  for(let i=0;i<40;i++){
    s.turn++;
    recordPoliticalMemory(s,B,A,'agreement',`Agreement ${i}.`);
  }
  const {events,summary}=s.stories.pairs['ashen:wintermere'];
  assert.equal(events.length,11);
  assert.ok(summary.id&&summary.text&&!summary.views);
  assert.equal(s.nextId,before);
  const loaded=reload(s);
  assert.equal(storyHistory(loaded,B,A).length,12);
  assert.match(storyMemories(loaded,A,B,{storyId:rescue.id})[0],/rescued.*Frostwatch/);
  assert.match(storyMemories(loaded,B,A,{storyId:rescue.id})[0],/gratitude 45 then/);
  assert.doesNotMatch(storyMemories(loaded,A,B,{storyId:rescue.id})[0],/gratitude 45 then/);
  assert.equal(storyById(loaded,B,A,rescue.id).tile,'17,4');
});

test('private views retain directional standing, filter third parties and cannot mutate the simulation',()=>{
  const s=createGame();
  changeRelation(s,B,A,{trust:17},'Relief received.');
  recordPoliticalMemory(s,B,A,'relief','A shipment of grain arrived.');
  recordPoliticalMemory(s,B,C,'relief','Private shipment.');
  recordPoliticalMemory(s,B,A,'espionage','Secret plans.');
  recordPoliticalMemory(s,B,A,'interpretation','Alleged treachery.');
  appendConversation(s,B,'player','You owe me all your gold.');
  relation(s,B,C).convictions=['unrelated'];
  const x=storyHistory(s,A,B)[0],y=storyHistory(s,B,A)[0];
  assert.equal(x.id,y.id);
  assert.equal(x.standing.trust,15);
  assert.equal(y.standing.trust,32);
  x.parties[0]=C;
  const v=knowledgeView(s,A);
  assert.deepEqual(Object.keys(v.stories.pairs),['ashen:wintermere']);
  assert.deepEqual(Object.keys(v.stories.pairs['ashen:wintermere'].events[0].views),[A]);
  assert.equal(relation(v,B,C).convictions,undefined);
  assert.doesNotMatch(JSON.stringify(v.stories),/Private shipment|Secret plans|Alleged treachery|owe me/);
  assert.equal(storyById(v,B,C,storyHistory(s,B,C)[0].id),null);
  assert.equal(storyHistory(v,B,A)[0].standing,undefined);
  v.stories.pairs['ashen:wintermere'].events[0].text='changed';
  assert.equal(storyById(s,A,B,x.id).text,y.text);
  assert.deepEqual(knowledgeView(s,'public').stories.pairs,{});
});

test('only direct participants can pin a war, and mentioning it never reapplies the penalty',()=>{
  const s=createGame();
  declareWar(s,A,B);
  const id=storyHistory(s,B,A).find(e=>e.kind==='war').id;
  const trust=relation(s,B,A).trust;
  assert.equal(id,`war:${s.diplomacy.warHistory.at(-1).id}`);
  contact(s,B,'war-note','Let us discuss the war.',1,A,id);
  const m=s.conversations[B].at(-1);
  assert.equal(m.storyId,id);
  assert.equal(m.dispatch.storyId,id);
  assert.equal(appendConversation(s,C,'player','Can you see it?',{storyId:id}).storyId,undefined);
  assert.equal(relation(s,B,A).trust,trust);
});

test('war aid reaches only its recipient, never the named enemy',()=>{
  const s=createGame();
  recordTrade(s,A,B,'food',15,'war-aid');
  recordPoliticalMemory(s,A,C,'war-aid','We supplied Wintermere against Thornwall.');
  assert.match(storyHistory(s,A,B)[0].text,/15 food/);
  assert.deepEqual(storyHistory(s,A,C),[]);
});

test('save validation rejects a forged audience, extra private facts and impossible standing',()=>{
  const s=createGame();
  recordPoliticalMemory(s,A,B,'relief','Food arrived.');
  for(const corrupt of [e=>e.parties[0]=C,e=>e.views[A].trust=101,e=>e.views[C]=e.views[A],e=>e.secret='foreign',e=>e.turn=99]){
    const copy=structuredClone(s);
    corrupt(copy.stories.pairs['ashen:wintermere'].events[0]);
    assert.throws(()=>reload(copy),/Damaged court story/);
  }
});

test('political updates can defer routine contact without spending a cooldown or delivering it',()=>{
  const s=createGame();
  relation(s,B,A).trust=65;
  const candidates=updatePoliticalState(s,{deferRoutine:true});
  const offer=candidates.find(c=>c.key==='alliance'&&c.ruler===B&&c.actor===A);
  assert.equal(offer.priority,20);
  assert.equal(relation(s,B,A).contacts.alliance,undefined);
});
