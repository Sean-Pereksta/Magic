import {test} from 'node:test';
import assert from 'node:assert/strict';
import { activate, shortage, ruler, debtor, supplier } from './fixtures/pact.mjs';
import { atWar, kingdom, parseSave, relation, treaty } from '../core.mjs';
import { trimPost, validatePost } from '../court-post.mjs';
import { advancePactPolitics } from '../pact-politics.mjs';
import { grievance, weighPact } from '../pact-judgment.mjs';
import { runStrategyTurn } from '../strategy.mjs';
import { planningView } from '../ai-knowledge.mjs';
import { knowledgeView } from '../fog.mjs';
import { courtBrief } from '../court-brief.mjs';
import { commitDeal, validateIntent } from '../diplomacy.mjs';
import { recoverLetter, recoveredThreads } from '../intercepts.mjs';

const scheme=s=>s.cooperation.mail.schemes.at(-1);
const thread=s=>s.cooperation.mail.threads.find(t=>t.id===scheme(s).thread);
function play(s,turns){
  for(let i=0;i<turns;i++){
    activate(s);activate(s,supplier);
    validatePost(s);s.turn++;
  }
}
const aid=(amount=40)=>({type:'AID',giveResource:'food',giveAmount:amount,duration:2});
const save=s=>parseSave(JSON.stringify(s));
test('a weak garrison and bad relations never substitute for independent evidence',()=>{
  for(const pledges of [[],[90],[10,80],[29,29]]){
    const s=shortage({pledges});
    play(s,8);
    assert.equal(scheme(s),undefined);
    assert(!atWar(s,ruler,debtor));
  }
  for(const change of [
    p=>p.repairOf='pledge-1',
    p=>p.repair={status:'agreed'},
    p=>p.repair={status:'settled'},
    p=>p.resolvedTurn=13,
    p=>p.creditor=supplier,
    p=>p.intent.giveResource='gold'
  ]){
    const s=shortage();change(s.pledges[0]);
    assert.equal(grievance(planningView(s,ruler),ruler,debtor),null);
  }
});
test('a failed defense must coincide with actual losses at the promised location',()=>{
  const s=shortage({pledges:[50]}),p=s.pledges[0];
  Object.assign(p.intent,{type:'PLEDGE_DEFEND',targetId:'20,24'});
  assert.equal(grievance(planningView(s,ruler),ruler,debtor),null);
  s.militaryEvents.push({id:31,turn:s.turn-1,tile:'20,24',attacker:supplier,defender:ruler,winner:supplier,action:'battle'});
  assert.deepEqual(grievance(planningView(s,ruler),ruler,debtor).ids,[p.id]);
});
test('an honorable ally, a well supplied ally or an ally with other obligations chooses peace',()=>{
  for(const change of [
    s=>kingdom(s,ruler).honor=.96,
    s=>kingdom(s,ruler).resources.food=70,
    s=>s.treaties[0].expires=s.turn+4,
    s=>s.treaties.push({...s.treaties[0],type:'non-aggression'}),
    s=>s.treaties.push({...s.treaties[0],type:'vassalage'}),
    s=>s.pledges.push({...s.pledges[0],debtor:ruler,creditor:supplier,status:'pending',intent:{type:'PLEDGE_ATTACK'}}),
    s=>s.armies.find(a=>a.owner===ruler).morale=.35,
    s=>Object.assign(relation(s,ruler,debtor),{dependency:80,trust:45}),
    s=>Object.assign(s.armies[0],{tile:'21,24',units:{spearman:150}}),
  ]){
    const s=shortage();change(s);play(s,6);
    assert(!scheme(s),String(change));assert(!atWar(s,ruler,debtor));
  }
});
test('a ruler cannot infer an unobserved target or an unseen relief column',()=>{
  const s=shortage(),v=planningView(s,ruler);
  const before=weighPact(v,ruler,debtor,v.treaties[0]);
  assert(before);s.armies[0].units.levy=900;
  assert.deepEqual(weighPact(planningView(s,ruler),ruler,debtor,v.treaties[0]),before);
  v.tiles[before.tile].fog='memory';
  assert.equal(weighPact(v,ruler,debtor,v.treaties[0]),null);
  advancePactPolitics(s,ruler,{view:v});
  assert(!scheme(s));assert(!atWar(s,ruler,debtor));
});
test('a partner answers independently and the public warning gives a complete response turn',()=>{
  let s=shortage(),rng=s.rng;
  const start=s.turn,funds=kingdom(s,supplier).resources.food;
  s.diplomacy.offers[ruler]=[validateIntent(aid())];
  const stages=['appeal','warning','bargaining','agreed'];
  for(const stage of stages){
    play(s,1);s=save(s);
    assert.equal(scheme(s).stage,stage);
    assert(treaty(s,ruler,debtor,'alliance'));
    assert.equal(kingdom(s,supplier).resources.food,funds);
    const brief=courtBrief(knowledgeView(s,debtor),debtor,ruler);
    assert.equal(brief.first.action,'aid');assert.equal(brief.first.target,40);
    const outsider=JSON.stringify(knowledgeView(s,'sunspire'));
    assert(!/folio-|Grain promised|received the grain|must still suffice/.test(outsider));
  }
  const warnings=s.conversations[ruler].filter(m=>m.kind==='pact-warning');
  assert.equal(warnings.length,1);
  assert.match(warnings[0].dispatch.text,/before turn 16/);
  const p=scheme(s),t=thread(s);
  assert.equal(p.warned,start+1);assert(s.turn>p.warned+1);
  assert.deepEqual(t.messages.map(m=>m.intent),['offer','pledged']);
  assert.equal(s.rng,rng);
  const replay=save(s);
  const action=activate(s);assert.deepEqual(activate(replay),action);
  assert.equal(action.tile,'21,24');assert(atWar(s,ruler,debtor));assert.equal(p.stage,'breach');
  assert.equal(kingdom(s,supplier).resources.food,funds-40);
  assert.equal(s.diplomacy.offers[ruler].length,1);
  assert.equal(activate(s),undefined);
  assert.equal(kingdom(s,supplier).resources.food,funds-40);
  assert.equal(s.diplomacy.warHistory.filter(e=>e.attacker===ruler).length,1);
  assert.equal(save(s).cooperation.mail.schemes[0].closed,s.turn);
  const visible=JSON.stringify(knowledgeView(s,debtor));
  assert(visible.includes('turns 11 and 13'));assert(!/release 40 food|folio-/.test(visible));
  assert.equal(courtBrief(knowledgeView(s,debtor),debtor,ruler).first,undefined);
});
test('fresh food, a reinstated garrison, a failed supply guarantee or expiry can stop even a signed plan',()=>{
  for(const [stage,change] of [
    ['repaired',s=>assert(commitDeal(s,ruler,aid(),debtor).ok)],
    ['repaired',s=>s.pledges[1].repair={status:'forgiven'}],
    ['withdrawn',s=>kingdom(s,supplier).resources.food=9],
    ['withdrawn',s=>Object.assign(s.armies[0],{tile:'21,24',units:{spearman:130}})],
    ['withdrawn',s=>s.tiles['21,24'].owner=supplier],
    ['expired',s=>s.treaties[0].expires=s.turn],
  ]){
    const s=shortage();play(s,4);assert.equal(scheme(s).stage,'agreed');
    const offer=thread(s).messages[0];recoverLetter(s,debtor,ruler,offer);
    change(s);const initial=kingdom(s,supplier).resources.food;
    activate(s);
    assert.equal(scheme(s).stage,stage);assert(!atWar(s,ruler,debtor));
    assert.equal(kingdom(s,supplier).resources.food,initial);
    assert.equal(thread(s).messages.at(-1).intent,stage);
    assert.equal(recoveredThreads(s,debtor)[0].last.intent,'offer');
    if(stage==='repaired')assert(!courtBrief(knowledgeView(s,debtor),debtor,ruler).first);
  }
});
test('the supplier may refuse or amend the bargain, with no implied transfer',()=>{
  const failed=shortage();kingdom(failed,supplier).honor=.99;play(failed,4);
  assert.equal(scheme(failed).stage,'refused');
  assert.deepEqual(thread(failed).messages.map(m=>m.intent),['offer','refused']);
  play(failed,5);assert.equal(failed.cooperation.mail.schemes.length,1);
  const s=shortage();kingdom(s,supplier).resources.food=135;play(s,4);
  assert.equal(thread(s).messages.at(-1).intent,'counter');
  assert.equal(kingdom(s,supplier).resources.food,135);
  kingdom(s,supplier).resources.food=235;
  play(s,2);
  assert.equal(scheme(s).support,30);
  assert.match(thread(s).messages.at(-1).text,/release 30 food/);
  assert.deepEqual(thread(s).messages.map(m=>m.version),[1,2,2,2]);
  assert.equal(scheme(s).stage,'agreed');assert(!atWar(s,ruler,debtor));
  activate(s);assert.equal(scheme(s).stage,'breach');assert.equal(kingdom(s,supplier).resources.food,205);
});
test('a desperate solo ruler consults the marshal and sends one real army through the strategy path',()=>{
  const s=shortage({partner:false});play(s,3);
  assert.equal(scheme(s).partner,null);
  assert.deepEqual(thread(s).messages.map(m=>m.role),['chancellor','ruler','marshal']);
  runStrategyTurn(s,()=>{},ruler);
  assert(atWar(s,ruler,debtor));
  assert.equal(s.armies.find(a=>a.owner===ruler&&!a.scout).target,'21,24');
  assert.equal(save(s).cooperation.mail.schemes[0].stage,'breach');
});
test('a human seat in substitute mode can never give away grain or authorize a conspiracy',()=>{
  for(const player of [ruler,supplier,debtor]){
    const s=shortage();
    s.controllers={[player]:{kind:'human',substitute:true}};
    const food=kingdom(s,player).resources.food;
    for(let i=0;i<3;i++){
      activate(s);activate(s,debtor);activate(s,supplier);s.turn++;
    }
    assert.equal(kingdom(s,player).resources.food,food);
    assert.notEqual(scheme(s)?.partner,player);
    assert.notEqual(scheme(s)?.actor,player);
  }
});
test('abandoned negotiations expire without an unsigned transfer or a permanent lock',()=>{
  for(const reason of ['time','turnover']){
    const s=shortage();play(s,3);const before=kingdom(s,supplier).resources.food;
    if(reason==='time')s.turn+=8;
    else s.controllers={[ruler]:{kind:'human',substitute:true}};
    trimPost(s);
    assert.equal(scheme(s).stage,'expired');assert(thread(s).closed);
    assert(!atWar(s,ruler,debtor));assert.equal(kingdom(s,supplier).resources.food,before);
    validatePost(s);
  }
});
test('a supplier has to sign the actual quantity and the same instruction',()=>{
  const s=shortage();play(s,4);assert.equal(scheme(s).stage,'agreed');
  for(const damage of [
    x=>scheme(x).support=30,
    x=>scheme(x).warned=thread(x).created,
    x=>scheme(x).causes.reverse(),
    x=>[thread(x).messages[1].from,thread(x).messages[1].to]=[ruler,supplier],
  ]){
    const copy=structuredClone(s);damage(copy);assert.throws(()=>save(copy));
  }
});
test('save validation rejects premature war, a forged reply, duplicated actors and future evidence',()=>{
  const s=shortage();play(s,3);
  for(const change of [
    x=>scheme(x).stage='agreed',
    x=>scheme(x).support=99,
    x=>x.cooperation.mail.schemes.push({...scheme(x)}),
    x=>x.pledges[0].resolvedTurn=x.turn+5,
    x=>Object.assign(scheme(x),{stage:'breach',closed:scheme(x).warned+1}),
  ]){
    const bad=structuredClone(s);change(bad);assert.throws(()=>save(bad));
  }
});
