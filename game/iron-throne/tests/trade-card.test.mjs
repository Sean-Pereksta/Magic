import test from 'node:test';
import assert from 'node:assert/strict';
import { tradeCardModel, tradeForProposal, tradeForFormal, createTradeCard } from '../trade-card.mjs';
import { createGame } from './fixtures/legacy-game.mjs';
import { commitDeal, declineTrade, incomingTrade, ratifyDeal } from '../diplomacy.mjs';

const terms = {
  type:'EXCHANGE', duration:2, targetId:'',
  giveAmount:10, giveResource:'iron', receiveAmount:40, receiveResource:'food'
};
function context() {
  const actor = 'ashen', ruler = 'wintermere';
  const state = {
    turn:9, kingdoms:[
      {id:actor, resources:{iron:75, food:220, gold:80}},
      {id:ruler, get resources() { throw new Error('Foreign treasury accessed'); }}
    ],
    commerce:{offers:[]}, humanProposals:[], cooperation:{formalProposals:[]}
  };
  return {state, actor, ruler, proposals:[{...terms}]};
}

test('ordinary trade shows local before and after inventory for each side', () => {
  const c = context(), model = tradeForProposal(c, {index:0});
  assert.deepEqual(model.give, [{resource:'iron', amount:10, balance:'Iron 75 → 65'}]);
  assert.deepEqual(model.receive, [{resource:'food', amount:40, balance:'Food 220 → 260'}]);
  assert.equal(model.note, '');
  assert.equal(model.decline.tradeId, undefined);
  assert.equal(model.decline.intent, c.proposals[0]);
  assert.equal(tradeCardModel({type:'MARRIAGE'}), null);
  assert.equal(tradeCardModel({...terms, giveResource:'<invalid>'}), null);
  assert.equal(tradeCardModel({...terms, receiveAmount:-1}), null);
});

test('recurring bundles merge duplicate amounts and show the first transfer without forecasting future income', () => {
  const c = context(), i = {
    ...terms, type:'RECURRING', duration:5, tradeKind:'strategic',
    giveItems:[{resource:'gold',amount:5},{resource:'iron',amount:5},{resource:'iron',amount:1}],
    receiveItems:[{resource:'food',amount:20},{resource:'gold',amount:3}]
  };
  const before = structuredClone(i);
  const model = tradeCardModel(i, c.state.kingdoms[0].resources);
  assert.deepEqual(model.give.map(x => x.balance), ['Iron 75 → 69','Gold 80 → 78']);
  assert.deepEqual(model.receive.map(x => x.balance), ['Food 220 → 240','Gold 80 → 78']);
  assert.match(model.note, /5 turns.*First exchange/);
  assert.equal(model.intent.giveAmount, 6);
  assert.deepEqual(i, before);
  assert.equal(tradeCardModel(terms, {}).give[0].balance, 'Iron unavailable');
});

test('the original commerce ID and terms identify dismissal even when the AI has countered', () => {
  const c = context();
  c.state.commerce.offers.push(
    {id:1, from:c.ruler, to:'vesper', status:'pending', expires:11, intent:terms},
    {id:2, from:c.ruler, to:c.actor, status:'pending', expires:11, intent:terms}
  );
  c.getCounter = i => ({...i, receiveAmount:27});
  const model = tradeForProposal(c, {index:0, counter:true});
  assert.equal(model.decline.tradeId, 2);
  assert.equal(model.decline.intent.receiveAmount, 40);
  assert.equal(model.intent.receiveAmount, 27);
  assert.equal(model.receive[0].balance, 'Food 220 → 247');
  assert.equal(model.note, 'Counteroffer');
  c.reviewedTrade = 1;
  assert.equal(tradeForProposal(c, {index:0}).decline.tradeId, undefined);
  c.reviewedTrade = 2;
  c.proposals[0].giveAmount++;
  assert.equal(tradeForProposal(c, {index:0}).decline.tradeId, undefined);
  c.proposals[0].giveAmount--;
  c.state.turn = 12;
  assert.equal(tradeForProposal(c, {index:0}).decline.tradeId, undefined);
});

test('human-sent trades reverse only for the recipient and agree with the authoritative transfer', () => {
  const c = context();
  const offer = {id:'human-1', from:c.ruler, to:c.actor, status:'pending', expires:10, intent:{...terms}};
  c.state.humanProposals.push(offer);
  const model = tradeForProposal(c, {humanId:offer.id});
  assert.equal(model.intent.giveResource, 'food');
  assert.equal(model.intent.giveAmount, 40);
  assert.equal(model.intent.receiveResource, 'iron');
  const s = createGame();
  Object.assign(s.kingdoms[0].resources, c.state.kingdoms[0].resources);
  s.kingdoms[1].resources.iron = 75;
  const result = commitDeal(s, c.actor, offer.intent, c.ruler, {consentingHuman:true});
  assert.ok(result.ok, result.error);
  assert.equal(model.give[0].balance, 'Food 220 → ' + s.kingdoms[0].resources.food);
  assert.equal(model.receive[0].balance, 'Iron 75 → ' + s.kingdoms[0].resources.iron);
  Object.assign(offer, {from:c.actor, to:c.ruler});
  const sent = tradeForProposal(c, {humanId:offer.id});
  assert.equal(sent.intent.giveResource, 'iron');
  assert.equal(sent.sent, true);
  offer.status = 'declined';
  assert.equal(tradeForProposal(c, {humanId:offer.id}), null);
});

test('declining only closes the matching live trade and its saved draft, leaving unrelated terms intact', () => {
  const s = createGame(), actor = 'ashen', ruler = 'wintermere';
  const other = {...terms, giveAmount:15};
  s.commerce.offers.push({id:44, from:ruler, to:actor, status:'pending', expires:s.turn + 1, intent:terms});
  const proposals = s.diplomacy.offers[ruler] = [other, terms];
  const original = structuredClone(s.kingdoms[0].resources);
  const {decline} = tradeForProposal({state:s, actor, ruler, proposals}, {index:1});
  const action = {targetHouseId:ruler, id:decline.tradeId, intent:decline.intent};
  assert.equal(declineTrade(s, actor, {...action, intent:other}).ok, false);
  assert.equal(declineTrade(s, actor, action).ok, true);
  assert.equal(declineTrade(s, actor, action).ok, false);
  assert.equal(s.commerce.offers[0].status, 'declined');
  assert.deepEqual(s.diplomacy.offers[ruler], [other]);
  assert.equal(declineTrade(s, actor, {targetHouseId:ruler, intent:other}).ok, true);
  assert.deepEqual(s.diplomacy.offers[ruler], []);
  assert.deepEqual(s.kingdoms[0].resources, original);
});

test('private drafts, requested payments and replies honor their original direction', () => {
  const c = context();
  const p = {id:'FORMAL-1', proposer:c.actor, requestedHouses:[c.ruler], status:'draft', direction:'request',
    expires:12, intent:terms, responses:{}};
  c.state.cooperation.formalProposals.push(p);
  const model = () => tradeForFormal(c, p.id);
  assert.equal(model().intent.giveResource, 'food');
  assert.match(model().note, /Draft/);
  p.status = 'sent';
  assert.equal(model(), null);
  p.responses[c.ruler] = {status:'counter', counterIntent:{...terms, receiveAmount:9}};
  assert.equal(model().intent.giveAmount, 9);
  p.responses[c.ruler].offerAnswered = 'declined';
  assert.equal(model(), null);
  Object.assign(p, {proposer:c.ruler, requestedHouses:[c.actor], responses:{ashen:{status:'awaiting-human'}}});
  assert.equal(model().intent.giveResource, 'iron');
  p.direction = 'offer';
  assert.equal(model().intent.giveResource, 'food');
  p.councilId = 'alliance';
  assert.equal(model(), null);
});

test('the table has the expected accessible columns, decorative icons and non-submitting controls', () => {
  const doc = {createElement:tag => ({
    tag, dataset:{}, children:[],
    append(...nodes) { this.children.push(...nodes); },
    setAttribute(k,v) { this[k]=v; },
    addEventListener(type,fn) { this[type]=fn; }
  })};
  const c = context(), actions = [], original = structuredClone(c.proposals);
  const card = createTradeCard(doc, tradeForProposal(c, {index:0}), action => actions.push(action));
  const [header, table, footer] = card.children;
  assert.equal(header.children[0].textContent, 'Trade offer');
  assert.deepEqual(table.children[0].children[0].children.map(el => [el.scope, el.textContent]), [['col','You give'],['col','You receive']]);
  const [icon, amount, balance] = table.children[1].children[0].children[0].children[0].children;
  assert.equal(icon['aria-hidden'], 'true');
  assert.equal(icon.className, 'trade-resource resource-iron');
  assert.equal(amount.textContent, '10 iron');
  assert.equal(balance.textContent, 'Iron 75 → 65');
  assert.deepEqual(footer.children.map(el => el.textContent), ['Review trade','Counter','Decline']);
  for (const el of footer.children) { assert.equal(el.type, 'button'); el.click(); }
  assert.deepEqual(actions, ['review','counter','decline']);
  assert.deepEqual(c.proposals, original);
  assert.equal(c.state.kingdoms[0].resources.iron, 75);
});
test('restored commerce terms can ratify once, without closing a different offer', () => {
  const s = createGame(), actor='ashen', ruler='wintermere';
  const make = id => ({id, from:ruler, to:actor, expires:s.turn+2, status:'pending', intent:{...terms}});
  const a=s.kingdoms.find(k=>k.id===actor), b=s.kingdoms.find(k=>k.id===ruler);
  a.resources.iron=75; a.resources.food=220;
  b.resources.food=600; b.resources.iron=12;
  b.relations[actor].trust=42; b.relations[actor].opinion=74;
  const pending=make(17), unrelated=make(16);
  unrelated.to='vesper';
  s.commerce.offers=[unrelated,pending];
  const restored=JSON.parse(JSON.stringify(terms));
  assert.equal(incomingTrade(s,actor,ruler,restored)?.id,17);
  assert.equal(incomingTrade(s,actor,ruler,{...restored,giveAmount:11}),undefined);
  assert.equal(ratifyDeal(s,ruler,restored,actor,16).ok,false);
  assert.equal(ratifyDeal(s,ruler,{...restored,giveAmount:11},actor,17).ok,false);
  assert.equal(a.resources.iron,75);
  const result=ratifyDeal(s,ruler,restored,actor,17);
  assert.equal(result.ok,true,result.error);
  assert.equal(pending.status,'accepted');
  assert.equal(unrelated.status,'pending');
  assert.equal(ratifyDeal(s,ruler,restored,actor,17).ok,false);
  assert.deepEqual([a.resources.iron,a.resources.food],[65,260]);
});
