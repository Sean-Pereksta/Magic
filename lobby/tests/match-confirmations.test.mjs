import {test} from 'node:test';
import assert from 'node:assert/strict';
import {showMatches} from '../match-confirmations.mjs';

// Small DOM stand-in so the panel's request lifecycle can be exercised in Node.
class Control {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.events = {};
    this.value = '';
    this.textContent = '';
  }
  get firstChild() { return this.children[0]; }
  append(...children) {
    if (this.tag === 'select' && !this.children.length) this.value = children[0].value;
    this.children.push(...children);
  }
  replaceChildren(...children) { this.children = children; }
  setAttribute(k,v) { this.attrs[k] = v; }
  addEventListener(k,fn) { this.events[k] = fn; }
  all() { return [this, ...this.children.flatMap(child => child.all())]; }
  named(label) { return this.all().find(c => c.textContent === label || c.attrs['aria-label'] === label); }
  has(text) { return this.all().some(c => c.textContent.includes(text)); }
  focus() {}
  click() { this.events.click(); }
}
globalThis.document = {createElement:tag => new Control(tag)};
const games = [{key:'duel',title:'Duel'}, {key:'other',title:'Other'}];
const match = {id:'a',game:'duel',players:['Alice','Bob'],createdAt:Date.now(),expiresAt:Date.now()+60000,state:'open'};
const response = (...matches) => ({matches,eligible:['duel']});
const tick = () => new Promise(done => setImmediate(done));
function deferred() {
  let resolve;
  const promise = new Promise(done => {resolve = done;});
  return {promise,resolve};
}
const pending = {...match,state:'pending',places:[1,2],teams:null,approvals:['Alice'],proposedBy:'Alice'};

async function mount(username, first, next = response()) {
  const root = new Control('div'), calls = [];
  const options = {root,username,games,request:async data => {
    calls.push(data);
    return calls.length === 1 ? first : next;
  }};
  showMatches(options);
  await tick();
  return {root,options,calls};
}

test('duel shortcut fills places for review and requires a deliberate submission',async () => {
  const {root,calls} = await mount('Alice',response(match),response(pending));
  root.named('Send result for approval').click();
  assert.equal(calls.length,1);
  assert.ok(root.has('Choose a place for every player'));
  root.named('Alice won').click();
  assert.equal(calls.length,1);
  root.named('Send result for approval').click();
  await tick();
  assert.deepEqual(calls[1],{action:'propose',id:'a',players:['Alice','Bob'],places:[1,2],teams:null});
  assert.ok(root.has('Awaiting others'));
  assert.ok(!root.named('Approve these places'));
  root.named('Void match for everyone').click();
  assert.deepEqual(calls[2],{action:'void',id:'a'});
});

test('team mode enforces team consistency and preserves seat order and ties',async () => {
  const players = ['Bob','Alice','Rob','Lee'];
  const {root,calls} = await mount('Alice',response({...match,players}));
  const toggle = root.all().find(c => c.type === 'checkbox');
  toggle.checked = true;
  toggle.events.change();
  for (const [i,name] of players.entries()) {
    root.named('Team for ' + name).value = i%2 ? '2' : '1';
    root.named('Place for ' + name).value = i === 0 ? '2' : '1';
  }
  root.named('Send result for approval').click();
  assert.equal(calls.length,1);
  assert.ok(root.has('Give teammates the same place.'));
  root.named('Place for Bob').value = '3';
  root.named('Place for Rob').value = '3';
  root.named('Send result for approval').click();
  assert.equal(calls.length,1);
  assert.ok(root.has('Check the order of the finishing places.'));
  root.named('Place for Bob').value = '2';
  root.named('Place for Rob').value = '2';
  root.named('Send result for approval').click();
  assert.deepEqual(calls[1],{action:'propose',id:'a',players,places:[2,1,2,1],teams:['1','2','1','2']});
});

test('approval uses the exact visible result once and refreshes ratings after settlement',async () => {
  const data = {...pending,players:[...pending.players],places:[...pending.places]};
  const {root,calls,options} = await mount('Bob',response(data),response({...pending,state:'settled'}));
  let refreshes = 0;
  showMatches({...options,onSettled:() => refreshes++});
  assert.ok(root.has('Place 2'));
  data.places.reverse();
  data.players.reverse();
  const approve = root.named('Approve these places');
  approve.click();
  approve.click();
  await tick();
  assert.deepEqual(calls,[{action:'list'},{action:'approve',id:'a',players:['Alice','Bob'],places:[1,2],teams:null}]);
  assert.equal(refreshes,1);
  assert.ok(root.has('Ratings updated.'));
  root.named('Refresh').click();
  await tick();
  assert.equal(refreshes,1);
});

test('code matches use only eligible titles, reject invalid codes and normalize pasted codes',async () => {
  const code = '0F32AB65CA';
  const {root,calls} = await mount('Alice',response(),{...response({...match,players:['Alice'],code}),code});
  assert.ok(!root.named('Other'));
  root.named('Create match code').click();
  await tick();
  assert.deepEqual(calls[1],{action:'create',game:'duel'});
  assert.ok(root.has(code));
  assert.ok(!root.named('Send result for approval'));
  root.named('Match code').value = '123';
  root.named('Join match').click();
  assert.equal(calls.length,2);
  root.named('Match code').value = '  ' + code.toLowerCase() + ' ';
  root.named('Join match').click();
  assert.deepEqual(calls[2],{action:'join',code});
});

test('late responses from another user and signed-out requests cannot populate the panel',async () => {
  const root = new Control('div');
  const previous = deferred();
  const options = {root,games,username:'Alice',request:() => previous.promise};
  const dispose = showMatches(options);
  showMatches({...options,username:'Bob',request:async () => response()});
  dispose();
  previous.resolve(response(match));
  await tick();
  assert.ok(root.has('No results to review.'));
  assert.ok(!root.has('Alice'));
  const logout = deferred();
  showMatches({...options,request:() => logout.promise});
  showMatches({root,username:''});
  logout.resolve(response(match));
  await tick();
  assert.equal(root.children.length,0);
});

test('expired, invalid, foreign and closed results do not have action buttons',async () => {
  const {root} = await mount('Bob',response({...match,expiresAt:1},{...pending,places:[3,3]},
    {...match,players:['Alice','Rob']},{...match,state:'void'},{...match,state:'settled'}));
  assert.ok(!root.has('Approve these places'));
  assert.ok(!root.has('Void match for everyone'));
});

test('errors preserve privacy and allow a manual refresh',async () => {
  const root = new Control('div');
  let tries = 0;
  showMatches({root,games,username:'Bob',request:async () => {
    if (++tries === 1) throw Error('private debug info');
    return response(pending);
  }});
  await tick();
  assert.ok(root.has('Refresh needed'));
  assert.ok(!root.has('private debug info'));
  root.named('Refresh').click();
  await tick();
  assert.ok(root.named('Approve these places'));
});
