// FIRESTORE_EMULATOR_HOST must point at a local Firestore emulator.
// Run with node --test server/accounts/community.emulator.mjs.
import test, {after} from 'node:test';
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {randomBytes} from 'node:crypto';
import {createCommunity} from './community.mjs';

if (!/^127\.0\.0\.1:\d+$/.test(process.env.FIRESTORE_EMULATOR_HOST || '')) {
  throw Error('Use an isolated Firestore emulator on 127.0.0.1.');
}
const admin = createRequire(import.meta.url)('firebase-admin');
const key = () => randomBytes(6).toString('hex');
const app = admin.initializeApp({projectId: 'demo-hub-' + key()});
const db = app.firestore();
after(() => app.delete());

async function fixture(count = 2) {
  const users = Array.from({length: count}, () => ({username: 'P' + key(), uid: 'u' + key()}));
  const names = users.map(u => u.username);
  const batch = db.batch();
  const profile = u => db.doc('users/' + u.username);
  for (const u of users) {
    batch.create(profile(u), {username: u.username, chatAuthUid: u.uid, wins: 20});
    batch.create(db.doc('factionForgeAccounts/' + u.uid), {...u, verified: true});
    batch.create(db.doc('factionForgeNames/' + u.username), {...u, verified: true});
  }
  await batch.commit();
  let clock = Date.now() - 10_000;
  const call = createCommunity({db, now: () => clock});
  const list = async u => (await call(u, {action: 'list'})).matches;
  const ratings = async game => (await db.getAll(...users.map(profile))).map(d => d.data().ranked?.[game]);
  const lobby = async (game, extra = {}) => {
    const room = db.doc('lobbies/' + key());
    await room.create({gameType: game, status: 'started', players: names, host: names[0], hostUid: users[0].uid,
      members: Object.fromEntries(users.map(u => [u.uid, u.username])), ...extra});
    const seat = p => call(p, {action: 'seat', game, lobbyId: room.id});
    return {room, seat};
  };
  return {users, names, call, list, profile, lobby, ratings, expire() {clock += 49 * 3_600_000;}};
}

test('external codes link only eligible games, block extra seats and close when voided', async () => {
  const {users: [a,b,c], call, list, names, ratings} = await fixture(3);
  const game = 'triplefrontier';
  await assert.rejects(call({}, {action: 'list'}), {status: 401});
  for (const invalid of ['chesswarlord', 'crowncouncil', 'trashtactics', 'unknown']) {
    await assert.rejects(call(a, {action: 'create', game: invalid}), {status: 400});
  }
  const {code, matches} = await call(a, {action: 'create', game});
  assert.match(code, /^[A-F0-9]{10}$/);
  const {id} = matches[0];
  await assert.rejects(call(a, {action: 'create', game}), {status: 429});
  await assert.rejects(call(b, {action: 'join', code: '../other'}), {status: 400});
  await call(b, {action: 'join', code: ' ' + code.toLowerCase() + ' '});
  await call(b, {action: 'join', code});
  assert.deepEqual((await list(a))[0].players, names.slice(0, 2));
  await assert.rejects(call(c, {action: 'join', code}), {status: 409});
  const result = {id, players: names.slice(0, 2), places: [1, 2]};
  await call(a, {...result, action: 'propose'});
  assert.equal((await list(b))[0].code, undefined);
  await assert.rejects(call(c, {action: 'void', id}), {status: 403});
  await call(b, {action: 'void', id});
  assert.deepEqual(await list(a), []);
  await assert.rejects(call(a, {...result, action: 'approve'}), {status: 409});
  assert((await ratings(game)).every(row => !row));
});

test('Forge counts only explicit ranked rooms with both UID seats and preserves historic Elo', async () => {
  const {users:[a,b], names, call, list, lobby, ratings, profile}=await fixture();
  const game='crowncouncil';
  await profile(a).update({crowncouncilElo:1789});
  for(const flags of [{forgeRanked:false},{}]){
    const casual=await lobby(game,flags);
    await casual.seat(a); await casual.seat(b);
    assert.deepEqual(await list(a),[]);
  }
  const legacy=await lobby(game,{forgeRanked:true,hostUid:null,members:{}});
  await assert.rejects(legacy.seat(a),{status:403});
  const ranked=await lobby(game,{forgeRanked:true});
  await ranked.seat(a); await ranked.seat(b);
  const [{id}]=await list(a);
  const result={id,players:names,places:[1,2]};
  await call(a,{...result,action:'propose'});
  await call(b,{...result,action:'approve'});
  assert.deepEqual((await ratings(game)).map(row=>row.rating),[1016,984]);
  assert.equal((await profile(a).get()).data().crowncouncilElo,1789);
});

test('expiry prevents joining and approving an abandoned match', async () => {
  const {users: [a,b,c], call, list, expire, ratings} = await fixture(3);
  const game = 'stonefall';
  const {code, matches: [{id}]} = await call(a, {action: 'create', game});
  await call(b, {action: 'join', code});
  const proposal = {id, players: [a.username, b.username], places: [1, 1]};
  await call(a, {...proposal, action: 'propose'});
  expire();
  await assert.rejects(call(c, {action: 'join', code}), {status: 409});
  await assert.rejects(call(b, {...proposal, action: 'approve'}), {status: 409});
  assert.deepEqual(await list(a), []);
  assert((await ratings(game)).every(row => !row));
});

test('automatic enrollment requires the current full roster and a started game', async () => {
  const {users: [a,b,c], names, call, list, lobby, ratings} = await fixture(3);
  const game = 'chesswarlord';
  const {room, seat} = await lobby(game, {status: 'waiting'});
  await assert.rejects(seat({...a, uid: b.uid}), {status: 403});
  await assert.rejects(call(a, {action: 'seat', lobbyId: room.id, game: 'triplefrontier'}), {status: 400});
  await seat(a);
  assert.deepEqual(await list(a), []);
  await seat(b);
  await seat(a);
  const [{id, players}] = await list(b);
  assert.deepEqual(players, names.slice(0, 2));
  await assert.rejects(call(a, {action: 'propose', id, players, places: [1,2]}), {status: 409});
  await seat(c);
  const proposal = {action: 'propose', id, players: names, places: [1,2,3]};
  await assert.rejects(call(a, proposal), {status: 409});
  await room.update({status: 'started'});
  await assert.rejects(call(a, {...proposal, players, places: [1,2]}), {status: 409});
  await room.update({players: names.slice(0, 2)});
  await assert.rejects(call(a, proposal), {status: 409});
  await room.delete();
  await assert.rejects(call(a, proposal), {status: 409});
  assert((await ratings(game)).every(row => !row));
});

test('unanimous exact team results settle once, even with simultaneous and interrupted retries', async () => {
  const {users, names, call, list, lobby, ratings} = await fixture(4);
  const [a,b,c,d] = users;
  const game = 'warrealms';
  const {seat} = await lobby(game);
  for (const user of users) await seat(user);
  const [{id}] = await list(a);
  const result = {id, players: names, places: [1,2,1,2], teams: ['red','blue','red','blue']};
  for (const places of [[1,2,3,4], [1,1,1], [0,2,0,2]]) {
    await assert.rejects(call(a, {...result, places, action: 'propose'}), {status: 400});
  }
  await call(a, {...result, action: 'propose'});
  const approval = {...result, action: 'approve'};
  await assert.rejects(call({...b, uid: c.uid}, approval), {status: 403});
  await assert.rejects(call(b, {...approval, places: [2,1,2,1]}), {status: 409});
  await assert.rejects(call(b, {...approval, teams: null}), {status: 409});
  await call(a, approval);
  await call(b, approval);
  await call(b, approval);
  await call(c, approval);
  const [pending] = await list(d);
  assert.deepEqual(pending.approvals, names.slice(0, 3));
  assert((await ratings(game)).every(row => !row));
  const votes = await Promise.all([call(d, approval), call(d, approval)]);
  assert(votes.every(v => v.settled));
  const receipt = db.doc('rankedResults_' + game + '/' + id);
  const settled = (await receipt.get()).data();
  assert.equal(settled.source, 'confirmed');
  assert.deepEqual(settled.players.map(p => p.rating), [1016, 984, 1016, 984]);
  // Simulate an interruption after the atomic rating writes but before marking settled.
  await db.doc('hubConfirmedMatches/' + id).update({state: 'settling'});
  assert.equal((await list(a))[0].state, 'settled');
  await call(d, approval);
  assert.deepEqual((await receipt.get()).data(), settled);
  (await ratings(game)).forEach((r, i) => {
    assert.equal(r.uid, users[i].uid);
    assert.equal(r.games, 1);
    assert.equal(r.lastMatchId, id);
    assert.equal(r.source, 'confirmed');
  });
});

test('ownership lost before final approval never credits the wrong account', async () => {
  const {users: [a,b], names, call, profile, ratings} = await fixture();
  const game = 'triplefrontier';
  const {code, matches: [{id}]} = await call(a, {action: 'create', game});
  await call(b, {action: 'join', code});
  const result = {id, players: names, places: [1,2]};
  await call(a, {...result, action: 'propose'});
  await profile(b).update({chatAuthUid: 'someoneElse'});
  await assert.rejects(call(b, {...result, action: 'approve'}), {code: 'ACCOUNT_NOT_LINKED'});
  assert((await ratings(game)).every(row => !row));
  assert.equal((await db.doc('rankedResults_' + game + '/' + id).get()).exists, false);
  assert.deepEqual((await call(a,{action:'list'})).matches,[]);
});

test('hub members stay attached after the room presence list changes', async()=>{
  const {users:[a,b],names,call,lobby,list,ratings}=await fixture();
  const {room,seat}=await lobby('chesswarlord',{hubMembers:{[a.uid]:a.username,[b.uid]:b.username}});
  await seat(a);await seat(b);
  await room.update({players:[a.username]});
  const [{id}]=await list(a);
  await call(a,{action:'propose',id,players:names,places:[1,2]});
  await call(b,{action:'approve',id,players:names,places:[1,2]});
  assert.deepEqual((await ratings('chesswarlord')).map(x=>x.rating),[1016,984]);
});

test('completed TurnCraft results must agree with the actual winning seat even in reversed join order',async()=>{
  const {users:[a,b],names,call,lobby,list,ratings}=await fixture();
  const {seat}=await lobby('turncraft',{turncraftVersion:1,status:'finished',ranked:true,
    settings:{maxPlayers:2,fillAi:false},turncraftSeats:[a.uid,b.uid],
    turncraftPlayers:{[a.uid]:{factionId:1},[b.uid]:{factionId:2}},
    turncraftResult:{winnerIdx:1,players:names.map((name,i)=>({name,factionId:i+1}))}});
  await seat(b);await seat(a);
  const [{id,players}]=await list(a);
  const result={id,players,places:[1,2]};
  await assert.rejects(call(a,{...result,action:'propose',places:[2,1]}),{status:409});
  await call(a,{...result,action:'propose'});
  await call(b,{...result,action:'approve'});
  assert.deepEqual((await ratings('turncraft')).map(x=>x.rating),[984,1016]);
});

test('Quip Clash requires the final scoreboard and gives a rematch a different receipt',async()=>{
  const {users,names,call,lobby,list,ratings}=await fixture(4);
  const {room,seat}=await lobby('quipclash',{quipVersion:1,matchId:key(),status:'finished',phase:'finished',
    round:3,roster:users.map((p,i)=>({...p,score:[20,30,30,10][i]}))});
  for(const p of users)await seat(p);
  const [{id}]=await list(users[0]);
  const result={id,players:names,places:[3,1,1,4]};
  await assert.rejects(call(users[0],{...result,action:'propose',places:[1,2,3,4]}),{status:409});
  for(const [i,p] of users.entries())await call(p,{...result,action:i?'approve':'propose'});
  assert.deepEqual((await ratings('quipclash')).map(x=>x.draws),[0,1,1,0]);
  await room.update({matchId:key()});
  for(const p of users)await seat(p);
  const matches=await list(users[0]);
  assert.equal(matches[0].state,'open');
  assert.notEqual(matches[0].id,id);
});

test('a TurnCraft AI seat or an unfinished Quip Clash round cannot enter a ladder', async () => {
  for (const game of ['turncraft', 'quipclash']) {
    const {users: [a,b], names, call, list, lobby, ratings} = await fixture();
    const {room, seat} = await lobby(game, game === 'turncraft'
      ? {status: 'finished', ranked: true, turncraftResult: {players: [{ai: false}, {ai: true}]}}
      : {matchId: key()});
    await seat(a);
    await seat(b);
    const [{id}] = await list(a);
    const proposal = {id, players: names, action: 'propose', places: [1, 1]};
    await assert.rejects(call(a, proposal), {status: 409});
    await room.delete();
    await assert.rejects(call(a, proposal), {status: 409});
    assert((await ratings(game)).every(row => !row));
  }
});
