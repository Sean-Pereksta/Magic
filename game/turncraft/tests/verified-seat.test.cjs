const test = require('node:test');
const assert = require('node:assert/strict');
const seats = import('../shattered-front/online-seat.mjs');
const connection = () => {
  const auth = {currentUser: {uid: 'owner', emailVerified: true}};
  const records = {
    'factionForgeAccounts/owner': {uid: 'owner', username: 'Alpha', verified: true},
    'users/Alpha': {username: 'Alpha', chatAuthUid: 'owner', avatar: 'otter'}
  };
  const storeApi = {
    doc: (_, ...parts) => parts.join('/'),
    getDocFromServer: async key => ({data: () => records[key]})
  };
  return {db: {}, auth, storeApi, records};
};
const room = (name = 'Alpha') => ({
  gameType: 'turncraft', turncraftVersion: 1, status: 'waiting', ranked: true,
  turncraftSeats: ['owner'], members: {owner: name}, turncraftPlayers: {owner: {name}}
});

test('commander comes from the verified account and attaches only to a matching seat', async () => {
  const {resolveCommander, linkCommander} = await seats, client = connection();
  const me = await resolveCommander(client), writes = [];
  assert.equal(me.username, 'Alpha');
  const attach = value => writes.push(value);
  assert.equal(await linkCommander(client, me, 'duel', room(), attach), 'linked');
  assert.deepEqual(writes, [{db: client.db, auth: client.auth, game: 'turncraft', lobbyId: 'duel', username: 'Alpha'}]);
  await assert.rejects(linkCommander(client, me, 'duel', room('NotAlpha'), attach), /profile that joined/);
  client.auth.currentUser = {uid: 'new'};
  await assert.rejects(linkCommander(client, me, 'duel', room(), attach), /profile that joined/);
  assert.equal(writes.length, 1);
});

test('no guest, unverified email, or unbound account can occupy a ranked seat', async () => {
  const {resolveCommander, linkCommander} = await seats;
  for (const user of [{uid: 'owner', isAnonymous: true}, {uid: 'owner', emailVerified: false}, {uid: 'owner', emailVerified: true}]) {
    const client = connection();
    client.auth.currentUser = user;
    delete client.records['factionForgeAccounts/owner'];
    const me = await resolveCommander(client);
    assert.equal(me.linked, false);
    const row = room(me.displayName);
    await assert.rejects(linkCommander(client, me, 'duel', row, assert.fail), /Verify/);
    row.ranked = false;
    assert.equal(await linkCommander(client, me, 'custom', row, assert.fail), 'guest');
  }
});

test('identity changes and inconsistent bindings during verification cannot be reused', async () => {
  const {resolveCommander} = await seats, client = connection();
  client.records['users/Alpha'].chatAuthUid = 'other';
  await assert.rejects(resolveCommander(client), /binding/);
  client.records['users/Alpha'].chatAuthUid = 'owner';
  const get = client.storeApi.getDocFromServer;
  client.storeApi.getDocFromServer = async ref => {client.auth.currentUser = null; return get(ref);};
  await assert.rejects(resolveCommander(client), /account changed/);
});

test('community outage permits native MMR only when Firebase can reverify the account', async () => {
  const {resolveCommander, linkCommander} = await seats, client = connection();
  const me = await resolveCommander(client), failure = async () => {throw Error('offline');};
  assert.equal(await linkCommander(client, me, 'duel', room(), failure), 'pending');
  assert.equal(await linkCommander(client, me, 'custom', {...room(), ranked: false}, failure), 'pending');
  assert.equal(await linkCommander(client, me, 'done', {...room(), status: 'finished'}, assert.fail), 'finished');
  delete client.records['factionForgeAccounts/owner'];
  await assert.rejects(linkCommander(client, me, 'duel', room(), failure), /reconnect/i);
  client.auth.currentUser.emailVerified = false;
  await assert.rejects(linkCommander(client, me, 'duel', room(), failure), /account changed/);
});
