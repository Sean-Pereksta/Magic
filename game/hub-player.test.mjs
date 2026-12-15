import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { verifiedGamePlayer } from './hub-player.mjs';
import { guestProfileTransaction } from './warrealms/guest-profile.mjs';

const member = {uid:'player1', emailVerified:true};
const account = {uid:'player1', verified:true, username:'BoardFox'};
const profile = {username:'BoardFox', chatAuthUid:'player1', displayName:'Sky'};
const read = async (path, key) =>
  path === 'factionForgeAccounts' && key === 'player1' ? account :
  path === 'users' && key === 'BoardFox' ? profile : undefined;

test('the game waits for auth restoration and selects the actual account handle', async () => {
  const auth = {currentUser:null, async authStateReady(){this.currentUser = member;}};
  assert.deepEqual(await verifiedGamePlayer(auth, read), {uid:'player1', username:'BoardFox'});
});

test('compat games wait for Firebase and unsubscribe after the first auth notification', async () => {
  let closed = false;
  const auth = {onAuthStateChanged(cb){
    queueMicrotask(() => {this.currentUser = member; cb(member);});
    return () => { closed = true; };
  }};
  assert.equal((await verifiedGamePlayer(auth, read)).username, account.username);
  assert.equal(closed, true);
});

test('guests and unverified users never read a hub binding or receive a linked name', async () => {
  for (const currentUser of [null, {...member, isAnonymous:true}, {...member, emailVerified:false}]) {
    const auth = {currentUser, async authStateReady(){}};
    assert.equal(await verifiedGamePlayer(auth, () => assert.fail('unexpected account read')), null);
  }
});

test('stale or malformed bindings do not supply a player name', async () => {
  const auth = {currentUser:member, async authStateReady(){}};
  assert.equal(await verifiedGamePlayer(auth, async () => null), null);
  await assert.rejects(verifiedGamePlayer(auth, async () => ({...account, uid:'other'})), /Invalid account/);
  await assert.rejects(verifiedGamePlayer(auth, async (path) =>
    path === 'users' ? {...profile, chatAuthUid:'other'} : account), /Invalid binding/);
  await assert.rejects(verifiedGamePlayer(auth, async (...path) => {
    auth.currentUser = null;
    return read(...path);
  }), /account changed/);
});

test('War Realms guests save locally and can update a nested collection without a shared identity', async () => {
  const storage = new Map();
  const io = {read:key => storage.get(key), write:(key,value) => storage.set(key,value)};
  await guestProfileTransaction(async tx => {
    assert.equal((await tx.get()).exists(), false);
    tx.set(null, {warRealms:{sigils:5,owned:{blue:1}}});
  }, io);
  await guestProfileTransaction(async tx => {
    assert.equal((await tx.get()).data().warRealms.sigils, 5);
    tx.update(null, {'warRealms.sigils':2,'warRealms.owned.green':1});
  }, io);
  await assert.rejects(guestProfileTransaction(async tx => {
    tx.update(null, {'warRealms.sigils':99});
    throw Error('cancelled');
  }, io));
  await assert.rejects(guestProfileTransaction(async tx => {
    tx.update(null, {'warRealms.__proto__.corrupted':true});
  }, io), /Invalid guest save field/);
  assert.deepEqual([...storage.keys()], ['warrealms.guest.v1']);
  const {warRealms} = JSON.parse(storage.get('warrealms.guest.v1'));
  assert.deepEqual(warRealms, {sigils:2,owned:{blue:1,green:1}});
});

test('legacy Firebase startup checks the restored session before creating guest credentials', () => {
  const games = ['chess_warlord','warrealms','grassrealms','estatedefense','stockkings',
    'thegame','catmousemobile','rogueduel','castlepanic','donrevenge','WarspanOnline',
    'balatle','cardrealmsmulti','crownlands','catandmouse-core','Gridbound_RPG_MMO_core'];
  for (const key of games) {
    const text = readFileSync(new URL('./'+key+'.html', import.meta.url), 'utf8');
    const wait = text.search(/await (?:gamePlayer\(auth|auth\.authStateReady(?:\?\.)?\(\))/);
    const signIn = text.search(/signInAnonymously\((?:auth)?\)/);
    assert.ok(wait !== -1 && signIn > wait, key);
    assert.doesNotMatch(text, /\.signOut\(|\bsignOut\(auth\)/, key);
  }
});
