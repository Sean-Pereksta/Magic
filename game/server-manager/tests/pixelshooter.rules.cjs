'use strict';
// From Magic with firebase and @firebase/rules-unit-testing installed:
// firebase emulators:exec --only firestore --project demo-pixelshooter --config game/server-manager/firebase/firebase.json "node --test game/server-manager/tests/pixelshooter.rules.cjs"
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { initializeTestEnvironment, assertFails, assertSucceeds } = require('@firebase/rules-unit-testing');
const { collection, deleteDoc, doc, documentId, getDocFromServer, getDocsFromServer, limit, orderBy,
  query, serverTimestamp, setDoc, setLogLevel, Timestamp, updateDoc, where } = require('firebase/firestore');

const projectId = 'demo-pixelshooter';
const origin = 'https://pier-17.trycloudflare.com';
let env, host, other, guest;
const directory = (db, game = 'pixelshooter') => collection(db, 'managedGameDirectories', game, 'lobbies');
const lobby = (db, code, game) => doc(directory(db, game), code);
const expiry = seconds => Timestamp.fromMillis(Date.now() + seconds * 1000);
const listing = (patch = {}) => ({
  ownerUid: 'host', hostId: '978f16b7-2395-4a3a-a1be-ce398bd17788',
  name: 'Pier 17', visibility: 'public', origin, joinUrl: origin + '/__catnmice/join',
  players: 0, capacity: 8, queued: 0, phase: 'waiting', joinable: true,
  updatedAt: serverTimestamp(), expiresAt: expiry(75), ...patch
});

before(async () => {
  assert.match(process.env.FIRESTORE_EMULATOR_HOST || '', /^(127\.0\.0\.1|localhost):\d+$/,
    'Run only with the local Firestore emulator');
  setLogLevel('error');
  env = await initializeTestEnvironment({ projectId, firestore: {
    rules: readFileSync(join(__dirname, '../firebase/firestore.rules'), 'utf8')
  } });
  await env.clearFirestore();
  host = env.authenticatedContext('host').firestore();
  other = env.authenticatedContext('other').firestore();
  guest = env.unauthenticatedContext().firestore();
});
after(async () => { await env?.cleanup(); });

test('only an authenticated owner may reserve, renew or release a live listing', async () => {
  await assertFails(setDoc(lobby(guest, '0001'), listing()));
  await assertFails(setDoc(lobby(other, '0001'), listing()));
  await assertSucceeds(setDoc(lobby(host, '0001'), listing()));
  await assertFails(setDoc(lobby(other, '0001'), listing({ ownerUid: 'other' })));
  await assertFails(deleteDoc(lobby(other, '0001')));
  await assertFails(updateDoc(lobby(host, '0001'), { ownerUid: 'other', updatedAt: serverTimestamp() }));
  for (const [phase, players, joinable] of [['playing', 2, true], ['playing', 8, false], ['finished', 8, false]]) {
    await assertSucceeds(updateDoc(lobby(host, '0001'), {
      phase, players, joinable, updatedAt: serverTimestamp(), expiresAt: expiry(75)
    }));
  }
  await assertSucceeds(deleteDoc(lobby(host, '0001')));
});

test('guests can browse bounded public listings or look up one fresh four-digit code', async () => {
  await assertSucceeds(setDoc(lobby(host, '0070'), listing()));
  await assertSucceeds(setDoc(lobby(host, '0071'), listing({ visibility: 'code' })));
  const publicFilter = where('visibility', '==', 'public');
  const result = await assertSucceeds(getDocsFromServer(query(directory(guest), publicFilter, orderBy(documentId()), limit(25))));
  assert.deepEqual(result.docs.map(d => d.id), ['0070']);
  assert.equal((await assertSucceeds(getDocFromServer(lobby(guest, '0071')))).data().visibility, 'code');
  await assertFails(getDocsFromServer(query(directory(guest), limit(25))));
  await assertFails(getDocsFromServer(query(directory(host), where('visibility', '==', 'code'), limit(25))));
  await assertFails(getDocsFromServer(query(directory(guest), publicFilter, limit(26))));
  await assertFails(getDocsFromServer(query(directory(guest), publicFilter)));
  await assertFails(getDocFromServer(lobby(host, '071')));
});

test('expired codes disappear from unauthenticated lookups and can be reclaimed', async () => {
  await env.withSecurityRulesDisabled(async ctx => {
    await setDoc(lobby(ctx.firestore(), '1024'), listing({ visibility: 'code', expiresAt: expiry(-60) }));
  });
  await assertFails(getDocFromServer(lobby(guest, '1024')));
  await assertSucceeds(getDocFromServer(lobby(other, '1024')));
  await assertSucceeds(setDoc(lobby(other, '1024'), listing({ ownerUid: 'other', visibility: 'code' })));
  await assertFails(deleteDoc(lobby(host, '1024')));
  await assertSucceeds(deleteDoc(lobby(other, '1024')));
});

test('invalid Pixel Shooter codes, tunnel links, leases and match states are denied', async () => {
  for (const code of ['123', '12345', 'ABCD']) await assertFails(setDoc(lobby(host, code), listing()));
  const invalid = [
    { capacity: 4 }, { capacity: 9 }, { queued: 1 }, { players: 9 }, { players: -1 },
    { players: 8, joinable: true }, { phase: 'finished', joinable: true }, { phase: 'racing' },
    { visibility: 'private' }, { hostId: 'invalid' }, { roster: ['Jay'] },
    { origin: 'https://example.org', joinUrl: 'https://example.org/__catnmice/join' },
    { joinUrl: origin + '/index.html' }, { expiresAt: expiry(-60) }, { expiresAt: expiry(180) },
    { updatedAt: expiry(-60) }
  ];
  for (const patch of invalid) await assertFails(setDoc(lobby(host, '2026'), listing(patch)));
  await assertSucceeds(setDoc(lobby(host, '2026'), listing()));
  await assertFails(updateDoc(lobby(host, '2026'), { capacity: 4, updatedAt: serverTimestamp() }));
});

test('existing games keep their own capacities, queue and join policies', async () => {
  for (const game of ['cat', 'bannerlands', 'trashtactics', 'lastsignal', 'stonefall'])
    await assertSucceeds(setDoc(lobby(host, '3100', game), listing()));
  for (const [game, capacity] of [['mobamania', 6], ['orbitbloom', 4]]) {
    await assertSucceeds(setDoc(lobby(host, '3100', game), listing({ capacity })));
    await assertFails(setDoc(lobby(host, '3101', game), listing()));
  }
  await assertSucceeds(setDoc(lobby(host, '3100', 'historyrush'), listing({ capacity: 4, players: 4, queued: 2 })));
  await assertFails(setDoc(lobby(host, '3101', 'stonefall'), listing({ phase: 'playing', players: 2 })));
  await assertFails(setDoc(lobby(host, '3101', 'unknown'), listing()));
});
