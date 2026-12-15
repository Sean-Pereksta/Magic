const {initializeTestEnvironment, assertFails, assertSucceeds} = require('@firebase/rules-unit-testing');
const {doc, getDoc, setDoc, collection, getDocs, updateDoc, writeBatch, serverTimestamp, setLogLevel} = require('firebase/firestore');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
(async () => {
  if (!/^127\.0\.0\.1:\d+$/.test(process.env.FIRESTORE_EMULATOR_HOST||'')) throw Error('Local emulator required');
  const {registration,playerSession} = await import('../player-account.mjs');
  const env = await initializeTestEnvironment({projectId:'demo-arcade',firestore:{rules:readFileSync('firestore.rules','utf8')}});
  try {
    setLogLevel('silent');
    await env.clearFirestore();
    const client = (uid,verified=true,provider='password') => env.authenticatedContext(uid,{email_verified:verified,firebase:{sign_in_provider:provider}}).firestore();
    const alice=client('a'), bob=client('b'), guest=client('g',false,'anonymous');
    const register = (db,uid,name) => registration(writeBatch(db),(...path)=>doc(db,...path),serverTimestamp(),{uid,emailVerified:true},name);
    const admin = (path,data)=>env.withSecurityRulesDisabled(ctx=>setDoc(doc(ctx.firestore(),path),data));
    const profile=doc(alice,'users/Alice');
    await admin('users/Legacy',{password:'test only'});
    await assertFails(getDoc(doc(guest,'users/Legacy')));
    await assertFails(getDocs(collection(alice,'users')));
    await assertFails(register(alice,'a','Alice'));
    const {prepareProfiles}=require('../../server/accounts/prepare-profiles.cjs');
    const firebase=require('firebase-admin');
    const app=firebase.initializeApp({projectId:'demo-arcade'});
    try{
      const db=app.firestore();
      await db.doc('users/Player').set({username:'Player',chatAuthUid:'stale',wins:24});
      assert.equal((await prepareProfiles({db,pageSize:1})).credentials,1);
      assert.equal((await db.doc('users/Legacy').get()).data().password,'test only');
      await prepareProfiles({db,pageSize:1,apply:true});
      assert.deepEqual((await db.doc('users/Player').get()).data(),{username:'Player',wins:24});
      assert.deepEqual((await db.doc('users/Legacy').get()).data(),{username:'Legacy'});
    }finally{await app.delete();}
    await assertSucceeds(register(alice,'a','Alice'));
    await assertSucceeds(register(bob,'b','Bobby'));
    await assertSucceeds(updateDoc(profile,{displayName:'Sun',favoriteGames:['abc']}));
    assert.equal((await playerSession({uid:'a',emailVerified:true},async (...path)=>(await getDoc(doc(alice,...path))).data())).name,'Alice');
    await assertSucceeds(getDocs(collection(guest,'users')));
    await assertFails(register(guest,'g','GuestOne'));
    await assertFails(register(client('u',false),'u','Unverified'));
    await assertFails(register(client('u'),'a','Foreign'));
    await assertFails(register(client('u'),'u','ALICE'));
    await assertFails(register(client('u'),'u','Legacy'));
    await assertFails(register(client('u'),'u','legacy'));
    await assertFails(register(alice,'a','Another'));
    await assertFails(setDoc(doc(client('f'),'factionForgeAccounts/f'),{verified:true,username:'Fake',uid:'f'}));
    await assertFails(getDoc(doc(bob,'factionForgeAccounts/a')));
    await assertFails(updateDoc(doc(bob,'users/Alice'),{bio:'other'}));
    await assertFails(updateDoc(doc(guest,'users/Legacy'),{chatAuthUid:'g'}));
    for(const patch of [{password:'no'},{email:'no'},{chatAuthUid:'b'},{username:'Bobby'},{ranked:{other:{rating:2500}}},{crowncouncilElo:2500},{'gameStats.trashTactics.rating':2500}])
      await assertFails(updateDoc(profile,patch));
    await assertFails(setDoc(doc(bob,'users/Alice/saves/slot'),{value:1}));
    await assertSucceeds(setDoc(doc(alice,'users/Alice/saves/slot'),{value:1}));
    await admin('lobbies/testRoom',{host:'Alice'});
    await assertSucceeds(setDoc(doc(alice,'lobbyInvites/one'),{lobbyId:'testRoom',fromUsername:'Alice',toUsername:'Bobby'}));
    const {query,where}=require('firebase/firestore');
    await assertSucceeds(getDocs(query(collection(bob,'lobbyInvites'),where('toUsername','==','Bobby'))));
    await assertSucceeds(getDocs(query(collection(alice,'lobbyInvites'),where('fromUsername','==','Alice'))));
    await assertFails(getDoc(doc(guest,'lobbyInvites/one')));
    const msg={username:'Alice',text:'test',type:'message'};
    await assertSucceeds(setDoc(doc(alice,'chat/one'),msg));
    await assertFails(setDoc(doc(bob,'chat/two'),msg));
    const dm={...msg,type:'private',senderUid:'a',recipientUid:'b',privateTo:'Bobby',participantUids:['a','b']};
    await assertSucceeds(setDoc(doc(alice,'privateChat/one'),dm));
    await assertFails(setDoc(doc(alice,'privateChat/two'),{...dm,participantUids:['a','g']}));
    await assertFails(getDoc(doc(guest,'privateChat/one')));
    console.log('Player account, privacy and ranked rules passed.');
  } finally {await env.cleanup();}
})().catch(error=>{console.error(error);process.exitCode=1;});
