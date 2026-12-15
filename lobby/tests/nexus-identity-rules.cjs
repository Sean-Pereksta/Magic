const { initializeTestEnvironment, assertSucceeds:yes, assertFails:no } = require('@firebase/rules-unit-testing');
const { doc, updateDoc, setDoc, setLogLevel } = require('firebase/firestore');
const { readFileSync } = require('node:fs');
(async()=>{
  if (!/^127\.0\.0\.1:\d+$/.test(process.env.FIRESTORE_EMULATOR_HOST||'')) throw Error('Local emulator required');
  const env=await initializeTestEnvironment({projectId:'demo-arcade',firestore:{rules:readFileSync('firestore.rules','utf8')}});
  try {
    setLogLevel('silent');
    const uid='nexus-a', username='NexusAlice', binding={uid,username,verified:true};
    const profile=db=>doc(db,'users',username);
    const actor=id=>profile(env.authenticatedContext(id,{email_verified:true,firebase:{sign_in_provider:'password'}}).firestore());
    await env.withSecurityRulesDisabled(async ctx=>{
      const db=ctx.firestore();
      await setDoc(doc(db,'factionForgeAccounts',uid),binding);
      await setDoc(doc(db,'factionForgeNames',username),binding);
      await setDoc(profile(db),{username,chatAuthUid:uid,gameStats:{trashTactics:{rating:1220,games:7,bestRating:1440}},crowncouncilElo:1500,crowncouncilRanked:{bestRating:2114}});
    });
    const alice=actor(uid);
    const equip=(portrait,border,ref=alice)=>updateDoc(ref,{nexus:{portrait,border}});
    await yes(equip(0,-1));
    await yes(equip(-1,0));
    await yes(equip(10,4));
    await yes(equip(13,1));
    await yes(updateDoc(alice,{bio:'Welcome'}));
    await no(equip(10,4,actor('nexus-b')));
    await no(equip(11,4));
    await no(equip(13,5));
    await no(equip(14,1));
    await no(equip(10,2));
    await no(equip(0,6));
    await no(equip(0.4,0));
    await no(equip('0',0));
    await no(updateDoc(alice,{nexus:{portrait:0,border:0,owned:true}}));
    await no(updateDoc(alice,{'gameStats.trashTactics.bestRating':9999}));
    await no(updateDoc(alice,{'crowncouncilRanked.bestRating':9999}));
    await no(updateDoc(alice,{'crowncouncilRanked.wins':9999}));
    console.log('Verified ranked cosmetic ownership, tier gates, peak retention and immutable scores.');
  }finally{await env.cleanup()}
})().catch(err=>{console.error(err);process.exitCode=1});

