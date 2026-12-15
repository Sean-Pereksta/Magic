// Run with the same local Firestore emulator as player-rules.cjs.
const { initializeTestEnvironment, assertSucceeds:ok, assertFails:no } = require('@firebase/rules-unit-testing');
const { doc, getDoc, deleteDoc, setDoc, updateDoc, writeBatch, getDocs, collection,
  query, limit, orderBy, increment, serverTimestamp:now, setLogLevel } = require('firebase/firestore');
const { readFileSync } = require('node:fs');
(async()=>{
  if (!/^127\.0\.0\.1:\d+$/.test(process.env.FIRESTORE_EMULATOR_HOST||'')) throw Error('Local emulator required');
  const env=await initializeTestEnvironment({projectId:'demo-arcade',firestore:{rules:readFileSync('firestore.rules','utf8')}});
  try {
    setLogLevel('silent');
    const client=(uid,verified=true,admin=false)=>env.authenticatedContext(uid,
      {admin,email_verified:verified,firebase:{sign_in_provider:verified?'password':'anonymous'}}).firestore();
    const a=client('forum-a'), b=client('forum-b'), guest=client('forum-guest',false), mod=client('forum-mod',true,true);
    const id=doc(collection(a,'forumTopics')).id, reply=doc(collection(a,'forumTopics')).id;
    const path='forumTopics/'+id, ref=d=>doc(d,path), child=(db,s)=>doc(db,path+'/'+s);
    await env.withSecurityRulesDisabled(async ctx=>{
      const db=ctx.firestore();
      for(const [uid,username] of [['forum-a','ForumAlice'],['forum-b','ForumBob']]){
        const data={uid,username,verified:true};
        await setDoc(doc(db,'factionForgeAccounts',uid),data);
        await setDoc(doc(db,'factionForgeNames',username),data);
        await deleteDoc(doc(db,'forumClocks',username));
      }
    });
    const topic={title:'Advice',board:'cat',category:'Strategy',body:'Test',author:'ForumAlice',
      activity:now(),createdAt:now(),replies:0,lastReply:'',locked:false,pinned:false,removed:false};
    function post(db,patch={}){
      const batch=writeBatch(db);
      batch.set(doc(db,'forumClocks/ForumAlice'),{at:now(),topic:id,post:'topic'});
      batch.set(ref(db),{...topic,...patch});
      return batch.commit();
    }
    await no(getDocs(collection(env.unauthenticatedContext().firestore(),'forumTopics')));
    await no(post(guest));await no(post(b));
    for(const bad of [{title:'  '},{board:'../admin'},{pinned:true},{locked:true},{body:'x'.repeat(3001)},
      {createdAt:new Date(1)},{replies:1},{extra:'no'},{author:'ForumBob'},{removed:true}]) await no(post(a,bad));
    await ok(post(a));await ok(getDocs(query(collection(guest,'forumTopics'),orderBy('activity','desc'),limit(40))));
    await no(updateDoc(ref(a),{title:'bad'}));
    await no(updateDoc(ref(a),{author:'ForumBob'}));await no(updateDoc(ref(b),{locked:true}));
    const bump={activity:now(),replies:increment(1),lastReply:reply};
    await no(updateDoc(ref(b),bump));
    const respond=()=>{
      const batch=writeBatch(b);
      batch.set(doc(b,'forumClocks/ForumBob'),{at:now(),topic:id,post:reply});
      batch.set(child(b,'replies/'+reply),{author:'ForumBob',createdAt:now(),body:'Try this',removed:false});
      batch.update(ref(b),bump);
      return batch.commit();
    };
    await ok(updateDoc(ref(mod),{locked:true,pinned:true}));await no(respond());
    await ok(updateDoc(ref(mod),{locked:false}));await ok(respond());
    await no(updateDoc(ref(b),bump));await no(respond());
    await ok(getDocs(query(collection(ref(guest),'replies'),orderBy('createdAt'),limit(40))));
    const heart='hearts/'+reply+'-ForumAlice',data={post:reply,author:'ForumAlice'};
    await ok(setDoc(child(a,heart),data));await no(setDoc(child(a,heart),data));
    await no(deleteDoc(child(b,heart)));await ok(deleteDoc(child(a,heart)));
    const shelf='forumShelves/ForumAlice/entries/bookmarks-'+id;
    await ok(setDoc(doc(a,shelf),{kind:'bookmarks',at:now(),target:id}));
    await no(getDoc(doc(b,shelf)));await no(deleteDoc(doc(b,shelf)));
    const report='forumReports/'+id+'-'+reply+'-ForumAlice';
    await ok(setDoc(doc(a,report),{topic:id,post:reply,by:'ForumAlice',at:now(),reason:'Spam'}));
    await no(getDoc(doc(b,report)));await ok(getDoc(doc(mod,report)));await ok(deleteDoc(doc(mod,report)));
    await no(setDoc(doc(a,'forumSuspensions/ForumBob'),{at:now()}));
    await ok(setDoc(doc(mod,'forumSuspensions/ForumBob'),{at:now()}));
    await no(setDoc(child(b,'hearts/topic-ForumBob'),{post:'topic',author:'ForumBob'}));
    await ok(deleteDoc(doc(mod,'forumSuspensions/ForumBob')));
    const removal={removed:true,body:'[Removed]'};
    await no(updateDoc(child(a,'replies/'+reply),removal));await ok(updateDoc(child(mod,'replies/'+reply),removal));
    await no(updateDoc(child(b,'replies/'+reply),{removed:false,body:'Again'}));
    await ok(updateDoc(ref(a),{...removal,title:'[Removed]',locked:true,pinned:false}));
    console.log('Forum rules passed');
  } finally {await env.cleanup()}
})().catch(e=>{console.error(e);process.exitCode=1});
