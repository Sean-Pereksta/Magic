// Run with node --test against the Firestore emulator configured with firestore.rules.
const test=require('node:test');
const {initializeTestEnvironment,assertFails,assertSucceeds}=require('@firebase/rules-unit-testing');
const {collection,doc,query,where,orderBy,limit,getDocs,getDoc,setDoc,updateDoc,
  deleteDoc,serverTimestamp,Timestamp,deleteField}=require('firebase/firestore');

test('only fresh open seats are joinable and only the current golfer posts a stroke',async t=>{
  const {openRoom,makeCode,joinRoom,nextShot,ttl}=await import('../match.mjs');
  const endpoint=process.env.FIRESTORE_EMULATOR_HOST;
  if(!endpoint)throw Error('Start the Firestore emulator before running this test');
  const [host,port]=endpoint.split(':');
  const env=await initializeTestEnvironment({projectId:'demo-arcane',firestore:{host,port:Number(port)}});
  t.after(()=>env.cleanup());
  const db=uid=>(uid?env.authenticatedContext(uid):env.unauthenticatedContext()).firestore();
  const code=makeCode(),seat=uid=>doc(db(uid),'arcaneDuels',code);
  const a=seat('a'),b=seat('b'),c=seat('c');
  const room=openRoom('a','Alice',18,serverTimestamp());
  await assertFails(setDoc(seat(null),room));
  await assertFails(setDoc(c,room));
  await assertFails(setDoc(a,{...room,deck:'custom'}));
  await assertFails(setDoc(a,{...room,course:2}));
  await assertSucceeds(setDoc(a,room));
  await assertSucceeds(updateDoc(a,{updated:serverTimestamp(),listed:serverTimestamp()}));
  const directory=collection(db('b'),'arcaneDuels');
  const list=query(directory,where('listed','>',Timestamp.fromMillis(Date.now()-ttl)),orderBy('listed','desc'),limit(40));
  await assertSucceeds(getDocs(list));
  await assertFails(getDocs(directory));
  const open=(await getDoc(b)).data();
  const join=joinRoom(open,'b','Bob',serverTimestamp(),deleteField());
  await assertFails(updateDoc(c,join));
  await assertFails(updateDoc(b,{...join,seed:room.seed+1}));
  await assertFails(updateDoc(b,{...join,listed:serverTimestamp()}));
  await assertSucceeds(updateDoc(b,join));
  await assertFails(getDoc(c));
  await assertFails(deleteDoc(a));
  await assertFails(updateDoc(c,{phase:'closed',turn:1,updated:serverTimestamp()}));
  await assertFails(updateDoc(b,join));
  const start=(await getDoc(a)).data();
  const shot={club:0,power:100,cards:'1,10',ball:1,balls:1,aim:'123456',end:'ab1234',trail:'x'.repeat(264),
    left:153,lie:'Rough',total:1,penalty:0,putts:0,done:false};
  const first=nextShot(start,'a',0,shot,serverTimestamp());
  await assertFails(updateDoc(b,first));
  await assertFails(updateDoc(a,{...first,b:first.a}));
  for(const patch of [{total:0},{cards:'99'},{trail:'invalid'},{done:true},{seq:7},{extra:true}])
    await assertFails(updateDoc(a,{...first,a:{...first.a,...patch}}));
  await assertSucceeds(updateDoc(a,first));
  await assertFails(updateDoc(a,first));
  const finish={...shot,lie:'Green',putts:2,total:3,left:0,done:true};
  await assertSucceeds(updateDoc(b,nextShot((await getDoc(b)).data(),'b',1,finish,serverTimestamp())));
  const third=nextShot((await getDoc(a)).data(),'a',2,{...shot,total:2},serverTimestamp());
  await assertFails(updateDoc(a,{...third,turn:1}));
  await assertSucceeds(updateDoc(a,third));
  await assertSucceeds(updateDoc(a,nextShot((await getDoc(a)).data(),'a',3,{...finish,total:5},serverTimestamp())));
  await assertFails(updateDoc(b,{phase:'closed',turn:1,updated:serverTimestamp()}));
  const expired=makeCode(),old=Timestamp.fromMillis(Date.now()-ttl*2);
  await env.withSecurityRulesDisabled(ctx=>setDoc(doc(ctx.firestore(),'arcaneDuels',expired),{...open,listed:old}));
  await assertFails(updateDoc(doc(db('b'),'arcaneDuels',expired),join));
  await assertSucceeds(deleteDoc(doc(db('a'),'arcaneDuels',expired)));
});
