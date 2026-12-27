// Run with node --test against the Firestore emulator configured with firestore.rules.
const test=require('node:test');
const {initializeTestEnvironment,assertFails,assertSucceeds}=require('@firebase/rules-unit-testing');
const {collection,doc,query,where,orderBy,limit,getDocs,getDoc,setDoc,updateDoc,
  deleteDoc,serverTimestamp,Timestamp,deleteField}=require('firebase/firestore');

test('nine-hole matches guard seats, simultaneous play, shopping and totals',async t=>{
  const assert=require('node:assert/strict');
  const {openRoom,makeCode,joinRoom,nextShot,commitShot,ttl,choose,advance,deadline,shopOpens,score}=await import('../match.mjs');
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
  await assertSucceeds(updateDoc(a,{listed:serverTimestamp()}));
  const directory=collection(db('b'),'arcaneDuels');
  const list=query(directory,where('listed','>',Timestamp.fromMillis(Date.now()-ttl)),orderBy('listed','desc'),limit(40));
  await assertSucceeds(getDocs(list));
  await assertFails(getDocs(directory));
  const open=(await getDoc(b)).data();
  const join=joinRoom(open,'b','Bob',deleteField());
  await assertFails(updateDoc(c,join));
  await assertFails(updateDoc(b,{...join,seed:room.seed+1}));
  await assertFails(updateDoc(b,{...join,listed:serverTimestamp()}));
  await assertSucceeds(updateDoc(b,join));
  await assertFails(getDoc(c));
  await assertFails(deleteDoc(a));
  await assertFails(updateDoc(c,{phase:'closed',quit:1}));
  await assertFails(updateDoc(b,join));
  const start=(await getDoc(a)).data();
  const shot={club:0,power:100,cards:'1,10',ball:1,balls:1,aim:'123456',end:'ab1234',trail:'x'.repeat(264),
    left:153,lie:'Rough',total:1,penalty:0,putts:0,done:false};
  const first=nextShot(start,'a',0,0,shot,serverTimestamp());
  await assertFails(updateDoc(b,first));
  await assertFails(updateDoc(a,{...first,b:first.a}));
  for(const patch of [{total:0},{cards:'99'},{trail:'invalid'},{done:true},{seq:7},{extra:true}]){
    const forged={...first.a.shots[0],...patch};
    await assertFails(updateDoc(a,{a:{...first.a,shots:[forged]}}));
  }
  const live=async()=>(await getDoc(a)).data();
  await assertSucceeds(updateDoc(b,{pb:'0/0/2/90/1,3/aim'}));
  await assertFails(updateDoc(a,{pb:'0/0/0/100//aim'}));
  await assertSucceeds(updateDoc(a,first));
  await assertFails(updateDoc(a,{a:{...first.a,shots:[...first.a.shots,{...shot,seq:2,total:2}]}}));
  const second=nextShot(start,'b',0,0,shot,serverTimestamp());
  await assertSucceeds(updateDoc(b,second));
  const finish={...shot,lie:'Green',putts:1,total:3,left:0,done:true};
  const end=nextShot(await live(),'a',0,1,finish,serverTimestamp());
  await assertFails(updateDoc(a,{a:{...end.a,gold:990}}));
  // Force the first golfer to finish between the second golfer's read and write.
  let attempts=0;
  await commitShot(async build=>{
    const update=build(await live());
    if(++attempts===1)await assertSucceeds(updateDoc(a,end));
    await updateDoc(b,update);
  },'b',0,1,finish,serverTimestamp());
  assert.equal(attempts,2);
  let d=await live();
  assert.equal(d.phase,'shop');
  await assertFails(updateDoc(a,advance(d,0,deadline(d))));
  await assertFails(updateDoc(a,{a:{...d.a,cart:[999]}}));
  await assertFails(updateDoc(a,choose(d,'a',0,12,shopOpens(d))));
  const age=async ms=>env.withSecurityRulesDisabled(ctx=>updateDoc(doc(ctx.firestore(),'arcaneDuels',code),
    {shopAt:Timestamp.fromMillis(Date.now()-ms)}));
  await age(6000);
  d=await live();
  await assertFails(updateDoc(a,{a:{...d.a,cart:[12,12]}}));
  await assertFails(updateDoc(a,{a:{...d.a,cart:[12,10,3,16,18,28]}}));
  await assertFails(updateDoc(a,{a:{...d.a,deck:[12]}}));
  await assertSucceeds(updateDoc(a,choose(d,'a',0,12)));
  await assertSucceeds(updateDoc(b,choose(d,'b',0,16)));
  await assertSucceeds(updateDoc(a,choose(await live(),'a',0,null)));
  await assertFails(updateDoc(a,{a:{...(await live()).a,cart:[]}}));
  await assertFails(updateDoc(a,advance(await live(),0,deadline(d))));
  await assertSucceeds(updateDoc(b,choose(await live(),'b',0,null)));
  const next=advance(await live(),0);
  await assertFails(updateDoc(b,{...next,b:{...next.b,gold:999}}));
  await assertSucceeds(updateDoc(b,next));
  assert.deepEqual((await live()).a.deck,[12]);
  assert.deepEqual((await live()).b.deck,[16]);
  for(let hole=1;hole<9;hole++){
    d=await live();
    assert.equal(d.hole,hole);
    const alpha=nextShot(d,'a',hole,0,{...finish,cards:'12',total:2},serverTimestamp());
    await assertSucceeds(updateDoc(a,alpha));
    await assertSucceeds(updateDoc(b,nextShot(await live(),'b',hole,0,{...finish,cards:'16',putts:2},serverTimestamp())));
    if(hole<8){
      await age(36000);
      d=await live();
      await assertFails(updateDoc(b,{b:{...d.b,cart:[12]}}));
      await assertSucceeds(updateDoc(a,advance(d,hole)));
    }
  }
  d=await live();
  assert.equal(d.phase,'done');
  assert.equal(score(d.a),19);assert.equal(score(d.b),27);
  await assertFails(updateDoc(a,{phase:'closed',quit:0}));
  const expired=makeCode(),old=Timestamp.fromMillis(Date.now()-ttl*2);
  await env.withSecurityRulesDisabled(ctx=>setDoc(doc(ctx.firestore(),'arcaneDuels',expired),{...open,listed:old}));
  await assertFails(updateDoc(doc(db('b'),'arcaneDuels',expired),join));
  await assertSucceeds(deleteDoc(doc(db('a'),'arcaneDuels',expired)));
});
