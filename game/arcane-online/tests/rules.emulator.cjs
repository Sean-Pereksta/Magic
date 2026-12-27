// Run with node --test against the Firestore emulator configured with firestore.rules.
const test=require('node:test');
const {initializeTestEnvironment,assertFails,assertSucceeds}=require('@firebase/rules-unit-testing');
const {collection,doc,query,where,orderBy,limit,getDocs,getDoc,setDoc,updateDoc,
  deleteDoc,serverTimestamp,Timestamp,deleteField}=require('firebase/firestore');

test('nine-hole matches guard seats, simultaneous play, shopping and totals',async t=>{
  const assert=require('node:assert/strict');
  const {openRoom,makeCode,joinRoom,nextShot,commitShot,ttl,readyUp,advance,deadline,shopOpens,score}=await import('../match.mjs');
  const endpoint=process.env.FIRESTORE_EMULATOR_HOST;
  if(!endpoint)throw Error('Start the Firestore emulator before running this test');
  const [host,port]=endpoint.split(':');
  const env=await initializeTestEnvironment({projectId:'demo-arcane',firestore:{host,port:Number(port)}});
  t.after(()=>env.cleanup());
  const db=uid=>(uid?env.authenticatedContext(uid):env.unauthenticatedContext()).firestore();
  const code=makeCode(),seat=uid=>doc(db(uid),'arcaneDuels',code);
  const a=seat('a'),b=seat('b'),c=seat('c');
  const room=openRoom('a','Alice',18,serverTimestamp(),2);
  await assertFails(setDoc(seat(null),room));
  await assertFails(setDoc(c,room));
  await assertFails(setDoc(a,{...room,deck:'custom'}));
  await assertFails(setDoc(a,{...room,course:2}));
  await assertFails(setDoc(a,{...room,a:{...room.a,hero:3}}));
  await assertSucceeds(setDoc(a,room));
  await assertSucceeds(updateDoc(a,{listed:serverTimestamp()}));
  const directory=collection(db('b'),'arcaneDuels');
  const list=query(directory,where('listed','>',Timestamp.fromMillis(Date.now()-ttl)),orderBy('listed','desc'),limit(40));
  await assertSucceeds(getDocs(list));
  await assertFails(getDocs(directory));
  const open=(await getDoc(b)).data();
  const join=joinRoom(open,'b','Bob',deleteField(),1);
  await assertFails(updateDoc(b,{...join,b:{...join.b,hero:3}}));
  await assertFails(updateDoc(b,{...join,a:join.b}));
  await assertFails(updateDoc(c,join));
  await assertFails(updateDoc(b,{...join,seed:room.seed+1}));
  await assertFails(updateDoc(b,{...join,listed:serverTimestamp()}));
  await assertSucceeds(updateDoc(b,join));
  await assertFails(getDoc(c));
  await assertFails(deleteDoc(a));
  await assertFails(updateDoc(c,{phase:'closed',quit:1}));
  await assertFails(updateDoc(b,join));
  const start=(await getDoc(a)).data();
  assert.equal(start.a.hero,2);assert.equal(start.b.hero,1);
  const shot={club:0,power:100,cards:'1,10,99,104,141',ball:1,balls:1,aim:'123456',end:'ab1234',trail:'x'.repeat(264),
    left:153,lie:'Rough',total:1,penalty:0,putts:0,done:false};
  const first=nextShot(start,'a',0,0,shot,serverTimestamp());
  await assertFails(updateDoc(b,first));
  await assertFails(updateDoc(a,{...first,b:first.a}));
  for(const patch of [{total:0},{cards:'11'},{cards:'142'},{cards:'1,0'},{trail:'invalid'},{done:true},{seq:7},{extra:true}]){
    const forged={...first.a.shots[0],...patch};
    await assertFails(updateDoc(a,{a:{...first.a,shots:[forged]}}));
  }
  const live=async()=>(await getDoc(a)).data();
  await assertSucceeds(updateDoc(b,{pb:'0/0/2/90/1,3/aim'}));
  await assertFails(updateDoc(a,{pb:'0/0/0/100//aim'}));
  await assertFails(updateDoc(a,{a:{...first.a,hero:0}}));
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
  await assertFails(updateDoc(a,readyUp(d,'a',0,shopOpens(d))));
  const age=async ms=>env.withSecurityRulesDisabled(ctx=>updateDoc(doc(ctx.firestore(),'arcaneDuels',code),
    {shopAt:Timestamp.fromMillis(Date.now()-ms)}));
  await age(40000);
  d=await live();
  await assertFails(updateDoc(a,advance(d,0,deadline(d))));
  await assertFails(updateDoc(a,{a:{...d.a,hero:0,ready:true}}));
  await assertFails(updateDoc(a,{a:{...d.a,gold:999,ready:true}}));
  await assertFails(updateDoc(a,readyUp(d,'b',0)));
  await assertSucceeds(updateDoc(a,readyUp(d,'a',0)));
  await assertFails(updateDoc(a,{a:d.a}));
  await assertFails(updateDoc(a,advance(await live(),0,deadline(d))));
  await assertSucceeds(updateDoc(b,readyUp(await live(),'b',0)));
  const next=advance(await live(),0);
  await assertFails(updateDoc(b,{...next,b:{...next.b,hero:0}}));
  await assertFails(updateDoc(b,{...next,a:{...next.a,scores:[1]}}));
  await assertSucceeds(updateDoc(b,next));
  assert.equal((await live()).a.hero,2);
  assert.equal((await live()).b.hero,1);
  for(let hole=1;hole<9;hole++){
    d=await live();
    assert.equal(d.hole,hole);
    const alpha=nextShot(d,'a',hole,0,{...finish,cards:'12',total:2},serverTimestamp());
    await assertSucceeds(updateDoc(a,alpha));
    await assertSucceeds(updateDoc(b,nextShot(await live(),'b',hole,0,{...finish,cards:'16',putts:2},serverTimestamp())));
    if(hole<8){
      await age(126000);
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

  // An already-open tab on the previous release must still be able to play.
  const oldCode=makeCode(),oldHost=doc(db('a'),'arcaneDuels',oldCode),guest=doc(db('b'),'arcaneDuels',oldCode);
  const oldSeat={shots:[],scores:[],gold:75,deck:[],cart:[],ready:false};
  await assertSucceeds(setDoc(oldHost,{...room,a:oldSeat,b:oldSeat}));
  const {b:unused,...oldJoin}=join;
  await assertFails(updateDoc(guest,join));
  await assertSucceeds(updateDoc(guest,oldJoin));
  const before=(await getDoc(oldHost)).data();
  const oldFinish={...finish,total:2};
  const firstFinisher=nextShot(before,'a',0,0,oldFinish,serverTimestamp());
  firstFinisher.a.gold=110;
  await assertSucceeds(updateDoc(oldHost,firstFinisher));
  const secondFinisher=nextShot((await getDoc(guest)).data(),'b',0,0,oldFinish,serverTimestamp());
  secondFinisher.b.gold=110;
  await assertSucceeds(updateDoc(guest,secondFinisher));
  await env.withSecurityRulesDisabled(ctx=>updateDoc(doc(ctx.firestore(),'arcaneDuels',oldCode),
    {shopAt:Timestamp.fromMillis(Date.now()-36000)}));
  const oldMatch=(await getDoc(oldHost)).data();
  await assertSucceeds(updateDoc(oldHost,advance(oldMatch,0,deadline(oldMatch))));
});
