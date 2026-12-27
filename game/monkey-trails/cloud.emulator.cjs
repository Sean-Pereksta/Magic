// Run with npm run test:monkey-trails:cloud. Only loopback emulators are accepted.
// Two independent SDKs each sign in through Auth and use the actual Firestore adapter.
const assert=require('node:assert/strict');
const {randomUUID}=require('node:crypto');
const {initializeApp,deleteApp}=require('firebase/app');
const A=require('firebase/auth'),f=require('firebase/firestore');

function endpoint(name){
  const match=/^(127\.0\.0\.1|localhost):(\d+)$/.exec(process.env[name]||'');
  assert.ok(match,'Start local Firebase emulators first. Missing loopback endpoint '+name);
  return {host:match[1],port:Number(match[2])};
}
function deviceStorage(){
  const rows=new Map();
  return {getItem:key=>rows.get(key)??null,setItem:(key,data)=>rows.set(key,String(data)),removeItem:key=>rows.delete(key)};
}
const projectId='demo-monkey-trails',authHost=endpoint('FIREBASE_AUTH_EMULATOR_HOST'),fire=endpoint('FIRESTORE_EMULATOR_HOST');
const live=[];
async function device(S,label,signIn=true){
  const app=initializeApp({projectId,apiKey:'demo-key',appId:'demo-monkey-trails'},label);
  const auth=A.getAuth(app);
  A.connectAuthEmulator(auth,'http://'+authHost.host+':'+authHost.port,{disableWarnings:true});
  const db=f.getFirestore(app);
  f.connectFirestoreEmulator(db,fire.host,fire.port);
  live.push({app,db});
  if(signIn)await A.signInAnonymously(auth);
  const adapter=S.createFirebaseAdapter({db,f,auth}),storage=deviceStorage(),messages=[];
  const openVault=()=>new S.Vault(message=>messages.push(message),storage,async()=>adapter);
  return {db,auth,adapter,storage,messages,openVault,vault:openVault()};
}
const flush=async d=>{
  assert.equal(await d.vault.flushCloud({timeoutMs:18000}),true,JSON.stringify(d.messages.slice(-2)));
  assert.equal(d.vault.dirty,false);
};
async function main(){
  const [S,C,W,J,T,E]=await Promise.all(['storage','core','workshop','journeys','trail-ledger','local-events'].map(id=>import('./'+id+'.mjs')));
  const [a,b,guest]=await Promise.all([device(S,'creek'),device(S,'dawn'),device(S,'guest',false)]);
  assert.ok(a.auth.currentUser.isAnonymous&&b.auth.currentUser.isAnonymous);
  assert.notEqual(a.auth.currentUser.uid,b.auth.currentUser.uid);
  const name='Grove '+randomUUID().slice(0,8),password=randomUUID();
  const first=await a.vault.open(name,password,{create:true,mode:'gps',species:'capuchin'});
  await flush(a);
  const id=a.vault.id;
  assert.equal(a.vault.base,1);
  await assert.rejects(guest.adapter.read(id),{code:'permission-denied'});
  await assert.rejects(b.openVault().open(name,randomUUID()),/did not unlock/);
  await assert.rejects(b.openVault().open(name,password,{create:true}),/already has/);
  await a.vault.saveDeviceData('radar',{lat:11.23456,lon:-15.789});
  const body=await a.adapter.read(id);
  assert.deepEqual(Object.keys(body).sort(),['cipher','format','iv','revision','saleIds','salt','scoreIds','updatedAt']);
  assert.ok(!JSON.stringify(body).includes(name));
  assert.equal((await a.vault.loadDeviceData('radar')).lat,11.23456);
  console.log('ok  Anonymous Auth, signed-out denial, duplicate name, password, encrypted save, device-only target');

  // Use the real reducers. The test grants the materials and elapsed distance
  // to avoid hours of walking, then plays and redeems all regional activities.
  const lead=first.run.monkey;
  lead.level=10;
  lead.training=9999;
  lead.hp=C.stats(lead).hp;
  first.run.fruit=1000;
  for(const t in first.run.essence)first.run.essence[t]=500;
  for(const type of ['leaf','storm','storm'])C.evolve(first,type,lead.id);
  assert.equal(lead.stage,3);
  let last;
  for(const {id,index} of J.journeyBook(first)){
    J.recordJourney(first,id,J.JOURNEY*12);
    for(let i=0;i<12;i++)J.claimDestination(first,id,i,i%3);
    for(let i=0;i<6;i++){
      const play=E.startEvent(first,id);
      if(play.kind==='m')for(const symbol of new Set(play.cards))for(const [j,value] of play.cards.entries())if(value===symbol)E.playEvent(play,j);
      if(play.kind==='l')for(let j=0;j<8&&!play.done;j++)E.playEvent(play,E.lampHint(play.lights));
      if(play.kind==='r')for(let j=0;j<30&&!play.done;j++)E.playEvent(play,E.waterHint(play));
      if(play.kind==='p')for(let j=0;j<6&&!play.done;j++)for(const k of E.muralHint(play))E.playEvent(play,k);
      if(play.kind==='w')for(let j=0;j<20&&!play.done;j++)E.playEvent(play,0);
      if(play.kind==='e')for(const note of play.notes)E.playEvent(play,note);
      assert.ok(play.done,play.title);
      E.finishEvent(first,play);
      last=play;
    }
    const item=W.RELICS[index].id;
    for(let i=0;i<W.MAX_RELIC;i++)W.makeRecipe(first,{id:item,sequence:W.recipe(first,item).sequence,wear:!index?lead.id:null});
  }
  const station=J.journeyBook(first)[0].id,supply=W.SUPPLIES[0].id;
  J.recordJourney(first,station,J.JOURNEY*4);
  for(let i=12;i<16;i++)J.claimDestination(first,station,i,0);
  W.makeRecipe(first,{id:supply,station,count:2,sequence:W.recipe(first,supply,station).sequence});
  W.pinRecipe(first,supply,station);
  T.earnSeeds(first,999);
  for(let i=0;i<10;i++)for(const root of T.career(first).roots)T.purchaseRoot(first,root.id,i);
  assert.equal(T.career(first).rank,40);
  const c=T.contracts(first)[0];
  for(const [key,amount] of Object.entries(c.needs))T.recordTrail(first,key,amount);
  T.resolveContract(first,0,c.step);

  // Stress one saved, fully trained individual per species. Public equipment
  // and earned single-player relics have separate ownership records.
  for(const [species,info] of Object.entries(C.SPECIES)){
    if(species===lead.species)continue;
    const member=structuredClone(lead);
    member.id='collected-'+species;
    member.species=species;
    member.nickname=info.name.slice(0,20);
    member.level=C.CONFIG.maxLevel;
    member.learned=[];
    member.loadout=['strike','brace','breathe'];
    member.equipmentCopies={};
    delete member.trailRelic;
    C.syncProgression(member);
    member.hp=C.stats(member).hp;
    first.collection[member.id]=member;
  }
  const roster=Object.keys(first.collection);
  const D=await import('./deep-journal.mjs');
  const host='collected-nacreon',partner='collected-vitreus';
  C.setParty(first,[lead.id,host,roster[1]]);
  D.attach(first,host,partner);
  assert.equal(D.rider(first,first.collection[host]).id,partner);
  const gear=await import('./equipment-inventory.mjs');
  const copy=gear.awardGearCopy(first,'bambooKnuckles');
  gear.assignEquipment(first,copy.copyId,lead.id,'weapon');
  const sales=await import('./monkey-sales.mjs');
  first.collection.extra={...structuredClone(first.collection[roster.at(-1)]),id:'extra'};
  const receipt=sales.sellMonkey(first,'extra',{confirmUltra:true});
  assert.ok(receipt.operationId);

  // Bring the save to the last open page. Unlock it with the same batch
  // action a player uses, then sync the decision and a newly pinned task.
  const [Board,Book,Region]=await Promise.all(['quest-board','chronicle','regional-adventures'].map(id=>import('./'+id+'.mjs')));
  first.world.totalDistance=310000;
  C.landProgress(first);
  const rows=Region.normalizeAdventures(first).regions;
  for(const region of Region.REGION_ADVENTURES){
    const index=region.id===station?Book.PAGES-1:Book.PAGES;
    const row=rows[region.id];
    row.claimed=region.steps.slice(0,index).map(t=>t.id);
    row.stepId=region.steps[index]?.id||null;
    row.current=region.steps[index]?.goal||0;
  }
  Book.markRead(first,Book.INTRO);
  Book.setQuiet(first,true);
  for(let i=0;i<Book.chapters.length;i++)Book.decide(first,Book.pageKey(i,Book.CHOICE),i%2);
  const ready=Board.questBoard(first,station).ready;
  assert.ok(ready.some(t=>t.kind==='chapter'));
  const keys=ready.map(t=>t.key);
  const receipts=Board.collectBoard(first,station,keys);
  assert.deepEqual(receipts.map(t=>t.key),keys);
  Book.decide(first,Book.FINALE,1);
  J.recordJourney(first,station,J.STAGE*2+.1);
  assert.equal(Book.readLetter(first,0).sender,'Nera');
  const pin=Board.questBoard(first,station).tasks.find(t=>t.kind==='challenge'&&!t.claimed&&!t.ready);
  assert.ok(pin);
  Board.trackOnBoard(first,station,pin.key);
  C.validate(first);
  await a.vault.checkpoint(first,true);
  await flush(a);
  const record=await a.adapter.read(id);
  assert.ok(record.cipher.length<1000000);
  assert.equal(record.saleIds.length,1);
  const sale=await f.getDocFromServer(f.doc(a.db,...S.ROOT,'sale_operations',record.saleIds[0]));
  assert.equal(sale.data().saveId,id);
  const second=await b.vault.open(name,password);
  assert.equal(await b.vault.loadDeviceData('radar'),null);
  assert.equal(Object.keys(second.collection).length,Object.keys(C.SPECIES).length);
  assert.equal(D.rider(second,second.collection[host]).id,partner);
  assert.equal(second.run.monkey.stage,3);
  assert.equal(second.run.monkey.mastery,'storm');
  assert.equal(second.run.monkey.trailRelic.level,W.MAX_RELIC);
  assert.equal(second.run.monkey.equipment.weapon,'bambooKnuckles');
  assert.deepEqual(second.meta.journeys,first.meta.journeys);
  assert.deepEqual(second.meta.workshop,first.meta.workshop);
  assert.deepEqual(second.meta.trailLedger,first.meta.trailLedger);
  assert.deepEqual(second.meta.monkeySales,first.meta.monkeySales);
  assert.equal(second.collection.extra,undefined);
  assert.ok(E.localEvents(second).every(r=>r.won===63));
  assert.ok(J.journeyBook(second).every(r=>r.badges===63));
  assert.deepEqual(second.meta.chronicle,first.meta.chronicle);
  assert.equal(Book.journal(second).ending,1);
  assert.equal(Book.journal(second).total,91);
  assert.equal(Book.journal(second).made,13);
  assert.ok(Book.journal(second).entries[0].post.read);
  assert.ok(Board.questBoard(second,station).tasks.some(t=>t.key===pin.key&&t.tracked));
  assert.throws(()=>Board.collectBoard(second,station,keys),/reward changed/);
  assert.throws(()=>Book.decide(second,Book.FINALE,2),/already/);
  console.log('ok  Board rewards, tracked goal, regional stamps, 13 murals, 91 scenes, story decisions and ending');
  assert.throws(()=>E.finishEvent(second,last));
  assert.throws(()=>T.resolveContract(second,0,c.step));
  assert.equal(T.career(second).rank,40);
  assert.equal(W.pinnedRecipe(second).def.id,supply);
  console.log('ok ',roster.length,'companions, 78 events, 13 refined relics, equipment, supplies, roots, challenges and sale receipt.',record.cipher.length,'base64 characters');

  // Both clients started at the same cloud revision. A later device must
  // never silently combine consumables or erase what was earned on the first.
  const old=a.vault.base;
  first.run.fruit+=7;
  await a.vault.checkpoint(first,true);
  await flush(a);
  assert.equal(a.vault.base,old+1);
  second.run.fruit+=19;
  await b.vault.checkpoint(second,true);
  assert.equal(await b.vault.flushCloud({timeoutMs:15000}),false);
  assert.equal(b.vault.conflict,true);
  assert.equal(b.vault.snapshot.run.fruit,second.run.fruit);
  const conflictingBackup=await b.vault.export();
  const restored=await b.vault.loadCloud();
  assert.equal(restored.run.fruit,first.run.fruit);
  assert.equal(b.vault.conflict,false);
  assert.ok((await b.vault.recoveryCopies()).some(row=>row.fruit===second.run.fruit));
  assert.equal((await a.adapter.read(id)).revision,old+1);
  console.log('ok  Stale writer refused, device export retained, explicit cloud restore');
  const lost=deviceStorage();
  assert.equal(await S.importBackup(name,password,conflictingBackup,lost),'gps');
  const backup=new S.Vault(()=>{},lost,async()=>b.adapter);
  const recovered=await backup.open(name,password);
  assert.equal(recovered.run.fruit,second.run.fruit);
  assert.ok(backup.conflict,'an older imported backup cannot overwrite the remote copy');
  backup.retire();

  const offline=new S.Vault(()=>{},b.storage,async()=>{throw Error('unreachable');});
  const local=await offline.open(name,password);
  local.run.fruit++;
  await offline.checkpoint(local,true);
  assert.equal(await offline.flushCloud(),false);
  assert.equal(offline.dirty,true);
  offline.retire();
  b.vault=b.openVault();
  const resumed=await b.vault.open(name,password);
  assert.equal(resumed.run.fruit,local.run.fruit);
  await flush(b);
  const reopened=await a.openVault().open(name,password);
  assert.equal(reopened.run.fruit,local.run.fruit);
  assert.deepEqual(reopened.meta.workshop,first.meta.workshop);
  console.log('ok  Offline progress, app restart, reconnect, re-sync and portable recovery');
  // The same two-device save also carries interrupted battles, score history,
  // and the permanent root ranks chosen before restarting the expedition.
  const legacy=await import('./legacy.mjs');
  C.setParty(resumed,[host]);
  C.advance(resumed,650,0,650);
  if(resumed.run.pendingEncounter)C.beginPendingEncounter(resumed);
  C.readyBattle(resumed);
  assert.equal(resumed.run.monkey.id,host);
  assert.equal(D.rider(resumed,resumed.run.monkey).id,partner);
  await b.vault.checkpoint(resumed,true);await flush(b);
  const other=a.openVault(),middle=await other.open(name,password);
  assert.equal(middle.run.battle.ready,true);
  assert.equal(middle.run.battle.round,resumed.run.battle.round);
  assert.equal(D.rider(middle,middle.run.monkey).id,partner);
  C.turn(middle,'brace',false,{riderId:'brace'});
  assert.ok(middle.run.battle.round>1);
  const recap=legacy.completeLegacyExpedition(middle,{score:C.score(middle),level:middle.run.monkey.level,form:C.formName(middle.run.monkey)});
  middle.run.phase='dead';middle.run.battle=null;
  C.restart(middle);
  assert.ok(T.career(middle).roots.every(root=>root.active===10));
  await other.checkpoint(middle,true);
  await flush({...a,vault:other});
  const newExpedition=await b.openVault().open(name,password);
  assert.deepEqual(newExpedition.meta.history[0],recap);
  assert.equal(newExpedition.run.distance,0);
  assert.deepEqual(newExpedition.meta.chronicle,first.meta.chronicle);
  assert.equal(Book.journal(newExpedition).ending,1);
  assert.equal(Book.journal(newExpedition).entries[0].post.read,true);
  assert.ok(E.localEvents(newExpedition).every(r=>r.won===63));
  assert.equal(D.rider(newExpedition,newExpedition.run.monkey).id,partner);
  assert.ok(T.career(newExpedition).roots.every(root=>root.active===10));
  const published=(await a.adapter.leaderboard()).filter(entry=>entry.id===recap.id);
  assert.equal(published.length,1);assert.equal(published[0].score,recap.score);assert.equal(published[0].verified,false);
  console.log('ok  Paired battle recovery, expedition reset, next-run ranks, team, and one score');
  let connections=0;
  const practice=new S.Vault(()=>{},deviceStorage(),async()=>{connections++;return a.adapter;});
  const training=await practice.open(name,password,{create:true,mode:'practice'});
  training.run.fruit+=23;
  await practice.checkpoint(training,true);
  await practice.sync();
  assert.equal(connections,0);
  assert.equal(await b.adapter.read(practice.id),null);
  assert.notEqual(practice.id,id);
  console.log('ok  Separate practice save and no upload');
}
main().catch(error=>{console.error(error);process.exitCode=1;}).finally(async()=>{
  await Promise.all(live.map(async({app,db})=>{await f.terminate(db);await deleteApp(app);}));
});
