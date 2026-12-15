import test from 'node:test';
import assert from 'node:assert/strict';
import { publicForgeLobby,createMatchmaking,estimatedOpponent } from '../matchmaking.js';

test('only actual open public Faction Forge seats appear in search',()=>{
  const good={gameType:'crowncouncil',status:'waiting',visibility:'public',host:'Commander',players:['Commander']};
  assert.equal(publicForgeLobby(good,'Visitor'),true);
  for(const patch of [{visibility:'private'},{inviteOnly:true},{password:'secret'},{status:'started'},{gameType:'turncraft'},{players:['Commander','Other']},{players:[]},{host:'Imposter'}])assert.equal(publicForgeLobby({...good,...patch},'Visitor'),false);
  assert.equal(publicForgeLobby(good,'Commander'),false);
});

test('host MMR prefers linked confirmed results and falls back to legacy Elo or 1000',async()=>{
  const ranked={source:'confirmed',version:1,uid:'host-uid',games:3,rating:1250};
  const profiles=[{},{source:'client'},{version:2},{uid:'unlinked'},{games:0},{rating:'1500'}]
    .map(patch=>({chatAuthUid:'host-uid',crowncouncilElo:1060,ranked:{crowncouncil:{...ranked,...patch}}}));
  profiles.push({}, {ranked:{crowncouncil:{...ranked,uid:undefined}}});
  let notify,ratings;
  const api={query:()=>{},where:()=>{},collection:()=>{},onSnapshot:(_,fn)=>{notify=fn;},
    doc:(_,c,name)=>name,getDoc:async name=>({data:()=>profiles[Number(name.slice(4))]})};
  const search=createMatchmaking({db:{},auth:{currentUser:{uid:'me',emailVerified:true}},api,username:'Visitor',
    onRows:rows=>{ratings=rows.map(row=>row.mmr);}});
  const stop=search.search();
  try {
    await notify({docs:profiles.map((_,i)=>({id:String(i),data:()=>({
      gameType:'crowncouncil',status:'waiting',host:'Host'+i,players:['Host'+i]})}))});
    assert.deepEqual(ratings,[1250,1060,1060,1060,1060,1060,1000,1000]);
  } finally { stop(); }
});

test('a racing second join cannot overfill a two-player lobby',async()=>{
  let state={gameType:'crowncouncil',status:'waiting',visibility:'public',host:'Host',hostUid:'Host-uid',members:{'Host-uid':'Host'},players:['Host']};
  let queue=Promise.resolve(),joined=[];
  const api={doc:(_,c,id)=>({c,id}),runTransaction:(_,fn)=>{
    const task=queue.then(()=>fn({get:async()=>({exists:()=>true,data:()=>structuredClone(state)}),update:(_,patch)=>{state={...state,...patch}}}));
    queue=task.catch(()=>{});return task;
  }};
  const make=username=>createMatchmaking({db:{},auth:{currentUser:{uid:username+'-uid',emailVerified:true}},api,username,onJoined:id=>joined.push(id)});
  const results=await Promise.allSettled([make('One').join('real-lobby'),make('Two').join('real-lobby')]);
  assert.equal(results.filter(r=>r.status==='fulfilled').length,1);
  assert.equal(state.players.length,2);assert.equal(joined.length,1);
  assert.equal(Object.keys(state.members).length,2);
});

test('rapid duplicate joins issue only one transaction',async()=>{
  let calls=0,release;const gate=new Promise(r=>release=r);
  const service=createMatchmaking({db:{},username:'One',auth:{currentUser:{uid:'uid',emailVerified:true}},api:{doc:()=>({}),runTransaction:async()=>{calls++;await gate;}}});
  const first=service.join('x');assert.equal(await service.join('x'),false);release();assert.equal(await first,true);assert.equal(calls,1);
});

test('an account switch during a seat transaction cannot hand the room to the replacement account',async()=>{
  const auth={currentUser:{uid:'first',emailVerified:true}};
  const api={doc:()=>({}),runTransaction:async(_,fn)=>fn({get:async()=>{auth.currentUser={uid:'other',emailVerified:true};return {};},update:assert.fail})};
  const search=createMatchmaking({db:{},username:'One',auth,api,onJoined:assert.fail});
  await assert.rejects(search.join('room'),/verified Game Hub account/);
  await assert.rejects(search.join('room'),/verified Game Hub account/);
});

test('AI fallback is explicitly estimated and never creates a player document',()=>{
  const ai=estimatedOpponent(1200,.5,()=>.2);assert.equal(ai.ai,true);assert.equal(ai.name,'AshenWolf');assert.ok(ai.estimatedMmr>=1100&&ai.estimatedMmr<=1300);assert.equal(ai.uid,undefined);
});
