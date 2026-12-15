import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {createRequire} from 'node:module';
import {attachLobby,attachOnline,communityRequest,launchKind,occupant,joinPatch,verifiedRoom} from '../online-account.mjs';
import {ratingMode,hostedLimits,codeLimits} from '../rating-modes.mjs';
const player = ()=>({currentUser:{uid:'a',emailVerified:true,getIdToken:async()=>'fixture'}});
function fixture(){
  const writes=[];
  const store={doc:(_, ...path)=>path.join('/'),setDoc:async(path,value)=>writes.push({path,value}),serverTimestamp:()=>123};
  return {auth:player(),db:{},username:'Alice',game:'grass',lobbyId:'ABC',store,writes};
}
test('hub seat ownership survives a reconnect and rejects aliases and duplicate handles',()=>{
  const room={players:['Alice'],...verifiedRoom('grass','a','Alice')};
  assert.ok(occupant(room,'a','Alice'));
  assert.equal(joinPatch(room,'a','Alice'),null);
  assert.throws(()=>joinPatch(room,'b','Alice'));
  assert.throws(()=>joinPatch(room,'a','Bobby'));
  const updated=joinPatch(room,'b','Bobby',40);
  assert.deepEqual(updated,{players:['Alice','Bobby'],hubMembers:{a:'Alice',b:'Bobby'},updatedAt:40});
  assert.equal(occupant(updated,'a','Bobby'),false);
  for(const game of ['crowncouncil','ironthrone'])assert.deepEqual(verifiedRoom(game,'a','Alice'),{members:{a:'Alice'},hostUid:'a'});
});

test('lobby links have no results or secrets and send the verified token only to the official service',async t=>{
  const c=fixture(),requests=[];
  t.mock.method(globalThis,'fetch',async(url,init)=>{requests.push({url,init});return {ok:true,json:async()=>({linked:true})}});
  await attachLobby(c);
  assert.deepEqual(c.writes,[{path:'hubGameAccounts/Alice/games/grass',value:{
    username:'Alice',uid:'a',game:'grass',kind:'lobby',joinedAt:123}}]);
  const [{url,init}]=requests;
  assert.equal(url,'https://catnmice-community-959619818996.us-central1.run.app/v1/community');
  assert.equal(init.redirect,'error');
  assert.equal(init.headers.Authorization,'Bearer fixture');
  assert.deepEqual(JSON.parse(init.body),{action:'seat',game:'grass',lobbyId:'ABC',username:'Alice'});
  for(const game of ['trashtactics','cat','bannerlands','estate'])await attachLobby({...c,game});
  assert.equal(requests.length,1);
  await communityRequest(c.auth,'Alice',{username:'Mallory',action:'list'});
  assert.equal(JSON.parse(requests[1].init.body).username,'Alice');
  await attachLobby({...c,game:'crowncouncil'});
  assert.equal(JSON.parse(requests[2].init.body).game,'crowncouncil');
});

test('a guest, unverified email, or changed session cannot register results',async t=>{
  const c=fixture();
  t.mock.method(globalThis,'fetch',()=>assert.fail('No token should be sent'));
  for(const currentUser of [null,{uid:'b',emailVerified:false},{uid:'a',isAnonymous:true,emailVerified:true}]){
    await assert.rejects(attachLobby({...c,auth:{currentUser}}));
  }
  assert.equal(c.writes.length,0);
  c.auth.currentUser.getIdToken=async()=>{c.auth.currentUser=null;return 'expired'};
  await assert.rejects(communityRequest(c.auth,'Alice',{action:'list'}),/changed/);
});

test('the complete injected registry accepts isolated activity records and assigns a single rating policy per key',async()=>{
  const read=name=>readFileSync(new URL('../'+name,import.meta.url),'utf8');
  const core=read('lobby-core.html');
  let html;
  await vm.runInNewContext(read('lobby.html').match(/<script>\s*([\s\S]*?)<\/script>/)[1],{
    fetch:async()=>({ok:true,text:async()=>core}),GameHubLibrary:createRequire(import.meta.url)('../lobby-library.js'),
    document:{open(){},write(value){html=value},close(){},body:{}},console
  });
  const registry=vm.runInNewContext('('+html.match(/const GAMES = (\[[\s\S]*?\n\s*\]);/)[1]+')');
  const online=registry.filter(g=>g.modes.includes('multi')||g.liveLobbyGame);
  const tally={},c=fixture();
  for(const game of online){
    const mode=ratingMode(game.key);
    tally[mode]=(tally[mode]||0)+1;
    await attachOnline({...c,game:game.key,kind:launchKind(game)});
    assert.equal(c.writes.at(-1).value.game,game.key);
  }
  assert.equal(tally.official,3);
  assert.equal(tally.lobby,Object.keys(hostedLimits).length);
  assert.equal(tally.code,Object.keys(codeLimits).length);
  assert.equal(new Set(c.writes.map(w=>w.path)).size,online.length);
  assert.equal(launchKind({key:'triplefrontier',route:'/lobby/triple-frontier.html'}),'external');
  console.log(online.length,'online games',tally);
});
