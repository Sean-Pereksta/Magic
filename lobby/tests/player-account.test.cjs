const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const path=require('node:path');
const account=import('../player-account.mjs');
const core=fs.readFileSync(path.join(__dirname,'../lobby-core.html'),'utf8');
const user={uid:'uid-one',emailVerified:true,email:'private@example.test'};

test('an email credential never becomes public profile data',async()=>{
  const {registration,validHandle}=await account;
  const writes=new Map();
  const batch={set:(path,data)=>writes.set(path,data),commit:()=>true};
  const ref=(...parts)=>parts.join('/');
  assert.equal(registration(batch,ref,123,user,'SharpCat'),true);
  assert.deepEqual([...writes.keys()],['factionForgeAccounts/uid-one','factionForgeNames/SharpCat','hubHandles/sharpcat','users/SharpCat']);
  assert.doesNotMatch(JSON.stringify([...writes]),/email|password|private@/i);
  for(const invalid of ['x','123','guest','Admin','a/b','Foo Bar','a'.repeat(25)])assert.equal(validHandle(invalid),false);
  assert.throws(()=>registration(batch,ref,0,{...user,emailVerified:false},'Other'));
});

test('only an authenticated, verified account restores a matching profile',async()=>{
  const {playerSession}=await account;
  const noRead=()=>assert.fail('unexpected profile read');
  for(const guest of [null,{uid:'g',isAnonymous:true}])assert.equal((await playerSession(guest,noRead)).step,'guest');
  assert.equal((await playerSession({...user,emailVerified:false},noRead)).step,'verify');
  assert.equal((await playerSession(user,async()=>null)).step,'handle');
  const binding={uid:user.uid,username:'SharpCat',verified:true};
  const session=owner=>playerSession(user,async collection=>collection==='users'?{username:'SharpCat',chatAuthUid:owner}:binding);
  assert.equal((await session(user.uid)).name,'SharpCat');
  await assert.rejects(session('wrong'));
  await assert.rejects(playerSession(user,async()=>({...binding,verified:false})));
  assert.doesNotMatch(core,/autoLogin\(|read\(SK\.user\)|\.data\(\)\.password|username===["']Sean/);
});

test('player name help distinguishes reserved names from format errors',async()=>{
  const {handleError,validHandle}=await account;
  for(const name of ['ADMIN','Administrator','Guest','system','support','Catnmice','moderator','Sean']){
    assert.match(handleError(name),/reserved/);
    assert.equal(validHandle(name),false);
  }
  for(const name of ['a','1user','two words','a'.repeat(25)])assert.match(handleError(name),/Start with a letter/);
  for(const name of ['Ab3','Mouse_9','A'.repeat(24)])assert.equal(handleError(name),'');
});

test('the lobby verification and handle controls complete registration and resume a pending join',async()=>{
  const controls=new Map(),writes=new Map(),history=[];
  const $=id=>{
    if(!controls.has(id))controls.set(id,{value:'',classList:{toggle(){}},hidden:false});
    return controls.get(id);
  };
  const noop=()=>{};
  const auth={currentUser:{...user,emailVerified:false,async reload(){this.emailVerified=true},async getIdToken(){},async getIdTokenResult(){return {claims:{email_verified:this.emailVerified,firebase:{sign_in_provider:'password'}}}}}};
  const ctx=vm.createContext({...await account,$,auth,username:'',db:{},initialAuthReady:Promise.resolve(),authRetryPromise:null,
    doc:(_,c,n)=>c+'/'+n,getDocFromServer:async ref=>({data:()=>writes.get(ref)}),
    writeBatch:()=>({set:(key,value)=>writes.set(key,value),commit:async()=>{}}),serverTimestamp:()=>1,
    updateDoc:async()=>{},pendingAction:{type:'join'},runPendingAction:async()=>history.push('joined'),SK:{user:'gh.username'},
    baseProfileCache:new Map(),profileBundleCache:new Map(),normalize:s=>s.toLowerCase(),
    save:(k,v)=>history.push([k,v]),closeModal:noop,toast:noop,markDailyUserOnce:async()=>{},
    setMessage:noop,setBusy:noop,openAccount:()=>vm.runInContext('showAccountTab("login")',ctx),
    updateAccountUI:noop,listenForInvites:noop,showDailyUsersPill:noop,renderAllGames:noop,renderOnlineWorlds:noop});
  const start=core.indexOf('    let accountStep='),end=core.indexOf('    function updateAccountUI(){',start);
  vm.runInContext(core.slice(start,end),ctx);
  await ctx.restoreAccount(auth.currentUser);
  assert.equal($('verifyPane').hidden,false);
  await $('verified').onclick();
  assert.equal($('handlePane').hidden,false);
  assert.equal(history.length,0);
  $('createUsername').value='SharpCat';
  const token=auth.currentUser.getIdTokenResult;
  let forced=false;
  auth.currentUser.getIdTokenResult=async refresh=>{forced=refresh;return {claims:{email_verified:false}};};
  $('handlePane').onsubmit({preventDefault(){}});
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(forced,true);
  assert.equal(writes.size,0);
  assert.equal($('verifyPane').hidden,false);
  auth.currentUser.getIdTokenResult=token;
  await $('verified').onclick();
  $('handlePane').onsubmit({preventDefault(){}});
  await new Promise(resolve=>setImmediate(resolve));
  assert.deepEqual(history,[['gh.username','SharpCat'],'joined']);
  assert.equal(writes.size,4);
});
