const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const html=fs.readFileSync(path.resolve(__dirname,'../../../lobby/lobby-core.html'),'utf8');
const start=html.indexOf('    async function handleStartupLobbyState()'),end=html.indexOf('    async function handleAuthenticatedUser',start);const source=html.slice(start,end);
const seatStart=html.indexOf('    function recordSeat('),seatEnd=html.indexOf('    async function joinOnlineGame(',seatStart);
assert.ok(seatStart >= 0 && seatEnd > seatStart, 'Game Hub seat registration must be available');
const seatSource=html.slice(seatStart,seatEnd);
function harness({proof='room',uid='owner',members={owner:'Commander'},url='?forgeJoin=room',stale='room'}={}){
 const storage=new Map([['gh.lastLobbyId',stale],['ff.handoffLobby',proof]]),removed=[],views=[];
 const context=vm.createContext({URLSearchParams,location:{search:url,pathname:'/lobby/lobby.html',hash:''},history:{replaceState(){}},sessionStorage:{removeItem:k=>storage.delete(k)},readSession:k=>storage.get(k),read:k=>storage.get(k),save:(k,v)=>storage.set(k,v),del:k=>storage.delete(k),username:'Commander',auth:{currentUser:{uid}},db:{},doc:(_,c,id)=>({c,id}),getDoc:async()=>({exists:()=>true,data:()=>({gameType:'crowncouncil',status:'waiting',visibility:'public',host:'Commander',hostUid:'owner',members,players:Object.values(members)})}),removePlayerFromLobby:async id=>removed.push(id),currentLobbyId:null,currentLobbyData:null,isHost:false,SK:{lastLobby:'gh.lastLobbyId',lastGame:'gh.lastGameType',staleLobby:'gh.staleLobbyCleanupId'},showView:v=>views.push(v),listenToCurrentLobby:()=>views.push('listen'),renderLobbyBrowser(){},showLinkedLobbyPrompt:()=>views.push('preview'),console});
 const seats=[];
 Object.assign(context,{
   getGame:key=>({key,modes:['single','multi']}),
   attachLobby:async ({game,lobbyId,username,auth})=>seats.push({game,lobbyId,username,uid:auth.currentUser.uid}),
   profileBundleCache:new Map(),normalize:name=>name.toLowerCase()
 });
 vm.runInContext(seatSource+source+'globalThis.runStartup=handleStartupLobbyState;',context);
 return {context,storage,removed,views,seats};
}
test('an explicit in-game joined-lobby handoff is adopted without removing the freshly joined seat',async()=>{
 const h=harness();await h.context.runStartup();
 assert.equal(h.context.currentLobbyId,'room');assert.equal(h.context.isHost,true);
 assert.deepEqual(h.removed,[]);assert.deepEqual(h.views,['multiplayer','listen']);
 assert.equal(h.storage.has('ff.handoffLobby'),false);
 assert.deepEqual(h.seats,[{game:'crowncouncil',lobbyId:'room',username:'Commander',uid:'owner'}]);
});
test('a handoff cannot restore another UID seat or bypass the fresh-page lobby safety rule',async()=>{
 const h=harness({uid:'stranger'});await h.context.runStartup();
 assert.equal(h.context.currentLobbyId,null);assert.deepEqual(h.removed,['room']);
 assert.equal(h.views.includes('listen'),false);assert.deepEqual(h.seats,[]);
});
test('a forged URL alone is not a joined-lobby handoff; invitation URLs remain previews',async()=>{
 const h=harness({proof:'other-room',url:'?forgeJoin=room&lobby=invited'});await h.context.runStartup();
 assert.equal(h.context.currentLobbyId,null);assert.deepEqual(h.removed,['room']);
 assert.deepEqual(h.views,['preview']);assert.deepEqual(h.seats,[]);
});

test('lobby authentication waits for persisted credentials before creating a guest',async()=>{
 const begin=html.indexOf('    async function retryFirebaseAuth()'),finish=html.indexOf('    async function recoverActiveLobbyPage()',begin);
 let restored;let guestCalls=0;const initialized=[];
 const context=vm.createContext({initialAuthReady:new Promise(resolve=>{restored=resolve}),auth:{currentUser:null},firebaseAuthReady:false,authRetryPromise:null,showLobbyConnectionState(){},handleAuthenticatedUser:async user=>initialized.push(user.uid),signInAnonymously:async()=>{guestCalls++;return {user:{uid:'guest'}};},toast(){},firebaseAuthError:''});
 vm.runInContext(html.slice(begin,finish)+'globalThis.retry=retryFirebaseAuth;',context);
 const result=context.retry();await Promise.resolve();assert.equal(guestCalls,0);context.auth.currentUser={uid:'persisted-owner'};restored();assert.equal((await result).uid,'persisted-owner');assert.equal(guestCalls,0);assert.deepEqual(initialized,['persisted-owner']);
});
