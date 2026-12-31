const {test}=require('node:test');
const assert=require('node:assert/strict');
const path=require('node:path');
const fs=require('node:fs');
const vm=require('node:vm');
const crypto=require('node:crypto');
const library=require('../lobby-library.js');
const file=p=>path.join(__dirname,'..',p);
const core=fs.readFileSync(file('lobby-core.html'),'utf8');
const game=vm.runInNewContext('('+core.match(/\{key:"falsewake",.*?featured:false\}/)[0]+')');

test('False Wake has a solo launch and the hub’s hosted room actions',()=>{
  assert.equal(game.route,'/game/false-wake/index.html');
  assert.equal(game.launchMode,'lobby');
  assert.equal(library.getActions(game)[0].label,'Play Solo / Local Co-op');
  assert.match(game.desc,/F4 for a split-screen hunt/);
  assert.match(game.desc,/Two windows for separate monitors/);
  assert.match(core,/3 minutes per round/);
  assert.deepEqual([game.minPlayers,game.maxPlayers],[2,4]);
  assert.deepEqual(library.getActions(game).map(a=>a.type),['single','lobby','rooms']);
  const calls=[];
  const hooks={playSingle:g=>calls.push(g.route),openCreateLobby:k=>calls.push('host:'+k),findRooms:k=>calls.push('find:'+k)};
  for(const item of library.getActions(game))library.runAction(game,item.type,hooks);
  assert.deepEqual(calls,[game.route,'host:falsewake','find:falsewake']);
  assert.match(fs.readFileSync(file('../index.html'),'utf8'),/falsewake:\{title:"False Wake".*maxPlayers:4/);
});
test('the cover, thumbnail, hero, captions and streaming trailer are present',()=>{
  const art=require('../assets/game-artwork.json');
  const item=art.games.falsewake;
  assert.equal(game.imagePath,'/lobby/assets/'+item.tile);
  assert.equal(game.desc,item.desc);
  for(const [slot,width] of Object.entries({tile:640,thumb:240,hero:1280})){
    const meta=art.files[item[slot]], bytes=fs.readFileSync(file('assets/'+item[slot]));
    assert.deepEqual([meta.width,meta.height,meta.bytes],[width,width*9/16,bytes.length]);
    assert.equal(crypto.createHash('sha256').update(bytes).digest('hex'),meta.sha256);
  }
  assert.equal(game.trailer.poster,'/lobby/assets/'+item.hero);
  const movie=fs.readFileSync(file(game.trailer.src.slice(7)));
  assert.ok(movie.indexOf('moov')>0&&movie.indexOf('moov')<movie.indexOf('mdat'));
  assert.ok(movie.includes('avc1')&&movie.includes('mp4a'));
  const track=fs.readFileSync(file(game.trailer.captions.slice(7)),'utf8');
  assert.match(track,/^WEBVTT/);
  assert.match(track,/ --> 00:00:35\.950/);
});
function runtime(count,patch={}){
  const id='TestFlight0000000001';
  const data={status:'waiting',gameType:game.key,players:['Astra','Vega','Orion','Zephyr'].slice(0,count),
    host:'Astra',hubMembers:{a:'Astra',b:'Vega'}};
  const nodes={},destinations=[],changes=[],toasts=[];
  const ref={};
  const context={currentLobbyId:id,isHost:true,startingLobbyGame:false,currentLobbyData:data,username:'Astra',
    auth:{currentUser:{uid:'a'}},db:{},launchingGame:false,SK:{},$:(key)=>nodes[key]??={},
    setBusy(){},doc:()=>ref,getDoc:async()=>({exists:()=>true,data:()=>data}),getGame:()=>game,
    toast:m=>toasts.push(m),stopCurrentLobbySafetyPolling(){},save(){},recordSeat(){},occupant:(d,uid,name)=>d.hubMembers[uid]===name,
    cleanupInvitesForLobby:async()=>{},logGamePlay:async()=>{},renderCurrentLobby(){},launchGameUrl:url=>destinations.push(url),
    runTransaction:async(db,fn)=>fn({get:async()=>({exists:()=>true,data:()=>({...data,...patch})}),update:(_,v)=>changes.push(v)})
  };
  vm.runInNewContext(core.slice(core.indexOf('async function startGame(){'),core.indexOf('async function removePlayerFromLobby(')),context);
  return {context,destinations,changes,toasts,id};
}
test('a verified host starts once and the pilot’s username stays out of the URL',async()=>{
  const {context,changes,destinations,id}=runtime(2);
  await context.startGame();
  assert.equal(changes.length,1);
  assert.equal(changes[0].status,'started');
  assert.deepEqual(destinations,[game.route+'?gameId='+id]);
});
test('the start transaction rechecks host identity and the crew size after a concurrent leave',async()=>{
  for(const [n,patch] of [[1,{}],[2,{players:['Astra']}],[4,{players:labels(5)}],[2,{host:'Vega'}],[2,{hubMembers:{b:'Vega'}}],[2,{status:'closed'}]]){
    const {context,changes,destinations,toasts}=runtime(n,patch);
    await context.startGame();
    assert.deepEqual(changes,[]);
    assert.deepEqual(destinations,[]);
    assert.equal(toasts.length,1);
  }
});
test('Hunt and Destroy keeps the other modes at four seats but caps its own room at two',async()=>{
  const start=core.indexOf('const getMaxPlayers = ');
  const getMax=vm.runInNewContext(core.slice(start,core.indexOf(';',start)+1)+'getMaxPlayers',{getGame:()=>game});
  const plan={falseWakeMode:'pursuit'};
  assert.equal(getMax('falsewake',plan),2);
  assert.equal(getMax('falsewake',{falseWakeMode:'hunt'}),4);
  assert.equal(getMax('falsewake'),4);
  const over=runtime(2,{...plan,players:['Astra','Vega','Orion']});
  await over.context.startGame();
  assert.deepEqual(over.changes,[]);
  assert.match(over.toasts[0],/exactly 2 pilots/);
  const pair=runtime(2,plan);
  await pair.context.startGame();
  assert.equal(pair.changes[0].status,'started');
});
function labels(n){return Array.from({length:n},(_,i)=>'Pilot'+i)}
