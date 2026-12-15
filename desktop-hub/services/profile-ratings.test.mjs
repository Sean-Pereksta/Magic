import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createHubService} from './server.mjs';
import {createLedger} from './ledger.mjs';

const site='https://www.catnmice.com';
const anna={uid:'private-anna',username:'Anna'}, bob={uid:'private-bob',username:'Bob'};
const season='2026-Q4', instant='2026-12-15T12:00:00.000Z';
const banner={id:'b1',game:'bannerlands',season,players:[anna,bob],winner:0};
const cat={id:'c1',game:'catandmouse',season,players:[bob,anna],
  scores:[{waves:3,timeMs:800},{waves:3,timeMs:700}]};

async function fixture(t) {
  const ledger=createLedger(':memory:',['bannerlands','cat'],()=>new Date(instant));
  const accounts=new Map(), docs=new Map();
  let reads=0;
  function link({uid,username}){
    accounts.set(uid,{uid,emailVerified:true,disabled:false});
    const binding={uid,username,verified:true};
    docs.set('users/'+username,{username,chatAuthUid:uid});
    docs.set('factionForgeNames/'+username,{...binding});
    docs.set('factionForgeAccounts/'+uid,{...binding});
  }
  link(anna);link(bob);
  const permissions={
    db:{doc:path=>({path}),async getAll(...refs){
      reads++;
      assert.deepEqual(refs.pop().fieldMask,['username','uid','verified','chatAuthUid']);
      assert.equal(new Set(refs.map(ref=>ref.path)).size,refs.length);
      return refs.reverse().map(ref=>({ref,data:()=>docs.get(ref.path)}));
    }},
    auth:{async getUsers(ids){
      assert.ok(ids.length>0&&ids.length<=100);
      return {users:ids.map(({uid})=>accounts.get(uid)).filter(Boolean)};
    }}
  };
  const calls=[];
  const gateway=createHubService({
    ledger,permissions,
    identity:async token=>{
      if(token==='verified-player')return anna;
      throw Object.assign(Error('Sign in.'),{status:401});
    },
    community:async(actor,message)=>{calls.push({actor,message});return {ok:true};}
  });
  await new Promise(done=>gateway.server.listen(0,'127.0.0.1',done));
  t.after(async()=>{await gateway.close();ledger.close();});
  const base='http://127.0.0.1:'+gateway.server.address().port;
  const get=async path=>{
    const response=await fetch(base+path,{headers:{Origin:site}});
    assert.equal(response.status,200);
    assert.equal(response.headers.get('access-control-allow-origin'),site);
    assert.equal(response.headers.get('cache-control'),'no-store');
    const text=await response.text();
    assert.doesNotMatch(text,/private-|chatAuthUid|"uid"/);
    return JSON.parse(text);
  };
  return {ledger,base,get,link,docs,accounts,calls,reads:()=>reads};
}

test('seasonal profile returns settled records, even past the history cutoff',async t=>{
  const {ledger,get,reads}=await fixture(t);
  ledger.record({...banner,season:'2026-Q3',id:'past'});
  assert.deepEqual((await get('/v1/ratings?username=Anna')).ratings,{});
  assert.equal(reads(),0);
  for(let i=0;i<55;i++)ledger.record({...banner,id:'draw'+i,winner:null});
  ledger.record(banner);ledger.record(banner);ledger.record(cat);
  const data=await get('/v1/ratings?username=Anna');
  assert.deepEqual(data,{username:'Anna',season,verified:true,ratings:{
    bannerlands:{rating:1016,games:56,season,placementsRemaining:0,tier:'Silver',lastDelta:16,wins:1,losses:0,draws:55,lastPlayedAt:Date.parse(instant)},
    catandmouse:{rating:984,games:1,season,placementsRemaining:4,tier:'Placement',lastDelta:-16,wins:0,losses:1,draws:0,lastPlayedAt:Date.parse(instant)}
  }});
  const board=await get('/v1/leaderboard?game=catandmouse');
  assert.equal(board.verified,true);
  assert.equal(board.players[1].username,'Anna');
  assert.equal(board.players[1].rating,data.ratings.catandmouse.rating);
  assert.equal(board.players[1].change,data.ratings.catandmouse.lastDelta);
});

test('a name change or a disabled or broken binding never transfers a rating',async t=>{
  const {ledger,get,link,accounts,docs}=await fixture(t);
  ledger.record(banner);
  for(const invalidate of [
    ()=>{accounts.get(anna.uid).disabled=true;},
    ()=>{accounts.get(anna.uid).emailVerified=false;},
    ()=>docs.delete('factionForgeNames/Anna'),
    ()=>{docs.get('factionForgeAccounts/'+anna.uid).username='Another';},
    ()=>{docs.get('users/Anna').chatAuthUid=bob.uid;},
    ()=>link({...anna,uid:'private-new'})
  ]){
    link(anna);invalidate();
    assert.deepEqual((await get('/v1/ratings?username=Anna')).ratings,{});
    assert.deepEqual((await get('/v1/leaderboard?game=bannerlands')).players.map(p=>p.username),['Bob']);
  }
  assert.throws(()=>ledger.record({...banner,id:'b2',players:[{...anna,uid:'private-new'},bob]}),/ownership conflict/);
  assert.deepEqual(ledger.history('Anna','private-new'),[]);
  assert.equal(ledger.history('Anna',anna.uid).length,1);
});

test('exact lookup works below top 100 and rejects ambiguous or malformed names',async t=>{
  const {ledger,base,get,link}=await fixture(t);
  for(let i=0;i<100;i++){
    const rival={username:'Rival'+i,uid:'private-rival'+i};
    link(rival);
    ledger.record({...banner,id:'g'+i,players:[rival,anna]});
  }
  assert.equal((await get('/v1/leaderboard?game=bannerlands')).players.length,100);
  assert.equal((await get('/v1/ratings?username=Anna')).ratings.bannerlands.losses,100);
  assert.deepEqual((await get('/v1/ratings?username=anna')).ratings,{});
  for(const query of ['', 'username=Anna&username=Bob','username=%2F','username=%20Anna','username=..']){
    assert.equal((await fetch(base+'/v1/ratings?'+query)).status,400);
  }
});

test('community actions require the official site and the verified actor',async t=>{
  const {base,calls}=await fixture(t);
  const post=(origin,username='Anna',token='verified-player')=>fetch(base+'/v1/community',{
    method:'POST',headers:{'Content-Type':'application/json',Origin:origin,Authorization:'Bearer '+token},
    body:JSON.stringify({username,action:'list'})
  });
  assert.equal((await post('https://hub.catnmice.com')).status,403);
  assert.equal((await post(site,'Bob')).status,403);
  assert.equal((await post(site,'Anna','unknown')).status,401);
  assert.equal((await post(site)).status,200);
  assert.deepEqual(calls,[{actor:anna,message:{username:'Anna',action:'list'}}]);
});
