import test from 'node:test';
import assert from 'node:assert/strict';
import {once} from 'node:events';
import {createRadio} from './radio-api.mjs';
import {localApi} from './api/local.mjs';

const ok=data=>({ok:true,json:async()=>data});
const flush=()=>new Promise(resolve=>setImmediate(resolve));
const play=id=>({id,text:'Runner rushes for 5 yards.',participants:[{athlete:{id:12}}]});

test('API catches kickoff without scoreboard detail and retries an unavailable final summary',async t=>{
  t.mock.timers.enable({apis:['setTimeout']});
  let state='in',fail=false,requests=0;
  const plays=[],calls=[],errors=[];
  const radio=createRadio({fetcher:async url=>{
    if(url.endsWith('/scoreboard'))return ok({events:[{id:'9',status:{type:{state}}}]});
    requests++;
    return fail?{ok:false,status:503}:ok({plays:[...plays]});
  }});
  const stop=radio.subscribe({gameIds:[9],lists:[[12],[12]],onPlay:call=>calls.push(call),onError:e=>errors.push(e.message)});
  const advance=async()=>{t.mock.timers.tick(5000);await flush();};
  await flush();
  plays.push(play('1'));await advance();
  assert.deepEqual(calls.map(c=>c.playerIds),[['12']]);
  state='post';fail=true;plays.push(play('2'));await advance();
  fail=false;await advance();await advance();stop();
  assert.deepEqual(calls.map(c=>c.key),['id:1','id:2']);
  assert.deepEqual(errors,['ESPN HTTP 503']);
  assert.equal(requests,4);
});

test('API stop aborts pending work even if a custom fetcher returns late',async()=>{
  let reply,signal;
  const radio=createRadio({fetcher:async(url,opts)=>{
    if(url.endsWith('/scoreboard'))return ok({events:[{id:'9',status:{type:{state:'in'}}}]});
    signal=opts.signal;
    return new Promise(resolve=>{reply=resolve;});
  }});
  const calls=[];
  const stop=radio.subscribe({gameIds:[9],onPlay:p=>calls.push(p),onError:e=>calls.push(e)});
  await flush();stop();stop();
  assert.equal(signal.aborted,true);
  reply({ok:false,status:500});await flush();
  assert.deepEqual(calls,[]);
});

test('local API serves NFL and college JSON and rejects invalid requests without a feed call',async t=>{
  const requests=[];
  const server=localApi({fetcher:async url=>{
    requests.push(url);
    if(url.includes('/roster'))return ok({team:{abbreviation:'DET'},athletes:[{items:[{id:1,displayName:'Jahmyr Gibbs'}]}]});
    if(url.endsWith('event=99'))return {ok:false,status:503};
    if(url.includes('/summary'))return ok({plays:[play('7')]});
    return ok({events:[{id:'123'}]});
  }});
  server.listen(0,'127.0.0.1');await once(server,'listening');
  t.after(()=>server.close());
  const get=(path,method='GET')=>fetch('http://127.0.0.1:'+server.address().port+'/v1/'+path,{method});
  assert.deepEqual(await (await get('nfl/games')).json(),[{id:'123'}]);
  assert.equal((await (await get('college/summary/123')).json()).plays[0].id,'7');
  assert.match(requests[1],/college-football\/summary\?event=123$/);
  const [p]=await (await get('nfl/roster/8')).json();
  assert.deepEqual([p.id,p.name,p.team],['1','Jahmyr Gibbs','DET']);
  assert.equal((await get('nfl/summary/99')).status,502);
  for(const path of ['nfl/summary','nfl/games/1','nfl/roster/x','other/games','nfl/summary/1?dest=test']){
    assert.equal((await get(path)).status,404);
  }
  assert.equal((await get('nfl/games','POST')).status,405);
  assert.equal(requests.length,4);
});
