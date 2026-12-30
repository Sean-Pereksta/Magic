import {test} from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {seats,rendezvous,validateSignal} from '../radio.mjs';
import {verifiedRoom,joinPatch} from '../../../lobby/online-account.mjs';

const user=i=>({uid:'test-'+i,isAnonymous:false,emailVerified:true});
const labels=['Astra','Vega','Orion','Zephyr'];
const roomId='TestFlight0000000001';
function host(count=2,mode='hunt'){
  const data={...verifiedRoom('falsewake',user(1).uid,labels[0]),players:[labels[0]],host:labels[0],
    gameType:'falsewake',status:'waiting',falseWakeMode:mode};
  for(let n=2;n<=count;n++)Object.assign(data,joinPatch(data,user(n).uid,labels[n-1]));
  data.status='started';
  return data;
}
test('Hunt and Destroy uses two seats with a public role but no secret mission data',()=>{
  for(const n of [3,4])assert.throws(()=>seats(host(n,'pursuit'),user(1)),/exactly two/);
  for(const assignment of [0,1,4,'1',undefined]){
    const doc={...host(2,'pursuit'),falseWakeHunter:assignment,falseWakeStart:9,home:'Kite',seed:45};
    for(let i=1;i<=2;i++){
      const seat=seats(doc,user(i));
      assert.equal(seat.hunter,assignment===1?1:0);
      assert.equal(seat.label,'Hunt and Destroy');
      assert.equal(seat.start,1);
      assert.equal('home' in seat || 'seed' in seat,false);
    }
  }
  assert.equal('hunter' in seats(host(2),user(2)),false);
});

test('the signed member roster selects seat, mode and civilian density',()=>{
  for(const [key,count,mode] of [['hunt',2,0],['hunt',3,2],['hunt',4,2],['teams',2,1],['teams',4,1],['bounty',3,3],['free',4,4],['pursuit',2,5]]){
    const doc=host(count,key);
    for(let i=1;i<=count;i++){
      const seat=seats(doc,user(i));
      assert.deepEqual(seat.pilots,labels.slice(0,count));
      assert.deepEqual([seat.id,seat.size,seat.mode,seat.traffic],[i,count,mode,288]);
    }
  }
  const doc=host(4);
  doc.host='Orion';
  doc.falseWakeTraffic=360;
  assert.deepEqual(seats(doc,user(3)).pilots,['Orion','Astra','Vega','Zephyr']);
  assert.equal(seats(doc,user(3)).id,1);
  assert.equal(seats(doc,user(1)).traffic,360);
  assert.equal(seats({...doc,falseWakeTraffic:99999},user(1)).traffic,288);
});
test('the host sector is shared with every authenticated seat and older rooms still launch',()=>{
  for(const value of [undefined,0,1,'1',-1,2,null]) {
    const doc={...host(4),falseWakeSector:value};
    for(let n=1;n<=4;n++)assert.equal(seats(doc,user(n)).sector,value===1?1:0);
  }
});
test('a crew can enter Arcadia together only on a Caldera free flight',()=>{
  for(const sector of [0,1]){
    const doc={...host(4,'free'),falseWakeSector:sector};
    for(const start of [undefined,null,-1,'11',0,1,5,6,7,8,9,10,11,12,.5]){
      const valid=Number.isInteger(start) && start>=0 && start<=10+sector;
      for(let n=1;n<=4;n++)assert.equal(seats({...doc,falseWakeStart:start},user(n)).start,valid?start:1);
      assert.equal(seats({...doc,falseWakeStart:start,falseWakeMode:'teams'},user(2)).start,1);
    }
  }
});
test('a display name or a room link cannot reserve a seat',()=>{
  const doc=host();
  for(const u of [null,user(4),{...user(2),emailVerified:false},{...user(1),isAnonymous:true},{uid:'Astra',emailVerified:true}])
    assert.throws(()=>seats(doc,u));
  for(const bad of [{status:'waiting'},{gameType:'other'},{players:['Astra']},{players:['Astra','Astra']},{players:['Astra','Other']},{host:'Other'},{hubMembers:{}},{falseWakeMode:'unknown'}])
    assert.throws(()=>seats({...doc,...bad},user(1)));
  assert.throws(()=>seats(host(1),user(1)));
});
const sample=(type,n)=>({type,sdp:'v=0\r\ns=TestSeat'+n,ice:[['0',0,'candidate:test-'+n]]});
test('signals have bounded SDP and candidate counts',()=>{
  const valid=sample('offer',2);
  assert.deepEqual(validateSignal(valid,'offer'),valid);
  for (const bad of [{type:'answer'},{sdp:''},{sdp:'v=0'+'x'.repeat(12000)},{ice:Array(29).fill(valid.ice[0])},{ice:[['x',-1,'candidate:test']]},{ice:[{}]}])
    assert.throws(()=>validateSignal({...valid,...bad},'offer'));
});
async function pull(radio,count){
  const packets=[];
  for(let j=0;j<500&&packets.length<count;j++){
    const json=radio.next();
    if(json)packets.push(JSON.parse(json));
    else await new Promise(resolve=>setTimeout(resolve,10));
  }
  assert.equal(packets.length,count);
  return packets;
}
test('four pilots exchange private setup packets once, with no gameplay writes',async ctx=>{
  const doc=host(4,'teams'),subscribers=new Set(),errors=[],writes=[];
  const broadcast=()=>subscribers.forEach(f=>f(structuredClone(doc)));
  const watch=fn=>{
    subscribers.add(fn);
    fn(structuredClone(doc));
    return ()=>subscribers.delete(fn);
  };
  async function write(path,data){
    const keys=path.split('.'),key=keys.pop();
    let parent=doc;
    for(const k of keys)parent=parent[k]??={};
    parent[key]=structuredClone(data);
    writes.push(path);
    broadcast();
  }
  const pilots=[];
  ctx.after(()=>pilots.forEach(r=>r.stop()));
  for(const i of [1,2,3,4]){
    pilots.push(await rendezvous({roomId,crew:seats(doc,user(i)),watch,write,fail:e=>errors.push(e)}));
    if(i===1)for(const n of [2,3,4])pilots[0].post(n,JSON.stringify(sample('offer',n)));
  }
  for(const n of [2,3,4]){
    const guest=pilots[n-1];
    const [msg]=await pull(guest,1);
    assert.deepEqual(msg,{peer:1,...sample('offer',n)});
    guest.post(1,JSON.stringify(sample('answer',n)));
    guest.post(1,JSON.stringify(sample('answer',n)));
  }
  const received=await pull(pilots[0],3);
  assert.deepEqual(received.sort((a,b)=>a.peer-b.peer),[2,3,4].map(n=>({peer:n,...sample('answer',n)})));
  assert.doesNotMatch(JSON.stringify(doc),/candidate:|v=0|TestSeat/);
  assert.equal(writes.length,10);
  broadcast();
  await new Promise(resolve=>setTimeout(resolve,25));
  for(const r of pilots){assert.equal(r.next(),'');r.stop();}
  assert.equal(subscribers.size,0);
  assert.deepEqual(errors,[]);
});
test('the release bundle matches the loader and uses WebAssembly',()=>{
  const read=file=>fs.readFileSync(new URL('../'+file,import.meta.url));
  const sizes=JSON.parse(read('build.json'));
  assert.deepEqual(Object.keys(sizes).sort(),['flight.pck','flight.wasm']);
  for(const [path,len] of Object.entries(sizes))assert.equal(read(path).length,len);
  assert.ok(WebAssembly.validate(read('flight.wasm')));
  assert.equal(read('flight.pck').subarray(0,4).toString('ascii'),'GDPC');
  for(const file of ['flight.js','flight.audio.worklet.js','flight.audio.position.worklet.js','GODOT-LICENSE.txt'])assert.ok(read(file).length>1000);
});
