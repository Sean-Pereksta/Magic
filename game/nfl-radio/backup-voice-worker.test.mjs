import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';

test('backup worker retries a failed load and renders consecutive calls from the bundled English voice',async t=>{
 const messages=[],assets=[];
 const prior=globalThis.self;
 t.after(()=>{if(prior===undefined)delete globalThis.self;else globalThis.self=prior;});
 globalThis.self={postMessage:(data,transfer)=>messages.push(structuredClone(data,{transfer}))};
 let unavailable=true;
 t.mock.method(globalThis,'fetch',async url=>{
  assert.equal(url.protocol,'file:');
  assets.push(url.pathname);
  if(unavailable)return new Response(null,{status:503});
  return new Response(await readFile(url));
 });
 await import('./backup-voice-worker.mjs');
 const speak=(id,text)=>self.onmessage({data:{id,text}});
 await speak(1,'First down.');
 assert.deepEqual(messages.shift(),{id:1,type:'error'});
 unavailable=false;
 assets.length=0;
 await Promise.all([speak(2,'First down.'),speak(3,'A gain of six yards.')]);
 assert.equal(assets.length,3,'WASM and both voice files are loaded once');
 assert.deepEqual(messages.map(message=>message.id),[2,3]);
 for(const {type,samples,rate} of messages){
  assert.equal(type,'audio');
  assert.equal(rate,16000);
  assert.ok(samples instanceof Float32Array);
  assert.ok(samples.length>rate/2);
  let power=0;
  for(const value of samples){
   assert.ok(Math.abs(value)<=1);
   power+=value*value;
  }
  assert.ok(Math.sqrt(power/samples.length)>.02,'rendered speech has a measurable waveform');
 }
 assert.notEqual(messages[0].samples.length,messages[1].samples.length);
});
