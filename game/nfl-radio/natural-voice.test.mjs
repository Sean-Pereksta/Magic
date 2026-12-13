import {test} from 'node:test';
import assert from 'node:assert/strict';

let session=0;
async function setup(t){
 const workers=[],clips=[],events=[];
 const globals={Worker:globalThis.Worker,AudioContext:globalThis.AudioContext};
 t.after(()=>{
  for(const [key,value] of Object.entries(globals)){
   if(value===undefined)delete globalThis[key];else globalThis[key]=value;
  }
 });
 globalThis.Worker=class {
  constructor(){workers.push(this);}
  postMessage(msg){this.request=msg;}
  terminate(){this.stopped=true;}
  emit(data){this.onmessage({data});}
 };
 let audio;
 globalThis.AudioContext=class extends EventTarget{
  constructor(){super();audio=this;this.state='running';this.currentTime=1;}
  async resume(){}
  createBuffer(){return {copyToChannel(){}};}
  createBufferSource(){
   const source={start(){this.active=true;},stop(){this.active=false;},connect(){},disconnect(){}};
   clips.push(source);return source;
  }
  createGain(){return {gain:{},connect(){},disconnect(){}};}
 };
 const api=await import('./natural-voice.mjs?test='+ ++session);
 const loading=api.loadNaturalVoice(),worker=workers[0];
 worker.emit({type:'ready'});await loading;
 function speak(volume=1){
  return api.tryNaturalSpeech('First and ten.',{volume,onStart:()=>events.push('start'),onEnd:()=>events.push('end'),onFallback:()=>events.push('fallback')});
 }
 function send(samples=[0,.1,-.2],id=worker.request.id){
  worker.emit({type:'audio',id,samples:Float32Array.from(samples),rate:24000});
 }
 return {api,worker,workers,clips,events,audio,speak,send};
}

test('natural speech rejects silent, empty and invalid PCM without reporting a start',async t=>{
 const {speak,send,events,clips}=await setup(t);
 assert.equal(speak(0),null);
 for(const samples of [[],[0,0],[1e-9,-1e-9],[.2,NaN],[Infinity]]){
  speak();send(samples);send();
 }
 assert.equal(clips.length,0);
 assert.deepEqual(events,Array(5).fill('fallback'));
});

test('an interrupted context while generating speech falls back once and ignores late messages',async t=>{
 const {audio,worker,events,clips,speak,send}=await setup(t);
 speak();const old=worker.request.id;
 audio.state='interrupted';send();
 assert.equal(clips.length,0);
 audio.state='running';speak();send(undefined,old);
 worker.emit({type:'error',id:old});
 send();send();
 assert.equal(clips.length,1);
 assert.deepEqual(events,['fallback']);
 audio.currentTime+=.1;
 clips[0].onended();
 assert.deepEqual(events,['fallback','start','end']);
});

test('scheduled audio needs a moving clock, and suspension cleans up before fallback',async t=>{
 const {audio,speak,send,events,clips}=await setup(t);
 t.mock.timers.enable({apis:['setTimeout']});
 speak();send();
 assert.deepEqual(events,[]);
 t.mock.timers.tick(40);
 assert.deepEqual(events,[]);
 audio.currentTime+=.1;
 t.mock.timers.tick(40);
 assert.deepEqual(events,['start']);
 const oldEnd=clips[0].onended;
 audio.state='suspended';audio.dispatchEvent(new Event('statechange'));
 oldEnd();
 assert.equal(clips[0].active,false);
 assert.deepEqual(events,['start','fallback']);
});

test('a stalled clock falls back, but a canceled attempt never reports a late start',async t=>{
 const {audio,speak,send,events,clips}=await setup(t);
 t.mock.timers.enable({apis:['setTimeout']});
 speak();send();
 for(let i=0;i<21;i++)t.mock.timers.tick(40);
 assert.deepEqual(events,['fallback']);
 assert.equal(clips[0].active,false);
 const cancel=speak();send();cancel();
 audio.currentTime+=1;t.mock.timers.tick(100);
 assert.deepEqual(events,['fallback']);
 assert.equal(clips[1].active,false);
});

test('late callbacks from a failed worker cannot reset a replacement worker',async t=>{
 const {api,worker,workers,events,speak}=await setup(t);
 speak();worker.onerror();
 assert.deepEqual(events,['fallback']);
 const loading=api.loadNaturalVoice();
 worker.emit({type:'ready'});worker.onerror();
 assert.equal(speak(),null);
 workers[1].emit({type:'ready'});await loading;
 const cancel=speak();assert.equal(typeof cancel,'function');cancel();
 assert.deepEqual(events,['fallback']);
});
