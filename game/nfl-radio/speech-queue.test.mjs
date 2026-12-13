import test from 'node:test';
import assert from 'node:assert/strict';
import {createBrowserSpeechQueue} from './speech-queue.mjs';

class FakeUtterance{
  constructor(text){this.text=text;}
}
function fakeSynth(){
  const events=[];
  const synth={
    speaking:false,
    pending:false,
    cancelCalls:0,
    getVoices(){return [];},
    resume(){events.push('resume');},
    cancel(){this.cancelCalls++;events.push('cancel');},
    speak(utterance){
      events.push(`queued:${utterance.text}`);
      setTimeout(()=>{
        this.speaking=true;
        events.push(`start:${utterance.text}`);
        utterance.onstart?.();
        setTimeout(()=>{
          this.speaking=false;
          events.push(`end:${utterance.text}`);
          utterance.onend?.();
        },5);
      },0);
    }
  };
  return {synth,events};
}
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));

test('speaks queued items one at a time without canceling current speech',async()=>{
  const {synth,events}=fakeSynth();
  const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
  queue.enqueue('first',{key:'1',source:'play-by-play'});
  queue.enqueue('second',{key:'2',source:'game-update'});
  await sleep(30);
  assert.deepEqual(events.filter(x=>x.startsWith('start:')||x.startsWith('end:')),[
    'start:first','end:first','start:second','end:second'
  ]);
  assert.equal(synth.cancelCalls,0);
});

test('deduplicates keys and removing pending items never stops the active item',async()=>{
  const {synth,events}=fakeSynth();
  const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
  assert.equal(queue.enqueue('first',{key:'same',source:'play-by-play'}),true);
  assert.equal(queue.enqueue('duplicate',{key:'same',source:'play-by-play'}),false);
  assert.equal(queue.enqueue('later',{key:'later',source:'game-update'}),true);
  assert.equal(queue.removePending(item=>item.source==='game-update'),1);
  await sleep(20);
  assert.ok(events.includes('start:first'));
  assert.ok(events.includes('end:first'));
  assert.ok(!events.includes('start:later'));
  assert.equal(synth.cancelCalls,0);
});

test('canceling an active command settles the queue even without browser cancel events',async()=>{
 const spoken=[],ended=[];
 const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.enqueue('command',{source:'voice-command',key:'command',onError:error=>ended.push(error)});
 queue.enqueue('live play',{source:'play-by-play',key:'play'});
 queue.cancel(item=>item.source==='voice-command');
 await sleep(5);
 assert.deepEqual(ended,['canceled']);assert.equal(spoken.at(-1).text,'live play');assert.equal(queue.state().current.source,'play-by-play');
 spoken.at(-1).onstart();spoken.at(-1).onend();assert.equal(queue.state().speaking,false);
});
test('queued plays reevaluate filters and cannot duck audio after cancellation',async()=>{
 const spoken=[],hooks=[];let allowed=true;
 const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.enqueue('first',{key:'first',onStart:()=>hooks.push('start'),onError:()=>hooks.push('restore')});
 queue.enqueue('filtered play',{key:'second',shouldPlay:()=>allowed,onSkip:()=>hooks.push('skip')});
 allowed=false;const canceled=spoken[0];queue.cancel(item=>item.key==='first');canceled.onstart?.();
 await sleep(5);assert.deepEqual(hooks,['restore','skip']);assert.equal(spoken.length,1);assert.equal(queue.state().speaking,false);
});
test('microphone suspension pauses queue draining and restores announcements afterwards',()=>{
 const spoken=[];const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.setSuspended(true);queue.enqueue('after microphone',{key:'mic'});assert.equal(spoken.length,0);
 queue.setSuspended(false);assert.equal(spoken[0].text,'after microphone');spoken[0].onstart();spoken[0].onend();
});
test('voice choice is resolved when a queued item starts, including late-loaded voices',async()=>{
 const spoken=[];let voices=[],choice='preferred';
 const synth={getVoices:()=>voices,resume(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,getVoicePreferences:()=>({voiceURI:choice})});
 queue.enqueue('first',{key:'one'});queue.enqueue('second',{key:'two',rate:1.1,pitch:1.08});
 voices=[{voiceURI:'preferred',name:'Natural',lang:'en-US'}];spoken[0].onstart();spoken[0].onend();await sleep(5);
 assert.equal(spoken[1].voice.voiceURI,'preferred');assert.equal(spoken[1].rate,1.1);assert.equal(spoken[1].pitch,1.08);spoken[1].onstart();spoken[1].onend();
});

test('a stalled browser retries the head item without losing the FIFO backlog',async()=>{
 const spoken=[];const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,startTimeoutMs:12});
 queue.enqueue('first',{key:'1'});queue.enqueue('second',{key:'2'});
 await sleep(18);
 assert.equal(spoken.length,2);assert.equal(spoken[1].text,'first');
 spoken[0].onend();assert.equal(queue.state().current.key,'1','late old callback cannot finish retry');
 spoken[1].onstart();spoken[1].onend();await sleep(3);
 assert.equal(spoken[2].text,'second');spoken[2].onstart();spoken[2].onend();assert.equal(queue.state().queued,0);
});
test('blocked voice retains all calls until a user unlocks speech',async()=>{
 const spoken=[];const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.enqueue('first',{key:'1'});queue.enqueue('second',{key:'2'});
 spoken[0].onerror({error:'not-allowed'});
 assert.equal(queue.state().blocked,true);assert.equal(queue.state().queued,2);
 queue.unlock();assert.equal(spoken[1].text,'first');spoken[1].onstart();spoken[1].onend();await sleep(3);
 assert.equal(spoken[2].text,'second');spoken[2].onstart();spoken[2].onend();assert.equal(queue.state().blocked,false);
});
test('reports audio as speaking only on start and retries a broken saved voice with the device default',async()=>{
 const spoken=[];
 const synth={getVoices:()=>[{name:'Premium',voiceURI:'premium',lang:'en-US'}],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,getVoicePreferences:()=>({voiceURI:'premium'})});
 queue.enqueue('First and ten');
 assert.equal(queue.state().starting,true);
 assert.equal(queue.state().speaking,false);
 assert.equal(spoken[0].voice.voiceURI,'premium');
 spoken[0].onerror({error:'voice-unavailable'});
 await sleep(5);
 assert.equal(spoken[1].voice,undefined);
 spoken[1].onstart();
 assert.equal(queue.state().activated,true);
 assert.equal(queue.state().speaking,true);
 spoken[1].onend();
 assert.equal(queue.state().speaking,false);
 queue.enqueue('Another play');
 assert.equal(spoken[2].voice,undefined,'later calls skip the voice that failed');
 spoken[2].onstart();spoken[2].onend();
});
test('unlock sends no silent utterance and a real gesture starts audio immediately',()=>{
 const spoken=[];
 const synth={speaking:false,pending:false,getVoices:()=>[],resume(){},cancel(){this.pending=false;},speak(utterance){this.pending=true;spoken.push(utterance);}};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.unlock();
 assert.equal(spoken.length,0);
 assert.equal(queue.state().activated,false);
 queue.playNow('Play calls are on.',{forceDevice:true});
 assert.equal(spoken[0].text,'Play calls are on.');
 assert.equal(queue.state().starting,true);
 assert.equal(queue.state().activated,false);
 synth.speaking=true;synth.pending=false;
 spoken[0].onstart();
 assert.equal(queue.state().activated,true);
 spoken[0].onend();
});
test('an immediate request that ends without starting retries on the device voice',async()=>{
 const spoken=[];
 const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.playNow('A prior play');
 spoken[0].onend();
 assert.equal(queue.state().activated,false);
 await sleep(5);
 assert.equal(spoken[1].text,'A prior play');
 spoken[1].onstart();spoken[1].onend();
 assert.equal(queue.state().activated,true);
});
test('a requested replay starts ahead of blocked or speaking live calls and preserves the backlog',async()=>{
 const spoken=[];
 const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.enqueue('First live play',{key:'one'});
 spoken[0].onerror({error:'not-allowed'});
 queue.enqueue('Second live play',{key:'two'});
 assert.equal(queue.state().queued,2);
 queue.playNow('Historical play',{key:'replay'});
 assert.equal(spoken[1].text,'Historical play');
 spoken[1].onstart();spoken[1].onend();
 await sleep(5);
 assert.equal(spoken[2].text,'First live play');
 spoken[2].onstart();
 queue.playNow('Another replay',{key:'next-replay'});
 assert.equal(spoken[3].text,'Another replay');
 spoken[2].onend();
 assert.equal(queue.state().current.key,'next-replay');
 queue.cancel(item=>item.key==='next-replay');
 await sleep(5);
 assert.equal(spoken[4].text,'First live play');
 spoken[4].onstart();spoken[4].onend();
 await sleep(5);
 assert.equal(spoken[5].text,'Second live play');
 spoken[5].onstart();spoken[5].onend();
});
test('missing end callback recovers and a queued correction is read rather than dropped',async()=>{
 const spoken=[];let text='old description';
 const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,minimumSpeechTimeoutMs:5});
 queue.enqueue('A',{key:'1'});spoken[0].onstart();queue.enqueue('old description',{key:'2',getText:()=>text});text='corrected description';
 await sleep(165);assert.equal(spoken[1].text,'A');spoken[1].onstart();spoken[1].onend();await sleep(3);
 assert.equal(spoken[2].text,'corrected description');spoken[2].onstart();spoken[2].onend();
});
test('microphone interruption preserves active play ahead of later calls',async()=>{
 const spoken=[];const synth={getVoices:()=>[],resume(){},cancel(){},speak:u=>spoken.push(u)};
 const queue=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 queue.enqueue('first',{key:'1'});queue.enqueue('second',{key:'2'});queue.setSuspended(true);
 assert.equal(queue.state().queued,2);queue.setSuspended(false);
 assert.equal(spoken[1].text,'first');spoken[0].onend();assert.equal(queue.state().current.key,'1');
 spoken[1].onstart();spoken[1].onend();await sleep(3);assert.equal(spoken[2].text,'second');spoken[2].onstart();spoken[2].onend();
});

test('optional natural renderer preserves FIFO and cancellation',async()=>{
 const calls=[];let cancelCount=0;
 const q=createBrowserSpeechQueue({synth:fakeSynth().synth,Utterance:FakeUtterance,getVoicePreferences:()=>({engine:'natural'}),renderNatural:(text,callbacks)=>{calls.push({text,...callbacks});return ()=>cancelCount++;}});
 q.enqueue('first');q.enqueue('second');assert.equal(calls.length,1);
 calls[0].onStart();calls[0].onEnd();await sleep(5);assert.equal(calls[1].text,'second');
 q.cancel();assert.equal(q.state().speaking,false);assert.equal(cancelCount,2);
});
test('natural synthesis failure falls back to browser for the same item',async()=>{
 const {synth,events}=fakeSynth();let fail;
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,getVoicePreferences:()=>({engine:'natural'}),renderNatural:(_text,callbacks)=>{fail=callbacks.onFallback;return ()=>{};}});
 q.enqueue('fallback play');fail();await sleep(20);assert.ok(events.includes('end:fallback play'));assert.equal(q.state().speaking,false);
});
test('a natural voice that never starts falls back without losing the play',async()=>{
 const {synth,events}=fakeSynth();let canceled=0;
 const queue=createBrowserSpeechQueue({
  synth,Utterance:FakeUtterance,getVoicePreferences:()=>({engine:'natural'}),naturalStartTimeoutMs:15,
  renderNatural:()=>()=>canceled++
 });
 queue.enqueue('Play from the device');
 await sleep(45);
 assert.equal(canceled,1);
 assert.ok(events.includes('end:Play from the device'));
 assert.equal(queue.state().speaking,false);
});

test('volume zero never announces speech or ducks the station and leaves no stale calls',()=>{
 const spoken=[],hooks=[];
 let volume=0;
 const synth={getVoices:()=>[],speak:u=>spoken.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,getVoicePreferences:()=>({volume})});
 q.enqueue('Muted play',{key:'run',onStart:()=>hooks.push('duck'),onSkip:()=>hooks.push('skip')});
 assert.deepEqual(hooks,['skip']);assert.equal(spoken.length,0);
 assert.equal(q.state().speaking,false);assert.equal(q.state().queued,0);
 volume=1;q.enqueue('Next play',{key:'run'});
 assert.equal(spoken[0].volume,1);spoken[0].onstart();spoken[0].onend();
});

test('a lagging speaking flag never cancels a call that received its own start event',t=>{
 t.mock.timers.enable({apis:['setTimeout','setInterval']});
 const spoken=[],hooks=[];
 const google={voiceURI:'local',name:'Google US English',localService:true,lang:'en-US'};
 const synth={speaking:false,pending:false,getVoices:()=>[google],cancel:()=>hooks.push('cancel'),speak:u=>spoken.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 q.enqueue('First down',{key:'first',onStart:()=>hooks.push('duck'),onEnd:()=>hooks.push('restore')});
 assert.equal(spoken[0].voice,google);
 spoken[0].onstart();
 assert.equal(q.state().speaking,true);
 t.mock.timers.tick(2000);
 assert.deepEqual(hooks,['duck']);
 assert.equal(spoken.length,1);
 assert.equal(q.state().speaking,true);
 spoken[0].onend({elapsedTime:2});
 assert.deepEqual(hooks,['duck','restore']);
 assert.equal(q.state().speaking,false);
});

test('a missing completion times out, retries the same play and preserves the backlog',t=>{
 t.mock.timers.enable({apis:['setTimeout','setInterval']});
 const spoken=[],hooks=[];
 let cancellations=0;
 const synth={speaking:true,getVoices:()=>[],cancel(){cancellations++;},speak:u=>spoken.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,minimumSpeechTimeoutMs:5000});
 q.enqueue('Live play',{key:'play',onStart:()=>hooks.push('duck'),onError:reason=>hooks.push(reason)});
 spoken[0].onstart();q.enqueue('Next play',{key:'next'});
 synth.speaking=false;
 t.mock.timers.tick(4500);
 assert.deepEqual(hooks,['duck']);
 assert.equal(cancellations,0);
 t.mock.timers.tick(500);
 t.mock.timers.tick(1);
 assert.equal(cancellations,1);
 assert.deepEqual(hooks,['duck','speech-timeout']);
 assert.equal(spoken[1].text,'Live play');
 spoken[0].onend();
 spoken[1].onstart();
 t.mock.timers.tick(5000);
 assert.equal(q.state().blocked,true);
 assert.equal(q.state().queued,2);
 assert.deepEqual(hooks,['duck','speech-timeout','duck','speech-blocked']);
 q.cancel();
});

test('Test voice and live plays use native en-US synchronously without a network voice or Web Audio',t=>{
 const prior=Object.getOwnPropertyDescriptor(globalThis,'AudioContext');
 t.after(()=>{
  if(prior)Object.defineProperty(globalThis,'AudioContext',prior);
  else delete globalThis.AudioContext;
 });
 const calls=[],spoken=[];
 Object.defineProperty(globalThis,'AudioContext',{configurable:true,value:class {
  constructor(){calls.push('context');}
  async resume(){calls.push('audio resume');}
 }});
 const remote={name:'Google US English',voiceURI:'google',lang:'en-US',localService:false};
 const synth={paused:false,getVoices:()=>[remote],speak:u=>spoken.push(u),
  cancel:()=>calls.push('cancel'),resume:()=>calls.push('resume')};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,backupAvailable:()=>true,
  renderBackup:()=>calls.push('backup'),renderNatural:()=>calls.push('natural')});
 q.playNow('Sound check.',{source:'voice-test'});
 assert.equal(spoken.length,1);
 spoken[0].onstart();spoken[0].onend({elapsedTime:1});
 q.enqueue('First down.',{source:'play-by-play'});
 assert.equal(spoken.length,2);
 spoken[1].onstart();spoken[1].onend({elapsedTime:1});
 for(const u of spoken){
  assert.equal(u.lang,'en-US');
  assert.equal(u.voice,undefined);
  assert.equal(u.volume,1);
  assert.equal(u.rate,1);
  assert.equal(u.pitch,1);
 }
 assert.deepEqual(calls,[]);
});

test('explicit backup selection bypasses native speech even when a local voice is present',()=>{
 const device=[],clips=[];
 const synth={getVoices:()=>[{name:'Google US English',voiceURI:'google',lang:'en-US',localService:true}],speak:u=>device.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,backupAvailable:()=>true,
  getVoicePreferences:()=>({engine:'backup'}),renderBackup:(text,callbacks)=>{clips.push({text,...callbacks});return ()=>{};}});
 q.playNow('Sound check.');
 assert.equal(clips[0].text,'Sound check.');
 clips[0].onStart();clips[0].onEnd();
 q.enqueue('First down.');
 assert.equal(clips[1].text,'First down.');
 clips[1].onStart();clips[1].onEnd();
 assert.deepEqual(device,[]);
});

test('live calls with no start or instant silent completion do not count as heard',async()=>{
 const spoken=[],ended=[];
 const synth={getVoices:()=>[],cancel(){},speak:u=>spoken.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance});
 q.enqueue('Second and ten.',{key:'play',source:'play-by-play',onEnd:()=>ended.push('played')});
 spoken[0].onend({elapsedTime:0});await sleep(10);
 assert.equal(spoken[1].text,'Second and ten.');
 spoken[1].onstart();spoken[1].onend({elapsedTime:0});
 assert.equal(q.state().blocked,true);assert.equal(q.state().activated,false);
 assert.deepEqual(ended,[]);
 q.unlock();spoken[2].onstart();spoken[2].onend({elapsedTime:1.5});
 assert.deepEqual(ended,['played']);assert.equal(q.state().queued,0);
});

test('natural audio interrupted after starting releases the radio while switching to device speech',()=>{
 const spoken=[],hooks=[];let callback;
 const synth={getVoices:()=>[],cancel(){},speak:u=>spoken.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,getVoicePreferences:()=>({engine:'natural'}),
  renderNatural:(_,c)=>{callback=c;return ()=>{};}});
 q.enqueue('A new play',{onStart:()=>hooks.push('duck'),onError:()=>hooks.push('restore'),onEnd:()=>hooks.push('restore')});
 callback.onStart();callback.onFallback();callback.onEnd();
 assert.equal(q.state().speaking,false);assert.equal(q.state().starting,true);
 spoken[0].onstart();spoken[0].onend();assert.deepEqual(hooks,['duck','restore','duck','restore']);
});

test('downloaded male speech runs independently when the browser lacks native speech synthesis',()=>{
 const starts=[];
 const q=createBrowserSpeechQueue({
  synth:null,Utterance:null,naturalReady:()=>true,
  getVoicePreferences:()=>({engine:'natural',naturalVoice:'am_fenrir'}),
  renderNatural:(text,options)=>{starts.push({text,options});return ()=>{};}
 });
 assert.equal(q.available(),true);
 assert.equal(q.playNow('Play calls are on.'),true);
 assert.equal(starts[0].options.voice,'am_fenrir');
 starts[0].options.onStart();assert.equal(q.state().speaking,true);
 starts[0].options.onEnd();
 assert.equal(q.enqueue('First down'),true);
 starts[1].options.onFallback();
 assert.equal(q.state().blocked,true);assert.equal(q.state().speaking,false);
 q.cancel();
});

test('failed Google and system voices pass the same call to the backup and keep later plays in order',async()=>{
 const device=[],clips=[],ended=[];
 const synth={getVoices:()=>[{name:'Google US English',voiceURI:'google',lang:'en-US',localService:true}],cancel(){},speak:u=>device.push(u)};
 const q=createBrowserSpeechQueue({synth,Utterance:FakeUtterance,backupAvailable:()=>true,
  renderBackup:(text,callbacks)=>{clips.push({text,...callbacks});return ()=>{};}});
 q.playNow('Sound check.',{onEnd:()=>ended.push('test')});
 q.enqueue('First down.',{key:'1',onEnd:()=>ended.push('play')});
 assert.equal(device[0].voice.voiceURI,'google');
 device[0].onerror({error:'network'});await sleep(5);
 assert.equal(device[1].voice,undefined);
 device[1].onerror({error:'synthesis-failed'});await sleep(5);
 assert.equal(clips[0].text,'Sound check.');
 assert.equal(q.state().speaking,false);
 clips[0].onStart();device[1].onend();
 assert.equal(q.state().usingBackup,true);
 assert.equal(q.state().speaking,true);
 clips[0].onEnd();await sleep(5);
 assert.equal(clips[1].text,'First down.');
 clips[1].onStart();clips[1].onEnd();
 assert.deepEqual(ended,['test','play']);
 assert.equal(device.length,2);
 q.resetDevice();q.playNow('Retry browser.');
 assert.equal(device[2].voice.voiceURI,'google');
 q.cancel();
});

test('no speech API still supports test and live speech with cancellation and stale callbacks ignored',async()=>{
 const clips=[];
 const q=createBrowserSpeechQueue({synth:null,Utterance:null,backupAvailable:()=>true,
  renderBackup:(text,callbacks)=>{clips.push({text,...callbacks});return ()=>{};}});
 assert.equal(q.available(),true);
 q.enqueue('Live call',{key:'1'});
 clips[0].onStart();
 q.playNow('Sound check.');
 assert.equal(clips[1].text,'Sound check.');
 clips[1].onStart();clips[1].onEnd();await sleep(5);
 clips[0].onStart();clips[0].onEnd();
 assert.equal(q.state().starting,true);
 assert.equal(clips[2].text,'Live call');
 clips[2].onStart();clips[2].onEnd();
 assert.equal(q.state().queued,0);assert.equal(q.state().speaking,false);
});

test('backup failure stops retries, keeps calls and permits another gesture to resume',async()=>{
 const clips=[];
 const q=createBrowserSpeechQueue({synth:null,Utterance:null,backupAvailable:()=>true,
  renderBackup:(text,callbacks)=>{clips.push({text,...callbacks});return ()=>{};}});
 q.playNow('First down.');
 clips[0].onFallback();await sleep(5);
 assert.equal(q.state().blocked,true);
 assert.equal(q.state().queued,1);
 assert.equal(clips.length,1);
 q.unlock();
 assert.equal(clips[1].text,'First down.');
 clips[1].onStart();clips[1].onEnd();
 assert.equal(q.state().blocked,false);
});
