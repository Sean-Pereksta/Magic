let worker=null,context=null,ready=false,loading=null,serial=0,pending=null,loadReject=null;
let backupWorker=null;
export const backupVoiceAvailable=()=>!!((globalThis.AudioContext||globalThis.webkitAudioContext)&&
 typeof Worker==='function'&&typeof WebAssembly==='object');
const listeners=new Set();
export const naturalVoiceReady=()=>ready;
let message='Optional free natural voice · download required.';
function status(text){if(text===message)return;message=text;for(const fn of listeners)fn(text);}
export function onNaturalVoiceStatus(fn){listeners.add(fn);fn(message);return ()=>listeners.delete(fn);}
export function unlockNaturalVoice(){
 try{const Context=globalThis.AudioContext||globalThis.webkitAudioContext;if(!Context)return;if(!context||context.state==='closed')context=new Context();void context.resume().catch(()=>{});}catch{}
}
// Start an independent audio path in the enabling tap. The short cue also
// lets listeners distinguish a media-output problem from a TTS problem.
export function startAnnouncerAudio(volume=1){
 if(!volume)return;
 unlockNaturalVoice();
 if(!context)return;
 try{
  const tone=context.createOscillator(),gain=context.createGain(),at=context.currentTime;
  tone.frequency.value=660;
  gain.gain.setValueAtTime(0,at);
  gain.gain.linearRampToValueAtTime(.055*volume,at+.012);
  gain.gain.exponentialRampToValueAtTime(.0001,at+.14);
  tone.connect(gain);gain.connect(context.destination);
  tone.onended=()=>{tone.disconnect();gain.disconnect();};
  tone.start(at);tone.stop(at+.15);
 }catch{} // Device speech is still available without Web Audio.
}
function reset(reason){
 const active=worker;ready=false;worker?.terminate();worker=null;loading=null;
 const reject=loadReject;loadReject=null;reject?.(new Error(reason));
 if(pending?.worker===active)pending.fallback();status(`${reason} Using device voice; you can retry the download.`);
}
export function loadNaturalVoice(){
 unlockNaturalVoice();if(ready)return Promise.resolve();if(loading)return loading;
 if(!context||typeof Worker==='undefined')return Promise.reject(new Error('Natural voice is unavailable in this browser.'));
 status('Downloading natural voice… first download may exceed 100 MB.');
 loading=new Promise((resolve,reject)=>{
  const timer=setTimeout(()=>reset('Voice download timed out.'),180000);
  loadReject=error=>{clearTimeout(timer);reject(error);};
  try{worker=new Worker(new URL('./natural-voice-worker.mjs',import.meta.url),{type:'module'});}catch{reset('Voice worker could not start.');return;}
  const active=worker;
  active.onerror=()=>{if(worker===active)reset('Natural voice could not load.');};
  active.onmessage=({data})=>{
   if(worker!==active)return;
   if(data.type==='progress')status(`Downloading voice file: ${data.progress}% · device voice remains available`);
   if(data.type==='ready'){clearTimeout(timer);loadReject=null;ready=true;status('Natural voice ready · runs on this device.');resolve();}
   if(data.type==='error'&&(!ready||pending?.id===data.id)){reset('Natural voice encountered an error.');}
   if(data.type==='audio'&&pending?.worker===active&&pending.id===data.id)pending.play(data);
  };
  try{active.postMessage({type:'load'});}catch{reset('Voice worker could not load.');}
 });
 // Allow retry after synchronous worker-construction failures as well.
 loading.catch(()=>{loading=null;});return loading;
}
// A valid model response should contain a finite speech waveform, not just
// digital silence or numerical noise below -80 dBFS.
function hasSignal(samples){
 if(!(samples instanceof Float32Array)||!samples.length)return false;
 let peak=0;
 for(const sample of samples){
  if(!Number.isFinite(sample))return false;
  peak=Math.max(peak,Math.abs(sample));
 }
 return peak>1e-4;
}

export function tryNaturalSpeech(text,{voice='am_fenrir',rate=1,volume=1,onStart,onEnd,onFallback}={}){
 if(!ready||!worker||context?.state!=='running')return null;
 return renderSpeech(worker,text,{voice,rate,volume,onStart,onEnd,onFallback});
}

// Kept separate from the optional neural model and from station volume.
// Only a failed device voice or an explicit backup selection loads these files.
export function tryBackupSpeech(text,options={}){
 if(!backupVoiceAvailable()||pending)return null;
 unlockNaturalVoice();
 if(!context)return null;
 if(!backupWorker){
  let active;
  try{active=new Worker(new URL('./backup-voice-worker.mjs',import.meta.url),{type:'module'});}
  catch{return null;}
  backupWorker=active;
  const fail=()=>{
   if(active!==backupWorker)return;
   active.terminate();backupWorker=null;
   if(pending?.worker===active)pending.fallback();
  };
  active.onerror=active.onmessageerror=fail;
  active.onmessage=({data})=>{
   if(pending?.worker!==active||pending.id!==data.id)return;
   if(data.type==='audio')pending.play(data);
   else fail();
  };
 }
 return renderSpeech(backupWorker,text,options);
}

function renderSpeech(renderer,text,{voice,rate=1,volume=1,onStart,onEnd,onFallback}){
 const audio=context;
 if(pending||!Number.isFinite(volume)||volume<=0)return null;
 const id=++serial;
 let source=null,gain=null,done=false,started=false,clockCheck;
 const timer=setTimeout(()=>{
  if(pending?.id!==id)return;
  if(renderer===worker)reset('Natural voice was too slow.');
  else fallback();
 },20000);
 function settle(callback){
  if(done)return;
  done=true;
  clearTimeout(timer);clearTimeout(clockCheck);
  audio.removeEventListener?.('statechange',checkState);
  if(pending?.id===id)pending=null;
  if(source){
   source.onended=null;
   try{source.stop();}catch{}
   source.disconnect();gain?.disconnect();
  }
  callback?.();
 }
 function fallback(){settle(onFallback);}
 function checkState(){if(audio.state!=='running')fallback();}
 audio.addEventListener?.('statechange',checkState);
 pending={id,worker:renderer,fallback,play({samples,rate:sampleRate}){
  if(done||source)return;
  clearTimeout(timer);
  if(audio.state!=='running'||!hasSignal(samples)||!Number.isFinite(sampleRate)||sampleRate<=0)return fallback();
  try{
   const buffer=audio.createBuffer(1,samples.length,sampleRate);
   buffer.copyToChannel(samples,0);
   source=audio.createBufferSource();source.buffer=buffer;
   if(renderer===backupWorker)source.playbackRate.value=rate;
   gain=audio.createGain();gain.gain.value=volume;
   source.connect(gain);gain.connect(audio.destination);
   // start() only schedules the clip. Mobile browsers can suspend the graph
   // while the worker is generating speech, or leave its clock stalled.
   const scheduled=audio.currentTime;
   function verifyStart(attempt=0){
    if(done||started)return;
    if(audio.state!=='running')return fallback();
    if(audio.currentTime>scheduled){started=true;onStart?.();return;}
    if(attempt>=20)return fallback();
    clockCheck=setTimeout(()=>verifyStart(attempt+1),40);
   }
   source.onended=()=>{
    if(done)return;
    if(audio.state!=='running'||audio.currentTime<=scheduled)return fallback();
    verifyStart();
    settle(onEnd);
   };
   source.start();verifyStart();
  }catch{fallback();}
 }};
 try{renderer.postMessage({type:'speak',id,text,voice,rate});}catch{fallback();}
 return ()=>settle();
}
