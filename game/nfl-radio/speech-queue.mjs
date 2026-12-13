import {tryNaturalSpeech,unlockNaturalVoice,naturalVoiceReady,tryBackupSpeech,backupVoiceAvailable} from './natural-voice.mjs';
import {chooseVoice,readVoiceSettings} from './voice-settings.mjs';
const DEFAULT_RATE=1;
const DEVICE_FALLBACK_ERRORS=new Set([
  'voice-unavailable','language-unavailable','synthesis-unavailable','synthesis-failed',
  'network','audio-busy','audio-hardware','speech-start-timeout','speech-timeout','speech-stopped','speech-too-short'
]);

const available=(synth,Utterance)=>!!synth&&typeof Utterance==='function';

export function createBrowserSpeechQueue({
  synth=globalThis.speechSynthesis,
  Utterance=globalThis.SpeechSynthesisUtterance,
  getVoicePreferences=readVoiceSettings,
  renderNatural=tryNaturalSpeech,
  naturalReady=naturalVoiceReady,
  renderBackup=tryBackupSpeech,
  backupAvailable=backupVoiceAvailable,
  startTimeoutMs=4000,
  naturalStartTimeoutMs=8000,
  minimumSpeechTimeoutMs=5500,
  healthCheckMs=450
}={}){
  const queue=[];
  const keys=new Set();
  const listeners=new Set();
  const failedVoices=new Set();
  let current=null;
  let preferBackup=false;
  let suspended=false;
  let blocked=false;
  let activated=false;
  let healthCheck=null;
  let watchdog=null;
  const clearWatchdog=()=>{
    clearTimeout(watchdog);watchdog=null;
    clearInterval(healthCheck);healthCheck=null;
  };
  const arm=(fn,ms)=>{clearWatchdog();watchdog=setTimeout(fn,ms);watchdog.unref?.();};

  const hasDeviceSpeech=()=>available(synth,Utterance);
  const canSpeak=()=>hasDeviceSpeech()||backupAvailable()||(getVoicePreferences().engine==='natural'&&naturalReady());
  const usableVoices=()=>{
    try{return (synth?.getVoices?.()||[]).filter(v=>!failedVoices.has(v.voiceURI));}
    catch{return [];}
  };
  const resetDevice=()=>{
    preferBackup=false;
    failedVoices.clear();
    for(const item of [...queue,current]){
      if(item){item.useBackup=false;item.useDeviceDefault=false;item.retries=0;}
    }
  };
  const state=()=>({
    available:canSpeak(),
    usingBackup:current?.renderer==='backup'||(!current&&preferBackup),
    blocked,
    activated,
    suspended,
    starting:!!current&&!current.started,
    speaking:!!current?.started,
    queued:queue.length,
    current:current?{key:current.key,source:current.source,text:current.text}:null
  });

  const notify=()=>{
    const snapshot=state();
    for(const listener of listeners){
      try{listener(snapshot);}catch{}
    }
  };

  const resume=()=>{
    if(!canSpeak())return false;
    try{synth?.resume?.();}catch{}
    return true;
  };

  const prepareGesture=()=>{
    // Resume Web Audio while still in the original tap. A browser speech
    // failure may arrive asynchronously, after user activation has expired.
    if(backupAvailable()||getVoicePreferences().engine==='natural')unlockNaturalVoice();
    if(!resume())return false;
    if(blocked){
      blocked=false;
      for(const item of queue){item.retries=0;item.useDeviceDefault=false;item.useBackup=false;}
    }
    return true;
  };

  const unlock=()=>{
    if(!prepareGesture())return false;
    drain();
    notify();
    // A zero-volume warmup can block or mute the first real Android call.
    // Activation and testing use an audible utterance in the tap handler.
    return true;
  };

  const finish=(item,ok,error)=>{
    if(current!==item)return;
    clearWatchdog();
    item.utterance=null;
    current=null;
    item.cancelRenderer?.();item.cancelRenderer=null;
    if(item.key)keys.delete(item.key);
    try{
      if(ok)item.onEnd?.();
      else item.onError?.(error||'speech-error');
    }catch{}
    notify();
    setTimeout(drain,0);
  };

  function recover(item,error){
    if(current!==item)return;
    clearWatchdog();
    current=null; // Ignore cancellation callbacks from the failed attempt.
    activated=false;
    item.cancelRenderer?.();item.cancelRenderer=null;
    try{synth?.cancel?.();}catch{}
    const failedVoice=item.utterance?.voice?.voiceURI;
    if(failedVoice&&DEVICE_FALLBACK_ERRORS.has(error))failedVoices.add(failedVoice);
    item.utterance=null;
    item.retries=(item.retries||0)+1;
    queue.unshift(item); // Preserve FIFO order and the de-duplication key.
    // A pinned Google voice can fail independently of the phone's default.
    // Retrying a failed default through that same service cannot fix a
    // missing speech engine. Switch the same call to independent PCM audio.
    if(item.renderer==='backup'){
      preferBackup=false;
      blocked=true;
    }else if(backupAvailable()&&(!failedVoice||error==='not-allowed'||item.useDeviceDefault)){
      item.useBackup=true;
    }else{
      item.useDeviceDefault=hasDeviceSpeech();
      blocked=error==='not-allowed'||item.retries>1;
    }
    try{item.onError?.(blocked?'speech-blocked':error);}catch{}
    notify();
    if(!blocked)setTimeout(drain,0);
  }

  function drain(){
    if(suspended||blocked||current||!queue.length)return;
    if(!resume()){
      while(queue.length){
        const item=queue.shift();
        if(item.key)keys.delete(item.key);
        try{item.onError?.('speech-unavailable');}catch{}
      }
      notify();
      return;
    }

    let item=null;
    while(queue.length&&!item){
      const candidate=queue.shift();
      if(candidate.shouldPlay&&!candidate.shouldPlay()){
        if(candidate.key)keys.delete(candidate.key);
        try{candidate.onSkip?.();}catch{}
        continue;
      }
      item=candidate;
    }
    if(!item){notify();return;}

    const preferences=getVoicePreferences();
    if(preferences.volume===0||item.volume===0){
      // Never mute the radio, mark a call as spoken or build a backlog for a muted listener.
      if(item.key)keys.delete(item.key);
      try{item.onSkip?.();}catch{}
      notify();setTimeout(drain,0);
      return;
    }
    current=item;
    item.started=false;
    notify();

    const energy=(preferences.energy??.5)*2;
    item.spokenRate=Math.max(.5,Math.min(2, (preferences.speed??1)*(1+((item.rate??DEFAULT_RATE)-1)*energy)));
    item.spokenPitch=Math.max(.4,Math.min(1.7, (preferences.pitch??1)*(1+((item.pitch??1)-1)*energy)));
    item.spokenVolume=(preferences.volume??1)*(item.volume??1);
    if(!item.useBackup&&!item.useDeviceDefault&&preferences.engine==='natural'&&
       (!item.forceDevice||!hasDeviceSpeech())){
      renderClip(item,'natural',renderNatural,()=>speakDefault(item,preferences));
    }else speakDefault(item,preferences);
  }

  function speakDefault(item,preferences){
    if(backupAvailable()&&(!hasDeviceSpeech()||item.useBackup||(!item.forceDevice&&
       (preferences.engine==='backup'||preferBackup)))){
      renderClip(item,'backup',renderBackup,()=>recover(item,'backup-unavailable'));
    }else speakBrowser(item);
  }

  function renderClip(item,renderer,render,onFallback){
    item.renderer=renderer;
    notify();
    let active=true;
    const valid=()=>active&&current===item;
    const fallback=()=>{
      if(!valid())return;
      active=false;
      clearWatchdog();
      item.cancelRenderer?.();item.cancelRenderer=null;
      if(item.started){
        item.started=false;
        try{item.onError?.('speech-stopped');}catch{}
        notify();
      }
      onFallback();
    };
    let cancel;
    const text=item.getText?.()||item.text;
    try{
      cancel=render(text,{
        voice:getVoicePreferences().naturalVoice,rate:item.spokenRate,volume:item.spokenVolume,
        onStart:()=>{
          if(!valid())return;
          if(renderer==='backup')preferBackup=true;
          markStarted(item,2500+text.length*130/item.spokenRate);
        },
        onEnd:()=>{if(valid())finish(item,true);},
        onFallback:fallback
      });
    }catch{fallback();return;}
    if(!valid())return;
    if(!cancel){fallback();return;}
    item.cancelRenderer=()=>{active=false;cancel();};
    if(!item.started)arm(fallback,naturalStartTimeoutMs);
  }

  function markStarted(item,estimate){
    if(item.started)return;
    activated=true;item.started=true;
    arm(()=>recover(item,'speech-timeout'),Math.max(minimumSpeechTimeoutMs,estimate));
    try{item.onStart?.();}catch{}
    notify();
  }

  function speakBrowser(item){
    item.renderer='device';
    if(!hasDeviceSpeech()){recover(item,'not-allowed');return;}
    try{
      const utterance=new Utterance(item.getText?.()||item.text);
      item.utterance=utterance; // Keep the utterance alive until completion (mobile engines).
      utterance.lang=item.lang||'en-US';
      utterance.rate=item.spokenRate;
      utterance.pitch=item.spokenPitch;
      utterance.volume=item.spokenVolume;
      const voices=item.useDeviceDefault?[]:usableVoices();
      const voice=item.useDeviceDefault?null:chooseVoice(voices,getVoicePreferences().voiceURI);
      if(voice){utterance.voice=voice;utterance.lang=item.lang||voice.lang;}
      else if(item.useDeviceDefault){utterance.rate=1;utterance.pitch=1;}

      let done=false;
      let startedAt;
      utterance.onstart=()=>{
        if(done||current!==item||item.utterance!==utterance)return;
        if(item.started)return;
        const estimate=utterance.text.length*130/(utterance.rate||1);
        const start=()=>{
          startedAt=Date.now();
          markStarted(item,Math.min(2500,minimumSpeechTimeoutMs/2)+estimate);
          if(current!==item||item.utterance!==utterance)return;
          // Some engines stop without issuing an end callback. Require two
          // idle readings to allow for transient changes in speech state.
          let idle=0;
          healthCheck=setInterval(()=>{
            if(done||current!==item||item.utterance!==utterance)return;
            idle=synth.speaking===false&&!synth.pending?idle+1:0;
            if(idle>=2){done=true;recover(item,'speech-stopped');}
          },healthCheckMs);
          healthCheck.unref?.();
        };
        if(synth.speaking!==false)start();
        else arm(()=>{
          if(done||current!==item||item.utterance!==utterance)return;
          if(synth.speaking)start();
          else {done=true;recover(item,'speech-stopped');}
        },healthCheckMs);
      };
      utterance.onend=event=>{
        if(done||current!==item||item.utterance!==utterance)return;
        done=true;
        if(!item.started)recover(item,'speech-start-timeout');
        // Some engines report start and end back-to-back without rendering
        // speech. Do not count those callbacks as a completed play.
        else if(utterance.text.length>=8&&Date.now()-startedAt<150&&event&&(event.elapsedTime??0)<.15)recover(item,'speech-too-short');
        else finish(item,true);
      };
      utterance.onerror=event=>{
        if(done||current!==item||item.utterance!==utterance)return;
        done=true;
        recover(item,event?.error||'speech-error');
      };
      arm(()=>{if(current===item)recover(item,'speech-start-timeout');},!voices.length&&backupAvailable()?Math.min(startTimeoutMs,1500):startTimeoutMs);
      synth.speak(utterance);
    }catch(error){
      recover(item,error?.message||'speech-error');
    }
  }

  const makeItem=(text,options)=>{
    const normalized=String(text??'').replace(/\s+/g,' ').trim();
    if(!normalized||!canSpeak())return null;
    return {
      text:normalized,
      getText:options.getText,
      key:options.key?String(options.key):'',
      source:options.source||'app',
      rate:options.rate,
      pitch:options.pitch,
      volume:options.volume,
      lang:options.lang,
      forceDevice:!!options.forceDevice,
      shouldPlay:options.shouldPlay,
      onStart:options.onStart,
      onEnd:options.onEnd,
      onError:options.onError,
      onSkip:options.onSkip
    };
  };
  const enqueue=(text,options={})=>{
    const item=makeItem(text,options);
    if(!item||(item.key&&keys.has(item.key)))return false;
    if(item.key)keys.add(item.key);
    queue.push(item);
    notify();
    drain();
    return true;
  };

  const removePending=predicate=>{
    let removed=0;
    for(let i=queue.length-1;i>=0;i--){
      const item=queue[i];
      if(!predicate||predicate(item)){
        queue.splice(i,1);
        if(item.key)keys.delete(item.key);
        removed++;
      }
    }
    if(!queue.length&&!current)blocked=false;
    if(removed)notify();
    return removed;
  };

  function playNow(text,options={}){
    const item=makeItem(text,options);
    if(!item||!prepareGesture())return false;
    removePending(pending=>pending.immediate||(item.key&&pending.key===item.key));
    if(current){
      const interrupted=current;
      current=null;
      clearWatchdog();
      interrupted.cancelRenderer?.();interrupted.cancelRenderer=null;
      interrupted.utterance=null;
      try{synth?.cancel?.();}catch{}
      if(interrupted.immediate||interrupted.source==='voice-command'||(item.key&&interrupted.key===item.key)){
        if(interrupted.key)keys.delete(interrupted.key);
      }else queue.unshift(interrupted);
      try{interrupted.onError?.('canceled');}catch{}
    }else if(synth?.pending||synth?.speaking){
      // Clear speech left over from a previous session.
      try{synth?.cancel?.();}catch{}
    }
    item.immediate=true;
    if(item.key)keys.add(item.key);
    queue.unshift(item);
    drain();
    notify();
    return true;
  }

  // Browser cancel() does not consistently fire onend/onerror on mobile.
  // Settle our queue explicitly so radio ducking and the next item always recover.
  const cancel=predicate=>{
    const removed=removePending(predicate);
    if(current&&(!predicate||predicate(current))){
      const item=current;
      finish(item,false,'canceled');
      try{synth?.cancel?.();}catch{}
      return removed+1;
    }
    return removed;
  };
  const setSuspended=value=>{
    suspended=!!value;
    if(suspended&&current){const item=current;current=null;clearWatchdog();item.cancelRenderer?.();item.cancelRenderer=null;queue.unshift(item);try{synth?.cancel?.();}catch{}try{item.onError?.('microphone-paused');}catch{}notify();}
    if(!suspended)drain();
    notify();
  };

  const subscribe=listener=>{
    listeners.add(listener);
    try{listener(state());}catch{}
    return ()=>listeners.delete(listener);
  };

  return {enqueue,playNow,unlock,resume,removePending,cancel,setSuspended,subscribe,state,available:canSpeak,usableVoices,resetDevice};
}

export const browserSpeechQueue=createBrowserSpeechQueue();
export const retryDeviceVoice=()=>browserSpeechQueue.resetDevice();
export const usableDeviceVoices=()=>browserSpeechQueue.usableVoices();
export const browserSpeechAvailable=()=>browserSpeechQueue.available();
export const unlockBrowserSpeech=()=>browserSpeechQueue.unlock();
export const resumeBrowserSpeech=()=>browserSpeechQueue.resume();
export const enqueueBrowserSpeech=(text,options)=>browserSpeechQueue.enqueue(text,options);
export const playBrowserSpeechNow=(text,options)=>browserSpeechQueue.playNow(text,options);
export const removeQueuedSpeech=predicate=>browserSpeechQueue.removePending(predicate);
export const getBrowserSpeechQueueState=()=>browserSpeechQueue.state();
export const onBrowserSpeechQueueState=listener=>browserSpeechQueue.subscribe(listener);

export const cancelBrowserSpeech=predicate=>browserSpeechQueue.cancel(predicate);
export const suspendBrowserSpeech=value=>browserSpeechQueue.setSuspended(value);
