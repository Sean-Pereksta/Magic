// Loaded before the module graph so the existing queue, radio and microphone
// all use the same device adapters. On the website this file is inert.
(function install(device){
  if(!device)return;
  document.documentElement.dataset.android='true';
  let sequence=0,utterance,station,recognition,radio=false,calls=false,recaps=false;
  const requests=new Map(),pending=new Map(),speech=new EventTarget();
  let stopping=false;
  let endedAt=0;
  addEventListener('nfl-radio:live',({detail})=>{
    if(!calls||radio||detail.stale){endedAt=0;return;}
    const selected=detail.events.filter(e=>detail.histories.has(String(e.id)));
    const final=selected.length&&selected.every(e=>(e.competitions?.[0]?.status||e.status)?.type?.state==='post');
    endedAt=final?(endedAt||Date.now()):0;
    if(endedAt&&Date.now()-endedAt>120000&&!utterance)stop();
  });
  // Stop listeners disable each source in turn. Never restart the native
  // service while another source is still processing the same Stop event.
  const update=()=>{if(!stopping)device.playback(radio,calls||recaps);};
  function stop(){
    stopping=true;
    try{emit('device-stop');}
    finally{
      endedAt=0;
      radio=calls=recaps=stopping=false;
      update();
    }
  }
  const emit=name=>window.dispatchEvent(new Event('nfl-radio:'+name));
  addEventListener('nfl-radio:voice-state',({detail})=>{calls=detail.enabled;update();});
  addEventListener('nfl-radio:recaps',({detail})=>{recaps=detail.enabled;update();});
  addEventListener('pagehide',()=>device.playback(false,false));

  speech.getVoices=()=>JSON.parse(device.voices());
  speech.speak=message=>{
    utterance=message;message.id=++sequence;
    device.speak(message.id,message.text,message.voice?.voiceURI||'',message.rate,message.pitch,message.volume);
  };
  speech.cancel=()=>{utterance=null;device.cancelSpeech();};
  class Utterance {
    constructor(text){Object.assign(this,{text,rate:1,pitch:1,volume:1});}
  }
  class Recognition {
    start(){recognition=this;this.id=++sequence;device.listen(this.id);}
    stop(){device.endListening(this.id,false);}
    abort(){if(recognition===this)recognition=null;device.endListening(this.id,true);}
  }
  for(const [key,value] of Object.entries({speechSynthesis:speech,SpeechSynthesisUtterance:Utterance,SpeechRecognition:Recognition})){
    Object.defineProperty(window,key,{value,configurable:true});
  }
  class Station extends EventTarget {
    id=++sequence;
    level=1;
    paused=true;
    get volume(){return this.level;}
    set volume(value){this.level=value;if(station===this)device.volume(this.id,value);}
    play(){
      station=this;this.paused=false;
      device.play(this.id,this.src,this.level);
      return Promise.resolve();
    }
    pause(){
      this.paused=true;
      if(this===station){device.pause(this.id);this.dispatchEvent(new Event('pause'));}
    }
    removeAttribute(key){if(key==='src')this.src=null;}
    getAttribute(key){return this[key]??null;}
    load(){if(!this.src&&station===this){station=null;device.release(this.id);}}
  }
  window.RadioDevice={
    audio:()=>new Station(),
    broadcast(value){radio=value;update();},
    json(url){
      // Recaps and the live tracker often request the same feed on one tick.
      if(pending.has(url))return pending.get(url);
      const id=++sequence;
      const request=new Promise((resolve,reject)=>{
        requests.set(id,{resolve,reject});device.fetchGame(id,url);
      }).finally(()=>{pending.delete(url);requests.delete(id);});
      pending.set(url,request);
      return request;
    },
    receive(type,id,data){
      if(type==='device-stop'){stop();return;}
      if(type==='tick'){emit(type);return;}
      if(type==='data'){
        const request=requests.get(id);
        requests.delete(id);
        if(request){
          try{request.resolve(JSON.parse(data));}catch(error){request.reject(error);}
        }
      }else if(type==='voiceschanged')speech.dispatchEvent(new Event(type));
      else if(type==='voice'&&utterance?.id===id){
        const message=utterance;
        if(data!=='start')utterance=null;
        message['on'+data]?.({error:'synthesis-failed'});
      }else if(type==='station'&&station?.id===id){
        station.dispatchEvent(new Event(data));
      }else if(type==='command'&&recognition?.id===id){
        const session=recognition;
        if(data==='start'){session.onstart?.();return;}
        recognition=null;
        if(data==='error'||data==='not-allowed')session.onerror?.({error:data});
        else{session.onresult?.({results:[[{transcript:data.slice(1)}]]});session.onend?.();}
      }
    }
  };
})(window.CatnmiceAndroid);
