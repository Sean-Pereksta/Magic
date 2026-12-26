// Audio is local presentation. It never consumes a turn, a random roll,
// a save slot or a multiplayer message. Only one music stream can play.
const tracks=[
  {file:'./assets/gameplay1.mp3',gain:.684},
  {file:'./assets/gameplay2.mp3',gain:1}
];
const effects={choose:'./assets/sounds/choose.mp3',march:'./assets/sounds/march.mp3',oar:'./assets/sounds/oar.mp3'};
const preferenceKey='catnmice.iron-throne.audio.v1';
const value=(n,defaultValue)=>Number.isFinite(n)?Math.max(0,Math.min(100,Math.round(n))):defaultValue;
const url=file=>new URL(file,import.meta.url).href;
const preference=raw=>({music:value(raw?.music,29),effects:value(raw?.effects,80),muted:raw?.muted===true});

export function orderCue(type,args){
  if(args?.order==='hold')return null;
  if(type==='order'||type==='structure')return 'march';
  if(type==='fleetEmbark'||type==='fleetOrder')return 'oar';
  return null;
}

export class CampaignAudio {
  constructor({create=()=>new Audio(),resolve=url,storage,update=()=>{}}={}){
    this.create=create;this.resolve=resolve;this.storage=storage;this.update=update;
    this.index=0;this.active=false;this.hidden=false;this.failed=new Set();
    this.voices=new Map();this.attempt=0;this.blocked=false;
    let restored;
    try{restored=JSON.parse(storage?.getItem(preferenceKey)||'null');}catch{}
    this.levels=preference(restored);
  }
  get audible(){return this.active&&!this.hidden&&!this.levels.muted;}
  get caption(){
    if(this.failed.size===tracks.length)return 'Music unavailable';
    if(this.levels.muted||!this.levels.music)return 'Music paused';
    if(this.blocked)return 'Tap to play music';
    return `Track ${this.index+1} of ${tracks.length}`;
  }
  set(changes){
    this.levels=preference({...this.levels,...changes});
    try{this.storage?.setItem(preferenceKey,JSON.stringify(this.levels));}catch{}
    this.sync();
  }
  // Arm the audio graph inside a player gesture. Browsers without Web
  // Audio still support playback and muting through ordinary media elements.
  unlock(){
    if(!this.active||this.hidden||this.levels.muted)return;
    if(!this.context&&!this.native){
      try{
        const Context=globalThis.AudioContext||globalThis.webkitAudioContext;
        this.context=new Context();
      }catch{this.native=true;}
    }
    if(this.context?.state==='suspended'||this.context?.state==='interrupted'){
      try{this.context.resume()?.catch(()=>{});}catch{}
    }
    if(this.blocked)this.sync();
  }
  voice(key){
    if(this.voices.has(key))return this.voices.get(key);
    const player=this.create();
    const v={player};
    this.voices.set(key,v);
    player.preload='auto';
    if(key!=='music')player.src=this.resolve(effects[key]);
    return v;
  }
  level(v,gain){
    if(this.context&&!v.output&&!v.native){
      try{
        const output=this.context.createGain();
        output.connect(this.context.destination);
        this.context.createMediaElementSource(v.player).connect(output);
        v.output=output;v.player.volume=1;
      }catch{v.native=true;}
    }
    v.player.muted=!gain;
    if(v.output)v.output.gain.value=gain;
    else v.player.volume=gain;
  }
  start(){
    if(this.active)return;
    this.active=true;this.failed.clear();this.unlock();this.sync();
  }
  stop(){
    this.active=false;this.sync();this.index=0;
    if(this.music){this.music.currentTime=0;this.loaded=null;}
    this.lastCue=null;
  }
  visible(visible){
    if(this.hidden===!visible)return;
    this.hidden=!visible;this.sync();
  }
  next(manual=true){
    if(manual)this.failed.clear();
    for(let i=0;i<tracks.length;i++){
      this.index=(this.index+1)%tracks.length;
      if(!this.failed.has(this.index))break;
    }
    this.loaded=null;this.sync();
  }
  sync(){
    this.blocked=false;
    for(const [id,v] of this.voices){
      if(id==='music'||!v.started)continue;
      this.level(v,this.audible?this.levels.effects/100:0);
      if(!this.audible||!this.levels.effects)v.player.pause();
    }
    if(!this.audible||!this.levels.music||this.failed.size===tracks.length){
      this.attempt++;this.pending=false;this.music?.pause();
      this.update(this);return;
    }
    try{
      if(this.levels.effects)for(const id of Object.keys(effects))this.voice(id);
      const v=this.voice('music'),music=this.music=v.player,index=this.index;
      this.level(v,tracks[index].gain*(this.levels.music/100)**1.35);
      if(this.loaded!==index){
        this.attempt++;this.pending=false;
        this.loaded=index;
        music.onended=()=>{if(this.active&&music.ended&&index===this.loaded)this.next(false);};
        music.onerror=()=>{if(music.error&&index===this.loaded)this.fail(index);};
        music.src=this.resolve(tracks[index].file);
        this.play(index);
      }else if(!this.pending&&(music.paused||music.ended))this.play(index);
    }catch{this.fail(this.index);}
    this.update(this);
  }
  fail(index){
    if(!this.active||this.failed.has(index))return;
    this.failed.add(index);this.next(false);
  }
  play(index){
    const attempt=++this.attempt;
    this.pending=true;
    Promise.resolve(this.music.play()).then(()=>{
      if(this.attempt===attempt)this.pending=false;
    },err=>{
      if(this.attempt!==attempt)return;
      this.pending=false;
      if(err?.name==='NotAllowedError'||err?.name==='AbortError'){
        this.blocked=true;this.update(this);
      }else this.fail(index);
    });
  }
  cue(id,now=performance.now()){
    if(!this.audible||!this.levels.effects||!Object.hasOwn(effects,id))return;
    if(this.lastCue===id&&now-this.lastAt<(id==='choose'?65:260))return;
    this.lastCue=id;this.lastAt=now;
    try{
      const v=this.voice(id);
      v.started=true;
      this.level(v,this.levels.effects/100);
      v.player.currentTime=0;
      v.player.play()?.catch(()=>{});
    }catch{} // A missing device or optional clip cannot interrupt an order.
  }
}
