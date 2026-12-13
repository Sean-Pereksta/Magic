const PATCH_KEY=Symbol.for('catnmice.nflRadioAudioPlayPatch');

let activeAudio=null;
let duckedAudio=null;
let restoreVolume=1;
let duckRequested=false;
let duckLevel=.18;
let pausedForSpeech=null,requestedVolume=null;
let mix='lower',mixLevel=.18;

export const isRadioPausedForSpeech=()=>!!pausedForSpeech;
export function cancelRadioResume(){pausedForSpeech=null;}
export function setRadioVolume(level){
  requestedVolume=validVolume(level);
  if(duckedAudio)restoreVolume=requestedVolume;
  try{if(activeAudio)activeAudio.volume=duckedAudio?Math.min(duckLevel,requestedVolume):requestedVolume;}catch{}
}
export function configureRadioMix({radioMix='lower',radioLevel=.18}={}){
  mix=radioMix;
  mixLevel=validVolume(radioLevel);
  if(duckRequested)setRadioDucked(true);
}
function resumeRadio(){
  const audio=pausedForSpeech;
  pausedForSpeech=null;
  if(audio&&audio===activeAudio&&audio.paused&&audio.getAttribute?.('src')!==null){
    try{audio.play()?.catch(()=>globalThis.dispatchEvent?.(new Event('nfl-radio:resume-blocked')));}catch{}
  }
}
function pauseRadio(){
  if(!duckRequested||mix!=='pause'||!activeAudio||activeAudio.paused)return;
  pausedForSpeech=activeAudio;
  try{activeAudio.pause();}catch{pausedForSpeech=null;}
}

const validVolume=value=>Number.isFinite(value)?Math.max(0,Math.min(1,value)):1;

function restoreDuckedAudio(){
  if(!duckedAudio)return;
  try{duckedAudio.volume=validVolume(restoreVolume);}catch{}
  duckedAudio=null;
  restoreVolume=1;
}

function applyDuck(){
  if(!duckRequested||mix==='over'){restoreDuckedAudio();resumeRadio();return false;}
  if(mix==='pause'){restoreDuckedAudio();pauseRadio();return !!pausedForSpeech;}
  resumeRadio();
  const audio=activeAudio;
  if(!audio)return false;
  if(duckedAudio!==audio){
    restoreDuckedAudio();
    duckedAudio=audio;
    restoreVolume=validVolume(audio.volume);
  }
  try{
    audio.volume=Math.min(restoreVolume,duckLevel);
    return true;
  }catch{return false;}
}

export function registerRadioAudio(audio){
  if(activeAudio!==audio){
    cancelRadioResume();
    activeAudio?.removeEventListener?.('playing',pauseRadio);
    audio?.addEventListener?.('playing',pauseRadio);
    if(audio&&requestedVolume!==null)try{audio.volume=requestedVolume;}catch{}
  }
  if(!audio){restoreDuckedAudio();activeAudio=null;return null;}
  activeAudio=audio;
  if(duckRequested)applyDuck();
  return audio;
}

export function setRadioDucked(value,{level=mixLevel}={}){
  duckRequested=!!value;
  duckLevel=validVolume(level);
  return applyDuck();
}

export function getRadioDuckState(){
  return {
    requested:duckRequested,
    active:!!duckedAudio,
    level:duckLevel,
    restoreVolume:duckedAudio?restoreVolume:null,
    hasAudio:!!activeAudio
  };
}

export function installRadioAudioCapture({mediaPrototype=globalThis.HTMLMediaElement?.prototype,AudioElement=globalThis.HTMLAudioElement}={}){
  if(!mediaPrototype||typeof mediaPrototype.play!=='function')return false;
  if(mediaPrototype[PATCH_KEY])return true;
  const originalPlay=mediaPrototype.play;
  Object.defineProperty(mediaPrototype,PATCH_KEY,{value:originalPlay,configurable:true});
  mediaPrototype.play=function(...args){
    const isAudio=typeof AudioElement==='function'?this instanceof AudioElement:true;
    if(isAudio)registerRadioAudio(this);
    return originalPlay.apply(this,args);
  };
  return true;
}

installRadioAudioCapture();
