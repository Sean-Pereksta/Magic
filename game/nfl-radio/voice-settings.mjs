import {STYLES} from './announcer.mjs';
// Leave the utterance voice unset for an explicit system-default request.
export const SYSTEM_VOICE=':device-default:';
const KEY='nfl-dial:voice';
const VERSION=3;
// A denied storage write must not prevent a voice switch in this tab.
let unsaved;
const ranges=[['speed',.65,1.5],['pitch',.6,1.4],['volume',0,1],['energy',0,1]];
export function readVoiceSettings(storage){
  let saved=storage===undefined?unsaved:null;
  if(!saved)try{saved=JSON.parse((storage??globalThis.localStorage)?.getItem(KEY));}catch{}
  if(!saved||typeof saved!=='object'||Array.isArray(saved))return {voiceURI:'',style:'normal'};

  // Retire the sound-repair buttons' engine overrides once. Leave manual
  // voice selections, commentary style and player filters alone.
  if((!saved.version&&saved.volume===0)||((saved.version||0)<VERSION&&(
    saved.engine==='natural'||saved.engine==='backup'||saved.voiceURI===SYSTEM_VOICE||
    (saved.engine==='device'&&!saved.voiceURI)))){
    Object.assign(saved,{engine:'device',voiceURI:'',speed:1,pitch:1,volume:1});
    saveVoiceSettings(saved,storage);
  }
  const settings={
    voiceURI:typeof saved.voiceURI==='string'?saved.voiceURI:'',
    style:Object.hasOwn(STYLES,saved.style)?saved.style:'normal'
  };
  for(const [key,min,max] of ranges){
    if(Number.isFinite(saved[key]))settings[key]=Math.min(max,Math.max(min,saved[key]));
  }
  if(['device','natural','backup'].includes(saved.engine))settings.engine=saved.engine;
  if(saved.engine==='natural'||['af_heart','am_fenrir'].includes(saved.naturalVoice)){
    settings.naturalVoice=saved.naturalVoice==='af_heart'?'af_heart':'am_fenrir';
  }
  return settings;
}
export function saveVoiceSettings(settings,storage){
  const record={...settings,version:VERSION};
  if(storage===undefined)unsaved=record;
  try{
    (storage??globalThis.localStorage).setItem(KEY,JSON.stringify(record));
    if(storage===undefined)unsaved=null;
  }catch{}
}
const googleAliases=new Set([
  'google','google en-us','google tts','google tts en-us','google english',
  'google english (us)','google english (united states)','google us english (en-us)'
]);
const normalizeName=value=>String(value||'').trim().toLowerCase().replaceAll('_','-');
function googlePriority(voice){
  if(!/^en[-_]US$/i.test(voice.lang))return 0;
  const name=normalizeName(voice.name),uri=normalizeName(voice.voiceURI);
  if(name==='google us english'||uri==='google us english')return 2;
  return googleAliases.has(name)||googleAliases.has(uri)?1:0;
}
export function englishVoices(voices=[]){
  return voices.filter(v=>/^en(?:[-_]|$)/i.test(v.lang))
    .sort((a,b)=>googlePriority(b)-googlePriority(a)||String(a.name).localeCompare(String(b.name)));
}
export function chooseVoice(voices=[],preferredURI=''){
  if(preferredURI===SYSTEM_VOICE)return null;
  const selected=preferredURI&&voices.find(v=>v.voiceURI===preferredURI);
  if(selected)return selected;
  // A voice labelled Google US English may be a remote network service.
  // Use a local Google voice or let the platform resolve en-US itself.
  let alias=null;
  for(const voice of voices){
    if(voice.localService!==true)continue;
    const priority=googlePriority(voice);
    if(priority===2)return voice;
    if(priority===1&&!alias)alias=voice;
  }
  return alias;
}
export function playVoiceOptions({important=false}={},style='normal'){
  if(style==='dramatic')return {rate:important?1.1:.98,pitch:important?1.1:.97};
  if(style==='brief')return {rate:1.14,pitch:1};
  if(style==='conversational')return {rate:1,pitch:1.02};
  if(style==='analytical'||style==='fantasy')return {rate:1.03,pitch:1};
  return style==='excited'?{rate:important?1.13:1.1,pitch:important?1.08:1.02}:{rate:1,pitch:1};
}
