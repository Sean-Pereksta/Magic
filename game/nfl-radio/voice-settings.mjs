import {STYLES} from './announcer.mjs';
// Leave the utterance voice unset for an explicit system-default request.
export const SYSTEM_VOICE=':device-default:';
const KEY='nfl-dial:voice';
export function readVoiceSettings(storage=globalThis.localStorage){
  try{const saved=JSON.parse(storage?.getItem(KEY)||'null')||{};return {voiceURI:typeof saved.voiceURI==='string'?saved.voiceURI:'',style:Object.hasOwn(STYLES,saved.style)?saved.style:'normal',
    ...Object.fromEntries([['speed',.65,1.5],['pitch',.6,1.4],['volume',0,1],['energy',0,1]].flatMap(([key,min,max])=>Number.isFinite(saved[key])?[[key,Math.min(max,Math.max(min,saved[key]))]]:[])),
    ...(saved.engine==='natural'?{engine:'natural',naturalVoice:['af_heart','am_fenrir'].includes(saved.naturalVoice)?saved.naturalVoice:'am_fenrir'}:{})};}
  catch{return {voiceURI:'',style:'normal'};}
}
export function saveVoiceSettings(settings,storage=globalThis.localStorage){try{storage?.setItem(KEY,JSON.stringify(settings));}catch{}}
export function englishVoices(voices=[]){return voices.filter(v=>/^en(?:[-_]|$)/i.test(v.lang)).sort((a,b)=>voiceScore(b)-voiceScore(a)||a.name.localeCompare(b.name));}
function voiceScore(v){return (v.localService===true?200:0)+(/natural|neural|premium|enhanced/i.test(v.name)?100:0)+(/google|microsoft/i.test(v.name)?15:0)+(/^en[-_]US$/i.test(v.lang)?10:0)+(v.default?5:0);}
// Browser speech voices have no standard gender field. Only match explicit
// labels and known English voice names. Never guess from a locale or pitch.
export function englishMale(voice){
  if(!/^en(?:[-_]|$)/i.test(voice?.lang||''))return false;
  const name=String(voice.name||'');
  if(/\bfemale\b/i.test(name))return false;
  return voice.gender==='male'||/\b(?:male|david|mark|guy|ryan|daniel|alex|fred|george|james|aaron|tom|arthur|oliver|christopher|andrew|brian|eric|matthew|jason|evan|nathan|rishi|liam|lee)\b/i.test(name);
}
export function chooseVoice(voices=[],preferredURI=''){
  if(preferredURI===SYSTEM_VOICE)return null;
  const english=englishVoices(voices);
  return voices.find(v=>preferredURI&&v.voiceURI===preferredURI)||english.find(englishMale)||english[0]||voices.find(v=>v.default)||null;
}
export function playVoiceOptions({important=false}={},style='normal'){
  if(style==='dramatic')return {rate:important?1.1:.98,pitch:important?1.1:.97};
  if(style==='brief')return {rate:1.14,pitch:1};
  if(style==='conversational')return {rate:1,pitch:1.02};
  if(style==='analytical'||style==='fantasy')return {rate:1.03,pitch:1};
  return style==='excited'?{rate:important?1.13:1.1,pitch:important?1.08:1.02}:{rate:important?1.06:1.08,pitch:important?1.03:1};
}
