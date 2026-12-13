import test from 'node:test';
import assert from 'node:assert/strict';
import {chooseVoice,englishVoices,playVoiceOptions,readVoiceSettings,saveVoiceSettings,SYSTEM_VOICE} from './voice-settings.mjs';

const google={name:'Google US English',lang:'en-US',voiceURI:'Google US English',localService:true};
const local={name:'Microsoft David - English (United States)',voiceURI:'david',lang:'en-US',localService:true,default:true};
const uk={name:'Google UK English Male',voiceURI:'uk',lang:'en-GB'};
const foreign={name:'Daniel',voiceURI:'foreign',lang:'es-ES'};
function memoryStorage(initial){
  let value=JSON.stringify(initial);
  return {
    writes:0,
    getItem:()=>value,
    setItem(key,next){assert.equal(key,'nfl-dial:voice');value=next;this.writes++;}
  };
}

test('automatic uses basic Google US English and respects explicit selections',()=>{
  const voices=[local,uk,foreign,google];
  assert.equal(chooseVoice(voices),google);
  assert.equal(chooseVoice(voices,'missing'),google);
  assert.equal(chooseVoice(voices,'david'),local);
  assert.equal(chooseVoice(voices,'uk'),uk);
  assert.equal(chooseVoice(voices,SYSTEM_VOICE),null);
  assert.equal(englishVoices(voices)[0],google);
  assert.equal(englishVoices(voices).includes(foreign),false);
});

test('automatic leaves en-US unpinned for remote and unlabeled voices while manual selections still work',()=>{
  for(const localService of [false,undefined]){
    const remote={...google,localService,voiceURI:'remote'};
    const voices=[remote,local,uk];
    assert.equal(chooseVoice(voices),null);
    assert.equal(chooseVoice(voices,'unavailable'),null);
    assert.equal(chooseVoice(voices,'remote'),remote);
    assert.equal(chooseVoice([...voices,google]),google);
    assert.equal(chooseVoice([...voices,google],'remote'),remote);
  }
});

test('basic aliases are recognized without selecting an unrelated named or enhanced voice',()=>{
  for(const name of ['Google en-US','Google en_US','Google English (United States)','Google TTS en-US','Google English','Google US English (en-US)']){
    const alias={name,lang:'en_US',voiceURI:'alias',localService:true};
    assert.equal(chooseVoice([{...alias,localService:false}]),null);
    assert.equal(chooseVoice([local,alias]),alias);
    assert.equal(chooseVoice([alias,google]),google);
  }
  const byURI={name:'English (United States)',lang:'en-US',voiceURI:'Google en-US',localService:true};
  assert.equal(chooseVoice([local,byURI]),byURI);
  const enhanced={name:'Google US English Premium',voiceURI:'premium',lang:'en-US',localService:true};
  assert.equal(chooseVoice([local,foreign,uk,enhanced]),null);
  assert.equal(chooseVoice([{...google,lang:'en-GB'}]),null);
  assert.equal(chooseVoice([]),null);
});

test('manual preferences survive delayed discovery, migration and reload',()=>{
  const storage=memoryStorage({voiceURI:'uk',style:'excited'});
  assert.deepEqual(readVoiceSettings(storage),{voiceURI:'uk',style:'excited'});
  assert.equal(chooseVoice([],readVoiceSettings(storage).voiceURI),null);
  assert.equal(chooseVoice([google,uk],readVoiceSettings(storage).voiceURI),uk);
  assert.equal(storage.writes,0);
});

test('legacy forced voices and mutes recover once without losing commentary preferences',()=>{
  for(const legacy of [{version:2,engine:'backup'},{version:2,engine:'natural'},{engine:'natural',naturalVoice:'am_fenrir'},{engine:'device',voiceURI:''},{voiceURI:SYSTEM_VOICE},{volume:0}]){
    const storage=memoryStorage({...legacy,style:'analytical',energy:.3,speed:1.3,pitch:.7});
    const voice=readVoiceSettings(storage);
    assert.equal(voice.engine,'device');
    assert.equal(voice.voiceURI,'');
    assert.equal(voice.volume,1);
    assert.equal(voice.pitch,1);
    assert.equal(voice.speed,1);
    assert.equal(voice.style,'analytical');
    assert.equal(voice.energy,.3);
    assert.deepEqual(readVoiceSettings(storage),voice);
    assert.equal(storage.writes,1);
  }
});

test('new explicit engines, system default, tuning and mute survive reload',()=>{
  for(const engine of ['device','backup','natural']){
    const storage=memoryStorage();
    const settings={engine,voiceURI:SYSTEM_VOICE,style:'normal',volume:0,speed:1.25,pitch:.8,naturalVoice:'af_heart'};
    saveVoiceSettings(settings,storage);
    assert.deepEqual(readVoiceSettings(storage),settings);
    assert.equal(storage.writes,1);
  }
});

test('unavailable storage leaves the browser default usable',()=>{
  const storage={getItem(){throw Error('unavailable');},setItem(){throw Error('unavailable');}};
  assert.deepEqual(readVoiceSettings(storage),{voiceURI:'',style:'normal'});
  assert.doesNotThrow(()=>saveVoiceSettings({engine:'backup'},storage));
});

test('normal delivery is unmodified even for important plays, excited style adds emphasis',()=>{
  assert.deepEqual(playVoiceOptions(),{rate:1,pitch:1});
  assert.deepEqual(playVoiceOptions({important:true},'normal'),{rate:1,pitch:1});
  const excited=playVoiceOptions({important:true},'excited');
  assert.ok(excited.pitch>1&&excited.pitch<=1.1);
  assert.ok(excited.rate>1&&excited.rate<=1.15);
});

test('a denied storage write still switches engines immediately in the current tab',t=>{
 const previous=Object.getOwnPropertyDescriptor(globalThis,'localStorage');
 t.after(()=>{
  if(previous)Object.defineProperty(globalThis,'localStorage',previous);
  else delete globalThis.localStorage;
 });
 Object.defineProperty(globalThis,'localStorage',{configurable:true,value:{
  getItem:()=>'{"engine":"device","version":2}',setItem(){throw Error('denied');}
 }});
 saveVoiceSettings({engine:'backup',volume:1});
 assert.equal(readVoiceSettings().engine,'backup');
 saveVoiceSettings({engine:'device'});
 assert.equal(readVoiceSettings().engine,'device');
});

test('a saved v2 sound-repair override returns to native speech only once',()=>{
  const storage=memoryStorage({version:2,engine:'backup',volume:.1,voiceURI:'',style:'brief'});
  const settings=readVoiceSettings(storage);
  assert.equal(settings.engine,'device');
  assert.equal(settings.style,'brief');
  assert.equal(settings.volume,1);
  saveVoiceSettings({...settings,engine:'backup'},storage);
  assert.equal(readVoiceSettings(storage).engine,'backup');
});
