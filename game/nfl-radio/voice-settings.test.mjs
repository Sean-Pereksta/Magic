import test from 'node:test';
import assert from 'node:assert/strict';
import {chooseVoice,englishVoices,playVoiceOptions,readVoiceSettings,saveVoiceSettings} from './voice-settings.mjs';
const voices=[{name:'English basic',lang:'en-US',default:true,voiceURI:'basic'},{name:'French Natural',lang:'fr-FR',voiceURI:'fr'},{name:'English Natural',lang:'en-US',voiceURI:'natural'}];
test('automatic voice favors natural English and honors a saved manual selection',()=>{
 assert.equal(chooseVoice(voices).voiceURI,'natural');assert.equal(chooseVoice(voices,'basic').voiceURI,'basic');
 assert.equal(chooseVoice(voices,'missing').voiceURI,'natural');assert.equal(englishVoices(voices).length,2);assert.equal(chooseVoice([]),null);
});
test('voice preference can survive delayed voice discovery and a reload',()=>{
 let value=null;const storage={getItem:()=>value,setItem:(_key,newValue)=>{value=newValue;}};
 saveVoiceSettings({voiceURI:'natural',style:'excited'},storage);assert.deepEqual(readVoiceSettings(storage),{voiceURI:'natural',style:'excited'});
 assert.equal(chooseVoice([],readVoiceSettings(storage).voiceURI),null);assert.equal(chooseVoice(voices,readVoiceSettings(storage).voiceURI).voiceURI,'natural');
});
test('excited calls increase emphasis within restrained speech settings',()=>{
 const normal=playVoiceOptions({important:true},'normal'),excited=playVoiceOptions({important:true},'excited');
 assert.ok(excited.pitch>normal.pitch);assert.ok(excited.rate>normal.rate);assert.ok(excited.rate<=1.15);assert.ok(excited.pitch<=1.1);
});

test('automatic chooses installed English over network voice and supports an unpinned system default',async()=>{
 const {SYSTEM_VOICE}=await import('./voice-settings.mjs');
 const local={name:'Basic',voiceURI:'en-local',lang:'en-US',localService:true};
 const remote={name:'Premium Natural',voiceURI:'premium',lang:'en-US',localService:false};
 assert.equal(chooseVoice([remote,local]),local);
 assert.equal(chooseVoice([remote,local],'premium'),remote);
 assert.equal(chooseVoice([remote,local],SYSTEM_VOICE),null);
});

test('automatic selects an English male voice, prefers local male over network and preserves manual choices',()=>{
 const us={name:'Microsoft David - English (United States)',voiceURI:'david',lang:'en-US',localService:true};
 const uk={name:'Google UK English Male',voiceURI:'uk',lang:'en-GB',localService:false};
 const female={name:'Google UK English Female',voiceURI:'female',lang:'en-GB',localService:true};
 const foreign={name:'Daniel',voiceURI:'foreign',lang:'es-ES',localService:true};
 assert.equal(chooseVoice([female,foreign,uk]),uk);
 assert.equal(chooseVoice([female,foreign,uk,us]),us);
 assert.equal(chooseVoice([female,foreign,uk,us],'female'),female);
 assert.equal(readVoiceSettings({getItem:()=>'{"engine":"natural"}'}).naturalVoice,'am_fenrir');
});
