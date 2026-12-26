import test from 'node:test';
import assert from 'node:assert/strict';
import {CampaignAudio,orderCue} from '../campaign-audio.mjs';

function audioFixture(){
  const streams=[],settings=new Map();
  const storage={setItem:(k,v)=>settings.set(k,v),getItem:k=>settings.get(k)};
  const create=()=>{
    const player={currentTime:0,paused:true,calls:0,
      pause(){this.paused=true;},
      play(){this.paused=false;this.ended=false;this.calls++;return Promise.resolve();},
      finish(){this.paused=true;this.ended=true;this.onended();},
      reject(){this.error={code:4};this.onerror();}};
    streams.push(player);return player;
  };
  const make=()=>new CampaignAudio({create,resolve:file=>file,storage});
  return {streams,player:make(),make};
}

test('songs start with gameplay then cycle with a single player, no duplicate starts',async()=>{
  const {player,streams}=audioFixture();
  assert.equal(streams.length,0);
  player.start();player.start();
  const song=player.music;
  assert.equal(player.caption,'Track 1 of 2');
  assert.match(song.src,/gameplay1.mp3$/);assert.equal(song.calls,1);
  const level=song.volume;
  await Promise.resolve();
  for(let i=1;i<=8;i++){
    song.finish();
    assert.match(song.src,i%2?/gameplay2.mp3$/:/gameplay1.mp3$/);
    assert.equal(player.music,song);
    assert.equal(song.calls,i+1);assert.equal(streams.length,4);
    if(i%2)assert(song.volume>level);
    await Promise.resolve();
  }
  song.currentTime=32;player.visible(false);
  assert(song.paused);player.visible(true);assert(!song.paused);
  assert.equal(song.currentTime,32);
  player.stop();assert.equal(song.currentTime,0);assert(song.paused);
  player.unlock();player.visible(false);player.visible(true);song.finish();
  assert(song.paused);
});

test('music and effects can be silenced independently and both preferences survive reload',()=>{
  const {player,streams,make}=audioFixture();player.start();
  const song=player.music;
  player.set({music:0,effects:54});assert(song.paused);
  player.cue('march',10);player.cue('march',45);
  const step=streams.find(v=>v.src.endsWith('march.mp3'));
  assert.equal(step.calls,1);assert.equal(step.volume,.54);
  player.set({music:75,muted:true});assert(step.paused&&song.paused);
  player.cue('march',350);assert.equal(step.calls,1);
  const restored=make();
  assert.deepEqual(restored.levels,{music:75,effects:54,muted:true});
  restored.start();assert(!restored.music);
  restored.set({muted:false,effects:0});assert(!restored.music.paused);
  restored.cue('choose');assert.equal(restored.voices.size,1);
  restored.set({effects:55});restored.cue('oar');
  assert.equal(restored.voices.get('oar').player.calls,1);
  restored.visible(false);assert(restored.voices.get('oar').player.paused);
});

test('only actual march and sail orders have movement cues',()=>{
  assert.equal(orderCue('order',{order:'hold'}),null);
  assert.equal(orderCue('order',{order:'move'}),'march');
  assert.equal(orderCue('order',{order:'attack'}),'march');
  assert.equal(orderCue('fleetOrder',{order:'hold'}),null);
  assert.equal(orderCue('fleetOrder',{order:'sail'}),'oar');
  assert.equal(orderCue('fleetEmbark',{}),'oar');
  for(const type of ['read','generalChat','recruit','councilRead'])assert.equal(orderCue(type,{}),null);
});

test('missing music skips once, then halts without spinning and leaves effects available',()=>{
  const {player}=audioFixture();
  player.start();
  const song=player.music;
  song.reject();assert.match(song.src,/gameplay2/);song.reject();
  assert(song.paused);assert.equal(song.calls,2);
  player.cue('choose');assert.equal(player.voices.get('choose').player.calls,1);
  player.next();assert(!song.paused);
});

test('a policy block waits for a player gesture and a late rejection cannot skip another song',async()=>{
  const {player}=audioFixture();
  player.start();await Promise.resolve();
  const song=player.music,play=song.play;
  player.visible(false);
  song.play=()=>Promise.reject({name:'NotAllowedError'});
  player.visible(true);await Promise.resolve();
  assert(player.blocked);
  song.play=play;player.unlock();await Promise.resolve();
  assert(!player.blocked&&!song.paused);
  let fail;
  song.play=()=>new Promise((_,reject)=>fail=reject);
  player.visible(false);player.visible(true);
  song.play=play;player.visible(false);player.visible(true);
  fail({name:'NotSupportedError'});await Promise.resolve();
  assert.equal(player.index,0);assert.equal(player.failed.size,0);
});

test('audio failures and inaccessible preferences cannot block a game action',()=>{
  const deny=()=>{throw Error('access denied');};
  const a=new CampaignAudio({create:deny,storage:{getItem:deny,setItem:deny}});
  a.start();a.set({music:500,effects:-99});a.cue('choose');a.stop();
  assert.deepEqual(a.levels,{music:100,effects:0,muted:false});
});
