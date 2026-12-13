import test from 'node:test';
import assert from 'node:assert/strict';
import {applyPreset,commentary,gameSnapshot,gameAlert,playerAlerts} from './announcer.mjs';
import {formatPlay,shouldAnnouncePlay,normalizePlayer} from './play-formatter.mjs';
import {settingsForGame,readPlayByPlaySettings} from './play-settings.mjs';
import {readVoiceSettings} from './voice-settings.mjs';
import {configureRadioMix,registerRadioAudio,setRadioDucked,setRadioVolume,cancelRadioResume} from './radio-audio-bridge.mjs';

const players=[normalizePlayer({id:'p',displayName:'Joe Burrow'}),normalizePlayer({id:'r',displayName:'Ja’Marr Chase'})];
const raw={text:'J.Burrow pass complete to J.Chase for 24 yards.',start:{down:3,distance:7,team:{id:'1'}},end:{down:1,team:{id:'1'}},type:{text:'Pass Reception'}};
const entry={...formatPlay(raw,{players}),raw};
const row=(yards,points)=>({id:'r',name:'Ja’Marr Chase',hasStats:true,categories:{receiving:{REC:'7',YDS:yards}},points});
test('rotates phrases, respects reported direction, milestones, estimates and corrected text',()=>{
 const versions=Array.from({length:5},(_,variant)=>commentary(entry,{variant}));
 assert.equal(new Set(versions).size,5);
 for(const phrase of versions)assert.match(phrase,/Third and 7.*Joe Burrow.*Ja’Marr Chase.*24 yards.*first down/);
 assert.doesNotMatch(commentary(entry,{style:'brief'}),/Third and/);
 assert.match(commentary(entry,{style:'analytical',stats:[row(107)]}),/7 catches and 107 receiving yards/);
 assert.match(commentary(entry,{style:'fantasy',stats:[row(107,17.7)],points:p=>p.points}),/estimated 17.7/);
 assert.equal(commentary({...entry,text:'Touchdown reversed on review.'},{style:'excited'}),'Touchdown reversed on review.');
});
test('play filters distinguish selected receivers from passers and require valid plays',()=>{
 const match=(playTypes,id)=>shouldAnnouncePlay(raw,{mode:'players',playTypes,selectedPlayerIds:[id]},{players});
 assert.equal(match(['completions'],'p'),true);
 assert.equal(match(['receptions'],'p'),false);
 assert.equal(match(['receptions'],'r'),true);
 assert.equal(match(['receptions','third'],'p'),true);
 assert.equal(shouldAnnouncePlay({...raw,text:raw.text+' Penalty, No Play.'},{playTypes:['third']}),false);
 assert.equal(shouldAnnouncePlay({text:'Extra point is good.'},{playTypes:['scoring']}),true);
 assert.equal(shouldAnnouncePlay({text:'Field goal NO GOOD.'},{playTypes:['scoring']}),false);
});
test('presets leave individual games intact and load older duck preferences',()=>{
 const storage={getItem:()=>JSON.stringify({modeByGame:{a:'scores',b:'off'},duckRadio:false,overrides:{c:{alerts:['red','unknown'],playTypes:['third']}}})};
 const saved=readPlayByPlaySettings(storage);
 applyPreset(saved,'minimal');
 assert.equal(saved.scoreIntervalMinutes,0);
 assert.equal(saved.radioMix,'over');
 assert.deepEqual(settingsForGame(saved,'a').alerts,['score','final']);
 assert.equal(settingsForGame(saved,'b').mode,'off');
 assert.deepEqual(settingsForGame(saved,'c').alerts,['red']);
 applyPreset(saved,'everything');
 assert.deepEqual(settingsForGame(saved,'c').playTypes,['third']);
 assert.deepEqual(saved.playTypes,[]);
});
test('score, situation and time changes are silent on first load and combined in one announcement',()=>{
 const snapshot=(a,h,state='in')=>gameSnapshot({competitions:[{status:{type:{state},period:4,displayClock:'1:38'},situation:{isRedZone:true,possession:'1'},competitors:[
 {homeAway:'away',score:String(a),team:{id:'1',shortDisplayName:'Bengals'}},{homeAway:'home',score:String(h),team:{id:'2',shortDisplayName:'Ravens'}}]}]});
 const alerts=['score','lead','winning','red','final'],before=snapshot(17,20),after=snapshot(23,20);
 assert.equal(gameAlert(null,before,alerts),'');
 assert.equal(gameAlert(before,before,alerts),'');
 assert.equal(gameAlert(before,after,alerts),'New leader, Bengals. Bengals 23, Ravens 20.');
 assert.equal(gameAlert(after,snapshot(23,20,'post'),alerts),'Final. Bengals 23, Ravens 20.');
 assert.equal(gameAlert({...before,winning:'',red:''},before,alerts).match(/Bengals 17/g).length,1);
});
test('player thresholds require selected ids, old box score and actual crossing',()=>{
 const call=(prev,next,selected=['r'])=>playerAlerts(prev,next,selected,['milestone','fantasy','negative'],p=>p.points);
 assert.equal(call([], [row(102,21)]),'');
 assert.equal(call([row(84,19)],[row(102,21)],[]),'');
 assert.match(call([row(84,19)],[row(102,21)]),/102 receiving yards.*21 estimated fantasy points/);
 assert.equal(call([row(102,21)],[row(105,21)]),'');
 assert.match(call([row(102,21)],[row(98,19)]),/down to 19/);
});
test('voice preferences survive reload and invalid values are bounded',()=>{
 const voice=readVoiceSettings({getItem:()=>JSON.stringify({style:'analytical',volume:2,speed:.05,pitch:1.1})});
 assert.deepEqual(voice,{voiceURI:'',style:'analytical',volume:1,speed:.65,pitch:1.1});
});
test('speech pause never resumes a manually paused or replaced broadcast and honors volume edits',()=>{
 const audio={paused:false,volume:1,pause(){this.paused=true;},play(){this.paused=false;}};
 registerRadioAudio(audio);configureRadioMix({radioMix:'pause'});setRadioDucked(true);
 assert.equal(audio.paused,true);
 setRadioDucked(false);assert.equal(audio.paused,false);
 setRadioDucked(true);cancelRadioResume();setRadioDucked(false);assert.equal(audio.paused,true);
 audio.play();setRadioDucked(true);registerRadioAudio(null);setRadioDucked(false);assert.equal(audio.paused,true);
 configureRadioMix({radioMix:'lower',radioLevel:.05});registerRadioAudio(audio);
 setRadioDucked(true);setRadioVolume(.42);assert.equal(audio.volume,.05);
 setRadioDucked(false);assert.equal(audio.volume,.42);
});

test('contextual lead changes use only complete, reconciled scoring histories',()=>{
 const score={id:'s1',homeScore:6,awayScore:0,scoreValue:6,team:{shortDisplayName:'Lions'}};
 const context=play=>commentary({text:'Touchdown!',raw:score},{style:'dramatic',summary:{scoringPlays:[play]}});
 assert.match(context(score),/First lead of the game for Lions/);
 assert.equal(context({...score,id:'other'}),'Touchdown!');
 assert.equal(context({...score,homeScore:13}),'Touchdown!');
});
