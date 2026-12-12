'use strict';
const assert=require('node:assert/strict'),test=require('node:test');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const app=fs.readFileSync(path.join(__dirname,'../app.js'),'utf8');
function section(first,last){
 const a=app.indexOf(first),b=app.indexOf(last,a);
 assert.ok(a>=0&&b>a);
 return app.slice(a,b);
}
function fixture(){
 let time=1000,live=false;
 const events={},marks={saves:0,autosaves:0,draws:0,ticks:0,closed:0,fieldInputs:0},elements=new Map();
 const element=id=>{
  if(!elements.has(id))elements.set(id,{style:{},hidden:true,setAttribute(){},querySelector(){},focus(){marks.focus=id}});
  return elements.get(id);
 };
 const listen=(id,action)=>events[id]=action;
 const st={
  screen:'play',screens:['pause','overview','coronation','ruler','death'],running:true,document:{hidden:false,addEventListener:listen},window:{addEventListener:listen},
  keys:new Set(['w']),pointer:{active:true},touchMove:{x:1,y:1},joy:{id:1},strikePointer:1,
  lastTime:0,accumulator:0,hudTimer:0,autosaveTimer:0,debugPerf:false,pendingMenuNotice:null,buildSettlementId:null,
  $:element,performance:{now:()=>time},requestAnimationFrame(f){if(f!==st.frame)f()},
  fieldTools:{tick(){}},army:{cancel(){}},mobileCommands:{cancel(){}},hordeInput:{cancel(){},tick(){marks.fieldInputs++}},
  updateNearestKey(){marks.fieldInputs++},input(){marks.fieldInputs++;return {x:1,attack:true}},
  cancelNearestKey(){},resetJoy(){},updateMenu(){},updateHud(){},updateOverview(){},
  saveGame(){marks.saves++},scheduleAutosave(){marks.autosaves++},
  openCoronation(){st.show('coronation')},deathScreen(){st.show('death')},handleError(e){throw e},
  renderer:{camera:{x:0,y:0},draw(){marks.draws++}},
  audio:{pause(value){this.paused=value},update(){},setReignTier(){}},
  ruler:{
   ready(){return true},open(value){live=value;st.setRulerLive(value)},live(){return live},
   pause(){this.open(false)},close(){live=false;marks.closed++},tick(){marks.ticks++}
  },
  game:{
   king:{x:0,y:0},helis:[],performance:{ema:16,frame(){},navigationMs:0},deathTimer:0,time:0,
   update(dt,input){if(this.ended)this.deathTimer+=dt;else this.time+=dt;this.lastInput=input},
   nextCoronation(){return this.promote}
  }
 };
 vm.runInNewContext([
  section('function setRulerLive(','window.ATSVisualAssets?.onProgress'),
  section('function show(id)','function menuFeedback('),
  section('function pauseUnattended(','window.addEventListener(\'beforeunload\''),
  section('let loadedClock=false','fillSettings();updateMenu();renderer.resize();requestAnimationFrame(frame);')
 ].join('\n'),st);
 return {st,events,marks,advance(n=1){while(n-->0)st.frame(time+=1000/60)}};
}
test('live Ruler View advances one shared clock with neutral input and no underlying field paint',()=>{
 const {st,advance,marks}=fixture();
 st.show('ruler');
 assert.equal(marks.focus,'rvMap');
 assert.equal(st.ruler.live(),true);assert.equal(st.audio.paused,false);
 assert.equal(st.keys.size,0);assert.equal(st.pointer.active,false);assert.equal(st.joy.id,null);
 st.autosaveTimer=14.9;
 advance(60);
 assert.ok(Math.abs(st.game.time-1)<1e-8);
 assert.equal(marks.ticks,60);assert.equal(marks.draws,0);assert.equal(marks.fieldInputs,0);
 assert.equal(Object.keys(st.game.lastInput).length,0);
 assert.equal(marks.autosaves,1);
 st.ruler.pause();const pauseTime=st.game.time;
 advance(90);assert.equal(st.game.time,pauseTime);assert.equal(marks.ticks,60);assert.equal(st.audio.paused,true);
 st.ruler.open(true);advance();
 assert.ok(Math.abs(st.game.time-pauseTime-1/60)<1e-8);
 st.show('play');advance();
 assert.equal(marks.closed,1);assert.equal(marks.ticks,61);assert.equal(marks.draws,1);
 assert.equal(st.game.lastInput.attack,true);
});
test('council entry starts paused and hiding or blurring a live atlas pauses and saves once',()=>{
 for(const first of ['blur','visibilitychange']){
  const {st,advance,marks,events}=fixture();
  st.show('overview');st.show('ruler');advance();
  assert.equal(st.running,false);assert.equal(st.game.time,0);assert.equal(st.audio.paused,true);
  st.ruler.open(true);advance(10);
  const time=st.game.time;
  if(first==='blur')events.blur();
  st.document.hidden=true;events.visibilitychange();events.blur();advance(120);
  st.document.hidden=false;events.visibilitychange();advance(2);
  assert.equal(st.screen,'ruler');assert.equal(st.ruler.live(),false);
  assert.equal(marks.saves,1);assert.equal(st.game.time,time);assert.equal(st.audio.paused,true);
 }
});
test('coronation stops live commands and a fallen King always completes the defeat sequence',()=>{
 const c=fixture();c.st.show('ruler');c.st.game.promote=true;c.advance(2);
 assert.equal(c.st.screen,'coronation');assert.equal(c.st.audio.paused,true);assert.equal(c.marks.ticks,0);
 for(const paused of [false,true]){
  const {st,advance,marks}=fixture();st.show('ruler');
  if(paused)st.ruler.pause();
  st.game.ended=true;advance();
  assert.equal(st.screen,'play');assert.equal(marks.closed,1);assert.equal(marks.ticks,0);
  st.show('ruler');advance(150);
  assert.equal(st.screen,'death');assert.equal(st.audio.paused,true);
 }
});
