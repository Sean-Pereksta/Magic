'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
const app=fs.readFileSync(path.join(__dirname,'../app.js'),'utf8');
function section(start,end){const i=app.indexOf(start),j=app.indexOf(end,i);assert(i>=0&&j>i);return app.slice(i,j)}
test('periodic saves wait for spare time, honor the deadline and cannot overwrite later saves',()=>{
 let now=0,writes=0;
 const jobs=[],state={game:{serialize:()=>({})},window:{requestIdleCallback:f=>jobs.push(f)},performance:{now:()=>now},SAVE:'test',write(){writes++;return true},updateMenu(){},saveWarned:false,saved:null};
 vm.runInNewContext(section('let pendingSave=null','function recordLegacy'),state);
 state.scheduleAutosave();state.scheduleAutosave();assert.equal(jobs.length,1);
 jobs.shift()({timeRemaining:()=>1});assert.equal(writes,0);
 now=1000;jobs.shift()({timeRemaining:()=>1});assert.equal(writes,1);
 state.scheduleAutosave();state.saveGame(false);jobs.shift()({didTimeout:true});assert.equal(writes,2);
 state.scheduleAutosave();state.game={...state.game};jobs.shift()({didTimeout:true});assert.equal(writes,2);
 state.scheduleAutosave();state.game.ended=true;jobs.shift()({didTimeout:true});assert.equal(writes,2);
});
test('an idle camera skips duplicate paints while simulation, camera easing and map transitions continue',()=>{
 let t=0,ticks=0,audioSeconds=0;
 const map={hidden:true},paints=[],camera={x:0,y:0};
 const state={lastTime:0,accumulator:0,hudTimer:0,autosaveTimer:0,screen:'play',running:true,debugPerf:false,
  document:{hidden:false},performance:{now:()=>t},fieldTools:{tick(){}},hordeInput:{tick(){}},input(){},updateNearestKey(){},
  game:{king:{x:0,y:0},performance:{ema:16,navigationMs:0,frame(){}},helis:[],update(){ticks++}},
  audio:{update(_,dt){audioSeconds+=dt}},renderer:{camera,draw(_,dt){paints.push(dt)}},
  $:()=>map,handleError(e){throw e},requestAnimationFrame(){},updateHud(){}};
 vm.runInNewContext(section('let loadedClock=false','fillSettings();updateMenu();renderer.resize();requestAnimationFrame(frame);'),state);
 const frame=()=>state.frame(t+=1000/120);
 frame();frame();frame();assert.equal(ticks,2);assert.equal(paints.length,2);assert(Math.abs(paints[1]-1/60)<1e-8);
 assert(Math.abs(audioSeconds-1/30)<1e-8);
 camera.x=10;frame();assert.equal(paints.length,3);
 map.hidden=false;frame();const count=paints.length;
 frame();frame();assert.equal(paints.length,count);assert.equal(ticks,4);
 map.hidden=true;frame();assert.equal(paints.length,count+1);
});

test('a real stall admits only 50 ms with either adaptive clock, including fractional carry',()=>{
 for(const [ema,step,maxTicks] of [[16,1/60,3],[36,1/30,2]]){
  let t=1000;
  const ticks=[],state={lastTime:t,accumulator:0,hudTimer:0,autosaveTimer:0,screen:'play',running:true,debugPerf:false,
   document:{hidden:false},performance:{now:()=>t},fieldTools:{tick(){}},hordeInput:{tick(){}},input(){},updateNearestKey(){},
   game:{king:{x:0,y:0},performance:{ema,navigationMs:0,frame(){}},helis:[],update(dt){ticks.push(dt)}},
   audio:{update(){}},renderer:{camera:{x:0,y:0},draw(){}},$(){return {hidden:true}},
   handleError(e){throw e},requestAnimationFrame(){},updateHud(){}};
  vm.runInNewContext(section('let loadedClock=false','fillSettings();updateMenu();renderer.resize();requestAnimationFrame(frame);'),state);
  for(let i=0;i<48;i++)state.frame(t+=1000/60);
  ticks.length=0;
  const carry=state.accumulator;
  for(let i=1;i<=12;i++){
   const before=ticks.length;
   state.frame(t+=250);
   assert.ok(ticks.length-before<=maxTicks);
   assert.ok(state.accumulator>=0 && state.accumulator<step);
   assert.ok(Math.abs(ticks.length*step+state.accumulator-carry-i*.05)<1e-8);
  }
  assert.ok(ticks.every(dt=>dt===step));
 }
});
