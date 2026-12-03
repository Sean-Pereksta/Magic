'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
test('crowd pressure needs sustained slow frames and clears after recovery',()=>{
 const {ATSPerformance}=loadEngine(),monitor=new ATSPerformance();
 const frames=(n,ms)=>{while(n--)monitor.frame(ms,0,0,Math.min(.05,ms/1000),true)};
 frames(1,100);assert.ok(!monitor.crowdPressure);
 frames(100,55);assert.equal(monitor.crowdPressure,true);
 frames(20,16);assert.equal(monitor.crowdPressure,true);
 frames(400,16);assert.equal(monitor.crowdPressure,false);
});
test('nearby follower scheduling conserves elapsed time and immediate orders resume full cadence',()=>{
 const {ATSGame}=loadEngine(),g=new ATSGame('CROWD'),dt=1/60;
 g.performance.crowdPressure=true;
 const a=g.makeApe(0,0,'follow');
 assert.equal(g.simulateActor(a,dt,'ape'),dt);
 while(g.apes.length<120)g.makeApe(0,0,'follow');
 let total=0,skipped=0;
 for(let i=0;i<60;i++){
   g.time+=dt;const elapsed=g.simulateActor(a,dt,'ape');total+=elapsed;
   if(!elapsed)skipped++;
 }
 assert.equal(skipped,40);assert.equal(a._lodInterval,3*dt);
 a.armyOrder={};g.time+=dt;total+=g.simulateActor(a,dt,'ape');
 assert.ok(Math.abs(total-61*dt)<1e-8);assert.equal(a._lodInterval,0);
 assert.equal(g.simulateActor(a,dt,'ape'),dt);
});
