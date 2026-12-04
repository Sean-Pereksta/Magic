'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
function arena(){
 const c=loadEngine(),g=new c.ATSGame('VILLAGE-SEAMS'),w=g.world,nav=g.navigation;
 w.objects.clear();w._spatial.clear();w.sites.clear();w.ensure=()=>{};w.boundsReady=()=>true;
 w.terrain=()=>({biome:'farmland',road:true});w.waterBlocked=()=>false;
 const panel=(x,y,width,height,extra={})=>w.createFortification({x,y,w:width,h:height,team:'ape',settlementWall:true,settlementId:'home',ringId:1,...extra});
 function tick(a,x,y,controlled=a===g.king){
  g.time+=.02;nav.beginFrame(g.time,{budgetMs:Infinity});
  nav.move(a,x-a.x,y-a.y,90,.02,controlled);
 }
 return {g,w,nav,panel,tick};
}
test('overlapping panels are one physical crossing for player and AI, with solid ground collision and separate route cache',()=>{
 const {g,w,nav,panel,tick}=arena();
 panel(0,-40,16,90);panel(0,40,16,90);nav.beginFrame(0);
 const d=nav.cell*2;
 assert(nav.routeSegment(-d,0,d,0,10,'ape'));
 assert(!nav.clearSegment(-d,0,d,0,10,'ape'));
 assert(!nav.routeSegment(-d,0,d,0,10,'human'));
 assert(!nav.routeSegment(-d,0,d,0,21,'jeep'));
 for(const a of [g.king,g.makeApe(-90,0,'follow')]){
  Object.assign(a,{x:-90,y:0});
  for(const goal of [90,-90]){
   let climbed=false;
   for(let i=0;i<180;i++){
    tick(a,goal,0);
    if(a.palisadeClimb){climbed=true;assert.equal(a.palisadeClimb.wallIds.length,2)}
   }
   assert(climbed);assert(Math.abs(a.x-goal)<3);assert(!w.actorBlocked(a.x,a.y,12,'ape'));
  }
 }
});
test('diagonal corners and obstructed landing strips have a nearby clear exit',()=>{
 for(const corner of [true,false]){
  const {g,w,nav,panel,tick}=arena(),a=g.king;
  panel(0,-45,16,100);
  if(corner)panel(-45,0,100,16);
  else panel(25,-40,12,12,{team:'human',settlementId:'other'});
  Object.assign(a,{x:corner?23:-23,y:corner?23:-40});
  const goal=corner?[-90,-90]:[90,-40];
  let crossed=false;
  for(let i=0;i<180;i++){
   tick(a,...goal);crossed||=!!a.palisadeClimb;
   if(!a.palisadeClimb)assert(!nav.blocked(a.x,a.y,12,'ape'));
  }
  assert(crossed);assert(Math.hypot(a.x-goal[0],a.y-goal[1])<4);
 }
});
test('restoring at a seam rebuilds panel IDs and a new solid obstacle forces safe recovery',()=>{
 const {g,w,nav,panel,tick}=arena(),a=g.king;
 panel(0,-40,16,90);panel(0,40,16,90);
 Object.assign(a,{x:-23,y:0});
 for(let i=0;i<22;i++)tick(a,90,0);
 assert(a.palisadeClimb);a.palisadeClimb.wallIds=['forged'];
 nav.restorePalisadeClimb(a);assert.equal(a.palisadeClimb.wallIds.length,2);
 panel(28,0,14,180,{team:'human',settlementId:'other'});
 nav.restorePalisadeClimb(a);
 assert(!a.palisadeClimb);assert(a.x<0);assert(!w.actorBlocked(a.x,a.y,12,'ape'));
});
test('a clear gate needs no climb, and separation pressure alone never starts one',()=>{
 const {g,w,nav,panel,tick}=arena(),a=g.makeApe(-23,0,'follow');
 panel(0,0,16,100,{gate:true});panel(0,100,16,100);
 for(let i=0;i<100;i++){tick(a,80,0);assert(!a.palisadeClimb)}
 assert(a.x>75);
 Object.assign(a,{x:-21,y:100});Object.assign(g.king,{x:-25,y:100});
 g.spreadApes(.02);
 assert(!a.palisadeClimb);assert(!nav.blocked(a.x,a.y,10,'ape'));
});
test('a second ring blocks unsafe landings even when it belongs to the same village',()=>{
 const {g,nav,panel,tick}=arena(),a=g.king;
 panel(0,0,16,500);panel(32,0,16,500,{ringId:2});Object.assign(a,{x:-23,y:0});
 for(let i=0;i<40;i++){tick(a,90,0);assert(!a.palisadeClimb)}
 assert(a.x<0);assert(!nav.blocked(a.x,a.y,12,'ape'));
});
test('an offscreen follower approaches in bounded steps and completes the same timed crossing',()=>{
 const {g,nav,panel}=arena(),a=g.makeApe(-60,0,'follow');
 panel(0,0,16,1800);Object.assign(g.king,{x:180,y:0});
 let climbed=false;
 for(let i=0;i<180;i++){
  g.time+=.02;nav.beginFrame(g.time,{budgetMs:Infinity});
  if(i%25===0)g.abstractActor(a,.5,'ape');
  if(a.palisadeClimb){climbed=true;nav.stepPalisadeClimb(a,.02)}
  else assert(!nav.blocked(a.x,a.y,10,'ape'));
 }
 assert(climbed);assert(a.x>50);
});
