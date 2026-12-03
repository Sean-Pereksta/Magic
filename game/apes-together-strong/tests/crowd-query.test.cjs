'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
const make=()=>new (loadEngine().ATSGame)('CROWD-QUERIES');
test('deferred perception keeps the original stable order, retries the pending target and skips deaths',()=>{
 const g=make(),h={x:0,y:0,dir:0},light={range:500,angle:1},seen=[];
 const actors=Array.from({length:140},(_,i)=>({id:'unit'+i,x:50+(i*13)%29,y:0,hp:1}));
 g.apeGrid.rebuild(actors);g.lightCache=[];
 const expected=Array.from(g.apeGrid.near(0,0,500)).sort((a,b)=>a.x-b.x);
 g.lineVisible=(_,a)=>{seen.push(a);return seen.length===7?null:false};
 assert.equal(g.perceive(h,light).pending,true);
 expected[8].hp=0;expected[7].x=300;
 assert.equal(g.perceive(h,light).seen,null);
 assert.deepEqual(seen,[...expected.slice(0,7),expected[6],expected[7],...expected.slice(9)]);
 assert.equal(h._sense,null);
});
test('bounded separation matches exhaustive stable nearest eight, including ties and negative cells',()=>{
 const g=make(),actors=Array.from({length:430},(_,i)=>({id:'unit'+i,x:(i*17)%113-66,y:(i*23)%91-40,hp:1,_separationStamp:i%2}));
 const grid=g.apeGrid;grid.rebuild(actors);
 const out=[],ds=[];
 for(const a of actors){
  const d=p=>(p.x-a.x)**2+(p.y-a.y)**2;
  const expected=Array.from(grid.near(a.x,a.y,48)).filter(p=>p!==a&&(!p._separationStamp||p.id>a.id)).sort((p,q)=>d(p)-d(q)).slice(0,8);
  assert.deepEqual(grid.separationNeighbors(a,1,out,ds),expected);
  assert.deepEqual(ds,expected.map(d));
 }
});
test('local walk memo rechecks blocked cells when streaming or grid resolution changes',()=>{
 const n=make().navigation,job={minX:-7,minY:-8,maxX:8,r:10,profile:'ape'};let calls=0;
 n.walk=()=>++calls!==1;
 assert.equal(n._jobWalk(job,0,0,28),false);
 assert.equal(n._jobWalk(job,0,0,28),false);
 assert.equal(calls,1);
 n.chunkRevision++;assert.equal(n._jobWalk(job,0,0,28),true);
 n._jobWalk(job,0,0,7);assert.equal(calls,3);
});
test('separation retains same-cell memberships and refreshes after crossing an edge',()=>{
 const g=make(),a=g.makeApe(12,0,'follow'),b=g.makeApe(16,0,'follow');
 Object.assign(g.king,{x:500,y:500});g.apes=[a,b];Object.assign(a,{x:12,y:0});Object.assign(b,{x:16,y:0});
 let builds=0;const original=g.apeGrid.rebuild.bind(g.apeGrid);
 g.apeGrid.rebuild=(...args)=>{builds++;original(...args)};
 g.navigation.separationClear=()=>true;g.navigation.move=p=>{p.x+=1};
 g.spreadApes(1/60);assert.equal(builds,1);
 g.navigation.move=p=>{p.x+=80};g.spreadApes(1/60);assert.equal(builds,3);
 assert.ok(g.apeGrid.near(a.x,a.y,1).includes(a));
});
