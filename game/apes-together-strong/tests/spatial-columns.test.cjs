'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
const game=()=>new (loadEngine().ATSGame)('SPATIAL-COLUMNS');

test('sparse queries match exhaustive results across negative cells, ties, rebuilds and additions',()=>{
 const grid=game().apeGrid,size=grid.size;
 const actors=Array.from({length:400},(_,i)=>({
   id:i,x:((i*17)%31-15)*size/2,y:((i*13)%37-18)*size/2,hp:i%11?1:0
 }));
 const cellOrder=(a,b)=>Math.floor(a.x/size)-Math.floor(b.x/size)||Math.floor(a.y/size)-Math.floor(b.y/size);
 for(const count of [400,15,0,200]){
   const batch=actors.slice(0,count);
   grid.rebuild(batch.slice(0,10));
   for(const a of batch.slice(10))grid.add(a);
   for(const [x,y,r] of [[0,0,size],[-size,0,0],[1,-29,181],[-301,222,2000]]){
     const d=a=>(a.x-x)**2+(a.y-y)**2,accept=a=>a.id%3===1;
     const expected=batch.filter(a=>a.hp>0&&d(a)<=r*r).sort(cellOrder);
     assert.deepEqual(Array.from(grid.near(x,y,r)),expected);
     assert.equal(grid.any(x,y,r,accept),expected.some(accept));
     const ranked=expected.filter(accept).sort((a,b)=>d(a)-d(b));
     for(const n of [1,8,100])assert.deepEqual(Array.from(grid.nearest(x,y,r,n,accept)),ranked.slice(0,n));
   }
 }
});

test('focus lookup stops at the first match and retains the strict activity boundary',()=>{
 const g=game(),a={x:g.king.x+1200,y:g.king.y},f={x:a.x+300,y:a.y,hp:1,radius:300};
 g.focusGrid.rebuild([f,{...f}]);
 assert.equal(g.actorTier(a),1);
 f.radius=301;
 assert.equal(g.actorTier(a),0);
 let visits=0;
 assert.equal(g.focusGrid.any(a.x,a.y,900,()=>++visits>0),true);
 assert.equal(visits,1);
});
