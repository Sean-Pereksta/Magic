'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
const world=()=>new (loadEngine().ATSWorld)('STREAM-CACHE');

test('stream readiness tracks padded edges, direct mutations and plain replacement maps',()=>{
 const w=world();w._streaming=true;
 const ready=()=>w.boundsReady(0,0,383,383);
 assert.equal(ready(),false);
 for(const x of [-1,0])for(const y of [-1,0])w.chunks.set(x+','+y,{});
 assert.equal(ready(),true);
 assert.equal(ready(),true);
 assert.equal(w.boundsReady(0,0,384,383),false);
 assert.equal(ready(),true);
 w.chunks.delete('-1,-1');w.chunks.set('9,9',{});
 assert.equal(ready(),false);
 w.chunks.set('-1,-1',{});assert.equal(ready(),true);
 const replacement=new Map(w.chunks);
 w.chunks.clear();assert.equal(ready(),false);
 w.chunks=replacement;assert.equal(ready(),true);
 replacement.clear();assert.equal(ready(),false);
 w._streaming=false;assert.equal(ready(),true);
});

test('collision cells stay distinct far from origin and survive reindexing and nested queries',()=>{
 const w=world(),cell=w._collisionCell;
 const local={id:'local',x:-1,y:-1,r:130},far={id:'far',x:-1+65536*cell,y:-1,r:130};
 const find=o=>{const result=[];w._queryCollision(o.x-200,o.y-200,o.x+200,o.y+200,p=>result.push(p.id));return result};
 w._indexObject(local);w._indexObject(far);
 assert.deepEqual(find(local),['local']);assert.deepEqual(find(far),['far']);
 const old={...local};local.x=far.x;w._indexObject(local);
 assert.deepEqual(find(old),[]);
 const visited=[];
 w._queryCollision(far.x-200,-200,far.x+200,200,p=>{
   visited.push(p.id);assert.deepEqual(find(far),['far','local']);
 });
 assert.deepEqual(visited,['far','local']);
 w._unindexObject(far);assert.deepEqual(find(far),['local']);
 w._unindexObject(local);assert.deepEqual(find(far),[]);
});
