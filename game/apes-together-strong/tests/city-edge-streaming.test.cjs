'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');

function setup(){
 const c=vm.createContext({Math,Map,Set});c.window=c;
 for(const name of ['world','frontier-land','human-cities']){
  vm.runInContext(fs.readFileSync(path.resolve(__dirname,'..',name+'.js'),'utf8'),c);
 }
 return new c.ATSWorld('MESA');
}
// Load exactly the chunks needed by the ordinary movement margin.
function loadMargin(w,x,y,r){
 const pad=384;
 for(let cx=Math.floor((x-r-pad)/768);cx<=Math.floor((x+r+pad)/768);cx++){
  for(let cy=Math.floor((y-r-pad)/768);cy<=Math.floor((y+r+pad)/768);cy++)w._generateChunk(cx,cy);
 }
 w._streaming=true;
}

test('outer capital gate waits for its owning chunk before movement and collision become available',()=>{
 const w=setup(),x=-18110,y=-1089,r=9;
 loadMargin(w,x,y,r);
 assert.equal(w.chunks.has('-24,-3'),false);
 assert.equal(w.boundsReady(x-r,y-r,x+r,y+r),false);
 assert.equal(w.blocked(x,y,r),true);
 w._generateChunk(-24,-3);
 assert.equal(w.boundsReady(x-r,y-r,x+r,y+r),true);
 assert.ok(w.getObjects(x,y,r).some(o=>o.cityFortifiedGate));
 assert.equal(w.blocked(x,y,r),true);
});

test('legacy city geometry never reserves an expanded outer ward',()=>{
 const w=setup(),x=-18110,y=-1089,r=9;
 const old={...w._sitePlan(-24,-3),cityFortressVersion:undefined,cityHalfBlocks:5};
 w.sites.set(old.id,old);
 loadMargin(w,x,y,r);
 assert.equal(w.chunks.has('-24,-3'),false);
 assert.equal(w.boundsReady(x-r,y-r,x+r,y+r),true);
});
