'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
function setup(){
 const context=new Proxy({},{get:(_,k)=>()=>{}});
 const sandbox={devicePixelRatio:1,document:{createElement:()=>({getContext:()=>context})}};
 sandbox.window=sandbox;vm.runInNewContext(fs.readFileSync(__dirname+'/../render.js','utf8'),sandbox);
 const r=Object.create(sandbox.ATSRenderer.prototype),world={},king={x:0,y:0},counts={bakes:0,water:0};
 Object.assign(r,{ctx:context,camera:{x:0,y:0,zoom:1},w:900,h:600,dpr:1,quality:'high',busyScene:true,
   paintGroundTiles(){counts.bakes++},drawCurrent(){counts.water++}});
 return {r,world,king,counts,draw:()=>r.drawGround(world,king,760)};
}
test('crowds reuse static streets while the camera pans, without freezing water',()=>{
 const {r,counts,draw}=setup();draw();r.camera.x=23;draw();draw();
 assert.deepEqual(counts,{bakes:1,water:3});
 r.camera.x=110;draw();assert.equal(counts.bakes,2);
});
test('terrain page responds to changed ground, camera scale and viewport, with a hard pixel cap',()=>{
 const {r,world,counts,draw}=setup();draw();world.terrainVersion=2;draw();world.chunkRevision=3;draw();r.camera.zoom=1.4;draw();r.w=1000;draw();
 assert.equal(counts.bakes,5);r.w=5000;r.h=3000;draw();assert.equal(r.groundPage,null);
 r.w=800;r.h=500;r.busyScene=false;draw();draw();assert.equal(counts.bakes,8);
});
test('independent king movement reuses covered ground and refreshes outside the margin',()=>{
 const {king,counts,draw}=setup();king.x=33;draw();king.x=37;draw();
 assert.equal(counts.bakes,1);king.x=105;draw();assert.equal(counts.bakes,2);
});
test('wide high-DPI views fit their terrain working set and stop repainting chunks',()=>{
 const {r,world,king}=setup();delete r.paintGroundTiles;
 let paints=0;
 Object.assign(r,{dpr:2,w:1280,h:720,busyScene:false,groundPixels:0,groundChunks:new Map(),drawGroundChunk(){paints++}});
 r.camera.zoom=.38;
 r.drawGround(world,king,900);
 const warm=paints;assert(warm>0);assert(r.groundPixels<=8000000);
 r.drawGround(world,king,900);assert.equal(paints,warm);
});
test('map reuses explored terrain while refreshing live markers and new discoveries',()=>{
 const {r,world,king}=setup();let samples=0,markers=0;
 const canvas={getContext:()=>r.ctx,getBoundingClientRect:()=>({width:900,height:600})};
 Object.assign(world,{discovered:new Set(['0,0','1,1']),terrain(){samples++;return {}},getSites:()=>[]});
 Object.assign(r,{glow(){},drawCrown(){markers++}});
 const draw=()=>r.drawMap({world,king},canvas);
 draw();draw();assert.equal(samples,2);assert.equal(markers,2);
 world.discovered.add('2,2');draw();assert.equal(samples,5);
 world.terrainVersion=1;draw();assert.equal(samples,8);
});
