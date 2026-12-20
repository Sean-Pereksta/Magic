'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');

function forest(){
 const c=loadEngine();
 c.ATSProvinceArt={source:()=>true};
 c.ATSHabitats={label:(w,x,y)=>w.region||'Rainforest',growth:s=>s.growth||0};
 vm.runInContext(fs.readFileSync(require.resolve('../jungle-motion.js'),'utf8'),c);
 const w=new c.ATSWorld('WATERLINE'),king={x:0,y:0,hp:600,moving:true,id:'king'},g={world:w,king,time:0};
 const r={camera:{x:0,y:0,zoom:1},w:1280,h:720,quality:'low',detailLevel:2,
  project(x,y){return {x:this.w/2+.8*(x-this.camera.x-y+this.camera.y),y:this.h*.53+.42*(x-this.camera.x+y-this.camera.y)}},
  visible:()=>true};
 const objects=[],actors=[];
 function frame(){
  g.time+=1/60;r.time=g.time;
  const entries=[];
  function add(type,a,p){entries.push({type,a,p,depth:p.y})}
  for(const obj of objects)add('object',obj,r.project(obj.x,obj.y));
  for(const actor of actors)add('ape',actor,r.project(actor.x,actor.y));
  add('king',king,r.project(king.x,king.y));
  c.ATSUnderstory.prepare(r,g,king,690,entries,add,1/60);
  return r._floorLife.active;
 }
 return {w,r,actors,objects,c,frame,king};
}
test('wet banks keep trunks and roots out of the painted water after streaming or reload',()=>{
 const {c,w}=forest();
 let total=0;
 for(const row of [-2,-1,0,1]){
  w.ensure(10,row*2304+1320,1040);
  for(const t of w.objects.values())if(t.type==='tree'&&!t.dead){
   const r=w._riverInfo(t.x,t.y);total++;
   assert.ok(r.distance>r.width+78+t.r,t.id);
  }
 }
 assert.ok(total>100);
 const tree=[...w.objects.values()].find(t=>t.type==='tree'&&!t.dead);
 tree.y=w._riverInfo(tree.x,tree.y).centerY;
 const data=JSON.stringify(w.serialize()),restored=c.ATSWorld.fromJSON(data);
 const old=restored.objects.get(tree.id);
 assert.ok(old.dead&&!old.solid);
 assert.equal(restored.clearTree(old),0);
});
test('every habitat parts and recovers its own foliage under a walker',()=>{
 for(const region of ['Rainforest','Bamboo groves','Flooded marsh','Snow country','Mountain valley','Lost city',
   'Orchard meadows','Tidemill Delta','Orchard Viaduct','Lantern Karst','Emberglass Caldera']){
  const {frame,w,r,king}=forest();w.region=region;r.detailLevel=3;
  const p=frame().find(p=>p.source==='wild'&&!p.stone&&Math.hypot(p.x,p.y)<420);
  assert.ok(p,region);
  king.x=p.x-16;king.y=p.y+16;frame();
  for(let i=0;i<12;i++){king.x+=1.4;king.y-=1.4;frame()}
  assert.ok(p.spread>.65&&p.walked&&r._floorLife.poses.get(king).brush>.9,region+' '+p.spread);
  king.x+=80;for(let i=0;i<64;i++)frame();
  assert.ok(p.spread<.02&&Math.abs(p.bend)<.05,region);
 }
});
test('plants beside a bridge, a road, a river and at tree roots react, including berries and regrowth',()=>{
 const {w,r,frame,king,objects}=forest();
 const b=w.crossing(0,0);
 king.x=r.camera.x=b.x;king.y=r.camera.y=b.minY-124;
 objects.push({id:'b',type:'berry',x:b.x,y:king.y,r:12});
 for(let i=0;i<24;i++)objects.push({type:'tree',x:b.x-220-i*4,y:king.y-i*9,r:17});
 w.sites.set('home',{x:b.x+180,y:king.y-170,growth:.7,cleared:true,radius:89});
 const plants=frame();
 const selected=['roots','berry','ramp','road','bank','regrowth'].map(name=>{
  const p=plants.find(p=>p.source===name&&Math.hypot(p.x-king.x,p.y-king.y)<320);
  assert.ok(p,name);return p;
 });
 for(const p of selected){
  king.x=p.x;king.y=p.y;
  for(let i=0;i<10;i++)frame();
  assert.ok(p.spread>.7,p.source);
 }
 r.reducedMotion=true;frame();
 assert.ok(selected.every(p=>!p.spread&&!p.bend));
});
test('two actors can share a clump while a climber is clear of the floor',()=>{
 const {frame,king,actors}=forest();
 const p=frame().find(p=>p.source==='wild'&&!p.stone&&Math.hypot(p.x,p.y)<240);
 const near={x:p.x,y:p.y,hp:30,moving:true};
 actors.push(near);
 king.x=near.x;king.y=near.y;
 for(let i=0;i<10;i++)frame();
 king.x+=50;frame();assert.equal(p.pressed,1);
 near.siegeTransition={};frame();assert.equal(p.pressed,0);
});
