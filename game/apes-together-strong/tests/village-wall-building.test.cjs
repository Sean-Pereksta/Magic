'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
function village(){
 const c=loadEngine(),g=new c.ATSGame('WALL-CREW'),w=g.world;
 w.objects.clear();w._spatial.clear();w.sites.clear();w._streaming=false;w.ensure=()=>{};
 w.terrain=()=>({biome:'forest',water:false});w.waterBlocked=()=>false;
 const s={id:'home',name:'Willow',x:0,y:0,population:12,food:500,wood:500,livingFounding:true};
 g.settlements.push(s);for(let i=0;i<12;i++)g.makeApe(0,i*3,'settled',s.id);
 g.refreshSettlements();g.colonies.init(s);g.king.x=g.king.y=0;
 return {g,w,s,b:g.colonies};
}
function survey(b,s){
 assert.ok(b.completePerimeter(s).ok);
 for(let i=0;i<100&&s.perimeter.stage==='surveying';i++)b.advancePerimeter(s);
 assert.equal(s.perimeter.stage,'building');return s.perimeter;
}
test('a blocked side moves independently and every new corner stays sealed',()=>{
 const {b,s,w}=village(),original=b.perimeterPlan(s);
 const x=original.sides[0];w.terrain=(u,v)=>({water:u===x&&Math.abs(v)<50});
 const p=survey(b,s);
 assert(p.sides[0]>x);assert.deepEqual(p.sides.slice(1),original.sides.slice(1));
 assert.equal(p.plots.filter(o=>o.gate).length,4);
 for(const plot of p.plots)b.complete(s,{...plot,id:plot.projectId,kind:'barrier'});
 const [e,so,west,n]=p.sides;
 for(let u=-west;u<=e;u+=4)for(const v of [-n,so])assert(w.actorBlocked(u,v,8,'human'));
 for(let v=-n;v<=so;v+=4)for(const u of [-west,e])assert(w.actorBlocked(u,v,8,'human'));
 for(const gate of p.plots.filter(o=>o.gate))assert(!w.actorBlocked(gate.x,gate.y,12,'ape'));
});
test('streaming retries the same plot and surveys timber on both gate approaches',()=>{
 const {b,s,w}=village();let pending=true;
 const tree={id:'approach',type:'tree',solid:true,hp:1};
 w.settlementPlot=(x,y)=>pending?{pending:true}:{blocked:[],trees:x===220&&y===30?[tree]:[]};
 assert(b.completePerimeter(s).ok);assert.equal(s.perimeter.cursor,0);
 pending=false;while(s.perimeter.stage==='surveying')b.advancePerimeter(s);
 assert(s.perimeter.plots.some(p=>p.gate&&p.treeIds.includes(tree.id)));
});
test('missing work is recovered without duplicate jobs or a second timber charge',()=>{
 const {b,s}=village(),p=survey(b,s),missing=s.projects.shift();
 for(const plot of p.plots)if(plot.projectId!==missing.id)s.barriers.push({id:plot.projectId+'-barrier',hp:100});
 s.projects=[];p.cursor=p.plots.length;
 b.advancePerimeter(s);b.advancePerimeter(s);
 assert.equal(s.projects.length,1);assert.equal(s.projects[0].id,missing.id);assert.equal(s.wood,500);
});
test('raid repair crews stand within reach without targeting the solid wall',()=>{
 const {g,w,b,s}=village(),a=g.apes[0];
 b.complete(s,{id:'test',kind:'barrier',x:100,y:0,barrierDir:Math.PI/2,barrierWidth:70});
 const wall=s.barriers.at(-1);wall.hp-=100;
 const repair=b.queue(s,'repairBarrier',wall);s.attack=true;a.job='builder';a.x=65;a.y=0;
 const target=b.activityTarget(a,s);
 assert.equal(a.workTargetId,repair.id);assert(target.x<wall.x);
 assert(!w.actorBlocked(target.x,target.y,11,'ape'));assert(Math.hypot(target.x-wall.x,target.y-wall.y)<48);
});
test('workers pinched by two joining panels are released onto open ground',()=>{
 const {g,w,b,s}=village(),a=g.apes[0];a.x=99;a.y=99;
 b.complete(s,{id:'east',kind:'barrier',x:100,y:70,barrierDir:Math.PI/2,barrierWidth:70});
 g.apeGrid.rebuild(g.apes,g.king);
 b.complete(s,{id:'south',kind:'barrier',x:70,y:100,barrierDir:0,barrierWidth:70});
 assert(!w.actorBlocked(a.x,a.y,10,'ape'));assert(a.x<100&&a.y<100);
});

function section(b,s,id,x,gate=false){
 b.complete(s,{id,kind:'barrier',x,y:0,barrierWidth:64,barrierDir:Math.PI/2,gate});
 return s.barriers.at(-1);
}
function crewStep(b,s,g){
 s.builders=12;s.cohorts=[];s._members=g.apes;
 g.time++;
 const active=b.board(s).active;
 for(const [i,a] of g.apes.entries()){
  const p=active[i%Math.max(1,active.length)];a.job='builder';
  if(p){a.x=p.x-28;a.y=p.y;a.workTargetId=p.id}
 }
 b.work(s);
}
test('manual upgrade orders require the lodge, charge per tier and preserve gate collision and damage',()=>{
 const {b,s,g,w}=village(),gate=section(b,s,'gate',120,true),wall=section(b,s,'wall',-120),max=gate.maxHp;
 g.king.x=800;assert(!b.upgradeWalls(s,3).ok);g.king.x=0;
 b.setWallPolicy(s,{repairs:false,reserve:444});
 w.damageFortification(gate,30);assert(b.upgradeWalls(s,3).ok);assert(!b.upgradeWalls(s,3).ok);
 assert.equal(s.wood,500);assert.equal(gate.wallTier,1);
 for(let i=0;i<100;i++)crewStep(b,s,g);
 assert.equal(s.wood,444);assert.equal(gate.wallTier,3);assert.equal(wall.wallTier,3);
 assert.equal(gate.maxHp,max+440);assert.equal(gate.hp,gate.maxHp-30);
 assert(!w.actorBlocked(gate.x,gate.y,10,'ape'));assert(w.actorBlocked(gate.x,gate.y,10,'human'));
 assert(w.actorBlocked(wall.x,wall.y,10,'ape'));assert.equal(s.barriers.length,2);
});
test('reserve pauses unpaid work, releases the slot, and resumes after saving and resupplying',()=>{
 const {b,s,g}=village();section(b,s,'wall',120);
 b.setWallPolicy(s,{mode:'maintain',tier:2,reserve:495});assert(!s.projects.length);
 s.governorId=g.apes[0].id;g.time+=6;b.work(s);
 assert.equal(s.projects[0].pausedForWallPolicy,'timber');assert(!b.board(s).active.length);
 const c=loadEngine(),loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),home=loaded.settlement(s.id);
 assert.equal(loaded.colonies.wallPolicy(home).reserve,495);assert.equal(home.governorId,s.governorId);
 home.wood=505;
 for(let i=0;i<40;i++)crewStep(loaded.colonies,home,loaded);
 assert.equal(home.wood,495);assert.equal(home.barriers[0].wallTier,2);
 assert.equal(loaded.world.objects.get(home.barriers[0].id).wallTier,2);assert(!home.perimeter);
});
test('breaches pause reinforcement until repair, and disabling repairs prevents unpaid reconstruction',()=>{
 const {b,s,g,w}=village(),wall=section(b,s,'wall',120);
 b.setWallPolicy(s,{repairs:false});b.upgradeWalls(s,2);w.damageFortification(wall,9999);
 for(let i=0;i<15;i++)crewStep(b,s,g);
 assert.equal(wall.hp,0);assert.equal(s.wood,500);
 b.setWallPolicy(s,{repairs:true});
 for(let i=0;i<80;i++)crewStep(b,s,g);
 assert.equal(wall.hp,wall.maxHp);assert.equal(wall.wallTier,2);
 assert.equal(s.wood,500-4*Math.ceil(320/90)-10);
});
test('a seated governor can build remotely and only expand for real buildings beyond a finished ring',()=>{
 const {b,s,g}=village();g.king.x=900;
 b.setWallPolicy(s,{mode:'ring'});assert(!s.perimeter);
 s.governorId=g.apes[0].id;s.wood=5000;
 for(let i=0;i<400;i++)crewStep(b,s,g);
 assert.equal(s.perimeter.stage,'complete');assert.equal(s.perimeter.serial,1);
 s.radius=5000;s.developedRadius=5000;b.setWallPolicy(s,{mode:'expand'});
 for(let i=0;i<30;i++)crewStep(b,s,g);
 assert.equal(s.perimeter.serial,1);
 s.structures.push({kind:'garden',id:'outlying',x:370,y:0,hp:100,stage:4});
 for(let i=0;i<500;i++)crewStep(b,s,g);
 assert.equal(s.perimeter.stage,'complete');assert.equal(s.perimeter.serial,2);
 assert(s.perimeter.sides[0]>370);
});
