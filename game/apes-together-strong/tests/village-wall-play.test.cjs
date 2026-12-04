'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');

test('residents build their own ring, then the King and followers cross a real wall both ways',()=>{
 const c=loadEngine(),g=new c.ATSGame('VILLAGE-WALL-PLAY'),w=g.world;
 w.objects.clear();w._spatial.clear();w.sites.clear();w._streaming=false;
 w.ensure=w.stream=g.spawnSites=()=>{};w.getSites=()=>[];
 w.terrain=()=>({biome:'forest',water:false});w.waterBlocked=()=>false;
 g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e9;
 g.king.x=g.king.y=0;
 const s={id:'village',name:'Willow',x:0,y:0,population:12,food:2000,wood:2000,livingFounding:true};
 g.settlements.push(s);
 for(let i=0;i<12;i++)g.makeApe(-50,i*3,'settled',s.id);
 g.refreshSettlements();g.colonies.init(s);
 // Isolate the commissioned perimeter from unrelated automatic construction.
 g.colonies.plan=()=>{};
 assert.ok(g.colonies.commission(s.id,'perimeter').ok);
 for(let i=0;i<4000&&s.perimeter.stage!=='complete';i++){
  g.update(.1,{});
 }
 assert.equal(s.perimeter.stage,'complete');
 assert.equal(s.barriers.filter(b=>b.gate).length,4);
 const east=Math.max(...s.barriers.map(b=>b.x));
 // Aim at the join between two adjacent panels, away from the east gate.
 const panels=s.barriers.filter(b=>b.x===east&&!b.gate).sort((a,b)=>a.y-b.y);
 const seam=(panels[1].y+panels[2].y)/2;
 assert(Math.abs(panels[2].y-panels[1].y)<panels[1].h);
 const team=Array.from({length:6},(_,i)=>g.makeApe(70,seam-15+i*6,'follow'));
 const walkTo=(x,y)=>{
  const seen=new Set();
  for(let i=0;i<360;i++){
   const dx=x-g.king.x,dy=y-g.king.y,d=Math.hypot(dx,dy);
   g.update(1/30,d>3?{x:dx/d,y:dy/d}:{});
   for(const a of [g.king,...team])if(a.palisadeClimb)seen.add(a);
  }
  assert(Math.hypot(g.king.x-x,g.king.y-y)<5,'directional input reaches the goal');
  return seen;
 };
 walkTo(80,seam);
 for(const direction of [1,-1]){
  const seen=walkTo(direction>0?east+150:45,seam);
  assert(seen.has(g.king),'the King climbed instead of passing through a solid panel');
  assert(team.some(a=>seen.has(a)),'followers used the climb automatically');
  for(const a of [g.king,...team]){
   assert((a.x-east)*direction>20,a.id+' reached the other side');
   assert.equal(a.palisadeClimb,undefined);
   assert(!g.navigation.blocked(a.x,a.y,a===g.king?12:10,'ape'),a.id+' landed on clear ground');
  }
 }
 assert(s.barriers.every(b=>b.hp===b.maxHp),'crossing leaves the village defenses intact');
});
