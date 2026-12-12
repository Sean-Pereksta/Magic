import assert from "node:assert/strict";
import {PHYSICS, POWER_LABELS} from "../js/config.js";
import {createPlayer, updatePlayer, updateWorldEnvironment, updateMovers, damagePlayer} from "../js/physics.js";
import {grantBlessing, updateBlessings, collectPickups} from "../js/powers/blessings.js";
import {MIRACLES, COMBOS, activeCombos, cleanMiracles, grantMiracle, threatTimeScale, rescueFall} from "../js/powers/miracles.js";
import {GameStorage} from "../js/save/storage.js";
import {createJourneySave} from "../js/world/journey.js";
import {ASSET_CATALOG} from "../js/assets/asset-manager.js";

const dt=PHYSICS.fixedStep;
const world=()=>({width:5000,height:1000,deathY:1000,bounds:{top:-700},chapter:"sea",layoutVersion:5,
  platforms:[],movers:[],effects:[],hazards:[],enemies:[],pickups:[],time:0});
const floor=(x=0,w=1200,y=468)=>({id:"floor"+x,x,y,w,h:450});
const water=()=>({id:"water",x:0,y:540,w:1800,h:260,type:"water",current:120,swim:true,active:true});
const target=x=>({id:"hound-"+x,type:"hound",x,y:436,w:48,h:32});
const step=(p,w,{jump=false,hold=false,axis=0,dash=false,down=false}={})=>{
  const elapsed=dt*threatTimeScale(p);
  w.time+=elapsed;
  updateMovers(w,w.time,dt);
  updatePlayer(p,w,{horizontal:()=>axis,jumpHeld:()=>hold,jumpPressed:()=>jump,dashPressed:()=>dash,downHeld:()=>down},dt);
  updateWorldEnvironment(w,p,elapsed,w.time);
  updateBlessings(p,w,dt);
};
const player=(...powers)=>{const p=createPlayer();for(const id of powers)grantBlessing(p,id);return p;};
assert.equal(Object.keys(POWER_LABELS).length,12);
assert.equal(Object.values(MIRACLES).filter(m=>m.rare).length,6);
assert.equal(Object.values(MIRACLES).filter(m=>!m.rare).length,16);
for(const [id,definition] of Object.entries(MIRACLES)){
  const p=player(),w=world();
  assert.ok(definition.art in ASSET_CATALOG["collectibles-atlas"].namedFrames);
  w.pickups.push({type:id,x:p.x,y:p.y,w:28,h:28});
  assert.deepEqual(collectPickups(w,p),[id]);
  assert.deepEqual(collectPickups(w,p),[]);
  assert.equal(p.miracles[id],definition.seconds||definition.charges);
  updateBlessings(p,w,1);
  assert.equal(p.miracles[id],definition.seconds?definition.seconds-1:definition.charges);
  updateBlessings(p,w,60);
  assert.equal(p.miracles[id],definition.charges);
}
assert.equal(COMBOS.length,8);
for(const [name,a,b] of COMBOS){
  for(const pair of [[a,b],[b,a]]){
    const p=player(...pair);
    assert.deepEqual(activeCombos(p),[name]);
    assert.deepEqual(cleanMiracles(p.miracles),p.miracles);
  }
}
assert.deepEqual(cleanMiracles({angels:42,foo:9,star:"22",thunder:2.5,magnet:-1,ascent:Infinity}),{angels:3,thunder:2});
{
  const p=player("angels","shield","peace");
  for(let i=0;i<4;i++){assert.equal(damagePlayer(p),false);p.invulnerable=0;}
  assert.equal(p.hearts,4);
  assert.equal(threatTimeScale(p),1);
  assert.ok(damagePlayer(p));assert.ok(threatTimeScale(p)<1);
  grantMiracle(p,"stillness");const slow=threatTimeScale(p);
  grantMiracle(p,"pillar");assert.ok(threatTimeScale(p)<slow);
  const w=world();step(p,w,{jump:true});
  assert.equal(p.miracles.pillar,2);assert.ok(p.vy < -1200);
  for(let i=0;i<8;i++)step(p,w);assert.ok(p.vy < -900);
}
{
  const p=player(),w=world();p.hearts=1;p.limitedHealing=true;
  grantMiracle(p,"heavenBread");assert.equal(p.hearts,2);
  updateBlessings(p,w,6);assert.equal(p.hearts,2);
  updateBlessings(p,w,6);assert.equal(p.hearts,3);
  grantMiracle(p,"mantle");grantMiracle(p,"intervention");
  const safe=p.lastSafe;p.y=1500;
  assert.ok(rescueFall(p,w));assert.equal(p.y,safe.y);assert.equal(p.hearts,3);
  p.y=1500;assert.ok(rescueFall(p,w));assert.equal(p.hearts,4);assert.equal(rescueFall(p,w),false);
}
{
  const p=player("shepherd"),w=world();
  w.pickups=[{type:"faith",x:125},{type:"gateKey",x:160},{type:"chest",x:340,secret:true},
    {type:"relic",x:396,secret:true},{type:"bread",x:160,locked:true}].map(v=>({...v,y:p.y,w:24,h:24}));
  w.platforms.push({kind:"gate",x:380,w:10,y:-700,h:1900});
  assert.deepEqual(collectPickups(w,p),["faith"]);
  grantMiracle(p,"magnet");grantMiracle(p,"star");assert.deepEqual(collectPickups(w,p),["chest"]);
  w.platforms[0].open=true;assert.deepEqual(collectPickups(w,p),["relic"]);
}
{
  const p=player("waterStride","thunder"),w=world();
  p.y=478;w.hazards=[water()];w.enemies=[target(214),target(346)];
  step(p,w);assert.ok(p.onGround && p.waterContact && w.enemies.every(e=>e.dead));assert.equal(p.miracles.thunder,4);
  assert.ok(w.bolt);for(let i=0;i<72;i++)step(p,w);
  assert.equal(p.miracles.thunder,4,"charges preserved without nearby targets");
  const h=w.hazards[0];h.tideRange=42;h.tidePeriod=4;
  for(let i=0;i<100;i++)step(p,w);
  assert.ok(Math.abs(p.y+p.h-h.y)<.1,"passenger follows the crest");
}
{
  const p=player("waterWalk"),w=world();w.hazards=[water()];p.y=478;
  step(p,w);assert.ok(p.onGround && !p.swimming);
  for(let i=0;i<245;i++)step(p,w);
  assert.ok(p.swimming && p.x>80,"brief water walking ends and current takes over");
  grantBlessing(p,"riverGrace");grantMiracle(p,"livingWater");step(p,w,{jump:true});
  assert.ok(p.vy < -1050 && p.extraJumps>=1 && !p.swimming);
  for(let i=0;i<28;i++)step(p,w,{axis:1});
  assert.ok(p.y+p.h<402,"a tap from swimming can exit a deep section");
}
{
  const p=player("parting"),w=world();w.hazards=[water()];
  for(let i=0;i<75;i++)step(p,w);
  assert.ok(!p.swimming && p.onGround && p.y+p.h===618);
  assert.ok(w.lightBridges.some(d=>d.kind==="parting"));
  const wave=player("seaMiracle","livingWater"),sea=world();
  for(let i=0;i<60;i++)step(wave,sea,{axis:1});
  assert.equal(wave.groundId,"seaMiracle:crest");assert.ok(wave.x>280);
  step(wave,sea,{jump:true});assert.ok(wave.vy < -1250 && wave.extraJumps>0);
}
{
  const p=player("lightPath","seraphim"),w=world();w.platforms=[floor(0,180)];
  for(let i=0;i<100;i++)step(p,w,{axis:1});
  assert.ok(p.onGround && p.x>275 && w.lightBridges.some(d=>d.y<400));
  grantMiracle(p,"creation");w.platforms.push({...floor(520,200),kind:"collapsing",dead:true});
  step(p,w);assert.ok(!w.platforms[1].dead);
  updateBlessings(p,w,90);step(p,w);assert.equal(w.lightBridges.length,0);
}
{
  for(const ids of [["chariot"],["footsteps","sprint"],["angels","radiance"]]){
    const p=player(...ids),w=world();p.vx=430;w.enemies=[target(130)];
    step(p,w,{axis:1});assert.ok(w.enemies[0].dead);assert.equal(damagePlayer(p),false);
  }
  const p=player("footsteps"),w=world();w.platforms=[floor()];
  for(let i=0;i<40;i++)step(p,w,{axis:1});
  w.enemies=[target(85)];step(p,w);
  assert.ok(w.enemies[0].dead && w.embers.length<=28);
}
{
  const p=player("ascent"),w=world();
  const start=p.y;for(let i=0;i<24;i++)step(p,w,{hold:true});assert.ok(p.y<start);
  for(let i=0;i<24;i++)step(p,w,{down:true});assert.ok(p.y>start);
  grantMiracle(p,"breeze");p.airDashUsed=true;step(p,w,{dash:true,axis:1});assert.ok(p.dashTimer>0);
  const q=player("wings","sprint");step(q,w,{hold:true});assert.ok(q.vy<0);
  assert.ok(activeCombos(q).includes("Skyward"));
}
{
  const p=player(),w=world();w.vines=[{x:76,y:180,w:40,h:355}];
  step(p,w,{hold:true});assert.ok(p.vine && p.vy<0);
  step(p,w,{jump:true,axis:1});assert.ok(!p.vine && p.vy<-900);
  const q=createPlayer(80,419),ledge=world();q.vy=330;ledge.platforms=[floor(114,130)];
  step(q,ledge,{axis:1});assert.ok(q.ledgeTimer && q.onGround && q.y===406);
  const r=player(),low=world();low.platforms=[floor(),{id:"arch",x:128,y:302,w:260,h:124}];
  step(r,low);step(r,low,{down:true,dash:true,axis:1});
  assert.ok(r.sliding && r.h<40);
  for(let i=0;i<30;i++)step(r,low,{axis:1});
  assert.ok(r.sliding,"no standing through a solid ceiling");
  for(let i=0;i<40;i++)step(r,low,{axis:1});assert.ok(!r.sliding && r.h===PHYSICS.playerHeight);
}
{
  const vine=world(),climber=player();
  vine.vines=[{x:76,y:160,w:48,h:340}];
  step(climber,vine);
  step(climber,vine,{jump:true,hold:true});
  for(let i=0;i<24;i++)step(climber,vine,{hold:true});
  step(climber,vine);assert.ok(climber.vine && climber.y<390);
  step(climber,vine,{jump:true,hold:true});step(climber,vine);
  assert.ok(!climber.vine && climber.vy<-900,"tap while hanging launches on release");
}
{
  const climb=()=>{const w=world();w.platforms=[{id:"wall",kind:"wall",x:132,y:-100,w:38,h:650}];return w;};
  const run=(p,w)=>{for(let i=0;i<8;i++)step(p,w,{axis:1,hold:true,dash:i===0});};
  const w=climb(),p=player();run(p,w);
  assert.ok(p.wallRunTimer>0 && p.y<390 && p.state==="run" && w.effects.some(f=>f.type==="fx-jump-dust"));
  for(let i=0;i<55;i++)step(p,w,{axis:1,hold:true});
  assert.equal(p.wallRunTimer,0);assert.ok(p.wallRunUsed && p.vy>0 && p.y>250 && p.y<320);
  grantMiracle(p,"breeze");run(p,w);assert.equal(p.wallRunTimer,0,"repeat air dashes do not refresh the wall run");
  step(p,w,{axis:1,hold:true,jump:true});assert.ok(p.vx<0 && p.vy<-700,"a wall jump can still launch away");
  const locked=climb(),q=player();locked.platforms[0].mandatory=true;locked.platforms[0].kind="gate";
  run(q,locked);assert.ok(!q.wallRunTimer && q.x+q.w<=132);
  const old=climb(),legacy=player();delete old.chapter;run(legacy,old);assert.ok(!legacy.wallRunTimer);
  const roof=climb(),r=player();roof.platforms.push({id:"roof",x:0,y:302,w:132,h:58});
  run(r,roof);for(let i=0;i<16;i++)step(r,roof,{axis:1,hold:true});
  assert.ok(r.y>=360 && !r.wallRunTimer,"a low ceiling stops the climb");
}
{
  const p=player(),w=world();p.upgrades={duration:true,jump:true,dash:true,magnet:true,glide:true};
  w.platforms=[floor()];grantMiracle(p,"sprint");updateBlessings(p,w,4);assert.equal(p.miracles.sprint,12);
  step(p,w);step(p,w,{jump:true,hold:true,dash:true,axis:1});
  assert.ok(p.extraJumps===1 && p.dashCooldown<.42);
  w.pickups=[{type:"faith",x:p.x+75,y:p.y,w:12,h:12}];assert.deepEqual(collectPickups(w,p),["faith"]);
}
{
  const p=player(...Object.keys(POWER_LABELS), ...Object.keys(MIRACLES)),w=world();
  const gate={id:"locked",kind:"gate",mandatory:true,x:480,y:-700,w:70,h:1700};
  w.platforms=[floor(),gate];
  for(let i=0;i<480;i++){
    step(p,w,{axis:1,hold:i%74<33,jump:i%74===0,dash:i%41===0,down:i%91>70});
    assert.ok(w.lightBridges.length<=32 && w.embers.length<=28);
    assert.ok(p.x+p.w<=gate.x+.001,"even overlapping miracles cannot cross a sealed gate");
  }
  const save=createJourneySave(),storage=new GameStorage(),values=new Map();
  globalThis.localStorage={getItem:k=>values.get(k)||null,setItem:(k,v)=>values.set(k,v)};
  save.checkpoint={nodeId:"sea",seed:241,x:100,y:406,player:p};
  assert.ok(storage.saveJourney(save));
  assert.deepEqual(storage.loadJourney().checkpoint.player.miracles,p.miracles,
    "charge counts and partially elapsed timers survive checkpoint normalization");
}
console.log("Miracles, eight combinations, permanent rewards, diving, tides, vines, sliding, wall runs, vaults, rescues and Endless upgrades passed.");
