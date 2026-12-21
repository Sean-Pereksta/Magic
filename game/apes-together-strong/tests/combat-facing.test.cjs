'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const {loadEngine}=require('./performance-harness.cjs');
const engine=loadEngine();
for(const file of ['render.js','character-art.js']){
  vm.runInContext(fs.readFileSync(path.join(__dirname,'..',file),'utf8'),engine,{filename:file});
}
const game=()=>new engine.ATSGame('TEAL','wanderer');
const gap=(a,b)=>Math.abs(Math.atan2(Math.sin(a-b),Math.cos(a-b)));

test('an outlying bridge guard can defend his post, then return if drawn too far',()=>{
  const g=game(),base={id:'base',x:0,y:0,defenseRadius:320,tier:2};
  g.world.sites.set(base.id,base);
  const h=g.makeHuman(860,0,base);
  Object.assign(h,{homeX:860,homeY:0,x:860,y:0,state:'combat',targetId:'king'});
  Object.assign(g.king,{x:916,y:0});
  let recalls=0;
  g.move=(a,x,y,speed,dt)=>{recalls++;a.x+=Math.sign(x)*Math.min(Math.abs(x),speed*dt)};
  for(let i=0;i<100;i++){
    h.x=894+(i%4);
    assert.equal(g.forces.returnDefender(h,1/30),false);
    assert.equal(h.targetId,'king');
  }
  assert.equal(recalls,0);
  h.x=1130;g.king.x=1440;
  for(let i=0;i<120;i++)g.forces.returnDefender(h,1/30);
  assert.ok(recalls>0);
  assert.equal(h.returningToPost,false);
  assert.ok(Math.abs(h.x-860)<=35);
  assert.equal(h.targetId,null);
});

test('sighting reports wake guards without spinning a listener or firing through his back',()=>{
  const g=game(),h=g.makeHuman(0,0,null);
  Object.assign(h,{x:0,y:0,dir:0,state:'combat',targetId:'king',role:'rifleman',kind:'rifle',shootTimer:0});
  Object.assign(g.king,{x:-116,y:0});
  g.siege.clearRay=()=>true;
  g.forces.update=actor=>{
    actor.dir=Math.PI;
    if(actor.shootTimer<=0)g.shoot(actor,g.king);
    return true;
  };
  for(let i=0;i<26;i++){
    const last=h.dir;
    g.time+=1/30;
    g.siege.receive(h,{x:0,y:i%2?-90:90,at:g.time,id:'call',recipients:[]});
    assert.equal(h.lastY,i%2?-90:90);
    assert.equal(h.dir,last);
    g.stepGuard(h,1/30);
    assert.ok(gap(h.dir,last)<=8.2/30+1e-6);
    const light=g.getLights().find(l=>l.id===h.id);
    assert.equal(light.dir,h.dir);
    if(i<9)assert.equal(g.bullets.length,0);
  }
  assert.equal(g.bullets.length,1);
  assert.ok(g.bullets[0].vx<0);
  assert.ok(gap(h.dir,Math.PI)<.01);
});

test('impact and recovery share the planted melee heading while the next route changes',()=>{
  const g=game(),a=g.makeApe(0,0,'follow');
  const resolve=engine.ATSCharacterArt.resolve;
  a.x=a.y=0;a.hp=200;a.hitTimer=0;a.species='orangutan';
  g.animateAttack(a,{x:45,y:-7},'slam');
  const first=resolve(a,g.time);
  assert.equal(first.state,'heavyAttack');
  for(let i=1;i<15;i++){
    a.dir=i%2?2.9:-1.7;
    g.updateVisualFacing(a,-4,3,1/30);
    const pose=resolve(a,g.time+i/30,{facing:a.dir});
    assert.equal(pose.direction,first.direction);
    assert.equal(a.visualDir,a.animation.facing);
  }
  assert.notEqual(resolve(a,g.time+.6,{facing:2.9}).direction,first.direction);
});

test('deflections around a sprite boundary cannot toggle the view every frame',()=>{
  const art=engine.ATSCharacterArt;
  const history={fromSector:7,sector:0,turnedAt:1};
  assert.equal(art.direction(-1.6).sector,7);
  assert.equal(art.direction(-1.6,history,1.033).sector,0);
  assert.equal(art.direction(-1.88,history,1.19).sector,7);
});

test('a lamp projects from its live muzzle between ray batches and obeys the 96-test budget',()=>{
  const points=[];
  const ctx={globalAlpha:1,lineTo:(x,y)=>points.push([x,y])};
  for(const method of ['save','restore','beginPath','closePath','moveTo','clip','stroke','drawImage','translate','rotate'])ctx[method]=()=>{};
  const r=Object.assign(Object.create(engine.ATSRenderer.prototype),{
    ctx,camera:{zoom:1},quality:'high',detailLevel:0,lightCache:new Map(),
    beamSprites:new Map([['238,225,163',{}]]),visible:()=>true,glow:()=>{},
    project:(x,y)=>({x,y}),time:1,
  });
  let probes=0;
  const w={lineClear:()=>{probes++;return true}},g={king:{x:0,y:0},performance:{counters:{}}};
  const light={id:'a',kind:'flashlight',x:0,y:0,dir:0,angle:.4,range:140};
  r.drawLights(w,[light],g);
  const cached=r.lightCache.get('a'),stamp=cached.time;
  light.x=5;light.y=2;light.dir=.1;points.length=0;r.time+=.12;
  r.drawLights(w,[light],g);
  assert.equal(cached.time,stamp);
  const [x,y]=points[5];
  assert.ok(Math.abs(x-5-140*Math.cos(.1))<.01);
  assert.ok(Math.abs(y-2-140*Math.sin(.1))<.01);
  probes=0;r.time+=.4;
  r.drawLights(w,Array.from({length:100},(_,n)=>({...light,id:'guard'+n})),g);
  assert.ok(probes>0&&probes<=96);
  assert.equal(probes,g.performance.counters.renderLosTests);
});
