import assert from "node:assert/strict";
import { Renderer } from "../js/render/renderer.js";
import { createPlayer, updateMovers, updatePlayer } from "../js/physics.js";
import { updateBlessings, useHolyLight } from "../js/powers/blessings.js";
import { AssetManager } from "../js/assets/asset-manager.js";
import { BossController } from "../js/bosses/boss-controller.js";
import { createAttackData, telegraphShapes, beginActiveAttack, updateActiveAttack, updateBossHazards } from "../js/bosses/boss-attacks.js";
import { drawGuardianArena, drawGuardianAura, drawGuardianCurtain } from "../js/bosses/guardian-art.js";
import { JOURNEY_NODES } from "../js/world/journey.js";
import { updateEnemies, damageEnemy } from "../js/enemies/enemies.js";
import { CHAPTER_ENEMIES, dressChapterEnemies, chapterVolley } from "../js/enemies/chapter-enemies.js";
import { enemyArt, drawEnemyAccent } from "../js/enemies/specialists.js";

const dt=1/120;
const art=new AssetManager();
const signatures=new Set(), enemies=new Set();
const view={x:0,y:0,w:390,h:844};
let calls=0;
const context=new Proxy({}, {get:()=> (...args)=>{
  assert.ok(args.every(v=>typeof v!=="number" || Number.isFinite(v)));
  calls++;
  return {addColorStop(){}};
}});
const canvas={width:960,height:540,getContext:()=>context};
globalThis.document={createElement:()=>({...canvas})};
function encounter(node,onDefeat) {
  const world={chapter:node.id, biome:node.region, bossId:node.bossId, loadBossNow:true, time:0};
  const c=new BossController(onDefeat), p=createPlayer();
  c.start(node.bossId,node.difficulty,world,p);
  return {world,c,p,b:c.boss,arena:c.arena,game:{world,player:p,bossController:c}};
}
for (const node of JOURNEY_NODES) {
  const plan=new Set(art.planLevel({chapter:node.id,biome:node.region}));
  const roster=CHAPTER_ENEMIES[node.id];
  assert.equal(roster.length,3);
  for(let i=0;i<3;i++) {
    const type=roster[i].type;
    const e={id:"guard-"+i,x:310,y:416,w:40,h:52,miniGuardian:i+1,patrol:1};
    const world={chapter:node.id,layoutVersion:5,tier:node.difficulty,enemies:[e],
      platforms:[{id:"a",x:0,y:468,w:1000,h:60}]};
    dressChapterEnemies(world,{index:1},world.enemies);
    assert.equal(e.type,type);
    enemies.add(e.lineage.name);
    const player=createPlayer(487,406);
    for(let n=0;n<440 && !e.telegraph;n++)updateEnemies(world,player,dt);
    assert.ok(e.telegraph?.volley?.length,e.lineage.name+" did not commit a warning");
    for(const state of ["idle","attack","hurt","move","death"])
      assert.ok(plan.has("enemy-"+enemyArt(type)+"-"+state),type+" / "+state);
    drawEnemyAccent(context,e,e,1);
    const marks=structuredClone(e.telegraph.volley);
    e.hp=2;
    assert.equal(chapterVolley(e,player).length,marks.length+1,"wounded champion must add one visible beat");
    player.x=190;
    for(let n=0;n<190 && e.telegraph;n++)updateEnemies(world,player,dt);
    assert.equal(e.aiState,"attack");
    assert.equal(world.enemyProjectiles.length,marks.length);
    for(const [index,shot] of world.enemyProjectiles.entries()) {
      assert.equal(shot.vx,marks[index].vx);
      assert.ok(Math.abs(shot.x-marks[index].x-dt*shot.vx)<.001);
      assert.ok(plan.has({thorn:"projectile-thorn",light:"projectile-lightning",orb:"fx-radial-orb",
        stone:"projectile-stone",shockwave:"fx-ground-shockwave",javelin:"projectile-javelin"}[shot.type]));
    }
    damageEnemy(e,40,"holy-light",world);
    assert.ok(e.dead);
  }
  let defeated=0;
  const {world,c,p,b,arena,game}=encounter(node,()=>defeated++);
  updateBlessings(p,world,0);
  world.playerPowers=p.powers;
  const bossPlan=new Set(art.planLevel(world));
  const assets=new AssetManager();
  for (const id of bossPlan) assets.cache.set(id,{meta:assets.metadata(id),image:{}});
  const renderer=new Renderer(canvas,assets);
  const phaseNames=new Set(), stageIntros=new Set();
  assert.equal(b.definition.name,node.guardian);
  assert.equal(world.biome,node.region);
  assert.ok(world.platforms.some(platform=>!platform.oneWay && platform.w===world.width));
  assert.equal(world.movers.length,4);
  for(const phase of b.definition.phases) {
    // Exercise every signature against a moving target at both edges.
    for(const id of phase.attacks) {
      const test=encounter(node);
      test.b.phase=phase;
      test.p.x=phase.index===1?1380:50;
      const attack=createAttackData(id,test.b,test.p,test.arena);
      if (!attack.beats) continue;
      signatures.add(id);
      test.b.currentAttack=attack;
      assert.ok(attack.tellDuration>=1.1 && attack.beats.length);
      assert.equal(telegraphShapes(attack,test.arena).length,attack.beats.length);
      const snapshot=structuredClone(attack.beats);
      test.p.x=745;
      beginActiveAttack(test.b,test.world,test.p,test.arena);
      test.b.state="ATTACK";
      let finished=false;
      for(let step=0;step<450 && !finished;step++) {
        updateBossHazards(test.world,test.p,dt);
        finished=updateActiveAttack(test.b,test.world,test.p,test.arena,dt).finished;
        if(step%30===0)drawGuardianArena(context,test.game,step*dt,view);
      }
      assert.ok(finished,id);
      assert.deepEqual(snapshot,attack.beats);
      assert.equal(attack.spawned,attack.beats.length);
    }
  }
  // Use actual movement, platforms and recharging light, with a large
  // health buffer so the test verifies openings independently of dodge skill.
  p.hearts=p.maxHearts=1000;
  const input={horizontal:()=>Math.abs(p.x-b.x)>245?Math.sign(b.x-p.x):0};
  let former="",gap=0;
  for(let i=0;i<30000 && !defeated;i++) {
    world.time+=dt;
    updateMovers(world,world.time,dt);
    updatePlayer(p,world,input,dt);
    c.update(world,p,dt);
    updateBlessings(p,world,dt);
    phaseNames.add(b.phase.name);
    if(b.transition>0)stageIntros.add(b.phase.name);
    assert.ok(bossPlan.has("enemy-"+b.type+"-"+b.animState));
    if(b.state!==former || i%72===0) {
      const frame=renderer.draw(game,.5);
      assert.deepEqual(frame.missingAssets,[],node.id+" / "+b.state);
      drawGuardianAura(context,b,world.time,b);
      drawGuardianArena(context,game,world.time,view);
      drawGuardianCurtain(context,game,world.time,view);
    }
    if(b.state==="VULNERABLE") {
      useHolyLight(p,world,c);
      gap=0;
    } else {
      if(b.state==="TELL") assert.ok(telegraphShapes(b.currentAttack,arena).length);
      assert.ok((gap+=dt)<14,node.id+" missing exposure");
    }
    former=b.state;
  }
  assert.equal(defeated,1,node.id+" never yielded");
  assert.equal(phaseNames.size,3);
  assert.equal(stageIntros.size,2);
  assert.equal(world.bossHazards.length,0);
  const check=encounter(node);
  check.p.onGround=true;check.p.groundId=check.arena.movers[0].id;
  check.c.update(check.world,check.p,dt);
  assert.ok(check.b.charged);
  check.c.setState("VULNERABLE",2);
  assert.equal(check.b.stateTime,2.8);
  check.c.damage(2);
  assert.equal(check.b.health,check.b.maxHealth-4);
  assert.equal(check.b.beacon,1);
  if(node.id==="mountains") {
    check.p.x=335;check.p.vy=-750;check.p.onGround=false;
    check.c.update(check.world,check.p,dt);assert.ok(check.p.vy < -1000);
  }
}
delete globalThis.document;
assert.equal(signatures.size,12);
assert.equal(enemies.size,36);
assert.ok(calls>10000);
console.log("Twelve three-phase guardians completed with real movement and Holy Light. Checked signature timing, arena beacons, updrafts and 36 regional enemy variants.");
