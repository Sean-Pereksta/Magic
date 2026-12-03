import assert from "node:assert/strict";
import { createPlayer } from "../js/physics.js";
import { AssetManager } from "../js/assets/asset-manager.js";
import { updateEnemies, updateCombatProjectiles, damageEnemy } from "../js/enemies/enemies.js";
import { SPECIALISTS, enemyArt, drawEnemyAccent } from "../js/enemies/specialists.js";
import { REGIONS, BIOME_ORDER, REGION_SPECIALISTS, regionalEnemy } from "../js/world/regions.js";

const dt = 1/120;
const art = { thorn:"projectile-thorn", stone:"projectile-stone", javelin:"projectile-javelin", light:"projectile-lightning", orb:"fx-radial-orb" };
const expected = { countryside:1, desert:3, city:2, mountains:2, ruins:1, storm:2 };
const manager = new AssetManager();
for (const biome of BIOME_ORDER) {
  const type = REGION_SPECIALISTS[biome], d = SPECIALISTS[type];
  const level = { ...REGIONS[biome], biome, layoutVersion:4, chunkCount:21 };
  const assets = manager.planLevel(level);
  for (const state of ["idle","move","attack","hurt","death"])
    assert.ok(assets.includes(`enemy-${enemyArt(type)}-${state}`), `${type} must load ${state}`);
  assert.notEqual(regionalEnemy(level,{index:2},{},0),type);
  assert.equal(regionalEnemy(level,{index:4},{},0),type);
  assert.equal(regionalEnemy(level,{index:17},{},0),type);
  assert.notEqual(regionalEnemy(level,{index:17},{guardian:true},0),type);
  assert.notEqual(regionalEnemy(level,{index:17},{},1),type);
  for (const layoutVersion of [1,2,3])
    assert.equal(regionalEnemy({...level,layoutVersion},{index:17},{},0),level.enemyPool[17%level.enemyPool.length]);

  const e = { id:type,type,x:200,y:468-d.h,w:d.w,h:d.h,patrol:1 };
  const p = createPlayer(400,406);
  const world = { enemies:[e], platforms:[{id:"floor",x:0,y:468,w:1500,h:80}] };
  for (let i=0;i<300 && !e.telegraph;i++) updateEnemies(world,p,dt);
  assert.equal(e.aiState,"tell");
  const committed = structuredClone(e.telegraph.volley);
  assert.equal(committed.length,expected[biome]);
  assert.equal(world.enemyProjectiles.length,0);
  let draws=0;
  const ctx = new Proxy({}, {get:()=> (...args)=>{assert.ok(args.every(Number.isFinite));draws++;}});
  drawEnemyAccent(ctx,e,e,1);
  assert.ok(draws>40, "draw the warning before releasing shots");
  const interrupted = structuredClone(world);
  damageEnemy(interrupted.enemies[0],10,"stomp",interrupted);
  for(let i=0;i<180;i++) updateEnemies(interrupted,p,dt);
  assert.equal(interrupted.enemyProjectiles.length,0,"interrupting the windup cancels the whole attack");

  p.x = 720;
  for(let i=0;i<180 && e.aiState==="tell";i++) updateEnemies(world,p,dt);
  assert.equal(world.enemyProjectiles.length,committed.length);
  for(const [i,s] of world.enemyProjectiles.entries()){
    assert.ok(assets.includes(art[s.type]), `${type} must load ${s.type}`);
    assert.equal(s.vx,committed[i].vx);
    assert.ok(Math.abs(s.x-committed[i].x-s.vx*dt)<.001,"moving after the warning must not redirect the volley");
  }
  if(biome==="ruins"){
    const orb=world.enemyProjectiles[0];
    const ticks=Math.ceil(orb.returnAfter/dt)+1;
    for(let i=0;i<ticks;i++) updateCombatProjectiles(world,p,dt);
    assert.ok(orb.active && orb.vx<0,"the echo must reverse on its return pass");
  }
}
console.log("Regional enemies passed progression, legacy selection, animation coverage, warning, interruption and trajectory checks.");
