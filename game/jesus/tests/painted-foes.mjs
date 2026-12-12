import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {atlas, paintedPlan, preparePaintings, paintedRosterReady} from "../js/assets/painted.js";
import {AssetManager} from "../js/assets/asset-manager.js";
import {JOURNEY_NODES} from "../js/world/journey.js";
import {CHAPTER_ENEMIES} from "../js/enemies/chapter-enemies.js";
import {ENEMY_TYPES} from "../js/enemies/enemies.js";
import {drawFoe,enemyRow,drawCrown} from "../js/enemies/painted-foes.js";
import {CELL,BOUNDS} from "../js/enemies/foe-frames.js";
import {DODGE} from "../js/render/enemy-guide.js";

let failedSheet;
globalThis.Image=class {
  set src(url) {
    if(url.endsWith(failedSheet)) return this.onerror();
    const data=readFileSync(new URL(url));
    assert.equal(data.toString("ascii",8,12),"WEBP");
    if (url.includes("/foes-")) {
      assert.equal(data.toString("ascii",12,16),"VP8X");
      assert.ok(data[20]&16,"enemy sheet must have an alpha channel");
      this.naturalWidth=data.readUIntLE(24,3)+1;
      this.naturalHeight=data.readUIntLE(27,3)+1;
      assert.equal(this.naturalWidth,4*CELL);
      assert.equal(this.naturalHeight,6*CELL);
    } else this.naturalWidth=this.naturalHeight=1;
    queueMicrotask(()=>this.onload());
  }
};
let depth=0;
const source=[];
const c={
  save(){ depth++; }, restore(){assert.ok(--depth>=0);},
  scale(){},translate(){},rotate(){},
  drawImage(img,x,y,w,h,dx,dy,dw,dh){
    assert.ok(x>=0 && y>=0 && x+w<=img.naturalWidth && y+h<=img.naturalHeight);
    assert.ok([dx,dy,dw,dh].every(Number.isFinite));
    assert.ok(dw>0 && dh>0);
    source.push(x/CELL);
  },
};
const refs=new Set();
function check(type,lineage) {
  const enemy={...ENEMY_TYPES[type],type,lineage,facing:-1,vx:80};
  const [sheet,slot]=enemyRow(enemy);
  refs.add(sheet+"-"+slot);
  const poses=BOUNDS[sheet-1][slot];
  assert.equal(poses.length,4);
  for(const [w,h] of poses)assert.ok(w>=30&&h>=30&&w<=CELL-8&&h<=CELL-8);
  for(const [aiState,state,t] of [["idle","idle",0],["patrol","move",.14],["tell","attack",.29],
    ["attack","attack",.35],["hurt","hurt",.03],["dead","death",.15]]){
    Object.assign(enemy,{aiState,animTime:t,dead:aiState==="dead",fade:.36,telegraph:{progress:.6}});
    assert.ok(drawFoe(c,enemy,{x:20,y:30},state,t,false),type);
    if(aiState==="tell")assert.equal(source.at(-1),2);
    if(aiState==="attack")assert.equal(source.at(-1),3);
    assert.equal(depth,0);
  }
}
for(const {id:chapter} of JOURNEY_NODES) {
  const world={chapter};
  await preparePaintings(world);
  assert.ok(paintedPlan(world).every(atlas));
  assert.ok(paintedRosterReady(world));
  for(const foe of CHAPTER_ENEMIES[chapter]){
    assert.ok(DODGE[foe.pattern],foe.name);
    check(foe.type,foe);
  }
}
for(const type of Object.keys(ENEMY_TYPES))check(type);
assert.equal(refs.size,58);
assert.ok(drawCrown(c,30,30,.145));
assert.equal(depth,0);
await preparePaintings({chapter:"sea",guide:true});
assert.ok(!atlas("foes-6") && !atlas("foes-10") && atlas("foes-1") && atlas("guardians-1"));
const world={biome:"countryside",chapter:"city",enemyPool:["hound"]};
failedSheet="foes-3.webp";
await preparePaintings(world);
assert.equal(paintedRosterReady(world),false);
assert.equal(drawFoe(c,{lineage:CHAPTER_ENEMIES.city[1]},{},"idle",0),false);
const assets=new AssetManager();
assets._load=async id=>({id});
await assets.loadLevel(world);
assert.ok(assets.levelIDs.has("enemy-hound-idle"));
assert.ok(!assets.levelIDs.has("player.jesus.run"));
failedSheet=null;
await preparePaintings(world);
assert.ok(paintedRosterReady(world));
await assets.loadLevel(world);
assert.ok(!assets.levelIDs.has("enemy-hound-idle"));
await preparePaintings({chapter:"sea",bossArena:true});
assert.equal(paintedRosterReady({bossArena:true}),false);
assert.equal(atlas("foes-3"),null);
delete globalThis.Image;
console.log("Verified 58 painted enemy rows, all regional tactics and poses, atlas retirement, fallback and retry.");
