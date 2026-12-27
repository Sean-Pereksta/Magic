import test from 'node:test';
import assert from 'node:assert/strict';
import * as T from '../three.module.js';
import {createArmies} from '../foundry.js';
import {buildArena} from '../arena.js';
import {createVolley} from '../volley.js';
import {createBattleEffects} from '../effects.js';
import {FACTION_TROOPS} from '../decks.js';

const troops=Object.fromEntries(Object.entries(FACTION_TROOPS).flatMap(([faction,keys])=>keys.map(key=>[key,{faction}])));
const keys=Object.keys(troops);
test('all 123 textured miniature variants accept repeated poses without corrupting another instance',()=>{
  const scene=new T.Scene(),placement=new T.Object3D(),white=new T.Color(0xffffff);
  assert.equal(keys.length,41);
  for(const key of keys)for(const tier of [1,2,3]){
    const army=createArmies(scene,troops);
    for(let index=0;index<4;index++){
      placement.position.x=index*2;
      army.draw(key,tier,{time:.3,phase:1,attack:index===1?.5:0,move:index===0?1:0,
        hit:index===2?.5:0,death:index===3?.7:0,cast:0,reduce:index===3},placement,white);
    }
    army.flush();
    assert.ok(scene.children.length>1,key);
    for(const part of scene.children){
      assert.equal(part.count,4);
      assert.ok(part.material.normalMap&&part.material.map&&part.material.roughnessMap);
      assert.ok(part.instanceMatrix.array.every(Number.isFinite),key);
      for(const attr of Object.values(part.geometry.attributes))assert.ok(attr.array.every(Number.isFinite),key);
      assert.ok(part.instanceMatrix.array[60]>part.instanceMatrix.array[12]+4,key);
    }
    army.dispose();assert.equal(scene.children.length,0);
  }
});

test('arena batches all orientations and themes into a bounded number of meshes',()=>{
  for(const [w,h] of [[8,16],[16,8],[12,24],[24,12]]){
    for(const theme of ['contested-forge','iron-frontier','blight-wastes','crystal-sanctum']){
      const arena=buildArena(T,w,h,theme,w<h);
      arena.update(0,true);arena.update(1.2,false);
      let meshes=0;
      arena.root.traverse(node=>{
        if(node.isMesh)meshes++;
        if(node.instanceMatrix)assert.ok(node.instanceMatrix.array.every(Number.isFinite));
      });
      assert.ok(meshes>0&&meshes<=12);
      arena.dispose();
    }
  }
});

test('battle events project on the rotated board and disappear when disabled or expired',()=>{
  let clock=0;
  const scene=new T.Scene(),volley=createVolley(T,scene),effects=createBattleEffects({now:()=>clock});
  const point=(x,y,height=0)=>new T.Vector3(16-(y+2)/68,height,(x+2)/68);
  for(const unitType of keys){
    for(const kind of ['attack','ability']){
      effects.clear();
      effects.event(Object.freeze({type:'combat',kind,unitType,x:1,y:3,targetX:3,targetY:7,rank:3,radius:1}));
      for(clock of [0,40,90,200,320,2000]){
        effects.step(clock,false);
        volley.update(effects.visibleEffects(clock),clock,effects.settings,effects.quality,point);
        const batch=scene.children.find(mesh=>mesh.isMesh);
        assert.ok(batch.geometry.instanceCount<=4096);
        if(clock===2000)assert.equal(batch.geometry.instanceCount,0,unitType);
        for(const name of ['origin','tip','tint','style']){
          const attr=batch.geometry.attributes[name];
          assert.ok(attr.array.subarray(0,batch.geometry.instanceCount*4).every(Number.isFinite),unitType);
        }
      }
      clock=0;
    }
  }
  effects.event({type:'combat',kind:'storm',x:1,y:1,targetX:2,targetY:2});
  volley.update(effects.visibleEffects(0),0,{intensity:'off'},'low',point);
  assert.equal(scene.children.find(mesh=>mesh.isMesh).visible,false);
  volley.dispose();effects.destroy();assert.equal(scene.children.length,0);
});
