import test from 'node:test';
import assert from 'node:assert/strict';
import * as T from '../three.module.js';
import {createArmies} from '../foundry.js';
import {createRegalia,describeRegalia} from '../regalia.js';
import {EVOLUTIONS} from '../evolutions.js';
import {COMBOS} from '../combos.js';

const ids=COMBOS.map(c=>c.id);
test('all 64 paths have their own labeled enamel independent of Forge tier',()=>{
  for(const [type,{a,b}] of Object.entries(EVOLUTIONS)){
    const troop={type,forgeTier:3,lvl:1};
    assert.equal(describeRegalia(troop).path,null);
    assert.equal(describeRegalia({...troop,lvl:2}).path,'a');
    for(const path of [a,b]){
      const view=describeRegalia({...troop,battleRank:3,evolution:path.id});
      assert.equal(view.rank,3);
      assert.equal(view.name,path.name);
      assert.equal(view.signature,path.signature);
      assert.match(view.accent,/^#[a-f0-9]{6}$/i);
      assert.notEqual(view.accent,'#f6d193',path.signature);
    }
    assert.notEqual(describeRegalia({...troop,lvl:2,evolution:'a'}).accent,
      describeRegalia({...troop,lvl:2,evolution:'b'}).accent,type);
  }
});

test('each enhancement supplies a distinct engraved seal only to its own members, including recruits',()=>{
  const indices=new Set();
  for(const type of Object.keys(EVOLUTIONS)){
    const unit=Object.freeze({type,battleRank:1,comboEnhancements:Object.freeze([...ids,...ids,'unknown'])});
    const view=describeRegalia(unit);
    assert.deepEqual(view.combos.map(c=>c.name),COMBOS.filter(c=>c.units.includes(type)).map(c=>c.name));
    assert.equal(view.path,null);
    for(const gem of view.combos)indices.add(gem.index);
    assert.deepEqual(describeRegalia({...unit,illusion:true}).combos,[]);
  }
  assert.equal(indices.size,COMBOS.length);
});

test('rank changes grow and clear equipment in bounded batches, without stale poses',()=>{
  const scene=new T.Scene(),place=new T.Object3D(),regalia=createRegalia(T,scene);
  const unit={type:'storm',forgeTier:3,battleRank:1};
  regalia.begin(0,false);regalia.draw(unit,place);regalia.flush();
  assert.equal(scene.children.length,0);
  regalia.begin(1,false);
  for(let i=0;i<48;i++){
    place.position.x=i;
    regalia.draw({...unit,battleRank:i%2?3:2,comboEnhancements:ids},place);
  }
  regalia.flush();
  assert.equal(scene.children.length,3);
  assert.deepEqual(scene.children.map(m=>m.count).sort((a,b)=>a-b),[48,96,144]);
  for(const m of scene.children){
    assert.ok(m.instanceColor.array.every(Number.isFinite));
    assert.ok(m.instanceMatrix.array.every(Number.isFinite));
    assert.ok(m.instanceMatrix.array[16*(m.count-1)+12]>45);
  }
  const engraving=scene.children.find(m=>m.geometry.hasAttribute('engraving')).geometry.getAttribute('engraving');
  assert.equal(engraving.getX(0),engraving.getX(141));
  assert.notEqual(engraving.getX(0),engraving.getX(1));
  regalia.begin(2,false);
  regalia.draw({...unit,lvl:3,comboEnhancements:ids},place,{death:1});regalia.flush();
  assert.ok(scene.children.every(m=>!m.visible&&!m.count));
  regalia.dispose();assert.equal(scene.children.length,0);
});

test('equipment follows the animated torso on flyers and fallen units',()=>{
  const scene=new T.Scene(),place=new T.Object3D(),regalia=createRegalia(T,scene);
  const army=createArmies(new T.Scene(),{carrion:{faction:'Helions'}});
  const unit={type:'carrion',battleRank:3,evolution:'a',comboEnhancements:ids};
  let attachment;
  for(const t of [0,.5,1]){
    regalia.begin(t,false);
    place.position.set(t*4,-t*.15,0);place.rotation.set(-t*.2,t*2,t*.4);
    place.scale.setScalar(1-t*.25);
    const pose={time:t,phase:.2,attack:t,move:.6,cast:0,hit:0,death:t*.75,reduce:false};
    pose.torso=army.draw('carrion',3,pose,place,new T.Color(0xffffff));
    regalia.draw(unit,place,pose);regalia.flush();army.flush();
    const first=new T.Matrix4();
    scene.children.find(m=>!m.geometry.hasAttribute('engraving')).getMatrixAt(0,first);
    const local=new T.Matrix4().multiplyMatrices(place.matrix,pose.torso).invert().multiply(first);
    if(!attachment)attachment=local;
    assert.ok(local.elements.every((v,i)=>Math.abs(v-attachment.elements[i])<1e-5));
  }
  army.dispose();regalia.dispose();
});

test('reduced motion keeps pigments and seals still through attacks',()=>{
  const scene=new T.Scene(),place=new T.Object3D(),regalia=createRegalia(T,scene);
  function snapshot(time,reduce,attack){
    regalia.begin(time,reduce);
    regalia.draw({type:'storm',lvl:2,comboEnhancements:ids},place,{attack});
    regalia.flush();
    return scene.children.map(m=>[...m.instanceColor.array,...m.instanceMatrix.array,
      ...(m.geometry.getAttribute('engraving')?.array||[])]);
  }
  assert.deepEqual(snapshot(0,true,0),snapshot(3,true,.5));
  assert.notDeepEqual(snapshot(0,false,0),snapshot(3,false,.5));
  regalia.dispose();
});
