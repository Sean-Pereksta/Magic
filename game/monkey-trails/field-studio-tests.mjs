import test from 'node:test';
import assert from 'node:assert/strict';
import * as C from './core.mjs';
import {lineup,studioSelect,studioView,initialStudio} from './field-studio.mjs';
import {existsSync} from 'node:fs';
import {formTexture} from './paint.mjs';

test('all 123 species have a separate cell for each of ten poses in all four forms',()=>{
 const ids=Object.keys(C.SPECIES);
 assert.equal(ids.length,123);
 const seen=new Set(),assets=new Set();
 for(const id of ids){
  const number=String(1+Math.floor((C.SPECIES[id].number-1)/9)).padStart(2,'0');
  for(const [stage,form] of ['ready','awaken','elder','ascend'].entries()){
   for(const pose of ['ready','stride','strike','cast','react','ride','away','travel','front','approach']){
    const expected=(pose==='ready'?form:stage?form+'-'+pose:pose)+number;
    const t=formTexture(id,stage,pose);
    assert.equal(t?.key,expected,id+' · '+pose+' · '+form);
    const [x,y,w,h]=t.box;
    assert.ok(x>=0&&y>=0&&w>0&&h>0&&x+w<=t.width&&y+h<=t.height,id+' · '+expected);
    const key=t.key+':'+t.box.join(',');
    assert.ok(!seen.has(key),key);
    seen.add(key);
    assets.add(t.key);
   }
  }
 }
 assert.equal(seen.size,4920);
 assert.equal(assets.size,560);
 for(const asset of assets)assert.ok(existsSync(new URL('./paint/'+asset+'.webp',import.meta.url)),asset);
});

test('every legal branch in the gallery satisfies actual evolution rules without spending anything',()=>{
 const s=C.newSave('Gallery','capuchin','practice',44),before=JSON.stringify(s);
 for(const id of Object.keys(C.SPECIES)){
  const first=lineup(id);
  for(const step1 of first[1].choices){
   for(const step2 of lineup(id,{step1})[2].choices){
    for(const step3 of lineup(id,{step1,step2})[3].choices){
     const branch=lineup(id,{step1,step2,step3});
     for(const [i,row] of branch.entries()){
       assert.equal(row.unit.stage,i);
       assert.equal(row.level,[1,3,6,10][i]);
       assert.ok(C.unlocked(row.unit).length>=3);
       for(const stat of Object.values(C.stats(row.unit)))assert.ok(Number.isFinite(stat),id);
       if(i===0)continue;
       const expected=C.evolutionCost({collection:{preview:branch[i-1].unit}},row.choice,'preview');
       assert.deepEqual(row.unit.types,expected.types);
       assert.deepEqual(row.cost,expected.cost);
     }
     assert.equal(branch[3].unit.mastery,step3);
    }
   }
  }
  const preview=studioSelect(s,initialStudio(s,id),'stage',3);
  assert.match(studioView(s,preview),/Preview only/);
 }
 assert.equal(JSON.stringify(s),before);
});

test('each playable species can train, evolve three times and reach the real level cap',()=>{
 for(const [id,spec] of Object.entries(C.SPECIES)){
   const s=C.newSave('Explorer','capuchin','practice',47),p=s.run.monkey;
   p.species=id;p.types=[...spec.types];p.learned=[];p.training=1e6;
   p.loadout=C.unlocked(p).slice(0,4);
   p.hp=C.stats(p).hp;p.highestForm={stage:0,types:[...p.types]};
   s.run.fruit=1e6;s.run.items.starOre=999;s.run.items.crownCore=999;
   for(const elem of Object.keys(C.ELEMENTS))s.run.essence[elem]=500;
   const plan=lineup(id);
   for(let level=2;level<=C.CONFIG.maxLevel;level++){
     C.train(s,p.id);
     assert.equal(p.level,level,id);
     const row=plan.find(x=>x.level===level);
     if(row){
       const check=C.evolutionPreview(s,row.choice,p.id);
       assert.ok(check,id+' at '+level);
       C.evolve(s,row.choice,p.id);
       assert.equal(C.formName(p),check.name,id);
       assert.equal(p.stage,row.unit.stage,id);
       assert.deepEqual(p.types,row.unit.types,id);
       assert.deepEqual(C.stats(p),check.stats,id);
     }
   }
   assert.equal(p.stage,3,id);assert.ok(p.types.includes(p.mastery));
   assert.equal(p.highestForm.stage,3);
   assert.throws(()=>C.train(s,p.id));
 }
});
