// The rigid skeletons must keep working without a browser, canvas or GPU.
// This catches malformed poses before they contaminate the shared GPU batch.
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {HEROES} from '../game/moba-mania/data.mjs';
import {makeModel,animateModel} from '../game/moba-mania/models3d.mjs';

const base={id:4,team:0,hp:100,alive:true,level:18,talents:{18:'evolution'},status:{}};
const game=Object.freeze({time:1.2});
const action={startedAt:1,impactAt:1,duration:.4};
const geometries=new Set();

function pose(root,unit,t=game.time,clock=game){
  const before=structuredClone(unit);
  const facing=root.rotation.y=.49;
  root.position.set(12,0,7);
  animateModel(root,unit,t,clock);
  root.updateMatrixWorld(true);
  assert.deepEqual(unit,before,'rendering must not write to the simulation');
  assert.equal(root.rotation.y,facing,'renderer owns turn smoothing');
  assert.deepEqual(root.position.toArray(),[12,0,7]);
  const fingerprint=[];
  root.traverseVisible(node=>{
    if(!node.isMesh)return;
    assert.ok(node.matrixWorld.elements.every(Number.isFinite));
    assert.ok(node.matrixWorld.determinant()>0,'instanced geometry supports positive scales only');
    geometries.add(node.geometry);
    fingerprint.push(node.material.color.getHex(),node.matrixWorld.elements.slice(12,15).map(Math.round).join(','));
  });
  assert.ok(fingerprint.length>=4);
  return fingerprint.join('/');
}

test('all hero sculptures have independent casts, a moving gait and death reaction',()=>{
  const models=new Set();
  for(const h of Object.values(HEROES)){
    const u={...base,kind:'hero',heroId:h.id};
    const root=makeModel(u);
    const neutral=pose(root,u);
    models.add(neutral);
    const spells=h.abilities.map(a=>pose(root,{...u,visualAction:{...action,kind:'cast',abilityId:a.id}}));
    assert.equal(new Set([...spells,neutral]).size,5,h.name);
    assert.notEqual(pose(root,{...u,moving:true},2,{time:2}),neutral);
    assert.notEqual(pose(root,{...u,alive:false,visualDeath:{at:1}}),neutral);
    assert.notEqual(pose(root,{...u,visualAction:{...action,kind:'attack'}}),neutral);
  }
  assert.equal(models.size,Object.keys(HEROES).length);
});

test('camps, lane regiments, summons, goblin jobs and river bosses have distinct rigs',()=>{
  const groups=[
    ['wolf','golem','treant','boar','imp','lizard','spider','raptor','troll'].map(subtype=>({kind:'camp',subtype,leader:true,team:-1})),
    ['maw','colossus','skybreaker'].map(subtype=>({kind:'beast',subtype,scale:1.35,team:-1})),
    ['spirit','bear','wolf','treant','mine','sentry','prism-pylon'].map(subtype=>({kind:'summon',subtype})),
    ['scrapper','brute','slinger','shield','shaman','drummer'].map(goblinRole=>({kind:'summon',subtype:'goblin',goblinRole})),
    [{kind:'archer'},{kind:'footman'},...['shield','standard','elite','siege','mage'].map(regiment=>({kind:['mage','siege'].includes(regiment)?'archer':'footman',regiment}))]
  ];
  for(const units of groups){
    const variants=new Set();
    for(const info of units){
      const unit={...base,...info},root=makeModel(unit);
      variants.add(pose(root,unit));
      pose(root,{...unit,moving:true,visualAction:{...action,impactAt:1.3,kind:'pounce'}},1.4,{time:1.4});
      pose(root,{...unit,alive:false,visualDeath:{at:1}});
    }
    assert.equal(variants.size,units.length);
  }
  assert.ok(geometries.size<=10,'keep geometries shared for low draw-call counts');
});

test('independent silhouettes survive coarse projection from front, side and back',()=>{
  // Project visible meshes at half a texel per world unit without color,
  // using the same inclination as the battlefield. Each bit is a footprint
  // of a visible part. This catches accidental palette-only duplicates.
  const slope=.78,forward=Math.sqrt(1-slope*slope);
  for(const angle of [0,Math.PI/2,Math.PI]){
    const silhouettes=new Map();
    for(const heroId of Object.keys(HEROES)){
      const u={...base,heroId,kind:'hero'};
      const model=makeModel(u);
      animateModel(model,u,1,game);
      model.rotation.y=angle;
      model.updateMatrixWorld(true);
      const pixels=new Set();
      let parts=0;
      model.traverseVisible(node=>{
        if(!node.isMesh)return;
        parts++;
        const m=node.matrixWorld.elements;
        const positions=node.geometry.attributes.position;
        for(let j=0;j<positions.count;j++){
          const x=positions.getX(j),y=positions.getY(j),z=positions.getZ(j);
          const side=m[0]*x+m[4]*y+m[8]*z+m[12];
          const up=m[1]*x+m[5]*y+m[9]*z+m[13];
          const depth=m[2]*x+m[6]*y+m[10]*z+m[14];
          const col=Math.round(side*.5),row=Math.round((up*forward-depth*slope)*.5);
          pixels.add(row*256+col);
        }
      });
      const key=Array.from(pixels).sort((a,b)=>a-b).join('.');
      assert.ok(!silhouettes.has(key),heroId+' duplicates '+silhouettes.get(key));
      assert.ok(parts<175,heroId+' exceeds the per-hero part budget');
      silhouettes.set(key,heroId);
    }
  }
});
