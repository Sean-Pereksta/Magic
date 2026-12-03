import assert from 'node:assert/strict';
import { AssetManager } from '../js/assets/asset-manager.js';
import { createPlayer, hazardHitsPlayer, syncHazards, updateWorldEnvironment } from '../js/physics.js';
import { TRIAL_TYPES, trialHazard, trialBody } from '../js/world/trial-hazards.js';
import { drawTrialHazard } from '../js/render/trial-hazards.js';

const hazards=TRIAL_TYPES.map(type=>trialHazard(type,3300,468));
const assets=new AssetManager().planLevel({biome:'countryside',hazards});
assert.ok(!assets.some(id=>TRIAL_TYPES.includes(id)), 'procedural traps need no remote files');

let depth=0, marks=0;
const ctx={save(){depth++;},restore(){depth--;}};
for(const name of ['fillRect','beginPath','arc','fill','moveTo','lineTo','closePath','strokeRect',
  'setLineDash','rotate','translate','scale','bezierCurveTo','quadraticCurveTo']){
  ctx[name]=(...args)=>{
    assert.ok(args.flat().every(Number.isFinite),name+' received nonfinite coordinates');
    if(name==='fill'||name==='fillRect')marks++;
  };
}
for(const h of hazards){
  const world={hazards:[h]};
  for(const time of [.6,1.15,1.73,2.16,3.5]){
    syncHazards(world,time);
    const before=marks;
    drawTrialHazard(ctx,h,time);
    assert.equal(depth,0);assert.ok(marks>before);
    assert.equal(h.active,time>=1&&time<2.35);
    assert.equal(h.warning,time<1);
    assert.equal(hazardHitsPlayer(h,{...h}),h.active,h.type);
    const copy=trialHazard(h.type,3300,468);
    syncHazards({hazards:[copy]},time);
    assert.deepEqual(copy.body,h.body,'reloading the lane restores the same collision');
  }
  for(let i=0;i<=200;i++){
    const t=i/200,b=trialBody(h,t),rev=trialBody({...h,reverse:true},t);
    assert.ok(b.x>=h.x&&b.x+b.w<=h.x+h.w+.0001&&b.y>=h.y&&b.y+b.h<=468.0001,h.type);
    assert.ok(Math.abs(b.x+rev.x+b.w-2*h.x-h.w)<.0001);
    const live={...h,active:true,body:b};
    assert.ok(hazardHitsPlayer(live,{x:b.x+b.w/2,y:b.y+b.h/2,w:1,h:1}));
    assert.ok(!hazardHitsPlayer(live,{x:h.x-40,y:h.y,w:34,h:170}));
    if(b.round)assert.ok(!hazardHitsPlayer(live,{x:b.x,y:b.y,w:1,h:1}));
    if(h.type==='skyRibbon')assert.ok(!hazardHitsPlayer(live,createPlayer(h.x,406)));
  }
  syncHazards(world,1.6);
  const player=createPlayer(h.body.x,h.body.y);
  updateWorldEnvironment(world,player,1/120,.85);
  assert.equal(player.hearts,4,'warning is harmless');
  updateWorldEnvironment(world,player,1/120,1.6);
  assert.equal(player.hearts,3,'active contact damages');
}
console.log('Trial hazards passed warning, drawing, damage, clearance, mirroring, asset and reload checks.');
