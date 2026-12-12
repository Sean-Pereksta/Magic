import assert from 'node:assert/strict';
import { AssetManager, ASSET_CATALOG } from '../js/assets/asset-manager.js';
import { MIRACLES } from '../js/powers/miracles.js';
import { createPlayer, updateMovers } from '../js/physics.js';
import { createLevel, updateWorldStreaming } from '../js/world/generator.js';
import { JOURNEY_NODES } from '../js/world/journey.js';
import { ENDLESS_EVENTS } from '../js/world/endless-events.js';
import { Renderer } from '../js/render/renderer.js';
import { drawPortrait, destination } from '../js/render/vistas.js';
import { drawGift } from '../js/render/miracle-art.js';

let plates=0;
function context() {
  const methods = {
    depth:0, save(){this.depth++;},restore(){assert(this.depth>0);this.depth--;},
    createLinearGradient:()=>({addColorStop(){}}),createRadialGradient:()=>({addColorStop(){}}),
  };
  return new Proxy(methods,{get:(o,k)=>k in o?o[k]:(...args)=>{
    for(const n of args)if(typeof n==='number')assert(Number.isFinite(n),k+' requires finite coordinates');
  }});
}
function plate(){
  const c=context();
  plates++;
  return {width:960,height:540,getContext:()=>c};
}
globalThis.document={createElement:plate};
const canvas=plate(), assets=new AssetManager(), r=new Renderer(canvas,assets);
const player=createPlayer(),camera={x:0,y:0},game={settings:{graphics:'high'},camera,player};
for(const [id,m] of Object.entries(MIRACLES)){
  assert(drawGift(canvas.getContext(),{type:id,x:10,y:20,w:28,h:28},3),id);
  player.miracles??={};player.miracles[id]=m.charges??m.seconds;
}
assert(!drawGift(canvas.getContext(),{type:'scroll'},0));
for(const node of JOURNEY_NODES) {
  const chapter=node.id,world=game.world=createLevel({chapter,seed:77});
  drawPortrait(canvas.getContext(),chapter,180,180);
  const pos=x=>destination({x,y:80,w:960,h:540},world);
  assert(pos(world.width-960).size>pos(0).size,chapter+' landmark approaches');
  assets.cache.clear();
  for(const id of assets.planLevel(world))assets.cache.set(id,{image:{},meta:ASSET_CATALOG[id]});
  for(const section of [world.chunkPlan[0],world.chunkPlan.find(s=>s.signature),world.chunkPlan.at(-1)]){
    assert(section);
    camera.x=section.x;
    player.x=section.x+110;
    updateWorldStreaming(world,player.x,camera.x);
    updateMovers(world,1,.01);
    world.lightBridges=[{x:player.x,y:500,w:128,kind:'seaMiracle',life:1}];
    world.bolt={x:player.x,y:270,life:.25};
    world.embers=[{x:player.x,y:300,life:.3}];
    for(const [graphics,expected] of [['high',1],['low',.45],['medium',.7]]){
      game.settings={graphics,reducedMotion:graphics==='low'};
      const prev=plates;
      const state=r.draw(game,.9);
      assert.equal(state.quality,expected);
      assert.deepEqual(state.missingAssets,[],chapter+' assets');
      assert.equal(r.ctx.depth,0);
      assert.equal(r.vista.id,chapter);
      if(graphics!=='high')assert.equal(plates,prev,'Re-use terrain and landscape canvases while changing quality');
    }
  }
}
assert(r.terrainCache.size<=12);
const world=game.world;
world.mode='endless';
world.endingBoss=null;
world.nextChapter='sea';
const last=world.chunkPlan.at(-1);
const x=last.x+1000;
camera.x=x;camera.y=0;
world.hazards=[
  {x,y:-300,w:140,h:810,waterfall:true,active:true,type:'wind',updraft:-300},
  {x:x+280,y:-210,w:105,h:920,creature:true,active:true,type:'chase',floorY:468},
];
for(const eventId of Object.keys(ENDLESS_EVENTS)){
  last.eventId=eventId;
  assert.deepEqual(r.draw(game).missingAssets,[]);
  assert.equal(r.ctx.depth,0);
}
assert(r.transition);
const before=plates;
assets.revision++;
r.draw(game);
assert.equal(plates,before,'Prefetch leaves terrain and region blend intact');
delete globalThis.document;
console.log('Twelve illustrated vistas, route landmarks, three quality settings, 22 gift symbols and bounded canvas reuse passed.');
