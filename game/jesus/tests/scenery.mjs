import assert from "node:assert/strict";
import { createLevel, updateWorldStreaming, BIOME_ORDER } from "../js/world/generator.js";
import { ASSET_CATALOG } from "../js/assets/catalog.js";
import { Renderer } from "../js/render/renderer.js";

// Measure the actual transformed, alpha-trimmed artwork corners, including
// mirroring and each extreme of the vegetation animation.
let tx,ty,sx,shear,corners;
const ctx = {
  save(){},restore(){},beginPath(){},ellipse(){},fill(){},
  translate(x,y){tx=x;ty=y;shear=0;},scale(x){sx=x;},
  transform(a,b,c){shear=c;},
  drawImage(image,u,v,sw,sh,x,y,w,h){
    corners=[x,x+w].flatMap(px=>[y,y+h].map(py=>[tx+sx*(px+shear*py),ty+py]));
  },
};
const renderer=new Renderer({getContext:()=>ctx},{get:id=>({image:{},meta:ASSET_CATALOG[id]})});
let total=0;
for(const biome of BIOME_ORDER)for(const seed of [9271,13,97,234,1987,7241]){
  const world=createLevel({biome,seed,difficulty:5});
  const original=structuredClone(world.scenery);
  const kinds=new Set();
  for(let i=0;i<world.chunkCount;i++){
    updateWorldStreaming(world,i*world.chunkWidth);
    const chunk=world.chunks.find(c=>c.index===i);
    for(const item of [...chunk.scenery,...chunk.props.filter(e=>e.artFrame&&!e.switchId)]){
      const deck=chunk.platforms.find(p=>p.id===item.groundId);
      assert.ok(deck && ["ground","platform"].includes(deck.kind) && !deck.temporary);
      assert.equal(item.y,deck.y);
      kinds.add(item.artFrame);
      for(const peak of [-1,1]){
        corners=null;
        renderer._decoration(item,biome,(peak*Math.PI/2-(item.phase??item.x))/1.7,true);
        assert.ok(corners,biome+" missing "+item.artFrame);
        for(const [x] of corners)assert.ok(x>=deck.x+8 && x<=deck.x+deck.w-8,item.id+" overhang");
        const bottom=Math.max(...corners.map(c=>c[1]));
        assert.ok(bottom>=deck.y-8 && bottom<=deck.y,item.id+" contact");
      }
      total++;
    }
  }
  assert.ok(kinds.size>=5,biome+" scenery variety");
  world.time=37.51;
  updateWorldStreaming(world,0);
  assert.deepEqual(world.scenery,original,"Streaming must restore the same landscape");
}
console.log("Checked "+total+" grounded decorations across all biomes.");
