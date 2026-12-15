import test from 'node:test';
import assert from 'node:assert/strict';
import * as T from './three.module.js';
import { HuntBoard } from './renderer.mjs';
import { generateWorld } from './worlds.mjs';
import { createSight } from './sight.mjs';
import { ModelBatch } from './models.mjs';
import { ENEMIES, TOWERS } from './battlefield.mjs';

// Exercise the real transforms without requiring a GPU on an offline host.
function sample(mapId) {
  const board=Object.create(HuntBoard.prototype);
  const map=generateWorld(mapId,'lens-test');
  const {x,y}=map.playerSpawns[0];
  const player={x,y,id:'local',hp:62,maxHp:62};
  const state={mapId,players:[player],pickups:[],projectiles:[],structures:[],allies:[],enemies:[],time:700,tick:14};
  Object.assign(board,{map,camera:{x,y,rotation:0,follow:true,zoom:1},lens:new T.OrthographicCamera(-1,1,1,-1,.1,300),
    previous:new Map(),facings:new Map(),fallen:[],effects:[],prints:[],received:620,duration:50,lastFrame:0});
  board.rotate(0);
  board.push(state,[],player.id);
  return board;
}

test('all four camera angles keep movement and ground picking aligned with the WebGL lens',()=>{
  const board=sample('grand-mill');
  const {x,y}=board.camera;
  for(const [width,height] of [[390,844],[1280,720],[844,390]]){
    Object.assign(board,{width,height});
    for(const zoom of [.55,1,2.3]) for(let turn=0;turn<4;turn++){
      board.camera.zoom=zoom;
      board.rotate(1);
      board.setCamera(performance.now(),{});
      board.lens.updateMatrixWorld();
      for(const [u,v] of [[x,y],[x-4.85,y+6],[x+3.8,y-5.4]]) {
        const actual=new T.Vector3(u,0,v).project(board.lens);
        const position=board.coordinates((1+actual.x)*width/2,(1-actual.y)*height/2);
        assert.ok(Math.hypot(position.x-u,position.y-v)<1e-6);
      }
      const [right,down]=board.toWorld(1,-1);
      const [sx,sy]=board.project(x+right,y+down);
      assert.ok(sx>width/2 && Math.abs(sy-height/2)<1e-6);
    }
  }
});

test('masked battle, queueing and placement produce finite model matrices on every theme',()=>{
  for(const id of ['grand-mill','pantry-224','manor-128','winter-192','underground']){
    const board=sample(id);
    const {x,y}=board.camera;
    const models=new ModelBatch(new T.Scene());
    board.render={models,land:{lamps:[]},illuminate(){}};
    board.width=1100;board.height=760;
    const entities=(types,kind)=>types.map((type,i)=>({
      x:x+(i%6)-3,y:y+Math.floor(i/6)-2,type,id:kind+i,hp:8,maxHp:12,readyAt:0,facing:.8,
    }));
    board.state.enemies=entities(Object.keys(ENEMIES),'enemy-');
    board.state.structures=entities(Object.keys(TOWERS),'building-');
    board.state.allies=entities(['rabbit','flea'],'ally-');
    const concealed={x:0,y:0,type:'rat',id:'unseen'};
    board.state.enemies.push(concealed);
    createSight(board.map).show(board.state);
    board.setCamera(performance.now(),{});
    for (const low of [false,true]){
      board.populate(800,low,low,{x,y,type:'wall',available:!low});
      assert.equal(board.labels.some(({e})=>e===concealed),false);
      assert.ok(board.labels.some(({category})=>category==='enemy'));
      for(const child of models.scene.children) if(child.isInstancedMesh){
        assert.ok(child.instanceMatrix.array.subarray(0,child.count*16).every(Number.isFinite));
        assert.ok(child.instanceColor.array.subarray(0,child.count*3).every(Number.isFinite));
      }
    }
    models.dispose();
  }
});
