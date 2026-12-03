import assert from 'node:assert/strict';
import {footing} from '../js/render/footing.js';
import {Camera} from '../js/camera.js';

const floor={x:1100,y:410,w:90,oneWay:true};
const world={width:5000,platforms:[floor,{...floor,y:510}],movers:[]};
assert.equal(footing(world,1099,350),null);
assert.equal(footing(world,1104,350).radius,4);
assert.equal(footing(world,1140,350).y,410);
assert.equal(footing(world,1140,430).y,510);
for(const flag of [{dead:true},{open:true},{hidden:true},{solid:false}])
  assert.equal(footing({platforms:[{...floor,...flag}]},1140,350),null);
const mover={...floor,x:1200,prevX:1100,y:430,prevY:410};
assert.equal(footing({movers:[mover]},1170,350,.5).y,420);
assert.equal(footing({movers:[mover]},1170,350,1),null);
const slope={...floor,kind:'slope',rise:45,slopeDirection:'up'};
assert.ok(footing({platforms:[slope]},1145,350).angle<0);

const player={x:1000,y:348,w:34,h:62,vx:0,vy:0,onGround:true,facing:1};
function lead() {
  const camera=new Camera();
  camera.reset(player,world);
  for(let i=0;i<120;i++) camera.update(player,1/60,world);
  return camera.look;
}
assert.ok(lead()>90);
player.facing=-1;
assert.equal(lead(),0);
world.hazards=[{x:800,w:80}];
assert.ok(lead() < -90);
console.log('Precision camera and platform contact checks passed.');
