import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { preparePaintings,atlas } from '../js/assets/painted.js';
import { JOURNEY_NODES } from '../js/world/journey.js';
import { drawTrialHazard } from '../js/render/trial-hazards.js';
import { TRIAL_TYPES,trialHazard,trialBody } from '../js/world/trial-hazards.js';
import {
  drawGateArt,drawSealArt,drawWaterDrop,drawPlatform,dressSurface,drawVehicle,
  drawPool,drawWaterfall,drawPursuer,drawVine,drawSpring,drawSupports,
} from '../js/render/journey-terrain.js';

// Exercise the real loader. Read canvas dimensions from the WebP VP8X
// header so a repacked sheet cannot silently crop a running pose or hazard.
globalThis.Image=class {
  set src(src) {
    if(!/terrain-\d+\.webp$/.test(src))return this.onerror();
    const data=readFileSync(new URL(src));
    assert.equal(data.toString('ascii',8,16),'WEBPVP8X');
    assert.ok(data[20]&16,'transparent foreground atlas');
    this.naturalWidth=data.readUIntLE(24,3)+1;
    this.naturalHeight=data.readUIntLE(27,3)+1;
    this.onload();
  }
};
await preparePaintings({chapter:'sea'});
delete globalThis.Image;
for(let i=1;i<=3;i++)assert.ok(atlas('terrain-'+i));
let depth=0;
const draws=[];
const ctx=new Proxy({
  globalAlpha:1,
  save(){depth++;},restore(){assert.ok(--depth>=0);},
  createLinearGradient:()=>({addColorStop(){}}),
  createRadialGradient:()=>({addColorStop(){}}),
  drawImage(image,x,y,w,h,dx,dy,dw,dh){
    assert.ok(x>=0&&y>=0&&w>0&&h>0&&x+w<=image.naturalWidth&&y+h<=image.naturalHeight);
    assert.ok(Number.isFinite(dx+dy+dw+dh)&&dw>0&&dh>0);
    draws.push({source:[x,y,w,h].join(','),dx,dy,dw,dh});
  }
},{get:(o,k)=>o[k]??((...args)=>{
  for(const n of args)if(typeof n==='number')assert.ok(Number.isFinite(n),k);
})});

const view={x:0,y:0,w:960,h:540};
const ledge={x:80,y:176,w:104,h:28,oneWay:true,kind:'platform'};
const bank={x:0,y:468,w:530,h:532,oneWay:false,kind:'ground'};
const styles=new Set();
for(const {id} of JOURNEY_NODES){
  assert.ok(drawPlatform(ctx,ledge,id));
  const {source,dx,dy,dw,dh}=draws.at(-1);
  styles.add(source);
  assert.equal(dx,ledge.x);
  assert.equal(dw,ledge.w);
  assert.ok(dy<=ledge.y&&dy+dh>ledge.y);
  assert.equal(drawPlatform(ctx,bank,id),false);
  drawSupports(ctx,{chapter:id,platforms:[ledge]},view);
  dressSurface(ctx,bank,id,view);
}
assert.equal(styles.size,12);
for(const vehicle of ['boat','cart','log']){
  const p={...ledge,vehicle,range:90,baseX:80};
  const start=draws.length;
  drawVehicle(ctx,p,p,3);
  assert.ok(draws.slice(start).some(r=>r.dw===p.w&&r.dy<=0&&r.dy+r.dh>0),vehicle);
}
for(const type of TRIAL_TYPES){
  const h=trialHazard(type,430,468);
  for(const reverse of [false,true])for(const progress of [0,.25,.7,1]){
    Object.assign(h,{active:true,reverse,progress});
    h.body=trialBody(h,progress);
    const start=draws.length;
    drawTrialHazard(ctx,h,1);
    assert.equal(draws.length,start+1,type);
  }
}
const poses=new Set();
for(let i=0;i<4;i++){
  drawPursuer(ctx,{active:true,x:5,y:0,w:105,h:500,floorY:468},i/12);
  poses.add(draws.at(-1).source);
}
assert.equal(poses.size,4);
for(const appearance of ['iron','boulder','seal','temple']){
  for(const progress of [0,.25,.72,1]){
    assert.ok(drawGateArt(ctx,{x:350,y:-700,h:1700,w:72,appearance},0,540,1,progress));
  }
}
for(const kind of ['pressure','switch'])for(const activated of [false,true])
  assert.ok(drawSealArt(ctx,{...ledge,kind,activated},1));
drawWaterfall(ctx,bank,view,1,1);
drawPool(ctx,{...bank,current:45},view,1,{x:12,miracles:{parting:5}});
drawVine(ctx,{x:230,y:90,h:200,w:30},1);
drawSpring(ctx,30,260,1);
assert.ok(drawWaterDrop(ctx,30,100));
assert.equal(depth,0);
console.log('Painted terrain passed 12 regional contact planes, 8 active hazards, 4 pursuit frames and interactive sprite bounds.');
