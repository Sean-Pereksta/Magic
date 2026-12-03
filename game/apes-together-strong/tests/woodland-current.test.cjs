'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

function renderer() {
  const environment = require('../assets/visual/environment/manifest.json');
  const ctx = vm.createContext({ATSVisualAssets:{manifest:{environment},get:id=>id}});
  ctx.window = ctx;
  for (const name of ['render','environment-art'])
    vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),ctx);
  return Object.assign(Object.create(ctx.ATSRenderer.prototype),{
    time:0,detailLevel:0,visible:()=>true,project:(x,y)=>({x,y}),
    terrain:()=>({biome:'forest'}),graphicsProfile:{foliage:0}
  });
}
const river = (x,y)=>({centerY:x*.1,width:38,distance:Math.abs(y-x*.1)});
function capture() {
  const calls=[];
  return new Proxy({calls,globalAlpha:1},{get(o,key){
    return key in o ? o[key] : (...args)=>{calls.push([key,...args])};
  }});
}
test('neighboring chunks share a continuous painted floor without grass strokes',()=>{
  const r=renderer(),world={_riverInfo:()=>({distance:999})};
  for(const bx of [-1,0,1]){
    const c=capture();
    r.drawGroundChunk(c,world,bx,0,72,4,3);
    assert.ok(!c.calls.some(([name])=>name==='stroke'));
    const tiles=c.calls.filter(([name,id])=>name==='drawImage'&&id==='woodland-ground');
    assert.ok(tiles.length>0);
    for(const tile of tiles){
      const [x,y,w,h]=tile.slice(-4);
      const dx=(x+bx*288*.8)/w,dy=(y+(bx+1)*288*.42)/h;
      assert.ok(Math.abs(dx-Math.round(dx))<1e-8&&Math.abs(dy-Math.round(dy))<1e-8);
    }
  }
});
test('current moves along the river and leaves bridge decks and reduced motion alone',()=>{
  const r=renderer(),world={_riverInfo:river};
  const draw=()=>{const c=capture();r.drawCurrent(c,world,{x:0,y:0},200,1);return c.calls.filter(a=>a[0]==='ellipse')};
  const a=draw();assert.ok(a.length>0);
  for(const [,x,y] of a)assert.ok(river(x,y).distance<38);
  r.time=.1;const b=draw();
  assert.ok(b.some((v,i)=>v[1]>a[i][1]&&v[2]>a[i][2]));
  world.crossingAt=()=>true;assert.equal(draw().length,0);
  delete world.crossingAt;r.reducedMotion=true;assert.equal(draw().length,0);
});
