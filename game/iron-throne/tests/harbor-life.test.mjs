import test from 'node:test';
import assert from 'node:assert/strict';
import { hullPose, gullPose, gulls } from '../harbor-life.mjs';
import { flowLines, flowFlecks, currentPoint } from '../current-lights.mjs';

const dock={x:120,y:250,width:68,nx:.6,ny:-.8,pitch:.77,arcade:true,t:{q:2,r:3,fog:'visible'}};

test('shelter damps heave and roll, with a stable waterline at every framerate',()=>{
  for(let i=0;i<720;i++){
    const args=[47.1,-2,36],time=i/24;
    const calm=hullPose(...args,0,time),exposed=hullPose(...args,1,time);
    assert.ok(Math.abs(exposed.heave)<1&&Math.abs(exposed.roll)<.03);
    assert.ok(Math.abs(calm.heave/exposed.heave-.27)<1e-10);
    assert.ok(Math.abs(calm.roll/exposed.roll-.27)<1e-10);
    assert.deepEqual(hullPose(...args,2,time),exposed);
    assert.deepEqual(hullPose(...args,-2,time),calm);
  }
});

test('gulls bank and beat their wings over the wet side of all quays',()=>{
  for(let i=0;i<8;i++){
    const d={...dock,nx:Math.cos(i*Math.PI/4),ny:Math.sin(i*Math.PI/4)};
    for(let j=0;j<2;j++)for(let t=0;t<21;t+=.1){
      const p=gullPose(d,j,t);
      assert.ok(Object.values(p).every(Number.isFinite));
      assert.ok((p.x-d.x)*d.nx+(p.y-d.y)*d.ny>d.width*.13);
      assert.ok(Math.hypot(p.x-d.x,p.y-d.y)<d.width*.69);
      assert.ok(p.height>=4.6&&p.height<=9);
    }
  }
});

test('no movement reveals an unseen or remembered port, or an inland dock',()=>{
  const c={canvas:{width:900,height:400},getTransform:()=>({a:1,d:1,e:0,f:0})};
  const fronts=['known','unknown'].map(fog=>({...dock,t:{...dock.t,fog}}));
  fronts.push({...dock,river:true},{...dock,arcade:false});
  gulls(c,{fronts},4,10);
  gulls(c,{fronts:[dock]},1.25,10);
});

test('filaments follow arclength through uneven sampling and never extend past the channel',()=>{
  const runs=[{points:[{x:0,y:1},{x:0,y:3},{x:0,y:31},{x:0,y:41}],length:40,offset:-40}];
  const before=JSON.stringify(runs);
  const lines=flowLines(runs);
  assert.equal(lines.length,1);
  const p=currentPoint(lines[0],19,3.5);
  assert.equal(p.x,-3.5);assert.equal(p.y,20);
  const positions=[];
  const add=(x,y)=>{
    assert.ok(Math.abs(x)<7.6&&y>=1&&y<=41);
    positions.push([x,y]);
  };
  const c={save(){},restore(){},beginPath(){},fill(){},moveTo:add,quadraticCurveTo(x,y,u,v){add(x,y);add(u,v);}};
  flowFlecks(c,lines,0,1);assert.equal(positions.length,0);
  function draw(t){
    flowFlecks(c,lines,t,7);
    return positions.splice(0);
  }
  const first=draw(0);
  assert.ok(first.length>10);
  for(let i=1;i<=100;i++)assert.notDeepEqual(first,draw(i*.8));
  assert.deepEqual(first,draw(0));
  assert.equal(JSON.stringify(runs),before);
});
