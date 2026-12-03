import test from 'node:test';
import assert from 'node:assert/strict';
import {projection} from './perspective.mjs';

const matrix=s=>s.slice(7,-1).split(',').map(Number);
const near=(a,b)=>assert.ok(Math.abs(a-b)<1e-6,`${a} differs from ${b}`);
for(const flat of [false,true])test(`Board and cliff fit, pieces stand upright, flat=${flat}`,()=>{
  for(const [w,h] of [[360,330],[390,510],[410,230],[840,510],[1100,850]]){
    for(const [cols,rows] of [[7,5],[9,7],[11,9]]){
      const v=projection(w,h,cols,rows,flat);
      const [a,b,c,d]=matrix(v['--plane']),[e,f,g,k]=matrix(v['--face']);
      near(a*e+c*f,1);near(b*e+d*f,0);near(a*g+c*k,0);near(b*g+d*k,1);
      const x=parseFloat(v['--grid-w']),y=parseFloat(v['--grid-h']);
      const depth=parseFloat(v['--island']),lift=parseFloat(v['--lift']);
      assert.ok(a*x-c*y<=w);
      assert.ok((b*x+d*y)/2+depth+lift<=h/2);
      assert.ok((b*x+d*y)/2-lift<=h/2);
      for(const edge of ['--south','--east']){
        const [,,u,t]=matrix(v[edge]);near(a*u+c*t,0);near(b*u+d*t,1);
      }
      assert.equal(b===0,flat);
    }
  }
});

test('the default board is a flat square grid',()=>{
  const board=projection(960,720,9,7);
  assert.deepEqual(board,projection(960,720,9,7,true));
  assert.deepEqual(matrix(board['--plane']),[1,0,0,1,0,0]);
});
