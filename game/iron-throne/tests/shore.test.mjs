import test from 'node:test';
import assert from 'node:assert/strict';
import { Shore } from '../shore.mjs';

test('rock and sand fade across their shared cap without a turf band on the desert',()=>{
  const {Path2D,DOMMatrix}=globalThis;
  try{
    globalThis.Path2D=class {
      tiles=[];
      addPath(path,matrix){this.tiles.push(matrix.x);}
      rect(){}
    };
    globalThis.DOMMatrix=class {translate(x,y){return {x,y};}};
    const shore=Object.create(Shore.prototype);
    const visible=['hills','desert','plains'].map((id,x)=>({id,x}));
    const geography=new Map(visible.map(t=>[t.id,{coastMask:48,ground:t.id}]));
    shore.prepare(visible,geography,t=>({x:t.x,y:0}));
    assert.deepEqual(shore.rock.tiles,[0]);
    assert.deepEqual(shore.sand.tiles,[1,2]);
    assert.deepEqual(shore.turf.tiles,[0,2]);

    for(const zoom of [1.2,3.75]){
      const passes=[];
      shore.margin({
        save(){},restore(){},setLineDash(){},
        stroke(path){
          assert.equal(this.lineCap,'round');
          passes.push({path,radius:this.lineWidth/2,alpha:this.globalAlpha});
        }
      },zoom);
      for(const path of [shore.rock,shore.sand]){
        // Source-over coverage at increasing distance from a path endpoint.
        const coverage=r=>1-passes.filter(p=>p.path===path&&p.radius>=r)
          .reduce((remaining,p)=>remaining*(1-p.alpha),1);
        assert.ok(coverage(0)>.95);
        assert.ok(coverage(8)>.15&&coverage(8)<.95);
        assert.ok(coverage(12)<coverage(8));
        assert.equal(coverage(16),0);
      }
    }
  }finally{
    if(Path2D)globalThis.Path2D=Path2D;else delete globalThis.Path2D;
    if(DOMMatrix)globalThis.DOMMatrix=DOMMatrix;else delete globalThis.DOMMatrix;
  }
});
