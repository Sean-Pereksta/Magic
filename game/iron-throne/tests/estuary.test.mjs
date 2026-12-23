import assert from 'node:assert/strict';
import test from 'node:test';
import { riverCurrents } from '../currents.mjs';
import { outletSections, paintEstuary } from '../estuary.mjs';
import { edgePort } from '../geography-art.mjs';
import { maskEdges } from '../geography.mjs';

test('outlets follow the painted bends and fork arms, then flare out to sea',()=>{
  const t={id:'0,0',q:0,r:0,terrain:'plains'};
  for(let mask=1;mask<64;mask++)for(const edge of maskEdges(mask)){
    const g=new Map([[t.id,{hasRiver:true,riverMask:mask,mouthMask:1<<edge}]]);
    const run=riverCurrents({[t.id]:t},g,[t],()=>({x:0,y:0})).find(r=>r.mouth);
    const sections=outletSections(run),[px,py]=edgePort(edge);
    const a=edge*Math.PI/3;
    let width=0;
    for(const {x,y,tx,ty,w,dist} of sections){
      assert.ok(w>=width);
      width=w;
      assert.ok(Math.abs(Math.hypot(tx,ty)-1)<1e-8);
      if(dist<=0){
        assert.ok(Math.hypot(x-px+dist*Math.cos(a),y-py+dist*Math.sin(a))<1e-8);
      }else{
        assert.ok(run.points.some((p,i)=>{
          if(!i)return false;
          const q=run.points[i-1];
          return Math.hypot(x-p.x,y-p.y)+Math.hypot(x-q.x,y-q.y)
            <Math.hypot(p.x-q.x,p.y-q.y)+1e-8;
        }),'landward section must lie on an actual segment of the river');
      }
    }
    assert.ok(sections[0].dist>0&&sections.at(-1).dist<0);
    assert.ok(sections[0].w<sections.at(-1).w);
  }
});

// Capture the filled channel polygons without requiring a native Canvas.
class Polygon {
  points=[];
  lineTo(x,y){this.points.push([x,y]);}
  closePath(){}
  contains(x,y){
    let inside=false;
    for(let i=0,j=this.points.length-1;i<this.points.length;j=i++){
      const [a,b]=this.points[i],[c,d]=this.points[j];
      if((b>y)!==(d>y)&&x<a+(c-a)*(y-b)/(d-b))inside=!inside;
    }
    return inside;
  }
}

test('the translucent banks do not paint a sand stripe across the deep channel',()=>{
  const paths=[];
  const c={
    createLinearGradient(){return {addColorStop(){}};},
    fill(path){if(path)paths.push(path);},
    save(){},restore(){},beginPath(){},ellipse(){},moveTo(){},lineTo(){},stroke(){}
  };
  const original=globalThis.Path2D;
  try{
    globalThis.Path2D=Polygon;
    paintEstuary(c,{points:[{x:-25,y:0},{x:0,y:0}],edge:0});
  }finally{
    if(original===undefined)delete globalThis.Path2D;
    else globalThis.Path2D=original;
  }
  const layersAt=(x,y)=>paths.filter(p=>p.contains(x,y));
  for(const side of [-1,1])assert.ok(paths[0].contains(-15,side*5.6),'retain both sandy banks');
  assert.deepEqual(layersAt(-15,0),paths.slice(-2),'only the two deep water washes overlap upstream');
  assert.deepEqual(layersAt(-6,0),paths,'the whole fan merges under opaque water');
});
