import assert from 'node:assert/strict';
import test from 'node:test';
import { buildGeography, HEX_DIRECTIONS, neighborId, oppositeEdge } from '../geography.mjs';
import { edgePort, streamBed } from '../geography-art.mjs';
import { riverCurrents, riverLines } from '../currents.mjs';

const tile=(q,r)=>({id:q+','+r,q,r,terrain:'plains'});
const board=()=>Object.fromEntries(Array.from({length:7},(_,r)=>
  Array.from({length:7},(_,q)=>tile(q-3,r-3))).flat().map(t=>[t.id,t]));
const pixel=({q,r})=>({x:25*Math.sqrt(3)*(q+r/2),y:37.5*r});
const near=(p,q)=>Math.hypot(p.x-q.x,p.y-q.y)<1e-7;
const port=edge=>{const [x,y]=edgePort(edge);return {x,y};};
const follows=(up,down)=>{
  assert.ok(near(up.points.at(-1),down.points[0]),'downstream ports coincide');
  assert.ok(Math.abs(up.offset+up.length-down.offset)<1e-7,'phase matches at the join');
};

test('a spring and straight channel drain to each possible sea edge',()=>{
  for(let edge=0;edge<6;edge++){
    const tiles=board(),end=tiles['0,0'],spring=tiles[neighborId(end,oppositeEdge(edge))];
    end.river=spring.river=true;
    tiles[neighborId(end,edge)].terrain='water';
    const before=JSON.stringify(tiles),g=buildGeography(tiles);
    const [a,b]=riverCurrents(tiles,g,[spring,end],pixel);
    assert.ok(near(a.points[0],pixel(spring)));
    follows(a,b);
    assert.equal(b.tileId,end.id);assert.equal(b.mouth,true);
    assert.equal(b.edge,edge);
    assert.ok(near(b.points.at(-1),port(edge)));
    assert.equal(b.offset,-b.length);
    assert.equal(JSON.stringify(tiles),before);
  }
});

test('all bends and their reversals follow the native painted points',()=>{
  const t=tile(3,-1),{x,y}=pixel(t),variant=(Math.round(x)+Math.round(y*2))&3;
  for(let start=0;start<6;start++)for(let end=0;end<6;end++){
    if(start===end)continue;
    const mask=(1<<start)|(1<<end),expected=[];
    streamBed(mask,variant,expected);
    const g=new Map([[t.id,{hasRiver:true,riverMask:mask,mouthMask:1<<end}]]);
    const [run]=riverCurrents({[t.id]:t},g,[t],pixel);
    assert.deepEqual(riverLines(mask,variant),expected,'orientation cannot mutate shared art');
    if(start>end)expected[0].reverse();
    assert.deepEqual(run.points,expected[0].map(([u,v])=>({x:x+u,y:y+v})));
  }
});

test('both branches merge in phase, independent of camera position and tile order',()=>{
  const tiles=board(),fork=tiles['0,0'],end=tiles['1,0'];
  const sources=[2,4].map(e=>tiles[neighborId(fork,e)]);
  for(const t of [fork,end,...sources])t.river=true;
  tiles['2,0'].terrain='water';
  const g=buildGeography(tiles),visible=[fork,end,...sources];
  const runs=riverCurrents(tiles,g,visible,pixel);
  const branches=runs.filter(run=>run.tileId===fork.id);
  assert.equal(branches.length,3);
  const exit=branches.find(run=>near(run.points[0],pixel(fork)));
  const mouth=runs.find(run=>run.mouth);
  follows(exit,mouth);
  for(const source of sources){
    const spring=runs.find(run=>run.tileId===source.id);
    const incoming=branches.find(run=>near(run.points[0],spring.points.at(-1)));
    follows(spring,incoming);follows(incoming,exit);
  }
  const subset=riverCurrents(tiles,g,[fork],pixel);
  assert.deepEqual(subset,branches);
  assert.equal(subset[0],branches[0],'panning reuses baked geometry');
  const reversed=new Map([...g].reverse());
  assert.deepEqual(riverCurrents(tiles,reversed,visible,pixel),runs);
  fork.fog='unknown';
  assert.deepEqual(riverCurrents(tiles,g,[fork,tiles['2,0']],pixel),[]);
});

test('inland and looped rivers stay deterministic without inventing a sea outlet',()=>{
  const tiles=board(),center=tiles['0,0'];
  for(const [q,r] of HEX_DIRECTIONS)tiles[q+','+r].river=true;
  center.river=true;
  const g=buildGeography(tiles),visible=Object.values(tiles);
  const runs=riverCurrents(tiles,g,visible,pixel);
  assert.ok(runs.length>6);
  assert.ok(runs.every(r=>!r.mouth&&r.length>0&&Number.isFinite(r.offset)));
  assert.deepEqual(riverCurrents(tiles,new Map([...g].reverse()),visible,pixel),runs);
});
