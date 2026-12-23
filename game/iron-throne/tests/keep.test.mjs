import assert from 'node:assert/strict';
import test from 'node:test';
import {BUILDINGS} from '../data.mjs';
import {keepFrame,completedWards,wardFrame,drawKeep} from '../keep.mjs';
import {keepProgression} from '../expansion-ui.mjs';
import {Shore} from '../shore.mjs';

test('all terrain and level combinations have distinct, in-bounds art',()=>{
  const seen=new Set();
  for(const style of ['lowland','woodland','highland','harbor','sandstone']){
    for(const {level} of BUILDINGS.city.levels){
      const {sheet,cols,rows,index}=keepFrame(style,level);
      assert.ok(index>=0&&index<cols*rows);
      assert.equal(seen.has(sheet+index),false);
      seen.add(sheet+index);
    }
  }
  assert.equal(seen.size,20);
});

test('every city improvement has its own place, including saved shipyards and damaged walls',()=>{
  const ids=Object.keys(BUILDINGS).filter(k=>BUILDINGS[k].settlement||k==='wall'||k==='shipyard');
  const tile={building:'city',levels:{city:4}};
  for(const id of ids){
    if(id!=='wall')tile[id]=true;
    tile.levels[id]=BUILDINGS[id].levels.length;
  }
  const built=completedWards(tile);
  assert.deepEqual(built.map(w=>w.id).sort(),ids.sort());
  assert.equal(new Set(built.map(w=>wardFrame(w.id).index)).size,ids.length);
  for(const w of built){
    assert.ok(Math.abs(w.x)+w.width/2<.5,w.id);
    assert.ok(w.height>.24&&w.height+w.width<.8,w.id);
    assert.equal(w.level,tile.levels[w.id]);
  }
  // Removing a building must not shuffle any other landmark.
  delete tile.market;
  assert.deepEqual(completedWards(tile),built.filter(w=>w.id!=='market'));
  assert.deepEqual(completedWards({...tile,knownCapital:'ashen'}),[]);
});

test('construction renders only the completed tier and completed buildings',()=>{
  const tile={building:'city',barracks:true,project:{type:'city',level:2},levels:{city:1,barracks:1}};
  const atlas={emberkeep:{width:450,height:400},citadels:{width:1344,height:1344}};
  const calls=[],ctx={drawImage:(...args)=>calls.push(args)};
  const render=()=>drawKeep(ctx,atlas,tile,'lowland',10,70,100);
  render();
  assert.equal(calls[0][0],atlas.emberkeep);
  tile.levels.city=2;
  tile.project={type:'market',level:1};
  render();
  assert.equal(calls[1][0],atlas.citadels);
  assert.deepEqual(completedWards(tile).map(x=>x.id),['barracks']);
  tile.market=true;
  assert.equal(completedWards(tile).length,2);
  const width=completedWards(tile)[0].width;
  tile.levels.barracks++;
  assert.ok(completedWards(tile)[0].width>width);
});

test('keep comparison shows current and pending levels without leaking unseen cities',()=>{
  const tile={building:'city',q:0,r:0,terrain:'forest',levels:{city:2},project:{type:'city',level:3}};
  assert.equal(keepProgression({tiles:{}},tile),'');
  tile.fog='visible';
  const html=keepProgression({tiles:{}},tile);
  assert.match(html,/woodland keep/);
  assert.equal(html.match(/type="radio"/g).length,4);
  assert.match(html,/value="2" checked/);
  assert.match(html,/Grand City, level 3, Building/);
});

test('the coast moves the gate inland and reuses the measured footprint',()=>{
  const shore=Object.create(Shore.prototype);
  shore.sea={};let tests=0;
  const ctx={save(){},restore(){},resetTransform(){},isPointInPath(path,x){tests++;return x<0;}};
  const origin={x:26,y:10},spot=shore.cityPlacement(ctx,origin,100,.8);
  assert.ok(spot.x-.41*spot.size>=0);
  const first=tests;
  assert.equal(shore.cityPlacement(ctx,origin,100,.8),spot);
  assert.equal(tests,first);
  shore.sea=null;
  assert.equal(shore.cityPlacement(ctx,origin,100,.8),origin);
});

