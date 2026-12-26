import test from 'node:test';
import assert from 'node:assert/strict';
import { createEastBridge } from '../east-bridge.mjs';
import { atWar, orderArmy, parseSave, projectedBattleLosses, sizeOf } from '../core.mjs';
import { hireGeneral, assignGeneral } from '../generals.mjs';
import { configureOfflineBattles } from '../offline-encounters.mjs';
import { endTurn } from '../diplomacy.mjs';
import { knowledgeView } from '../fog.mjs';
import { shipBuildCheck } from '../naval.mjs';
import { navalPath, shoreNodes } from '../naval-graph.mjs';
import { roadNetwork, roadVerges, routePoints } from '../roads.mjs';
import { hexPixel } from '../map.mjs';
import { CAMPAIGN_HOUSES } from '../data.mjs';
import { DEVICES, deviceId, livery } from '../armorial.mjs';

test('East Bridge has a real shipyard, navigable sea, visible hostile force and a staffed capital',()=>{
  const s=createEastBridge(),v=knowledgeView(s,'ashen');
  assert.equal(s.phase,'playing');
  assert.equal(v.tiles['16,12'].name,'East Bridge');
  assert(v.tiles['16,12'].river&&v.tiles['16,12'].road);
  assert.equal(v.tiles['16,14'].name,'Westmere');
  assert.equal(shipBuildCheck(s,'ashen','16,14','transport'),null);
  assert.ok(shoreNodes(s,'16,14').length);
  assert.ok(navalPath(s,s.fleets[0].node,'sea:3,18')?.length);
  assert(atWar(s,'ashen','redharbor'));
  assert.deepEqual(v.armies.filter(a=>['14,12','17,12'].includes(a.tile)).map(sizeOf),[30,24]);
  assert(v.armies.some(a=>a.tile==='12,12'&&a.owner==='ashen'));
  for(const t of Object.values(s.tiles))if(t.terrain==='water'){
    assert(!t.building&&!t.road&&!t.river,t.id);
  }
});
test('the real campaign can hire a general, preview both sides, resolve and round-trip',()=>{
  const s=createEastBridge(390,844),id=s.armies.find(a=>a.tile==='14,12').id;
  configureOfflineBattles(s,{enabled:true,preference:'auto'});
  const estimate=()=>projectedBattleLosses(knowledgeView(s,'ashen'),id,'17,12');
  const unled=estimate(),g=s.commanders.candidates.find(g=>g.owner==='ashen');
  assert(hireGeneral(s,'ashen',g.id).ok);
  assert(assignGeneral(s,'ashen',g.id,id).ok);
  const before=JSON.stringify(s),led=estimate();
  assert.deepEqual(estimate(),led);
  assert.equal(JSON.stringify(s),before);
  assert.equal(led.command.name,g.name);
  for(const side of ['yours','theirs']){
    assert.ok(led[side].high-led[side].low<unled[side].high-unled[side].low);
  }
  const attack=orderArmy(s,'ashen',id,'17,12','attack');
  assert(attack.ok&&attack.path.includes('16,12'));
  endTurn(s);
  assert.equal(parseSave(JSON.stringify(s)).turn,2);
});
test('a shared gate approach is painted once, preserves reverse travel and clears the verge',()=>{
  const s=createEastBridge(),tiles=s.tiles,gate={...hexPixel(tiles['12,12']),width:92};
  gate.y+=17;
  const gates=new Map([['12,12',gate]]);
  const anchor=t=>t.id==='12,12'?{x:gate.x,y:gate.y}:hexPixel(t);
  const network=roadNetwork(tiles,Object.values(tiles),anchor,gates);
  const east=['12,12','13,12','14,12','15,12','16,12'];
  const travel=ids=>routePoints(ids,tiles,network,anchor);
  assert.deepEqual(travel(east),travel([...east].reverse()).reverse());
  const painted=new Set();
  for(const stroke of network.strokes){
    const key=p=>p.x.toFixed(5)+'_'+p.y.toFixed(5);
    for(let i=1;i<stroke.points.length;i++){
      const segment=[key(stroke.points[i-1]),key(stroke.points[i])].sort().join('/');
      assert(!painted.has(segment),'duplicate road '+segment);
      painted.add(segment);
    }
  }
  const path=roadVerges([{level:2,points:[{x:0,y:11},{x:50,y:11}]}]);
  assert(!path.fits({x:24,y:11,size:10,id:3},.77));
  assert(!path.fits({x:24,y:27,size:20,id:4},.77));
  assert(path.fits({x:24,y:55,size:8,id:3},.77));
});
test('a legacy sigil cannot override a known House on a banner',()=>{
  const names=new Set();
  for(const h of CAMPAIGN_HOUSES){
    const old={...h,sigil:'⚑'};
    assert.equal(deviceId(old),h.id);
    assert.match(livery(h),/^#[\da-f]{6}$/i);
    names.add(DEVICES[h.id][0]);
  }
  assert.equal(names.size,CAMPAIGN_HOUSES.length);
  assert.match(DEVICES.redharbor[0],/lion/i);
});
