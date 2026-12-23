import test from 'node:test';
import assert from 'node:assert/strict';
import { cityStyle } from '../atlas.mjs';
import { neighborId } from '../geography.mjs';
import { WorldMap, hexPixel, pixelHex } from '../map.mjs';
import { constructionDuration } from '../economy.mjs';
import { decisions, routePreview } from '../table.mjs';
import { createGame } from './fixtures/legacy-game.mjs';

test('architecture reflects local geography and survives capture', () => {
  const site = { q: 4, r: 4, terrain: 'plains', owner: 'ashen' };
  const tiles = {};
  for (const [terrain, style] of Object.entries({
    plains: 'lowland', coast: 'harbor', desert: 'sandstone', forest: 'woodland', mountain: 'highland'
  })) assert.equal(cityStyle(tiles, { ...site, terrain }), style);
  for (const terrain of ['forest', 'mountain', 'water']) {
    for(let i=0;i<3;i++) tiles[neighborId(site,i)] = { terrain };
    const expected = { forest: 'woodland', mountain: 'highland', water: 'harbor' }[terrain];
    assert.equal(cityStyle(tiles,site),expected);
    assert.equal(cityStyle(tiles,{...site,owner:'thornwall'}),expected);
  }
});

test('decisions surface urgent obligations before idle armies without issuing orders', () => {
  const s = createGame(), owner='ashen';
  s.pledges.push({ status:'pending', debtor:owner, creditor:'thornwall', deadline:s.turn+1 });
  const before=structuredClone(s);
  const queue=decisions(s,owner);
  assert.equal(queue[0].target,'ledger');
  assert.deepEqual(queue.filter(x=>x.kind==='army').map(x=>x.target),[s.armies[0].id]);
  assert.deepEqual(s,before);
  s.phase='founding';
  assert.deepEqual(decisions(s,owner),[]);
});

test('route preview is read only and warns about the last garrison', () => {
  const s=createGame(),a=s.armies[0],to='6,6';
  const before=structuredClone(s);
  const r=routePreview(s,a.owner,a.id,to,'move');
  assert.deepEqual(r.path,[a.tile,to]);
  assert.match(r.warning,/Emberkeep/);
  assert.equal(routePreview(s,a.owner,a.id,a.tile,'move'),null);
  assert.equal(routePreview(s,'wintermere',a.id,to,'move'),null);
  assert.deepEqual(s,before);
  s.armies.push({...a,id:'reserve'});
  assert.equal(routePreview(s,a.owner,a.id,to,'move').warning,'');
});

test('local workshops speed up long projects once and leave short projects alone', () => {
  const t={owner:'ashen',building:'city',levels:{workshop:1},workshop:true};
  const duration=turns=>constructionDuration({tiles:{'0,0':t}},t.owner,t,'market',{turns});
  assert.equal(duration(4),4);
  assert.equal(duration(5),4);
  t.levels.workshop=3;
  assert.equal(duration(5),4);
  t.workshop=false;
  assert.equal(duration(5),5);
});

test('detail view lifts a city into frame and reduces its footprint while aiming', () => {
  const t={q:4,r:5,building:'city'}, p=hexPixel(t);
  const map=Object.assign(Object.create(WorldMap.prototype),{
    zoom:3.6, draw(){}, getState:()=>({tiles:{capital:t}})
  });
  map.center('capital');
  assert.ok(map.y<p.y && map.pitch<1);
  const dy=(p.y-map.y)*map.pitch*map.zoom;
  assert.equal(pixelHex(map.x,map.y+dy/(map.zoom*map.pitch)),'4,5');
  const large=map.citySize;
  map.aiming=true;
  assert.ok(map.citySize<large);
  map.zoom=.5;
  assert.equal(map.pitch,1);
});
import { recordPoliticalMemory, changeRelation } from '../living.mjs';
import { parseSave } from '../core.mjs';
import { makeContext } from '../diplomacy.mjs';

test('both correspondence paths recall the bilateral event after reload without revealing another court', () => {
  const s=createGame(),observer='wintermere';
  recordPoliticalMemory(s,observer,'ashen','relief','Ashen delivered wheat in winter.',9);
  recordPoliticalMemory(s,observer,'thornwall','relief','Hidden naval shipment.',9);
  changeRelation(s,observer,'ashen',{trust:13},'A second delivery.');
  const loaded=parseSave(JSON.stringify(s));
  for(const event of [null,{reason:'trade',text:'We need wheat again.'}]){
    const ctx=makeContext(loaded,observer,'Wheat supplies',{event});
    const memory=ctx.memories.join(' ');
    assert.match(memory,/trust 15 then \/ 28 now.*Ashen delivered wheat/);
    assert.doesNotMatch(memory,/Hidden naval shipment/);
  }
  s.kingdoms.find(k=>k.id===observer).memories.at(-1).standing.trust=500;
  assert.throws(()=>parseSave(JSON.stringify(s)),/Damaged living diplomacy/);
});
