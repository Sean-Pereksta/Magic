import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
import { keepScale } from '../keep.mjs';
import { cityStyle } from '../atlas.mjs';
import { roadNetwork, routePoints, drawRoads } from '../roads.mjs';
import { drawCrossings } from '../crossings.mjs';
import { planting, paintTree, outcrop } from '../woodland.mjs';
import { localHouseId } from '../house-control.mjs';
import { strategicMarkers } from '../strategic-locations.mjs';
import { premiumMapMarkers } from '../ambition-ui.mjs';
import { SPRITE_ANIMATIONS, SpritePlayback, SpriteScheduler, spriteVisible, constructionStage } from '../sprite-animations.mjs';

// Execute the real render method with a recording canvas and deterministic art.
const source = readFileSync(process.env.MAP_SOURCE || new URL('../map.mjs', import.meta.url), 'utf8')
  .replace(/^import .*;\r?\n/gm, '').replace(/export /g, '');
for (const reduced of [false, true]) test(`map completes with ordered layers (reduced effects: ${reduced})`, () => {
  const calls = [];
  const ctx = new Proxy({}, { get(target, key) {
    if (key in target) return target[key];
    if (key === 'createLinearGradient' || key === 'createRadialGradient') return () => ({ addColorStop() {} });
    if (key === 'measureText') return () => ({ width: 30 });
    if (key === 'stroke') return () => { if (target.strokeStyle === '#fff0b4') calls.push('selection'); };
    if (key === 'fillText') return text => calls.push(typeof text === 'number' ? 'count' : text === 'Capital' ? 'label' : 'icon');
    return () => {};
  }});
  const tile = { id: '0,0', q: 0, r: 0, owner: 'ashen', building: 'city', terrain: 'plains', name: 'Capital' };
  const state = { seed: 1, turn: 1, tiles: { '0,0': tile }, kingdoms: [{ id: 'ashen', color: '#ff0000', sigil: 'A' }], armies: [{ id: 'army', tile: '0,0', owner: 'ashen', units: { levy: 12 }, path: [] }] };
  state.fleets=[{id:'fleet-1',tile:'0,0',node:'river:0,0'}];
  state.tiles['1,0']={id:'1,0',q:1,r:0,fog:'unknown',terrain:'forest',knownCapital:'vesper',building:'city',name:'Moonveil'};
  state.kingdoms.push({id:'vesper',color:'#761191'});
  const scope = { drawFleets:()=>calls.push('ships'), drawOrderIndicators:()=>calls.push('orders'), performance: { now: () => 100 }, document: { hidden: true }, HEX_DIRECTIONS: [], BUILDINGS: {}, UNITS: { levy: {} }, ART: { structures: { city: { 1: 'city' } } }, buildingLevel: () => 1, sizeOf: () => 12, familyCount: () => 0 };
  scope.drawMist=(_c,_image,tiles)=>{
    assert.equal(tiles.length,1);
    assert.equal(tiles[0].id,'1,0');
    calls.push('mist');
  };
  scope.capitalStandard=(_board,_c,t,_p,h)=>{
    assert.equal(t.id,'1,0');
    assert.equal(h.id,'vesper');
    calls.push('standard');
  };
  vm.createContext(scope);
  Object.assign(scope,{cityStyle,keepScale,roadNetwork,routePoints,drawRoads,drawCrossings,planting,paintTree,outcrop,drawLandOrders:()=>{calls.push('route');return [];},strategicMarkers,premiumMapMarkers,localHouseId,SPRITE_ANIMATIONS,SpritePlayback,SpriteScheduler,spriteVisible,constructionStage});
  vm.runInContext(source + '\nglobalThis.MapClass = WorldMap;', scope);
  const map = Object.create(scope.MapClass.prototype);
  Object.assign(map, { width: 400, height: 300, dpr: 1, zoom: 1, x: 0, y: 0, selected: '0,0', armyId: 'army', ctx, getState: () => state, motion: { matches: reduced }, assets: {}, geography: { get: () => new Map([['0,0', { ground: 'plains' }]]) }, geographyArt: { draw: () => calls.push('overlay') }, effects: { ingest() {}, drawWorld() {}, drawResults() { calls.push('complete'); }, results: [] }, groundArt: () => calls.push('tile'), structureArt: () => { calls.push('building'); return true; }, armyArt: () => calls.push('troop') });
  map.render();
  assert.equal(calls.filter(c=>c==='tile').length,1,'skip hidden terrain under the mist');
  for (const [lower, upper] of [['building','mist'], ['mist','standard'], ['tile','overlay'], ['overlay','building'], ['building','route'], ['route','label'], ['building','selection'], ['label','selection'], ['selection','troop'], ['troop','ships'], ['ships','orders'], ['orders','count'], ['count','complete']]) {
    assert.ok(calls.indexOf(lower) >= 0 && calls.lastIndexOf(lower) < calls.indexOf(upper), `${lower} must render before ${upper}: ${calls}`);
  }
  assert.equal(map.hits.at(-1).tile, '0,0');
});
