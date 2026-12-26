import assert from 'node:assert/strict';
import test from 'node:test';
import { createGame } from './fixtures/legacy-game.mjs';
import { atWar, declareWar, distance, settlements } from '../core.mjs';
import { planningView } from '../ai-knowledge.mjs';
import { knowledgeView, refreshKnowledge, visionTiles } from '../fog.mjs';
import { unexploredAtTower } from '../strategy.mjs';
import { warDesperation, worstWarPosition } from '../war-desperation.mjs';

test('watchtower survey counts only unknown hexes inside the six-hex radius, including edges',()=>{
  const s=createGame();
  const cells=Object.values(s.tiles);
  for(const t of cells)t.fog=['unknown','visible','explored','unknown'][(t.q*7+t.r*3)%4];
  for(const center of cells) {
    const expected=cells.filter(t=>t.fog==='unknown'&&distance(t,center)<=6).length;
    assert.equal(unexploredAtTower(s,center),expected,center.id);
  }
});

test('a shared refresh matches separate observations after capture, construction and moving scouts',()=>{
  const s=createGame();
  const owners=s.kingdoms.map(k=>k.id),town=settlements(s,'ashen')[0];
  const scout=s.armies.find(a=>a.owner==='wintermere');
  const check=()=>{
    const separate=structuredClone(s);
    refreshKnowledge(s);
    for(const id of owners)refreshKnowledge(separate,[id]);
    assert.deepEqual(s.fog,separate.fog);
  };
  check();
  s.treaties.push({type:'alliance',parties:['wintermere','thornwall'],expires:s.turn+5});
  s.kingdoms.find(k=>k.id==='wintermere').relations.thornwall.trust=75;
  town.owner='wintermere';
  town.levels.watchtower=2;
  scout.tile=town.id;
  scout.units.scout=2;
  check();
  assert.equal(s.fog.houses.ashen.tiles[town.id].tile.owner,'wintermere');
  assert.equal(s.fog.houses.wintermere.tiles[town.id].tile.levels.watchtower,2);
  assert(visionTiles(s,'thornwall').has(town.id));
  town.levels.watchtower=3;
  s.treaties.pop();
  scout.tile=settlements(s,'thornwall')[0].id;
  check();
});

test('remembered upgrades stay detached from live construction and the ruler’s projected map',()=>{
  const s=createGame(),house='ashen';
  const visible=visionTiles(s,house);
  const tile=Object.values(s.tiles).find(t=>!t.owner&&!visible.has(t.id));
  const a=s.armies.find(a=>a.owner===house),home=a.tile;
  a.tile=tile.id;
  tile.levels={road:1};
  tile.road=true;
  refreshKnowledge(s,[house]);
  a.tile=home;
  tile.levels.road=2;
  s.turn++;
  refreshKnowledge(s,[house]);
  const projected=planningView(s,house).tiles[tile.id];
  assert.equal(projected.fog,'explored');
  assert.equal(projected.levels.road,1);
  projected.levels.road=3;
  assert.equal(s.fog.houses[house].tiles[tile.id].tile.levels.road,1);
  assert.equal(knowledgeView(s,house).tiles[tile.id].levels.road,1);
  assert.equal(tile.levels.road,2);
});

test('the worst front uses only this ruler’s current assessment across simultaneous wars',()=>{
  const s=createGame(),house='sunspire';
  for(const enemy of ['ashen','wintermere'])declareWar(s,house,enemy);
  refreshKnowledge(s);
  const enemies=s.kingdoms.filter(k=>atWar(s,house,k.id));
  assert(enemies.length>=2);
  const expected=enemies.map(k=>warDesperation(s,house,k.id)).sort((a,b)=>b.score-a.score)[0];
  const own=planningView(s,house);
  assert.deepEqual(worstWarPosition(s,house,own),expected);
  const other=planningView(s,'ashen');
  const stale=structuredClone(own);
  stale.turn--;
  for(const invalid of [other,stale]){
    // An unrelated or expired projection must never supply the enemy estimates.
    invalid.armies=null;
    assert.deepEqual(worstWarPosition(s,house,invalid),expected);
  }
  assert.equal(worstWarPosition(own,house),null);
});
