import test from 'node:test';
import assert from 'node:assert/strict';
import {northView} from './bot-view.mjs';
import {createGame} from './engine.mjs';

test('Both bot seats see equivalent coordinates, ownership and timers',()=>{
  const s=createGame({seed:14,playerFaction:'chaos',aiFaction:'choir'});
  s.devices=[{id:'d1',side:'player',x:2,y:1,expiresAt:13}];
  s.telegraphs=[{side:'ai',fromX:3,fromY:1,x:3,y:4}];
  s.flags[0].owner='player';
  s.supplies={player:3,ai:6};
  const original=structuredClone(s),v=northView(s);
  assert.deepEqual(v.devices,[{id:'d1',side:'ai',x:6,y:5,expiresAt:13}]);
  assert.deepEqual(v.telegraphs,[{side:'player',fromX:5,fromY:5,x:5,y:2}]);
  assert.equal(v.flags[0].owner,'ai');
  assert.equal(v.supplies.ai,3);
  assert.ok(v.tiles.every((t,i)=>i===t.x+t.y*v.width));
  assert.deepEqual(northView(v),original);
  assert.deepEqual(s,original);
});
