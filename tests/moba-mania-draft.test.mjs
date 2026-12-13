import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Game} from '../game/moba-mania/engine.mjs';
import {OnlineMatch,applyOnlineSnapshot} from '../game/moba-mania/online-match.mjs';

const roster=g=>g.units.filter(u=>u.kind==='hero').map(u=>u.heroId);
test('solo draft reserves manual picks before filling vacancies and preserves them on resume',()=>{
  const game=new Game({hero:'grubnak',seed:76,difficulty:'impossible',
    soloDraft:['prism','grubnak','invalid','prism','dragon','ranger']});
  const ids=roster(game);
  assert.equal(new Set(ids).size,7);
  assert.deepEqual(ids.slice(0,2),['grubnak','prism']);
  assert.deepEqual(ids.slice(5),['dragon','ranger']);
  assert(!ids.includes('invalid'));
  game.matchId='draft';game.update(.1);
  assert.deepEqual(roster(Game.restore(game.serialize())),ids);
});
test('a blank draft is identical to the normal seeded roster',()=>{
  const opts={hero:'ranger',seed:42};
  assert.deepEqual(roster(new Game(opts)),roster(new Game({...opts,soloDraft:Array(5).fill('')})));
});
test('complete online result rows appear only when the match ends',()=>{
  const match=new OnlineMatch({seed:68,roster:[
    [{hero:'grubnak',playerId:'cap'},{hero:'arc'},{hero:'angel'}],
    [{hero:'zephyr'},{hero:'prism'},{hero:'ranger'}]
  ]});
  assert(!('finalRoster' in match.snapshot('cap')));
  match.game.winner=0;
  const view=new Game({seed:5});
  assert(applyOnlineSnapshot(view,match.snapshot('cap')));
  assert.equal(view.finalRoster.length,6);
  for(const row of view.finalRoster){
    assert(row.metrics&&row.talents&&Array.isArray(row.items));
    assert(!('x' in row||'brain' in row));
  }
});
