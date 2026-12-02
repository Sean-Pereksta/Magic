import test from 'node:test';
import assert from 'node:assert/strict';
import { MAPS } from '../maps.mjs';

test('the seven conquest boards connect every nation through legal routes and preserve blocked borders', () => {
  assert.equal(MAPS.length, 7);
  for (const board of MAPS) {
    const neighbors = new Map(board.territories.map(territory => [territory.id, new Set()]));
    for (const { from, to } of board.routes) {
      neighbors.get(from).add(to);
      neighbors.get(to).add(from);
    }
    const visited = new Set();
    const pending = [board.territories[0].id];
    while (pending.length) {
      const next = pending.pop();
      if (visited.has(next)) continue;
      visited.add(next);
      pending.push(...neighbors.get(next));
    }
    assert.equal(visited.size, board.territories.length, board.id);
    assert.ok(board.barriers.length > 0, board.id);
    for (const { from, to, points } of board.barriers) {
      assert.equal(neighbors.get(from).has(to), false, board.id + ': blocked ' + from + '-' + to);
      assert.equal(points.length, 3);
    }
    const byId = new Map(board.territories.map(territory => [territory.id, territory]));
    assert.equal(new Set(board.territories.map(territory => territory.nation)).size, 4);
    for (const count of [2, 3, 4]) {
      const starts = board.starts[count];
      const occupied = starts.flatMap(({capital, holdings}) => [capital, ...holdings]);
      assert.equal(new Set(occupied).size, count * 3, board.id + ': unique starts');
      for (const [index, {capital, holdings}] of starts.entries()) {
        const nation = board.chapters[0].factions[index].name;
        assert.equal(byId.get(capital).nation, nation);
        for (const id of holdings) {
          assert.equal(byId.get(id).nation, nation);
          assert.ok(neighbors.get(capital).has(id));
        }
      }
    }
  }
});
