import test from 'node:test';
import assert from 'node:assert/strict';
import {appearance,earned,ladderStats,portraitHTML} from '../nexus-identity.mjs';

test('Only played ladders and protected peaks unlock matching items',()=>{
  const profile={crowncouncilElo:1599,crowncouncilRanked:{bestRating:2000},gameStats:{trashTactics:{rating:1400,games:3}}};
  assert.equal(ladderStats(profile,'forge').tier,'Silver');
  assert.equal(ladderStats(profile,'trash').tier,'Platinum');
  assert.deepEqual([0,1,2,3,4,5].map(i=>earned(profile,i)),[true,true,false,true,true,false]);
  assert.equal(earned({gameStats:{trashTactics:{rating:2120,games:0}}},0),false);
  assert.deepEqual(appearance({...profile,nexus:{portrait:10,border:4}}),{portrait:10,border:4});
  assert.deepEqual(appearance({...profile,nexus:{portrait:11,border:5}}),{portrait:0,border:-1});
  assert.match(portraitHTML({...profile,nexus:{portrait:10,border:4}}),/frame4.webp/);
  assert.doesNotMatch(portraitHTML({nexus:{portrait:'<svg>',border:5}}),/svg|frame5/);
  assert.deepEqual(appearance({avatar:'🎲'}),{portrait:-1,border:-1});
});
