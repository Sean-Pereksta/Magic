import test from 'node:test';
import assert from 'node:assert/strict';
import {newProfile,settle} from './domain.cjs';
test('Faction Forge preserves a ranked peak on demotion, with ranked-only counts',()=>{
  const p=newProfile('alice','Alice',2012), session={
    id:'s',phase:'game-over',serverValidated:true,mode:'pvp',ranked:true,winnerSide:1,
    participants:['alice','bob'],ratingDecision:{counted:true,delta:[-25,25]}
  };
  const {profile}=settle(p,session,0,{opponentUid:'bob'});
  assert.equal(profile.crowncouncilElo,1987);
  assert.deepEqual(profile.crowncouncilRanked,{bestRating:2012,games:1,wins:0});
  const next=settle(profile,{...session,id:'t',ranked:false},0,{opponentUid:'bob'});
  assert.deepEqual(next.profile.crowncouncilRanked,profile.crowncouncilRanked);
});

