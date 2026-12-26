import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createGame} from './fixtures/legacy-game.mjs';
import {onlineGame, activateForTest} from './fixtures/online-game.mjs';
import {kingdom,parseSave} from '../core.mjs';
import {applyCommand} from '../multiplayer-commands.mjs';
import {splitCampaign} from '../multiplayer-state.mjs';
import {commitDeal,validateIntent,deliverPledge} from '../diplomacy.mjs';
import {advanceMarriageInvitations,openMarriageInvitation,declineMarriageInvitation,discussMarriage,marriageReadiness} from '../marriage.mjs';
import {courtBrief} from '../court-brief.mjs';
const human='ashen',host='wintermere';
function suitable(s=createGame(),from=host,to=human){
  kingdom(s,to).resources.gold=1500;
  for(let t=2;t<=10;t+=2){
    s.turn=t;
    assert.equal(commitDeal(s,from,validateIntent({type:'PROMISE',giveAmount:60,duration:2}),to).ok,true);
    assert.equal(deliverPledge(s,s.pledges.at(-1).id,to).ok,true);
  }
  s.treaties.push({id:'ally',type:'alliance',parties:[from,to],expires:50});
  return s;
}
test('an earned invitation is unique, sits above letters and never skips deliberation',()=>{
  const s=suitable();
  advanceMarriageInvitations(s);advanceMarriageInvitations(s);
  const invite=openMarriageInvitation(s,human,host);
  assert.equal(invite.expires,14);assert.equal(s.royalBonds.invitations.length,1);
  assert.equal(courtBrief(s,human,host).first.action,'family');
  assert.equal(marriageReadiness(s,host).status,'not-discussed');
  assert.deepEqual(parseSave(JSON.stringify(s)).royalBonds,s.royalBonds);
  const intro='Let us discuss the marriage between my son and your daughter.';
  assert.equal(discussMarriage(s,host,intro).rounds,1);
  assert.equal(openMarriageInvitation(s,human,host),undefined);
  assert.equal(discussMarriage(s,host,intro).rounds,1);
  assert.equal(marriageReadiness(s,host).status,'building');
  s.turn++;assert.equal(discussMarriage(s,host,intro).rounds,2);
  assert.equal(marriageReadiness(s,host).status,'ready');assert.equal(s.royalBonds.marriages.length,0);
});
test('decline is idempotent, recorded against the current invitation and observed for ten turns',()=>{
  const s=suitable();advanceMarriageInvitations(s);
  assert.equal(declineMarriageInvitation(s,human,host,9).ok,false);
  assert.equal(declineMarriageInvitation(s,human,host,10).ok,true);
  assert.equal(declineMarriageInvitation(s,human,host,10).ok,false);
  s.turn=19;advanceMarriageInvitations(s);
  assert.equal(openMarriageInvitation(s,human,host),undefined);
  s.turn++;advanceMarriageInvitations(s);assert.equal(openMarriageInvitation(s,human,host).turn,20);
  assert.equal(declineMarriageInvitation(s,human,host,10).ok,false);
  discussMarriage(s,host,'I decline the match.');
  assert.equal(s.royalBonds.invitations[0].status,'declined');assert.deepEqual(s.royalBonds.negotiations,{});
});
test('no summons for a young relationship or a court without common interests, legacy saves migrate safely',()=>{
  const s=createGame();advanceMarriageInvitations(s);assert.deepEqual(s.royalBonds.invitations,[]);
  delete s.royalBonds.invitations;assert.deepEqual(parseSave(JSON.stringify(s)).royalBonds.invitations,[]);
  const a=suitable();a.treaties=[];advanceMarriageInvitations(a);assert.deepEqual(a.royalBonds.invitations,[]);
  const b=suitable();advanceMarriageInvitations(b);b.royalBonds.invitations[0].expires=400;
  assert.throws(()=>parseSave(JSON.stringify(b)),/Damaged royal marriage/);
});
test('family invitations stay private and only the invited seat may decline',()=>{
  const {state:s,meta:m}=onlineGame(2),from='thornwall',to='wintermere';
  suitable(s,from,to);advanceMarriageInvitations(s);
  assert.equal(s.royalBonds.invitations.length,1);
  const split=splitCampaign(s);
  assert.deepEqual(split.world.royalBonds.invitations,[]);
  assert.deepEqual(split.privateByHouse.ashen.view.royalBonds.invitations,[]);
  assert.equal(split.privateByHouse.wintermere.view.royalBonds.invitations[0].from,from);
  function decline(id){
    activateForTest(s,m,id);
    return applyCommand(s,m,{id:'reply-'+id,clientId:'invite-fixture',sequence:1,uid:m.seats[id].uid,actorHouseId:id,
      turn:s.turn,stateVersion:m.stateVersion,epoch:m.epoch,activationId:m.activationId,type:'declineMarriage',args:{targetHouseId:from,turn:s.turn}});
  }
  assert.equal(decline('ashen').ok,false);assert.equal(decline(to).ok,true);
});
