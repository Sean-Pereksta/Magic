import test from 'node:test';
import assert from 'node:assert/strict';
import {appearance,earned,ladderStats,portraitHTML,placeGamePanels} from '../nexus-identity.mjs';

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

test('Nexus retains match reviews, profile cards and the game picker outside re-rendered panels',()=>{
  function node(id){
    return {id,children:[],setAttribute(){},append(...items){
      for(const item of items){
        if(item.parent)item.parent.children=item.parent.children.filter(child=>child!==item);
        item.parent=this;
        this.children.push(item);
      }
    }};
  }
  const ids=['matchConfirmations','profileRanks','ni-game-panels','ladderGame','leaderboardEntries','view-rankings'];
  const nodes=Object.fromEntries(ids.map(id=>[id,node(id)]));
  const previous=node('old'), card=node('card'), details=node('details'), heading=node('heading'), title=node('title'), featured=node('ni-featured');
  previous.append(nodes.matchConfirmations,card);
  card.append(nodes.profileRanks);
  details.append(heading,nodes.leaderboardEntries);
  heading.append(nodes.ladderGame);
  nodes['view-rankings'].append(featured);
  nodes.profileRanks.closest=()=>card;
  nodes.ladderGame.closest=()=>heading;
  nodes.ladderGame.value='chesswarlord';
  heading.closest=()=>details;
  heading.querySelector=()=>title;
  details.querySelector=()=>details.children[0];
  details.remove=()=>{details.gone=true;};
  placeGamePanels({getElementById:id=>nodes[id],createElement:node});
  assert.equal(previous.children.length,0);
  assert.equal(nodes['ni-game-panels'].children[0],nodes.matchConfirmations);
  assert.equal(nodes['ni-game-panels'].children[1],card);
  assert.equal(details.gone,true);
  const all=nodes['view-rankings'].children[1];
  assert.equal(all.id,'ni-all-boards');
  assert.equal(all.children[0],heading);
  assert.equal(all.children[1],nodes.leaderboardEntries);
  assert.equal(heading.children[0].value,'chesswarlord');
});
