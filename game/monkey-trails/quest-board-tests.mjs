import {test} from 'node:test';
import assert from 'node:assert/strict';
import * as C from './core.mjs';
import * as Board from './quest-board.mjs';
import {boardRoom,quickBoard,atlas,lockedRegion} from './quest-ui.mjs';
import {LANDS} from './lands.mjs';
import * as World from './living-world.mjs';
import {journeyView,claimDestination} from './journeys.mjs';
import {localEvents} from './local-events.mjs';
import {career} from './trail-ledger.mjs';

function ready(){
 const s=C.newSave('Cliffs','langur','practice',86);
 C.advance(s,405,0,405);
 return s;
}
test('all regions have one board, seven story steps, three rotating side quests, three challenges and a milestone',()=>{
 const s=C.newSave('Books','macaque','practice',43);
 assert.match(quickBoard(s),/quest-board/);
 assert.equal(Board.questBoard(s,LANDS[12].id).open,false);
 s.world.totalDistance=310000;C.landProgress(s);
 for(const land of LANDS){
   const board=Board.questBoard(s,land.id);
   assert.equal(board.open,true);
   assert.equal(board.story.steps.length,7);
   assert.equal(board.tasks.filter(r=>r.kind==='chapter').length,1);
   assert.equal(board.tasks.filter(r=>r.kind==='side').length,3);
   assert.equal(board.tasks.filter(r=>r.kind==='challenge').length,3);
   assert.equal(board.tasks.filter(r=>r.kind==='milestone').length,1);
   assert.equal(board.trail.filter(r=>r.kind==='contract').length,3);
   for(const tab of ['quests','trail','places']){
     const html=boardRoom(s,board,tab);
     assert.ok(html.includes(land.name));
     assert.doesNotMatch(html,/undefined|NaN/);
   }
 }
});
test('the atlas separates shared rewards, previews locked lands and never creates save entries',()=>{
 const s=ready(),p=C.landProgress(s),before=structuredClone(s);
 const html=atlas(s,p,n=>Math.ceil(n/1000)+' km');
 const b=Board.questBoard(s);
 assert.equal((html.match(/class="land-tile /g)||[]).length,13);
 assert.ok(html.includes(b.tasks.filter(t=>t.ready).length+' rewards ready'));
 assert.ok(html.includes(b.trail.filter(t=>t.ready).length+' trail reward'));
 for(const land of LANDS.slice(1)){
   const page=lockedRegion(s,p,land,n=>Math.ceil(n/1000)+' km','');
   assert.ok(page.includes(land.name));
   assert.doesNotMatch(page,/land-select|undefined|NaN/);
   assert.ok(page.includes('data-object="relic'+LANDS.indexOf(land)+'"'));
 }
 assert.deepEqual(s,before);
});
test('Claim all pays the exact displayed set once and leaves visit and event choices alone',()=>{
 const s=ready(),id=s.world.activeLand,b=Board.questBoard(s);
 assert.ok(b.ready.length>=3);
 const baseSeeds=career(s).seeds,fruit=s.run.fruit,visits=journeyView(s).waiting,keys=b.ready.map(t=>t.key);
 assert.ok(visits>=1);
 const html=boardRoom(s,b);
 assert.ok(html.indexOf('board-all')<html.indexOf('board-tab'));
 const receipts=Board.collectBoard(s,id,keys);
 assert.equal(receipts.length,keys.length);
 assert.equal(s.run.fruit,fruit+receipts.reduce((n,r)=>n+(r.grant.fruit||0),0));
 assert.equal(career(s).seeds,baseSeeds+receipts.reduce((n,r)=>n+(r.grant.seeds||0),0));
 assert.equal(journeyView(s).waiting,visits);
 assert.equal(s.run.monkey,s.collection[s.run.activeId]);
 assert.equal(localEvents(s)[0].waiting,0);
 const snapshot=JSON.stringify(s);
 assert.throws(()=>Board.collectBoard(s,id,keys),/changed/);
 assert.equal(JSON.stringify(s),snapshot);
 claimDestination(s,id,0,1);assert.equal(localEvents(s)[0].waiting,1);
 assert.equal(journeyView(s).waiting,visits-1);
 const restored=JSON.parse(JSON.stringify(s));C.validate(restored);
 assert.ok(Board.questBoard(restored).ready.every(t=>!keys.includes(t.key)));
});
test('a stale, duplicate, locked, or mid-fight claim changes no inventory or progress',()=>{
 const s=ready(),id=s.world.activeLand,b=Board.questBoard(s),[one,two]=b.ready.map(t=>t.key);
 const before=JSON.stringify(s);
 assert.throws(()=>Board.collectBoard(s,id,[one,one]));
 assert.throws(()=>Board.collectBoard(s,id,[one,'invented']));
 assert.throws(()=>Board.collectBoard(s,LANDS.at(-1).id,[one]));
 assert.equal(JSON.stringify(s),before);
 Board.collectBoard(s,id,[one]);
 const snapshot=JSON.stringify(s);
 assert.throws(()=>Board.collectBoard(s,id,[two,one]));
 assert.equal(JSON.stringify(s),snapshot);
 s.run.phase='battle';assert.throws(()=>Board.collectBoard(s,id,[two]),/trail/);
 s.run.phase='camp';assert.ok(Board.collectBoard(s,id,[two])[0].reward);
});
test('pins use the real ledgers and stay pinned after the board is closed',()=>{
 const s=C.newSave('Cliffs','capuchin','practice',81),land=s.world.activeLand;
 for(const kind of ['challenge','chapter','side','journal']){
   const item=Board.questBoard(s).rows.find(q=>q.kind===kind&&!q.complete);
   assert.equal(Board.trackOnBoard(s,land,item.key),true);
   assert.equal(Board.questBoard(s).rows.find(q=>q.key===item.key).tracked,true);
   assert.equal(Board.trackOnBoard(s,land,item.key),false);
   assert.equal(Board.questBoard(s).rows.find(q=>q.key===item.key).tracked,false);
 }
});
test('a new quest in a rotating slot cannot be collected by an older receipt',()=>{
 const s=ready(),b=Board.questBoard(s),id=b.land.id,side=b.ready.find(t=>t.kind==='side');
 const previous=World.rotatingSideQuests(s).find(q=>q.id===side.id);
 Board.collectBoard(s,id,[side.key]);
 const next=World.rotatingSideQuests(s).find(q=>q.slot===previous.slot);
 assert.equal(next.generation,previous.generation+1);
 assert.throws(()=>Board.collectBoard(s,id,[side.key]),/changed/);
});
