import test from 'node:test';
import assert from 'node:assert/strict';
import {scoreRows,groupTotals,createFantasyTracker,playerLeaders} from './fantasy-board.mjs';
import {scoringWeights,fantasyBreakdown} from './player-stats.mjs';

const player={id:'1',team:'DET',name:'Receiver',hasStats:true,categories:{receiving:{YDS:'50',TD:'1',REC:'3'},puntReturns:{TD:'1'}}};
const bench={id:'2',name:'Runner',categories:{},hasStats:false};
const scoring={mode:'half',weights:scoringWeights('half')};
const games={
 statsByGame:new Map([['a',[player]],['b',[bench]]]),
 events:['a','b'].map(id=>({id,status:{type:{state:id==='a'?'in':'pre'}}})),
 history:id=>id==='a'?[{text:'A catch.',playerIds:['1']}]:[]
};
test('half and custom scoring support zero, negative, fractional and bounded values',()=>{
 assert.equal(fantasyBreakdown(player,'half').total,18.5);
 assert.equal(fantasyBreakdown(player,'custom',{rec:0,recYd:0.25,returnTD:-1}).total,17.5);
 assert.equal(scoringWeights('custom',{recYd:'',passTD:Infinity,int:3000}).recYd,0.1);
 assert.equal(scoringWeights('custom',{int:3000}).int,-2);
});
test('cross-game dashboard preserves missing stats, activity and latest player involvement',()=>{
 const rows=scoreRows(games,scoring);
 assert.equal(rows[0].latest,'A catch.');assert.equal(rows[1].points,null);
 assert.deepEqual(groupTotals(rows),{total:18.5,reported:1,remaining:1,live:1,done:0,stale:false});
 assert.equal(groupTotals([rows[1]]).total,null);
 assert.equal(playerLeaders(rows)[0].yards,50);
 assert.equal(scoreRows({...games,dataFailed:true},scoring)[0].stale,true);
});
test('timeline compares snapshots and keeps changes isolated by game and player',()=>{
 const tracker=createFantasyTracker(),rows=scoreRows(games,scoring);
 assert.deepEqual(tracker.track(rows),[]);
 const correction=[{...rows[0],points:17.2}];
 assert.equal(tracker.track(correction)[0].change,-1.3);
 assert.equal(tracker.track(correction).length,1);
 assert.deepEqual(tracker.track([{...rows[0],gameId:'other'}]),[]);
});
test('lead alerts only fire on changes with reported totals and fresh data',()=>{
 const tracker=createFantasyTracker(),side=total=>({reported:1,total});
 assert.equal(tracker.leadChange(side(8),side(10)),0);
 assert.equal(tracker.leadChange(side(10.1),side(10)),.1);
 assert.equal(tracker.leadChange(side(11),side(10)),0);
 assert.equal(tracker.leadChange(side(8),{...side(10),stale:true}),0);
 assert.equal(tracker.leadChange(side(8),side(10)),0);
 assert.equal(tracker.leadChange(side(8),side(5)),3);
});
