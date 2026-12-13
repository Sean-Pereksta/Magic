import test from 'node:test';
import assert from 'node:assert/strict';
import {editRotation,inRedZone,isClose,logoUrl,matchesFilter,teamColor,weekURL} from './games.mjs';

const current = {id:'a',state:'in',away:'DET',home:'KC',awayScore:'10',homeScore:'18'};
const event = situation => ({
  status:{type:{state:'in'}},
  competitions:[{competitors:[{team:{id:'1',abbreviation:'DET'}},{team:{id:'2',abbreviation:'KC'}}],situation}]
});
const slate = [current,{id:'b',state:'post',home:'NYJ',away:'NYG'},{id:'c',state:'pre',home:'PIT',away:'BAL'}];

test('A scoring opportunity must be on the opposing side with a live game',()=>{
  assert.equal(inRedZone(event({possession:'1',downDistanceText:'2nd & 5 at KC 20'})),true);
  assert.equal(inRedZone(event({possession:'1',possessionText:'DET 5'})),false);
  assert.equal(inRedZone(event({possession:'1',possessionText:'KC 21'})),false);
  assert.equal(inRedZone(event({possession:'9',possessionText:'KC 5'})),false);
  assert.equal(inRedZone(event({isRedZone:false,yardsToEndzone:5})),false);
  assert.equal(inRedZone(event({yardsToEndzone:12})),true);
  assert.equal(inRedZone({...event({isRedZone:true}),status:{type:{state:'post'}}}),false);
});
test('Score filters ignore missing values and do not classify games before kickoff',()=>{
  assert.equal(isClose(current),true);
  for (const awayScore of [null,'',undefined,'9']) assert.equal(isClose({...current,awayScore}),false);
  assert.equal(isClose({...current,state:'pre'}),false);
  for (const [key,index] of [['live',0],['completed',1],['upcoming',2],['my',1]]) {
    assert.deepEqual(slate.filter(g => matchesFilter(key,g,null,['b'])),[slate[index]]);
  }
});
test('Bulk selection preserves order, supports moves and never mutates the original',()=>{
  const saved = ['b','a'];
  const draft = editRotation(saved,slate,'favorites',['KC','BAL']);
  assert.deepEqual(draft,['b','a','c']);
  assert.deepEqual(editRotation(draft,slate,'up',[],'c'),['b','c','a']);
  assert.deepEqual(editRotation(draft,slate,'down',[],'c'),draft);
  assert.deepEqual(editRotation(draft,slate,'finished'),['a','c']);
  assert.deepEqual(editRotation(draft,slate,'toggle',[],'a'),['b','c']);
  assert.deepEqual(editRotation([],slate,'live'),['a']);
  assert.deepEqual(editRotation(draft,slate,'clear'),[]);
  assert.deepEqual(saved,['b','a']);
});
test('Alternate week requests use the season and week without changing the live endpoint',()=>{
  const url = new URL(weekURL(2026,3,2));
  assert.equal(url.pathname.endsWith('/nfl/scoreboard'),true);
  assert.deepEqual(Object.fromEntries(url.searchParams),{dates:'2026',seasontype:'3',week:'2'});
});
test('Team logos and colors have safe fallbacks',()=>{
  const game = {...current,awayTeam:{logo:'https://evil.espncdn.com.invalid/x',color:'purple;'},homeTeam:{color:'be0210'}};
  assert.equal(teamColor(game,'home'),'#be0210');
  assert.match(teamColor(game,'away'),/^#[a-f\d]{6}$/);
  assert.equal(logoUrl(game,'away'),'https://a.espncdn.com/i/teamlogos/nfl/500/det.png');
});
