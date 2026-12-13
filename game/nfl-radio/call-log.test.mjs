import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createCallLog} from './call-log.mjs';

function play(gameId,key,text,wallclock){
  return {gameId,key,text,matchup:[gameId,'DET'],period:2,clock:'12:00',raw:{wallclock}};
}
const format=entry=>latest=>entry.gameId+' and Detroit. '+latest.text;

test('combined log sorts silent history by wall time and hands only new calls to speech in arrival order',()=>{
  const log=createCallLog();
  const first=play('KC','1','Punt.','2026-12-13T18:00:00Z');
  const second=play('GB','1','First down.','2026-12-13T18:01:00Z');
  const ids=['KC','GB'];
  assert.deepEqual(log.update('KC',[first],[],format),[]);
  assert.deepEqual(log.update('GB',[second],[],format),[]);
  assert.deepEqual(log.rows(ids).map(row=>row.text),['First down.','Punt.']);
  const pass=play('GB','2','Pass for five yards.');
  const run=play('KC','2','Run for two yards.');
  const [a]=log.update('GB',[second,pass],[pass],format);
  const [b]=log.update('KC',[first,run],[run],format);
  const rows=log.rows(ids);
  assert.equal(rows[0],b);
  assert.equal(rows[1],a);
  assert.equal(rows[0].text,'KC and Detroit. Run for two yards.');
  assert.equal(rows[1].text,'GB and Detroit. Pass for five yards.');
  assert.equal(new Set(rows.map(row=>row.key)).size,4);
  assert.equal(rows[3].status,'history');
  assert.deepEqual(log.rows(ids,entry=>entry.key==='2'),[b,a]);
  log.retain(['GB']);
  assert.deepEqual(log.rows(ids).map(row=>row.gameId),['GB','GB']);
});

test('a correction changes the queued and displayed words without a duplicate or a second announcement',()=>{
  const log=createCallLog();
  const run=play('KC','4','Run for nine yards.');
  const [pending]=log.update('KC',[run],[run],format);
  pending.status='queued';
  const updated={...run,text:'Run for eleven yards.'};
  assert.deepEqual(log.update('KC',[updated],[],format),[]);
  assert.deepEqual(log.rows(['KC']),[pending]);
  assert.equal(pending.text,'KC and Detroit. Run for eleven yards.');
  assert.equal(pending.status,'queued');
  const next=play('KC','5','Field goal.');
  const [fresh]=log.update('KC',[next],[next],format);
  assert.deepEqual(log.rows(['KC']),[fresh]);
});

test('the latest scoreboard-only play keeps its first observed clock until the drive arrives',()=>{
  const log=createCallLog();
  const now={...play('KC','1','Touchdown.'),period:null,clock:''};
  const [row]=log.update('KC',[now],[now],format,{lastKey:'1',period:2,clock:'10:22'});
  assert.equal(row.period,2);assert.equal(row.clock,'≈10:22');
  log.update('KC',[{...now}],[],format,{lastKey:'1',period:2,clock:'10:02'});
  assert.equal(row.clock,'≈10:22');
  log.update('KC',[{...now,period:2,clock:'10:26'}],[],format);
  assert.equal(row.clock,'10:26');
});
