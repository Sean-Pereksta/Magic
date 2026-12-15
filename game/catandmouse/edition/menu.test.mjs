import assert from 'node:assert/strict';
import test from 'node:test';
import { MAPS,TOWERS,ENEMIES,isCompleteLoadout } from './battlefield.mjs';
import { choices, regionCards, displayCase, history, huntRecord, recap, presetMenu } from './menu.mjs';

test('six strategies plus starter each equip a complete kit and classic excludes new buildings',()=>{
  const all=choices([],false);
  assert.equal(all.length,7);
  for(const [,kit] of all) assert.ok(isCompleteLoadout(kit));
  for(const [,kit] of choices([],true)) assert.ok(kit.every(id=>!TOWERS[id].hunt));
  assert.doesNotMatch(presetMenu([{name:'<script>',kit:all[0][1]}],false),/<script>/);
});

test('all map sizes select exactly one illustrated world, and every entry has a field note',()=>{
  for(const map of Object.values(MAPS)){
    const cards=regionCards(map);
    assert.equal(cards.match(/aria-pressed="true"/g)?.length,1);
    assert.equal(cards.match(/data-realm/g)?.length,6);
  }
  for (const key of Object.keys(ENEMIES)) assert.doesNotMatch(displayCase('enemy',key),/<p><\/p>/);
  for (const key of Object.keys(TOWERS)) assert.match(displayCase('building',key),/Cheese/);
});

test('record only discovered rooms plus result statistics, support classic history',()=>{
  const explored=new Uint8Array(160*160);
  const state={stats:{trail:[{x:1,y:1,kind:'build'}]},mapId:'grand-mill',wave:4,seed:'r',time:125090,explored,enemies:[],status:'lost',catHp:{hp:211}};
  assert.equal(huntRecord(state).rooms.length,0);
  explored.fill(1);
  const entry=huntRecord(state);
  assert.equal(entry.rooms.length,MAPS['grand-mill'].roomCount);
  assert.match(recap(entry), /2:05/);
  assert.match(recap(entry), /211/);
  assert.match(history({old:{map:'flour-mill',date:'2026-01-01',result:'lost',wave:1},new:entry}),/2 matches/);
});
