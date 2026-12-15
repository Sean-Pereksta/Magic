import assert from 'node:assert/strict';
import test from 'node:test';
import { MAPS,TOWERS,ENEMIES,isCompleteLoadout } from './battlefield.mjs';
import { choices, regionCards, displayCase, history, huntRecord, recap, presetMenu } from './menu.mjs';
import { buildingCells, buildingIcon, cabinet } from './menu.mjs';
import { readFileSync } from 'node:fs';

test('all buildings have a unique icon in the Armory, fallback model and loadout',()=>{
  assert.deepEqual([...buildingCells].sort(),Object.keys(TOWERS).sort());
  const catalog=cabinet('building','wall');
  const cells=new Set();
  for(const [i,id] of buildingCells.entries()){
    const art=buildingIcon(id);
    const pos=art.match(/style="([^"]+)"/)[1];
    assert.equal(pos,'--tile-x:'+i%8*100/7+'%;--tile-y:'+Math.floor(i/8)*100/3+'%');
    assert.ok(catalog.includes(art)&&displayCase('building',id).includes(art),id);
    cells.add(pos);
  }
  assert.equal(cells.size,32);
  assert.equal(buildingIcon('unknown'),'');
  const asset=readFileSync(new URL('./art/building-icons.webp',import.meta.url));
  assert.equal(asset.toString('ascii',8,12),'WEBP');
  assert.ok(asset.length>10000);
});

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
