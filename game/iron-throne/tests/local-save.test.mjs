import test from 'node:test';
import assert from 'node:assert/strict';
import { packSave, unpackSave, writeLocalSave } from '../local-save.mjs';
import { parseSave } from '../core.mjs';
import { createGame } from './fixtures/legacy-game.mjs';

function device(limit){
  const slots=new Map();
  return {
    setItem(key,text){
      let used=text.length;
      for(const [id,slot] of slots)if(key!==id)used+=slot.length;
      if(used>limit)throw new DOMException('Full','QuotaExceededError');
      slots.set(key,text);
    },
    getItem(key){return slots.get(key);}
  };
}
test('small campaigns keep the legacy JSON format and the packed form restores the identical campaign',()=>{
  const raw=JSON.stringify(createGame(321)),storage=device(raw.length+20);
  assert.equal(writeLocalSave(storage,'home',raw),raw);
  assert.equal(unpackSave(storage.getItem('home')),raw);
  const stored=packSave(raw);
  assert.ok(stored.length<raw.length/3);
  assert.deepEqual(parseSave(unpackSave(stored)),parseSave(raw));
});
test('an occupied origin can hold a long campaign alongside the untouched second slot',()=>{
  const text=JSON.stringify({title:'Kael’s ⚔️ notes — 船 ⛵',body:'river mouth at 12,23\n'.repeat(270000)});
  const storage=device(5242880);
  const previous=JSON.stringify(createGame(44));
  storage.setItem('east',previous);
  assert.throws(()=>storage.setItem('home',text),{name:'QuotaExceededError'});
  const saved=writeLocalSave(storage,'home',text);
  assert.equal(saved,storage.getItem('home'));
  assert.equal(unpackSave(saved)===text,true);
  assert.equal(storage.getItem('east')===previous,true);
});
test('quota retry only replaces one complete slot and never conceals an unrelated storage error',()=>{
  const raw=JSON.stringify({letter:'Wintermere '.repeat(1500)}),storage=device(9000);
  const value=writeLocalSave(storage,'ash',raw);
  assert.notEqual(value,raw);
  assert.equal(unpackSave(value),raw);
  const tooSmall=device(12);
  tooSmall.setItem('ash','original');
  assert.throws(()=>writeLocalSave(tooSmall,'ash',raw),{name:'QuotaExceededError'});
  assert.equal(tooSmall.getItem('ash'),'original');
  let calls=0;
  assert.throws(()=>writeLocalSave({setItem(){calls++;throw Error('unavailable');}},'ash',raw),/unavailable/);
  assert.equal(calls,1);
});
test('bounded decoding rejects truncated runs, impossible offsets and oversized allocations',()=>{
  const packed=packSave(JSON.stringify({name:'a'.repeat(500000)}));
  assert.throws(()=>unpackSave(packed.slice(0,-1)));
  for(const malformed of ['IT-LZ1:99000000:x','IT-LZ1:0:','IT-LZ1:4:'+String.fromCharCode(260,2),'IT-LZ1:1:AB','IT-LZ1:4:a'+String.fromCharCode(260)]){
    assert.throws(()=>unpackSave(malformed),/Damaged/);
  }
});
test('UTF-8, literal control escapes and repeated fragments that straddle a buffer boundary remain exact',()=>{
  let seed=88;
  const text=Array.from({length:180000},(_,i)=>{
    seed=(Math.imul(1664525,seed)+1013904223)>>>0;
    return i%7===0?'☘️🎶':String.fromCharCode(seed&65535);
  }).join('');
  const raw=JSON.stringify([text,text.slice(52),text,'\u0000\r\t']);
  assert.equal(unpackSave(packSave(raw))===raw,true);
});
