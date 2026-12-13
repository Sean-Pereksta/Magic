import test from 'node:test';
import assert from 'node:assert/strict';
import {move,restore,snapshot} from './preferences.mjs';

test('reordering keeps all items, clamps out-of-range drops and leaves source untouched',()=>{
 const before=['field','scores','players'];
 assert.deepEqual(move(before,2,0),['players','field','scores']);
 assert.deepEqual(move(before,0,2),['scores','players','field']);
 assert.equal(move(before,2,3),before);
 assert.equal(move(before,-1,0),before);
 assert.deepEqual(before,['field','scores','players']);
});

test('profiles round-trip raw strings and JSON, clear unset values, and isolate leagues',()=>{
 const store=new Map([['nfl-dial:rotation','["x"]'],['nfl-dial:fantasy','half'],['nfl-dial:voice','{"style":"brief"}'],['college-dial:rotation','["y"]']]);
 const storage={getItem:k=>store.get(k)??null,setItem:(k,v)=>store.set(k,v),removeItem:k=>store.delete(k)};
 const profile=snapshot(storage);
 store.set('nfl-dial:rotation','[]');
 store.set('nfl-dial:fantasy','ppr');
 store.set('nfl-dial:player-groups','{}');
 store.set('nfl-dial:profiles','[]');
 restore(storage,{...profile,profiles:'delete',schedule:'wrong'});
 assert.equal(store.get('college-dial:rotation'),'["y"]');
 assert.equal(store.get('nfl-dial:rotation'),'["x"]');
 assert.equal(store.get('nfl-dial:fantasy'),'half');
 assert.equal(store.get('nfl-dial:profiles'),'[]');
 assert.equal(store.has('nfl-dial:player-groups'),false);
 assert.equal(store.has('nfl-dial:schedule'),false);
 assert.deepEqual(snapshot(storage),profile);
});
