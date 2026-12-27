import assert from 'node:assert/strict';
import test from 'node:test';
import {newSave,validate,equip,GEAR} from './core.mjs';
import {awardGearCopy,setEquipmentCopyFlag,equipmentLoadout} from './equipment-inventory.mjs';
import {suggestions,fillEmptySlots} from './quick-equip.mjs';
import {monkeyPower} from './power.mjs';

test('one tap fits spare, unprotected gear and preserves equipped copies and save health',()=>{
  const s=newSave('Kit','capuchin','practice',12),p=s.run.monkey;
  const ids=Object.keys(GEAR).slice(0,5);
  const copies=ids.map(x=>awardGearCopy(s,x).copyId);
  equip(s,copies[0],p.id,'weapon');
  setEquipmentCopyFlag(s,copies[1],'protected',true);
  const hp=p.hp,before=monkeyPower(p,equipmentLoadout(s,p)),planned=suggestions(s,p.id);
  assert.ok(planned.every(g=>g.id!==copies[1]&&g.slot!=='weapon'));
  assert.ok(planned.length>0);
  assert.deepEqual(fillEmptySlots(s,p.id),planned);
  assert.equal(p.equipmentCopies.weapon,copies[0]);
  assert.equal(p.equipmentCopies.armor,undefined);
  assert.equal(p.hp,hp);
  assert.equal(monkeyPower(p,equipmentLoadout(s,p)),before+planned.reduce((sum,x)=>sum+x.gain,0));
  validate(JSON.parse(JSON.stringify(s)));
});

test('quick equip respects ownership and combat locks',()=>{
  const s=newSave('Gear','capuchin','practice',17),p=s.run.monkey;
  const other=structuredClone(p);other.id='other';s.collection.other=other;
  equip(s,awardGearCopy(s,'fang').copyId,p.id,'weapon');
  assert.deepEqual(suggestions(s,other.id),[]);
  assert.throws(()=>fillEmptySlots(s,other.id));
  awardGearCopy(s,Object.keys(GEAR)[1]);
  s.run.phase='battle';
  assert.deepEqual(suggestions(s,other.id),[]);
  assert.throws(()=>fillEmptySlots(s,other.id));
});
