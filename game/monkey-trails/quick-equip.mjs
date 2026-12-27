// A reversible shortcut for a crew member. The explicit equipment picker
// remains the way to replace an item or move a copy from another companion.
import {equipmentSlots,ownedEquipmentCopies,equipmentLoadout} from './equipment-inventory.mjs';
import {GEAR} from './data.mjs';
import {monkeyPower} from './power.mjs';
import {equip} from './core.mjs';

export function suggestions(s,monkeyId){
  const p=s.collection?.[monkeyId];
  if(!p||!['trail','camp'].includes(s.run?.phase))return [];
  const pool=ownedEquipmentCopies(s).filter(c=>!c.ownerId&&GEAR[c.itemId]&&!c.protected);
  const current=equipmentLoadout(s,p),names=new Set(Object.keys(current).map(k=>GEAR[k]?.name));
  const plan=[];
  for(const slot of equipmentSlots(p)){
    if(p.equipment[slot])continue;
    let best;
    const power=monkeyPower(p,current);
    for(const {itemId,id,tier} of pool){
      const item=GEAR[itemId];
      if(names.has(item.name)||item.slot!==slot)continue;
      const gain=monkeyPower(p,{...current,[itemId]:tier})-power;
      if(!best||gain>best.gain||gain===best.gain&&tier>best.tier)best={id,itemId,slot,tier,gain};
    }
    if(!best||best.gain<0)continue;
    names.add(GEAR[best.itemId].name);
    current[best.itemId]=best.tier;
    plan.push(best);
  }
  return plan;
}
export function fillEmptySlots(s,monkeyId){
  const plan=suggestions(s,monkeyId);
  if(!plan.length)throw Error('No suitable spare gear for these empty slots.');
  for(const {id,slot} of plan)equip(s,id,monkeyId,slot);
  return plan;
}
