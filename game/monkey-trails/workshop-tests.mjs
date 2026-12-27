import test from 'node:test';
import assert from 'node:assert/strict';
import {newSave,stats,validate,restart,GEAR} from './core.mjs';
import {snapshotTeam} from './social-combat.mjs';
import {LANDS} from './lands.mjs';
import {JOURNEY,recordJourney,claimDestination,journeyView} from './journeys.mjs';
import {inventorySprite,INVENTORY_ART} from './item-art.mjs';
import {objects} from './object-rects.mjs';
import {RELICS,SUPPLIES,MAX_RELIC,recipe,makeRecipe,normalizeWorkshop,fitRelic,removeRelic,pinRecipe,pinnedRecipe,relicBoost} from './workshop.mjs';

function setup(){
 const s=newSave('Forge','capuchin','practice',54),region=LANDS[0].id;
 recordJourney(s,region,JOURNEY);claimDestination(s,region,0,0);
 return s;
}
const reload=s=>{const out=JSON.parse(JSON.stringify(s));validate(out);return out;};

test('illustrations cover all original equipment and each workshop object without duplicate IDs',()=>{
  const ids=new Set(INVENTORY_ART);
  assert.equal(ids.size,160);
  for(const id of [...Object.keys(GEAR),...RELICS.map(r=>r.id),...SUPPLIES.map(x=>x.id)]){
    assert.ok(ids.has(id),id);
    assert.match(inventorySprite(id),/viewBox="\d+ \d+ \d+ \d+"/);
  }
  assert.equal(inventorySprite('unknown'), '');
  for(const [sheet,[w,h,...rects]]of Object.entries(objects)){
    assert.equal(rects.length,sheet.startsWith('items')?16:9);
    for(const [x,y,cx,cy] of rects){
      assert.ok(cx>0&&cy>0&&x>=0&&y>=0&&x+cx<=w&&y+cy<=h,sheet);
    }
  }
});

test('each of the thirteen lands yields its own relic, refinable through all five ranks',()=>{
 const s=setup(),p=s.run.monkey;
 s.run.fruit=10000;
 assert.equal(RELICS.length,LANDS.length);
 for(const d of RELICS){
   recordJourney(s,d.region,JOURNEY);
   const bank=s.meta.journeys[d.region];
   bank.stock=60;s.run.essence[d.element]=999;
   const noRelic=stats(p);
   for(let level=1;level<=MAX_RELIC;level++){
     const row=recipe(s,d.id);
     assert.ok(row.ready,d.name);
     assert.equal(row.rank,level);
     const before=bank.stock,essence=s.run.essence[d.element],fruit=s.run.fruit;
     makeRecipe(s,{id:d.id,sequence:row.sequence,wear:p.id});
     assert.equal(bank.stock,before-row.stock);
     assert.equal(s.run.fruit,fruit-row.fruit);
     assert.equal(s.run.essence[d.element],essence-row.essence);
     assert.equal(p.trailRelic.level,level);
     for(const [k,n]of Object.entries(relicBoost(p.trailRelic,p.types)))assert.equal(stats(p)[k],noRelic[k]+n);
   }
   assert.ok(recipe(s,d.id).maxed);
   assert.throws(()=>makeRecipe(s,{id:d.id,sequence:s.meta.workshop.sequence}));
   removeRelic(s,p.id);
   assert.deepEqual(stats(p),noRelic);
 }
 assert.equal(Object.keys(reload(s).meta.workshop.entries).length,13);
});

test('pinned plan, fitted item and ingredient receipts survive storage and the next expedition',()=>{
 const s=setup(),region=LANDS[0].id,id='relic0',p=s.run.monkey;
 const socialBefore=snapshotTeam(s);
 assert.equal(pinRecipe(s,id),true);
 const plan=recipe(s,id);assert.equal(pinnedRecipe(reload(s)).id,id);
 const order={id,sequence:plan.sequence,wear:p.id};
 makeRecipe(s,order);
 assert.equal(journeyView(s,region).stock,1);
 assert.deepEqual(snapshotTeam(s),socialBefore);
 const first=JSON.stringify(s);
 assert.throws(()=>makeRecipe(s,order));
 assert.equal(JSON.stringify(s),first);
 const loaded=reload(s);
 assert.equal(loaded.run.monkey.trailRelic.id,id);
 loaded.run.phase='dead';restart(loaded);
 assert.equal(loaded.collection[p.id].trailRelic.id,id);
 assert.equal(loaded.meta.workshop.entries[id].owner,p.id);
 assert.equal(journeyView(loaded).stock,1);
 assert.equal(pinnedRecipe(loaded).level,1);
});

test('batch recipes spend exactly their preview, reject stale commands and never touch ordinary equipment',()=>{
 const s=setup(),region=LANDS[0].id,gear=JSON.stringify(s.meta.gear);
 for(const d of SUPPLIES){
   s.meta.journeys[region].stock=100;s.run.fruit=100;
   const plan=recipe(s,d.id,region),old=s.run.items[d.id]||0;
   assert.equal(plan.canMake,10);
   const order={id:d.id,station:region,sequence:plan.sequence,count:3};
   for(const count of [0,-1,2.5,11,Infinity])assert.throws(()=>makeRecipe(s,{...order,count}));
   makeRecipe(s,order);
   assert.equal(s.run.items[d.id],old+3*d.quantity);
   assert.equal(s.run.fruit,100-3*d.fruit);
   assert.equal(journeyView(s).stock,100-3*d.stock);
   assert.throws(()=>makeRecipe(s,order),/changed/);
 }
 assert.equal(JSON.stringify(s.meta.gear),gear);
 assert.equal(reload(s).meta.workshop.sequence,SUPPLIES.length);
});

test('relic changes require an explicit transfer and never affect a battle in progress',()=>{
 const s=setup(),p=s.run.monkey,other=structuredClone(p);other.id='other';s.collection.other=other;
 makeRecipe(s,{id:'relic0',wear:p.id,sequence:0});
 assert.throws(()=>fitRelic(s,'relic0',other.id),/Confirm/);
 assert.equal(p.trailRelic.id,'relic0');
 fitRelic(s,'relic0',other.id,p.id);
 assert.equal(p.trailRelic,undefined);
 assert.equal(other.trailRelic.id,'relic0');
 s.run.phase='battle';
 assert.throws(()=>removeRelic(s,other.id));
 assert.throws(()=>fitRelic(s,'relic0',p.id,other.id));
 assert.throws(()=>makeRecipe(s,{id:'berry',sequence:1}));
 s.run.phase='trail';delete s.collection.other;
 p.trailRelic={id:'relic2',level:999};
 normalizeWorkshop(s);
 assert.equal(p.trailRelic,undefined);
 assert.equal(s.meta.workshop.entries.relic0.owner,null);
});
