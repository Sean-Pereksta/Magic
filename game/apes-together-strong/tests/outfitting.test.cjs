'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {loadEngine}=require('./performance-harness.cjs');
function arena(){const c=loadEngine(),g=new c.ATSGame('OUTFITTING');g.world.objects.clear();g.world._spatial.clear();g.world.sites.clear();g.world.ensure=()=>{};g.world.getSites=()=>[];g.world.terrain=()=>({biome:'forest',water:false});g.world.waterBlocked=()=>false;g.world.lineClear=()=>true;g.spawnSites=()=>{};g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e9;for(let i=0;i<8;i++)g.makeApe(i*3,20,'follow');g.command('settle');const s=g.settlements[0];s.wood=s.food=10000;s.attack=false;const w={id:s.id+'-shop',kind:'workShelter',x:50,y:0,stage:4,hp:250,maxHp:250};s.structures.push(w);g.syncIndexes();return {c,g,s,w,e:g.equipment}}
function ape(g,species='gorilla'){const a=g.makeApe(35,25,'follow');a.species=species;g.siege.balance(a,true);g.syncIndexes();return a}
function work(g,n){for(let i=0;i<n;i++){g.time++;g.equipment.tick(1)}}
function batch(o,item,ids,n='all',shop=false){return o.e.orderBatch(o.s.id,shop?o.w.id:o.s.id+':camp',item,ids,n)}

for(const royal of ['age1Royal','age2Royal'])test(royal+' reserves the King against other royal orders until cancelled or fitted',()=>{
 const o=arena(),{g,e,s,w,c}=o;g.progression.tier=2;
 assert.equal(batch(o,royal,['king'],1,true).ok,true);const wood=s.wood,food=s.food;
 assert.equal(e.orderBatch(s.id,w.id,'commandRoyal',['king']).ok,false);assert.equal(e.purchase(s.id,w.id,'armor').ok,false);assert.equal(s.wood,wood);assert.equal(s.food,food);
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));assert.equal(loaded.equipment.orderBatch(s.id,w.id,'commandRoyal',['king']).ok,false);assert.equal(loaded.settlement(s.id).wood,wood);
 e.cancelBatch(e.batches[0].id);assert.equal(batch(o,royal,['king'],1,true).ok,true);work(g,c.ATSOutfitItems[royal].seconds);assert.equal(g.king.outfit.royal,royal);assert.equal(e.purchase(s.id,w.id,'armor').ok,false);
});
test('paid legacy armor reserves the King without blocking followers and survives repeated saves',()=>{
 const o=arena(),{g,e,s,w,c}=o;g.king.equipment={armorLevel:1};g.king.maxHp=240;g.king.hp=200;
 e.queue.push({id:'old-paid',kind:'armor',actorId:'king',armorLevel:2,settlementId:s.id,workshopId:w.id,duration:35,progress:10,cost:{wood:220,food:260},createdAt:0});
 let loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(loaded.serialize())));
 assert.equal(loaded.equipment.queue.length,1);assert.equal(loaded.equipment.queue[0].progress,10);assert.equal(loaded.equipment.orderBatch(s.id,w.id,'commandRoyal',['king']).ok,false);
 const a=ape(loaded);assert.equal(loaded.equipment.orderBatch(s.id,s.id+':camp','basicArmor',[a.id],1).ok,true);work(loaded,25);assert.equal(loaded.equipment.armorPath(),'power');assert.equal(loaded.king.maxHp-loaded.king.hp,40);
});
test('camp and workshop royal armor preserve wounds through paid upgrades and saves',()=>{const o=arena(),{g,e,c}=o;g.king.hp=120;assert.equal(batch(o,'age1Royal',['king'],1).ok,true);work(g,16);assert.equal(g.king.maxHp,210);assert.equal(g.king.hp,170);assert.equal(batch(o,'age1Royal',['king'],1).ok,false);g.progression.tier=1;assert.equal(batch(o,'age2Royal',['king'],1,true).ok,true);work(g,26);assert.equal(g.king.maxHp,320);assert.equal(g.king.hp,280);const restored=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));assert.equal(restored.king.hp,280);assert.equal(restored.king.outfit.royal,'age2Royal')});

test('batch reserves supplies once, fits physical arrivals and cancels unused materials',()=>{const o=arena(),a=ape(o.g),b=ape(o.g);b.x=500;const wood=o.s.wood;assert.equal(batch(o,'basicArmor',[a.id,b.id,b.id],10).assigned,2);assert.equal(o.e.batches.length,1);assert.equal(o.s.wood,wood-24);assert.equal(batch(o,'basicArmor',[a.id],1).ok,false);work(o.g,6);assert.equal(a.outfit.body,'basicArmor');assert.equal(b.outfit,undefined);work(o.g,3);assert.equal(o.e.batches[0].progress,0);const x=b.x;o.g.navigation.beginFrame(o.g.time);o.e.updateApe(b,.1);assert.ok(b.x<x);o.e.cancelBatch(o.e.batches[0].id);assert.equal(o.s.wood,wood-12);assert.equal(o.e.batches.length,0)});

test('partial affordability and species restrictions prevent free or impossible gear',()=>{const o=arena(),a=ape(o.g,'gorilla'),b=ape(o.g,'capuchin'),free=ape(o.g);free.state='free';o.s.wood=13;o.s.food=100;const result=batch(o,'club',[a.id,b.id,free.id],10);assert.equal(result.assigned,2);assert.equal(o.s.wood,3);assert.equal(batch(o,'sling',[a.id]).ok,false);assert.equal(batch(o,'elite',[a.id],1,true).ok,false);assert.equal(batch(o,'ironwood',[a.id],1).ok,false)});

test('fitting pauses for raids, new orders, recall, hits and lost stations; ended game stays frozen',()=>{const o=arena(),a=ape(o.g);a.armyOrder={group:'first'};batch(o,'basicArmor',[a.id]);work(o.g,2);const b=o.e.batches[0];assert.equal(b.progress,2);o.s.attack=true;work(o.g,2);assert.equal(b.progress,2);o.s.attack=false;delete a.armyOrder;work(o.g,2);assert.match(o.e.batchState(b),/army orders/);assert.equal(b.progress,2);a.armyOrder={group:'first'};o.g.ended=true;work(o.g,2);assert.equal(b.progress,2)});

test('body armor and utility protection cap, heavy movement and actual stealth are distinct',()=>{const o=arena(),a=ape(o.g,'gorilla'),light=ape(o.g,'gibbon');const damage=20,hp=a.hp;const base=o.g.stealthFactor(a);o.e.fitItem(a,'royalHeavy');o.e.fitItem(a,'royalMantle');const m=o.g.outfitModifiers(a);assert.ok(m.reduction<=.33);assert.ok(m.speed<.9);assert.ok(o.g.stealthFactor(a)>base);o.g.hurt(a,damage,{x:-200,y:0,type:'melee'});assert.ok(a.hp>hp-damage);o.e.fitItem(light,'basicArmor');o.e.fitItem(light,'camo');assert.ok(o.g.outfitModifiers(light).stealth<.85);const old=o.g.outfitModifiers(a);o.e.fitItem(a,'basicArmor');assert.notEqual(o.g.outfitModifiers(a),old);assert.equal(a.outfit.body,'basicArmor');assert.equal(o.g.outfitModifiers(a).reduction,1-(1-.08)*(1-.06))});

test('weapons, shields, carry rigs and builder gear use real bounded mechanics',()=>{const o=arena(),a=ape(o.g),c=ape(o.g,'capuchin'),base=o.g.apeDamage(a,20),ranged=o.g.apeDamage(c,6);o.e.fitItem(a,'gauntlets');assert.ok(o.g.apeDamage(a,20)>base*1.4);o.e.fitItem(c,'sling');assert.equal(o.g.apeDamage(c,6),ranged*1.25);o.e.fitItem(a,'ironShield');a.dir=0;assert.equal(o.g.siege.absorb(a,50,{type:'bullet',x:a.x+100,y:a.y}),0);assert.equal(a.shield.hp,280);o.e.fitItem(a,'lumber');assert.equal(o.g.outfitCarry(a),24);o.e.fitItem(a,'builder');assert.equal(o.g.outfitModifiers(a).build,1.2);assert.equal(o.g.outfitCarry(a),16);assert.equal(a.outfit.utility,'builder')});

test('batches, loadouts, gear and durability survive repeated restores without refunds or healing',()=>{const o=arena(),a=ape(o.g),b=ape(o.g);o.e.fitItem(a,'basicArmor');o.e.fitItem(a,'buckler');a.shield.hp=33;o.e.saveLoadout('My guards',['basicArmor','basicArmor','club','scout']);assert.equal(o.e.loadouts['My guards'].items.length,3);batch(o,'club',[b.id]);work(o.g,2);let g=o.g;for(let i=0;i<3;i++)g=o.c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));assert.equal(g.apesById.get(a.id).outfit.body,'basicArmor');assert.equal(g.apesById.get(a.id).shield.hp,33);assert.equal(g.equipment.batches[0].progress,2);assert.equal(g.settlement(o.s.id).wood,o.s.wood);assert.equal(g.equipment.loadouts['My guards'].items[0],'basicArmor');work(g,2);assert.equal(g.apesById.get(b.id).outfit.weapon,'club')});

test('one thousand recipients produce one bounded batch, not one thousand jobs',()=>{const o=arena();while(o.g.apes.length<1000)ape(o.g);const ids=o.g.apes.map(a=>a.id);o.s.wood=o.s.food=100000;const result=batch(o,'vine',ids,'all');assert.equal(result.assigned,1000);assert.equal(o.e.batches.length,1);assert.equal(o.e.queue.length,0);o.e.tick(1);assert.ok(o.e.fitting.size<=4)});

test('medical packs consume one real food and cannot heal under nearby fire',()=>{const o=arena(),a=ape(o.g),b=ape(o.g);o.e.fitItem(a,'medical');b.hp-=10;const hp=b.hp,food=o.s.food;a.settlementId=o.s.id;o.g.apeGrid.rebuild(o.g.apes);o.g.humanGrid.rebuild([]);o.g.vehicleGrid.rebuild([]);o.g.time=20;o.e.tick(1);assert.equal(b.hp,hp+4);assert.equal(o.s.food,food-1);const h=o.g.makeHuman(a.x+20,a.y,null);o.g.humanGrid.rebuild([h]);o.g.time=25;o.e.tick(1);assert.equal(b.hp,hp+4);assert.equal(o.s.food,food-1)});

test('recall issued before a batch begins wins over pending fitting assignments',()=>{const o=arena(),a=ape(o.g);batch(o,'basicArmor',[a.id]);o.g.receiveHordeRecall(a,'field',30);work(o.g,2);assert.equal(o.e.batches[0].progress,0);assert.match(o.e.batchState(o.e.batches[0]),/orders/);assert.equal(o.e.updateApe(a,.1),false)});

test('legacy torches and deterministic royal appearance survive migration',()=>{const o=arena();for(let i=0;i<30;i++)ape(o.g,'gibbon').equipment={torch:true};const g=o.c.ATSGame.fromJSON(JSON.parse(JSON.stringify(o.g.serialize())));assert.equal(g.apes.filter(a=>a.equipment?.torch).length,30);assert.ok(g.equipment.lights().length<=24);assert.equal(g.king.tribeId,'ironback');assert.equal(g.king.appearanceVersion,2);assert.equal(g.tribe.id,'legacy')});

test('broken shields stop adding weight and may be replaced through paid fitting',()=>{const o=arena(),a=ape(o.g);o.e.fitItem(a,'log');assert.ok(o.g.outfitModifiers(a).speed<1);a.shield.hp=0;assert.equal(o.g.outfitModifiers(a).speed,1);assert.equal(o.e.outfitEligible(a,o.c.ATSOutfitItems.log),true);o.e.fitItem(a,'log');assert.equal(a.shield.hp,240);assert.equal(o.e.outfitEligible(a,o.c.ATSOutfitItems.log),false)});

test('governor reassigns paid gear after a death and preserves the remaining batch on reload',()=>{
 const o=arena(),{g,s,c}=o,a=ape(g),b=ape(g);
 s.governorId=g.apes[0].id;
 assert.equal(batch(o,'basicArmor',[a.id,b.id]).assigned,2);
 const wood=s.wood;
 a.hp=0;work(g,6);assert.equal(b.outfit.body,'basicArmor');
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 assert.equal(loaded.equipment.batches.length,1);
 work(loaded,8);
 assert.equal(loaded.equipment.batches.length,0);
 assert.equal(loaded.apes.filter(v=>v.outfit?.body==='basicArmor').length,2);
 assert.equal(loaded.settlement(s.id).wood,wood);
});
test('governed remote fittings leave troop orders intact and release the station while delivering',()=>{
 const o=arena(),{g,s,e}=o,a=ape(g),b=ape(g);
 s.governorId=g.apes[0].id;a.x=2000;
 batch(o,'basicArmor',[a.id]);batch(o,'club',[b.id]);
 a.armyOrder={group:'march'};work(g,12);
 assert.equal(b.outfit.weapon,'club');assert.equal(a.outfit,undefined);
 assert.equal(e.updateApe(a,.1),false);assert.equal(a.x,2000);
 work(g,17);assert.equal(a.outfit.body,'basicArmor');assert.equal(a.armyOrder.group,'march');
});
test('a pending fitting cannot downgrade a newly promoted armored leader',()=>{
 const o=arena(),a=ape(o.g),wood=o.s.wood;
 batch(o,'basicArmor',[a.id]);o.e.fitItem(a,'heavyArmor');work(o.g,7);
 assert.equal(a.outfit.body,'heavyArmor');assert.equal(o.s.wood,wood);assert.equal(o.e.batches.length,0);
});
