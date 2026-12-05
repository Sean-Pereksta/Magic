'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const {loadEngine}=require('./performance-harness.cjs');

function setup(){
 const c=loadEngine();
 c.ATSRenderer=class {};
 for(const name of ['outfit-art','regalia','arch-armor']){
  vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),c);
 }
 const g=new c.ATSGame('ARCH-ARMOR');
 return {c,g,equip:c.ATSArchArmor.equip};
}

test('promotion upgrades all species to the Sovereign kit and preserves injuries, other gear and saved health',()=>{
 const {c,g,equip}=setup(),expected=new Map();
 for(const species of ['gorilla','chimpanzee','orangutan','gibbon','mandrill','capuchin']){
  const a=g.makeApe(30,20,'follow'),s={governorId:a.id};
  a.species=species;
  g.siege.balance(a,true);
  g.equipment.fitItem(a,'basicArmor');
  g.equipment.fitItem(a,'buckler');
  a.regalia='glacier';
  a.hp-=12;
  const before=a.maxHp,guard=g.outfitModifiers(a).reduction;
  assert.equal(equip(g,s,a),true);
  assert.equal(a.outfit.body,'heavyArmor');
  assert.equal(a.outfit.shield,'buckler');
  assert.equal(a.regalia,'sovereign');
  assert.ok(a.maxHp>before);
  assert.ok(g.outfitModifiers(a).reduction>guard);
  assert.equal(a.maxHp-a.hp,12);
  assert.equal(c.ATSOutfitArt.marchFor(a),'march-armor-'+species+'-sovereign');
  expected.set(a.id,[a.maxHp,a.hp]);
  assert.equal(equip(g,s,a),true);
  assert.deepEqual([a.maxHp,a.hp],expected.get(a.id));
 }
 g.syncIndexes();
 const loaded=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
 for(const [id,health] of expected){
  const a=loaded.apesById.get(id);
  assert.deepEqual([a.maxHp,a.hp],health);
  assert.equal(a.regalia,'sovereign');
  assert.equal(a.outfit.body,'heavyArmor');
 }
});

test('promotion cannot outfit a different resident, the King, or a fallen governor',()=>{
 const {g,equip}=setup(),a=g.makeApe(30,20,'follow');
 assert.equal(equip(g,{governorId:g.king.id},g.king),false);
 assert.equal(equip(g,{governorId:'other'},a),false);
 a.hp=0;
 assert.equal(equip(g,{governorId:a.id},a),false);
 assert.equal(a.hp,0);
 assert.notEqual(a.regalia,'sovereign');
});
