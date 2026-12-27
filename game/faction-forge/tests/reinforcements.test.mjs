import test from 'node:test';
import assert from 'node:assert/strict';
import {RECRUITS,tickRecruits,recruitDeath,trackHeal,bunkerDamage,ramHit,interceptRocket} from '../reinforcements.js';
import {attackRange} from '../combat-rules.js';
import {LEGACY_DRAFT_CARDS} from '../drafting.js';
import {CARD_RARITY,RARITIES,rarityFor,draftWeight} from '../rarity.js';
import {forgePackCards,FORGE_PACKS,packEligibility} from '../packs.js';
import {FACTION_TROOPS,factionForTroop} from '../decks.js';
import {newProfile,ALL_TROOPS} from '../../../server/faction-forge/domain.cjs';
import {NEW_PORTRAITS} from '../painting.js';

const body=(type,x,y,p=0,props={})=>({type,id:type+'-'+x+'-'+y,x,y,p,range:1,hp:20,maxhp:20,cd:1200,...props});
const battle=(...units)=>({field:{startedAt:1000,units}});
const hooks={
  width:8,height:16,
  canMoveTo:(u,units,x,y)=>x>=0&&x<8&&y>=0&&y<16&&!units.some(t=>t.hp>0&&t.x===x&&t.y===y),
  applyDamage:(v,amount)=>v.hp-=amount
};

test('each catalog entry has one collection rarity and all nine portraits belong to legal recruits',()=>{
  assert.ok(LEGACY_DRAFT_CARDS.every(card=>RARITIES[rarityFor(card.key)]));
  assert.ok(draftWeight({key:'rifleman'})>draftWeight({key:'shieldcap'}));
  assert.ok(draftWeight({key:'shieldcap'})>draftWeight({key:'breachram'}));
  assert.ok(draftWeight({key:'breachram'})>draftWeight({key:'gravitytitan'}));
  assert.equal(CARD_RARITY.rifleman,'common');
  assert.equal(CARD_RARITY.shieldcap,'rare');
  assert.deepEqual(Object.keys(CARD_RARITY).sort(),[...ALL_TROOPS].sort());
  assert.deepEqual(Object.values(FACTION_TROOPS).flat().sort(),[...ALL_TROOPS].sort());
  assert.deepEqual(Object.keys(RECRUITS).sort(),[...NEW_PORTRAITS].sort());
  for(const [key,u] of Object.entries(RECRUITS))assert.equal(factionForTroop(key),u.faction);
});
test('packs vary, honor faction and lock status, and Epic never loses its Epic slot to a Legendary',()=>{
  const p=newProfile('u','Test');p.forgeDust=100;
  for(const pack of FORGE_PACKS){
    const first=new Set(),seen=new Set();
    for(let i=0;i<300;i++){
      const cards=forgePackCards(p,pack.id,'pack-'+i);
      assert.equal(cards.length,pack.draws);
      assert.equal(cards.reduce((n,c)=>n+c.quantity,0),pack.totalCards);
      first.add(cards[0].troopKey);
      for(const {troopKey:key} of cards){
        assert.ok(p.troops[key].unlocked);
        if(pack.faction)assert.equal(factionForTroop(key),pack.faction);
        seen.add(CARD_RARITY[key]);
      }
      if(pack.id==='epic')assert.ok(cards.some(c=>CARD_RARITY[c.troopKey]==='epic'));
    }
    assert.ok(first.size>4);
    assert.deepEqual([...seen].sort(),Object.keys(RARITIES).sort());
  }
  for(const k of ALL_TROOPS)if(CARD_RARITY[k]==='epic')p.troops[k].unlocked=false;
  assert.equal(packEligibility(p,'epic').available,false);
  assert.deepEqual(forgePackCards(p,'epic','no-epics'),[]);
});
test('rolls weight the tier independently of the number of units it contains',()=>{
  const p=newProfile('u','Test'),counts={};
  for(let i=0;i<25000;i++)for(const c of forgePackCards(p,'random-reinforcements','roll-'+i)){
    const r=CARD_RARITY[c.troopKey];counts[r]=(counts[r]||0)+1;
  }
  for(const [tier,{weight}] of Object.entries(RARITIES))assert.ok(Math.abs(counts[tier]/750-weight)<1,tier);
});
test('Flak spends its shot and cannot intercept during cooldown',()=>{
  const gun=body('flakgunner',1,2),target=body('rifleman',2,2),launcher=body('vrocket',4,6,1);
  const st=battle(gun,target,launcher);
  assert.ok(interceptRocket(launcher,target,1000,st,hooks));
  assert.equal(gun.nextAtk,2200);
  assert.equal(interceptRocket(launcher,target,4999,st,hooks),false);
  assert.ok(interceptRocket(launcher,target,5000,st,hooks));
});
test('Breach Ram stops at a blocker and damages both only on the third swing',()=>{
  const u=body('breachram',1,1),t=body('guardian',2,1,1),v=body('phaser',4,1,1);
  for(let i=0;i<3;i++)ramHit(u,t,battle(u,t,v),1000+i,hooks);
  assert.deepEqual([t.x,t.hp,v.hp],[3,17,17]);
});
test('Bunkers share one finite pool, never stack, and let melee through',()=>{
  const u=body('bunkertrooper',1,2),v=body('bunkertrooper',1,3);
  const squad=[1,2,3].map(x=>body('rifleman',x,4,0,{range:5}));
  const st=battle(u,v,...squad);
  tickRecruits(st,2900,hooks);assert.equal(st.field.bunkers,undefined);
  tickRecruits(st,3000,hooks);assert.equal(st.field.bunkers.length,1);
  assert.equal(bunkerDamage(st.field,squad[0],12,{range:1}),12);
  assert.equal(bunkerDamage(st.field,squad[0],12,{range:4}),6);
  assert.equal(bunkerDamage(st.field,squad[1],16,{range:4}),10);
  tickRecruits(st,5000,hooks);
  assert.equal(bunkerDamage(st.field,squad[2],12,{range:4}),12);
});
test('Eclipse never stacks below the minimum and releases range on expiry',()=>{
  const t=body('marksman',2,3,1,{range:6}),m=body('miner',2,4,1);
  tickRecruits(battle(body('eclipseweaver',1,1),body('eclipseweaver',2,1),t,m),2000,hooks);
  assert.deepEqual([attackRange(t,2000),attackRange(t,5000),attackRange(m,2000)],[4,6,1]);
});
test('The Shepherd revives one real body after two seconds with spent abilities intact',()=>{
  const u=body('soulshepherd',1,1),v=body('guardian',2,2,0,{hp:0,spent:true});
  const st=battle(u);
  recruitDeath({...v,summoned:true},st,1000,hooks);assert.ok(!u.soul);
  recruitDeath(v,st,1000,hooks);
  tickRecruits(st,2999,hooks);assert.equal(st.field.units.length,1);
  tickRecruits(st,3000,hooks);
  const returned=st.field.units[1];
  assert.equal(returned.hp,7);assert.ok(returned.spent&&returned.revived);
  const other=body('soulshepherd',2,1);
  recruitDeath({...returned,hp:0},battle(other),4000,hooks);assert.ok(!other.soul);
});
test('Gravity warns, respects occupied tiles and cannot drag large defenders',()=>{
  const u=body('gravitytitan',0,0),center=body('miner',3,4,1),t=body('medic',6,4,1),big=body('golem',3,6,1,{size:2});
  const st=battle(u,center,t,big);
  tickRecruits(st,2000,hooks);assert.equal(t.x,6);
  tickRecruits(st,3000,hooks);assert.deepEqual([t.x,t.hp,big.y],[5,18,6]);
});
test('Husk Eater shares no kills with a second Eater and cannot grow without bound',()=>{
  const a=body('huskeater',1,1),b=body('huskeater',3,1),st=battle(a,b);
  for(let i=0;i<10;i++)recruitDeath(body('hellspawn',1,2,0,{hp:0,summoned:i===0}),st,1000,hooks);
  assert.deepEqual([a.maxhp,b.maxhp],[32,35]);
});
test('Stalker ignores self-heals and tracks the first healer on cooldown',()=>{
  const a=body('scentstalker',1,1),m=body('medic',3,1,1),v=body('guardian',4,1,1),st=battle(a,m,v);
  trackHeal(m,m,st,1000,hooks);assert.ok(!a.prey);
  trackHeal(m,v,st,1200,hooks);trackHeal(v,m,st,1800,hooks);
  assert.deepEqual([a.prey,a.huntUntil,a.biteBonus],[m.id,5200,4]);
});
test('Luremaw cannot pull through a screen or reel past an occupied space',()=>{
  const u=body('luremaw',1,1),t=body('medic',6,1,1),s=body('guardian',3,1,1),st=battle(u,t,s);
  tickRecruits(st,2000,hooks);assert.equal(t.x,6);
  s.y=2;tickRecruits(st,2200,hooks);assert.equal(t.x,4);
  tickRecruits(st,3000,hooks);assert.equal(t.x,4);
});
