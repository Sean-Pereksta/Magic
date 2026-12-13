import assert from 'node:assert/strict';
import test from 'node:test';
import {Game} from '../game/moba-mania/engine.mjs';
import {OnlineMatch} from '../game/moba-mania/online-match.mjs';
import {HEROES} from '../game/moba-mania/data.mjs';
import {ITEMS, ITEM_BY_ID, equipped, slots, saleState, purchaseState} from '../game/moba-mania/items.mjs';
import {itemPlan, previewItem} from '../game/moba-mania/profile.mjs';

function arena(id='arc'){
  const g=new Game({seed:13,hero:id}),h=g.player;
  h.gold=100000;
  const enemy=g.units.find(u=>u.kind==='hero'&&u.team!==h.team);
  const friend=g.units.find(u=>u.kind==='hero'&&u.team===h.team&&u!==h);
  Object.assign(h,{x:1490,y:1100});Object.assign(friend,{x:1490,y:1100});
  Object.assign(enemy,{x:1530,y:1100,hp:1e5,maxHp:1e5});
  g.rebuildGrid();
  return {g,h,enemy,friend};
}
function forge(g,h,id){
  const plan=itemPlan(h,id);
  for(const piece of plan.remaining)assert(g.buyItem(h,piece.id),piece.id);
  return plan.cost;
}

test('each mythic builds in a single slot, survives restore and sells for 70% of total cost',()=>{
  for(const mythic of ITEMS.filter(i=>i.tier===5)){
    const {g,h}=arena();
    const before=h.gold,preview=previewItem(g,h,mythic.id);
    assert.equal(h.items.length,0);
    const cost=forge(g,h,mythic.id);
    assert.equal(before-h.gold,cost);
    assert.equal(h.maxHp,preview.after.hp);
    assert.equal(h.attackRate,preview.after.attackInterval);
    assert.deepEqual(equipped(h),[mythic]);
    const restored=Game.restore(g.serialize());
    assert.equal(slots(restored.player).mythic,mythic);
    assert(restored.sellItem(restored.player,mythic.id));
    assert.deepEqual(restored.player.items,[]);
    assert.equal(restored.player.gold,before-cost+Math.floor(cost*7/10));
    assert.equal(restored.sellItem(restored.player,mythic.id),false);
  }
});
test('shared components survive a branch sale without refunding the same cost twice',()=>{
  const {g,h}=arena();
  forge(g,h,'crimson-relic');forge(g,h,'phoenix-crown');
  assert(!g.sellItem(h,'ruby-heart'));
  const before=h.gold,refund=saleState(h,'crimson-relic').refund;
  assert(g.sellItem(h,'crimson-relic'));
  assert.equal(h.gold,before+refund);
  assert(h.items.includes('ruby-heart'));
  assert.equal(saleState(h,'phoenix-crown').refund,Math.floor(itemPlan(null,'phoenix-crown').cost*7/10));
});
test('slot, Mythic and undo limits are enforced by the simulation',()=>{
  const {g,h}=arena();
  for(const id of ['phoenix-heart','titans-gauntlet','sand-clock','blue-flask','oak-idol','blood-fang','swift-boots'])forge(g,h,id);
  assert.equal(slots(h).gear,6);assert.equal(slots(h).boots,true);
  assert.equal(purchaseState(h,'spark-crystal').ok,false);
  assert.equal(purchaseState(h,'sunbreaker').ok,false);
  assert(g.undoPurchase(h,'swift-boots'));assert(!g.undoPurchase(h,'swift-boots'));
  assert(g.buyItem(h,'wind-striders')===false);
  forge(g,h,'wind-striders');
  assert(!g.undoPurchase(h,'phoenix-heart'));
  g.time+=.1;assert(!g.undoPurchase(h,'wind-striders'));
  h.hp=10;assert(!g.sellItem(h,'phoenix-heart'),'cannot cycle gear to heal');
});
test('online command identity, unused refund, expiration and resale are authoritative',()=>{
  const m=new OnlineMatch({seed:1,roster:[
    [{hero:'arc',playerId:'a'},{hero:'druid',playerId:'b'},{hero:'angel'}],
    [{hero:'dragon'},{hero:'seraph'},{hero:'ranger'}]
  ]});
  const h=m.players.get('a');h.gold=100;
  const command=(type,id='ruby-heart',player='a')=>m.command(player,{type,id,refund:99999});
  assert(!command('buy','__proto__'));
  assert(command('buy'));assert(!command('sell','ruby-heart','b'));
  m.advance(.1);
  assert(command('undoBuy'));assert.equal(h.gold,100);
  assert(!command('undoBuy'));assert(command('buy'));
  m.game.time+=5;
  assert(!command('undoBuy'));assert(command('sell'));assert.equal(h.gold,70);
});
test('all bots can complete a capstone and respect slots',()=>{
  for(const hero of Object.keys(HEROES)){
    const {g,h}=arena(hero);h.bot=true;
    let steps=0;
    while(steps<80&&g.botShop(h))steps++;
    assert(steps<80);
    assert(slots(h).gear<=6);
    assert.equal(equipped(h).filter(i=>i.tier===5).length,1,hero);
    assert.equal(h.gold,100000-h.items.reduce((n,id)=>n+ITEM_BY_ID[id].cost,0));
  }
});
test('phoenix ward prevents one lethal hit and the cooldown survives a save',()=>{
  const {g,h,enemy}=arena();
  forge(g,h,'phoenix-heart');
  g.damage(h,h.maxHp*2,enemy);
  assert(h.alive);assert.equal(h.hp,Math.ceil(h.maxHp*.15));
  const restored=Game.restore(g.serialize());
  restored.damage(restored.player,1e6,restored.units.find(u=>u.id===enemy.id));
  assert(!restored.player.alive);
});
test('armor, magic resistance and healing reduction modify real combat',()=>{
  const {g,h,enemy}=arena();
  forge(g,h,'mountain-heart');forge(g,h,'moon-mirror');
  assert.equal(g.damage(h,100,enemy),90);
  assert.equal(g.damage(h,100,enemy,'magic'),88);
  enemy.gold=10000;forge(g,enemy,'wilt');
  g.damage(h,10,enemy);
  assert.equal(g.heal(h,100),65);
});
test('summon rally affects nearby owned summons and has one shared cooldown',()=>{
  const {g,h,enemy,friend}=arena('grubnak');
  forge(g,h,'horde-crown');
  const pet=owner=>g.addUnit('summon',0,h.x,h.y,{ownerId:owner.id});
  const a=pet(h),b=pet(h),other=pet(friend);
  g.damage(enemy,5,a,'physical',false,{basic:true});
  assert.equal(a.status.guard.factor,.82);assert.equal(b.status.haste.attack,.20);
  assert(!other.status.guard);
  const late=pet(h);g.damage(enemy,5,b,'physical',false,{basic:true});
  assert(!late.status.haste);
});
test('a sixth-slot forge charges every missing part atomically, and undo restores exactly those parts',()=>{
  const {g,h}=arena();
  for(const id of ['guardian-plate','blood-fang','spark-crystal','iron-edge','oak-idol','blue-flask'])forge(g,h,id);
  const start=[...h.items],plan=itemPlan(h,'phoenix-heart');
  assert.equal(plan.next.id,'sovereign-aegis');
  const state=purchaseState(h,plan.next.id);
  assert.deepEqual(state.materials,['sun-charm']);
  assert.equal(state.cost,ITEM_BY_ID['sun-charm'].cost+ITEM_BY_ID['sovereign-aegis'].cost);
  h.gold=state.cost-1;
  assert(!g.buyItem(h,plan.next.id));assert.deepEqual(h.items,start);
  h.gold++;
  assert(g.buyItem(h,plan.next.id));assert.equal(h.gold,0);
  assert.equal(slots(h).gear,6);assert(h.items.includes('sun-charm'));
  assert(g.undoPurchase(h,plan.next.id));
  assert.deepEqual(h.items,start);assert.equal(h.gold,state.cost);
});
