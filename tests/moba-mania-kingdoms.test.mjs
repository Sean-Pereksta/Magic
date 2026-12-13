import test from 'node:test';
import assert from 'node:assert/strict';
import {Game} from '../game/moba-mania/engine.mjs';
import {HEROES} from '../game/moba-mania/data.mjs';
import {combos} from '../game/moba-mania/combinations.mjs';
import {skybreaker} from '../game/moba-mania/wilds.mjs';

test('nine families rotate through mirrored camps with bounded, saved rewards',()=>{
  const g=new Game({seed:2}),h=g.player,types=new Set();
  for(const camp of g.campStates){
    for(let turn=0;turn<3;turn++){
      const group=g.units.filter(u=>u.alive&&u.campId===camp.id);
      assert.equal(group.length,3);types.add(group[0].subtype);
      for(const u of group)g.damage(u,99999,h);
      assert.equal(h.blessing.id,group[0].subtype);
      assert.equal(h.blessing.until,g.time+35);
      g.spawnCamp(camp);
    }
  }
  assert.equal(types.size,9);
  assert.deepEqual(Game.restore(g.serialize()).player.blessing,h.blessing);
});
test('Skybreaker is unique, warns before striking and gives a lane attacker and team buff',()=>{
  const g=new Game({seed:33});g.time=422;g.waveNumber=22;
  skybreaker(g);skybreaker(g);
  const bosses=g.units.filter(u=>u.subtype==='skybreaker');assert.equal(bosses.length,1);
  const u=bosses[0];u.aggroId=g.player.id;u.aggroUntil=440;u.slamIn=0;g.player.x=u.x-90;g.player.y=u.y;
  g.rebuildGrid();g.tickNeutral(u,.05);
  assert.equal(g.zones.filter(z=>z.type==='sky-storm'&&z.tickIn>0).length,5);
  g.damage(u,99999,g.player);
  assert(g.units.some(v=>v.subtype==='skybreaker'&&v.siege&&v.team===0));
  for(const hero of g.units.filter(v=>v.kind==='hero'))assert.equal(hero.blessing?.id,hero.team===0?'skybreaker':undefined);
});
test('late units stay in the same wave and exposed lanes receive a guard',()=>{
  const g=new Game({seed:5});g.time=220;g.waveNumber=11;
  for(const u of g.units)if(u.kind==='tower'&&u.team===1&&u.lane===2)u.alive=false;
  g.spawnWave(0);
  assert.equal(g.units.filter(u=>['archer','footman'].includes(u.kind)).length,15);
  for(const regiment of ['mage','standard','shield','siege','elite'])assert(g.units.some(u=>u.regiment===regiment));
});
test('ordered two-skill sequences trigger once, then respect cooldowns on every original hero',()=>{
  for(const [id,[keys,name]] of Object.entries(combos)){
    const g=new Game({hero:id,seed:72}),h=g.player;
    Object.assign(h,{level:8,x:1500,y:1100,mana:5000,maxMana:5000});
    g.rebuildGrid();
    const cast=key=>g.cast(h,'QERF'.indexOf(key),id==='solstice'?h:{x:1590,y:1100});
    for(const key of keys)assert(cast(key),id+' '+key);
    assert.equal(h.attunement.name,name,id);
    const ready=h.linkReady;g.time++;h.cooldowns.fill(0);
    for(const key of keys)cast(key);
    assert.equal(h.linkReady,ready);
    assert(HEROES[id].passive.description.includes(name));
  }
});
test('target preferences remain in range and never override a direct focus',()=>{
  const g=new Game({seed:81});const h=g.player;h.x=1580;h.y=1100;
  const far=g.units.find(u=>u.kind==='hero'&&u.team===1);
  far.x=1750;far.y=h.y;
  const near=g.addUnit('footman',1,1620,h.y);g.rebuildGrid();
  g.attackNearest(h,'hero');assert.equal(h.targetId,far.id);
  g.attackTarget(near.id);g.tickPlayer(h,.01,{});assert.equal(h.targetId,near.id);
  far.x=3100;g.attackNearest(h,'hero');assert.equal(h.targetId,near.id);
  assert.equal(g.attackNearest(h,'bogus'),false);
});
