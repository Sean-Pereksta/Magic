import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Game} from '../game/moba-mania/engine.mjs';
import {WORLD} from '../game/moba-mania/data.mjs';
import {OnlineMatch,applyOnlineSnapshot} from '../game/moba-mania/online-match.mjs';
import {WAYPOINTS,inCurrent} from '../game/moba-mania/waypoints.mjs';

const moveTo=(h,site)=>Object.assign(h,{x:site.x,y:site.y});
test('rotated terrain sites sit clear of brush and obstacles',()=>{
  for(const site of WAYPOINTS){
    assert.ok(WAYPOINTS.some(other=>other.kind===site.kind&&other.x+site.x===WORLD.width&&other.y+site.y===WORLD.height));
    for(const o of [...WORLD.obstacles,...WORLD.brush])assert.ok(Math.hypot(site.x-o.x,site.y-o.y)>site.r+o.r);
  }
});
test('groves wait for combat to end, share a cooldown and resume from saved matches',()=>{
  const game=new Game({seed:214}),h=game.player;
  moveTo(h,WAYPOINTS[0]);h.hp=h.maxHp*.5;h.mana=10;h.lastDamageAt=0;
  game.update(.05);assert.equal(h.hp,h.maxHp*.5);
  h.lastDamageAt=-4;
  game.update(.05);assert.ok(Math.abs(h.hp-h.maxHp*.64)<1e-5);
  assert.ok(h.mana>10+h.maxMana*.08);
  assert.equal(game.siteReadyAt[0],game.time+36);
  const second=game.units.find(u=>u.team!==h.team&&u.kind==='hero');
  moveTo(second,WAYPOINTS[0]);second.bot=false;second.hp=200;second.lastDamageAt=-4;
  game.update(.05);
  assert.equal(second.hp,200);
  const snapshot=game.serialize(),restored=Game.restore(snapshot);
  assert.deepEqual(restored.siteReadyAt,game.siteReadyAt);
  restored.update(.05);assert.equal(restored.player.hp,h.hp);
  snapshot.state.siteReadyAt[0]=100000;
  assert.throws(()=>Game.restore(snapshot),/waypoint/);
});
test('wind gates require movement, expire, and river current avoids bridges and follows bends',()=>{
  const game=new Game({seed:214}),h=game.player;
  moveTo(h,WAYPOINTS[4]);
  game.update(.05);assert.equal(h.status.haste,undefined);
  game.update(.05,{move:{x:1,y:0}});assert.equal(h.status.haste.factor,.35);
  assert.equal(game.siteReadyAt[4],game.time+18);
  for(let i=0;i<53;i++)game.update(.05);
  assert.equal(h.status.haste,undefined);
  assert.ok(inCurrent({x:1700,y:500}));
  assert.ok(!inCurrent({x:1600,y:1100}));
  assert.ok(!inCurrent({x:1550,y:500}));
});
test('authoritative snapshots expose only visible site cooldowns and preserve them on the receiver',()=>{
  const roster=['a','b'].map(playerId=>[{hero:'arc',playerId},{hero:'druid'},{hero:'dragon'}]);
  const match=new OnlineMatch({roster,seed:112});
  const player=match.players.get('a');moveTo(player,WAYPOINTS[0]);player.hp=100;
  match.game.update(.05);
  const a=match.snapshot('a'),b=match.snapshot('b'),view=new Game({seed:135});
  assert.equal(a.siteReadyAt[0],36.05);
  assert.equal(b.siteReadyAt[0],null);
  assert.ok(applyOnlineSnapshot(view,a));assert.equal(view.siteReadyAt[0],36.05);
});
