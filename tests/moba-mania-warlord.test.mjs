import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Game} from '../game/moba-mania/engine.mjs';
import {HEROES} from '../game/moba-mania/data.mjs';
import {OnlineMatch} from '../game/moba-mania/online-match.mjs';

function arena(level=18){
  const g=new Game({hero:'grubnak',seed:549}),h=g.player;
  g.units=[h];g.campStates=[];g.planIn=g.waveIn=g.beastIn=3600;
  while(h.level<level)g.gainXP(h,h.xpNext);
  Object.assign(h,{x:1450,y:1100,angle:0,attackTimer:0,mana:h.maxMana});
  g.rebuildGrid();return g;
}
function spawn(g,x,y=1100,team=1){
  const u=g.makeHero('dragon',team,1);
  Object.assign(u,{x,y,bot:false,hp:5000,maxHp:5000,speed:0});
  g.rebuildGrid();return u;
}
function goblins(g,temporary=false){
  return g.units.filter(u=>u.alive&&u.subtype==='goblin'&&u.temporary===temporary);
}
function cast(g,slot=0,t=g.player){
  const h=g.player;
  h.cooldowns[slot]=0;h.mana=h.maxMana;
  assert(g.cast(h,slot,{x:t.x,y:t.y}));
}
function advance(g,seconds){for(let i=0;i<Math.round(seconds*30);i++)g.update(1/30);}
function select(g,levels){
  for(const [level,path] of Object.entries(levels)){
    const c=HEROES.grubnak.talents.find(t=>t.level===+level).choices[path];
    assert(g.chooseTalent(g.player,+level,c.id));
  }
}

test('permanent reinforcements fill vacancies and heal at capacity without replacing survivors',()=>{
  const g=arena(1),h=g.player;
  cast(g);
  const [u,v]=goblins(g);
  assert.equal(h.horde.count,2);
  assert.equal(g.cast(h,0,h),false);
  assert.equal(g.cast(h,1,h),false);
  cast(g);assert.equal(h.horde.count,3);
  u.hp*=.5;cast(g);assert.equal(u.hp,u.maxHp*.75);assert(v.alive);
  for(const [level,cap] of [[4,4],[6,5],[10,6],[15,8],[18,10]]){
    while(h.level<level)g.gainXP(h,h.xpNext);
    assert.equal(h.horde.cap,cap);
  }
  select(g,{3:0,10:0,15:0});
  for(let i=0;i<5;i++)cast(g);
  assert.equal(h.horde.count,13);assert.equal(goblins(g).length,13);
  const enemy=spawn(g,1600);
  g.damage(u,1e5,enemy);
  assert.equal(enemy.gold,6);assert.equal(h.horde.count,12);
  cast(g);assert.equal(h.horde.count,13);
  assert.equal(new Set(goblins(g).map(t=>t.rank)).size,13);
});

test('orders track only visible targets, self double tap charges once and orders do not trigger item casts',()=>{
  const g=arena(),h=g.player,enemy=spawn(g,1650),ally=spawn(g,1530,1100,0);
  cast(g);
  const history=h.evolution.castHistory.length;
  cast(g,1,enemy);assert.equal(h.horde.order,'attack');advance(g,.25);
  assert(goblins(g).every(u=>u.targetId===enemy.id));
  const sight=g.canSee.bind(g);
  g.canSee=(team,u)=>u.id!==enemy.id&&sight(team,u);
  advance(g,.1);
  assert.equal(h.horde.order,'follow');
  assert(goblins(g).every(u=>u.targetId!==enemy.id));
  cast(g,1,enemy);assert.equal(h.horde.order,'defend');
  cast(g,1,ally);assert.equal(h.horde.order,'protect');
  ally.x=2210;advance(g,.05);assert.equal(h.horde.order,'follow');
  h.angle=0;cast(g,1);assert.equal(h.horde.order,'follow');
  assert(!g.cast(h,1,enemy));
  assert(g.cast(h,1,h));assert.equal(h.horde.order,'charge');assert(h.horde.x>h.x);
  assert(!g.cast(h,1,h));assert.equal(h.evolution.castHistory.length,history);
  advance(g,2.5);assert.equal(h.horde.order,'follow');
});

test('king’s landing has a dodge window, knocks up enemies, rallies followers and earns morale',()=>{
  const g=arena(),h=g.player,first=spawn(g,1630),second=spawn(g,1675),escaped=spawn(g,1660);
  cast(g);cast(g,2,first);
  assert.equal(first.hp,first.maxHp);assert.equal(h.horde.order,'charge');
  escaped.y+=300;
  advance(g,.38);
  assert(first.hp<first.maxHp);assert(first.knockedUntil>g.time);
  assert(second.status.stun);assert.equal(escaped.hp,escaped.maxHp);
  assert(h.horde.morale>=30);
  advance(g,.75);assert(!second.status.stun);assert(second.status.slow);
});

test('the Great Horde cannot extend itself by repeated casts and temporary kills pay nothing',()=>{
  const g=arena(),h=g.player,enemy=spawn(g,1660);
  cast(g);cast(g,3);cast(g,3);
  assert.equal(goblins(g,true).length,9);
  assert.equal(goblins(g,true).filter(u=>u.goblinRole==='brute').length,1);
  assert.equal(h.horde.count,2);
  assert(goblins(g).every(u=>u.shield>0));
  assert.equal(h.horde.morale,100);
  assert.equal(g.getAbility(h,1).cooldown,.7);
  g.damage(goblins(g,true)[0],1e5,enemy);
  assert.equal(enemy.gold,0);assert.equal(enemy.xp,0);
  advance(g,12.1);
  assert.equal(goblins(g,true).length,0);assert.equal(goblins(g).length,2);
  assert.equal(g.getAbility(h,1).cooldown,2);
  cast(g,3);g.damage(h,1e5,enemy);
  assert.equal(goblins(g,true).length+goblins(g).length,0);
  assert.equal(h.horde.count,0);assert.equal(h.horde.morale,0);
  assert.doesNotThrow(()=>Game.restore(g.serialize()));
});

test('specialists, guarding and morale come from real attacks and respond to casualties',()=>{
  const g=arena(),h=g.player,enemy=spawn(g,1500);
  select(g,{5:1,8:0,10:1,12:0,15:1,18:1});
  for(let i=0;i<5;i++)cast(g);
  const roles=new Set(goblins(g).map(u=>u.goblinRole));
  for(const name of ['drummer','shaman','brute','slinger','shield'])assert(roles.has(name));
  assert(g.basicAttack(h,enemy));assert.equal(h.horde.morale,16);
  const member=goblins(g)[0];member.hp*=.5;
  advance(g,2.2);assert(member.hp>member.maxHp*.5);
  advance(g,6);assert(h.horde.frenzyUntil>g.time);
  assert(h.status.haste);assert(member.status.haste);
  g.kill(goblins(g).find(u=>u.goblinRole==='drummer'),enemy);
  assert(!h.horde.drummer);
});

test('banner tunnels, camp replacements, mid-battle restoration and corrupt save rejection',()=>{
  const g=arena(),h=g.player;
  select(g,{12:3,15:3,18:3});
  cast(g,1,{x:1720,y:1100});cast(g);
  assert(goblins(g).every(u=>u.x>1600));
  cast(g,3);const enemy=spawn(g,1550);
  g.kill(goblins(g,true)[0],enemy);
  advance(g,.5);
  const snap=g.serialize(),r=Game.restore(snap);
  advance(g,3);advance(r,3);
  assert.equal(goblins(r,true).length,9);
  assert.deepEqual(r.serialize(),g.serialize());
  const forged=structuredClone(snap);
  forged.state.units.find(u=>u.horde).horde.morale=200;
  assert.throws(()=>Game.restore(forged),/invalid horde/);
  snap.state.units.find(u=>u.subtype==='goblin').ownerId=99999;
  assert.throws(()=>Game.restore(snap),/invalid (horde|goblin)/);
});

test('online takeover retains followers and private commands, and bot armies operate independently',()=>{
  const match=new OnlineMatch({seed:23,roster:[
    [{hero:'grubnak',playerId:'host'},{hero:'mirelle',playerId:'ally'},{hero:'rivet'}],
    [{hero:'grubnak'},{hero:'vela'},{hero:'angel'}]
  ]});
  const h=match.players.get('host'),order={type:'cast',slot:0,x:h.x,y:h.y};
  assert(match.command('host',order));assert(!match.command('host',order));
  assert.equal(match.snapshot('host').units.find(u=>u.id===h.id).horde.count,2);
  assert.equal(match.snapshot('ally').units.find(u=>u.id===h.id).horde,undefined);
  assert(match.release('host'));assert(match.takeover('returning',0,0,'New boss'));
  assert.equal(match.players.get('returning').horde.count,2);
  for(let i=0;i<24;i++)match.advance(.25);
  assert(match.game.units.some(u=>u.team===1&&u.subtype==='goblin'));
});

test('coordinated bots avoid an outnumbered pit, screen for allies and secure the last hit',()=>{
  const g=arena(),h=g.player;g.time=82;
  const north=g.spawnBeast(0),south=g.spawnBeast(1);
  const ally=spawn(g,south.x-105,south.y,0);
  h.x=north.x-180;h.y=north.y;
  const a=spawn(g,north.x+80,north.y);
  spawn(g,north.x+50,north.y+40);
  g.rebuildGrid();g.planTeams();
  assert.equal(g.teamPlans[0].beastId,south.id);
  h.x=south.x-50;h.y=south.y;
  a.x=south.x+130;a.y=south.y;
  g.rebuildGrid();g.thinkBot(h,g.botConfig(h));
  assert.equal(h.brain.action,'peel');assert.equal(h.brain.targetId,a.id);
  south.hp*=.1;g.thinkBot(h,g.botConfig(h));
  assert.equal(h.brain.action,'secure');assert.equal(h.brain.targetId,south.id);
  south.hp=south.maxHp;south.damage=500;
  ally.x=500;a.x=2600;
  g.rebuildGrid();g.thinkBot(h,g.botConfig(h));
  assert.equal(h.brain.action,'rally');assert(!h.brain.targetId);
});

test('ranged bots target the warlord, retreat from an encirclement and cast into the pack',()=>{
  const g=arena(),h=g.player;
  cast(g);cast(g);
  const foe=g.makeHero('arc',1,1);
  Object.assign(foe,{x:h.x+95,y:h.y,bot:true,level:18});
  g.rebuildGrid();const cfg=g.botConfig(foe);
  g.thinkBot(foe,cfg);
  assert.equal(foe.brain.action,'swarm');assert.equal(foe.brain.targetId,h.id);
  assert(foe.brain.goal.x>foe.x);
  g.botCast(foe,cfg,h,false);
  assert(g.zones.some(z=>z.type==='storm'&&Math.hypot(z.x-h.x,z.y-h.y)<65));
});
