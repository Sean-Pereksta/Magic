import test from 'node:test';
import assert from 'node:assert/strict';
import {counterPlan} from './core.mjs';
import {make, act, rules, command, forceRoom} from './test-fixtures.mjs';

function battle(size = 1) {
  const s = make(size);
  s.enemy.hp = s.enemy.maxHp = 2000;
  s.enemy.weaknesses = [{concept:'love',multiplier:1},{concept:'truth',multiplier:1.3}];
  return s;
}
const play = (s,reference,playerId='p0') => act(s,'attack',{reference,playerId});
const charge = s => ['John 3:16','Romans 8:28','Micah 6:8'].reduce((state,ref)=>play(state,ref),s);

test('Radiance is earned by consecutive personal matches, across rooms and old saves', () => {
  let s = battle(2);
  delete s.players[0].radiance;
  delete s.players[0].sunburst;
  s = play(rules.upgradeRun(s),'John 3:16');
  assert.equal(s.players[0].radiance,1);
  assert.throws(()=>play(s,'John 3:16'),/used/);
  assert.throws(()=>play(s,'Missing 1:1'),/not found/);
  assert.throws(()=>act(s,'radiance',{choice:'ward'}),/Match three/);
  s = play(s,'Romans 8:28','p1');
  assert.deepEqual(s.players.map(p=>p.radiance),[1,1]);
  s = play(s,'Genesis 1:1');
  assert.deepEqual(s.players.map(p=>p.radiance),[0,1]);
  s = play(s,'John 8:32');
  s = forceRoom(s,'rest');
  assert.equal(s.players[0].radiance,1);
  assert.throws(()=>act(s,'radiance',{choice:'ward'}),/during battle/);
  s = forceRoom(s,'battle');
  assert.equal(s.players[0].radiance,1);
});

test('Banked Radiance survives misses. Sunburst enhances only the next match and cannot be spent twice', () => {
  const s = play(charge(battle()),'Genesis 1:1');
  assert.equal(s.players[0].radiance,3);
  assert.equal(s.events.filter(e=>e.effect==='charged').length,1);
  assert.throws(()=>act(s,'radiance',{choice:'invalid'}),/Choose/);
  const cmd = command(s,'radiance',{choice:'sunburst'});
  const armed = rules.reduce(s,cmd);
  assert.strictEqual(rules.reduce(armed,cmd),armed);
  assert.throws(()=>act(armed,'radiance',{choice:'ward'}),/Match three/);
  assert.equal(armed.enemy.turn,s.enemy.turn);
  assert.equal(armed.players[0].radiance,0);
  const missed = play(armed,'Philippians 4:13');
  assert.equal(missed.players[0].sunburst,true);
  const normal = play(play(s,'Philippians 4:13'),'John 8:32');
  const boosted = play(missed,'John 8:32');
  const baseDamage = missed.enemy.hp - normal.enemy.hp;
  assert.equal(missed.enemy.hp - boosted.enemy.hp,baseDamage + Math.round(baseDamage * .75));
  assert.equal(boosted.players[0].sunburst,false);
  assert.equal(boosted.players[0].radiance,1);
  assert.equal(boosted.events.at(-1).sunburst,true);
});

test('Sanctuary grants a capped shield to standing players only and respects transaction retries', () => {
  const solo = act(charge(battle()),'radiance',{choice:'ward'});
  assert.equal(solo.players[0].shield,18);
  const s = charge(battle(5));
  s.players[1].shield = 58; s.players[2].hp = 0; s.players[3].shield = 60;
  const cmd = command(s,'radiance',{choice:'ward'});
  const next = rules.reduce(s,cmd);
  assert.deepEqual(next.players.map(p=>p.shield),[9,60,0,60,9]);
  assert.equal(next.players[0].radiance,0);
  assert.deepEqual(next,rules.reduce(s,cmd));
  assert.strictEqual(next,rules.reduce(next,cmd));
  assert.throws(()=>act(next,'radiance',{choice:'ward'}),/Match three/);
  s.players.forEach(p=>{p.shield=60;});
  assert.throws(()=>rules.reduce(s,cmd),/full shield/);
  assert.equal(s.players[0].radiance,3);
  const stale = forceRoom(s,'battle');
  assert.throws(()=>rules.reduce(stale,cmd),/moved on/);
});

test('Incoming attack forecasts match boss damage, criticals, status and silencing', () => {
  for (const variant of ['normal','enraged','shadow','corrupted','frozen']) {
    for (const silenced of [false,true]) for (let turn=0; turn<6; turn++) {
      const s = battle(2);
      Object.assign(s.enemy,{variant,turn,silenced,boss:true,damage:10});
      const plan = counterPlan(s.enemy);
      const next = play(s,'Genesis 1:1');
      assert.equal(100-next.players[0].hp,Math.round(plan.power));
      assert.equal(100-next.players[1].hp,plan.pulse);
      assert.equal(!!next.players[0].poison,plan.poison);
      assert.equal(!!next.players[0].chill,plan.chill);
      assert.equal(plan.critical,next.events.find(e=>e.target==='p0'&&e.amount<0).critical);
      assert.deepEqual(play(s,'John 3:16').players.map(p=>p.hp),[100,100]);
    }
  }
});
