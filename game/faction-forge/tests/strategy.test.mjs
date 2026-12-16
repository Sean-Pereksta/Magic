import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {createCombatAdapter, extractFunction, loadModules} from '../../../server/faction-forge/simulator.cjs';
import {draftStrategy} from '../strategy.js';

const modules = await loadModules();
const {troops} = createCombatAdapter({seed:'draft-strategy', modules});
const types = Object.keys(troops);
const inspect = (key, options = {}) => draftStrategy({key, troops, ...options});
const versus = (card, type) => card.matchups.find(m => m.key === type);

test('control distinguishes slow reloads and melee from ordinary ranged attacks at every match pace',()=>{
  for(const attackPace of [1,1.85,2]){
    const card=inspect('runebinder',{attackPace});
    assert.equal(versus(card,'rifleman').outgoing.bonus,0);
    assert.equal(versus(card,'viper').outgoing.bonus,25);
    assert.equal(versus(card,'vrocket').outgoing.bonus,25);
  }
});

// Exercise the browser's real placement and upgrade paths. Stub coordinates
// and deck availability only, so every type can be placed in isolation.
const html = readFileSync(new URL('../../crowncouncil.html', import.meta.url), 'utf8');
const runtime = vm.createContext({
  TROOPS:troops, FFUnits:modules.units, PACE:{atkMult:1.85}, crypto:{randomUUID:() => 'preview'},
  FFDecks:{deckForState:() => ({troops:types})}, pKey:i => 'p' + i,
  spawnSlot:() => ({x:2,y:4}), rectangleFree:() => true
});
vm.runInContext(['armorTypeFor','unitStrongVs','forgeUnitTier','placeUnit'].map(name => extractFunction(html, name)).join('\n'), runtime);
function place(type, {rank = 1, tier = 1, evolution, ranked = false, ownRelics = []} = {}) {
  const state = {
    field:{units:[]}, forgeTiers:{p0:{[type]:tier}}, evolutions:{p0:{[type]:evolution}},
    ranked, relics:{p0:ownRelics}
  };
  assert.ok(runtime.placeUnit(state, 0, type, rank));
  modules.units.applyArmyOptions(state, 0, {roleFor:key => troops[key].role});
  return state.field.units[0];
}

test('every troop has tactical advice and all direct hits agree with live counter rules in both directions', () => {
  assert.equal(types.length, 32);
  const placed = Object.fromEntries(types.map(type => [type, place(type)]));
  for (const key of types) {
    const card = inspect(key);
    for (const field of ['role','strength','weakness','resistance','tactic','strong','weak']) {
      assert.ok(card[field]?.length, key + ' missing ' + field);
    }
    assert.equal(card.matchups.length, types.length);
    for (const {key:enemy, outgoing, incoming} of card.matchups) {
      for (const [from, to, hit] of [[key,enemy,outgoing], [enemy,key,incoming]]) {
        const attacker = placed[from], target = placed[to];
        const result = modules.units.calculateCounterDamage(attacker, target, attacker.dmg);
        const label = from + ' vs ' + to;
        assert.equal(hit.damage, result.damage, label);
        assert.equal(hit.bonus, attacker.dmg ? Math.round((result.multiplier - 1) * 100) : 0, label);
        assert.equal(hit.penetration, attacker.dmg ? Math.round(result.penetration * 100) : 0, label);
      }
    }
  }
});

test('projected stats track browser placement through both evolution paths, forge tiers and ranked normalization', () => {
  const ownRelics = ['sharpshooter_doctrine','banner_frontline','anti_armor_rounds'];
  for (const key of types) {
    for (const options of [
      {rank:1}, {rank:2,tier:3}, {rank:2,evolution:'b',tier:2,ownRelics},
      {rank:3,tier:3,evolution:'a',ownRelics}, {rank:3,tier:3,evolution:'b',ranked:true,ownRelics}
    ]) {
      const unit = place(key, options), {stats,strength} = inspect(key, options);
      assert.ok(strength.length <= 60, key + ' strength too long for a card');
      assert.doesNotMatch(strength, /undefined|NaN/);
      for (const field of ['hp','dmg','armor','range','cd']) {
        assert.equal(stats[field], unit[field], key + ' ' + field + ' ' + JSON.stringify(options));
      }
    }
  }
});

test('drafted enemies take priority, with actual ranks, relics and evolution choices, without mutating state', () => {
  const options = {
    rank:3, tier:2, evolution:'b', ownRelics:['anti_armor_rounds'],
    enemyRoster:[{type:'guardian',lvl:3,evolution:'b',count:1},{type:'viper',lvl:3,count:1},{type:'vguard',lvl:3,count:0}],
    enemyTiers:{guardian:3,viper:2}, enemyEvolutions:{viper:'b'}, enemyRelics:['banner_frontline','anti_armor_rounds']
  };
  const before = structuredClone({troops, options});
  const card = inspect('marksman', options);
  assert.equal(card.strong[0].key, 'guardian');
  assert.equal(card.weak[0].key, 'viper');
  assert.equal(versus(card, 'vguard').inRoster, false);
  assert.equal(versus(card, 'guardian').outgoing.armorPierce, 1);
  for (const row of options.enemyRoster.slice(0,2)) {
    const enemy = inspect(row.type, {
      rank:row.lvl, tier:options.enemyTiers[row.type], evolution:options.enemyEvolutions[row.type] || row.evolution,
      ownRelics:options.enemyRelics, enemyRoster:[{type:'marksman',lvl:3,evolution:'b',count:1}],
      enemyRelics:options.ownRelics, enemyTiers:{marksman:2}
    });
    const me = versus(card, row.type), other = versus(enemy, 'marksman');
    assert.deepEqual(me.outgoing, other.incoming);
    assert.deepEqual(me.incoming, other.outgoing);
  }
  assert.deepEqual({troops, options}, before);
});

test('resistance separates armor, flat bypass and percentage penetration from offensive bonuses', () => {
  const tank = inspect('guardian');
  assert.equal(versus(tank, 'rifleman').incoming.blocked, 3);
  assert.equal(versus(tank, 'marksman').incoming.penetration, 65);
  assert.equal(versus(tank, 'marksman').incoming.bonus, 25);
  assert.equal(versus(inspect('marksman',{rank:2,evolution:'a'}), 'guardian').outgoing.penetration, 85);
  const upgraded = inspect('rifleman',{rank:2,evolution:'b',ownRelics:['anti_armor_rounds']});
  assert.equal(upgraded.stats.armorPierce, 3);
  assert.equal(versus(upgraded, 'guardian').outgoing.blocked, 0);
  assert.equal(versus(inspect('golem'), 'rifleman').incoming.blocked, 3);
  assert.equal(versus(inspect('hellspawn'), 'marksman').incoming.bonus, -20);
  assert.equal(versus(inspect('hellspawn'), 'vrocket').incoming.bonus, 30);
  assert.equal(inspect('rifleman').resists.length, 0);
});

test('healers and ward builders describe real support output without claiming direct attack damage', () => {
  const medic = inspect('medic', {rank:2,evolution:'b'});
  const wardmaker = inspect('wardmaker');
  const architect = inspect('architect', {rank:3,evolution:'a'});
  assert.match(medic.indirect, /5 HP/);
  assert.match(wardmaker.indirect, /2 HP/);
  assert.match(architect.indirect, /4 damage within 4 tiles/);
  for (const card of [medic, wardmaker, architect]) {
    assert.ok(card.strong.every(m => m.reason && !m.bonus && !m.damage));
    assert.ok(card.matchups.every(({outgoing}) => !outgoing.damage && !outgoing.bonus));
  }
});

test('named threats include ability counters even when the direct hit has no type bonus', () => {
  const target = (key, type) => inspect(key, {enemyRoster:[{type, count:1}]}).weak[0];
  assert.match(target('architect','emp').reason, /disables wards/);
  assert.match(target('wardmaker','marksman').reason, /follow-up/);
  assert.match(target('viper','signalhawk').reason, /Reveal/);
  assert.match(target('marksman','blood').reason, /Resists precision/);
  const wound = target('siphonleech','spitter');
  assert.match(wound.reason, /reduces life drain/);
  assert.equal(wound.bonus, 0);
  for (const key of types) {
    for (const resistance of inspect(key).resists) {
      assert.ok(resistance.saved > 0);
      assert.ok(resistance.damage < troops[resistance.key].base.dmg);
    }
  }
});

test('evolution, legendary abilities and extraordinary attack cycles are reflected in advice', () => {
  assert.equal(new Set(types.map(key => inspect(key).role)).size, types.length);
  assert.match(inspect('burrower').strength, /9 tiles/);
  assert.match(inspect('burrower', {rank:2,evolution:'a'}).strength, /10 tiles/);
  assert.match(inspect('burrower', {rank:3}).tactic, /poison/);
  assert.match(inspect('runebinder', {rank:3}).tactic, /magic hit gains \+1/);
  assert.match(inspect('marksman', {rank:2,evolution:'a'}).strength, /85%/);
  assert.match(inspect('golem', {rank:2,evolution:'b'}).resistance, /2 extra damage/);
  assert.match(inspect('golem', {rank:3,evolution:'b'}).resistance, /first knockback/);
  assert.match(inspect('railbreaker').indirect, /0\.52s charge/);
  assert.match(inspect('blood').indirect, /once/);
});
