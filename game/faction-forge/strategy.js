import {applyArmyOptions, calculateCounterDamage, combatTags, initializeForgeUnit, rangedReduction} from './units.js';

// Positional advice complements the numerical counters. These are descriptions
// of abilities, never a second set of damage modifiers.
const seconds = ms => Number((ms / 1000).toFixed(2)) + 's';
const describe = (text, unit) => typeof text === 'function' ? text(unit) : text;
const guide = (role, strength, weakness, tactic) => unit => ({
  role, strength:describe(strength, unit), weakness, tactic:describe(tactic, unit)
});
import {RECRUIT_GUIDE} from './reinforcements.js';
const FIELD_GUIDE = {
  ...Object.fromEntries(Object.entries(RECRUIT_GUIDE).map(([key,values])=>[key,guide(...values)])),
  rifleman: guide('Line infantry',
    u => u.legendary ? 'Fires faster and deals +1 to previously hit targets.' : 'Picks off light troops from long range.',
    'Armor cuts each shot.', 'Fire from behind a guard. Bring acid against armor.'),
  vrocket: guide('Artillery',
    'Blasts nearby enemies and knocks them apart.',
    'Flankers can close between volleys.', 'Aim down a crowded lane from the last row.'),
  vguard: guide('Line defender',
    u => u.legendary ? 'Intercepts hits and restores 1 HP every 2s.' : 'Intercepts attacks and holds off flankers.',
    'Precision shots bypass interception.', 'Stand in the firing lane within two tiles of an ally.'),
  miner: guide('Raider',
    u => u.legendary ? 'The first hit on a shooter or support briefly roots it.' : 'Hunts down exposed shooters and supports.',
    'Guards hit harder against raiders.', 'Approach from the edge to avoid the front line.'),
  medic: guide('Healer',
    u => `Restores ${u.healAmt} HP to the most injured ally in reach.`,
    'Wound reduces healing.', 'Stay behind a durable ally and away from the flanks.'),
  suppressor: guide('Suppression',
    u => `Slows movement and attacks for ${seconds(u.suppressDur)}.`,
    'Longer range can deny the first shot.', 'Cover a lane where melee troops must approach.'),
  shieldcap: guide('Shield bearer',
    u => u.auraRange ? 'Blocks 1 damage per hit on nearby allies behind it.' : 'Trades ally protection for a retaliatory strike.',
    'Shock disables the aura. Acid strips protection.', 'Keep fragile allies directly behind the captain.'),
  marksman: guide('Sharpshooter',
    u => `Bypasses guards and pierces ${u.penetration}% of armor.`,
    'Swarms resist precision shots.', 'Pair with Signal Hawk to focus marked targets.'),
  emp: guide('Disruptor',
    u => `Stops attacks and disables enemy wards for ${seconds(u.shockDur)}.`,
    'Fragile when flanked.', 'Protect the grenadier until shock lands.'),
  railbreaker: guide('Rail gunner',
    u => `Charged shots pierce ${u.penetration}% armor and hit enemies in line.`,
    'Swarms resist each slow shot.', 'Place behind a guard facing a crowded lane.'),
  signalhawk: guide('Recon',
    'Reveals enemies within 3 tiles and marks targets.',
    'Very little damage alone.', 'Keep shooters within two tiles for +1 on marked hits.'),

  phaser: guide('Battle mage',
    u => u.legendary ? 'Blinks at half HP and avoids hits for 0.65s.' : 'Pierces half of armor and blinks away at half HP.',
    'Reveal prevents escape.', 'Keep a retreat lane clear behind your casters.'),
  blade: guide('Duelist',
    u => u.legendary ? 'Every third swing cleaves nearby enemies.' : 'Fast melee attacks punish exposed shooters.',
    'Defenders counter melee dives.', 'Take an outside lane around the enemy guard.'),
  storm: guide('Chain mage',
    u => `Lightning hits up to ${u.chainHops || 3} enemies within 2 tiles per jump.`,
    'Wide formations break the chain.', u => u.legendary ? 'Chains favor wounded foes. Aim at a damaged group.' : 'Target a crowded lane or a cluster of summons.'),
  guardian: guide('Vanguard',
    u => u.legendary ? 'The first slam pushes up to 2 tiles and slows the foe.' : 'Intercepts attacks and pushes foes back one tile.',
    'Magic and precision cut through armor.', 'Hold a lane within two tiles of a caster.'),
  wardmaker: guide('Ward healer',
    'Wards soften ranged hits and heal nearby allies.',
    'EMP disables active wards.', 'Face enemy shooters so wards cross their firing lane.'),
  architect: guide('Ward engineer',
    u => u.legendary ? 'Wards fire at up to three nearby enemies at once.' : 'Wards intercept shots and fire at nearby foes.',
    'EMP shuts down ward fire.', 'Place just behind the front so wards can reach melee.'),
  golem: guide('Siege tank',
    'Intercepts attacks across a two-tile front.',
    'Armor hunters exploit its size.', 'Cover a firing lane and spread allies behind it.'),
  runebinder: guide('Control mage',
    u => `Binds a foe for ${seconds(u.bindDur)}, stopping movement and attacks.`,
    'Long-range fire beats its short reach.', u => u.legendary ? 'The next allied magic hit gains +1 while the target is bound.' : 'Protect casters by binding divers before they strike.'),
  chronoweaver: guide('Time mage',
    'Fields speed up allied attacks and slow enemy attacks.',
    'Shock interrupts active fields.', u => `Keep your main attackers within ${u.temporalRadius || 2} tiles of the field center.`),
  miragewarden: guide('Illusionist',
    'Decoys draw single-target attacks.',
    'Splash and chains can still hit allies.', 'Screen shooters and spread them against blasts.'),

  hellspawn: guide('Swarm',
    u => u.legendary ? 'Moves and bites faster beside another Hell Spawn.' : 'Fast bites overwhelm slow precision troops.',
    'Blast damage punishes clusters.', 'Split the swarm across lanes against artillery.'),
  roach: guide('Skirmisher',
    u => u.legendary ? 'Poisons the target tile and toughens up at half HP.' : 'Trades short-range shots behind light armor.',
    'Long-range volleys land first.', 'Stay close behind the front and focus light targets.'),
  defiler: guide('Toxic bruiser',
    'Splash leaves toxic ground for 7s.',
    'Long-range fire can stop the advance.', 'Press into a choke point to keep foes in toxins.'),
  blood: guide('Swarm bomber',
    u => u.legendary ? 'Wounds enemies with a larger blast and leaves poison.' : 'Explodes in melee and leaves poison for 7s.',
    'Dies on impact. Bind can stop it short.', 'Send behind a screen toward clustered enemies.'),
  spitter: guide('Corrosion',
    'Acid removes 1 armor and reduces healing.',
    'Divers can reach the fragile back line.', 'Focus the same lane as your rapid attackers.'),
  matron: guide('Summoner',
    'Summons Hell Spawn to pressure slow shooters.',
    'Splash hits the brood together.', u => `Leave an adjacent tile free. Summoning takes ${seconds(u.broodCd)} to recharge.`),
  viper: guide('Leaping hunter',
    u => u.legendary ? 'Follows its first leap with another strike.' : `Leaps up to ${u.leapDist} tiles and pierces ${u.penetration}% of armor.`,
    'Reveal disrupts the leap.', 'Approach an exposed shooter from the side.'),
  carrion: guide('Anti-heal',
    u => `Wound halves healing for ${seconds(u.woundDur)} before rounding.`,
    'Exposed to flanking attacks.', 'Focus an enemy that relies on healing or drain.'),
  burrower: guide('Ambusher',
    u => `Tunnels up to ${u.burrowDist} tiles to strike the back line.`,
    'Signal Hawk reveals tunnels. Wards block exits.',
    u => u.legendary ? 'The first damaging ambush leaves poison and briefly roots the victim.' : 'Aim for an open tile behind a shooter, outside the three-tile reveal radius.'),
  siphonleech: guide('Life drain',
    'Recovers up to 2 HP from a damaging hit.',
    'Wound and heavy armor limit recovery.', 'Fight light troops in melee to sustain the drain.'),
  hiveherald: guide('Swarm commander',
    'Speeds swarms and grants summoned swarms +1 damage.',
    'Isolated heralds lose their advantage.', 'Keep Hell Spawn within three tiles for faster attacks.')
};

// Situational matchups for troops without an offensive type modifier. The
// reason describes the interaction. A zero bonus stays zero in the UI.
const ADVANTAGES = {
  flakgunner:[['vrocket'],'Intercepts rockets'],
  breachram:[['shieldcap','vguard'],'Pushes small defenders out of position'],
  bunkertrooper:[['rifleman','marksman','vrocket'],'Shares ranged cover'],
  eclipseweaver:[['marksman','railbreaker'],'Cuts firing range'],
  soulshepherd:[['marksman','viper'],'Reverses an early kill'],
  gravitytitan:[['rifleman','roach'],'Pulls shooters into splash range'],
  huskeater:[['hellspawn','blood'],'Grows while nearby allies fall'],
  scentstalker:[['medic','wardmaker'],'Tracks healers'],
  luremaw:[['medic','rifleman','marksman'],'Pulls exposed backliners'],
  vguard:[['scentstalker','luremaw'],'Screens the back line'],
  golem:[['breachram','gravitytitan'],'Large body resists displacement'],
  blade:[['bunkertrooper','eclipseweaver'],'Melee bypasses cover and darkness'],
  miner:[['soulshepherd','flakgunner'],'Dives past the front line'],
  storm:[['flakgunner'],'Lightning bypasses flak'],
  marksman:[['huskeater'],'Pierces armor before it can grow'],
  medic: [['vguard','guardian','shieldcap'], 'Heals through light hits'],
  wardmaker: [['rifleman','suppressor','roach'], 'Wards absorb ranged hits'],
  architect: [['hellspawn','blood','blade'], 'Ward fire covers melee approaches'],
  miragewarden: [['rifleman','marksman','phaser'], 'Decoys draw single shots'],
  roach: [['vguard','shieldcap','guardian'], 'Fires before melee contact'],
  matron: [['marksman','railbreaker'], 'Spawn resist precision'],
  hiveherald: [['marksman','railbreaker'], 'Hastens precision-resistant swarms']
};

function abilityEdge(unit, foe, incoming) {
  if (incoming.bonus < 0) return 'Resists precision';
  if (unit.empShock && foe.ward) return 'Shock disables wards';
  if (unit.bind && (combatTags(foe.type).includes('assassin') || foe.kamikaze)) return 'Bind prioritizes active divers';
  if (unit.ward && foe.burrow) return 'Wards block tunnel exits';
  if (unit.signal && (foe.burrow || foe.viperLeap || foe.blink50)) return 'Reveal stops ambushes and blinks';
  if ((unit.wound || unit.acid || unit.poisonedBlades) && foe.siphon) return 'Wound reduces life drain';
  if (unit.acid && foe.armor) return 'Acid strips 1 armor for later attacks';
  if (unit.siphon && foe.range === 1 && !foe.armor && !foe.kamikaze) return 'Drains unarmored melee';
  if (unit.type === 'rifleman' && foe.dmg > 0 && foe.range > 1 && unit.range > foe.range) return 'Longer firing range';
  if (unit.antiSupport && (foe.heal || foe.ward || foe.signal || foe.temporal || foe.mirage || foe.herald)) {
    return `+${unit.supportBonus} follow-up against support`;
  }
  const entry = ADVANTAGES[unit.type];
  return entry?.[0].includes(foe.type) ? entry[1] : '';
}

const percent = value => Math.round(value * 100);
const level = value => Math.min(3, Math.max(1, Number(value) || 1));

// Match the permanent parts of placeUnit. Use fresh records so inspecting
// either evolution cannot consume a relic, place a unit or mutate the roster.
function project(troop, type, rank, forgeTier, evolution, relics, ranked, attackPace) {
  const base = troop.base, lvl = level(rank);
  const hp = Math.round(Math.round(base.hp || 10) * (1 + .22 * (lvl - 1)));
  const unit = {
    ...troop, ...base, id:type, type, p:0, lvl, hp, maxhp:hp, attackPace,
    dmg:base.dmg === 0 ? 0 : Math.max(1, Math.round(Math.round(base.dmg ?? 3) * (1 + .18 * (lvl - 1)))),
    armor:base.armor | 0, range:base.range ?? 1, cd:Math.round((base.cd || 600) * attackPace)
  };
  if (lvl >= 3) {
    if (type === 'rifleman') unit.cd = Math.round(unit.cd * .86);
    if (type === 'matron') unit.broodCd = Math.round(unit.broodCd * .7);
    if (type === 'suppressor') unit.suppressDur = Math.round(unit.suppressDur * 1.4);
    if (type === 'runebinder') unit.bindDur = Math.round(unit.bindDur * 1.35);
    if (type === 'spitter') unit.acidDur = Math.round(unit.acidDur * 1.4);
    if (type === 'golem') unit.rangedReduce += 1;
    if (type === 'architect') {
      unit.wardDmg += 1;
      unit.wardCdShoot = Math.round(unit.wardCdShoot * .85);
    }
  }
  initializeForgeUnit(unit, {forgeTier:level(forgeTier), ranked, role:troop.role});
  applyArmyOptions({
    field:{units:[unit]}, evolutions:{p0:{[type]:evolution}}, relics:{p0:relics}
  }, 0, {roleFor:() => troop.role});
  return unit;
}

export function troopGuide(key,troop) {
  if (!troop?.base || !FIELD_GUIDE[key]) return null;
  const unit=project(troop,key,1,1,undefined,[],false,1.85);
  return {...FIELD_GUIDE[key]({...unit,penetration:hit(unit,unit).penetration}),resistance:resistance(unit)};
}

function indirectAttack(unit) {
  if (unit.heal) return `Heals ${unit.healAmt} HP within ${unit.healRange} tiles.`;
  if (unit.wardShooter) return `Wards fire for ${unit.wardDmg} damage within ${unit.wardRange} tiles.`;
  if (unit.ward) return `Wards heal ${unit.wardHealAmt} HP within ${unit.wardHealRange} tiles.`;
  if (unit.kamikaze) return 'Detonates once in melee.';
  if (unit.rail) return `${seconds(unit.cd)} reload plus a ${seconds((unit.railChargeMs || 520) / unit.forgeAbilityScale)} charge.`;
  return '';
}

// A single normal primary hit, after permanent modifiers and before temporary
// auras, shields, procs, support follow-ups, blasts or status effects.
function hit(attacker, target) {
  if (!attacker.dmg) return {damage:0, bonus:0, penetration:0, armorPierce:0, blocked:0, reason:indirectAttack(attacker)};
  const result = calculateCounterDamage(attacker, target, attacker.dmg, {ignoreArmor:!!attacker.trueDamage});
  const bonus = percent(result.multiplier - 1);
  return {
    damage:result.damage, bonus, penetration:percent(result.penetration),
    armorPierce:(attacker.armorPierce || 0) + (attacker.antiArmorRounds ? 1 : 0),
    blocked:Math.max(0, Math.round(attacker.dmg * result.multiplier) - result.damage),
    reason:result.counter || (bonus < 0 ? 'swarm resists precision' : '')
  };
}

function resistance(unit) {
  const notes = [];
  if (combatTags(unit.type).includes('swarm')) notes.push('Takes 20% less from precision hits.');
  if (unit.rangedReduce) notes.push(`Blocks ${rangedReduction(unit)} extra damage from ranged hits.`);
  if (unit.type === 'golem' && unit.legendary) notes.push('Ignores the first knockback.');
  if (unit.type === 'roach' && unit.legendary) notes.push('Blocks 1 extra damage at half HP or lower.');
  if (unit.armor) notes.unshift(`${unit.armor} armor before penetration.`);
  return notes.join(' ') || 'No innate damage reduction.';
}

/**
 * Signed bonuses and penetration are integer percentages. All matchups use the
 * enemy's current upgrades when known and rank I otherwise. Recommendations
 * put drafted opponents first. A resist reports actual damage saved after
 * rounding and the one-damage floor, independent of any offensive bonus.
 */
export function draftStrategy({
  key, troops, rank = 1, tier = 1, evolution, ranked = false, ownRelics = [],
  enemyRoster = [], enemyTiers = {}, enemyEvolutions = {}, enemyRelics = [], attackPace = 1.85
}) {
  const unit = project(troops[key], key, rank, tier, evolution, ownRelics, ranked, attackPace);
  const roster = new Map(enemyRoster.filter(row => (row.count ?? 1) > 0).map(row => [row.type, row]));
  const strong = [], weak = [], resists = [], matchups = [];
  for (const [type, troop] of Object.entries(troops)) {
    const row = roster.get(type);
    const enemy = project(troop, type, row?.lvl, enemyTiers[type], enemyEvolutions[type] || row?.evolution, enemyRelics, ranked, attackPace);
    const outgoing = hit(unit, enemy), incoming = hit(enemy, unit);
    const opponent = {key:type, name:troop.name, inRoster:!!row, rank:enemy.lvl};
    matchups.push({...opponent, outgoing, incoming});
    if (type === key && !row) continue;
    for (const [list, direction, edge] of [
      [strong, outgoing, abilityEdge(unit, enemy, incoming)],
      [weak, incoming, abilityEdge(enemy, unit, outgoing)]
    ]) {
      if (direction.bonus > 0 || edge) {
        list.push({...opponent, ...direction, ability:!!edge, reason:edge || direction.reason});
      }
    }
    const saved = enemy.dmg - incoming.damage;
    if (saved > 0) {
      const reason = incoming.bonus < 0 ? 'Resists precision' : `Blocks ${incoming.blocked} damage`;
      resists.push({...opponent, ...incoming, saved, reason});
    }
  }
  const priority = (a,b) => Number(b.inRoster) - Number(a.inRoster);
  const byBonus = (a,b) => priority(a,b) || b.bonus - a.bonus || Number(b.ability) - Number(a.ability) || b.damage - a.damage;
  const {penetration, armorPierce} = hit(unit, unit);
  return {
    ...FIELD_GUIDE[key]({...unit, penetration}), resistance:resistance(unit), indirect:indirectAttack(unit),
    stats:{hp:unit.maxhp, dmg:unit.dmg, armor:unit.armor, range:unit.range, cd:unit.cd, penetration, armorPierce},
    strong:strong.sort(byBonus), weak:weak.sort(byBonus),
    resists:resists.sort((a,b) => priority(a,b) || b.saved - a.saved || b.blocked - a.blocked),
    matchups:matchups.sort(priority)
  };
}
