// Tactical mastery. Loaded in the realm module before boot. Profile data only
// stores branch depths. Effects are computed from the same definitions on peers.
const masterySchools = {
  fire: ['Fire', '#ff9167', 'Inferno', 'Pyromancy', 'Volcanic', 'burnPower'],
  water: ['Water', '#67b8ff', 'Undertow', 'Tides', 'Restoration', 'manaRegen'],
  frost: ['Frost', '#9fdcff', 'Shatter', 'Whiteout', 'Glacier', 'frostStaggerBonus'],
  shock: ['Lightning', '#ffdc77', 'Thunder', 'Conductor', 'Stormcaller', 'shockChains'],
  earth: ['Earth', '#ebae77', 'Seismic', 'Faultline', 'Fortress', 'armor'],
  wind: ['Wind', '#72efca', 'Cyclone', 'Windwalker', 'Zephyr', 'dodge'],
  nature: ['Nature', '#a0e477', 'Thornweaver', 'Wildwood', 'Lifebloom', 'hpRegen'],
  poison: ['Poison', '#d3de67', 'Venom', 'Alchemist', 'Plague', 'poisonPower'],
  life: ['Holy', '#ffdfae', 'Judgment', 'Dawn', 'Sanctuary', 'shieldPower'],
  dark: ['Shadow', '#c3a0ff', 'Nightfall', 'Shade', 'Soulbinder', 'lifeSteal'],
  arcane: ['Arcane', '#df9df5', 'Starfire', 'Rift', 'Astral', 'manaCostMult'],
};
const masteryArms = {
  bow: ['Marksman', 'Hunter', 'Arc bow', 'rangedPower'],
  crossbow: ['Sniper', 'Engineer', 'Siege', 'armorPen'],
  sword: ['Duelist', 'Spellblade', 'Vanguard', 'parry'],
  blade: ['Reaver', 'Dancer', 'Bloodguard', 'lifeSteal'],
  dagger: ['Assassin', 'Shadowstep', 'Venom', 'poisonPower'],
  spear: ['Dragoon', 'Lancer', 'Sentinel', 'parry'],
  hammer: ['Breaker', 'Seismic', 'Guardian', 'staggerPower'],
  axe: ['Ravager', 'Berserker', 'Viking', 'executePower'],
  scythe: ['Reaper', 'Phantom', 'Harvester', 'lifeSteal'],
  mace: ['Crusader', 'Herald', 'Paladin', 'shieldPower'],
  wand: ['Arcanist', 'Enchanter', 'Channeler', 'manaRegen'],
  staff: ['Archmage', 'Battlemage', 'Mystic', 'spellPower'],
};
const masteryTrees = { ...masterySchools };
for (const [type, branches] of Object.entries(masteryArms)) {
  masteryTrees[type] = [WEAPON_TYPE_LABELS[type], '#edc980', ...branches];
}

// Armour and accessories grant flat tiles independent of item rarity. Keep
// the original slots and item ids so existing saves and vendors still work.
Object.assign(WEAPONS, {
  patrol_sword: {
    kind: 'weapon',
    name: 'Patrol Sword',
    weaponType: 'sword',
    range: 1,
    attack: 10,
    cooldown: 1250,
    effect: 'none',
    parry: 0.04,
    icon: '⚔',
    specialty: 'Light steel for close fighting. Grants 4% parry.',
  },
  shale_breaker: {
    kind: 'weapon',
    name: 'Shalebreaker',
    weaponType: 'hammer',
    range: 1,
    attack: 22,
    cooldown: 1960,
    effect: 'stagger',
    armorPen: 0.2,
    icon: '◆',
    specialty: 'Crushing blows ignore 20% of armor.',
  },
  draft_pike: {
    kind: 'weapon',
    name: 'Windrunner Pike',
    weaponType: 'spear',
    range: 3,
    attack: 17,
    cooldown: 1510,
    effect: 'pierce',
    tiles: 1,
    icon: '➶',
    specialty: 'Extra movement for lining up a piercing thrust.',
  },
});
Object.assign(ARMORS, {
  windwalker_robe: {
    kind: 'armor',
    name: 'Windwalker Robes',
    maxHp: 9,
    maxMana: 18,
    armor: 1,
    tiles: 2,
    moveMult: 0.9,
    armorColor: '#74bdae',
    icon: '✧',
    specialty: 'Light weave trades protection for two extra tiles.',
  },
});
Object.assign(CHARMS, {
  swift_charm: {
    kind: 'charm',
    name: 'Swiftness Charm',
    tiles: 1,
    moveMult: 0.95,
    icon: '◇',
    specialty: 'One extra tile of movement and quicker steps.',
  },
  gale_charm: {
    kind: 'charm',
    name: 'Gale Talisman',
    tiles: 2,
    moveMult: 0.9,
    icon: '◈',
    specialty: 'Two extra tiles of movement and quicker steps.',
  },
});
for (const [baseId, tiles] of Object.entries({
  leather_suit: 1,
  plate_suit: -1,
  shadow_suit: 2,
  venom_suit: 2,
  ironroot_suit: -2,
  grove_suit: -1,
  sunfire_suit: -1,
  sand_suit: 2,
  spirit_suit: 1,
  legionmaster_raiment: -1,
}))
  ARMORS[baseId].tiles = tiles;
ARMORS.shadow_suit.specialty = 'Veilstep grants +2 movement and 5% evasion.';
ARMORS.sand_suit.specialty = 'Duststep grants +2 movement and 8% dodge for 1.5 seconds after moving.';
ARMORS.venom_suit.specialty =
  'Toxic Edge grants +2 movement, stronger poison and an extra poison stack on critical hits.';
for (const [baseId, kind, price, minDepth, minRarity] of [
  ['patrol_sword', 'weapon', 36, 0, 'Common'],
  ['shale_breaker', 'weapon', 110, 0, 'Common'],
  ['draft_pike', 'weapon', 140, 1, 'Uncommon'],
  ['windwalker_robe', 'armor', 98, 0, 'Common'],
  ['swift_charm', 'charm', 72, 0, 'Common'],
  ['gale_charm', 'charm', 220, 2, 'Rare'],
]) {
  ITEM_PROGRESSION_RULES[baseId] = { minDepth, minRarity, routes: [] };
  STORE_CATALOG.push({
    baseId,
    kind,
    price,
    shop: kind === 'weapon' ? 'weapons' : kind === 'armor' ? 'armor' : 'arcane',
  });
}
const masteryItemPath = itemGraphicPath;
itemGraphicPath = function (item) {
  return masteryItemPath(item?.baseId === 'windwalker_robe' ? { ...item, baseId: 'spirit_suit' } : item);
};
const masteryDescribe = describeItem;
describeItem = function (stats, item) {
  const n = stats.tiles;
  const display =
    stats.cooldown && item?.kind === 'weapon'
      ? { ...stats, cooldown: Math.round(pacedBasicAttackCooldown(stats.cooldown)) }
      : stats;
  const detail = masteryDescribe(display, item);
  return n
    ? (n > 0 ? '+' : '') + n + ' movement' + (detail.startsWith('A dependable') ? '' : ' · ' + detail)
    : detail;
};

// Each rank has one effect. A path can branch between columns, but only one
// branch may claim the final tier in a given tree.
const masteryTraits = {
  burnPower: ['Kindling', 0.14, '+14% burn power'],
  manaRegen: ['Wellspring', 0.7, '+0.7 mana/s'],
  frostStaggerBonus: ['Brittle', 10, '+10 frost stagger'],
  shockChains: ['Fork', 1, '+1 chain jump'],
  armor: ['Bulwark', 2, '+2 armor'],
  dodge: ['Slipstream', 0.035, '+3.5% dodge'],
  hpRegen: ['Bloom', 0.5, '+0.5 health/s'],
  poisonPower: ['Venom', 0.1, '+10% poison power'],
  shieldPower: ['Aegis', 0.1, '+10% shields'],
  lifeSteal: ['Siphon', 0.03, '+3% life steal'],
  manaCostMult: ['Clarity', -0.08, '−8% mana cost'],
  rangedPower: ['Volley', 0.1, '+10% ranged power'],
  armorPen: ['Puncture', 0.08, '+8% armor pierce'],
  parry: ['Deflect', 0.04, '+4% parry'],
  staggerPower: ['Tremor', 0.15, '+15% stagger'],
  executePower: ['Finish', 0.08, '+8% execute power'],
  spellPower: ['Resonance', 0.08, '+8% spell power'],
};
const masteryPassives = {
  crit: ['Keen sight', 0.03, '+3% critical chance'],
  moveMult: ['Footwork', -0.05, '−5% step time'],
  damageReduction: ['Shelter', 0.02, '+2% damage reduction'],
  manaRegen: ['Flow', 0.35, '+0.35 mana/s'],
  maxHp: ['Resolve', 8, '+8 max health'],
  armor: ['Ward', 1, '+1 armor'],
  tiles: ['Traverse', 1, '+1 movement tile'],
  radius: ['Expanse', 1, '+1 area radius'],
  reach: ['Far sight', 1, '+1 range'],
};
// Secondary perks and defenses tie each branch to its school. The same
// effect used in an item or spell flows through the normal stat pipeline.
const masterySecondary = {
  fire: ['armorPen', 'manaCostMult', 'hpRegen'],
  water: ['shieldPower', 'dodge', 'manaCostMult'],
  frost: ['spellPower', 'manaRegen', 'damageReduction'],
  shock: ['crit', 'rangedPower', 'dodge'],
  earth: ['staggerPower', 'armorPen', 'maxHp'],
  wind: ['crit', 'manaCostMult', 'parry'],
  nature: ['poisonPower', 'moveMult', 'shieldPower'],
  poison: ['lifeSteal', 'dodge', 'hpRegen'],
  life: ['spellPower', 'manaRegen', 'damageReduction'],
  dark: ['executePower', 'moveMult', 'maxHp'],
  arcane: ['crit', 'spellPower', 'shieldPower'],
  bow: ['crit', 'moveMult', 'dodge'],
  crossbow: ['rangedPower', 'crit', 'staggerPower'],
  sword: ['crit', 'spellPower', 'armor'],
  blade: ['executePower', 'moveMult', 'damageReduction'],
  dagger: ['crit', 'dodge', 'lifeSteal'],
  spear: ['armorPen', 'moveMult', 'shieldPower'],
  hammer: ['armorPen', 'staggerPower', 'armor'],
  axe: ['crit', 'moveMult', 'hpRegen'],
  scythe: ['executePower', 'dodge', 'maxHp'],
  mace: ['staggerPower', 'manaRegen', 'armor'],
  wand: ['spellPower', 'manaCostMult', 'shieldPower'],
  staff: ['crit', 'armorPen', 'manaCostMult'],
};
function masteryNode(tree, column, tier) {
  const attack = (value, name) => [name, 'damage', value, '+' + value + '% damage'];
  const speed = (value, name) => [name, 'recovery', value, '−' + value + '% recovery time'];
  const trait = masteryTrees[tree][5];
  const [strike, motion, guard] = masterySecondary[tree];
  const passive = (stat, spec = masteryPassives[stat] || masteryTraits[stat]) => [
    spec[0],
    stat,
    spec[1],
    spec[2],
  ];
  const title = masteryTrees[tree][column + 2];
  return [
    [
      attack(4, 'Focus'),
      passive(strike),
      attack(5, 'Force'),
      passive(trait, masteryTraits[trait]),
      attack(6, 'Surge'),
      speed(4, 'Rhythm'),
      attack(12, title),
    ],
    [
      speed(4, 'Tempo'),
      passive(motion),
      speed(4, 'Cadence'),
      passive('reach'),
      attack(5, 'Precision'),
      speed(5, 'Momentum'),
      [title, 'tiles', 1, '+1 movement tile'],
    ],
    [
      passive('maxHp'),
      passive('manaRegen'),
      attack(5, 'Pressure'),
      passive(guard),
      speed(4, 'Patience'),
      passive('damageReduction'),
      ['bow', 'crossbow', 'spear', 'wand'].includes(tree)
        ? [title, 'reach', 1, '+1 range']
        : [title, 'radius', 1, '+1 area radius'],
    ],
  ][column][tier - 1];
}
function masteryBudget(profile = localPlayer) {
  return clamp(2 + Math.floor(Number(profile?.level) || 1), 3, 60);
}
function masteryCost(ranks) {
  return Object.values(ranks).reduce((total, row) => total + row[0] + row[1] + row[2], 0);
}
function masteryDepths(row) {
  let crowned = false;
  return [0, 1, 2].map((index) => {
    const depth = clamp(Math.trunc(Number(row?.[index]) || 0), 0, crowned ? 6 : 7);
    if (depth === 7) crowned = true;
    return depth;
  });
}
function masteryRanks(ranks, profile) {
  let left = masteryBudget(profile);
  const entries = {};
  for (const key of Object.keys(masteryTrees)) {
    if (!ranks?.[key]) continue;
    const row = masteryDepths(ranks[key]).map((n) => {
      const count = Math.min(left, n);
      left -= count;
      return count;
    });
    if (row.some(Boolean)) entries[key] = row;
  }
  return entries;
}
function masterySafeElement(key) {
  return Object.hasOwn(masterySchools, key) ? key : 'fire';
}
function masteryElement(profile = localPlayer) {
  return masterySafeElement(profile?.tacticalMastery?.element);
}
const masteryNormalize = normalizeProfile;
normalizeProfile = function (raw) {
  const p = masteryNormalize(raw),
    saved = p.tacticalMastery || {};
  const state = (p.tacticalMastery = {
    version: 1,
    element: masterySafeElement(saved.element),
    ranks: masteryRanks(saved.ranks, p),
    spare: typeof saved.spare === 'string' ? saved.spare : '',
    granted: !!saved.granted,
    builds: Array.isArray(saved.builds) ? saved.builds.slice(0, 3) : [],
    // Store one undo per slot/tree in the packed profile. Never send these with combat presence.
    previousBuilds: Array.isArray(saved.previousBuilds) ? saved.previousBuilds.slice(0, 3) : [],
    refunded: Object.fromEntries(
      Object.keys(masteryTrees)
        .filter((key) => saved.refunded?.[key])
        .map((key) => [key, masteryDepths(saved.refunded[key])]),
    ),
  });
  if (!state.granted) {
    const starter = {
      id: 'starter-patrol',
      baseId: 'patrol_sword',
      kind: 'weapon',
      rarity: 'Common',
      level: 1,
      upgradeLevel: 0,
      createdAtMs: now(),
      locked: true,
    };
    const existing = [...p.inventory, ...p.pendingLoot, ...p.stash].some((it) => it?.id === starter.id);
    if (existing) state.granted = true;
    else if (p.inventory.length < MAX_INVENTORY) {
      p.inventory.push(starter);
      state.granted = true;
    } else if (p.pendingLoot.length < 40) {
      p.pendingLoot.push(starter);
      state.granted = true;
    }
  }
  return p;
};

function masteryEquipment(profile, slot) {
  return itemBase(profile?.inventory?.find((i) => i.id === profile.equipment?.[slot]));
}
function masteryWeapon(profile = localPlayer) {
  return masteryEquipment(profile, 'weapon')?.weaponType || 'bow';
}
// Effects are precomputed once per tree and branch depth, never in the draw loop.
const masteryEffects = {};
for (const tree of Object.keys(masteryTrees)) {
  masteryEffects[tree] = [0, 1, 2].map((column) => {
    const levels = [{}];
    for (let n = 1; n <= 7; n++) {
      const [, key, val] = masteryNode(tree, column, n),
        last = levels[n - 1];
      levels.push({ ...last, [key]: (last[key] || 0) + val });
    }
    return levels;
  });
}
function masteryPower(tree, row) {
  const effects = {};
  if (!row || !Object.hasOwn(masteryEffects, tree)) return effects;
  const levels = masteryDepths(row);
  for (let i = 0; i < 3; i++) {
    const part = masteryEffects[tree][i][levels[i]];
    for (const key in part) effects[key] = (effects[key] || 0) + part[key];
  }
  return effects;
}
function masteryTactics(school = 'weapon', combat = null) {
  const tree = school === 'weapon' ? (combat ? combat.weaponType : masteryWeapon()) : school;
  const row = combat ? combat.mastery?.[school] : localPlayer?.tacticalMastery?.ranks?.[tree];
  const bonuses = masteryPower(tree, row);
  return {
    damage: 1 + (bonuses.damage || 0) / 100,
    recovery: 1 - (bonuses.recovery || 0) / 100,
    radius: bonuses.radius || 0,
    reach: bonuses.reach || 0,
  };
}
function masteryStride(profile = localPlayer) {
  let n = 4;
  for (const slot of ['weapon', 'armor', 'charm']) n += masteryEquipment(profile, slot)?.tiles || 0;
  for (const tree of [masteryWeapon(profile), masteryElement(profile)]) {
    if (profile?.tacticalMastery?.ranks?.[tree]?.[1] === 7) n++;
  }
  return clamp(n, 2, 8);
}
const masteryStats = calculateDerivedStats;
calculateDerivedStats = function () {
  const stats = masteryStats();
  if (!localPlayer) return stats;
  for (const tree of [masteryWeapon(), masteryElement()]) {
    const mods = masteryPower(tree, localPlayer.tacticalMastery?.ranks?.[tree]);
    for (const [stat, val] of Object.entries(mods)) {
      if (['tiles', 'damage', 'recovery', 'radius', 'reach'].includes(stat)) continue;
      if (stat.endsWith('Mult')) stats[stat] *= 1 + val;
      else stats[stat] = (Number(stats[stat]) || 0) + val;
    }
  }
  return stats;
};
const masteryPublic = publicCombatData;
publicCombatData = function () {
  const data = masteryPublic(),
    element = masteryElement();
  const ranks = localPlayer.tacticalMastery?.ranks || {};
  data.masteryElement = element;
  data.stride = masteryStride();
  const active = {};
  for (const school of Object.keys(masterySchools)) if (ranks[school]) active[school] = ranks[school];
  if (ranks[data.weaponType]) active.weapon = ranks[data.weaponType];
  if (Object.keys(active).length) data.mastery = active;
  return data;
};

// Swap from the combat dock via masterySwapWeapon. Manual equipment changes
// use the same recovery, while changing the reserve alone costs no action.
function masteryReserve() {
  if (!localPlayer) return null;
  const spare = getItem(localPlayer.tacticalMastery?.spare),
    active = localPlayer.equipment.weapon;
  return spare?.kind === 'weapon' && spare.id !== active
    ? spare
    : localPlayer.inventory.find((i) => i.kind === 'weapon' && i.id !== active) || null;
}
function masterySwapName() {
  const spare = masteryReserve();
  return spare ? itemName(spare) : '';
}
const masteryEquip = equipItem;
function masterySwapWeapon() {
  const spare = masteryReserve();
  if (!spare) return false;
  localPlayer.tacticalMastery.spare = localPlayer.equipment.weapon;
  masteryEquip(spare.id);
  return true;
}
function masteryCommitSwitch() {
  if (map?.isTown) return true;
  if (!tacticalReady()) {
    toast('Wait for your next action to switch.', 1400);
    return false;
  }
  gridClear();
  tacticalLock(2000);
  return true;
}
equipItem = function (id) {
  const item = getItem(id);
  if (!item || item.kind === 'consumable' || id === localPlayer.equipment[item.kind]) return;
  if (!masteryCommitSwitch()) return;
  if (item.kind === 'weapon') localPlayer.tacticalMastery.spare = localPlayer.equipment.weapon;
  masteryEquip(id);
};
const masteryInventory = renderInventory;
renderInventory = function (force = false) {
  masteryInventory(force);
  if (!localPlayer || (!force && !inventoryModal.classList.contains('open'))) return;
  const summary = document.querySelector('#statSummary small');
  if (summary)
    summary.innerHTML = summary.innerHTML.replace(/Move \d+ms/, 'Move ' + masteryStride() + ' tiles');
};
function masteryPortrait(type, armor = getItem(localPlayer.equipment?.armor)?.baseId) {
  if (gridArmorSprite(armor)) return gridSuitMarkup(armor, 'mt-portrait');
  const style = ['bow', 'crossbow', 'dagger'].includes(type)
    ? 'ranger'
    : ['staff', 'wand', 'tome'].includes(type)
      ? 'mage'
      : 'knight';
  return `<span aria-hidden="true" class="mt-portrait ${style}"></span>`;
}
const masteryCompare = renderComparison;
renderComparison = function (item) {
  masteryCompare(item);
  if (!item || item.kind === 'consumable') return;
  const panel = document.getElementById('comparisonPanel'),
    desc = panel.querySelector('.viewerDescription');
  if (item.kind === 'weapon' || item.kind === 'armor') {
    const hero = panel.querySelector('.itemViewerHero');
    if (hero) {
      hero.classList.add('mt-hero');
      const art = hero.querySelector('.itemViewerArt');
      if (art)
        art.outerHTML = masteryPortrait(
          itemBase(item)?.weaponType || masteryWeapon(),
          item.kind === 'armor' ? item.baseId : undefined,
        );
    }
  }
  const after = masteryStride({
    ...localPlayer,
    equipment: { ...localPlayer.equipment, [item.kind]: item.id },
  });
  const stride = document.createElement('div');
  stride.style.cssText = 'margin-block:8px;color:#b3e6da;font-weight:700';
  stride.textContent = 'Movement   ' + masteryStride() + ' → ' + after + ' tiles';
  desc?.after(stride);
  for (const delta of panel.querySelectorAll('.delta'))
    if (delta.textContent.startsWith('Movement cooldown')) delta.remove();
  if (item.kind !== 'weapon' || item.id === localPlayer.equipment.weapon) return;
  const reserve = document.createElement('button');
  reserve.textContent = masteryReserve()?.id === item.id ? 'In reserve' : 'Set as reserve';
  reserve.onclick = () => {
    localPlayer.tacticalMastery.spare = item.id;
    queueSave();
    renderInventory();
    renderActionDock();
  };
  panel.querySelector('.viewerActions')?.append(reserve);
};

function masteryRefresh(message) {
  invalidateStatCaches();
  const stats = derivedStats();
  localPlayer.hp = Math.min(localPlayer.hp, stats.maxHp);
  localPlayer.mana = Math.min(localPlayer.mana, stats.maxMana);
  queueSave();
  renderActionDock();
  renderInventory();
  setPresence();
  renderSkills('mastery');
  if (message) toast(message, 1350);
}
function masteryPreset(index, apply) {
  const state = localPlayer.tacticalMastery;
  if (!apply) {
    const next = deepClone({
      element: masteryElement(),
      spare: masteryReserve()?.id || '',
      equipment: localPlayer.equipment,
      ranks: state.ranks,
      skills: ensureEquippedSkills(),
    });
    const previous = state.builds[index];
    if (previous) {
      // Repeated taps must not erase the recovery copy.
      if (JSON.stringify(previous) === JSON.stringify(next)) {
        toast('This build is already saved.', 1200);
        return;
      }
      state.previousBuilds[index] = previous;
    }
    state.builds[index] = next;
    queueSave();
    renderSkills('mastery');
    return;
  }
  if (!map?.isTown) return;
  const preset = state.builds[index];
  if (!preset?.equipment) return;
  for (const slot of ['weapon', 'armor', 'charm', 'spellbook']) {
    const id = preset.equipment[slot];
    if (id && getItem(id)?.kind !== slot) {
      toast('That build needs a missing ' + slot + '.', 1700);
      return;
    }
  }
  if (preset.spare && getItem(preset.spare)?.kind !== 'weapon') {
    toast('The reserve weapon is missing.', 1700);
    return;
  }
  if (preset.skills?.some((id) => id && !unlockedAbilityIds().includes(id))) {
    toast('Activate the matching advanced path first.', 1700);
    return;
  }
  localPlayer.equipment = { ...preset.equipment };
  localPlayer.equippedSkills = [...preset.skills];
  ensureEquippedSkills();
  state.element = masterySafeElement(preset.element);
  state.ranks = masteryRanks(preset.ranks, localPlayer);
  state.spare = preset.spare || '';
  masteryRefresh('Build ' + (index + 1) + ' equipped');
}

const masteryStyle = document.createElement('style');
masteryStyle.textContent = `
#skillsModal .modalCard,#inventoryModal .modalCard {
  background:linear-gradient(145deg,#182a37,#101d2a 54%,#0d1924);
  border:1px solid #465668;border-radius:15px;color:#f4f5eb;
  box-shadow:0 20px 85px #01070bc9,inset 0 1px 0 #b9d3ff12;
}
#inventoryModal h2{font-size:20px}
.mt-portrait{display:block;flex:none;width:90px;height:90px;background-image:url('./gridbound-actors.webp');background-size:212% 212%;background-repeat:no-repeat;filter:drop-shadow(0 4px 4px #03070b80);pointer-events:none}
.mt-portrait.ranger{background-position:left top}
.mt-portrait.knight{background-position:98% top}
.mt-portrait.mage{background-position:left 95%}
#inventoryModal .mt-hero{grid-template-columns:90px minmax(0,1fr);padding:6px;border-radius:10px;background:radial-gradient(ellipse at 12% 50%,#3f5569,#162535 75%);border:1px solid #455e72}
.mt .mt-outfit{display:flex;align-items:center;gap:10px}
.mt .mt-outfit .mt-portrait{width:76px;height:76px}
.mt .mt-outfit h3{margin-bottom:8px}
.mt .mt-nav .mt-outfit{margin-top:auto;border-top:1px solid #364a5e;padding-top:12px}
.mt .mt-nav .mt-portrait{width:59px;height:59px}
@media(max-width:820px){.mt .mt-nav .mt-outfit{display:none}}
#skillsModal .buildTabs,#skillsModal .modalHeader,#inventoryModal .modalHeader{background:#152635}
#skillsModal .buildTabs{background:none}
#skillsModal .modalCard {width:min(1100px,calc(100vw - 24px));padding:19px 21px;scrollbar-width:thin}
#skillsModal .modalHeader,#inventoryModal .modalHeader{border-bottom:1px solid #364551;padding-bottom:12px;margin-bottom:12px}
#skillsModal h2,#inventoryModal h2{font:600 25px Georgia,serif;letter-spacing:.15px;color:#f9e0b0}
#skillsModal .buildTabs{margin:0 0 12px}
@media(max-width:620px){#inventoryModal .modalHeader h2{font-size:18px}}
#skillsModal .buildTab{font-size:13px;font-weight:700;border:1px solid #3b5266;border-radius:6px;padding:9px 14px;color:#b7c9d8;background:#1a2936}
#skillsModal .buildTab.active{color:#ffdea6;background:#43392b;border-color:#b99456}
#skillsModal .skillChoice,#skillsModal .abilityLibraryCard,#inventoryModal .itemCard{border-radius:8px;background:#ffffff06}
#skillsModal .skillChoice.available{border-color:#be9e68}
#skillsModal .skillSchool{background:none;border-color:#364551}
#skillsModal .abilitySlot{background:#11202e;border:1px dashed #4e6d88;border-radius:9px}
#skillsModal .abilitySlot.filled{border:1px solid #d0ae73;background:#ffffff09}
#skillsModal .abilityLibraryCard.equipped{border:1px solid #b7955d}
#skillPointLine{color:#b7c9d8;font-size:13px}
#skillPointLine:empty{display:none}
#skillsModal .mt {--gold:#efc989;--muted:#a1b4c7;--line:#364a5e;--base:#122030;
  grid-column:1/-1;display:grid;grid-template-columns:172px minmax(0,1fr) 226px;gap:14px;
  font:500 13px/1.4 system-ui,sans-serif;min-width:0;color:#e6eff8;text-align:left}
#skillsModal .mt *{box-sizing:border-box}
#skillsModal .mt button,#skillsModal .mt select,#skillsModal .mt input{
  appearance:none;border:1px solid var(--line);color:#dfe9f4;font:600 12px/1.3 system-ui,sans-serif;background:#182b3b;
  border-radius:7px;padding:8px;cursor:pointer;min-height:35px;transition:border-color .12s,background .12s}
#skillsModal .mt input{width:100%;cursor:text}
#skillsModal .mt select{cursor:pointer;width:100%;appearance:auto;min-width:0;overflow:hidden;text-overflow:ellipsis}
#skillsModal .mt .mt-gold{background:#f2ce92;color:#171b21;border-color:#ffdda5}
#skillsModal .mt button:disabled{cursor:default;opacity:.68}
#skillsModal .mt .mt-heading button{padding:5px 9px;min-height:30px}
#skillsModal .mt button:hover:enabled,#skillsModal .mt button:focus-visible{background:#2a4054;color:#fff;border-color:var(--accent)}
#skillsModal .mt button.chosen{border-color:var(--accent);background:color-mix(in srgb,var(--accent) 13%,#162535);color:var(--accent)}
.mt h3,.mt h4{font:500 22px Georgia,serif;letter-spacing:.1px;color:var(--accent);margin:0}
.mt h4{font-size:18px}
.mt p{color:var(--muted);font:500 12px/1.5 system-ui,sans-serif;margin:0}
.mt small,.mt .kicker{font:700 10px/1.4 system-ui,sans-serif;letter-spacing:1.3px;text-transform:uppercase;color:var(--muted)}
.mt .gold{color:var(--gold)}
.mt .mt-nav,.mt .mt-status,.mt .mt-board{display:flex;flex-direction:column;gap:9px;min-width:0}
.mt .mt-list{display:flex;flex-direction:column;gap:4px;overflow-y:auto;scrollbar-width:thin;height:432px;padding-right:4px}
#skillsModal .mt .mt-list button{text-align:left;display:flex;align-items:center;gap:7px;border-color:transparent;background:transparent}
#skillsModal .mt .mt-list button.chosen{border-color:var(--accent);background:#ffffff0d}
.mt .mt-list i{height:9px;width:9px;display:block;background:var(--hue);transform:rotate(45deg);border-radius:2px;flex:none}
.mt .mt-list span{flex:1}
.mt .mt-list b{color:var(--muted);font-size:11px}
.mt .row{display:flex;align-items:center;justify-content:space-between;gap:7px}
.mt .row>*{flex:1 1 auto}
.mt .mt-card,.mt .mt-board{border:1px solid var(--line);border-radius:10px;background:#0d192663;padding:14px}
.mt .mt-card{display:flex;flex-direction:column;gap:11px}
.mt .mt-card hr{width:100%;height:1px;border:0;background:var(--line);margin:0}
.mt .mt-board{background:radial-gradient(ellipse at 50% 30%,#31445972,transparent 66%),#0a1724}
.mt .mt-board .row>*{flex:0 0 auto}
.mt .mt-heading{display:flex;align-items:center;justify-content:space-between;gap:6px}
.mt .mt-heading .num{font-size:17px;line-height:1.25;font-weight:700;letter-spacing:0;color:var(--gold)}
.mt .mt-heading .points{text-align:right}
.mt .mt-map{overflow:auto;scrollbar-width:thin;touch-action:pan-x pan-y}
.mt .mt-tree{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));grid-auto-flow:row;gap:11px 14px;min-width:295px;padding:5px 0;align-items:stretch}
.mt .mt-tree .head{text-align:center;font:600 13px Georgia,serif;letter-spacing:.1px;color:#d3dfe9}
#skillsModal .mt button.node{position:relative;display:flex;align-items:center;justify-content:center;gap:7px;text-align:left;min-height:42px;padding:6px 7px;background:#122131;border:1px solid #2b4054;color:#90a6b8}
.mt .node:before{content:'';position:absolute;top:-12px;left:calc(50% - 1px);height:11px;width:2px;background:var(--line)}
#skillsModal .mt .node.learned{background:color-mix(in srgb,var(--accent) 12%,#142433);border-color:color-mix(in srgb,var(--accent) 57%,#142433);color:var(--accent)}
#skillsModal .mt .node.learned:before{background:var(--accent)}
#skillsModal .mt .node.next{color:#fff;border-color:#8199ad}
#skillsModal .mt button.node.selected{border-color:var(--gold);background:#433727;color:#ffe6b8}
.mt .node svg{display:block;flex:none}
.mt .node .node-detail{display:block;min-width:0;overflow-wrap:anywhere}
.mt .node .sub{display:block;font-size:10px;font-weight:500;opacity:.85}
.mt .node.cap{box-shadow:inset 0 0 9px #ffdc8a15}
.mt .mt-status .effect{font-weight:650;font-size:15px;line-height:1.3;color:#e9f3ff}
.mt .mt-status .mt-tip{font-size:12px;line-height:1.45;min-height:38px;color:var(--muted)}
.mt .preview svg{width:46%;height:65px}
.mt .mt-combos{margin-top:4px}
.mt .mt-combos p{margin-top:4px;display:flex;flex-wrap:wrap;column-gap:14px;font-size:11px}
.mt .mt-combos b{color:#dce7ef;font-weight:650}
.mt .foot{margin-top:auto;border-top:1px solid var(--line);padding-top:10px}
.mt .mt-presets{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;grid-column:1/-1}
.mt .mt-presets .wide{grid-column:1/-1}
.mt .mt-presets .mt-card{min-width:0}
.mt .mt-presets .row{margin-top:auto}
@media(max-width:980px){
 #skillsModal .mt{grid-template-columns:148px minmax(0,1fr) 186px;gap:9px}
 .mt .mt-tree{gap:11px 6px}
 .mt .node .sub{display:none}
 #skillsModal .mt button.node{font-size:11px}
 .mt .mt-card,.mt .mt-board{padding:10px}
}
@media(max-width:820px){
 #skillsModal .modalCard{padding:12px}
 #skillsModal .mt{grid-template-columns:minmax(0,1fr) 200px}
 .mt .mt-nav{grid-column:1/-1;display:grid;grid-template-columns:auto 1fr;align-items:center}
 .mt .mt-list{height:auto;flex-direction:row;overflow-x:auto;grid-column:1/-1;touch-action:pan-x;padding:0 0 4px}
 #skillsModal .mt .mt-list button{flex:0 0 auto;white-space:nowrap}
 .mt .mt-list i{display:none}
}
@media(max-width:620px){
 #skillsModal .mt{display:flex;flex-direction:column}
 #skillsModal .mt .mt-status{display:grid;grid-template-columns:1fr}
 #skillsModal .mt .mt-heading button{max-width:105px;font-size:11px}
 .mt .mt-presets{grid-template-columns:minmax(0,1fr)}
 .mt .mt-tree{min-width:240px}
 #skillsModal .mt button.node{padding:5px 1px;gap:3px;min-height:36px;font-size:10px;flex-direction:column}
 .mt .node svg{width:13px;height:13px}
 .mt .mt-tree .head{font-size:11px}
 .mt .mt-status .selection{position:sticky;bottom:3px;z-index:1;background:#182936}
 #skillsModal .buildTab{font-size:12px;padding:8px}
}
`;
document.head.append(masteryStyle);

// The original acquisition and six-slot editor remain available as adjacent
// tabs. Reusing the modal preserves its touch, focus and Escape behaviour.
const masteryView = { tree: null, group: 'elements', column: 0, tier: 1, search: '', zoom: 1 };
const masteryGlyphs = {
  damage: 'M4 16L15 5H19V9L8 20M4 13L11 20M6 18L3 21',
  recovery: 'M13 2L4 14H11L10 22L20 9H13Z',
  armor: 'M12 3L20 6V11Q20 17 12 21Q4 17 4 11V6ZM12 7V16',
  reach: 'M4 20L19 5M8 5H19V16M4 11V20H13',
  radius: 'M12 2L22 12L12 22L2 12ZM12 7L17 12L12 17L7 12Z',
  moveMult: 'M3 7L9 12L3 17M11 7L17 12L11 17',
  crit: 'M12 2L15 9L22 12L15 15L12 22L9 15L2 12L9 9Z',
  maxHp: 'M12 20L4 12Q0 4 8 4Q11 4 12 7Q13 4 16 4Q24 4 20 12Z',
  manaRegen: 'M12 2Q18 10 18 14A6 6 0 1 1 6 14Q6 10 12 2ZM9 14Q9 17 12 17',
  crown: 'M3 6L8 11L12 4L16 11L21 6L19 17H5ZM6 20H18',
  learned: 'M3 12L9 18L21 6',
};
function masteryGlyph(stat, tier, owned) {
  const path = owned
    ? masteryGlyphs.learned
    : tier === 7
      ? masteryGlyphs.crown
      : masteryGlyphs[stat] || masteryGlyphs.crit;
  return `<svg aria-hidden="true" viewBox="0 0 24 24" width="18" height="18"><path d="${path}" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
}
function masteryPreview(line, power, key) {
  let content = '';
  const skill = SKILLS[(line ? 'grid_line_' : 'grid_area_') + key],
    range = (skill?.range || 6) + (power.reach || 0);
  const radius = (skill?.radius || 2) + (power.radius || 0);
  for (let y = 0; y < 9; y++)
    for (let x = 0; x < 9; x++) {
      const hit = line ? x === 4 && y !== 8 && y >= 8 - range : Math.abs(x - 4) + Math.abs(y - 4) <= radius;
      const c = hit ? 'var(--accent)' : line && x === 4 && y === 8 ? '#fff' : '#344b60';
      content += `<rect x="${x * 10 + 1}" y="${y * 10 + 1}" width="8" height="8" fill="${c}" rx="1.5"/>`;
    }
  return '<svg aria-hidden="true" viewBox="0 0 90 90">' + content + '</svg>';
}
function masterySelectTree(key) {
  const row = localPlayer.tacticalMastery.ranks[key] || [0, 0, 0];
  masteryView.tree = key;
  masteryView.column = 0;
  masteryView.tier = Math.min(row[0] + 1, 7);
}
function openMastery() {
  if (!localPlayer) return;
  masteryView.group = 'elements';
  masteryView.search = '';
  masterySelectTree(masteryElement());
  openGameModal(skillsModal);
  renderSkills('mastery', true);
}
function masteryRenderPresets(container) {
  const state = localPlayer.tacticalMastery,
    spare = masteryReserve();
  const weapons = localPlayer.inventory.filter(
    (item) => item.kind === 'weapon' && item.id !== localPlayer.equipment.weapon,
  );
  const options = weapons
    .map(
      (w, i) =>
        `<option value="${i}" ${w === spare ? 'selected' : ''}>${escapeHtml(itemName(w))} · ${escapeHtml(w.rarity)}</option>`,
    )
    .join('');
  const slots = ensureEquippedSkills()
    .map((id) => SKILLS[id]?.name)
    .filter(Boolean);
  let cards = '';
  for (let i = 0; i < 3; i++) {
    const preset = state.builds[i];
    const primary = getItem(preset?.equipment?.weapon);
    const summary = primary ? itemName(primary) : 'Weapon unavailable';
    cards += `<section class="mt-card"><small>Build 0${i + 1}</small>
      <h4>${preset ? escapeHtml(summary) : 'Empty slot'}</h4>
      <p>${preset ? masterySchools[masterySafeElement(preset.element)][0] + ' · ' + masteryCost(masteryRanks(preset.ranks, localPlayer)) + ' mastery points' : 'Save your active gear, reserve, skills and mastery.'}</p>
      <div class="row">
      <button data-store="${i}">${preset ? 'Overwrite' : 'Save here'}</button>
      ${preset ? `<button class="mt-gold" data-apply="${i}" ${map?.isTown ? '' : 'disabled'}>Equip</button>` : ''}
      </div>
      ${state.previousBuilds[i] ? `<button data-undo-build="${i}">Undo overwrite</button>` : ''}
    </section>`;
  }
  container.innerHTML = `<section class="mt-presets">
    <div class="mt-card"><small>Active weapon</small>
    <div class="mt-outfit">${masteryPortrait(masteryWeapon())}<div><h3>${escapeHtml(itemName(equippedWeapon()))}</h3>
    <p>${masterySchools[masteryElement()][0]} · ${masteryStride()} movement · ${Math.round(derivedStats().armor)} armor</p></div></div></div>
    <div class="mt-card"><label for="mtReserve" class="kicker">Reserve weapon</label>
    <select id="mtReserve" ${weapons.length ? '' : 'disabled'}>${options || '<option>Find a second weapon</option>'}</select>
    <p>Use Swap in battle to change weapons.</p></div>
    <div class="mt-card"><small>Equipped abilities</small><p>${slots.join(' · ') || 'Research abilities in Learn & Paths, then equip up to six.'}</p>
    <button data-edit>Edit six slots</button></div>
    <div class="wide"><h4>Saved builds</h4><p>Equip in the village. Keep the matching items in your bag.</p></div>
    ${cards}</section>`;
  container.querySelector('select').onchange = (e) => {
    const next = weapons[Number(e.target.value)];
    if (!next) return;
    state.spare = next.id;
    queueSave();
    renderActionDock();
  };
  container.onclick = (e) => {
    const button = e.target.closest('button');
    if (!button) return;
    if (button.hasAttribute('data-edit')) return renderSkills('equip');
    const { store, apply, undoBuild } = button.dataset;
    if (store !== undefined) return masteryPreset(Number(store), false);
    if (apply !== undefined) return masteryPreset(Number(apply), true);
    if (undoBuild !== undefined && state.previousBuilds[undoBuild]) {
      state.builds[undoBuild] = state.previousBuilds[undoBuild];
      state.previousBuilds[undoBuild] = null;
      queueSave();
      renderSkills('mastery');
    }
  };
}
function masteryTreeNav(parent) {
  const arms = masteryView.group === 'arms';
  const state = localPlayer.tacticalMastery,
    trees = Object.keys(arms ? masteryArms : masterySchools);
  const active = arms ? masteryWeapon() : masteryElement();
  const list = parent.querySelector('.mt-list'),
    x = list.scrollLeft,
    y = list.scrollTop;
  list.innerHTML =
    trees
      .filter((key) => masteryTrees[key][0].toLowerCase().includes(masteryView.search.trim().toLowerCase()))
      .map((key) => {
        const [name, color] = masteryTrees[key],
          spent = state.ranks[key]?.reduce((s, v) => s + v, 0);
        return `<button data-tree="${key}" class="${key === masteryView.tree ? 'chosen' : ''}" style="--hue:${color}" aria-pressed="${key === masteryView.tree}">
      <i></i><span>${name}</span><b>${spent || ''} ${active === key ? '✓' : ''}</b></button>`;
      })
      .join('') || '<p>No matching trees</p>';
  list.scrollTop = y;
  list.scrollLeft = x;
}
function masteryRenderTree(host) {
  const state = localPlayer.tacticalMastery,
    v = masteryView;
  if (!v.tree) masterySelectTree(masteryElement());
  const { tree: key, column, tier } = v,
    entry = masteryTrees[key],
    weapon = v.group === 'arms';
  const active = weapon ? masteryWeapon() === key : masteryElement() === key;
  const ranks = state.ranks[key] || [0, 0, 0];
  const points = masteryBudget() - masteryCost(state.ranks);
  const refund = state.refunded[key];
  const restoreCost = refund ? refund.reduce((sum, depth) => sum + depth, 0) : 0;
  const current = ranks[column],
    owned = tier <= current,
    exclusive = tier === 7 && ranks.includes(7) && !owned;
  const [name, stat, , effect] = masteryNode(key, column, tier);
  const canBuy = !exclusive && points > 0 && current === tier - 1;
  const gated = exclusive
    ? 'One capstone per tree. Refund your current capstone first.'
    : owned
      ? current === tier
        ? 'Refund this rank to recover one point.'
        : 'Refund higher nodes in this branch first.'
      : tier > current + 1
        ? 'Requires ' + masteryNode(key, column, tier - 1)[0] + '.'
        : !points
          ? 'Level up or refund a point to continue.'
          : 'Spend one mastery point.';
  const power = masteryPower(key, ranks);
  let nodes = entry
    .slice(2, 5)
    .map((label) => '<div class="head">' + label + '</div>')
    .join('');
  for (let r = 1; r <= 7; r++)
    for (let b = 0; b < 3; b++) {
      const [label, kind, , desc] = masteryNode(key, b, r),
        learned = ranks[b] >= r,
        selected = b === column && r === tier;
      const next = ranks[b] + 1 === r && !(r === 7 && ranks.includes(7));
      const classes = [
        'node',
        learned ? 'learned' : next ? 'next' : '',
        selected ? 'selected' : '',
        r === 7 ? 'cap' : '',
      ].join(' ');
      nodes += `<button class="${classes}" data-branch="${b}" data-tier="${r}" aria-pressed="${selected}" aria-label="${label} · ${desc} · ${learned ? 'Learned' : next ? 'Available' : 'Locked'}">
      ${masteryGlyph(kind, r, learned)}<span class="node-detail">${label}<span class="sub">${desc}</span></span></button>`;
    }
  const reactionElement = weapon ? gridElement(SKILLS.grid_quick, { weaponType: key }) : key;
  const reactions = Object.entries(gridReactions).flatMap(([pair, [name, mult]]) => {
    const parts = pair.split(':');
    if (!parts.includes(reactionElement)) return [];
    const partner = parts.find((id) => id !== reactionElement);
    return ['<span><b>' + gridName(partner) + '</b> · ' + name + ' ×' + mult + '</span>'];
  });
  const scope = ['damage', 'recovery', 'reach', 'radius'].includes(stat)
    ? 'Applies to ' + entry[0].toLowerCase() + ' techniques.'
    : weapon
      ? 'Passive while wielding this weapon type.'
      : 'Passive while this element is active.';
  host.style.setProperty('--accent', entry[1]);
  host.innerHTML = `<nav class="mt-nav">
      <div class="row"><button data-group="elements" class="${weapon ? '' : 'chosen'}">Elements</button><button data-group="arms" class="${weapon ? 'chosen' : ''}">Weapons</button></div>
      <input type="search" id="mtFind" aria-label="Find a mastery tree" placeholder="Find a tree" value="${escapeHtml(v.search)}">
      <div class="mt-list"></div>
      <div class="mt-outfit">${masteryPortrait(weapon ? key : masteryWeapon())}<div><small>${weapon && !active ? 'Preview' : 'Equipped'}</small>
        <p>${WEAPON_TYPE_LABELS[weapon ? key : masteryWeapon()]}<br>${masterySchools[masteryElement()][0]}</p></div></div>
    </nav>
    <section class="mt-board">
      <div class="mt-heading"><div><small>${weapon ? 'Weapon' : 'Element'} · ${active ? 'Equipped' : 'Preview'}</small><h3>${entry[0]}</h3></div>
        ${weapon || active ? '' : `<button data-channel class="mt-gold">Channel ${entry[0]}${map?.isTown ? '' : ' · 2s'}</button>`}
        <div class="points"><div class="num">${points} / ${masteryBudget()}</div><small>Points left</small></div>
      </div>
      <div class="mt-map"><div class="mt-tree" style="zoom:${v.zoom}">${nodes}</div></div>
      ${reactions.length ? `<div class="mt-combos"><small>${gridName(reactionElement)} reactions · PvE</small><p>${reactions.join('')}</p></div>` : ''}
      <div class="row foot"><p>7 tiers · Pick one capstone</p>
        <div><button aria-label="Zoom out" data-zoom="-1">−</button> <button aria-label="Reset zoom" data-zoom="0">${Math.round(v.zoom * 100)}%</button> <button aria-label="Zoom in" data-zoom="1">+</button></div>
      </div>
    </section>
    <aside class="mt-status">
      <section class="mt-card selection">
        <small>${entry[column + 2]} · ${tier === 7 ? 'Capstone' : 'Tier ' + tier}</small>
        <h4>${name}</h4>
        <div><div class="effect">${effect}</div><p>${scope}</p></div>
        <div class="mt-tip">${gated}</div>
        <button data-upgrade class="${owned ? '' : 'mt-gold'}" ${(owned ? current === tier : canBuy) ? '' : 'disabled'}>${owned ? 'Refund rank' : 'Unlock · 1 point'}</button>
      </section>
      <section class="mt-card">
        <small>${entry[0]} · Current bonuses</small>
        <p>+${power.damage || 0}% damage · −${power.recovery || 0}% recovery<br>+${power.reach || 0} range · +${power.radius || 0} area</p>
        ${
          weapon
            ? `<p>${active ? 'Active on your equipped weapon.' : 'Equip a matching weapon to activate this tree.'}</p>`
            : `<div class="preview row">${masteryPreview(true, power, key)}${masteryPreview(false, power, key)}</div>
          <p>Lance · Burst</p>
          <p>${active ? 'Active element' : 'Channel above to equip both techniques.'}</p>`
        }
      </section>
      <div class="mt-card"><p>Start with 3 points. Gain 1 per level up to 60. ${map?.isTown ? 'Refunds are free here.' : 'Each change takes a 2s action.'}</p>
        <button data-reset ${ranks.some(Boolean) && map?.isTown ? '' : 'disabled'}>Refund ${entry[0]} tree</button>
        ${restoreCost && !state.ranks[key] && map?.isTown
          ? `<button data-undo-refund ${points < restoreCost ? 'disabled' : ''}>Undo refund · ${restoreCost} pt</button>
             ${points < restoreCost ? '<p>Free up ' + (restoreCost - points) + ' more points to restore.</p>' : ''}`
          : ''}
      </div>
    </aside>`;
  masteryTreeNav(host);
  const find = host.querySelector('#mtFind');
  find.oninput = () => {
    v.search = find.value;
    masteryTreeNav(host);
  };
  host.onclick = (e) => {
    const button = e.target.closest('button');
    if (!button || button.disabled) return;
    const d = button.dataset;
    if (d.group) {
      v.group = d.group;
      v.search = '';
      masterySelectTree(v.group === 'arms' ? masteryWeapon() : masteryElement());
    } else if (d.tree) masterySelectTree(d.tree);
    else if (d.branch !== undefined) {
      v.column = Number(d.branch);
      v.tier = Number(d.tier);
    } else if (d.zoom !== undefined) {
      v.zoom = Number(d.zoom) ? clamp(v.zoom + Number(d.zoom) * 0.1, 0.8, 1.6) : 1;
    } else if (d.channel !== undefined) {
      if (weapon || active || !masteryCommitSwitch()) return;
      state.element = key;
      masteryRefresh(entry[0] + ' channeled');
      return;
    } else if (d.upgrade !== undefined) {
      // Combat loadout changes cost an action, including single refunds.
      if (!masteryCommitSwitch()) return;
      const depths = [...ranks];
      depths[column] += owned ? -1 : 1;
      if (depths.some(Boolean)) state.ranks[key] = depths;
      else delete state.ranks[key];
      v.tier = owned ? tier : Math.min(7, tier + 1);
      delete state.refunded[key];
      masteryRefresh();
      return;
    } else if (d.reset !== undefined && map?.isTown && state.ranks[key]) {
      state.refunded[key] = [...state.ranks[key]];
      delete state.ranks[key];
      masterySelectTree(key);
      masteryRefresh();
      return;
    } else if (d.undoRefund !== undefined && map?.isTown && !state.ranks[key]) {
      if (!restoreCost || masteryBudget() - masteryCost(state.ranks) < restoreCost) return;
      state.ranks[key] = [...refund];
      delete state.refunded[key];
      masterySelectTree(key);
      masteryRefresh();
      return;
    }
    renderSkills('mastery');
    if (d.branch !== undefined && matchMedia('(max-width:620px)').matches) {
      document.querySelector('#skillsModal .selection')?.scrollIntoView({ block: 'nearest' });
    }
  };
}
const masteryBaseRender = renderSkills;
skillsViewTab = 'equip';
const masteryClose = closeGameModal;
closeGameModal = function (modal) {
  masteryClose(modal);
  if (modal === skillsModal && skillsViewTab === 'mastery') skillsViewTab = 'equip';
};
renderSkills = function (tab = skillsViewTab, force = false) {
  if (!localPlayer) return;
  const previous = skillsViewTab;
  if (!force && !skillsModal.classList.contains('open')) {
    skillsRenderDirty = true;
    skillsViewTab = tab;
    return;
  }
  const tabs = document.getElementById('skillsTabs'),
    wrap = document.getElementById('skillChoices');
  const card = skillsModal.querySelector('.modalCard');
  const oldList = wrap.querySelector('.mt-list'),
    oldTree = wrap.querySelector('.mt-map');
  const scroll = [card.scrollTop, oldList?.scrollTop, oldList?.scrollLeft, oldTree?.scrollLeft];
  skillsModal.querySelector('h2').textContent = 'Mastery & abilities';
  if (tab === 'mastery') {
    skillsViewTab = tab;
    skillsRenderDirty = false;
    document.getElementById('skillPointLine').textContent = '';
    tabs.replaceChildren();
    const host = document.createElement('div');
    host.className = 'mt';
    host.style.setProperty('--accent', '#edc980');
    wrap.replaceChildren(host);
    if (masteryView.group === 'builds') masteryRenderPresets(host);
    else masteryRenderTree(host);
    if (previous === tab) {
      const list = wrap.querySelector('.mt-list'),
        tree = wrap.querySelector('.mt-map');
      if (list) {
        list.scrollTop = scroll[1] || 0;
        list.scrollLeft = scroll[2] || 0;
      }
      if (tree) tree.scrollLeft = scroll[3] || 0;
    }
  } else {
    masteryBaseRender(tab, force);
    tabs.replaceChildren();
  }
  for (const [id, title] of [
    ['mastery', 'Mastery'],
    ['builds', 'Builds'],
    ['equip', 'Equip 6'],
    ['learn', 'Learn & Paths'],
  ]) {
    const button = document.createElement('button');
    button.className = 'buildTab';
    button.classList.toggle(
      'active',
      id === (tab === 'mastery' && masteryView.group === 'builds' ? 'builds' : tab),
    );
    button.textContent = title;
    button.onclick = () => {
      if (id === 'mastery') return openMastery();
      if (id === 'builds') {
        masteryView.group = 'builds';
        renderSkills('mastery');
      } else renderSkills(id);
      card.scrollTop = 0;
    };
    tabs.append(button);
  }
  if (previous === tab) card.scrollTop = scroll[0];
};
