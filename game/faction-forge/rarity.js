// Collection rarity is permanent. It never changes with battle rank or Forge tier.
export const RARITIES = Object.freeze({
  common:    {label:'Common', color:'#a5adb8', weight:65},
  rare:      {label:'Rare', color:'#479aff', weight:25},
  epic:      {label:'Epic', color:'#b074ff', weight:8},
  legendary: {label:'Legendary', color:'#ff8b31', weight:2}
});
const tiers = {
  common: 'rifleman vguard medic suppressor phaser blade guardian hellspawn roach defiler blood',
  rare: 'vrocket miner shieldcap marksman flakgunner wardmaker runebinder spitter viper carrion huskeater',
  epic: 'emp signalhawk breachram storm architect golem eclipseweaver matron burrower siphonleech scentstalker',
  legendary: 'bunkertrooper railbreaker chronoweaver miragewarden soulshepherd gravitytitan hiveherald luremaw'
};
export const CARD_RARITY = Object.freeze(Object.fromEntries(
  Object.entries(tiers).flatMap(([tier,keys])=>keys.split(' ').map(key=>[key,tier]))
));
// One-off match offers never enter the collection pool.
const extraRarity={
  banner_frontline:'common',sharpshooter_doctrine:'epic',emergency_medkit:'rare',
  anti_armor_rounds:'epic',swarm_instinct:'rare',arcane_battery:'rare',poisoned_blades:'epic',
  opening_volley:'rare',forced_march:'common',bodyguard:'rare',sabotage:'epic',cleanse:'common',
  wide:'common',spearhead:'common',protected_backline:'rare',ambush:'rare'
};
export const rarityFor=key=>CARD_RARITY[key]||extraRarity[key];
export function draftWeight(card){
  // Keep all five chosen types viable even in a short match.
  return ({common:1,rare:.85,epic:.7,legendary:.55})[rarityFor(card.for||card.key)]||1;
}
export function decorateRarity(node,key){
  const rarity=rarityFor(key),spec=RARITIES[rarity];
  if(!spec||!node)return;
  node.dataset.rarity=rarity;
  node.style.setProperty('--ff-rarity',spec.color);
  node.title=[node.title,spec.label].filter(Boolean).join(' · ');
}
export function rarityLabel(key){return RARITIES[rarityFor(key)]?.label||'';}
