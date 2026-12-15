// Footing at the center of each model in models.mjs, in tile units. Side
// decorations and moving parts (flags, barrels, steam) aren't footholds.
// Both upgrade paths on each tower retain the same central housing.
const tops = {
  gate: 0,
  turret: 1.22, rocket: 1.22, acorn: 1.29, web: 1.39, laser: 1.61, tesla: 1.61,
  generator: 1.08, decoy: 1.08, workshop: 1.31, repair: 1.23,
  drum: .88, slime: .64, shield: 1.35, diffuser: 1.13,
  tunnel: .42, burrow: .42, flea: .78, rabbit: .75,
  alarm: 1.89, watchtower: 1.89, lookout: 1.41,
  storage: .85, farm: .39, depot: .82,
  canopy: 1.27, medical: 1.37, command: 1.34, barracks: 1.34,
};

export function roofHeight(structure) {
  if (!structure || structure.hp === 0) return 0;
  const { type, hp, maxHp } = structure;
  // Match the broken post and intact cap in ModelBatch.wall().
  const post = type === 'wall' ? .61 : type === 'barricade' ? .754 : type === 'ultra-wall' ? .93 : 0;
  if (post) return post * (hp < .35 * maxHp ? .74 : 1) + .16;
  return Object.hasOwn(tops, type) ? tops[type] : 0;
}
