// Row-major order in the six-column painted atlas. Keep the viewBox in tile
// units so icons stay sharp at any dock size and share one image download.
const atlas = Object.freeze([
  'move', 'attack', 'guard', 'bloomcall', 'sporehop', 'belch',
  'sporeburst', 'seedgrove', 'nectar', 'broodlings', 'rootguard', 'thornfield',
  'pinshot', 'pollenstep', 'mycelium', 'germinate', 'wrongnote', 'blinkbite',
  'foldhorn', 'omen', 'laughinghex', 'crookedswap', 'pocketmaws', 'grinward',
  'cinders', 'crosscut', 'riftstep', 'rift', 'detonate', 'concordance',
  'mercy', 'sanctuary', 'ray', 'starstep', 'wardray', 'bellmotes',
  'aegislink', 'sanctum', 'sunlance', 'prismwall', 'dawnseal', 'choirswap'
]);
const columns = 6;
const rows = Math.ceil(atlas.length / columns);
const tiles = new Map(atlas.map((kind, i) => [kind, i]));
const devices = ['hatchery', 'beacon', 'bomb'];
export const ABILITY_ICON_KEYS = Object.freeze([...atlas, ...devices]);

export function abilityIcon(kind) {
  if(devices.includes(kind))return `<svg class="ability-icon" viewBox="0 0 1 1" aria-hidden="true" focusable="false"><image href="./flag-capture/assets/paint/${kind}.webp" width="1" height="1"/></svg>`;
  const tile = tiles.get(kind) ?? tiles.get('guard');
  const x = tile % columns, y = Math.floor(tile / columns);
  return `<svg class="ability-icon" viewBox="${x} ${y} 1 1" preserveAspectRatio="xMidYMid slice" overflow="hidden" aria-hidden="true" focusable="false"><image href="./flag-capture/assets/paint/commands.webp" width="${columns}" height="${rows}"/></svg>`;
}
