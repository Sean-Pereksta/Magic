// Explicit atlas order keeps saved ids independent of catalogue insertion order.
// The original vector renderer remains available for missing or future gear.
import {objects} from './object-rects.mjs';
export const INVENTORY_ART = [
  'fang', 'shell', 'heart', 'wind', 'satchel', 'mossVest', 'sapwell', 'briarKnuckles',
  'springheart', 'worldroot', 'embergrip', 'kilnVest', 'furnaceCore', 'cinderSpurs', 'phoenixWraps', 'pearlCord',
  'streamshell', 'tidesong', 'siphonFin', 'oceanheart', 'staticWrist', 'skyRunner', 'dynamoLoop', 'thunderfoil',
  'tempestEngine', 'pebbleguard', 'basaltClasp', 'faultHammer', 'geodeWall', 'atlasShell', 'rimecoat', 'frostClaws',
  'glacierLocket', 'snowmend', 'everfrost', 'dawnBeads', 'sunlace', 'haloFists', 'radiantBattery', 'lifegiver',
  'duskMitts', 'veilweave', 'nightdrink', 'eclipseSeal', 'moonreaper', 'bambooKnuckles', 'pebbleGuard', 'emberFang',
  'breezeRibbon', 'riverglassShell', 'frostButton', 'duskBand', 'sunseedPendant', 'foragersPouch', 'trackersKnot', 'springbudLocket',
  'rootstoneCuffs', 'cinderOpener', 'stormstepAnklet', 'tidecallShell', 'rimeScarf', 'duskglassLens', 'dawnthreadBracelet', 'campwalkerBrooch',
  'fruitkeeperClip', 'briarloopBand', 'quakehideBelt', 'charcoalHeart', 'staticRelayCharm', 'dewdropChalice', 'frostguardBrooch', 'nightfangTooth',
  'dawnRelayBell', 'resourceLens', 'trailfinderCompass', 'heartbloomLocket', 'quakeboundBracers', 'furnaceBeads', 'tempestSpurs', 'tidekeeperPearls',
  'glacierAegis', 'moonfangTalon', 'sunweaverSeal', 'supplySatchel', 'trailblazerMedal', 'canopyHeart', 'mountainheartTotem', 'infernoSignet',
  'thunderheadCrest', 'tideglassPendant', 'permafrostMantle', 'eclipseTalon', 'dawnbringerDiadem', 'trailwardStandard', 'prismCompass', 'worldrootHeart',
  'heartOfTheFirstMountain', 'sunforgeCrown', 'eyeOfTheTempest', 'oceanmemoryOrb', 'wintercrownRelic', 'nightsovereignFangs', 'beaconOfTheFirstDawn', 'wanderkingCrown',
  'trailforgersPrism', 'trailrunnerAnklet', 'barkhideWristguards', 'pebblewhistle', 'dewglassPin', 'coalKnotWrap', 'moonthreadSash', 'stormcatchRope',
  'icefernBuckler', 'canopyCarabiner', 'radiantLapel', 'echoheartMedallion', 'flarefootBoots', 'marshcallTotem', 'ridgebreakerGloves', 'glasswingCape',
  'templekeeperLantern', 'mirageBand', 'frostclockRing', 'voltglassTalon', 'bloomguardCloak', 'regentsCompass', 'phoenixMemory', 'abyssalMirror',
  'crownOfStillwater', 'thunderScepter', 'worldwalkerMantle', 'celestialHourglass', 'eclipseDrum', 'kingdomForgeheart', 'omnifruitIdol', 'ingot',
  'starOre', 'crownCore', 'berry', 'tonic', 'salve', 'bondCharm', 'revive', 'trailRibbon',
  'treasureScent', 'scoutFeather', 'campfireSeed', 'relic0', 'relic1', 'relic2', 'relic3', 'relic4',
  'relic5', 'relic6', 'relic7', 'relic8', 'relic9', 'relic10', 'relic11', 'relic12'
];
export function inventorySprite(id,size=64){
  const index=INVENTORY_ART.indexOf(id);
  if(index<0)return '';
  const sheet='items'+String(1+Math.floor(index/16)).padStart(2,'0');
  const [width,height,...frames]=objects[sheet];
  const [x,y,w,h]=frames[index%16];
  const safe=Math.max(24,Math.min(256,Number(size)||64));
  const path=new URL('./paint/'+sheet+'.webp',import.meta.url).href;
  return `<svg class="pt-object" width="${safe}" height="${safe}" data-object="${id}" viewBox="${x} ${y} ${w} ${h}" overflow="hidden" xmlns="http://www.w3.org/2000/svg" aria-hidden="true" focusable="false"><image href="${path}" width="${width}" height="${height}"/></svg>`;
}
