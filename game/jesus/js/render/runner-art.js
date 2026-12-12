import { atlas } from '../assets/painted.js';
import { ASSET_CATALOG, sampleFrame } from '../assets/asset-manager.js';

// Tight alpha bounds. Each row keeps the source clip's exact frame order.
// Source position and animation timing deliberately come from separate data.
const frames = {
  "idle": {sheet:"runner-1", cels:[[63,28,76,180],[286,27,76,180],[505,27,78,180],[729,28,77,179],[950,28,78,179],[1174,28,76,179],[1395,27,76,180],[1618,28,76,179]]},
  "walk": {sheet:"runner-1", cels:[[40,253,126,174],[267,254,119,173],[487,254,119,174],[712,253,110,174],[916,253,130,175],[1155,253,117,175],[1377,253,118,175],[1576,254,142,175]]},
  "run": {sheet:"runner-1", cels:[[25,481,152,166],[238,480,156,168],[466,483,154,167],[689,487,168,163],[904,484,171,166],[1134,482,161,167],[1357,495,160,154],[1589,483,151,167]]},
  "stop": {sheet:"runner-1", cels:[[24,704,148,167],[230,705,189,166],[472,705,170,167],[694,708,175,163],[927,711,159,160],[1154,707,152,164],[1387,695,82,177],[1618,695,75,177]]},
  "accelerate": {sheet:"runner-2", cels:[[67,18,117,230],[316,28,129,216],[554,33,163,211],[819,34,165,210],[1078,35,174,209],[1323,33,190,211]]},
  "dash": {sheet:"runner-2", cels:[[38,332,154,167],[267,328,183,170],[521,331,185,167],[759,342,257,158],[1058,317,205,181],[1332,316,165,182]]},
  "jump": {sheet:"runner-2", cels:[[36,600,148,157],[264,570,174,185],[539,541,182,214],[796,567,189,186],[1069,558,171,198],[1327,563,169,189]]},
  "double-jump": {sheet:"runner-2", cels:[[22,848,175,159],[279,836,165,176],[521,781,200,228],[788,818,208,192],[1055,808,204,204],[1316,807,198,202]]},
  "fall": {sheet:"runner-3", cels:[[21,36,199,215],[273,42,214,210],[534,42,171,210],[786,39,200,212],[1046,48,200,204],[1310,42,199,210]]},
  "land": {sheet:"runner-3", cels:[[26,331,187,170],[265,333,211,171],[534,362,197,140],[798,306,172,199],[1069,297,149,208],[1344,292,127,213]]},
  "wall-slide": {sheet:"runner-3", cels:[[26,550,182,192],[288,557,179,185],[554,567,181,171],[812,575,183,168],[1078,570,166,174],[1345,593,156,155]]},
  "wall-jump": {sheet:"runner-3", cels:[[21,800,181,202],[286,799,196,205],[533,826,238,176],[781,808,242,194],[1057,821,180,183],[1293,811,220,191]]},
  "attack": {sheet:"runner-4", cels:[[23,32,181,210],[278,34,198,208],[537,36,208,206],[784,36,250,206],[1043,35,254,207],[1339,36,182,206]]},
  "holy-light": {sheet:"runner-4", cels:[[52,292,133,207],[305,295,173,204],[554,294,203,204],[799,295,207,204],[1056,294,240,205],[1359,295,131,204]]},
  "fire-rain": {sheet:"runner-4", cels:[[39,548,148,205],[288,534,165,218],null,[793,554,226,199],[1066,565,218,188],[1354,554,134,200]]},
  "shield": {sheet:"runner-4", cels:[[21,812,189,195],[280,810,199,197],[547,810,189,198],[794,811,207,197],[1065,811,195,197],[1353,806,137,204]]},
  "dodge": {sheet:"runner-5", cels:[[37,116,155,127],[278,121,184,121],[538,132,204,110],[802,100,187,141],[1071,71,185,171],[1327,56,162,185]]},
  "hurt": {sheet:"runner-5", cels:[[72,302,141,199],[305,301,149,200],[568,304,148,197],[811,322,144,179],[1073,328,127,173],[1329,334,150,167]]},
  "death": {sheet:"runner-5", cels:[[51,567,176,186],[290,613,170,140],[526,624,215,129],[799,643,204,110],[1050,674,221,80],[1302,683,212,70]]},
  "recover": {sheet:"runner-5", cels:[[56,874,167,137],[316,847,148,164],[572,868,151,142],[819,821,142,189],[1080,811,118,199],[1332,799,134,211]]},
  "glide": {sheet:"runner-6", cels:[[28,21,167,223],[268,17,219,227],[516,20,252,226],[780,32,254,215],[1056,33,222,214],[1325,24,183,222]]},
  "heal": {sheet:"runner-6", cels:[[54,286,133,216],[295,286,149,216],[552,286,151,216],[801,285,191,217],[1061,286,195,217],[1349,286,135,217]]},
  "interact": {sheet:"runner-6", cels:[[37,550,206,203],[297,593,178,161],[549,581,180,172],[798,554,180,200],[1056,557,207,197],[1355,549,128,204]]},
  "victory": {sheet:"runner-6", cels:[[51,791,140,222],[319,789,153,224],[572,790,139,223],[798,791,195,222],[1056,786,178,227],[1336,791,170,222]]},
};

export function drawRunner(c, actor, action, point, poseTime = 0, opacity = 1) {
  const clip = frames[action];
  if (!clip) return false;
  const image = atlas(clip.sheet);
  if (!image) return false;

  const meta = ASSET_CATALOG['player.jesus.' + action];
  const sampled = sampleFrame(meta, poseTime);
  // The old Fire Rain clip contains a nearly empty cell at the top of
  // the cast. Keep the raised-hand pose through that beat before release.
  const frame = action === 'fire-rain' && sampled.index === 2 ? meta.frames[1] : sampled;
  const rect = clip.cels[frame.index];
  if (!rect) return false;
  const [sx, sy, width, height] = rect;
  const bounds = frame.contentBounds;
  const pivot = frame.origin || meta.origin;
  const scale = actor.spriteScale || actor.h / (frame.collider || meta.collider).height;
  c.save();
  c.globalAlpha = opacity;
  // Reuse the requested high-detail silhouette pass for a fine warm rim.
  // The low-detail path makes just the original unfiltered sprite draw.
  if (c.shadowBlur > 0) {
    c.shadowColor = '#fff3bdf5';
    c.shadowOffsetY = 0;
  }
  c.translate(point.x + actor.w * .5, point.y + actor.h);
  c.scale((actor.facing || 1) * scale, scale);
  c.drawImage(image, sx, sy, width, height,
    bounds.x - pivot.x, bounds.y - pivot.y, bounds.width, bounds.height);
  c.restore();
  return true;
}
