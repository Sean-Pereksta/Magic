import { gift, spell, shimmer } from './miracle-sprites.js';
import { MIRACLES } from '../powers/miracles.js';
import { clamp } from '../common.js';
import { band, line, oval, polygon, glow, star, TAU, wrap } from './paint.js';

const GOLD='#ffdc78', ICE='#a6f4ff', PALE='#fffae1';
const INK = {
  seraphim:ICE,sprint:GOLD,waterStride:'#52e5ff',angels:'#afaeff',magnet:'#ff8da6',stillness:'#97e4ce',
  pillar:'#ffeda1',footsteps:'#ff986a',breeze:'#b7ffb3',heavenBread:'#ffbd54',star:'#ffeb94',
  radiance:'#ffdc5c',lightPath:'#a3ffdb',thunder:'#bca7ff',livingWater:'#7abaff',mantle:'#e694ff',
  seaMiracle:ICE,chariot:'#ff9653',ascent:'#ffe479',parting:'#64dcfd',creation:'#ffe289',intervention:PALE,
};
function glyph(c,id,ink) {
  c.lineCap='round';c.lineJoin='round';c.strokeStyle=ink;c.lineWidth=2;
  switch(id) {
    case 'seraphim':case 'ascent':
      for(const side of [-1,1])for(let j=0;j<4;j++)oval(c,j%2?ink:PALE,side*(7-j),-3+j*3,10-j*1.5,1.8,-side*.78);
      if(id==='ascent')star(c,0,-8,6,GOLD);
      break;
    case 'sprint':
      polygon(c,ink,-3,-10,5,-8,4,0,12,4,12,8,-4,8,-4,2);
      line(c,PALE,2,-12,-6,-7,-6);line(c,PALE,2,-14,-1,-7,-1);line(c,PALE,2,-10,5,-7,5);break;
    case 'waterStride':case 'seaMiracle':case 'parting':
      for(let j=0;j<2;j++){
        const y=j*5+3;
        if(id==='parting'){line(c,ink,2,-11,y,-7,y-2,-4,y);line(c,ink,2,11,y,7,y-2,4,y);}
        else line(c,ink,2,-12,y,-7,y-2,0,y+1,7,y-2,12,y);
      }
      if(id==='seaMiracle'){
        c.beginPath();c.moveTo(-12,3);c.quadraticCurveTo(2,-18,10,-4);c.quadraticCurveTo(5,-7,4,3);c.fillStyle=PALE;c.fill();
      }else star(c,0,-6,6,PALE);
      break;
    case 'angels':
      polygon(c,ink,-10,-8,0,-11,10,-8,8,4,0,12,-8,4);
      polygon(c,'#485193',0,-8,7,-6,5,3,0,8);star(c,0,-1,6,PALE);break;
    case 'magnet':
      c.lineWidth=5;c.beginPath();c.moveTo(-8,-9);c.lineTo(-8,1);c.arc(0,1,8,Math.PI,0,true);c.lineTo(8,-9);c.stroke();
      line(c,PALE,5,-8,-10,-8,-7);line(c,PALE,5,8,-10,8,-7);break;
    case 'stillness':case 'chariot':
      c.beginPath();c.arc(0,0,10,0,TAU);c.stroke();
      if(id==='stillness')line(c,PALE,2.6,0,-7,0,0,5,3);
      else for(let j=0;j<6;j++){c.rotate(TAU/6);line(c,ink,1.9,0,0,0,10,3,14);}
      break;
    case 'footsteps':case 'livingWater':
      c.fillStyle=ink;c.beginPath();c.moveTo(0,-13);c.bezierCurveTo(3,-6,9,-2,9,4);
      c.bezierCurveTo(9,14,-9,14,-9,4);c.quadraticCurveTo(-9,0,0,-13);c.fill();
      if(id==='footsteps')polygon(c,PALE,0,-2,4,7,0,10,-5,6);else oval(c,PALE,-4,3,1.4,3.6,.36);break;
    case 'pillar':
      for(const i of [-1,0,1])line(c,ink,3,6*i,9,6*i,-5);
      line(c,PALE,2,-10,-5,0,-12,10,-5);break;
    case 'breeze':
      for(const j of [-1,0,1]){
        const y=j*6,x=j===0?10:5;
        c.beginPath();c.moveTo(-11,y);c.quadraticCurveTo(x+6,y+2,x,y-4);c.stroke();
      }break;
    case 'heavenBread':
      oval(c,ink,0,0,13,8,-.35);
      for(let i=-1;i<2;i++)line(c,PALE,2,5*i-2,-5-1.5*i,5*i+1,0-1.5*i);break;
    case 'lightPath':case 'creation':
      line(c,ink,3,-11,8,-4,8,-4,2,3,2,3,-4,10,-4);star(c,-5,-6,6,PALE);break;
    case 'thunder':polygon(c,PALE,1,-13,-10,2,-2,2,-4,13,11,-3,3,-3,7,-13);break;
    case 'mantle':polygon(c,ink,-12,10,-7,-8,0,-13,7,-8,12,10,1,5,-3,8);oval(c,'#453059',0,-5,4,5);break;
    case 'intervention':line(c,GOLD,6,-9,-3,9,-3);line(c,PALE,6,0,-10,0,11);break;
    default:
      if(id==='radiance')for(let j=0;j<8;j++){c.rotate(TAU/8);line(c,ink,2,9,0,13,0);}
      else{c.save();c.rotate(Math.PI/4);star(c,0,0,11,ink);c.restore();}
      star(c,0,0,id==='radiance'?8:14,PALE);
  }
}
// The same cutouts appear in the world, pause list, Journal and Endless draft.
// The gilded frame signals a rare pickup without hiding its distinct silhouette.
export function drawEmblem(c, id, x, y, radius, time = 0) {
  const rare = MIRACLES[id]?.rare, ink = INK[id] || GOLD;
  c.save();
  c.translate(x, y);
  glow(c, 0, 0, radius * 1.65, ink + 'ae');
  if (rare) shimmer(c, 'ring', 0, 0, radius * 2.68, 1, time * .6);
  if (!gift(c, id, 0, 0, radius * (rare ? 1.72 : 2.1))) {
    // Preserve the identity of each pickup if the optional sheet failed.
    c.scale(radius / 20, radius / 20);
    oval(c, '#13213a', 0, 0, 19);
    glyph(c, id, ink);
  }
  c.restore();
}

export function drawGift(c, p, t) {
  if (p.type !== 'wind' && !Object.hasOwn(MIRACLES, p.type)) return false;
  const x = p.x + (p.w || 28) / 2;
  const y = p.y + (p.h || 28) / 2 + (p.grounded ? 0 : Math.sin(t * 3 + p.x) * 3);
  if (p.type === 'wind') return gift(c, p.type, x, y, 37);
  const rare = MIRACLES[p.type].rare;
  drawEmblem(c, p.type, x, y, rare ? 25 : 21, t);
  const phase = wrap(t * .72 + p.x * .006, 1);
  shimmer(c, 'gleam', x + 14 * Math.sin(phase * TAU), y - 16, 17,
    Math.sin(phase * Math.PI), phase * 2);
  return true;
}
export function drawHints(c,world,p,view,t) {
  const m=p.miracles||{},lantern=p.powers?.lantern;
  if(!lantern&&!m.star&&!m.parting)return;
  let closest=null,min=Infinity;
  function beacon(e) {
    const x=e.x+e.w/2,y=e.y-15,dist=Math.hypot(x-p.x,y-p.y);
    if(dist>(m.star?1300:610))return;
    if(x<view.x||x>view.x+view.w||y<view.y||y>view.y+view.h){
      if(dist<min){min=dist;closest={x,y};}return;
    }
    glow(c,x,y,32,'#ffdc789e');
    if (!gift(c,'star',x,y,25+4*Math.sin(t*3))) star(c,x,y,8,PALE);
  }
  for(const e of world.pickups||[])if(!e.collected&&e.secret)beacon(e);
  for(const e of world.platforms||[]){
    if(!e.secret||e.dead||e.hidden||e.x>view.x+view.w||e.x+e.w<view.x)continue;
    if(!m.star&&Math.abs(p.x-e.x)>610)continue;
    line(c,GOLD,2,e.x,e.y,e.x+e.w,e.y);
    if (!spell(c,'gleam',e.x+e.w/2,e.y,21,21)) star(c,e.x+e.w/2,e.y,5,PALE);
  }
  if(lantern)for(const e of world.switches||[])if(!e.activated)beacon(e);
  if(closest){
    const angle=Math.atan2(closest.y-p.y,closest.x-p.x);
    c.save();c.translate(p.x+p.w/2,p.y+p.h/2);c.rotate(angle);
    polygon(c,GOLD,44,-7,58,0,44,7,48,0);c.restore();
  }
}
// Layered behind the runner, using the exact light-bridge surfaces the physics
// step produced. Only the foam drifts, never the playable top or landing ends.
function wave(c, x, y, width, facing, t, quality) {
  c.save();
  c.translate(x + width * .5, y);
  c.scale(facing < 0 ? -1 : 1, 1);
  const phase = Math.sin(t * 5);
  spell(c, 'crest', -width * .16, 43 + phase * 2, width * .86, 113);
  spell(c, 'ribbon', 0, 18, width, 57);
  spell(c, 'spray', -width * .28, -5 + phase * 3, 84, 45);
  if (quality > .46) {
    // Water peels off the rear as the crest advances.
    for (let i = 0; i < 4; i++) {
      const k = wrap(t * 1.3 + i / 4, 1);
      shimmer(c, 'bubble', -26 - 108 * k, -17 - Math.sin(k * Math.PI) * (18 + i * 4) + 35 * k, 6 + i, 1 - k);
    }
    shimmer(c, 'spray', width * .35, 3 + phase * 3, 58, .7);
  }
  c.restore();
}

function bridge(c, e, t, quality) {
  const { x, y, w, kind } = e;
  const parted = kind === 'parting', gold = kind === 'creation';
  const count = Math.ceil(w / 130);
  const step = w / count;
  for (let i = 0; i < count; i++) {
    const center = x + (i + .5) * step;
    spell(c, parted ? 'ribbon' : 'stone', center, y + 11, step + 1, parted ? 31 : 24);
    if (quality > .46) {
      const phase = wrap(t * .9 + center * .013, 1);
      shimmer(c, parted ? 'bubble' : 'gleam', center + (phase - .5) * step, y - 5 - 12 * phase,
        gold ? 14 : 10, Math.sin(phase * Math.PI));
    }
  }
  if (!parted && !gold) {
    c.fillStyle = band(c, 0, y - 5, 0, y + 26, '#a5fff400', '#76fff997', '#53dbec00');
    c.fillRect(x, y - 5, w, 31);
  }
}

export function drawMiracles(c, world, view, t, quality, facing = 1) {
  c.save();
  for (const e of world.lightBridges || []) {
    const { x, y, w } = e;
    if (x > view.x + view.w + 32 || x + w < view.x - 32 || y > view.y + view.h + 36 || y < view.y - 120) continue;
    c.globalAlpha = clamp(e.life * 6, .36, 1);
    if (e.kind === 'seaMiracle') wave(c, x, y, w, facing, t, quality);
    else bridge(c, e, t, quality);
    // A bright top keeps each temporary ledge clear, including during a fade.
    line(c, PALE, 2.4, x, y, x + w, y);
  }
  for (const f of world.embers || []) {
    if (f.x < view.x - 32 || f.x > view.x + view.w + 32 || f.y < view.y - 20 || f.y > view.y + view.h + 60) continue;
    c.globalAlpha = Math.min(1, f.life * 2);
    const height = 34 + 6 * Math.sin(f.x + t * 13);
    if (quality > .46) glow(c, f.x, f.y - 9, 26, '#ff5204e0');
    if (!spell(c, 'flame', f.x, f.y - height / 2, 42, height))
      glow(c, f.x, f.y - 12, 21, '#ff5204ed');
    if (quality > .75 && f.life > .75)
      shimmer(c, 'embers', f.x, f.y - 21, 49, .82);
  }
  if (world.bolt) {
    const { x, y, life } = world.bolt;
    const length = Math.max(80, y - view.y + 26);
    c.globalAlpha = clamp(life * 6, 0, 1);
    if (!spell(c, 'bolt', x, y - length * .5, Math.min(215, length * .56), length))
      line(c, PALE, 3, x - 24, y - length, x + 12, y - 90, x - 9, y - 65, x, y);
    glow(c, x, y, 67, '#a1e8ffdf');
    shimmer(c, 'gleam', x, y, 33 + 80 * life, .98);
  }
  c.restore();
}

// The shoulder is the anchor. The primaries follow the main wing stroke with
// a short delay, folding close to the body when the runner dives.
function wings(c, t, glide, ascent, quality) {
  const angle = t * (glide ? 3.2 : 9);
  const flap = glide ? .11 : .38;
  const span = ascent ? 79 : 63;
  for (const side of [-1, 1]) {
    c.save();
    c.scale(side, 1);
    c.rotate(Math.sin(angle) * flap);
    if (quality > .46) {
      c.save();
      c.rotate(.36 + .14 * Math.sin(angle - .65));
      spell(c, 'wing', span * .42, -span * .15, span * .82, span * .55);
      c.restore();
    }
    spell(c, 'wing', span * .45, -span * .28, span, span * .72);
    if (ascent && quality > .46) {
      const k = wrap(t * .85 + side * .19, 1);
      shimmer(c, 'feather', 38 + 19 * k, -5 + 60 * k, 14, Math.sin(k * Math.PI) * .9, k);
    }
    c.restore();
  }
}

function wake(c, p, m, t, quality, feet) {
  const running = Math.abs(p.vx) > 84;
  c.save();
  c.scale(p.facing < 0 ? -1 : 1, 1);
  if (m.chariot || (m.sprint && m.footsteps)) {
    if (running) {
      spell(c, 'blaze', -61, 9, 124, 64);
      if (quality > .46) shimmer(c, 'embers', -53, 14, 105, .83, t);
    }
    shimmer(c, 'wheel', -12, 7, 68, .96, t * (running ? 8 : 1.5));
  } else if (running && (m.sprint || m.breeze || p.boosts?.wind || p.dashTimer)) {
    if (m.breeze || p.boosts?.wind) spell(c, 'gust', -57, 6, 112, 48);
    const n = Math.ceil(5 * quality);
    for (let i = 0; i < n; i++) {
      const k = wrap(i / n + t * 2, 1);
      shimmer(c, m.breeze ? 'feather' : 'gleam', -11 - k * 91, i * 8 - 12, 16 - 7 * k, 1 - k, .5);
    }
  }
  if (p.swimming) {
    for (let j = 0; j < 4; j++) {
      const k = wrap(j * .25 + t * .7, 1);
      shimmer(c, 'bubble', -8 - 27 * k, 27 - 54 * k, 6 + j, 1 - k);
    }
  } else if (p.swimLaunch || p.waterContact && (m.livingWater || m.waterStride || p.powers?.waterWalk)) {
    spell(c, 'spray', -14, feet - 8, 75, 38);
    if (m.thunder) shimmer(c, 'bolt', -25, feet - 16, 50, .9);
  }
  c.restore();
}
// Reserve the outline around the body for defensive charges. Ambient effects
// stay behind the runner and do not cover the next landing or enemy tells.
export function drawPlayerLight(c, p, pos, t, quality, chapter) {
  const m = p.miracles || {}, powers = p.powers || {};
  const bright = m.radiance || m.chariot || p.pillarTimer;
  const feet = p.h * .56;
  c.save();
  c.translate(pos.x + p.w / 2, pos.y + p.h * .44);
  if (bright || chapter === 'garden' || chapter === 'catacombs' || powers.lantern)
    glow(c, 0, 0, bright ? 110 : 90, bright ? '#fff48df0' : '#ffc14a91');

  if (p.pillarTimer > 0) {
    const height = 96 + 170 * clamp(1 - p.pillarTimer / .42, 0, 1);
    c.save();
    c.globalAlpha = Math.min(1, p.pillarTimer * 8);
    spell(c, 'column', 0, height * .5 + 9, 104, height);
    spell(c, 'embers', 0, 16, 87, 88);
    c.restore();
  }
  if (m.radiance || p.abilityState === 'holy-light') {
    const active = p.abilityState === 'holy-light';
    const halo = active ? 120 - (p.attackTimer || 0) * 130 : 93 + 6 * Math.cos(t * 3);
    c.save();
    c.rotate(t * .44);
    c.globalAlpha = active ? .94 : .68;
    gift(c, 'radiance', 0, 0, halo);
    c.restore();
    if (quality > .46) shimmer(c, 'embers', 0, -4, halo * 1.15, .88);
    if (m.angels && p.pulseDelay > .93) {
      const k = (1.5 - p.pulseDelay) / .57;
      shimmer(c, 'ring', 0, 0, 94 + k * 170, .59 * (1 - k), t);
    }
  }
  if (p.abilityState === 'fire-rain') {
    spell(c, 'flame', 0, -6, 90, 94);
    shimmer(c, 'embers', 0, -18, 138, .84, t);
  }
  const skyward = m.sprint && (powers.wings || m.seraphim);
  if ((skyward || m.seraphim || m.ascent) && !p.onGround && !p.swimming)
    wings(c, t, p.state === 'glide', m.ascent || skyward, quality);
  wake(c, p, m, t, quality, feet);
  if (m.stillness || p.peaceTimer) {
    shimmer(c, 'ring', 0, 0, 99, .84, -t * .55);
    shimmer(c, 'feather', Math.cos(t) * 41, Math.sin(t) * 41, 16, .95, t);
  }
  if (m.magnet) {
    const count = Math.ceil(7 * quality);
    for (let j = 0; j < count; j++) {
      const a = t * 2 + j * 2.4;
      const k = wrap(t * .95 + j / count, 1), r = (1 - k) * 64 + 25;
      if (m.star && j % 2 === 0) {
        gift(c, 'star', Math.cos(a) * r, Math.sin(a) * r, 11 + k * 6);
      } else {
        shimmer(c, 'gleam', Math.cos(a) * r, Math.sin(a) * r, 10 + k * 8, Math.sin(k * Math.PI), a);
      }
    }
  }
  if (m.heavenBread) {
    const k = wrap(t * .7, 1);
    shimmer(c, 'embers', 0, feet - 28 - k * 35, 53, Math.sin(k * Math.PI) * .82);
  }
  if (m.thunder && !p.waterContact) {
    const z = -35 * (p.facing || 1);
    shimmer(c, 'bolt', z, 2, 31, .75 + .18 * Math.cos(t * 6));
  }
  const charges = m.angels || 0;
  for (let j = 0; j < charges; j++) {
    const a = t * 2 + j * TAU / charges;
    const u = Math.cos(a) * 41, v = Math.sin(a) * 40;
    if (quality > .46) glow(c, u, v, 20, '#ffe379');
    gift(c, 'angels', u, v, 20);
  }
  if (m.mantle || m.intervention || powers.finalGrace) {
    const id = m.intervention ? 'intervention' : m.mantle ? 'mantle' : 'finalGrace';
    gift(c, id, 0, -41 + Math.sin(t * 3) * 2, 22);
  }
  c.restore();
}
