import { drawSigns, hunterLabel } from './hunt-signs.mjs';
import { Battlefield } from './board.mjs';
import { generateWorld } from './worlds.mjs';
import { TOWERS } from './battlefield.mjs';
import { isWall, wallConnections, wallKey } from './walls.mjs';

// A lightweight field atlas for browsers that cannot create a WebGL context.
// Projection, input, interpolation, and combat warning timings match Battlefield.
const themes = {
  'grand-mill': ['#7c6340', '#896f4c', '#b28f58', '#544631'],
  pantry: ['#835442', '#945e46', '#c07d52', '#493332'],
  manor: ['#594750', '#64505a', '#8b535a', '#302832'],
  underground: ['#426568', '#416064', '#6c8282', '#24363d'],
  winter: ['#8daaaa', '#97b4b1', '#bdc6b2', '#3c5262'],
};
const accents = {
  Attack: '#f09a62', Economy: '#ffe078', Support: '#8edbd0', Defense: '#d0cab6',
  Producer: '#a5dd86', Control: '#a7c6e7', Travel: '#cfb1ea', Stealth: '#8ac5b6', Recon: '#b0dfff',
};
const colors = ['#f8d285', '#b8e1ff', '#dcabf2', '#b6e9aa'];
const tau = Math.PI * 2;
function oval(ctx, x, y, w, h, fill) {
  ctx.beginPath();
  ctx.ellipse(x, y, w, h, 0, 0, tau);
  ctx.fillStyle = fill;
  ctx.fill();
}
function line(ctx, a, b, c, d, color, width) {
  ctx.strokeStyle = color;
  ctx.lineWidth = width;
  ctx.beginPath();
  ctx.moveTo(a, b);
  ctx.lineTo(c, d);
  ctx.stroke();
}
function label(ctx, text, x, y, size, color) {
  ctx.font = 'bold ' + size + 'px system-ui, sans-serif';
  ctx.textAlign = 'center';
  ctx.fillStyle = color;
  ctx.fillText(text, x, y);
}

export class FieldMap extends Battlefield {
  reset(mapId, seed, map) {
    this.map = map ?? generateWorld(mapId, seed);
    this.previous = this.state = this.localId = null;
    Object.assign(this.camera, this.map.playerSpawns[0], { follow: true, rotation: 0 });
    this.effects.clear();
    this.facing.clear();
    this.towerAngles.clear();
    this.muzzles.clear();
    this.eventId = this.lastFrame = 0;
    this.lastMini = -Infinity;
    this.palette = themes[this.map.theme] ?? themes['grand-mill'];
    this.dispose();
    this.taps = new AbortController();
    const points = new Map();
    const listen = (name, callback) => this.canvas.addEventListener?.(name, callback, { signal: this.taps.signal });
    const touch = e => points.set(e.pointerId, { x: e.offsetX, y: e.offsetY });
    const pair = () => {
      const [a, b] = points.values();
      return { x: (a.x+b.x)/2, y: (a.y+b.y)/2, width: Math.max(10, Math.hypot(a.x-b.x, a.y-b.y)) };
    };
    listen('pointerdown', e => { if (e.pointerType === 'touch') touch(e); });
    listen('pointermove', e => {
      if (!points.has(e.pointerId)) return;
      const start = points.size === 2 && this.tileX && pair();
      touch(e);
      if (!start) return;
      const end = pair();
      const a = this.coordinates(start.x, start.y), b = this.coordinates(end.x, end.y);
      this.camera.zoom = Math.max(.55, Math.min(1.8, this.camera.zoom * end.width / start.width));
      this.pan(this.camera.x + a.x - b.x, this.camera.y + a.y - b.y);
    });
    for (const key of ['pointerup', 'pointercancel', 'lostpointercapture']) listen(key, e => points.delete(e.pointerId));
  }

  dispose() { this.taps?.abort(); }

  rotate(step) { this.camera.rotation = (this.camera.rotation + step + 4) % 4; }

  toWorld(dx, dy) {
    for (let i = 0; i < this.camera.rotation; i++) [dx, dy] = [dy, -dx];
    return [dx, dy];
  }

  coordinates(x, y) {
    const p = super.coordinates(x, y);
    const [dx, dy] = this.toWorld(p.x - this.camera.x, p.y - this.camera.y);
    return { x: this.camera.x + dx, y: this.camera.y + dy };
  }

  project(x, y) {
    let dx = x - this.camera.x, dy = y - this.camera.y;
    for (let i = 0; i < this.camera.rotation; i++) [dx, dy] = [-dy, dx];
    return [this.width / 2 + (dx-dy)*this.tileX, this.height*.52 + (dx+dy)*this.tileY];
  }

  draw(now, settings, target) {
    if (!this.state) return;
    const { canvas, ctx, state, camera } = this;
    this.width = canvas.clientWidth;
    this.height = canvas.clientHeight;
    if (!this.width || !this.height) return;
    const ratio = Math.min(globalThis.devicePixelRatio || 1, settings.quality === 'low' ? 1 : 1.5);
    if (canvas.width !== Math.round(this.width * ratio)) canvas.width = Math.round(this.width * ratio);
    if (canvas.height !== Math.round(this.height * ratio)) canvas.height = Math.round(this.height * ratio);
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    this.tileX = (this.width < 600 ? 23 : 31) * camera.zoom;
    this.tileY = this.tileX / 2;
    const fraction = Math.max(0, Math.min(1, (now - this.received) / this.duration));
    const player = state.players.find(p => p.id === this.localId);
    if (player && camera.follow) {
      const p = this.position(player, fraction);
      const ease = settings.reduced ? 1 : 1 - Math.exp(-Math.max(0, now - this.lastFrame) / 58);
      camera.x += (p.x - camera.x) * ease;
      camera.y += (p.y - camera.y) * ease;
    }
    this.lastFrame = now;
    ctx.fillStyle = '#0e1b20';
    ctx.fillRect(0, 0, this.width, this.height);
    this.floor();
    drawSigns(this,this.tileX,settings.reduced);
    for (const pin of state.markers ?? []) this.diamond(pin.x, pin.y, '#ffe79f', '#ffbf5755');
    const walls = new Map(state.structures.filter(s => isWall(s.type)).map(s => [wallKey(s.x, s.y), s]));
    if (target) {
      ctx.lineWidth = 2;
      const color = target.available ? '#b7efad' : '#ff9a81';
      this.diamond(target.x, target.y, color, color + '66');
      if (isWall(target.type) && target.available) walls.set(wallKey(target.x, target.y), target);
    }
    const queue = [];
    const collect = (group, kind) => {
      for (const unit of group) {
        const p = this.position(unit, fraction);
        const [x, y] = this.project(p.x, p.y);
        if (x < -95 || y < -40 || x > this.width + 95 || y > this.height + 125) continue;
        const key = Math.round(unit.y) * this.map.size + Math.round(unit.x);
        if (['enemy', 'cheese', 'shot'].includes(kind) && !state.visible?.[key]) continue;
        queue.push({ unit, kind, p, x, y });
      }
    };
    collect(state.pickups, 'cheese');
    collect(state.finds||[], 'cheese');
    collect(state.structures, 'building');
    if (target?.available) collect([target], 'ghost');
    collect(state.enemies, 'enemy');
    collect(state.allies, 'ally');
    collect(state.players, 'player');
    queue.sort((a, b) => (a.y+(a.unit.climbHeight||0)*this.tileY) - (b.y+(b.unit.climbHeight||0)*this.tileY));
    collect(state.projectiles, 'shot');
    this.effects.drawGround(this, now, settings);
    const z = camera.zoom;
    for (const { unit, kind, p, x, y } of queue) {
      if (kind === 'cheese') {
        oval(ctx, x, y + 2, z * 8, z * 4, '#291f1e99');
        oval(ctx, x, y - 4, z * 8, z * 6, '#ffdb6b');
        oval(ctx, x + z * 3, y - 5, z * 2, z * 1.5, '#a76422');
      } else if (kind === 'building' || kind === 'ghost') {
        this.house(unit, x, y, walls, kind === 'ghost');
      } else if (kind === 'shot') {
        this.effects.drawProjectileTrail(this, unit, p, settings);
        oval(ctx, x, y - 17 * z, z * 4, z * 4, unit.kind === 'web' ? '#b5f8ff' : '#ffe6ad');
      } else {
        if (kind === 'ally' && state.selectedAllies?.includes(unit.id)) this.diamond(p.x, p.y, '#abfcf6', '#56d9ce55');
        const lift = unit.climbHeight ? Math.min(27,unit.climbHeight*22)*z : 0;
        this.pawn(unit, kind, x, y-lift, settings.reduced ? 0 : now);
        const cue = kind === 'enemy' ? hunterLabel(unit,state.time) : unit.concealed ? 'Hidden' : '';
        if (cue) {
          ctx.save(); ctx.font='bold 12px system-ui'; ctx.textAlign='center';
          ctx.lineWidth=3; ctx.strokeStyle='#14201f'; ctx.fillStyle='#ffdc9c';
          ctx.strokeText(cue,x,y-45*z); ctx.fillText(cue,x,y-45*z); ctx.restore();
        }
      }
    }
    if (target?.fixed) this.placementMarker(target);
    this.effects.drawForeground(this, now, settings, (i, x, y, w, h = w) => {
      if (w > 0 && h > 0) oval(ctx, x, y, w * .26, h * .26, i === 6 ? '#d6cec059' : '#ffda8799');
    });
    if (now - this.lastMini > 180) {
      this.drawMinimap();
      this.lastMini = now;
    }
  }

  floor() {
    const { ctx, map, tileX, tileY, state, camera, palette } = this;
    const extent = Math.ceil(this.width / (4 * tileX) + this.height / (3.8 * tileY)) + 2;
    const left = Math.max(0, Math.floor(camera.x) - extent);
    const top = Math.max(0, Math.floor(camera.y) - extent);
    ctx.lineWidth = 1;
    for (let y = top; y <= Math.min(map.size - 1, camera.y + extent); y++) {
      for (let x = left; x <= Math.min(map.size - 1, camera.x + extent); x++) {
        const i = y * map.size + x;
        if (!state.explored?.[i]) continue;
        const [sx, sy] = this.project(x, y);
        if (sx < -tileX || sy < -tileY || sx > this.width + tileX || sy > this.height + tileY * 2) continue;
        const tile = map.tiles[y][x];
        const solid = tile === '#';
        const paint = solid ? palette[3] : tile === '~' ? '#3a7681' : palette[tile === ':' ? 2 : (x + y) % 2];
        const known = state.visible[i];
        this.diamond(x, y, '#13212444', known ? paint : (solid ? '#14252a' : '#2b383b'));
        if (solid && known) {
          ctx.save();
          ctx.translate(0, -tileY * .52);
          this.diamond(x, y, '#bdb59855', '#3b3934');
          ctx.restore();
        }
      }
    }
  }

  house(b, x, y, walls, ghost) {
    const { ctx, tileX, tileY, state } = this;
    const def = TOWERS[b.type];
    if (!def) return;
    const color = accents[def.role] || '#efca91';
    const z = tileX / 30;
    ctx.save();
    if (ghost || b.readyAt > state.time || b.dismantleAt) ctx.globalAlpha = .56;
    oval(ctx, x, y, tileX * .8, tileY * .86, '#130f1377');
    if (isWall(b.type)) {
      const links = wallConnections(b, walls);
      if (!links.length) links.push(...(b.axis === 'y' ? [{ x: 0, y: .5 }, { x: 0, y: -.5 }] : [{ x: .5, y: 0 }, { x: -.5, y: 0 }]));
      for (const { x: dx, y: dy } of links) {
        const [ex, ey] = this.project(b.x + dx, b.y + dy);
        line(ctx, x, y - z * 5, ex, ey - z * 5, '#44312a', z * 14);
        line(ctx, x, y - z * 12, ex, ey - z * 12, b.type === 'ultra-wall' ? '#a4bac3' : '#c18f63', z * 6);
      }
      oval(ctx, x, y - z * 11, z * 7, z * 5, '#705345');
      if (b.type === 'gate') label(ctx, '↔', x, y - 6 * z, 16 * z, '#eaffae');
    } else {
      ctx.fillStyle = '#3b302d';
      ctx.fillRect(x - 15*z, y - 24*z, 30*z, 24*z);
      ctx.fillStyle = color;
      ctx.fillRect(x - 16*z, y - 25*z, 32*z, 4*z);
      oval(ctx, x, y - 25*z, z * 16, z * 6, color);
      const initials = def.name.split(' ').map(word => word[0]).join('');
      label(ctx, initials.length === 1 ? def.name.slice(0, 2) : initials, x, y - 6*z, 12*z, '#fff3d5');
      if (def.damage) {
        const a = (b.facing || 0) + Math.PI / 4 + this.camera.rotation * Math.PI / 2;
        line(ctx, x, y - 25*z, x + Math.cos(a)*20*z, y - 25*z + Math.sin(a)*10*z, '#49332c', 5*z);
      }
      if (b.alarmUntil > state.time) label(ctx, '!', x, y - 32*z, 18*z, '#fff694');
    }
    if (!ghost) this.health(x, y - z * 35, b.hp, b.maxHp, '#ade199');
    ctx.restore();
  }

  pawn(unit, kind, x, y, now) {
    const { ctx, state } = this;
    const mouse = kind === 'player', friend = kind === 'ally', cat = unit.type === 'cat';
    const c = mouse ? colors[unit.color] : friend ? '#acd9bd' : cat ? '#ec9a4c' : '#c08785';
    const color = state.time - unit.lastHitAt < 125 ? '#fff2cd' : c;
    const z = this.tileX / 30 * (cat ? 2.2 : mouse ? 1.06 : unit.type === 'flea' ? .66 : 1);
    const facing = (unit.facing || 0) + Math.PI / 4 + this.camera.rotation * Math.PI / 2;
    const turn = Math.cos(facing) < 0 ? -1 : 1;
    ctx.save();
    ctx.translate(x, y);
    ctx.scale(z * turn, z);
    if (!unit.hp || unit.order === 'hide') ctx.globalAlpha = .52;
    oval(ctx, 0, 0, 15, 7, unit.id === this.localId ? '#ffeb9388' : '#110e1899');
    const pace = unit.vx || unit.vy ? Math.abs(Math.sin(now / 105)) * 3 : 0;
    ctx.translate(0, -pace);
    if (mouse && now && unit.climbPhase) {
      const phase = unit.climbProgress * Math.PI;
      if (unit.climbPhase === 'up') {
        ctx.rotate(-.32*Math.sin(phase));
        for (const s of [-1,1]) {
          const reach = -16 + s*7*Math.sin(4*phase);
          line(ctx,3,-7,12,reach,color,3);
          oval(ctx,12,reach,2.4,2.1,'#f5cdad');
        }
      } else if (unit.climbPhase === 'down') ctx.rotate(.24*Math.sin(phase));
      else if (unit.climbPhase === 'land') ctx.scale(1+.1*Math.sin(phase),1-.21*Math.sin(phase));
    }
    line(ctx, -7, -9, -18, -5 - (cat ? 8 : 0), color, cat ? 4 : 2);
    oval(ctx, -3, -8, 10, 8, color);
    oval(ctx, 4, -13, 10, 9, color);
    for (const side of [-1, 1]) {
      if (cat) {
        ctx.fillStyle = color;
        ctx.beginPath();
        ctx.moveTo(4 + 2 * side, -19);
        ctx.lineTo(4 + 9 * side, -26);
        ctx.lineTo(4 + 9 * side, -15);
        ctx.fill();
      } else {
        oval(ctx, 3 + 6*side, -20, 4, friend ? 8 : 4, color);
        oval(ctx, 3 + 6*side, -20, 2, friend ? 5 : 2, '#8b5352');
      }
      oval(ctx, 7 + side * 3, -14, 1.5, 2, '#12171d');
    }
    oval(ctx, 13, -10, 2, 1.6, '#543326');
    if (unit.id === this.localId) {
      line(ctx, -5, -36, 0, -32, '#ffe995', 2.5);
      line(ctx, 5, -36, 0, -32, '#ffe995', 2.5);
    }
    if (!mouse && !cat) {
      ctx.scale(turn, 1);
      oval(ctx, -7, -6, 9, 7, friend ? '#25594a' : '#733f45');
      label(ctx, unit.type.slice(0, 2), -7, -3, 9, '#fff3d8');
    }
    ctx.restore();
    this.health(x, y - 32*z, unit.hp, unit.maxHp, mouse || friend ? '#b1db95' : '#f18165', cat);
  }

  drawMinimap() {
    const { mini, state, map, camera } = this;
    const size = this.minimap.width, scale = size / map.size;
    mini.fillStyle = '#09191f';
    mini.fillRect(0, 0, size, size);
    const show = p => state.visible[Math.round(p.y) * map.size + Math.round(p.x)];
    for (let i = 0; i < state.explored.length; i++) {
      if (!state.explored[i]) continue;
      const x = i % map.size, y = Math.floor(i / map.size);
      if (map.tiles[y][x] === '#') continue;
      mini.fillStyle = state.visible[i] ? '#978b62' : '#35494b';
      mini.fillRect(x * scale, y * scale, scale + .3, scale + .3);
    }
    const pin = (unit, color, r) => oval(mini, unit.x * scale, unit.y * scale, r, r, color);
    for (const p of map.spawns) if (state.explored[p.y*map.size+p.x]) pin(p,'#ed9963',2);
    for (const s of state.structures) pin(s, '#f9ca74', 1.3);
    for (const ally of state.allies) pin(ally, '#a5d1bd', 1);
    if (state.lastCat) pin(state.lastCat, '#bd776f', 2);
    for (const marker of state.markers ?? []) pin(marker, '#fece73', 2.5);
    for (const unit of state.enemies) if (show(unit)) pin(unit, '#ff645a', unit.type === 'cat' ? 3.5 : 1.6);
    for (const p of state.players) if (p.hp) pin(p, p.id === this.localId ? '#ffffcf' : '#a7ead7', 2.6);
    mini.strokeStyle = '#fff4ca';
    mini.strokeRect(camera.x * scale - 6, camera.y * scale - 6, 12, 12);
  }
}
