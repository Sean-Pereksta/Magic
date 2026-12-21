/* Fortified human districts share the city's stonework, watchtowers and banners.
   An emplacement takes its facing from the same target as the combat warning. */
(() => {
  'use strict';
  const renderer = ATSRenderer.prototype;
  const previousObject = renderer.drawObject;
  const facingAngle = {north: -Math.PI / 2, east: 0, south: Math.PI / 2, west: Math.PI};
  const ramparts = new Map();
  const project = (x, y, z) => [(x - y) * .8, (x + y) * .42 - z];

  function polygon(c, points, color, edge) {
    c.beginPath();
    for (let i = 0; i < points.length; i++) c[i ? 'lineTo' : 'moveTo'](...points[i]);
    c.closePath();
    c.fillStyle = color;
    c.fill();
    if (edge) {
      c.lineWidth = 1;
      c.strokeStyle = edge;
      c.stroke();
    }
  }

  // Both exposed masonry faces use the flagstone from the painted city streets.
  function stoneFace(c, paving, corner, end, height, shade) {
    const [x, y] = corner, dx = end[0] - x, dy = end[1] - y;
    c.save();
    c.transform(dx, dy, 0, height, x, y);
    c.fillStyle = '#a09175';
    c.fillRect(0, 0, 1, 1);
    if (paving) c.drawImage(paving, 526, 12, 476, 480, 0, 0, 1, 1);
    c.fillStyle = shade;
    c.fillRect(0, 0, 1, 1);
    c.restore();
  }

  function block(c, paving, x, y, length, depth, base, height) {
    const z = base + height;
    const a = project(x, y, z), b = project(x + length, y, z);
    const d = project(x, y + depth, z), e = project(x + length, y + depth, z);
    stoneFace(c, paving, d, e, height, 'rgba(43,39,37,.35)');
    stoneFace(c, paving, e, b, height, 'rgba(28,29,30,.54)');
    polygon(c, [a,b,e,d], '#b5ac91', '#d2c8ac');
  }

  function rampart(c, o) {
    const alongX = o.w >= o.h, length = Math.max(o.w, o.h), depth = Math.min(o.w, o.h);
    const wallHeight = o.height || 49, paving = window.ATSVisualAssets?.get('paving');
    const key = [length, depth, wallHeight, !!paving].join('/');
    let sprite = ramparts.get(key);
    if (!sprite) {
      sprite = document.createElement('canvas');
      const span = Math.ceil((length + depth) * .8 + 30);
      sprite.width = span * 2;
      sprite.height = (wallHeight + Math.ceil((length + depth) * .42) + 38) * 2;
      const ctx = sprite.getContext('2d');
      ctx.scale(2, 2);
      ctx.translate(span / 2, sprite.height / 4 + wallHeight / 2);
      const x = -length / 2, y = -depth / 2;
      block(ctx, paving, x, y, length, depth, 0, wallHeight - 10);
      block(ctx, paving, x - 2, y - 2, length + 4, depth + 4, wallHeight - 14, 5);
      const n = Math.max(3, Math.round(length / 15));
      for (let i = 0; i < n; i++) {
        const dx = x + i * (length - 8) / (n - 1);
        block(ctx, paving, dx, y + 1, 8, 7, wallHeight - 9, 9);
      }
      for (let i = 0; i < n; i++) {
        const dx = x + i * (length - 9) / (n - 1);
        block(ctx, paving, dx, y + depth - 7, 9, 7, wallHeight - 9, 9);
        if (i === 0 || i === n - 1) block(ctx, paving, dx - 2, y + depth - 2, 12, 6, 0, wallHeight - 13);
      }
      if (ramparts.size >= 16) ramparts.clear();
      ramparts.set(key, sprite);
    }
    c.save();
    if (!alongX) c.scale(-1, 1);
    c.drawImage(sprite, -sprite.width / 4, -sprite.height / 4 - wallHeight / 2, sprite.width / 2, sprite.height / 2);
    c.restore();
  }

  function gate(c, o, r) {
    const urban = window.ATSCityArt;
    const flipped = o.cityFortificationFacing === 'east' || o.cityFortificationFacing === 'west';
    c.save();
    if (flipped) c.scale(-1, 1);
    // The watchtower stands behind the arch. Its lit observation deck remains
    // recognizable above standardized city roofs.
    // Only the upper watchtower rises above the gatehouse. Its ground-level
    // garden belongs to the standalone tower elsewhere in the city.
    const cityTexture = window.ATSVisualAssets.get('urban');
    c.drawImage(cityTexture, 84, 609, 163, 198, -57, -125, 46, 56);
    if (!o.forcedOpen && o.gateState !== 'open') {
      // The painted arch masks the portcullis; the opening clears with the gate.
      polygon(c, [[-14,-32],[2,-62],[19,-69],[24,-31],[19,7],[-14,19]], '#302f29');
      for (let x = -14; x <= 21; x += 6) {
        const top = -43 - Math.min(15, x + 15);
        polygon(c, [[x,top],[x+2.4,top],[x+2.4,10-x*.36],[x,15-x*.36]], '#a4a080', '#4f5148');
      }
    }
    urban?.draw(c, 15, 0, 36, 143, 135);
    c.restore();
    window.ATSFrontierLand?.drawBanner(c, o.frontierBannerKey, flipped ? 46 : -46, -22, .72, r);
  }

  function turret(c, o, r) {
    const assets = window.ATSVisualAssets;
    const target = window.ATSCityDefenses?.aim(o);
    const angle = target ? Math.atan2(target.y - o.y, target.x - o.x) : facingAngle[o.cityFortificationFacing] ?? 0;
    const dir = window.ATSVehicleArt.direction(angle);
    const f = window.ATSVehicleArt.frame('turret-repeater-' + dir.source);
    const im = f && assets?.get(f.atlas), paving = assets?.get('paving');
    if(!window.ATSFortArt?.turret(c,o,target)){
      block(c, paving, -24, -24, 48, 48, 0, 10);
      block(c, paving, -20, -20, 40, 40, 10, 20);
      block(c, paving, -23, -23, 46, 46, 26, 6);
    }
    c.save();
    if (dir.mirror) c.scale(-1, 1);
    if (im) {
      const [,,w,h] = f.rect, scale = .31;
      c.drawImage(im, ...f.rect, -f.anchor[0]*scale, -31-f.anchor[1]*scale, w*scale, h*scale);
    }
    c.restore();
    const lamp = target ? '#ffe8a3' : '#91afa5';
    c.fillStyle = '#373e3a';
    c.fillRect(-2, -16, 7, 7);
    c.fillStyle = lamp;
    c.fillRect(0, -15, 3, 4);
    if (target) {
      c.beginPath();
      c.arc(1.5, -13, 8, 0, 2 * Math.PI);
      c.fillStyle = 'rgba(255,167,63,.32)';
      c.fill();
    }
    window.ATSFrontierLand?.drawBanner(c, o.frontierBannerKey, -29, -14, .63, r);
  }

  renderer.drawObject = function(c, o) {
    if (o.dead || !(o.cityRampart || o.cityFortifiedGate || o.type === 'cityTurret')) {
      return previousObject.call(this, c, o);
    }
    if (o.cityFortifiedGate && !window.ATSVisualAssets?.get('urban')) return previousObject.call(this, c, o);
    const h = o.cityFortifiedGate ? 129 : o.cityRampart ? o.height : 85;
    c.save();
    const king = this._urbanKing;
    if (king) {
      const dx = o.x - king.x, dy = o.y - king.y, belowKing = (dx + dy) * .42;
      if (Math.abs((dx - dy) * .8) < (o.cityFortifiedGate ? 65 : 48) && belowKing > 0 && belowKing < h) c.globalAlpha *= .43;
    }
    if (o.cityRampart) {if(!window.ATSFortArt?.wall(this,c,o))rampart(c,o)}
    else if (o.cityFortifiedGate) {if(!window.ATSFortArt?.gate(this,c,o))gate(c,o,this)}
    else turret(c, o, this);
    c.restore();
    if (o.hp > 0 && o.hp < o.maxHp) this.health(c, o.hp / o.maxHp, -h, 30, '#e39771');
  };
})();
