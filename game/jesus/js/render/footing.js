import {surfaceY} from '../physics.js';

// A soft shadow directly below the feet helps judge narrow landings. Never
// project onto empty space, disabled platforms, or the far side of a gap.
export function footing(world, x, feet, alpha = 1) {
  let nearest = null;
  for (const group of [world.platforms, world.movers, world.lightBridges]) {
    for (const p of group || []) {
      if (p.dead || p.hidden || p.open || p.solid === false ||
          ['wall','gate','ceiling'].includes(p.kind)) continue;
      const left = p.x + ((p.prevX ?? p.x) - p.x) * (1-alpha);
      const inset = Math.min(x-left, left+p.w-x);
      if (inset < 2) continue;
      const local = p.x + x-left;
      const y = surfaceY(p,local) + ((p.prevY ?? p.y)-p.y)*(1-alpha);
      const height = y-feet;
      if (height < -5 || height > 240 || (nearest && nearest.y <= y)) continue;
      const fade = 1-Math.max(0,height)/245;
      nearest = {x,y,radius:Math.min(inset,10+11*fade),fade,
        angle:Math.atan2(surfaceY(p,local+1)-surfaceY(p,local-1),2)};
    }
  }
  return nearest;
}

export function drawFooting(ctx, world, player, point, alpha) {
  const s = footing(world,point.x+player.w/2,point.y+player.h,alpha);
  if (!s) return;
  ctx.save();
  ctx.fillStyle = '#231825';
  for (const scale of [1,.68]) {
    ctx.globalAlpha = .18*s.fade;
    ctx.beginPath();
    ctx.ellipse(s.x,s.y+1,s.radius*scale,Math.min(4,s.radius*.24)*scale,s.angle,0,Math.PI*2);
    ctx.fill();
  }
  ctx.restore();
}
