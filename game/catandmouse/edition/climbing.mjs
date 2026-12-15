import { roofHeight } from './climb-heights.mjs';

// Movement on a ledge is committed for a fraction of a second. Input received
// during the scramble is retained, and a new route starts at the landing cell.
export function createClimbing(structureAt) {
  const motions = new WeakMap();
  const level = p => roofHeight(structureAt(p.x, p.y));
  const mix = (a,b,t) => a + (b-a)*t;
  const smooth = t => t*t*(3-2*t);
  function reset(p) {
    motions.delete(p);
    delete p.climbPhase;
    delete p.climbProgress;
    p.climbHeight = 0;
  }
  function start(p, from, to, destination, now) {
    const up = to > from;
    const duration = up ? 205 + 185*(to-from) : 172 + 98*(from-to);
    motions.set(p, {
      start: now, duration: 50*Math.ceil(duration/50), from, to, destination,
      origin: {x:p.x,y:p.y}, phase: up ? 'up' : 'down',
    });
    p.climbPhase = up ? 'up' : 'down';
    p.climbProgress = 0;
    p.climbHeight = from;
    p.vx = p.vy = 0;
  }
  function tick(p, now, seconds) {
    const motion = motions.get(p);
    if (!motion) {
      const ground = level(p);
      if ((p.climbHeight || 0) > ground + .3) {
        // A demolished roof drops its occupant in place.
        start(p,p.climbHeight,ground,{x:p.x,y:p.y},now);
        return true;
      }
      if (p.climbPhase === 'land') {
        p.climbProgress = Math.min(1, p.climbProgress + seconds/.15);
        if (p.climbProgress < 1) return false;
      }
      if (ground) {
        p.climbPhase = 'top';
        p.climbProgress = 1;
        p.climbHeight = ground;
      } else if (p.climbPhase) reset(p);
      return false;
    }
    const { start: at, duration, origin, destination, phase, from, to } = motion;
    const t = Math.min(1,(now-at)/duration);
    const up = phase === 'up';
    const along = up ? smooth(t*t) : 1-(1-t)**2;
    const x = mix(origin.x,destination.x,along), y = mix(origin.y,destination.y,along);
    p.vx = (x-p.x)/seconds;
    p.vy = (y-p.y)/seconds;
    p.x = x; p.y = y;
    p.climbProgress = t;
    p.climbHeight = up
      ? mix(from,to,smooth(Math.min(1,t*1.26))) + .06*Math.sin(Math.PI*t)
      : mix(from,to,t*t) + .09*Math.sin(Math.PI*t);
    if (t >= 1) {
      motions.delete(p);
      p.climbHeight = to;
      p.climbPhase = up ? 'top' : 'land';
      p.climbProgress = up ? 1 : 0;
    }
    return true;
  }
  // Test the actual collision-resolved move, not just the requested vector.
  // Project the landing onto the new tile so diagonals cannot skip a cell.
  function cross(p,now) {
    const from = p.climbHeight || 0, to = level(p);
    if (Math.abs(to-from) <= .14) {
      if (to) { p.climbHeight=to; p.climbPhase='top'; }
      return;
    }
    const inside = (v,old) => Math.round(v)===Math.round(old) ? v :
      Math.round(v) - Math.sign(v-old)*(to>from ? .14 : .21);
    const destination = {x:inside(p.x,p.previousX),y:inside(p.y,p.previousY)};
    p.x=p.previousX; p.y=p.previousY;
    start(p,from,to,destination,now);
  }
  return { tick, cross, reset, destination:p=>motions.get(p)?.destination ?? p };
}
