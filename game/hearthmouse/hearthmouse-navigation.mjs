// The house floor and all its gates are axis-aligned. Rasterize them once
// per agent size, with one blocked cell around the border. The old search
// allocated a Map entry for every cell and rescanned the frontier per step.
const MIN_X = -10.72, MAX_X = 24.72, MIN_Z = -17, MAX_Z = 14.4;
const FREE = -1;
const MARGIN = .0001;
const grids = new WeakMap();
const installed = new WeakSet();

// A disk moving along a straight line sweeps a capsule. The intersection
// with a rectangle is equivalent to crossing either expanded strip or one
// of its four rounded corners. This also catches very thin walls between
// samples, without incorrectly closing the rounded end of a narrow lane.
function crosses(x, z, dx, dz, left, right, top, bottom) {
  let enter = 0, leave = 1;
  if (dx === 0) {
    if (x <= left || x >= right) return false;
  } else {
    const a = (left - x) / dx, b = (right - x) / dx;
    enter = Math.max(enter, Math.min(a,b));
    leave = Math.min(leave, Math.max(a,b));
  }
  if (dz === 0) {
    if (z <= top || z >= bottom) return false;
  } else {
    const a = (top - z) / dz, b = (bottom - z) / dz;
    enter = Math.max(enter, Math.min(a,b));
    leave = Math.min(leave, Math.max(a,b));
  }
  return enter < leave;
}

function touches(x, z, dx, dz, invLengthSq, radiusSq) {
  const t = Math.max(0, Math.min(1, (x * dx + z * dz) * invLengthSq));
  x -= dx * t; z -= dz * t;
  return x*x + z*z < radiusSq;
}

function clear(grid, x, z, u, v) {
  const r = grid.radius, r2 = r*r;
  const left = Math.min(x,u)-r, right = Math.max(x,u)+r;
  const top = Math.min(z,v)-r, bottom = Math.max(z,v)+r;
  if (left < MIN_X || right > MAX_X || top < MIN_Z || bottom > MAX_Z) return false;
  const dx = u-x, dz = v-z, inv = 1 / (dx*dx + dz*dz || 1);
  const boxes = grid.boxes;
  for (let i=0; i<grid.length; i+=4) {
    const a = boxes[i], b = boxes[i+1], c = boxes[i+2], d = boxes[i+3];
    if (a>=right || b<=left || c>=bottom || d<=top) continue;
    if (crosses(x,z,dx,dz,a-r,b+r,c,d) || crosses(x,z,dx,dz,a,b,c-r,d+r) ||
        touches(a-x,c-z,dx,dz,inv,r2) || touches(b-x,c-z,dx,dz,inv,r2) ||
        touches(a-x,d-z,dx,dz,inv,r2) || touches(b-x,d-z,dx,dz,inv,r2)) return false;
  }
  return true;
}

class FloorGrid {
  constructor(radius, cat) {
    this.radius = radius;
    this.y = cat ? 0 : .025;
    this.cat = cat;
    this.step = .16;
    this.x0 = MIN_X + radius + MARGIN - this.step;
    this.z0 = MIN_Z + radius + MARGIN - this.step;
    this.width = Math.floor((MAX_X-MIN_X-2*(radius + MARGIN))/this.step) + 3;
    this.height = Math.floor((MAX_Z-MIN_Z-2*(radius + MARGIN))/this.step) + 3;
    const size = this.width * this.height;
    this.regions = new Int32Array(size);
    this.cost = new Float64Array(size);
    this.rank = new Float64Array(size);
    this.parent = new Int32Array(size);
    this.slot = new Int32Array(size);
    this.queue = new Int32Array(size);
    this.boxes = new Float64Array(0);
    this.length = -1;
    const w = this.width;
    this.offset = [1,-1,w,-w,w+1,w-1,1-w,-1-w];
  }

  // Validate the actual active geometry. Doors, moved furniture, nest
  // upgrades and safety repairs can change independently of routeRevision.
  sync(colliders) {
    let changed = false;
    if (this.boxes.length < colliders.length*4) {
      this.boxes = new Float64Array(colliders.length*4 + 128);
      changed = true;
    }
    const boxes = this.boxes;
    let n = 0;
    for (let i=0; i<colliders.length; ++i) {
      const b = colliders[i];
      if (b.active === false || (b.catOnly && !this.cat)) continue;
      if (boxes[n] !== b.minX || boxes[n+1] !== b.maxX || boxes[n+2] !== b.minZ || boxes[n+3] !== b.maxZ) {
        boxes[n] = b.minX; boxes[n+1] = b.maxX; boxes[n+2] = b.minZ; boxes[n+3] = b.maxZ;
        changed = true;
      }
      n += 4;
    }
    if (!changed && this.length === n) return;
    this.length = n;
    this.rasterize();
  }

  rasterize() {
    const { regions, boxes, queue, width:w, height:h, step:s, x0, z0 } = this;
    // Keep grid points off exact tangents. The movement sampler can
    // otherwise round a point at wall+radius a few ulps into the wall.
    const r = this.radius + MARGIN;
    regions.fill(0);
    for (let row=1; row<h-1; ++row) regions.fill(FREE,row*w+1,(row+1)*w-1);
    for (let i=0; i<this.length; i+=4) {
      const x = Math.max(1, Math.ceil((boxes[i]-r-x0)/s));
      const z = Math.max(1, Math.ceil((boxes[i+2]-r-z0)/s));
      // Even a thin panel between sample points must interrupt a grid edge.
      const u = Math.min(w-2, Math.max(x, Math.floor((boxes[i+1]+r-x0)/s)));
      const v = Math.min(h-2, Math.max(z, Math.floor((boxes[i+3]+r-z0)/s)));
      for (let j=z; j<=v; j++) regions.fill(0,j*w+x,j*w+u+1);
    }
    // Diagonals are only allowed between connected cardinal neighbours.
    // Flood labels therefore answer patrol checks without building a path.
    let label = 0;
    for (let i=w; i<regions.length-w; i++) {
      if (regions[i] !== FREE) continue;
      regions[i] = ++label;
      queue[0] = i;
      let tail = 1;
      for (let head=0; head<tail; head++) {
        const p = queue[head];
        for (let j=0; j<4; j++) {
          const next = p+this.offset[j];
          if (regions[next] !== FREE) continue;
          regions[next] = label;
          queue[tail++] = next;
        }
      }
    }
  }

  // Connect free-form endpoints to nearby reachable nodes. Rounding alone
  // can place a cat on the opposite side of a wall at a doorway.
  attach(point, region=0) {
    const {x,z} = point, {width:w,height:h,step:s,x0,z0,regions} = this;
    const fx = (x-x0)/s, fz = (z-z0)/s, cx = Math.round(fx), cz = Math.round(fz);
    if (cx>0 && cx<w-1 && cz>0 && cz<h-1) {
      const p = cz*w+cx;
      if (regions[p] && (!region || regions[p]===region) && clear(this,x,z,x0+cx*s,z0+cz*s)) return p;
    }
    let best = 0, bestD = Infinity;
    for (let j=Math.max(1,cz-2); j<=Math.min(h-2,cz+2); j++) {
      for (let i=Math.max(1,cx-2); i<=Math.min(w-2,cx+2); i++) {
        const p = j*w+i;
        if (!regions[p] || (region && region!==regions[p])) continue;
        const d = (i-fx)**2 + (j-fz)**2;
        if (d >= bestD || !clear(this,x,z,x0+i*s,z0+j*s)) continue;

        best = p; bestD = d;
      }
    }
    return best;
  }

  // For an unreachable goal (e.g. food under cat-proof cover), find its
  // closest approach in the actor's component before starting A*. Avoid
  // expanding the entire connected house on every failed chase or escape.
  approach(point, region) {
    const {width:w,step:s,x0,z0,regions} = this;
    const x = (point.x-x0)/s, z = (point.z-z0)/s;
    let best = 0, bestD = Infinity;
    for (let j=1; j<this.height-1; j++) {
      const dz = (z-j)**2;
      if (dz >= bestD) continue;
      for (let i=1; i<w-1; i++) {
        const d = dz+(x-i)**2;
        if (d < bestD && regions[j*w+i] === region) { bestD = d; best = j*w+i; }
      }
    }
    return best;
  }

  // Binary heap. Each node has exactly one slot, reused on cost decreases.
  offer(p) {
    const {slot,queue,rank} = this;
    let i = slot[p] ? slot[p]-1 : this.count++;
    while (i) {
      const parent = (i-1)>>1, prev = queue[parent];
      if (rank[prev] <= rank[p]) break;
      queue[i] = prev; slot[prev] = i+1; i = parent;
    }
    queue[i] = p; slot[p] = i+1;
  }

  pop() {
    const {slot,queue,rank} = this;
    const first = queue[0], p = queue[--this.count];
    slot[first] = -1;
    if (!this.count) return first;
    let i = 0;
    while (2*i+1 < this.count) {
      let k = 2*i+1;
      if (k+1<this.count && rank[queue[k+1]] < rank[queue[k]]) k++;
      const child = queue[k];
      if (rank[p] <= rank[child]) break;
      queue[i] = child; slot[child] = i+1; i = k;
    }
    queue[i] = p; slot[p] = i+1;
    return first;
  }

  search(start,end) {
    const {slot,rank,parent,cost,offset,regions,width:w} = this;
    const tx=end%w, tz=(end/w)|0;
    slot.fill(0);
    this.count=0;
    cost[start]=rank[start]=0; parent[start]=0; this.offer(start);
    while (this.count) {
      const p = this.pop();
      if (p === end) return;
      for (let i=0; i<8; ++i) {
        const q = p+offset[i];
        if (!regions[q] || slot[q]<0) continue;
        if (i>=4 && (!regions[p+offset[i&1]] || !regions[p+offset[i>>1]])) continue;
        const g = cost[p] + (i<4 ? 1 : Math.SQRT2);
        if (slot[q] && cost[q]<=g) continue;
        const dx = Math.abs(q%w-tx), dz = Math.abs(((q/w)|0)-tz);
        cost[q] = g;
        // Octile distance, preferring nodes nearer the goal on ties.
        rank[q] = g + (Math.max(dx,dz)+(Math.SQRT2-1)*Math.min(dx,dz))*1.000001;
        parent[q] = p;
        this.offer(q);
      }
    }
  }

  path(I, from, to, start, end, reachedGoal) {
    this.search(start,end);
    // Recycle heap storage, keeping only bends and the first/last nodes.
    let count=0, direction=0;
    for (let p=end; p; p=this.parent[p]) {
      const next = this.parent[p];
      if (next-p!==direction || !next) this.queue[count++]=p;
      direction=next-p;
    }
    const {width:w,step:s,x0,z0,y,queue} = this;
    const path=[];
    let x=from.x, z=from.z;
    // A greedy pass tests each successive bend at most twice. Never smooth
    // through a corner, even when the gap is shorter than a grid step.
    while (count) {
      let p=queue[--count];
      while (count>0) {
        const q=queue[count-1];
        if (!clear(this,x,z,x0+q%w*s,z0+((q/w)|0)*s)) break;
        p=q; count--;
      }
      if (reachedGoal && clear(this,x,z,to.x,to.z)) break;
      x=x0+p%w*s; z=z0+((p/w)|0)*s;
      path.push(new I.Vector3(x,y,z));
    }
    if (reachedGoal) path.push(to.clone());
    return {path,reachedGoal,remainingDistance:reachedGoal ? 0 : path[path.length-1].distanceTo(to)};
  }
}

function graph(colliders,radius,agent) {
  let sizes = grids.get(colliders);
  if (!sizes) grids.set(colliders,sizes=new Map());
  const cat=agent==="cat", key=cat ? -radius : radius;
  let grid=sizes.get(key);
  if (!grid) {
    if (sizes.size>=4) sizes.clear();
    sizes.set(key,grid=new FloorGrid(radius,cat));
  }
  grid.sync(colliders);
  return grid;
}

export function connectedByFloor(from,to,radius,colliders,agent) {
  const grid=graph(colliders,radius,agent);
  if (clear(grid,from.x,from.z,to.x,to.z)) return true;
  const start=grid.attach(from);
  return !!start && !!grid.attach(to,grid.regions[start]);
}

export function installFloorNavigation(I) {
  if (!I?.pathfind || installed.has(I)) return;
  installed.add(I);
  I.connectedByFloor = connectedByFloor;
  I.pathfind = function floorPath(from,to,radius,colliders,agent) {
    const grid=graph(colliders,radius,agent);
    if (clear(grid,from.x,from.z,to.x,to.z)) return {path:[to.clone()],reachedGoal:true,remainingDistance:0};
    const start=grid.attach(from);
    if (!start) return {path:[],reachedGoal:false,remainingDistance:from.distanceTo(to)};
    const region=grid.regions[start], end=grid.attach(to,region);
    return grid.path(I,from,to,start,end||grid.approach(to,region),!!end);
  };
}
