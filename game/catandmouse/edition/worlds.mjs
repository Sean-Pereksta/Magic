// The layout is rebuilt from the match seed by the host and every renderer.
// Keep this stream independent of combat, cosmetics and player count.
export const WORLD_VERSION = 1;
const regions = {
  'grand-mill': {
    name: 'Grand Flour Mill', description: 'Flour holds your trail. Cut through the mill race to shake a tracker.',
    names: ['Mill Race', 'North Silos', 'Sieving Loft', 'Grain Exchange', 'Wheelhouse', 'Sack Stores', 'Cart Yard', 'Grinding Hall', 'Bakers’ Row'],
    floor: ['water', 'wood', 'flour', 'flour', 'wood', 'flour', '', 'flour', 'wood'],
    rooms: ['Landing', 'Bins', 'Gear Loft', 'Gantry', 'Store', 'Loading Bay', 'Grindstone', 'Hopper', 'Counting House'],
    loops: .47, pools: .20, riches: .14,
  },
  pantry: {
    name: 'The King’s Pantry', description: 'Rich stores of cheese, busy kitchen lanes and narrow servant passages.',
    names: ['Scullery', 'Smokehouse', 'Banquet Hall', 'Larder', 'Great Kitchen', 'Spice Rooms', 'Dairy', 'Wine Cellars', 'Orchard Gate'],
    floor: ['water', '', 'carpet', 'wood', '', 'wood', '', '', 'wood'],
    rooms: ['Cupboard', 'Sideboard', 'Table', 'Bottles', 'Shelf', 'Cellar', 'Casks', 'Barrels', 'Service Hall'],
    loops: .30, pools: .045, riches: .43,
  },
  manor: {
    name: 'Abandoned Manor', description: 'Roomy galleries. Creaking boards give you away, but carpet muffles your steps.',
    names: ['Library', 'North Wing', 'Attics', 'Music Rooms', 'Ballroom', 'Grand Stair', 'Cloister', 'Long Gallery', 'Servants’ Wing'],
    floor: ['carpet', 'wood', 'wood', 'carpet', 'carpet', 'wood', '', 'carpet', 'wood'],
    rooms: ['Fireplace', 'Study', 'Gallery', 'Reading Room', 'Wardrobe', 'Salon', 'Window Seat', 'Parlour', 'Dress Room'],
    loops: .54, pools: 0, riches: .11,
  },
  underground: {
    name: 'Underground Kingdom', description: 'Cross flooded tunnels to wash away scent. Watch the bends in the brickwork.',
    names: ['West Cistern', 'Floodgates', 'Brickyard', 'Grotto', 'Old Warrens', 'Sunken Baths', 'Mushroom Farm', 'Reservoir', 'Waterworks'],
    floor: ['water', 'water', '', 'water', 'wood', 'water', '', 'water', 'water'],
    rooms: ['Sluice', 'Sump', 'Cavern', 'Bridge', 'Pumps', 'Vault', 'Gallery', 'Weir', 'Canal'],
    loops: .23, pools: .56, riches: .18,
  },
  winter: {
    name: 'Winter Granary', description: 'Snow keeps a record of your tracks. Slip into a timber barn or a root cellar.',
    names: ['Windmill', 'Snow Fields', 'Stables', 'Hay Loft', 'Thresher Yard', 'Ice Pond', 'Root Cellars', 'Orchard', 'Barns'],
    floor: ['snow', 'snow', 'wood', 'wood', 'snow', 'snow', '', 'snow', 'wood'],
    rooms: ['Hearth', 'Manger', 'Haystack', 'Cart', 'Lodge', 'Rack', 'Courtyard', 'Shelter', 'Woodpile'],
    loops: .60, pools: .26, riches: .16,
  },
};

const dimensions = { 128: [6, 6], 160: [7, 7], 192: [8, 8], 224: [10, 7] };
export const HUNT_MAPS = Object.freeze(Object.fromEntries(Object.entries(regions).flatMap(([theme, style]) =>
  [160, 128, 192, 224].map(size => {
    const id = size === 160 ? theme : theme + '-' + size;
    const [columns, rows] = dimensions[size];
    return [id, Object.freeze({ id, theme, name: style.name, description: style.description, size, roomCount: columns * rows })];
  }))));

function randomStream(seed) {
  let n = 2166136261;
  for (let i = 0; i < seed.length; i++) n = Math.imul(n ^ seed.charCodeAt(i), 16777619);
  return max => {
    n = (n + 0x6d2b79f5) | 0;
    let t = Math.imul(n ^ (n >>> 15), 1 | n);
    t ^= t + Math.imul(t ^ (t >>> 7), 61 | t);
    return Math.floor(((t ^ (t >>> 14)) >>> 0) * (max / 4294967296));
  };
}

// Reject articulation rooms. Losing any one room still leaves a way around it,
// a stronger property than giving every room two arrows on the minimap.
function independent(graph) {
  const visit = new Int16Array(graph.length);
  let clock = 0;
  function walk(at, parent) {
    let low = visit[at] = ++clock;
    let branches = 0;
    for (const next of graph[at]) {
      if (next === parent) continue;
      if (visit[next]) low = Math.min(low, visit[next]);
      else {
        branches++;
        const child = walk(next, at);
        if (!child || (parent !== -1 && child >= visit[at])) return 0;
        low = Math.min(low, child);
      }
    }
    return parent === -1 && branches > 1 ? 0 : low;
  }
  return !!walk(0, -1) && clock === graph.length;
}

function layout(columns, rows, loops, roll) {
  const edges = [];
  const graph = Array.from({ length: columns * rows }, () => new Set());
  function join(a, b) {
    graph[a].add(b);
    graph[b].add(a);
  }
  for (let i = 0; i < graph.length; i++) {
    if ((i + 1) % columns !== 0) edges.push([i, i + 1]);
    if (i + columns < graph.length) edges.push([i, i + columns]);
  }
  for (const [a, b] of edges) join(a, b);
  let remaining = edges.length - Math.round(graph.length * (1 + loops * .68));
  while (remaining > 0 && edges.length) {
    const [a, b] = edges.splice(roll(edges.length), 1)[0];
    if (graph[a].size < 3 || graph[b].size < 3) continue;
    graph[a].delete(b);
    graph[b].delete(a);
    if (independent(graph)) remaining--;
    else join(a, b);
  }
  return graph;
}

const freezeList = list => Object.freeze(list.map(Object.freeze));

// One cache per district. Favour side chambers and corners behind real cover,
// without changing links or adding single-entry treasure rooms.
function hideFinds(rooms, grid, forbidden, roll) {
  const candidates = new Map();
  for (const room of rooms) {
    if (forbidden.has(room.id)) continue;
    const score = 4 - room.exits.length + roll(5) / 4;
    if (!candidates.has(room.region) || candidates.get(room.region).score < score) {
      candidates.set(room.region, { room, score });
    }
  }
  const finds = [];
  const kinds = ['crate', 'blueprint', 'relic'];
  const offset = roll(kinds.length);
  for (const { room } of candidates.values()) {
    let best = -1, place;
    for (let y = room.y; y < room.y + room.h; y++) for (let x = room.x; x < room.x + room.w; x++) {
      if (grid[y][x] !== '.' || Math.abs(x - room.cx) < 3 || Math.abs(y - room.cy) < 3) continue;
      let score = roll(10) * .1;
      for (const door of room.exits) {
        const dx = door.x - x, dy = door.y - y;
        const steps = Math.max(Math.abs(dx), Math.abs(dy));
        score += steps * .04;
        for (let k = 1; k < steps; k++) {
          if (grid[Math.round(y + dy * k / steps)][Math.round(x + dx * k / steps)] === '#') {
            score += 5;
            break;
          }
        }
      }
      if (score > best) { best = score; place = { x, y }; }
    }
    // A completely flooded chamber still has a clear central cross.
    place ??= { x: room.cx + 3, y: room.cy + 1 };
    const kind = kinds[(finds.length + offset) % kinds.length];
    finds.push({ id: 'find-' + room.id, kind, ...place });
  }
  return freezeList(finds);
}

function build(meta, seed, attempt) {
  const { size, theme } = meta;
  const style = regions[theme];
  const [columns, rows] = dimensions[size];
  const roll = randomStream([WORLD_VERSION, meta.id, attempt, seed].join(':'));
  const graph = layout(columns, rows, style.loops, roll);
  const grid = Array.from({ length: size }, () => Array(size).fill('#'));
  const ground = new Array(size * size).fill('');
  const decking = new Array(size*size);
  const index = new Int16Array(size * size).fill(-1);
  const rooms = [];
  const sectorOffset = roll(9);
  const regionRoomCount = Array(9).fill(0);
  const homeId = (Math.floor(rows / 2) - roll(2)) * columns + Math.floor(columns / 2) - roll(2);
  function paint(x, y, tile, surface = '') {
    grid[y][x] = tile;
    ground[y * size + x] = surface;
  }

  for (let id = 0; id < graph.length; id++) {
    const col = id % columns, row = Math.floor(id / columns);
    const sector = (sectorOffset + Math.floor(col * 3 / columns) + 3 * Math.floor(row * 3 / rows)) % 9;
    const left = Math.floor(col * size / columns), top = Math.floor(row * size / rows);
    const spanX = Math.floor((col + 1) * size / columns) - left;
    const spanY = Math.floor((row + 1) * size / rows) - top;
    const width = span => span - 6 - roll(Math.min(span - 16, 6));
    const w = width(spanX), h = width(spanY);
    const x = left + 3 + roll(spanX - 5 - w), y = top + 3 + roll(spanY - 5 - h);
    const cx = x + Math.floor(w / 2), cy = y + Math.floor(h / 2);
    const floor = style.floor[sector];
    const ordinal = regionRoomCount[sector]++;
    const name = style.names[sector] + ' · ' + style.rooms[ordinal % 9] + (ordinal >= 9 ? ' II' : '');
    const room = { id, name, region: style.names[sector], x, y, w, h, cx, cy, exits: [], floor };
    rooms.push(room);
    for (let j = y; j < y + h; j++) for (let i = x; i < x + w; i++) {
      index[j * size + i] = id;
      let surface = floor;
      if (floor === 'water' && Math.abs(j - cy) > 1 && Math.abs(i - cx) > 1) surface = '';
      if (floor === 'carpet' && Math.abs(i - cx) > 2 && Math.abs(j - cy) > 2) surface = 'wood';
      if (floor === 'flour' && Math.abs(i - cx) > 3 && Math.abs(j - cy) > 3) surface = '';
      paint(i, j, '.', surface);
    }
    // Reserve a clear centre and wide approaches. Outside them cut bays, place
    // detached shelves and pillars, or split the floor with a deep reservoir.
    for (const sx of [-1, 1]) for (const sy of [-1, 1]) {
      const kind = roll(6);
      if (!kind) continue;
      const dx = sx < 0 ? cx - x : x + w - 1 - cx;
      const dy = sy < 0 ? cy - y : y + h - 1 - cy;
      const pool = roll(100) < style.pools * 100;
      let a = 3 + roll(Math.max(1, dx - 3)), b = 3 + roll(Math.max(1, dy - 3));
      if (kind === 1 || pool) a = b = 3;
      const endX = kind === 2 || kind === 3 ? a : dx - (kind === 4 ? 1 : 0);
      const endY = kind === 2 || kind === 5 ? b : dy - (kind === 4 ? 1 : 0);
      for (let u = a; u <= endX; u++) for (let v = b; v <= endY; v++) {
        paint(cx + sx * u, cy + sy * v, pool ? '~' : '#');
      }
    }
  }

  // Each connector is carved in the gap between adjacent rooms. Its dogleg
  // varies independently of room size; a solid margin keeps cross routes apart.
  for (const room of rooms) for (const to of graph[room.id]) {
    if (to < room.id) continue;
    const other = rooms[to];
    const horizontal = to === room.id + 1;
    const width = roll(3) === 0 ? 3 : 2;
    const first = horizontal ? room.x + room.w - 1 : room.y + room.h - 1;
    const last = horizontal ? other.x : other.y;
    const bend = first + 2 + roll(last - first - width - 2);
    const start = (horizontal ? room.cy : room.cx) + roll(6 - width) - 2;
    const end = (horizontal ? other.cy : other.cx) + roll(6 - width) - 2;
    const point = (u, v) => horizontal ? { x: u, y: v } : { x: v, y: u };
    room.exits.push({ ...point(first, start + width - 2), to, width, dir: horizontal ? 'E' : 'S' });
    other.exits.push({ ...point(last, end + width - 2), to: room.id, width, dir: horizontal ? 'W' : 'N' });
    const floor = theme === 'winter' ? 'snow' : theme === 'manor' ? 'wood'
      : theme === 'underground' && roll(2) ? 'water' : '';
    for (let u = first + 1; u < last; u++) {
      // Bridge spans have two sloped approaches and a flat raised landing.
      const level=t=>Math.max(0, Math.min(3,t-first-.5,last-.5-t))*.2;
      const rise=level(u+.5)-level(u-.5);
      const deck=floor!=='water' && (room.id+to)%3!==0
        ? Object.freeze({height:(level(u+.5)+level(u-.5))/2,dx:horizontal?rise:0,dy:horizontal?0:rise}) : null;
      const low = u < bend ? start : u >= bend + width ? end : Math.min(start, end);
      const high = u < bend ? start : u >= bend + width ? end : Math.max(start, end);
      for (let v = low; v < high + width; v++) {
        const { x, y } = point(u, v);
        paint(x, y, ':', floor);
        if(deck)decking[y*size+x]=deck;
      }
    }
  }
  for (const room of rooms) freezeList(room.exits);

  const home = rooms[homeId];
  const playerSpawns = [[-1, 0], [1, 0], [0, -1], [0, 1]].map(([dx, dy]) => ({ x: home.cx + dx, y: home.cy + dy }));
  const spawns = [];
  // Two entrances per side. Keep hostile arrivals in distinct outer rooms.
  const inset = (count, far) => {
    const n = 1 + roll(Math.floor(count / 2) - 1);
    return far ? count - 1 - n : n;
  };
  for (const far of [false, true]) {
    for (const [side, id] of [
      ['west', inset(rows, far) * columns], ['north', inset(columns, far)],
      ['east', (inset(rows, far) + 1) * columns - 1], ['south', (rows - 1) * columns + inset(columns, far)],
    ]) {
      const room = rooms[id];
      spawns.push({ id: far ? side + '-2' : side, name: room.name, x: room.cx, y: room.cy });
    }
  }

  const cheese = [], cheeseRefills = [];
  for (const room of rooms) {
    const rich = roll(100) < style.riches * 100;
    const choices = [[2, 2], [-2, 2], [2, -2], [-2, -2], [-3, 0], [3, 0], [0, -3], [0, 3]];
    function stock(list, value) {
      const [dx, dy] = choices.splice(roll(choices.length), 1)[0];
      list.push({ x: room.cx + dx, y: room.cy + dy, value });
    }
    stock(cheese, rich ? 8 : 3);
    if (rich) stock(cheese, 5);
    if (room === home) for (let i = 0; i < 3; i++) stock(cheese, 3);
    stock(cheeseRefills, rich ? 5 : 3);
  }

  const forbidden = new Set([homeId, ...spawns.map(({ x, y }) => index[y * size + x])]);
  const finds = hideFinds(rooms, grid, forbidden, roll);
  // Derive cover and short crawlways from the existing layout without
  // consuming RNG or changing the navigable graph for older seeds.
  const hides = [], holes = [], creaks = [], cover = new Set(), loose = new Set();
  const reserved = new Set([...spawns,...playerSpawns,...cheese,...cheeseRefills,...finds].map(p => p.y * size + p.x));
  for (const room of rooms) {
    let firstHide = null, secondHide = null, passage = false;
    for (let y = room.y; y < room.y + room.h; y++) for (let x = room.x; x < room.x + room.w; x++) {
      const i = y * size + x;
      if (grid[y][x] !== '.' || reserved.has(i)) continue;
      const walls = [[1,0],[0,1],[-1,0],[0,-1]].filter(([u,v]) => grid[y+v][x+u] === '#');
      if (!passage) for (const [u,v] of walls) {
        const tx = x + 2*u, ty = y + 2*v, end = ty*size+tx;
        if (grid[ty]?.[tx] !== '.' || reserved.has(end)) continue;
        holes.push({x,y,tx,ty}, {x:tx,y:ty,tx:x,ty:y});
        reserved.add(i); reserved.add(end);
        passage = true;
        break;
      }
      if (reserved.has(i)) continue;
      if (!firstHide && walls.length) {
        firstHide = {x,y};
        hides.push(firstHide); cover.add(i); reserved.add(i);
      } else if (walls.length && x > room.cx && y > room.cy) {
        secondHide = {x,y};
      } else if (ground[i] === 'wood' && (x*23 + y*17) % 29 === 0) {
        creaks.push({x,y}); loose.add(i); reserved.add(i);
      }
    }
    if (secondHide && !reserved.has(secondHide.y*size+secondHide.x)) {
      const i = secondHide.y*size+secondHide.x;
      hides.push(secondHide); cover.add(i); reserved.add(i);
    }
  }
  const mouths = new Map(holes.map(p => [p.y*size+p.x,p]));
  const cell = (x, y) => {
    x = Math.round(x); y = Math.round(y);
    return x < 0 || y < 0 || x >= size || y >= size ? -1 : y * size + x;
  };
  return Object.freeze({
    ...meta, seed, version: WORLD_VERSION, tiles: Object.freeze(grid.map(row => row.join(''))),
    hides: freezeList(hides), holes: freezeList(holes), creaks: freezeList(creaks),
    holeAt: (x,y) => mouths.get(cell(x,y)),
    wallAt(x,y) {
      x=Math.round(x); y=Math.round(y);
      return grid[y][x-1]==='#' || grid[y][x+1]==='#' || grid[y-1][x]==='#' || grid[y+1][x]==='#';
    },
    coverAt: (x,y) => cover.has(cell(x,y)), creaksAt: (x,y) => loose.has(cell(x,y)),
    rooms: freezeList(rooms), spawns: freezeList(spawns), playerSpawns: freezeList(playerSpawns),
    cheese: freezeList(cheese), cheeseRefills: freezeList(cheeseRefills), finds,
    roomAt: (x, y) => rooms[index[cell(x, y)]] ?? null,
    deck: (x,y) => decking[cell(x,y)],
    elevation(x,y) {
      const d=decking[cell(x,y)];
      return d ? d.height+d.dx*(x-Math.round(x))+d.dy*(y-Math.round(y)) : 0;
    },
    surface: (x, y) => ground[cell(x, y)] ?? '',
  });
}

// Flood the actual tiles, not only the planned graph. A stair, prop or water
// change that isolates even a single usable tile must reject the whole seed.
export function validWorld(map) {
  const { rooms, playerSpawns, spawns, size, tiles } = map;
  const graph = rooms.map(room => new Set(room.exits.map(exit => exit.to)));
  if (graph.some(neighbors => neighbors.size < 2) || !independent(graph)) return false;
  const seen = new Uint8Array(size * size);
  const queue = new Int32Array(size * size);
  let count = 0;
  for (let y = 0; y < size; y++) {
    if (tiles[y].length !== size) return false;
    for (let x = 0; x < size; x++) {
      const tile = tiles[y][x];
      if (tile !== '.' && tile !== ':') continue;
      if (!x || !y || x === size - 1 || y === size - 1) return false;
      seen[y * size + x] = 1;
      count++;
    }
  }
  const entry = playerSpawns[0].y * size + playerSpawns[0].x;
  if (!seen[entry]) return false;
  seen[entry] = 2;
  queue[0] = entry;
  let head = 0, tail = 1;
  function add(cell) {
    if (seen[cell] === 1) {
      queue[tail++] = cell;
      seen[cell] = 2;
    }
  }
  while (head < tail) {
    const at = queue[head++];
    add(at - 1); add(at + 1); add(at - size); add(at + size);
  }
  if (tail !== count) return false;
  const reachable = ({ x, y }) => seen[y * size + x] === 2;
  const reserved = [...spawns, ...playerSpawns, ...map.cheese, ...map.cheeseRefills, ...map.finds];
  if (new Set(reserved.map(({ x, y }) => y * size + x)).size !== reserved.length || !reserved.every(reachable)) return false;
  for (const room of rooms) {
    if (!reachable({ x: room.cx, y: room.cy })) return false;
    if (new Set(room.exits.map(exit => exit.dir)).size !== room.exits.length) return false;
    for (const exit of room.exits) {
      if (!reachable(exit) || !graph[exit.to].has(room.id)) return false;
      const x = exit.x + (exit.dir === 'E') - (exit.dir === 'W');
      const y = exit.y + (exit.dir === 'S') - (exit.dir === 'N');
      if (tiles[y]?.[x] !== ':') return false;
    }
  }
  return true;
}

const recent = new Map();
export function generateWorld(mapId, seed) {
  if (!Object.hasOwn(HUNT_MAPS, mapId)) throw new RangeError('Unknown hunt map.');
  const key = mapId + ':' + String(seed);
  if (recent.has(key)) return recent.get(key);
  for (let attempt = 0; attempt < 4; attempt++) {
    const map = build(HUNT_MAPS[mapId], String(seed), attempt);
    if (!validWorld(map)) continue;
    if (recent.size >= 4) recent.delete(recent.keys().next().value);
    recent.set(key, map);
    return map;
  }
  throw new Error('No connected layout for this seed.');
}
