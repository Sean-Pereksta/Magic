import { rebuildStaticSpatialIndexes, roomUnlocked, setWorldObjectActive } from "./hearthmouse-expansion-core.mjs";
import { createSceneryBatch, disposeSceneryBatch } from "./hearthmouse-scenery-palette.mjs";
import { createTunnelInterior } from "./hearthmouse-living-house.mjs";

function site(id, name, room, x, z, cost, description, extra = {}) {
  return { id, name, room, x, y: 0, z, cost, description, ...extra };
}
function passage(id, name, cost, description, family, start, end, duration) {
  function mouth(suffix, [roomId, x, z, normalX, normalZ]) {
    return { id: id + suffix, roomId, x, z, normalX, normalZ, axis: normalX ? "x" : "z", style: family };
  }
  const a = mouth("-in", start), b = mouth("-out", end);
  const route = { id: "made-" + id, label: name, a: a.id, b: b.id, family, noise: .12, duration, mouseOnly: true };
  return site(id, name, a.roomId, a.x, a.z, cost, description, { to: b.roomId, link: { route, a, b } });
}

// All positions are in the shared, layout-independent part of the house.
// A site is on the approach to the object, never inside it.
export const SITES = [
  site("rope", "Counter cord", "kitchen", .84, -3.27, { thread: 3, needle: 1 },
    "Climb to the back counter with a light load.", { climb: ["north-counter", 0, -1, "cord"] }),
  site("ladder", "Bookcase ladder", "living", -6.16, -1.66, { thread: 4, twig: 3 },
    "Reach the top of the bookcase from the reading nook.", { climb: ["bookcase", -1, 0, "ladder"] }),
  site("bridge", "Suspended bridge", "living", -3, -1.11, { thread: 6, twig: 4 },
    "Cross from the coffee table to the TV console above the floor.", { span: ["tv-console", "coffee-table-top"] }),
  passage("hole", "Kitchen mouse hole", { needle: 1, wire: 2 },
    "Walk into the gold arch to slip through the skirting into the kitchen.", "gnawed-wall",
    ["living", -.26, -1.45, -1, 0], ["kitchen", .244, -1.45, 1, 0], .8),
  passage("tunnel", "Garden tunnel", { wood: 4, resin: 2 },
    "A covered burrow from the hearth to the yard. Walk into either opening.", "gnawed-wall",
    ["living", -5.65, 6.21, 0, -1], ["backyard", -5.65, 6.56, 0, 1], .95),
  site("latch", "Patio latch", "backyard", -.24, 10.62, { clip: 2, thread: 3 },
    "Release both dining room doors early. Cats can follow through them.", { to: "dining" }),
  site("pulley", "Fridge pulley", "kitchen", 5.66, 4.09, { thread: 4, hook: 1 },
    "Climb the curtain tape to the refrigerator roof.", { climb: ["refrigerator", 1, 0, "fabric"] }),
  passage("vent", "Dryer vent", { wire: 2, metal: 1 },
    "Take the duct behind the washer straight back to the living room.", "ventilation",
    ["laundry", 11.93, 6.04, 0, -1], ["living", -4.04, 6.21, 0, -1], 2.25),
  site("shelter", "Leaf shelter", "backyard", -2.6, 12.9, { leaf: 5, twig: 4 },
    "A low, woven canopy by the oak protects mice from the owl."),
  site("silk", "Silk bridge", "kitchen", 2.61, -3.07, { silk: 4, resin: 2 },
    "Walk straight from the breakfast table to the kitchen counter.", { span: ["north-counter", "dining-table-top"] }),
  site("lift", "Supply elevator", "living", -2.04, 4.54, { thread: 6, wood: 4, hook: 2, blueprint: 1 },
    "Walk toward the sofa under the attic hatch to ride up, even with heavy food.", { climb: ["loft-board-0", 0, -1, "lift"] }),
  site("cache", "Supply cache", "kitchen", 8.59, 4.73, { cardboard: 3, fabric: 2 },
    "Stow supplies by the laundry door without returning to the nest."),
];

const shelter = SITES.find(s => s.id === "shelter");
const frames = new WeakMap();
const honey = 0xffc269, twig = 0x905531, nut = 0x593928, twine = 0xe6be7a, brass = 0xbc813d;
const cut = (list, item) => {
  if (!list) return;
  const index = list.indexOf(item);
  if (index >= 0) list.splice(index, 1);
};

// Bake each rigid component once. A rope's knots or a bridge's slats share
// one vertex-coloured draw, including when the component is a ghost.
function component(I, frame, name, draw) {
  const parts = [];
  function box(x, y, z, w, h, d, color, tilt = 0) {
    let m = frame.palette.get(color);
    if (!m) {
      m = new I.MeshStandardMaterial({color, roughness: .79});
      frame.palette.set(color, m);
    }
    const p = new I.Mesh(frame.cube, m);
    p.position.set(x, y, z);
    p.scale.set(w, h, d);
    p.rotation.z = tilt;
    p.userData.sceneryPalette = true;
    parts.push(p);
    return p;
  }
  draw(box);
  const mesh = createSceneryBatch(I, parts, frame.root);
  mesh.name = name;
  mesh.receiveShadow = true;
  frame.root.add(mesh);
  return mesh;
}

function opening(box, end, vent) {
  const { x, z, normalX: dx, normalZ: dz } = end;
  const rail = (u, y, v, w, h, d, color) =>
    box(x + u*dz + v*dx, y, z + u*dx + v*dz, dx ? d : w, h, dz ? d : w, color);
  // Recess the boards into the wall so the arch is flush from either side.
  rail(0, .084, -.092, .276, .168, .20, 0x160f17);
  rail(0, .168, -.09, .302, .021, .196, vent ? 0x526669 : nut);
  rail(0, .006, .065, .306, .012, .15, 0x775136);
  for (const side of [-1, 1]) {
    rail(.146*side, .083, -.075, .029, .166, .228, vent ? 0x8a9a99 : twig);
    rail(.146*side, .03, .042, .035, .04, .019, brass);
    if (vent) for (let i=0; i<4; i++) rail(.109*side, .027+i*.035, .013, .037, .017, .018, 0xbac6bc);
  }
  rail(0, .175, .015, .34, .036, .081, vent ? 0xa3b6b0 : twine);
  rail(0, .191, .057, .076, .039, .014, honey);
  rail(0, .191, .068, .017, .018, .011, nut);
}

function drawClimb(box, s, route) {
  const {direction: dx, dirZ: dz, kind, top: { y: h }} = route;
  const beam = (u, y, v, w, height, d, color) =>
    box(s.x+dz*u+dx*v, y, s.z+dx*u+dz*v, dx ? d : w, height, dz ? d : w, color);
  const cord = kind === "cord", lift = kind === "lift";
  if (kind === "fabric") beam(0, h/2, .088, .205, h, .012, 0x367568);
  for (const side of [-1,1]) {
    beam(side*(lift ? .148 : cord ? .009 : .093),h/2,lift ? 0 : .076,.016,h,.016,side>0?twine:brass);
    beam(.105*side,h+.018,.105,.024,.062,.095,nut);
  }
  if (!lift) for (let y=.065; y<h; y+=.126) {
    beam(0, y, .063, cord ? .061 : .244, .027, .034, kind === "ladder" ? twig : honey);
  }
  beam(0, h+.032, .113, .273, .028, .094, honey);
  if (kind === "fabric" || lift) {
    beam(0, h+.105, .013, .093, .128, .08, brass);
    beam(0, h+.105, -.027, .032, .032, .021, nut);
  }
}

function span(s, one, two, cells) {
  const gap = two.minZ - one.maxZ;
  // Stay within the movement solver's 18mm walking tolerance uphill.
  const n = Math.max(Math.ceil(Math.abs(one.maxY - two.maxY)/.015), Math.ceil(gap/.14));
  for (let i=0; i<n; i++) {
    const height = one.maxY + (two.maxY-one.maxY)*(i+1)/(n+1);
    cells.push({ name: s.name, minX: s.x-.164, maxX: s.x+.164,
      minZ: one.maxZ+gap*i/n, maxZ: one.maxZ+gap*(i+1)/n, minY: height-.04,
      maxY: height, surface: "wood", giant: true, active: true, catLanding: false, grippable: true });
  }
}

function drawSpan(box, site, cells) {
  const silk = site.id === "silk";
  for (const [i,c] of cells.entries()) {
    const x = site.x, z = (c.minZ+c.maxZ)/2, d = c.maxZ-c.minZ;
    box(x, c.maxY-.02, z, .328, .04, d-.004, silk ? (i%2 ? 0x92c3b8 : 0xc3dedb) : (i%2 ? 0xa66736 : 0xc88847));
    for (const side of [-1,1]) {
      box(x+side*.146, c.maxY-.013, z, .022, .041, d+.002, silk ? 0xe4edfa : twine);
      box(x+side*.146, c.maxY+.088, z, .012, .014, d+.004, silk ? 0xd6ecfe : twine);
      if (i%4 === 0 || i === cells.length-1) {
        box(x+side*.146, c.maxY+.032, z, .019, .13, .023, nut);
        box(x+side*.146, c.maxY+.098, z, .029, .022, .031, honey);
      }
    }
  }
}

function canopy(box, x, z) {
  for (const dx of [-.37,.37]) for (const dz of [-.37,.37]) {
    box(x+dx, .15, z+dz, .033, .3, .033, twig);
    box(x+dx, .266, z+dz, .052, .039, .052, twine);
  }
  for (let i=-4; i<=4; i++) {
    box(x+.1*i, .32-Math.abs(i)*.008, z, .135, .035, .90, i%2 ? 0x607d36 : 0x808e37, -.11*Math.sign(i));
  }
  for (const side of [-1,1]) box(x, .258, z+side*.37, .83, .035, .032, twig);
}

function details(box, s) {
  const {x,z} = s;
  if (s.link) {
    opening(box, s.link.a, s.id === "vent");
    opening(box, s.link.b, s.id === "vent");
  } else if (s.id === "shelter") canopy(box,x,z);
  else if (s.id === "latch") {
    box(.256,.25,10.056,.088,.47,.048,twine);
    box(.19,.056,10.056,.15,.064,.068,brass);
    box(.164,.056,10.056,.045,.031,.082,nut);
    box(.215,.485,10.056,.17,.04,.077,honey);
  } else if (s.id === "cache") {
    box(x,.078,z,.289,.156,.174,twig);
    box(x,.164,z,.308,.043,.183,0x296159);
    for (const side of [-1,1]) {
      box(x+side*.102,.092,z,.027,.182,.19,twine);
      box(x,.105,z+side*.093,.052,.051,.012,brass);
    }
  }
}

function createProject(engine, frame, I, s) {
  const find = name => engine.world.giantSolids.find(c=>c.name === name);
  const cells = [], meshes = [];
  let climb = null;
  if (s.climb) {
    const [name, direction, dirZ, kind] = s.climb;
    const collider = find(name);
    if (!collider) return;
    const start = new I.Vector3(s.x,.025,s.z);
    const top = new I.Vector3(s.x+.276*direction,collider.maxY,s.z+.276*dirZ);
    climb = { id: "made-"+s.id, room: s.room, label: s.name, kind, start, top, direction, dirZ,
      base: 0, radius: kind === "lift" ? .107 : .195, collider };
    if (kind === "lift") {
      climb.platform = component(I, frame, "cargo basket", box=>{
        box(s.x,-.011,s.z,.287,.025,.243,twig);
        for (const side of [-1,1]) {
          box(s.x+side*.129,.018,s.z,.028,.054,.241,honey);
          box(s.x+side*.129,.05,s.z,.021,.019,.23,nut);
        }
      });
      meshes.push(climb.platform);
    }
  }
  if (s.span) {
    const [one,two] = s.span.map(find);
    if (!one || !two) return;
    span(s,one,two,cells);
  }
  if (s.id === "shelter") cells.push({name:s.name, active:true, giant:true, surface:"carpet",
    minX:s.x-.45,maxX:s.x+.45,minZ:s.z-.45,maxZ:s.z+.45,minY:.245,maxY:.33});
  meshes.push(component(I,frame,s.name,box=>{
    if (climb) drawClimb(box,s,climb);
    else if (s.span) drawSpan(box,s,cells);
    else details(box,s);
  }));
  const marker = component(I,frame,"unbuilt "+s.id, box=>{
    // Crossed twigs bound with a brass clasp.
    for (const angle of [-.65,.65]) box(s.x,.079,s.z,.023,.19,.022,twine,angle);
    box(s.x,.081,s.z,.062,.044,.033,honey);
    box(s.x,.008,s.z,.173,.016,.089,nut);
  });
  marker.material.emissive.setHex(0x915724);
  for (const mesh of meshes) {
    mesh.userData.finished = mesh.material;
    mesh.visible = false;
  }
  frame.projects.set(s.id, {s, cells, climb, meshes, marker, built:false});
}

function buildFrame(engine, I) {
  const { world } = engine;
  const frame = { grid:world.giantGrid, projects:new Map(), root:new I.Group(), palette:new Map(),
    cube:new I.BoxGeometry(1,1,1), ghost:new I.MeshStandardMaterial({color:0x8bdcca,emissive:0x19574d,
      transparent:true,opacity:.48,depthWrite:false}), preview:null };
  frame.root.name = "colony improvements";
  world.root.add(frame.root);
  for (const s of SITES) createProject(engine,frame,I,s);
  frames.set(engine,frame);
  engine.underShelter = (x,y,z) => frame.projects.get("shelter").built && y<.245 &&
    Math.abs(x-shelter.x)<.45 && Math.abs(z-shelter.z)<.45;
  return frame;
}

function show(frame, project) {
  const preview = !project.built && frame.preview === project.s.id;
  project.marker.visible = !project.built && !preview;
  for (const mesh of project.meshes) {
    mesh.visible = project.built || preview;
    mesh.material = preview ? frame.ghost : mesh.userData.finished;
  }
}

// Changing a highlighted recipe never changes a collider, actor route, or door.
export function updateRoutePreview(engine, siteId) {
  const frame = frames.get(engine);
  if (!frame || frame.preview === siteId) return;
  const last = frame.projects.get(frame.preview);
  frame.preview = siteId;
  if (last) show(frame,last);
  const next = frame.projects.get(siteId);
  if (next) show(frame,next);
}

function linkPassage(engine, {route,a,b}, built) {
  const state = engine.__livingHouse;
  if (!state?.linksByEntrance) return;
  for (const [source,target] of [[a,b],[b,a]]) {
    const links = state.linksByRoom.get(source.roomId) ?? [];
    const previous = state.linksByEntrance.get(source.id);
    if (built && !previous) {
      const link = {route,source,target};
      state.linksByEntrance.set(source.id,link);
      links.push(link);
      state.linksByRoom.set(source.roomId,links);
    } else if (!built && previous) {
      cut(links,previous);
      state.linksByEntrance.delete(source.id);
    }
  }
  if (built) {
    state.discoveredRoutes.add(route.id);
    createTunnelInterior(engine, state, route, a, b);
  } else {
    state.discoveredRoutes.delete(route.id);
    // Native interiors share a unit box and materials across the night.
    state.tunnelInteriors.get(route.id)?.removeFromParent();
    state.tunnelInteriors.delete(route.id);
  }
}

function syncDoors(engine, built) {
  const {world,__expansion: exp} = engine;
  const wasOpen = world.kingdomDining;
  world.kingdomDining = built;
  if (!exp || (!built && !wasOpen)) return;
  const shouldLock = !built && !roomUnlocked("dining", engine.snapshot.night, exp.temporaryRoomId);
  let changed = false;
  for (const door of exp.roomDoors ?? []) {
    if (!["patio-door","dining-door"].includes(door.id) || door.collider.active === shouldLock) continue;
    setWorldObjectActive(exp,door,shouldLock);
    changed = true;
  }
  if (!changed) return;
  exp.routeRevision++;
  exp.routeCache.clear();
  exp.roomRouteCache.clear();
  exp.foodCandidateCache.invalidate();
  rebuildStaticSpatialIndexes(engine,exp);
}

function setClimb(engine, climb, built) {
  if (!climb) return;
  for (const list of [engine.world.giantRoutes, engine.__survival?.traversal?.routes]) {
    if (!list) continue;
    if (built && !list.includes(climb)) list.push(climb);
    else if (!built) cut(list,climb);
  }
  if (climb.platform && engine.__survival?.traversal?.climb?.route !== climb) climb.platform.position.y = 0;
}

function removeFrame(engine, frame) {
  for (const project of frame.projects.values()) {
    setClimb(engine,project.climb,false);
    for (const mesh of [...project.meshes,project.marker]) {
      mesh.material = mesh.userData.finished ?? mesh.material;
      disposeSceneryBatch(mesh);
    }
  }
  frame.root.removeFromParent();
  frame.cube.dispose();
  frame.ghost.dispose();
  for (const material of frame.palette.values()) material.dispose();
  frames.delete(engine);
}

export function disposeRoutes(engine) {
  const frame = frames.get(engine);
  if (!frame) return;
  syncRoutes(engine, [], null);
  removeFrame(engine,frame);
  delete engine.underShelter;
}

// Reconcile after construction, restore, or a new night. Night setup replaces
// the tunnel and traversal arrays even when the physical house is unchanged.
export function syncRoutes(engine, builtIds, I = globalThis.window?.HearthmouseInternals) {
  const world = engine.world;
  if (!world?.giantGrid) return;
  let frame = frames.get(engine);
  if (frame && frame.grid !== world.giantGrid) {
    removeFrame(engine,frame);
    frame = null;
  }
  if (!frame && !I) return;
  frame ??= buildFrame(engine,I);
  const built = new Set(builtIds);
  let removed = false;
  world.kingdomLinks = [];
  for (const project of frame.projects.values()) {
    const {s, cells, climb} = project;
    const active = built.has(s.id);
    if (s.link) {
      linkPassage(engine,s.link,active);
      if (active) world.kingdomLinks.push(s.link);
    }
    setClimb(engine,climb,active);
    if (project.built === active) continue;
    for (const c of cells) {
      c.active = active;
      if (active) {
        world.giantSolids.push(c);
        frame.grid.insertBounds(c,c.minX,c.minZ,c.maxX,c.maxZ);
      } else {
        cut(world.giantSolids,c);
        removed = true;
      }
    }
    project.built = active;
    show(frame,project);
  }
  // Removing projects only happens on reset. Avoid rebuilding on every purchase.
  if (removed) {
    frame.grid.clear();
    for (const c of world.giantSolids) frame.grid.insertBounds(c,c.minX,c.minZ,c.maxX,c.maxZ);
  }
  syncDoors(engine,built.has("latch"));
}
