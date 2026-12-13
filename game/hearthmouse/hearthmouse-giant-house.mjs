// The ground route planner is 2D. Keep upper floors out of that graph, but
// include every surface in the 3D collision grid and sight index.
import { houseLamps } from "./hearthmouse-house-lamps.mjs";
import { dressFurnishings } from "./hearthmouse-furnishings.mjs";
import { houseFinishes, finishInteriors } from "./hearthmouse-house-finishes.mjs";
import { addKingdomInteriors } from "./hearthmouse-kingdom-interiors.mjs";
import { addKingdomOutdoors } from "./hearthmouse-kingdom-outdoors.mjs";
import { addGalleryRoutes } from "./hearthmouse-galleries.mjs";
import { installBackroomDecor } from "./hearthmouse-backroom-decor.mjs";
import { giantModel } from "./hearthmouse-giant-models.mjs";
import { SpatialGrid, rebuildStaticSpatialIndexes, rebuildFoodIndexes, roomUnlocked } from "./hearthmouse-expansion-core.mjs";
import { ROOM_LAYOUT_BY_ID, isCirculationPlacementSafe } from "./hearthmouse-circulation-layout.mjs";
import { registerRoomRenderGroup } from "./hearthmouse-performance-manager.mjs";
import { buildTraversal } from "./hearthmouse-survival-traversal.mjs";

const DECK = 3.08;
const amber = 0xffbc42;
const overlaps = (c,x,z,w,d,pad) => c.maxX > x-w/2-pad && c.minX < x+w/2+pad && c.maxZ > z-d/2-pad && c.minZ < z+d/2+pad;

// Gallery doors, dividing walls, offsets for the two flights, upper route and
// arrangement of garden beds are hand-authored. Both stairs work in both directions.
export const PLANS = [
  { doors: [-2.8, 2], ribs: [-6, 5], loft: -4.4, beds: [-6,-3], shifts: [0,0], accent: 0xa84631, hero: "attic" },
  { doors: [-4, .3, 4], ribs: [-7,-3, 4,7], loft: -1.7, beds: [-7,-3], shifts: [.34,-.31], accent: 0xbc8231, hero: "hallway" },
  { doors: [-1.1, 3.9], ribs: [3, 6], loft: -3, beds: [-5,-8], shifts: [-.4,.27], accent: 0x408870, hero: "greenhouse" },
  { doors: [-4.2, 2.7], ribs: [-7, -3, 6], loft: -.6, beds: [-4.3,-6], shifts: [.24,.38], accent: 0x416697, hero: "children" },
  { doors: [-3.8, .1], ribs: [-5, 3, 7], loft: -2.4, beds: [-4,-7], shifts: [-.26,-.4], accent: 0x8e374d, hero: "backyard" },
];

const flights = [
  { room: "living", x: -4.79, z: 5.19, target: "Attic", items: ["living","books","study","shelf"] },
  { room: "kitchen", x: 1.21, z: 3.06, target: "Greenhouse", items: ["kitchen","crate","pantry","shelf"] },
];
// Each cutout ends exactly at its final ladder. Split the downstairs ceiling
// into planks around the two openings, with no overlapping opaque sheet.
export function floorPanels() {
  const panels = [];
  for (const [i,f] of flights.entries()) {
    const left = i ? 0 : -10.49, right = i ? 10.49 : 0;
    const a = f.x + 1.38, b = f.x + 3.24, u = f.z - .78, v = f.z + .78;
    panels.push([left,right,-6.38,u],[left,right,v,6.38],[left,a,u,v],[b,right,u,v]);
  }
  return panels;
}

function bounds(name,x,z,w,d,base,top,surface,catLanding) {
  return { name, minX:x-w/2,maxX:x+w/2,minZ:z-d/2,maxZ:z+d/2,minY:base,maxY:top,
    giant:true, active:true, surface, catLanding, grippable:catLanding };
}

export function buildGiantHouse(engine, I, layout = 0) {
  const world = engine.world, plan = PLANS[layout] ?? PLANS[0];
  const { finish } = houseFinishes(world,I);
  const home = { layout, routes:[], food:[], ground:[], raised:[], occluders:[], groups:new Map(), root:new I.Group() };
  home.root.name = "house-of-giants";
  world.root.add(home.root);
  const materials = new Map(), geo = new I.BoxGeometry(1,1,1);
  function group(room) {
    if (!home.groups.has(room)) {
      const g = new I.Group(); g.name = "giants-"+room; home.root.add(g);
      if (ROOM_LAYOUT_BY_ID.has(room)) registerRoomRenderGroup(world,room,g);
      home.groups.set(room,g);
    }
    return home.groups.get(room);
  }
  function place(room,node,x,y,z,occlude) {
    node.position.set(x,y,z);
    group(room).add(node);
    if (occlude) {
      node.userData.occluder = true;
      world.occluders.push(node); home.occluders.push(node);
    }
    return node;
  }
  function box(room,x,y,z,w,h,d,color,occlude=false) {
    if (!materials.has(color)) {
      const mat=new I.MeshStandardMaterial({color,roughness:.85});
      if (color===amber || color===0x5f91a0 || color===0xffd382) {
        mat.emissive.setHex(color);
        mat.emissiveIntensity=color===amber?.65:color===0x5f91a0?.44:1.4;
      }
      materials.set(color,mat);
    }
    const node = new I.Mesh(geo,materials.get(color));
    node.scale.set(w,h,d);node.name = "joinery-"+room;
    node.userData.staticScenery = node.userData.sceneryPalette = true;
    node.receiveShadow = true;
    return place(room,node,x,y,z,occlude);
  }
  function add(c) {
    if (c.minY < .22) { home.ground.push(c); world.colliders.push(c); }
    else home.raised.push(c);
    return c;
  }
  function beam(room,x,z,w,d,base,top,color) {
    box(room,x,(base+top)/2,z,w,top-base,d,color,true);
    return add(bounds("timber-"+room,x,z,w,d,base,top,"wood",false));
  }
  function prop(room,id,x,z,w,d,base,top,surface="wood") {
    const mesh = giantModel(I,id,w,top-base,d);
    place(room,mesh,x,base,z,true);
    if(base===DECK || base===0) {
      // Contact shadow under the footprint, independent of the shadow map.
      box(room,x,base+.002,z,w+.045,.004,d+.045,room==="backyard"?0x263525:0x352322);
    }
    return add(bounds(mesh.name+"-"+home.routes.length,x,z,w,d,base,top,surface,w >= .48 && d >= .48));
  }
  function prize(room,c,x=(c.minX+c.maxX)/2,z=(c.minZ+c.maxZ)/2) {
    home.food.push({room,x,z,y:c.maxY});
  }
  function climb(room,c,side,base,kind,label,along) {
    const dx = side==="west"?1:side==="east"?-1:0, dz = side==="north"?1:side==="south"?-1:0;
    const x = dx ? (dx>0?c.minX:c.maxX) : along ?? (c.minX+c.maxX)/2;
    const z = dz ? (dz>0?c.minZ:c.maxZ) : along ?? (c.minZ+c.maxZ)/2;
    const h = c.maxY-base;
    const v = (offset,y) => new I.Vector3(x+dx*offset,y,z+dz*offset);
    const route = { id:room+"-"+home.routes.length, room, label, base, kind, collider:c, direction:dx, dirZ:dz,
      start:v(-.13,.025),top:v(.15,c.maxY),radius:.24 };
    home.routes.push(route);
    const wide = kind==="cord"?.034:.23;
    const band = (y,height,width,color,out) => box(room,x-dx*out,y,z-dz*out,dx?.025:width,height,dx?width:.025,color);
    if (kind==="ladder") {
      const mesh = giantModel(I,"ladder",.25,h,.038);
      mesh.rotation.y = -dx*Math.PI/2 + (dz>0?Math.PI:0);
      place(room,mesh,x-dx*.022,base,z-dz*.022,false);
    } else band(base+h/2,h,wide,kind==="ivy"?0x457845:kind==="fabric"?plan.accent:0x995432,.016);
    for (let y=base+.064;y<c.maxY;y+=.145) band(y,.021,kind==="cord"?.069:.24,amber,.031);
    band(c.maxY-.018,.037,.27,amber,.032);
    return route;
  }

  // The view wraps around the two exposed sides of the house.
  for(const [x,z,w,d] of [[-5.25,15.6,15,.09],[-11.65,10.6,.09,10]]){
    finish(box("backyard",x,3.8,z,w,8.2,d,0x354969),d<1?"night":"horizon");
  }
  // Keep the sky above the dining room so the patio has an open sightline.
  finish(box("backyard",1.15,5.5,11,.09,4.8,10,0x354969),"horizon");
  finish(box("backyard",-5.25,7.87,10.6,15,.03,11,0x243443),"stars");
  const old = world.root.getObjectByName("ceiling");
  if (old) { old.visible = false; old.userData.__hearthmouseStructureRemoved = true; }
  const panels = floorPanels().map(([a,b,u,v],i)=>{
    const x=(a+b)/2,z=(u+v)/2;
    const board=box("deck",x,DECK-.06,z,b-a,.12,v-u,i<4?0xdda572:0xc1ddc9,true);
    finish(board,i<4?"oak":"tile");
    box("deck",x,DECK-.124,z,b-a,.008,v-u,i<4?0xd4ae86:0xe2d8bc);
    return add(bounds("loft-board-"+i,x,z,b-a,v-u,DECK-.12,DECK,"wood",true));
  });
  for (const [i,f] of flights.entries()) {
    const steps = [.52,1.12,1.76,2.42];
    let base = 0;
    for (const [j,y] of steps.entries()) {
      const offset = j===1 || j===2 ? plan.shifts[i] : 0;
      const id = f.items[j], z = f.z + offset;
      const c = prop(f.room,id,f.x+.405+j*.81,z,.81,1.04,j===3?y-.12:j===2?.62:0,y,j===0 && !i?"carpet":"wood");
      climb(f.room,c,"west",base,["fabric","ladder","fabric","ladder"][j],f.target,f.z+offset*.5);
      if (j===2) prize(f.room,c,f.x+1.98,z);
      base=y;
    }
    climb(f.room,panels[i*4+3],"west",base,"ladder",f.target,f.z);
  }

  // Existing scenery was drawn without tabletops in its collision set.
  for (const name of ["coffee-table-top","study-desk","dining-table-top","utility-cart-top","laundry-folding-table","island-top","east-counter","north-counter"]) {
    const mesh=world.root.getObjectByName(name), size=mesh?.geometry?.parameters;
    if (!size?.height || world.colliders.some(c=>c.name===name)) continue;
    const {x,y,z}=mesh.position;
    add(bounds(name,x,z,size.width,size.depth,y-size.height/2,y+size.height/2,"wood",true));
  }
  const tabletop = home.raised.find(c=>c.name==="coffee-table-top");
  if (tabletop) { climb("living",tabletop,"east",0,"fabric","Coffee table"); prize("living",tabletop); }
  const desk = home.raised.find(c=>c.name==="study-desk");
  if (desk) { climb("study",desk,"west",0,"cord","Writing desk"); prize("study",desk); }
  for (const [name,room,side,label,kind] of [
    ["sofa-base","living","north","Sofa","fabric"], ["island-carcass","kitchen","south","Island","ladder"],
    ["dining-table-top","kitchen","south","Dining table","fabric"], ["laundry-machine-0","laundry","south","Washer","cord"],
    ["pantry-dry-goods-collision","pantry","south","Dry goods","ladder"],
    ["dining-table-collision","dining","east","Banquet","fabric"], ["bedroom-shelter-bed-collision","bedroom","west","Quilt","fabric"],
    ["children-blanket-fort-collision","children","east","Blanket fort","fabric"], ["garage-car","garage","east","Car roof","cord"],
    ["basement-storage-totes-collision","basement","east","Cellar stash","ladder"],
  ]) {
    let c = [...world.colliders,...home.raised].find(c=>c.name===name);
    if (!c || (c.active===false && !c.__backroomDecor)) continue;
    // The original cat-only volume reserves mouse cover under tables. A
    // separate top lets the mouse climb onto it without closing that cover.
    if(c.catOnly && c.minY<=.018){
      c=add({...c,name:name+"-rim",giant:true,active:true,catOnly:false,catLanding:true,minY:c.maxY-.065});
    }
    c.grippable=true;
    climb(room,c,side,0,kind,label);
    if (room!=="living") prize(room,c);
  }
  // A thimble bed tucked against the nest, inside the existing shelter.
  place("living",giantModel(I,"nest",.27,.105,.25),-7.03,.005,3.39,false);
  // The jambs keep ground patrols and the dining room's locked gate intact.
  beam("backyard",-10.42,10.07,.14,7.52,0,1.72,0x533e2a);
  for(const [a,b] of [[6.31,10.07],[11.17,13.83]]) {
    beam("backyard",-.09,(a+b)/2,.18,b-a,0,1.72,0x533e2a);
  }
  for(const z of [10.01,11.23]) {
    beam("backyard",.11,z,.58,.12,0,2.3,0x986741);
    box("backyard",-.19,1.53,z,.09,.16,.09,0xd79b46);
  }
  beam("backyard",.11,10.62,.58,1.1,2.16,2.30,0x62442a);
  box("backyard",.2,-.045,10.62,.4,.09,1.1,0xa48f78);
  beam("backyard",-5.25,13.76,10.5,.15,0,1.72,0x533e2a);
  finish(box("backyard",-5.25,-.055,10.06,10.5,.11,7.45,0x415434),"moss");
  for(let i=0;i<55;i++) {
    const x=-10.32+i*.188;
    box("backyard",x,.91,13.65,.159,1.82+.09*Math.cos(i),.085,[0x986741,0xa47954,0x775138][i%3]);

  }
  for (const x of [-9.25,-7.84]) box("backyard",x,1.18,6.51,.095,2.36,.17,0xa97647);
  beam("backyard",-8.55,6.49,1.52,.17,2.30,3.08,0x58382a);
  for(const [i,x] of plan.beds.entries()){
    const c=prop("backyard",i?"greenhouse":"backyard",x,9.05+i*2.62,2.2,1.02,0,.68);
    climb("backyard",c,"north",0,"ivy","Garden bed"); prize("backyard",c);
  }
  // A second exit opens from the attic directly onto the yard. The ivy
  // reverse route uses a chain of landings, within the cat's leap envelope.
  for(let i=0;i<4;i++) {
    const c=prop("backyard",["backyard","crate","shelf","shelf"][i],-1.55,9.18-i*.8,1.34,.8,i>1?.68+i*.71:0,.72+i*.71);
    climb("backyard",c,"south",i? .72+(i-1)*.71:0,"ivy","Dormer");
  }
  climb("backyard",panels[1],"south",2.85,"ivy","Dormer",-1.55).start.z+=.09;
  // Roof, exposed beams and greenhouse mullions.
  const upper = "upper";
  for(const x of [-10.43,10.43]) beam(upper,x,0,.15,12.8,DECK,5.8,x<0?0x593524:0x305660);
  beam(upper,0,-6.35,21,.12,DECK,5.8,0x554235);
  for(const [a,b] of [[-10.5,-2.22],[-.88,10.5]]) beam(upper,(a+b)/2,6.35,b-a,.12,DECK,5.8,0x67533d);
  beam(upper,-1.55,6.35,1.34,.12,4.4,5.8,0x69462d);
  box(upper,-5.25,5.81,0,10.5,.14,12.8,0x482a22);
  finish(box(upper,5.25,5.81,0,10.5,.14,12.8,0x54788b),"stars");
  finish(box(upper,10.334,4.49,0,.016,2.22,12.74,0x254352),"horizon");
  for(let i=-6;i<=6;i++) {
    box(upper,-5.23,5.66,i,10.5,.23,.11,0x8c542e);
    box(upper,5.23,5.68,i,10.5,.13,.078,0x284333);
    box(upper,10.34,4.43,i,.1,2.71,.085,0x284333);

  }
  let prev=-6.35;
  for(const end of [...plan.doors.map(d=>d-.65),6.35]) {
    beam(upper,0,(prev+end)/2,.16,end-prev,DECK,5.8,plan.accent);
    prev=end+1.3;
  }
  // Window seats, brass pendants and patterned hall runners draw the eye
  // toward the shortcut. No new realtime lights or shadow casters.
  for (const x of [-7.6,-3.8,3.8,7.6]) {
    const z=x<0?1.4:-2.1;
    box(upper,x,5.24,z,.024,.94,.024,0x573627);
    box(upper,x,4.74,z,.42,.06,.42,0xc38e43);
    box(upper,x,4.59,z,.25,.27,.25,0xffd382);
    box(upper,x,4.45,z,.32,.044,.32,0x573627);
    for(const side of [-1,1]) box(upper,x+.13*side,4.59,z,.02,.27,.28,0x573627);
  }
  finish(box(upper,-5.2,4.61,-6.268,5,1.59,.04,0x5f91a0),"night");
  for(let i=-4;i<=4;i++)box(upper,-5.2+i*.61,4.61,-6.235,.05,1.59,.048,0xb58045);
  for(let i=-1;i<=1;i++)box(upper,-5.2,4.61+i*.78,-6.216,5.05,.06,.062,0x976039);
  box(upper,-5.2,3.86,-6.2,5,.08,.19,0x995c37);
  finish(box(upper,-5.2,4.88,-6.10,1.41,1.41,.18,0x91552a),"clock");
  for(const z of plan.doors){
    box(upper,0,DECK+.003,z,4.98,.006,.91,plan.accent);
    for(const sign of [-1,1]) {
      box(upper,0,DECK+.007,z+.39*sign,4.84,.004,.035,0xf0be70);
      box(upper,2.34*sign,DECK+.007,z,.046,.004,.8,0xf0be70);
    }
    for(let i=-4;i<=4;i++)box(upper,i*.45,DECK+.008,z,.19,.004,.19,0xe7b86c).rotation.y=.785;
    box(upper,0,5.21,z,.21,1.16,1.3,plan.accent);
    box(upper,0,4.63,z,.25,.069,1.5,0xcb8c4c);
  }
  for (const [j,x] of plan.ribs.entries()) {
    const z = j%2?1:-2.35;
    const side=x>0?-1:1;
    // Cabinetwork on the reverse side gives each bank of steps a landmark.
    for(let k=-2;k<=2;k++){
      box(upper,x+.092*side,4.47,z+k*.98,.045,2.76,.092,0xa66e39);
    }
    for (const y of [3.17,3.68,4.36,5.24])box(upper,x+.102*side,y,z,.072,.072,4.57,0xb48753);
    for(let k=0;k<25;k++){
      const h=.22+.11*Math.sin(k*4.3);
      box(upper,x+.118*side,3.73+h/2,z-2+k*.166,.05,h,.103,[0x47645b,plan.accent,0xd9a759,0x833834][k%4]);
    }
    beam(upper,x,z,.15,4.6,DECK,5.8,x>0?0x3e5544:0x634633);
    for(let i=0;i<3;i++) {
      const c=prop(upper,"shelf",x+(x>0?.43:-.43),z+(i-1)*1.12,.72,1.12,DECK+.48+i*.57,DECK+.58+i*.57);
      climb(upper,c,"north",i?DECK+.01+i*.57:DECK,i===2?"cord":"ladder","Rafters");
      if(i===2) prize(x>0?"greenhouse":"attic",c);
    }
  }
  for (let i=0;i<4;i++) {
    const x=-8.9+i*1.92;
    const c=prop(upper,i===2?plan.hero:"attic",x,-5.46,1.33,.91,DECK,DECK+.56+i*.12);
    climb(upper,c,"south",DECK,"fabric","Attic trunks");
    if (i===2) prize("attic",c);
    const plant=prop(upper,"greenhouse",-x,-5.43,1.36,1.03,DECK,DECK+.76,"tile");
    climb(upper,plant,"south",DECK,"ivy","Seed bench");
    if (i===0) prize("greenhouse",plant);
  }
  // Optional high shortcut spans the dividing wall through an open arch.
  const bridgeZ=plan.doors.reduce((a,b)=>Math.abs(a-plan.loft)<Math.abs(b-plan.loft)?a:b);
  const bridge=prop(upper,"shelf",0,bridgeZ,3.9,.84,DECK+1.08,DECK+1.18);
  climb(upper,bridge,"west",DECK,"cord","Loft crossing");
  climb(upper,bridge,"east",DECK,"ivy","Loft crossing");
  prize("attic",bridge,-1,bridgeZ);
  // Salvaged furniture makes a second, optional jumping circuit. A walking
  // mouse falls between the pieces, but a running leap spans the gaps.
  const salvage=["mudroom","basement-access","utility","basement","garage","laundry","bathroom"];
  for(let i=0;i<5;i++) {
    const x=-9.51+(i%2)*.27,z=4.95-i*1.48;
    const c=prop(upper,salvage[(i+layout)%salvage.length],x,z,.93,.92,DECK,DECK+.5+i*.13);
    if(!i) climb(upper,c,"east",DECK,"fabric","Attic obstacle course");
    if(i===4) prize("attic",c);
  }
  // Kitchen herbs in a sunken tray and tiny seedlings along the glass.
  for (let i=0;i<11;i++) {
    const z=-5.3+i*1.04;
    box(upper,10.09,3.29,z,.34,.42,.43,0xa95839);
    box(upper,10.09,3.49,z,.39,.08,.49,0xdd8951);
    add(bounds("terracotta",10.09,z,.39,.49,DECK,3.53,"tile",false));
  }
  addGalleryRoutes({I,plan,layout,prop,add,bounds,climb,prize,box,finish,place});
  addKingdomOutdoors({I,plan,layout,prop,add,bounds,climb,prize,box,finish,place,home,world});
  // A single shadow-free practical follows the occupied area. Its source
  // stays fixed to a pendant, skylight or garden lantern rather than the camera.
  home.light=houseLamps(engine)?.practical;
  if(home.light) home.light.intensity=0;
  furnishPerimeter(world,home,layout,prop,climb,prize);
  addKingdomInteriors({I,plan,layout,prop,add,bounds,climb,prize,box,finish,place,home,world});
  home.root.traverse(node=>{node.updateMatrix();node.matrixAutoUpdate=false;});
  home.root.updateWorldMatrix(true,true);
  world.giantRoutes=home.routes;
  world.giantSolids=world.colliders.concat(home.raised);
  world.giantGrid=new SpatialGrid(1.25);
  for(const c of world.giantSolids) world.giantGrid.insertBounds(c,c.minX,c.minZ,c.maxX,c.maxZ);
  return home;
}

// Rotate between checked alcoves without filling doorways or travel lanes.
// Some small rooms have no free alcove after secret routes are installed.
function furnishPerimeter(world,home,layout,prop,climb,prize) {
  for(const room of ROOM_LAYOUT_BY_ID.values()) {
    if (["living","kitchen","backyard"].includes(room.id)) continue;
    const w=.76,d=.56;
    const {minX:l,maxX:r,minZ:n,maxZ:s}=room;
    const choices=[[l+.69,n+.56,"south"],[r-.76,s-.55,"north"],[r-.76,n+.56,"south"],[l+.69,s-.55,"north"],
      [(l+r)/2,n+.56,"south"],[(l+r)/2,s-.55,"north"],[r-.68,(s+n)/2,"west"],[l+.68,(s+n)/2,"east"]];
    for(let i=0;i<choices.length;i++) {
      const [x,z,side]=choices[(i+layout)%choices.length];
      if(!isCirculationPlacementSafe({roomId:room.id,x,z,w,d},{padding:.14})) continue;
      const approachX=x+(side==="west"?-.56:side==="east"?.56:0),approachZ=z+(side==="north"?-.45:side==="south"?.45:0);
      if(world.colliders.some(c=>(c.active!==false||c.__backroomDecor) && (overlaps(c,x,z,w,d,.11)||overlaps(c,approachX,approachZ,.42,.42,0)))) continue;
      if([...world.foodSpawns,...world.shelterPoints].some(p=>Math.abs(p.position.x-x)<.71&&Math.abs(p.position.z-z)<.62)) continue;
      const c=prop(room.id,room.id,x,z,w,d,0,.65,room.surface);
      climb(room.id,c,side,0,"fabric",room.name);
      prize(room.id,c);
      break;
    }
  }
}

function removeHouse(world,home) {
  home.root.removeFromParent();
  for(const [room,g] of home.groups) world.__hearthmouseRoomGroups?.get(room)?.delete(g);
  for(const [list,owned] of [[world.colliders,home.ground],[world.occluders,home.occluders]]) {
    const removed=new Set(owned);
    for(let i=list.length-1;i>=0;i--) if(removed.has(list[i])) list.splice(i,1);
  }
  const resources=new Set();
  home.root.traverse(m=>{
    if(m.isMesh&&!m.userData.giantDesign&&!m.userData.__staticVisualBatch){resources.add(m.geometry);if(!m.material.userData?.houseFinish) resources.add(m.material);}
  });
  for(const res of resources) res.dispose();
}

export function placeCaches(engine,I) {
  const home=engine.__giantHouse, {night}=engine.snapshot;
  const seed=night*17+home.layout*7;
  const open=home.food.filter(f=>(["attic","greenhouse"].includes(f.room) || roomUnlocked(f.room,night,engine.__expansion.temporaryRoomId)) &&
    !engine.world.giantSolids.some(c=>c.active!==false && c.maxY>f.y+.005 && c.minY<f.y+.11 && overlaps(c,f.x,f.z,.16,.16,0)));
  const chosen=new Set();
  for(const room of ["dining","living","kitchen","attic","greenhouse","backyard"]) {
    const list=open.filter(f=>f.room===room);
    if(list.length && (room!=="dining"||night===7)) chosen.add(list[seed%list.length]);
  }
  const remote=open.filter(f=>!["living","kitchen","attic","greenhouse","backyard"].includes(f.room));
  for(let i=0;i<Math.min(3,remote.length);i++) chosen.add(remote[(seed+i)%remote.length]);
  let i=0;
  for(const f of chosen) {
    const mesh=new I.Group();
    mesh.add(giantModel(I,"cache",.125,.094,.097));
    mesh.position.set(f.x,f.y+.014,f.z); engine.world.root.add(mesh);
    mesh.updateMatrix();mesh.matrixAutoUpdate=false;
    engine.foods.push({id:"loft-"+i++, giantCache:true, mesh, kind:"cheese",room:f.room,
      value:f.y>3?5:3,loadClass:f.y>3?"large":"medium",deposited:false,carriedBy:null,reservedBy:null});
  }
  rebuildFoodIndexes(engine,engine.__expansion);
}

export function installGiantHouse(I) {
  const p=I.Engine.prototype;
  if(p.prepareGiantHouse) return;
  const spawn=p.spawnFood, inside=p.insideNest, dispose=p.dispose;
  p.dispose=function(){
    if(this.world?.__houseFinished)houseFinishes(this.world,I).dispose();
    return dispose.call(this);
  };
  p.insideNest=function(){return (this.playerElevation??0)<.12 && inside.call(this);};
  p.prepareGiantHouse=function() {
    const layout=this.__giantCampaign?.layout ?? 0;
    if(this.__giantHouse?.layout===layout) return;
    if(this.__giantHouse) removeHouse(this.world,this.__giantHouse);
    finishInteriors(this,I);
    dressFurnishings(this,I);
    installBackroomDecor(this,I);
    this.__giantHouse=buildGiantHouse(this,I,layout);
    // The title can build a house before survival state exists. In that
    // case beginNight initializes traversal after the night is set up.
    if (this.__survival) {
      this.__survival.traversal?.group.removeFromParent();
      this.__survival.traversal=buildTraversal(this,I);
    }
    rebuildStaticSpatialIndexes(this,this.__expansion);
  };
  p.spawnFood=function() {
    if(this.__survival?.traversal) {
      this.playerElevation=0;
      Object.assign(this.__survival.traversal,{hang:null,climb:null,motion:"scurry",elevation:0,groundEye:.066,
        jumpUntil:-1,graceUntil:-1,nextEntry:0,landingUntil:0});
    }
    spawn.call(this);
    if(this.__giantHouse) placeCaches(this,I);
  };
}
