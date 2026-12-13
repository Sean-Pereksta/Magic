// A miniature of the family burrow for the title. It lives above the house,
// away from collision, pathfinding and sight indexes, and borrows the existing
// idle actors and event lamp. Starting a night replaces those actors normally.
import { supplyModel } from "./hearthmouse-kingdom-goods.mjs";
import { giantModel } from "./hearthmouse-giant-models.mjs";
import { mergeBoxes } from "./hearthmouse-habitat.mjs";
import { houseLamps } from "./hearthmouse-house-lamps.mjs";
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";

const X = -5, Y = 12.6, Z = 1.2;
const setups = new WeakMap();

export function buildBurrowStage(I, level = 1, food = 0, rooms = []) {
  const set = new I.Group();
  set.name = "burrow-theatre";
  set.position.set(X, Y, Z);
  const place = (id, x, y, z, w, h, d, yaw = 0) => {
    const model = giantModel(I, id, w, h, d);
    model.position.set(x,y,z);
    model.rotation.y = yaw;
    set.add(model);
    return model;
  };
  const walnut = 0x5b332c, honey = 0xbb703c, dark = 0x351f26, brass = 0xe9aa51;
  const woven = 0x346055, red = 0x963f33, pine = 0x477168, glow = 0xffdb87;
  const batches = new Map();
  function plank(color,x,y,z,w,h,d,rotationY=0) {
    if (!batches.has(color)) batches.set(color, []);
    batches.get(color).push({x,y,z,w,h,d,rotationY});
  }

  // Joists, the underside of the floor, and the opening between two planks.
  plank(dark,0,-.032,0,5,.03,2);
  for (let i=-7;i<6;i++) {
    plank(i%2 ? walnut : 0x693d30,0,-.01,i*.09,5,.02,.089);
    plank(i%2 ? dark : 0x43262a,i*.14,.1,-.56,.139,.32,.03);
  }
  plank(dark,0,.2,-.65,5,.03,.98);
  plank(0x7d5643,0,.21,-.18,5,.018,.06);
  for (const x of [-.78,-.39,.385,.81]) {
    plank(walnut,x,.3,-.32,.054,.6,.18);
    for (const y of [.042,.192,.24]) plank(honey,x,y,-.224,.058,.02,.016);
  }
  plank(0x2b394a,0,.54,-1.12,5,.9,.03);
  plank(dark,0,.62,-.2,5,.22,1);
  for (let i=-9;i<10;i++) {
    plank(i%2 ? 0x634a43 : 0x503d38,i*.14,.37,-.97,.137,.33,.03);
  }
  // Brass-caged lanterns and a chain of alternating glass beads.
  for (const [x,y,z] of [[-.094,.154,.047],[.258,.13,-.138],[-.39,.12,-.12]]) {
    plank(dark,x,.35+y/2,z,.003,.64-y,.003);
    plank(glow,x,y,z,.026,.042,.026);
    for (const s of [-1,1]) {
      plank(brass,x,y+s*.024,z,.038,.006,.038);
      for (const k of [-1,1]) plank(walnut,x+s*.014,y,z+k*.014,.003,.052,.003);
    }
    plank(honey,x,y+.03,z,.024,.009,.024);
  }
  for (let i=-12;i<=12;i++) {
    const y=.163+i*i*.00032;
    plank(walnut,i*.04,y,-.18,.0405,.005,.005);
    plank(i%2 ? red : glow,i*.04,y-.008,-.18,.009,.012,.009);
  }

  // A stitched wool runner and tufts of straw along the edge of the nest.
  plank(woven,0,.002,.025,.384,.004,.215);
  for (const s of [-1,1]) {
    plank(brass,0,.004,.025+s*.097,.38,.001,.002);
    plank(red,0,.004,.025+s*.101,.38,.001,.004);
    for(let i=-18;i<=18;i++) {
      plank(honey,i*.01,.004,.025+s*.111,.004,.001,.012,Math.sin(i)*.3);
      plank(brass,i*.01,.004,.025+s*.09,.005,.001,.001);
    }
  }
  for (let i=0;i<64;i++) {
    const a=i*2.39996, r=.085 + (i%4)*.006;
    plank(i%3 ? honey : brass,.159+Math.cos(a)*r,.006+i%3*.003,-.054+Math.sin(a)*r*.77,.038,.003,.005,-a+.92);
  }
  place("nest",.161,.006,-.055,.18,.057,.14,-.48);
  place("books",-.193,.002,-.043,.107,.078,.084,.6);
  place("crate",.305,.002,.059,.078,.069,.1,-.45);
  place("ladder",-.251,.003,-.148,.081,.227,.026,.2);
  place("study",-.387,0,-.393,.39,.207,.18);
  place("shelf",.04,.075,-.402,.345,.04,.132);
  place("cache",-.077,.116,-.39,.089,.045,.079);
  place("books",.064,.116,-.39,.127,.064,.082);
  place("pantry",.462,0,-.38,.367,.19,.165);
  // Real pick-ups double as props, to teach their silhouettes before dusk.
  const supply = (id,x,y,z,yaw=0) => {
    const model = supplyModel(I,id);
    model.name = "title-joinery";
    model.position.set(x,y,z);
    model.rotation.y = yaw;
    set.add(model);
    return model;
  };
  supply("thread",-.099,.005,.051);
  supply("needle",-.087,.005,.097,.24);
  supply("acorn",.124,.005,.069,.36);
  supply("leaf",.088,.006,.102,-.82).scale.setScalar(.66);
  // Save-driven details make the menu grow with each settlement.
  for(let i=0;i<Math.min(6,Math.ceil(food/6));i++)
    place("cache",-.35+i*.114,.22,-.22,.08,.043,.09);
  if(level>=2 || rooms.includes("workshop")) {
    for(const [i,color] of [red,pine,brass].entries()) {
      const x=-.21+.028*i;
      plank(color,x,.098,-.042,.02,.035,.018);
      for (const y of [.083,.115]) plank(honey,x,y,-.042,.026,.004,.022);
    }
  }
  if (level>=3) place("attic",.296,.005,-.117,.115,.078,.12);
  if (level>=4) place("greenhouse",-.354,.005,-.008,.172,.122,.13,.45);
  if (level>=5) place("hallway",.352,.22,-.365,.16,.183,.092);
  if (level>=6) place("ladder",.365,.002,-.118,.072,.231,.026,-.28);
  for(const [color,boxes] of batches) {
    const material = new I.MeshStandardMaterial({
      color, roughness:.89, emissive:color === glow ? glow : 0x130601,
      emissiveIntensity:color === glow ? 2 : .4,
    });
    const mesh = new I.Mesh(mergeBoxes(I,boxes),material);
    mesh.name = "title-joinery";
    set.add(mesh);
  }
  // Feathered contact shadows keep the feet anchored on low graphics.
  const disc = new I.BoxGeometry(1,1,1);
  const Geometry = Object.getPrototypeOf(disc.constructor.prototype).constructor;
  const Attribute = disc.attributes.position.constructor;
  disc.dispose();
  const geom = new Geometry(), vertices=[0,0,0], colors=[.008,.004,.002,.72], triangles=[];
  for(let i=0;i<24;i++) {
    vertices.push(.094*Math.cos(i*Math.PI/12),0,.047*Math.sin(i*Math.PI/12));
    colors.push(.008,.004,.002,0);
    triangles.push(0,(i+1)%24+1,i+1);
  }
  geom.setAttribute("position",new Attribute(new Float32Array(vertices),3));
  geom.setAttribute("color",new Attribute(new Float32Array(colors),4));
  geom.setIndex(triangles);
  const mat = new I.MeshStandardMaterial({vertexColors:true,transparent:true,depthWrite:false});
  const shadow = new I.Mesh(geom,mat);
  shadow.name = "title-joinery";
  shadow.position.set(.01,.0048,.048);
  shadow.rotation.y = 1;
  set.add(shadow);
  const parcel = place("cache",0,0,0,.056,.04,.045);
  return {set,parcel};
}

export function releaseBurrowStage({set,lamp,prior}) {
  set.removeFromParent();
  for(const node of set.children) {
    // The models use the house's shared geometries and materials.
    if (node.name !== "title-joinery") continue;
    node.material.dispose();
    node.geometry.dispose();
  }
  if(lamp) {
    lamp.position.copy(prior.position);
    lamp.color.copy(prior.color);
    lamp.intensity = prior.intensity;
    lamp.updateMatrix();
  }
}

function animateTitle(engine) {
  const scene = setups.get(engine);
  if (!scene) return;
  if (engine.snapshot.phase !== "intro") {
    releaseBurrowStage(scene);
    setups.delete(engine);
    return;
  }
  const {camera,mice,cats} = engine;
  const {lamp,parcel,reduced} = scene;
  const t = reduced ? 1 : engine.time;
  // Aim just above the action on wide screens. On a phone, use the upper
  // third for the mice, leaving the controls within comfortable thumb reach.
  const portrait = camera.aspect < .97;
  const fov = Math.tan(camera.fov * Math.PI / 360);
  const depth = portrait ? .307 : .303;
  const x = portrait ? -.015 : -depth*fov*camera.aspect*.34;
  camera.position.set(X+x+.004*Math.sin(.31*t),Y+.091,Z+depth);
  camera.rotation.set(portrait ? -.56 : -.03, 0, 0, "YXZ");
  if (lamp) {
    lamp.position.set(X-.082,Y+.154,Z+.125);
    lamp.color.setHex(0xffcc90);
    lamp.intensity=.125+.005*Math.sin(t*3);
    lamp.updateMatrix();
  }
  function pose(rig,x,y,z,yaw) {
    if (!rig) return;
    rig.root.visible=true;
    rig.root.position.set(X+x,Y+y,Z+z);
    rig.root.rotation.y=yaw;
  }
  pose(mice[0]?.rig,.014,.005,.043,Math.PI-.70+.14*Math.sin(t*.9));
  pose(mice[1]?.rig,.153,.048,-.051,Math.PI-.95+.05*Math.sin(t));
  // An elliptical delivery run, with the parcel held in front of the nose.
  const a=t*.88, dx=Math.cos(a), dz=Math.sin(a), yaw=Math.atan2(.29*dz,-.046*dx);
  pose(mice[2]?.rig,.29*dx,.002,-.269+.046*dz,yaw);
  parcel.visible=!!mice[2];
  parcel.position.set(.29*dx-.088*Math.sin(yaw),.033,-.269+.046*dz-.088*Math.cos(yaw));
  parcel.rotation.y=yaw;
  // Through the gap in the floorboards, a giant patrol crosses the room.
  const walk=t*.37;
  pose(cats[0]?.rig,1.27*Math.sin(walk),.217,-.604,Math.atan2(-1.27*Math.cos(walk),-.057*Math.sin(walk)));
  if (!reduced) {
    for (const [rig,speed,carrying] of [[mice[2]?.rig,.52,true],[cats[0]?.rig,.68,false]]) {
      if (!rig) continue;
      if (carrying) rig.update(t,speed,0,true);
      else rig.update(t,speed,"relaxed",Math.sin(walk)*.24,0);
      rig.__hearthmouseFlushVisual?.();
    }
  }
}

export function installBurrowStage(engine,save) {
  if (setups.has(engine)) return;
  const stage = buildBurrowStage(window.HearthmouseInternals,save?.kingdom?.level,
    save?.stockpile,save?.built);
  const lamp = houseLamps(engine)?.event;
  const prior = lamp && {position:lamp.position.clone(),color:lamp.color.clone(),intensity:lamp.intensity};
  const reduced = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
  setups.set(engine,{...stage,lamp,prior,reduced});
  engine.scene.add(stage.set);
  registerFrameVisualStage("burrow-theatre",animateTitle);
}
