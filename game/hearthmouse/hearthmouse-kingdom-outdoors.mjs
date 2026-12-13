import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";

// The same patches place the blades and govern owl concealment. Leave open
// windows between them so that shelter never spans the entire crossing.
const meadows = [
  [-6.55, 7.97, .95, .38], [-3.48, 7.65, .80, .45],
  [-9.45, 9.48, .51, .63], [-2.02, 10.96, .64, .29],
  [-6.25, 12.81, .87, .37],
];
export function outdoorGrassCover(x, y, z) {
  if (y > .16 || z < 6.6 || x > 0) return false;
  for (const patch of meadows) {
    if (((x - patch[0])/patch[2])**2 + ((z - patch[1])/patch[3])**2 <= 1) return true;
  }
  return false;
}

// Matching leaf canopies and hiding volumes with a mouse-height gap.
const berries=[[-8.61,9.96,.48,.36],[-5.45,10.64,.54,.36],[-2.61,9.99,.42,.38]];
export function underBerryBush(x,y,z) {
  return y<.25 && berries.some(([bx,bz,w,d])=>((x-bx)/w)**2+((z-bz)/d)**2<=1);
}

const shedX = layout => [-8.49, -8.49, -4.35, -8.49, -4.35][layout] ?? -8.49;
export function outdoorGatheringSites(layout = 0) {
  const shed = shedX(layout);
  return [
    ["Porch", "leaf", -8.02, 0, 7.4],
    ["Tall grass", "fiber", -6.5, 0, 7.92],
    ["Flower garden", "herb", -9.84, 0, 8.79],
    ["Vegetable garden", "seed", -4.8, 0, 9.79],
    ["Tall grass", "twig", -6.29, 0, 12.88],
    ["Old oak", "acorn", -1.33, 0, 12.45],
    ["Old oak", "resin", -1.27, .94, 11.65],
    ["Old oak", "feather", -1.29, 1.902, 11.995],
    ["Garden shed", "twig", shed-.69, 0, 11.98],
    ["Garden shed", "fiber", shed+.24, .69, 12.99],
    ["Garden shed", "metal", shed-.35, .69, 13.01],
    ["Garden shed", "wire", shed-.42, 1.14, 11.72],
    ["Garden shed", "hook", shed+.32, 1.14, 11.72],
    ["Fallen log", "mushroom", -9.69, 0, 10.94],
    ["Rain gutter", "dew", -4.22, 2.85, 6.86],
    ["Orchid walk", "herb", 9.43, 4.8, -2.21],
    ["Potting bench", "seed", 5.08, 3.84, -5.24],
    ["Cold frame", "dew", 9.53, 3.08, 1.39],
  ].map(([area,item,x,y,z])=>({ room: x>0 ? "greenhouse" : "backyard", x,y,z,item,area }));
}

const yard = "backyard", glass = "upper";
const bark = 0x623924, cedar = 0x9b6038, straw = 0xffce85, brass = 0xd99652;
const verdigris = 0x387775, copper = 0xb26c43, moss = 0x668a3c;
const tau = Math.PI*2;

// Bake painted leaves, fruit and rounded carpentry into one indexed mesh per
// zone. The wind only moves the vertices of the grass, never its root or cover.
function gardenMesh(I,place,room,name,motion) {
  const sample = new I.BoxGeometry();
  const Geometry = Object.getPrototypeOf(I.BoxGeometry.prototype).constructor;
  const Attribute = sample.attributes.position.constructor;
  sample.dispose();
  const mat = new I.MeshStandardMaterial({vertexColors:true,roughness:.86,side:2});
  const tint = mat.color.clone(), palette = new Map();
  const p=[], rgb=[], ix=[];
  function point(x,y,z,c,shade=1) {
    if (!palette.has(c)) palette.set(c,tint.setHex(c).toArray());
    const color=palette.get(c);
    rgb.push(color[0]*shade,color[1]*shade,color[2]*shade);
    p.push(x,y,z);
    return p.length/3-1;
  }
  function leaf(x,y,z,a,r,h,w,c){
    const dx=Math.cos(a), dz=Math.sin(a);
    const n=point(x,y,z,c,.32);
    point(x+dx*r*.55-dz*w,y+h*.58,z+dz*r*.55+dx*w,c,.91);
    point(x+dx*r*.45,y+h*.68+w*.4,z+dz*r*.45,c,1.25);
    point(x+dx*r*.55+dz*w,y+h*.58,z+dz*r*.55-dx*w,c,.74);
    point(x+dx*r,y+h,z+dz*r,c,1.28);
    ix.push(n,n+1,n+2,n+1,n+4,n+2,n,n+2,n+3,n+2,n+4,n+3);
  }
  // Connect horizontal rings of varying radius and offset. Missing sectors
  // allow a real opening in the trunk rather than a black-painted decal.
  function lathe(x,y,z,rows,c,n=9,skip=0) {
    const start=p.length/3;
    for(let i=0;i<rows.length;i++){
      const [h,r,d=r,offset=0,depthOffset=0]=rows[i];
      for(let k=0;k<n;k++) {
        const a=k*tau/n;
        const q=point(x+offset+r*Math.sin(a), y+h, z+depthOffset-d*Math.cos(a), c,
          (.74+.26*i/(rows.length-1))*(k%2?.87:1));
        if (i===0 || k<skip || k>=n-skip) continue;
        const next=start+i*n+(k+1)%n;
        ix.push(q-n,q,next,next,next-n,q-n);
      }
    }
  }
  function bulb(x,y,z,r,h,d,c,n=8) {
    lathe(x,y,z,[[-h,0],[-h*.58,r*.84,d*.84],[0,r,d],[h*.58,r*.85,d*.85],[h,0]],c,n);
  }
  function bake() {
    const g=new Geometry();
    g.setAttribute("position",new Attribute(new Float32Array(p),3));
    g.setAttribute("color",new Attribute(new Float32Array(rgb),3));
    g.setIndex(ix);
    g.computeVertexNormals();
    g.computeBoundingSphere();
    if (motion) {
      // Keep the animation in one draw. Fireflies use a per-insect phase
      // derived from the patch centre, so the wings stay with each body.
      const offset=motion==="fireflies" ? `
        float beat = floor(position.x * 2.0) * 2.74 + floor(position.z * 2.0);
        transformed += vec3(0.29*sin(gardenWind+beat), 0.115*sin(1.74*gardenWind+beat),
                            0.21*cos(0.73*gardenWind+beat));
      ` : `
        transformed.x += 0.43*position.y*position.y*sin(position.x*2.5 + position.z*1.7 + gardenWind);
      `;
      const breeze={value:0};
      mat.onBeforeCompile=shader=>{
        shader.uniforms.gardenWind=breeze;
        shader.vertexShader="uniform float gardenWind;\n"+shader.vertexShader.replace("#include <begin_vertex>",`
          #include <begin_vertex>
          ${offset}
        `);
      };
      mat.customProgramCacheKey=()=>"hearthmouse-"+motion;
      mat.onBeforeRender=()=>{breeze.value=performance.now()*.0016;};
    }
    const mesh=new I.Mesh(g,mat);
    mesh.name=name;
    place(room,mesh,0,0,0,false);
    return mesh;
  }
  return {lathe,bulb,leaf,bake};
}

export function addKingdomOutdoors({I,plan,layout,add,bounds,climb,box,finish,place,home}) {
  let seed=5239+layout;
  const rand=()=>((seed=(Math.imul(seed,1664525)+1013904223)>>>0)/4294967296);
  const weathered=plan.accent;
  // A collider enters the same traversal, sight and hunter grids as the rest
  // of the house. Only ground-contact parts enter the colony navigation grid.
  function solid(name,x,z,w,d,base,top,color,room=yard,surface="wood"){
    const node=box(room,x,(base+top)/2,z,w,top-base,d,color,true);
    if(surface==="wood" && w>.65 && d>.2) finish(node,"oak");
    const ledge=bounds(name,x,z,w,d,base,top,surface,w>=.48&&d>=.48);
    ledge.grippable=true;
    return add(ledge);
  }
  const garden=gardenMesh(I,place,yard,"kingdom-orchard");
  const {lathe,bulb,leaf}=garden;
  const field=gardenMesh(I,place,yard,"kingdom-meadows","meadows");
  for (const [x,z,w,d] of meadows) {
    for(let i=0;i<66;i++) {
      const a=i*2.4, r=Math.sqrt(rand());
      const px=x+w*Math.cos(a)*r,pz=z+d*Math.sin(a)*r;
      for(let j=0;j<4;j++) {
        field.leaf(px,0,pz,a+j*1.57,.05+rand()*.11,.19+rand()*.29,.013+rand()*.013,
          [0x91b34f,0x469261,0x789b51,0xb6bb5c][j]);
      }
    }
  }
  field.bake();

  // All insects travel in one draw, with no per-frame scene graph updates.
  const lights=gardenMesh(I,place,yard,"kingdom-fireflies","fireflies");
  for (const [x,z] of [[-9.75,9.25],[-8.25,10.25],[-6.75,7.75],[-3.25,7.75],
                        [-2.75,9.75],[-2.25,10.75],[-6.25,12.75],[-9.25,8.75]]) {
    const y=.47+rand()*.31;
    lights.bulb(x,y,z,.006,.007,.009,0xffc344,5);
    for (const side of [-1,1]) lights.leaf(x,y,z,side>0?Math.PI:0,.012,.01,.004,0xd0f0f7);
  }
  const bugs=lights.bake();
  bugs.material.emissive.setHex(0xdda937);

  // Covered porch with a scalloped awning and a copper gutter that meets
  // the dormer at the exact elevation of its exterior landing.
  const roof=solid("Porch canopy",-8.46,7.24,3.17,1.29,1.47,1.56,cedar);
  const gutter=solid("Copper gutter",-5.46,6.86,6.48,.42,2.77,2.85,verdigris,yard,"metal");
  climb(yard,roof,"south",0,"ivy","Porch canopy",-7.42);
  climb(yard,gutter,"south",1.56,"ladder","Copper gutter",-7.42);
  for (const x of [-9.98,-6.95]) {
    solid("Porch post",x,7.78,.105,.105,0,1.47,cedar);
    for(const y of [.1,1.35]) box(yard,x,y,7.78,.153,.17,.157,straw);
    box(yard,x,1.22,7.78,.159,.039,.16,weathered);
  }
  for(let i=0;i<17;i++) {
    const x=-9.95+i*.186;
    box(yard,x,.005,7.24,.179,.01,1.285,[0x744834,0x825639,0x94603e][i%3]);
    box(yard,x,1.563,7.24,.183,.006,1.29,i%2?weathered:0xf1d399);
    if (Math.abs(x+7.42)>.15) bulb(x,1.486,7.889,.094,.107,.032,i%2?weathered:0xf1d399);
  }
  for(const z of [6.66,7.06]) {
    box(yard,-5.46,2.843,z,6.48,.043,.037,copper);
    for(let i=0;i<11;i++) box(yard,-8.57+i*.587,2.815,z,.037,.104,.062,brass);
  }
  for(const x of [-9.56,-5.72,-3.41]) {
    box(yard,x,2.46,6.68,.024,.6,.024,bark);
    box(yard,x,2.08,6.68,.177,.212,.17,0xffd382);
    for(const y of [1.957,2.205]) box(yard,x,y,6.68,.21,.055,.21,brass);
  }
  // Keep descents on the playable side of the fence. An upper sill cannot
  // occlude a ground patrol, nor does it seal the garden drain below it.
  for (const [x,z,w,d] of [[-10.42,10.07,.14,7.52],[-5.25,13.76,10.5,.15],[-.09,10.07,.17,7.52]]) {
    add(bounds("Fence net",x,z,w,d,x===-.09?2.29:1.72,4.8,"metal",false));
    for(let i=0;i<6;i++) box(yard,x,2.41+i*.44,z,w>.5?w:.009,.009,d>.5?d:.009,0x48473b);
  }

  // A cedar potting shed fits in the vacant bay opposite the second bed.
  const sx=shedX(layout);
  const shed=(dx,y,z,w,h,d,c)=>box(yard,sx+dx,y,z,w,h,d,c);
  solid("Shed roof",sx,12.44,2.12,1.925,1.59,1.685,verdigris,yard,"metal");
  solid("Shed back",sx,13.28,1.94,.065,0,1.59,bark);
  for (const side of [-1,1]) {
    const dx=side*.934;
    solid("Shed wall",sx+dx,12.47,.066,1.62,.26,1.59,weathered);
    // The open band at the bottom is an escape route behind the workbench.
    solid("Shed jamb",sx+side*.708,11.62,.524,.081,0,1.59,weathered);
    for(let j=0;j<4;j++){
      const u=side*(.503+j*.128);
      shed(u,.757,11.568,.109,1.477,.033,j%2?weathered:cedar);
      for(const y of [.107,1.39]) shed(u,y,11.54,.026,.026,.018,brass);
    }
    for(const z of [11.685,13.222]) solid("Shed post",sx+dx,z,.098,.098,0,1.59,bark);
    for(let i=0;i<3;i++) shed(dx*.953,.435+.44*i,12.47,.063,.037,1.57,brass);
    shed(dx*.927,1.052,12.39,.036,.56,.678,0x5f91a0);
    for(let i=-1;i<=1;i++){
      shed(dx*.906,1.052+i*.274,12.39,.041,.03,.696,cedar);
      shed(dx*.906,1.052,12.39+i*.331,.04,.57,.03,cedar);
    }
    shed(side*.678,1.228,11.495,.442,.06,.054,straw).rotation.z=side*.63;
    solid("Bench leg",sx+side*.605,13.06,.079,.076,0,.611,bark);
  }
  for (let i=0;i<12;i++) shed(-.995+i*.181,1.699,12.44,.035,.039,1.91,0x438a82);
  const work=solid("Potting bench",sx,13,1.53,.45,.611,.69,cedar);
  const shelf=solid("Wire shelf",sx,11.78,1.82,.398,1.073,1.14,cedar);
  climb(yard,work,"north",0,"ladder","Potting bench",sx-.32);
  climb(yard,shelf,"south",0,"cord","Wire shelf",sx+.66);
  for(let i=0;i<3;i++) {
    const x=sx-.59+i*.155;
    // Loops of braided garden twine hanging on a wooden peg.
    shed(x-sx,1.35,13.18,.034,.042,.19,copper);
    for(let j=0;j<12;j++) {
      const a=j*tau/12;
      shed(x-sx+.064*Math.cos(a),1.214+.152*Math.sin(a),13.122,.016,.052,.025,i%2?moss:straw)
        .rotation.z=Math.atan2(.064*Math.sin(a),.152*Math.cos(a));
    }
    const px=sx+.53+i*.084;
    lathe(px,.69,13.12,[[0,.036],[.104,.046],[.116,.053],[.132,.053],[.13,0]],0xb35639);
    for(let k=0;k<5;k++)leaf(px,.82,13.12,k*2.4,.041,.045+rand()*.061,.012,moss);
  }
  shed(0,1.451,11.58,.67,.186,.048,straw);
  for(let j=-2;j<=2;j++) leaf(sx+j*.074,1.389,11.548,-Math.PI,.035*j,.117,.021,moss);

  // Hollow oak. The lower mouth opens north, a shelf fungus halfway up
  // forms the first landing, and the fork branches into a deserted nest.
  const ox=-1.26, oz=12.48;
  for(const s of [-1,1]) add(bounds("Oak root",ox+s*.342,oz,.128,.682,0,.833,"wood",false));
  add(bounds("Heartwood",ox,oz+.344,.765,.117,0,.833,"wood",false));
  lathe(ox,0,oz,[[0,.526],[.155,.438],[.62,.414],[.84,.398]],bark,20,2);
  lathe(ox,0,oz,[[.84,0],[.84,.402],[1.18,.405],[2.1,.415],[3.3,.316,.31,-.04],[4.4,.12,.115,-.13]],bark,20);
  add(bounds("Oak trunk",ox,oz,.729,.705,.833,4.4,"wood",false));
  for(let i=0;i<19;i++){
    const a=tau*i/19, dx=Math.sin(a), dz=-Math.cos(a);
    for(let j=0;j<3;j++){
      if(j===0 && dz<-.65) continue;
      const y=.137+j*.987, r=.394;
      leaf(ox+dx*r,y,oz+dz*r,-Math.PI/2+a,.022,.963,.029,i%2?cedar:0x865231);
    }
  }
  for (let i=0;i<7;i++) {
    const x=ox-.346+i*.113;
    bulb(x,.75-i%3*.062,12.115,.094,.065,.112,i%2?0x9a7641:moss);
  }
  const fungus=solid("Bracket fungus",ox,11.81,.677,.614,.881,.94,0xd89141);
  bulb(ox,.907,11.81,.394,.049,.357,0xc76f30);
  climb(yard,fungus,"east",0,"ivy","Oak bark");
  const branch=solid("Owl perch",ox,11.668,.532,1.076,1.754,1.902,bark);
  // A second ascent from the fungus uses the lateral lip of the branch.
  solid("Oak knot",ox-.413,11.81,.345,.564,.886,.94,cedar);
  climb(yard,branch,"west",.94,"ivy","Oak fork",11.889);
  for (let j=0;j<27;j++) {
    const a=j*2.4;
    box(yard,ox+.177*Math.cos(a),1.924+.015*Math.sin(a*3),11.98+.135*Math.sin(a),
        .021,.025,.149,j%2?cedar:brass).rotation.y=-a;
  }
  for(let i=0;i<10;i++){
    const a=tau*i/10,dx=Math.cos(a),dz=Math.sin(a);
    const y=3.94+.96*rand(), reach=1.21+rand()*.58;
    lathe(ox,2.38,oz,[[0,.106],[y-2.38,.061,.122,reach*dx*.8,reach*dz*.8]],bark,7);
    bulb(ox+dx*reach,y,oz+dz*reach,1.12,.735,1.028,[0x254636,0x41633c,0x466749][i%3]);
    for(let j=0;j<17;j++){
      const b=j*2.4;
      leaf(ox+dx*reach+Math.cos(b),y-.31,oz+dz*reach+Math.sin(b),b,.281,-rand()*.42,.112,j%2?moss:0x529653);
    }
  }

  // The outpost is a single detachable visual. Keep the centre free for
  // the pick-up and mouse couriers, with stores tucked under the hollow lip.
  const camp=gardenMesh(I,place,yard,"kingdom-oak-outpost");
  for(const s of [-1,1]){
    const x=ox+s*.196;
    camp.lathe(x,.005,oz+.115,[[0,.045],[.051,.065],[.062,.065],[.062,0]],straw);
    for(let j=0;j<11;j++){
      const a=j*tau/11;
      camp.leaf(x,.06,oz+.115,a,.056,.03,.016,j%2?0x95672f:moss);
      if(j<5) camp.bulb(x+Math.cos(a)*.027,.081,oz+.115+Math.sin(a)*.029,.017,.012,.023,brass,6);
    }
    camp.lathe(x,.26,oz-.334,[[0,0],[.013,.034],[.066,.034],[.08,0]],straw,6);
    camp.lathe(x,.34,oz-.334,[[0,.043],[.035,.005],[.198,.005]],copper,6);
  }
  camp.bulb(ox,.006,oz,.158,.008,.237,0xbc4338,12);
  camp.bulb(ox,.007,oz,.132,.009,.212,straw,12);
  camp.bulb(ox,.008,oz,.121,.01,.193,0x3e8551,12);
  home.outpost=camp.bake();
  home.outpost.visible=false;
  home.outpost.material.emissive.setHex(0x482803);

  // The illuminated vegetable rows grow on both of the original climbable
  // beds. Keep the centre clear for their food cache and trellis landing.
  for(let i=0;i<2;i++) {
    const x=plan.beds[i],z=8.85+i*2.62;
    for(const side of [-1,1]) {
      const u=x+side*.712;
      for(let k=0;k<7;k++)leaf(u,.686,z,k*2.4,.21,.064+rand()*.143,.06,k%2?moss:0x497544);
      if(!i){
        for(let j=-2;j<=2;j++)bulb(u+j*.059,.804,z,.086,.136,.144,j%2?0xec8829:0xd55c17);
        lathe(u,.916,z,[[0,.024],[.096,.014,.014,.026]],moss,6);
      } else {
        for(let j=-1;j<=1;j++){
          const vx=u+j*.148;
          bulb(vx,.81+Math.abs(j)*.08,z,.084,.089,.092,j===1?0xfcb242:0xdf3e2d);
          for(let k=0;k<5;k++)leaf(vx,.891+Math.abs(j)*.08,z,k*2.4,.062,.026,.015,moss);
        }
      }
    }
  }
  // A tiny split log and fruiting bodies mark the rescue trail to the shed.
  box(yard,-9.87,.081,11.15,.539,.167,.186,bark);
  add(bounds("Split log",-9.87,11.15,.539,.186,0,.167,"wood",false));
  for(let i=0;i<7;i++){
    const x=-10.062+i*.097, z=11.145+rand()*.047, h=.08+rand()*.076;
    lathe(x,.16,z,[[0,.021],[h,.015]],straw,6);
    bulb(x,.16+h,z,.061,.048,.061,i%2?0xc8412d:0xe6923f);
    for(let k=0;k<3;k++)bulb(x+.038*Math.cos(k*2.11),.193+h,z+.038*Math.sin(k*2.11),.01,.007,.01,straw,5);
  }
  // Keep the low branches above the camera. Flowers and berries distinguish
  // these roofs from grass, where only slow movement conceals the mouse.
  for (const [x,z,w,d] of berries) {
    bulb(x,.415,z,w,.154,d,0x315c35,10);
    for(let i=0;i<10;i++) {
      const a=tau*i/10, px=x+w*.68*Math.cos(a), pz=z+d*.68*Math.sin(a);
      for(let j=0;j<5;j++) leaf(px,.437,pz,a+1.25*j,.245,.135*Math.sin(a*4+j),.099,j%2?0x82a249:0x528546);
      if(i%2) for(let j=0;j<2;j++) {
        lathe(px+.16*Math.cos(a)+j*.052,.396+j*.041,pz+.16*Math.sin(a),
          [[-.043,0],[0,.038],[.043,0]],j?0xc43a4d:0xe55766,4);
      }
    }
  }
  garden.bake();

  // The greenhouse irrigation channel returns to the existing orchid walk.
  // A ladder at the far end makes this a second way up, in all five houses.
  const pots=gardenMesh(I,place,glass,"kingdom-glasshouse");
  const flume=solid("Irrigation channel",9.463,.287,.426,10.276,4.711,4.8,verdigris,glass,"metal");
  climb(glass,flume,"south",3.08,"ladder","Irrigation channel");
  box(glass,9.666,4.8,.287,.019,.036,10.284,copper);
  for(let i=0;i<10;i++){
    const z=-4.14+i*1.027;
    box(glass,9.98,4.673,z,.71,.065,.073,brass);
    box(glass,9.948,4.525,z,.051,.278,.051,copper);
    pots.bulb(9.948,4.316,z,.033,.066,.033,0x9adeef);
  }
  for(let i=0;i<4;i++) {
    const x=2.95+i*1.78;
    const z=-5.843;
    box(glass,x,5.314,z,.019,.733,.019,bark);
    pots.lathe(x,4.713,z,[[0,0],[0,.094],[.174,.172],[.21,.182],[.227,0]],0xd27c42);
    for(let j=0;j<13;j++){
      const angle=tau*j/13;
      pots.leaf(x,4.928,z,angle,.24+rand()*.21,-.03-rand()*.22,.061,j%2?0x90c566:0x4a9458);
      pots.bulb(x+.292*Math.cos(angle),4.74+rand()*.12,z+.292*Math.sin(angle),.037,.066,.039,j%2?0xe099ef:0xe76e92,5);
    }
  }
  pots.bake();
}

// The campaign may be loaded after the house, and the same layout can host
// several different colonies. Keep the hollow in sync without rebaking it.
export function syncOakOutpost(engine) {
  const camp=engine.__giantHouse?.outpost;
  if(camp) camp.visible=!!engine.kingdom?.rooms?.includes("oak");
}
registerFrameVisualStage("oak-outpost",syncOakOutpost,.25);
