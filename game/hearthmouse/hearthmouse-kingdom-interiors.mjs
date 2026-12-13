// Side rooms share their parent room's unlock and rendering group. A landing
// and its supplies use the same world-space units as the giant-house stairs.
import { DOORWAY_CORRIDORS, ROOM_LAYOUT_BY_ID } from "./hearthmouse-circulation-layout.mjs";
import { furnitureBuilder } from "./hearthmouse-furnishings.mjs";

const oak=0xbf7b44, walnut=0x6a3927, soot=0x302227, gold=0xffca68, ivory=0xffedc5;
const brick=0xa0443a, teal=0x32757a, sage=0x9dc194, blue=0x33729f, lilac=0xb46e85;
const grain=1, quilt=2, gilt=3, panel=4, wicker=5, knit=6, print=7, book=8, tin=12;
const white=0xffffff, deck=3.08;

// Flat couriers can find the basic kit immediately. Rare finds sit at the
// ends of climbs so the player can choose a harder, higher-value trip.
export function interiorGatheringSites(layout=0) {
  const trunk = layout%2 ? 1 : 3;
  return [
    ["living",-5.46,0,2.7,"thread","Sofa skirt"],
    ["living",-4.94,0,1.02,"fabric","Rug fringe"],
    ["living",-3.85,.54,-.48,"needle","Coffee table"],
    ["living",-8.65,.48,1.2,"wool","Reading chair"],
    ["living",-.35,1.42,-1.65,"clip","Inside the wall"],
    ["kitchen",1.48,0,1.62,"needle","Below the island"],
    ["kitchen",3.14,.91,.92,"wax","Baker’s island"],
    ["kitchen",8.09,0,-.21,"cardboard","Behind the bins"],
    ["kitchen",.37,1.42,-1.98,"wire","Inside the wall"],
    ["kitchen",6.49,.985,-1.32,"hook","Tea counter"],
    ["hallway",1.46,1.41,-7.16,"key","Clock case"],
    ["hallway",-.91,0,-8.07,"thread","Carpet runner"],
    ["laundry",13.87,1.24,2.52,"thread","Spin cycle"],
    ["laundry",12.37,1.82,5.35,"needle","Sewing room"],
    ["laundry",14.11,1.82,5.41,"thread","Sewing room"],
    ["laundry",11.36,1.82,5.44,"fabric","Sewing room"],
    ["pantry",5.25,.68,-10.95,"cardboard","Flour sacks"],
    ["pantry",3.31,1.12,-7.07,"wax","Honey shelf"],
    ["dining",1.97,.78,8.26,"wax","Candlelight supper"],
    ["dining",3.05,0,9.42,"fabric","Dropped napkin"],
    ["study",-6.03,.805,-9.21,"blueprint","Writing desk"],
    ["study",-7.22,0,-8.4,"clip","Blotter"],
    ["bathroom",-2.96,.91,-15.48,"hook","Towel rail"],
    ["bedroom",.54,1.86,-14.81,"wool","Walk-in wardrobe"],
    ["bedroom",1.32,1.86,-14.34,"fabric","Walk-in wardrobe"],
    ["children",-7.74,.77,-14.93,"wood","Toy castle"],
    ["children",-6.97,0,-12.66,"thread","Toy train"],
    ["utility",16.32,1.19,5.36,"wire","Fuse box"],
    ["mudroom",2.67,.88,13.69,"hook","Boot shelf"],
    ["basement-access",8.13,1.23,-10.62,"wood","Broken stair"],
    ["basement",9.98,0,-15.63,"key","Foundation crawlspace"],
    ["basement",9.26,.52,-15.69,"metal","Old floorboards"],
    ["garage",23.49,1.07,5.82,"metal","Tool bench"],
    ["garage",20.14,0,5.71,"wire","Bike stand"],
    ["attic",-8.9+trunk*1.92,deck+.56+trunk*.12,-5.46,"blueprint","Heirloom trunks"],
    ["attic",-6.66,4.08,5.85,"wool","Dollhouse balcony"],
    ["laundry",12.69,0,4.76,"fabric","Folding table"],
    ["pantry",4.34,0,-10.31,"cardboard","Cereal boxes"],
    ["bathroom",-2.59,0,-14.74,"wax","Bath mat"],
    ["bedroom",-.37,0,-13.55,"wool","Discarded slipper"],
    ["utility",17.36,0,2.99,"wire","Water heater"],
    ["mudroom",2.11,0,12.93,"thread","Loose shoelace"],
    ["basement-access",10.78,0,-9.75,"wood","Split crate"],
  ].map(([room,x,y,z,item,area])=>({room,x,y,z,item,area}));
}

export function addKingdomInteriors({I,world,home,plan,add,bounds,climb,box,finish,place}) {
  // Reuse the furniture texture atlas. A new material shares its texture,
  // allowing the house to release this layout's geometry independently.
  const atlas=world.root.getObjectByName("heirloom-furniture-living")?.material.map;
  const material=new I.MeshStandardMaterial({vertexColors:true,map:atlas??null,roughness:.77});
  for (const [room,dress] of Object.entries(interiors)) {
    const group=room==="attic" ? "upper" : room;
    const model=furnitureBuilder(I,material);
    const solid=(name,x,z,w,d,base,top,surface="wood",land=false)=>
      add(bounds(name,x,z,w,d,base,top,surface,land));
    // Architecture is separate from small ornaments. Only real cover enters
    // the sight index. Planks above the floor never enter the 2D pathfinder.
    function slab(name,x,z,w,d,top,h=.07,color=oak,land=false) {
      const item=box(group,x,top-h/2,z,w,h,d,color,true);
      if(color===oak)finish(item,"oak");
      const c=solid(name,x,z,w,d,top-h,top,"wood",land);
      c.grippable=true;
      return c;
    }
    function approach(c,side,along,kind="ladder",base=0) {
      const route=climb(group,c,side,base,kind,c.name,along);
      route.interior=true;
    }
    doorwayTrim(model,room,plan.accent);
    dress({...model,plan,slab,solid,approach,room,home,world,
      light:(x,y,z,w,h,d)=>box(group,x,y,z,w,h,d,0xffd382),
      painted:(x,y,z,w,h,d,style)=>finish(box(group,x,y,z,w,h,d,white),style)});
    const mesh=model.mesh(room);
    mesh.name="kingdom-interior-"+room;
    place(group,mesh,0,0,0,false);
  }
}
const sides=[-1,1];
// Fretwork stays on each room's own side of the doorway. The lintel faces
// the arriving player. No decorative post enters the opening or its funnel.
function doorwayTrim({at,block},room,accent) {
  const region=ROOM_LAYOUT_BY_ID.get(room);
  if (!region) return;
  for(const door of DOORWAY_CORRIDORS){
    if(!door.rooms.includes(room)||door.rooms.includes("backyard")||door.id==="main-shortcut")continue;
    const xAxis=door.travelAxis==="x";
    const dir=Math.sign(xAxis?(region.minX+region.maxX)*.5-door.x:(region.minZ+region.maxZ)*.5-door.z);
    const outer=door.width/2+.049;
    // The old study and laundry shells have slightly different centrelines.
    const edge=door.id==="laundry-door"?10.48:door.id==="study-door"?-6.38:
      xAxis?(dir===1?region.minX:region.maxX):(dir===1?region.minZ:region.maxZ);
    const face=edge+dir*.137;
    at(xAxis?face:door.x,xAxis?door.z:face,xAxis?dir*Math.PI/2:dir===1?0:Math.PI);
    for(const s of sides){
      const x=s*outer;
      block(x,1.094,0,.093,2.188,.044,walnut,grain);
      block(x,1.084,.026,.046,2.168,.024,oak,grain);
      block(x,1.117,.041,.012,2.15,.006,gold);
      for (const y of [.097,2.093]) {
        block(x,y,.018,.124,.158,.065,accent,panel);
        block(x,y+.071,.026,.142,.023,.064,gold);
      }
    }
    block(0,2.236,0,door.width+.232,.144,.084,oak,grain);
    block(0,2.309,.013,door.width+.268,.028,.096,gold);
    block(0,2.234,.048,.395,.136,.025,accent,gilt);
  }
}
function ring(rod,x,y,z,radius,width,color,n=14) {
  const point=a=>[x+radius*Math.cos(a),y+radius*Math.sin(a),z];
  for(let i=0;i<n;i++)rod(point(i*Math.PI*2/n),point((i+1)*Math.PI*2/n),width,color,5);
}
function bottle(turn,x,y,z,r,h,color) {
  turn(x,z,[[y,r*.86,soot],[y+h*.08,r,color],[y+h*.34,r,color],
    [y+h*.35,r*1.01,ivory],[y+h*.62,r*1.01,ivory],[y+h*.64,r,color],
    [y+h*.69,r,color],[y+h*.79,r*.44,color],[y+h*.94,r*.44,oak],
    [y+h*.97,r*.5,gold],[y+h,0,gold]],8);
}
function plaque(block,x,y,z,w,h,tile=print) {
  block(x,y,z,w,h,.024,walnut,grain);
  block(x,y,z+.016,w-.032,h-.032,.016,gold);
  block(x,y,z+.026,w-.052,h-.052,.01,white,[0,tile,0]);
}
function platter(turn,x,y,z,r) {
  turn(x,z,[[y,r*.62,teal],[y+.018,r,ivory],[y+.024,r,gold],[y+.028,r*.92,ivory],
    [y+.014,r*.74,ivory],[y+.013,0,ivory]],12);
}
function lantern({at,block,light},x,y,z) {
  at(x,z);
  light(x,y,z,.089,.12,.089);
  for (const s of sides) {
    block(0,y+.069*s,0,.13,.021,.13,walnut);
    for(const t of sides)block(.047*s,y,.047*t,.009,.128,.009,gold);
  }
  block(0,y+.09,0,.049,.025,.049,gold);
}

// Two open-ended ducts run inside a double skin of panelling. They meet
// over the living-room arch and leave its full approach clear underneath.
function conduit({at,block,slab,approach,room,light}) {
  const s=room==="living"?-1:1, x=s*.35;
  const c=slab("Inside the wall",x,-1.44,.50,2.44,1.42,.06,walnut);
  approach(c,"north",x,"cord");
  slab("Wall cap",x,-1.42,.5,2.48,1.80,.045,oak);
  for(const [a,b] of [[-2.66,-2.05],[-1.74,-1.13],[-.93,-.38]]) {
    slab("Slotted panelling",s*.58,(a+b)/2,.052,b-a,1.77,.35,walnut);
  }
  at(x,-1.43);
  for(let i=-3;i<=3;i++) {
    block(-s*.204,1.47,.33*i,.036,.105,.063,oak);
    block(-s*.206,1.65,.33*i,.036,.09,.063,oak);
    block(s*.244,1.42,.33*i,.024,.027,.071,gold);
  }
  block(-s*.196,1.564,0,.042,.055,2.43,brick);
  block(-s*.195,1.69,0,.031,.034,2.43,blue);
  light(x,1.73,-1.85,.06,.034,.067);
  slab("Lintel walk",s*.30,0,.6,.44,1.42,.063,walnut);
}

function living(p) {
  const {at,block,rod,turn,world,approach,light,solid}=p;
  conduit(p);
  const chair=world.colliders.find(c=>c.name==="reading-chair-base");
  if(chair)approach({...chair,name:"Reading chair"},"east",1.18,"fabric");
  // An inset hearth, ash, brick bond and fluted mantel on the west wall.
  at(-10.342,3.62,Math.PI/2);
  block(0,.65,0,2.09,1.30,.047,walnut,grain);
  block(0,.45,.045,1.39,.88,.017,soot);
  for (const s of sides) {
    for(let i=0;i<10;i++)block(s*(.837+i%2*.041),.054+i*.106,.051,.31,.096,.06,i%2?brick:0x904232);
    for(let j=0;j<3;j++)rod([s*.6,.08,.078+j*.016],[s*.6,.73,.078+j*.016],.017,gold);
  }
  for (let i=-4;i<=4;i++) {
    block(i*.22,.95,.07,.203,.17,.065,brick,grain);
    const h=.19+.23*Math.sin(i+1)**2;
    turn(.115*i,.104,[[.061,.079,0x7c3023],[.125,.076,0xff8326],[h,.035,0xffba46],[h+.04,0,gold]],5);
    light(-10.24,.13,3.62+i*.12,.05,.09,.08);
  }
  block(0,1.112,.09,2.12,.09,.22,oak,gilt);
  block(0,1.19,.086,2.19,.066,.27,walnut,grain);
  for(let i=-1;i<=1;i++)plaque(block,i*.48,1.513,.043,.36,.57);
  // The mouse can cross the desk, stepping around the little porcelain cup.
  at(-3.2,-.30);
  platter(turn,.58,.541,-.16,.123);
  turn(.58,-.16,[[.554,.047,ivory],[.662,.077,ivory],[.668,.079,gold],[.665,.066,ivory],[.654,0,walnut]],10);
  ring(rod,.663,.61,-.16,.031,.007,ivory,8);
  solid("Porcelain cup",-2.62,-.46,.14,.14,.54,.667);
  // Embroidered cushions at the opposite end from the ruler bridge.
  at(-3.72,3.64);
  for (const side of sides)block(side*1.01,.619,0,.37,.32,.146,white,knit,.065);
  at(-3.35,-4.37);
  for(const s of sides)block(0,1.18+s*.562,0,2.22,.043,.18,walnut,grain);
  block(.83,.642,.09,.071,.023,.013,brick);
  for(const s of sides)for(let i=0;i<4;i++) {
    at(-1.95+s*(1.021+i*.076),6.155);
    block(0,1.718,i%2*.02,.092,1.81,.06,i%2?brick:0x792639,grain,.019);
    block(0,1.31,i%2*.02,.093,.061,.07,gold);
  }
}

function kitchen(p) {
  const {at,block,rod,turn,approach,home,solid}=p;
  conduit(p);
  const counter=home.raised.find(c=>c.name==="east-counter");
  if(counter)approach({...counter,name:"Tea counter"},"east",-.84,"fabric");
  at(6.68,.68,-Math.PI/2);
  // Tiled sink splashback, brass mixer and handles. The edge remains a runway.
  block(0,1.386,-.51,2.16,.80,.042,0xaddfce,panel);
  block(0,.988,0,.91,.012,.62,ivory);
  block(0,.997,0,.83,.009,.56,0x518384);
  for(const s of sides){
    turn(.21*s,-.353,[[.985,.064,teal],[1.074,.042,gold],[1.115,0,ivory]]);
    block(s*.21,1.102,-.353,.162,.031,.038,s===1?brick:blue);
  }
  rod([0,.99,-.35],[0,1.36,-.35],.027,gold);
  rod([0,1.35,-.35],[0,1.35,-.064],.027,gold);
  rod([0,1.35,-.064],[0,1.284,-.064],.028,gold);
  for(let i=0;i<4;i++)bottle(turn,.78+i*.17,.985,-.23,.072,.19+.045*(i%2),[blue,teal,brick,walnut][i]);
  solid("Splashback",7.19,.68,.047,2.16,.985,1.786);
  solid("Spice jars",6.91,1.71,.14,.65,.985,1.192);
  at(2.26,-4.50);
  for(let i=-2;i<=2;i++){
    const x=i*.68;
    block(x,1.968,0,.655,.81,.45,teal,panel);
    block(x,1.685,.236,.13,.036,.038,gold);
    block(x,2.389,0,.69,.048,.48,oak,grain);
  }
  block(0,1.493,.14,2.54,.031,.031,gold);
  for(let i=-3;i<=3;i++){
    const x=i*.348;
    ring(rod,x,1.471,.14,.038,.009,gold,7);
    block(x,1.372,.14,.027,.16,.024,walnut);
    ring(rod,x,1.21,.14,.112,.026,i%2?oak:soot,10);
    block(x,1.21,.147,.169,.169,.026,i%2?0xcd8650:0x535960,0,.012);
  }
  solid("Kitchen cupboards",2.26,-4.5,3.45,.46,1.55,2.415);
  at(4.47,.81);
  block(0,.918,0,.47,.014,.32,oak,gilt);
  for(let i=-2;i<=2;i++)block(.047*i,.952,0,.044,.058,.163,ivory,grain,.02);
}

function hallway({at,block,slab,approach,painted,rod,light}) {
  const clock=slab("Clock case",1.49,-7.12,.81,1.05,1.41,.083);
  approach(clock,"north",1.29,"cord");
  at(1.75,-7.1,-Math.PI/2);
  block(0,.41,0,.728,.74,.195,walnut,panel);
  block(0,1.02,0,.81,.64,.22,walnut,panel);
  block(0,1.035,.114,.55,.548,.022,soot);
  rod([0,1.307,.135],[.108,.897,.135],.014,gold);
  ring(rod,.111,.906,.143,.056,.024,gold);
  block(0,1.989,0,.819,1.065,.203,walnut,grain);
  painted(1.628,2.01,-7.1,.046,.76,.76,"clock");
  light(1.55,2.473,-7.1,.086,.04,.31);
  for(let i=0;i<4;i++){
    at(-1.99+i*.73,-11.63);
    plaque(block,0,1.6+(i%2)*.18,0,.52,.63,i===3?gilt:print);
  }
  at(-1.1,-9.1);
  block(0,.019,0,2.51,.004,.70,white,knit);
  for(let i=0;i<18;i++)for(const s of sides)block(s*1.29,.018,(i-8.5)*.037,.103,.004,.016,ivory);
}

function laundry(p) {
  const {at,block,rod,turn,world,slab,approach,solid,light}=p;
  for(const [i,x] of [12.4,13.72].entries()) {
    const appliance=world.colliders.find(c=>c.name==="laundry-machine-"+i);
    if(i&&appliance)approach({...appliance,name:"Spin cycle"},"south",x,"fabric");
    at(x,3.026);
    block(0,.631,0,.991,1.208,.042,0xd2e3dc,panel,.018);
    block(0,.555,.024,.55,.55,.028,0x285267,0,.013);
    ring(rod,0,.555,.05,.305,.066,0x8bb0bb);
    ring(rod,0,.555,.071,.283,.041,ivory);
    block(0,1.07,.021,.844,.155,.048,teal);
    for (let j=0;j<3;j++)block(-.18+j*.075,1.059,.056,.048,.044,.023,j===1?brick:gold);
    ring(rod,.29,1.07,.05,.044,.023,ivory,9);
  }
  for(const x of [11.11,13.76]) {
    at(x,2.036);
    for(let i=-1;i<=1;i++){
      ring(rod,.153*i,1.592,0,.049,.008,walnut,8);
      block(.153*i,1.467,.004,.103,.032,.014,teal);
      block(.153*i,1.402,.004,.071,.015,.014,walnut);
    }
  }
  // A scissor-cut scrap of embroidered cotton is the way up from the north.
  const room=slab("Sewing room",12.73,5.21,4.1,1.84,1.82,.1);
  approach(room,"north",12.26,"fabric");
  approach(room,"north",14.11,"cord");
  at(12.73,5.21);
  block(0,1.825,0,3.85,.009,1.62,white,knit);
  for(const s of sides) {
    block(s*1.975,2.373,0,.15,1.1,1.82,teal,panel);
    block(.17,2.373,s*.56,.075,1.1,.065,oak,grain);
    block(s*1.75,1.746,0,.066,.079,1.82,walnut,grain);
    solid("Sewing room side",12.73+s*1.975,5.21,.15,1.82,1.82,2.923);
    solid("Needle rack",12.90,5.21+s*.56,.075,.065,1.82,2.923);
  }
  block(.17,2.53,0,.074,.35,1.18,oak,panel);
  // Winding spindles and a cast iron sewing machine with a spoked flywheel.
  at(13.81,5.82);
  block(0,1.87,0,1.18,.09,.39,walnut,gilt,.026);
  block(.18,2.056,0,.176,.35,.17,soot,grain,.052);
  block(-.056,2.235,0,.62,.142,.15,soot,grain,.061);
  block(-.085,2.238,-.075,.47,.026,.009,gold);
  block(-.314,2.144,0,.106,.19,.14,soot,0,.032);
  rod([-.314,2.087,0],[-.314,1.925,0],.006,ivory);
  rod([-.314,1.925,0],[-.389,1.925,0],.009,gold);
  ring(rod,.314,2.17,-.013,.129,.019,gold);
  for(let i=0;i<6;i++)rod([.314,2.17,-.013],[.314+Math.sin(i*1.047)*.131,2.17+Math.cos(i*1.047)*.131,-.013],.007,oak);
  solid("Flywheel",13.81,5.82,1.18,.39,1.82,1.915);
  solid("Sewing machine",13.81,5.82,.82,.17,1.915,2.31);
  at(11.79,5.85,Math.PI);
  for(let i=0;i<8;i++) {
    const x=(i-3.5)*.174, c=[teal,lilac,brick,blue,gold,sage,ivory,walnut][i];
    turn(x,0,[[1.83,.079,oak],[1.868,.085,gold],[1.876,.069,c],
      [2.014,.07,c],[2.026,.085,oak],[2.043,.082,gold],[2.045,0,oak]]);
    block(x,2.492,0,.134,.513,.101,c,quilt,.032);
  }
  block(0,2.19,0,1.57,.078,.25,oak,grain);
  solid("Spool rack",11.79,5.85,1.56,.25,1.82,2.77);
  light(12.73,2.56,5.3,.07,.12,.11);
}

function pantry({at,block,turn,slab,approach,solid}) {
  const shelf=slab("Honey shelf",3.14,-7.03,1.42,.91,1.12);
  approach(shelf,"east",-7.01,"cord");
  at(3.14,-6.8,Math.PI);
  for(let i=0;i<5;i++) {
    const x=(i-2)*.242;
    bottle(turn,x,1.12,0,.098,i%2?.26:.33,[brick,teal,lilac,oak,brick][i]);
    block(x,.66,.007,.194,.43,.202,white,[0,tin+i%4,0]);
  }
  block(0,.426,0,1.415,.068,.404,walnut,grain);
  solid("Preserves",3.14,-6.80,1.27,.216,1.12,1.44);
  for(const s of sides)block(s*.667,.671,0,.041,.768,.38,oak,grain);
  at(4.36,-10.963);
  for(let i=0;i<5;i++)for(let j=0;j<3;j++){
    const x=(i-2)*.249, y=.507+j*.394;
    block(x,y,0,.23,.358,.032,white,[0,tin+(i+3*j)%4,0]);
    block(x,y+.179,.009,.165,.017,.033,gold);
  }
}

function dining(p) {
  const {at,block,rod,turn,solid,light}=p;
  at(2.08,8.75);
  block(0,.784,0,1.38,.007,2.12,0xe4bc87,gilt);
  block(0,.791,0,.37,.005,2.12,white,knit);
  for(const s of sides) {
    block(0,.65,1.065*s,.37,.28,.009,white,knit);
    for(const t of sides) {
      const x=s*.41,z=.526*t;
      platter(turn,x,.796,z,.179);
      turn(x,z,[[.81,.107,ivory],[.823,.129,teal],[.839,.131,gold],[.841,0,ivory]],10);
      block(x,.805,z+.22,.246,.011,.024,0xbfbdb8);
      for(let j=-1;j<=1;j++)block(x+s*.125,.805,z+.22+j*.021,.082,.011,.009,ivory);
    }
  }
  for(let i=-1;i<=1;i++) {
    const y=i?1.081:1.162;
    turn(0,i*.22,[[.795,.082,walnut],[.817,.071,gold],[.837,.024,walnut],
      [.932,.018,gold],[.937,.045,gold],[.957,.029,ivory],[y,.032,ivory],[y+.003,0,gold]]);
    light(2.08,y+.027,8.75+i*.22,.023,.064,.023);
  }
  solid("Dining candles",2.08,8.75,.15,.59,.78,1.15);
  at(5.98,9.4,-Math.PI/2);
  for(const s of sides) {
    plaque(block,s*.366,.756,.364,.696,.414,panel);
    rod([s*.125,.74,.41],[s*.125,.869,.41],.018,gold);
  }
  for(let i=0;i<3;i++)bottle(turn,.34*i-.34,1.09,.01,.108,.47,teal);
}

function study({at,block,rod,turn,solid}) {
  at(-5.78,-9.45,Math.PI/2);
  for(let i=-2;i<=2;i++){
    const x=i*.242;
    block(x,1.65,-.493,.224,.458,.12,white,[grain,book+(i+2)%4,grain]);
    block(x,1.926,-.493,.235,.04,.26,gold);
  }
  block(0,1.392,-.493,1.47,.066,.26,walnut,grain);
  solid("Stationery shelf",-6.273,-9.45,.26,1.47,1.35,1.95);
  at(-5.78,-9.45,-Math.PI/2);
  block(0,.808,0,1.22,.006,.818,teal,gilt);
  block(-.29,.813,.05,.46,.004,.39,ivory);
  for(let i=0;i<7;i++)block(-.323,.816,.18-i*.044,.262+Math.sin(i)*.08,.001,.004,walnut);
  bottle(turn,-.525,.813,-.329,.083,.139,0x244159);
  rod([-.525,.929,-.329],[-.334,1.211,-.329],.008,gold);
  for(let i=0;i<10;i++) {
    const u=i*.016;
    rod([-.441+u,1.054+u*1.46,-.327],[-.485+u,1.139+u*1.18,-.326],.009,ivory);
  }
  for(let i=0;i<3;i++)block(.516,.859+i*.112,-.243,.38,.111,.29,white,[book+i,book+i,gilt]);
  solid("Letters",-5.537,-8.934,.29,.38,.805,1.141);
}

function bathroom({at,block,turn,rod,solid,slab,approach}) {
  const shelf=slab("Towel rail",-2.98,-15.53,1.44,.629,.91,.067,teal);
  approach(shelf,"south",-3.42,"fabric");
  at(-2.98,-15.809);
  block(0,1.58,0,1.3,1.12,.091,gold,gilt);
  block(0,1.579,.048,1.18,.99,.026,0x88afae,panel);
  for(const s of sides) {
    for(let i=0;i<3;i++) {
      block(s*.463,.971+i*.107,.184,.288,.102,.331,[ivory,sage,teal][i],quilt,.047);
      block(s*.463,.953+i*.107,.348,.244,.012,.011,gold);
    }
    solid("Towels",-2.98+s*.463,-15.624,.288,.331,.91,1.232);
  }
  bottle(turn,.175,.91,.122,.052,.25,lilac);
  at(-1.72,-15.74);
  for(const s of sides) {
    rod([.16*s,.76,0],[.16*s,.858,0],.027,gold);
    block(.16*s,.882,0,.118,.052,.035,s===1?blue:brick,0,.017);
  }
  rod([0,.76,0],[0,1.052,0],.041,gold);
  rod([0,1.052,0],[0,1.052,.237],.041,gold);
  rod([0,1.052,.237],[0,.961,.237],.039,gold);
}

function bedroom(p) {
  const {at,block,rod,slab,solid,approach}=p;
  const loft=slab("Walk-in wardrobe",.304,-14.845,2.77,1.88,1.86,.086);
  approach(loft,"south",.06,"fabric");
  at(.304,-14.845);
  block(0,1.865,0,2.54,.009,1.738,lilac,quilt);
  for (const s of sides) {
    block(s*1.314,2.39,0,.142,1.059,1.88,walnut,panel);
    solid("Armoire",.304+s*1.314,-14.845,.142,1.88,1.86,2.92);
    block(s*.908,2.389,.879,.728,1.06,.087,oak,panel);
    solid("Wardrobe door",.304+s*.908,-13.966,.728,.087,1.86,2.92);
    rod([s*.656,2.284,.946],[s*.656,2.5,.946],.017,gold);
  }
  rod([-1.29,2.74,-.66],[1.29,2.74,-.66],.037,gold);
  for (let i=-4;i<=4;i++) {
    const x=.263*i, c=[teal,lilac,brick,sage,blue][(i+4)%5], h=.42+.06*Math.sin(i*5);
    for(const s of sides)rod([x,2.706,-.66],[x+.111*s,2.569,-.66],.011,oak);
    block(x,2.603-h/2,-.66,.213,h,.201,c,quilt,.049);
    block(x,2.607-h,-.66,.21,.023,.201,ivory);
  }
  solid("Winter coats",.304,-15.505,2.351,.224,2.09,2.782);
  for (const s of sides) {
    block(.54*s,1.638,.807,.075,.36,.075,walnut,grain);
    block(.54*s,1.795,.804,.143,.054,.133,gold);
  }
  lantern(p,.34,2.76,-14.828);
  at(1.42,-14.38);
  // A deep featherbed brings the visible quilt up to the existing rim.
  block(0,.681,0,.889,.221,2.246,lilac,quilt,.064);
  block(0,.836,-.854,.734,.132,.452,ivory,quilt,.064);
  block(0,.788,.192,.897,.064,1.682,white,knit,.031);
}

function children({at,block,turn,rod,slab,approach,solid,light}) {
  const parapet=slab("Toy castle",-7.74,-14.94,1.93,.8,.77,.101,blue);
  approach(parapet,"south",-7.73,"ladder");
  at(-7.74,-14.94);
  block(0,.643,0,1.84,.062,.78,gold);
  block(0,.855,-.34,1.87,.169,.077,lilac,panel);
  for(let i=-4;i<=4;i++)block(i*.188,.974,-.34,.101,.105,.075,ivory);
  for(const s of sides){
    const x=.728*s;
    turn(x,0,[[.016,.26,teal],[.208,.206,blue],[.642,.205,blue],[.816,.194,teal],
      [.853,.211,gold],[1.113,.195,lilac],[1.116,.253,gold],[1.45,0,brick]],9);
    light(-7.74+x,.995,-14.74,.061,.115,.011);
    solid("Turret",-7.74+x,-14.94,.411,.416,.77,1.22);
    rod([x,1.437,0],[x,1.72,0],.012,gold);
    block(x+.093,1.634,0,.176,.111,.018,sage,gilt);
    block(x,.484,0,.39,.318,.611,blue,panel);
  }
  // A pair of flush brass rails and a timber train run across the play rug.
  at(-7.62,-12.926);
  for(let i=-11;i<=11;i++)block(i*.091,.02,0,.044,.006,.151,walnut);
  for(const s of sides)block(0,.026,s*.053,2.07,.007,.012,gold);
  for(let i=0;i<4;i++) {
    const x=-.69+.251*i;
    block(x,.088,0,.229,.071,.133,[brick,gold,teal,blue][i],gilt,.016);
    for(const s of sides)for(const t of sides) {
      const xx=x+.069*s;
      rod([xx,.063,.047*t],[xx,.063,.077*t],.032,soot,7);
      block(xx,.063,.078*t,.034,.034,.013,gold);
    }
  }
  block(.129,.178,0,.111,.101,.121,brick,panel);
  turn(.01,0,[[.12,.026,soot],[.206,.031,walnut],[.225,0,gold]]);
}

function utility({at,block,rod,turn,slab,solid,approach,light}) {
  const track=slab("Fuse box",16.32,5.6,1.43,.881,1.19,.06,0x475062);
  approach(track,"north",16.66,"ladder");
  at(16.32,5.864,Math.PI);
  block(0,1.534,.024,1.134,.673,.154,soot,panel);
  solid("Breaker panel",16.32,5.84,1.134,.154,1.19,1.882);
  for(let i=-2;i<=2;i++) {
    block(i*.202,1.534,.106,.147,.542,.021,teal);
    for(let j=-1;j<=1;j++) {
      block(i*.202,1.53+j*.152,.136,.104,.08,.063,(i+j)%3?ivory:brick);
      light(16.32+i*.202,1.59+j*.152,5.731,.037,.014,.018);
    }
    rod([i*.202,1.85,0],[i*.202,2.682,0],.024,i%2?0xb36e42:0x675d52);
  }
  at(17.45,2.71);
  for(const s of sides) {
    rod([s*.201,.217,0],[s*.201,2.37,0],.041,oak);
    for(let j=0;j<5;j++)block(s*.201,.3+.489*j,0,.11,.059,.11,gold);
    ring(rod,s*.201,1.49,.068,.14,.025,brick,10);
    for(let j=0;j<5;j++)rod([s*.201,1.49,.068],[s*.201+.14*Math.cos(j*1.257),1.49+.14*Math.sin(j*1.257),.068],.012,brick);
  }
  rod([-.24,2.37,0],[.24,2.37,0],.041,oak);
}

function mudroom({at,block,rod,turn,slab,approach,solid}) {
  const shelf=slab("Boot shelf",2.64,13.7,1.46,.589,.88);
  approach(shelf,"north",2.45,"fabric");
  at(2.64,13.842,Math.PI);
  block(0,1.251,-.111,1.391,.486,.072,teal,panel);
  for(let i=-2;i<=2;i++) {
    const x=.262*i;
    rod([x,1.26,-.11],[x,1.26,.039],.018,gold);
    rod([x,1.26,.039],[x,1.306,.039],.02,gold);
    ring(rod,x,1.164,.015,.089,.008,walnut,8);
    if(i%2) {
      block(x,1.025,.03,.144,.271,.077,brick,quilt,.031);
      block(x,1.117,.031,.152,.034,.078,ivory);
    }
  }
  solid("Peg board",2.64,13.954,1.39,.072,1.008,1.49);
  at(1.25,13.654,Math.PI);
  for(const s of sides)for(const j of [-.125,.125]) {
    const x=s*.275+j;
    block(x,.867,.04,.211,.147,.383,soot,0,.068);
    block(x,.82,.038,.211,.033,.378,walnut,grain);
    turn(x,-.041,[[.87,.101,walnut],[1.154,.079,teal],[1.19,.088,gold],[1.21,0,soot]],8);
  }
  at(3.62,13.249);
  for(let i=-3;i<=3;i++)block(i*.152,.019,0,.068,.003,.681,0x97af66,grain);
}

function stairs({at,block,rod,slab,approach,light}) {
  // The exposed stair stringer provides a series of small jumps as well as
  // a slower route up its cloth-covered east face.
  const landing=slab("Broken stair",8.123,-10.833,1.276,.874,1.23);
  approach(landing,"east",-10.556,"fabric");
  at(8.123,-10.833);
  for(let i=0;i<3;i++) {
    const z=-10.227+.353*i;
    slab("Stair tread",8.123,z,1.21,.354, .954-.278*i);
    block(-.571,.936-.278*i,.607+.353*i,.065,.953,.077,walnut,grain);
    block(0,.947-.278*i,.784+.353*i,1.234,.044,.028,gold);
  }
  rod([-.571,1.936,-.078],[-.571,.821,1.411],.043,walnut);
  block(-.571,1.593,-.038,.08,.706,.081,oak,grain);
  light(7.55,1.996,-10.877,.095,.112,.096);
  at(8.43,-11.597);
  for(let i=0;i<3;i++) {
    rod([-.317+i*.13,1.545,-.046],[i*.135,1.868,0],.013,0x39231a);
    rod([.135*i,1.868,0],[-.173+i*.14,2.106,-.043],.012,0x39231a);
  }
}

function basement(p) {
  const {at,block,rod,slab,approach,light}=p;
  // Run underneath the joists or climb above them. A gap along the aisle
  // keeps the cellar exit visible and usable by the ground path planner.
  const lid=slab("Foundation crawlspace",9.942,-15.755,1.874,1.4,.52,.11,walnut);
  approach(lid,"south",9.45,"cord");
  at(9.94,-15.755);
  const copper=0xc58047;
  for (const s of sides) {
    block(.739*s,.364,0,.092,.118,1.39,oak,grain);
    for (const t of sides) {
      block(.861*s,.221,.611*t,.116,.413,.115,oak,grain);
      block(.861*s,.054,.611*t,.154,.071,.163,0x73716a,panel);
    }
    rod([.381*s,.349,-.68],[.381*s,.349,.68],.047,copper);
    for(const z of [-.534,0,.534])block(.381*s,.349,z,.112,.113,.044,gold);
  }
  for(let i=-4;i<=4;i++){
    block(i*.203,.522,0,.195,.004,1.385,i%2?walnut:oak,grain);
    for(const s of sides)block(i*.203,.528,.618*s,.018,.009,.018,soot);
  }
  light(9.534,.29,-16.22,.065,.079,.068);
  at(11.483,-12.507,Math.PI);
  for (let i=-1;i<=1;i++) {
    const x=i*.287;
    block(x,.921,0,.251,.211,.325,i===1?teal:lilac,wicker,.022);
    block(x,1.023,0,.266,.024,.334,walnut,grain);
    block(x,.944,.164,.112,.046,.023,ivory);
  }
}

function garage({at,block,rod,slab,solid,approach,light}) {
  const bench=slab("Tool bench",23.796,5.55,.87,1.562,1.07,.083);
  approach(bench,"west",5.32,"ladder");
  at(24.206,5.55,-Math.PI/2);
  block(0,1.671,0,1.49,1.128,.109,0x3a5258,panel);
  solid("Hardware rack",24.206,5.55,.12,1.496,1.099,2.236);
  for(const s of sides) {
    rod([s*.67,.61,0],[s*.67,1,.731],.038,walnut);
    block(s*.67,.825,.041,.09,.477,.102,walnut,grain);
  }
  for(let i=-2;i<=2;i++) {
    const x=i*.244;
    ring(rod,x,1.911,.092,.058,.016,0xbebeb7,9);
    block(x,1.65,.092,.048,.432,.055,0xcdc8ac);
    block(x,1.424,.092,.09,.26,.066,i%2?brick:teal,grain,.016);
    block(x,1.55,.092,.091,.032,.067,gold);
  }
  light(23.99,2.267,5.55,.155,.055,1.23);
  // A chain guard, wheel spokes and swept handlebars visible from the aisle.
  at(21.71,7.48,Math.PI);
  for(const s of sides) {
    const x=s*.655;
    ring(rod,x,.377,0,.345,.038,soot,16);
    ring(rod,x,.377,0,.304,.011,ivory,16);
    for(let i=0;i<9;i++)rod([x,.377,0],[x+.313*Math.sin(i*.698),.377+.313*Math.cos(i*.698),0],.006,0xbbb7a3,4);
  }
  const back=[-.655,.377,0],front=[.655,.377,0],seat=[-.242,.832,0],head=[.465,.867,0],pedal=[-.085,.35,0];
  for(const [a,b] of [[back,seat],[back,pedal],[seat,pedal],[seat,head],[front,head],[head,pedal]])rod(a,b,.027,brick);
  rod(seat,[-.276,.96,0],.029,ivory);
  block(-.276,.957,0,.23,.066,.177,walnut,0,.027);
  rod(head,[.434,1.021,0],.02,gold);
  rod([.434,1.021,-.31],[.434,1.021,.31],.026,soot);
  ring(rod,-.085,.35,.038,.116,.023,gold);
}

function attic(p) {
  const {at,block,slab,approach,solid,plan,light}=p;
  const walk=slab("Dollhouse balcony",-5.8,5.931,3.52,.664,4.08);
  approach(walk,"north",-5.35,"ladder",deck);
  approach(walk,"north",-6.82,"cord",deck);
  at(-5.8,6.113,Math.PI);
  block(0,4.626,0,3.37,1.079,.078,plan.accent,panel);
  solid("Dollhouse facade",-5.8,6.113,3.37,.087,4.08,5.17);
  for(let i=-2;i<=2;i++) {
    const x=i*.61;
    if(i===0) {
      block(0,4.436,.069,.412,.712,.075,teal,gilt);
      block(.137,4.405,.137,.035,.035,.047,gold);
    } else {
      block(x,4.626,.059,.362,.49,.075,walnut,grain);
      light(-5.8-x,4.625,6.014,.32,.426,.014);
      block(x,4.626,.113,.018,.453,.014,walnut);
      block(x,4.626,.113,.341,.018,.014,walnut);
    }
    block(x,5.166,.042,.605,.168,.374,white,knit);
    block(x,5.273,.042,.612,.049,.402,gold);
    block(x,3.557,.042,.554,1.0,.226,oak,panel);
  }
}

const interiors={living,kitchen,hallway,laundry,pantry,dining,study,bathroom,bedroom,children,utility,mudroom,"basement-access":stairs,basement,garage,attic};
