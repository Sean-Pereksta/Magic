// The original named boxes stay in the sight, movement and climbing indexes.
// Their visible replacements share one small painted atlas and one indexed
// mesh per room, plus a contact-shadow pass. Nothing here runs on animation frames or night changes.
import { registerRoomRenderGroup } from "./hearthmouse-performance-manager.mjs";

const installed = new WeakSet();
const WHITE = 0xffffff, GOLD = 0xffcb74, OAK = 0xc38152, WALNUT = 0x8c5035, ESPRESSO = 0x492b26;
const VELVET = 0x50a49f, MOSS = 0x276062, CREAM = 0xffe8bd, CHERRY = 0xd35842;
const GRAIN = 1, TUFT = 2, INLAY = 3, PANEL = 4, WICKER = 5, KNIT = 6, POSTCARD = 7, SPINE = 8, TIN = 12;

function paintAtlas(sample) {
  if (!sample?.isCanvasTexture || typeof document === "undefined") return null;
  const sheet = document.createElement("canvas");
  sheet.width = sheet.height = 512;
  const g = sheet.getContext("2d");
  if (!g?.createRadialGradient) return null;
  const rect = (c, x=0, y=0, w=128, h=128) => { g.fillStyle = c; g.fillRect(x,y,w,h); };
  const line = (c, w, ...points) => {
    g.beginPath();
    for (let i=0; i<points.length; i+=2) g.lineTo(points[i], points[i+1]);
    g.strokeStyle = c; g.lineWidth = w; g.stroke();
  };
  const star = (x,y,r,c) => {
    g.beginPath();
    for (let i=0;i<16;i++) {
      const a=i*Math.PI/8, d=i%2 ? r*.34 : r;
      g.lineTo(x+d*Math.cos(a),y+d*Math.sin(a));
    }
    g.fillStyle=c; g.fill();
  };
  const tile = (n, paint) => {
    g.save(); g.translate(n%4*128, Math.floor(n/4)*128);
    g.beginPath(); g.rect(0,0,128,128); g.clip();
    rect("#fff"); paint(); g.restore();
  };
  const grain = () => {
    for (let i=0;i<40;i++) {
      const y=i*3.2;
      g.beginPath(); g.moveTo(0,y);
      g.bezierCurveTo(43,y+Math.sin(i*.7)*4,64,y+Math.cos(i*.52)*5,128,y);
      g.strokeStyle=i%2 ? "#73382136" : "#49251121"; g.lineWidth=i%3+1; g.stroke();
    }
  };
  tile(0,()=>{});
  tile(GRAIN,grain);
  tile(TUFT,()=>{
    rect("#e8eeef");
    for (let i=-128; i<=128; i+=48) {
      line("#18303852",2,i,0,i+128,128);
      line("#18303852",2,i,128,i+128,0);
    }
    for (let y=16; y<128; y+=24) for(let x=8+(y%48===16?24:0); x<128; x+=48) {
      const shade=g.createRadialGradient(x,y,0,x,y,18);
      shade.addColorStop(0,"#0f1616ae"); shade.addColorStop(1,"#45565200");
      rect(shade,x-18,y-18,36,36);
      rect("#ece2ca",x-1.5,y-1.5,3,3);
    }
  });
  tile(INLAY,()=>{
    grain();
    for (const i of [10,14]) {
      g.strokeStyle="#ffe3a6"; g.lineWidth=1.5; g.strokeRect(i,i,128-2*i,128-2*i);
    }
    for (const x of [14,114]) for(const y of [14,114]) star(x,y,7,"#ffedbd");
    star(64,64,26,"#9d6339"); star(64,64,22,"#ffdf9f"); star(64,64,12,"#ba744b");
  });
  tile(PANEL,()=>{
    rect("#edf6f0"); grain();
    rect("#62787a",14,14,100,100); rect("#fff4dc",17,17,95,95); rect("#8ea6a3",19,19,90,90);
    rect("#dae5df",23,23,86,86);
    line("#ffffff",3,26,101,102,101,102,26);
  });
  tile(WICKER,()=>{
    rect("#8e5e45");
    for(let i=0;i<16;i++) for(let j=0;j<8;j++) {
      const x=16*j+(i%2)*8;
      rect(i%2?"#eed5aa":"#fff0c9",x,8*i,14,6);
      rect("#ce9368",x,8*i+4,14,2);
    }
  });
  tile(KNIT,()=>{
    rect("#b94731");
    for (const i of [12,25,103,116]) rect("#fff1c3",0,i,128,4);
    for(const x of [12,64,116]) star(x,64,28,"#ffdc97");
    for(let x=0;x<128;x+=4) rect("#ffffff32",x,0,1,128);
  });
  tile(POSTCARD,()=>{
    rect("#fff2c9"); rect("#468498",12,12,104,91); rect("#f49d64",12,62,104,41);
    star(82,40,20,"#ffe492");
    line("#245556",17,15,85,41,57,72,85,91,75,113,93);
    rect("#285053",12,92,104,11); rect("#ac7153",33,109,62,2);
  });
  for(const [i,c] of ["#a6403a","#286970","#7e5471","#8e6b32"].entries()){
    tile(SPINE+i,()=>{
      rect(c);
      for (const y of [13,19,104,111]) rect("#fdd991",0,y,128,2);
      star(64,64,22,"#edc58a"); rect("#fef2c1",22,30,84,4);
    });
    tile(TIN+i,()=>{
      rect(c); rect("#ffe7b8",0,11,128,105); rect(c,0,17,128,93);
      for (const x of [14,114]) star(x,64,9,"#ffd68d");
      star(64,64,38,"#ffdc94"); star(64,64,24,"#fff8d2");
    });
  }
  const texture = new sample.constructor(sheet);
  texture.colorSpace = sample.colorSpace;
  return texture;
}

// Build directly into the final buffers. A bevel uses a 4x4 vertex grid on
// each face, projected onto the rounded edges with matching smooth normals.
export function furnitureBuilder(I, material) {
  const positions=[], normals=[], colors=[], uv=[], indices=[];
  const tint = material.color.clone();
  let ox=0, oz=0, sin=0, cos=1;
  function at(x,z,yaw=0) {
    ox=x; oz=z; sin=Math.sin(yaw); cos=Math.cos(yaw);
  }
  function vertex(x,y,z,nx,ny,nz,tile,u,v,shade) {
    positions.push(ox+cos*x+sin*z,y,oz-sin*x+cos*z);
    normals.push(cos*nx+sin*nz,ny,-sin*nx+cos*nz);
    colors.push(tint.r*shade,tint.g*shade,tint.b*shade);
    uv.push(((tile%4)*128+5+118*u)/512,1-(Math.floor(tile/4)*128+123-118*v)/512);
  }
  function quad(i,n) { indices.push(i,i+1,i+n, i+1,i+n+1,i+n); }
  // Texture may be a tile index or [sides, front and back, horizontal faces].
  function block(x,y,z,w,h,d,color,tile=0,r=0) {
    const half=[w/2,h/2,d/2], p=[0,0,0], normal=[0,0,0];
    r=Math.min(r,...half)*.98;
    const size=r ? 4 : 2;
    tint.setHex(color);
    const coord=(i,a)=>i===0 ? -a : i===size-1 ? a : i===1 ? r-a : a-r;
    for(let axis=0;axis<3;axis++) for(const sign of [-1,1]) {
      const u=axis===0 ? 2 : 0;
      const v=axis===1 ? 2 : 1;
      const id=Array.isArray(tile) ? tile[axis===1?2:axis===2?1:0] : tile;
      for(let j=0;j<size;j++) for(let i=0;i<size;i++) {
        const a=coord(i,half[u]), b=coord(j,half[v]);
        p[axis]=sign*half[axis];
        p[u]=a*sign*(axis===2?1:-1);
        p[v]=b;
        normal[axis]=sign;
        normal[u]=(i===0 || i===size-1) && r ? Math.sign(p[u]) : 0;
        normal[v]=(j===0 || j===size-1) && r ? Math.sign(p[v]) : 0;
        const inv=1/Math.sqrt(1+normal[u]**2+normal[v]**2);
        const inset=r*(1-inv);
        const shade=1+.22*p[1]/half[1];
        vertex(x+p[0]-inset*normal[0], y+p[1]-inset*normal[1], z+p[2]-inset*normal[2],
          normal[0]*inv,normal[1]*inv,normal[2]*inv,id,.5+a/(2*half[u]),.5+b/(2*half[v]),shade);
        if(i && j) quad(positions.length/3-size-2,size);
      }
    }
  }
  // Turned timber legs and metal lids. Rows are [height, radius, colour].
  function turn(x,z,rows,n=8) {
    for(let j=0;j<rows.length;j++) {
      const [y,r,c]=rows[j];
      const prev=rows[Math.max(0,j-1)], next=rows[Math.min(rows.length-1,j+1)];
      const slope=(prev[1]-next[1])/(next[0]-prev[0]), inv=1/Math.hypot(1,slope);
      tint.setHex(c);
      for(let i=0;i<=n;i++) {
        const a=i*2*Math.PI/n, dx=Math.sin(a), dz=Math.cos(a);
        vertex(x+r*dx,y,z+r*dz,dx*inv,slope*inv,dz*inv,0,.5,.5,1);
        if (j && i) {
          const first=positions.length/3-n-3;
          if (r===0) indices.push(first,first+1,first+n+1);
          else quad(first,n+1);
        }
      }
    }
  }
  function mesh(room) {
    const item=makeMesh(I, material, "heirloom-furniture-"+room, indices, [
      ["position",positions,3], ["normal",normals,3], ["color",colors,3], ["uv",uv,2],
    ]);
    item.receiveShadow=true;
    return item;
  }
  // Round rods for hardware, wheel spokes, handles and other curved details.
  // Emit directly into the same indexed draw as the timber and textiles.
  function rod([x,y,z],[u,v,w],radius,color,sides=6) {
    const dx=u-x,dy=v-y,dz=w-z,len=Math.hypot(dx,dy,dz),flat=Math.hypot(dx,dz);
    if (!len) return;
    const ax=flat?dz/flat:1, az=flat?-dx/flat:0;
    const bx=dy*az/len, by=(dz*ax-dx*az)/len, bz=-dy*ax/len;
    tint.setHex(color);
    for (const end of [0,1]) for(let i=0;i<=sides;i++){
      const angle=i*2*Math.PI/sides, c=Math.cos(angle),s=Math.sin(angle);
      const nx=ax*c+bx*s,ny=by*s,nz=az*c+bz*s;
      vertex(x+end*dx+radius*nx,y+end*dy+radius*ny,z+end*dz+radius*nz,nx,ny,nz,0,.5,.5,1);
      if(end && i) quad(positions.length/3-sides-3,sides+1);
    }
  }
  return { at, block, turn, rod, mesh };
}

function makeMesh(I,material,name,indices,attributes) {
  const sample = new I.BoxGeometry(), Attribute=sample.attributes.position.constructor;
  const Geometry=Object.getPrototypeOf(I.BoxGeometry.prototype).constructor;
  sample.dispose();
  const buffer=new Geometry();
  for(const [key,values,size] of attributes) buffer.setAttribute(key,new Attribute(values,size));
  buffer.setIndex(indices);
  buffer.computeBoundingBox(); buffer.computeBoundingSphere();
  const item=new I.Mesh(buffer,material);
  item.name=name; item.matrixAutoUpdate=false;
  return item;
}

// A feathered contact patch per footprint, independent of the device's
// shadow-map settings. The alpha falloff lives in four-component colours.
const FEET = /^(?:sofa-base|reading-chair-base|bookcase|storage-basket-\d|window-bench-base|tv-console|coffee-table-leg|dining-table-leg|chair-leg|refrigerator|(?:north|east)-lower-cabinets|island-carcass|pantry-carcass)$/;
function contactMesh(I,world,room,material) {
  const positions=[], normals=[], colors=[], indices=[];
  for (const c of world.colliders) {
    if (!FEET.test(c.name) || (room==="living")!==(c.minX<0)) continue;
    const x=(c.minX+c.maxX)*.5, z=(c.minZ+c.maxZ)*.5;
    // Clear the 12 mm living-room rugs at these placements.
    const y=/^(?:coffee-table-leg|reading-chair-base|storage-basket-\d)$/.test(c.name) ? .0135 : .0015;
    const w=c.maxX-x, d=c.maxZ-z;
    const fade=Math.min(.27,.08+Math.min(w,d)*.39);
    const start=positions.length/3;
    for(const edge of [0,1]){
      const pad=fade*edge;
      for(const [dx,dz] of [[-1,1],[1,1],[1,-1],[-1,-1]]){
        positions.push(x+dx*(w+pad),y,z+dz*(d+pad));
        normals.push(0,1,0);
        colors.push(1,1,1,edge ? 0 : c.catOnly ? .34 : .62);
      }
    }
    indices.push(start,start+1,start+2,start,start+2,start+3);
    for(let i=0; i<4; i++){
      const a=start+i, b=start+(i+1)%4;
      indices.push(a,a+4,b,b,a+4,b+4);
    }
  }
  return makeMesh(I,material,"heirloom-contact-"+room,indices,[
    ["position",positions,3], ["normal",normals,3], ["color",colors,4],
  ]);
}

function upholstered({block}, width, depth, height, seatY, count, fabric, base) {
  // Keep the top of each cushion exactly on the existing walkable plane.
  const arm = count===1 ? .18 : .27;
  const gap = count===1 ? .09 : .21;
  const back = count===1 ? .36 : .32;
  const span=width+2*gap-2*arm;
  const front=depth/2, rear=-depth/2+.09;
  block(0,.041,0,width-.075,.082,depth-.055,ESPRESSO,GRAIN);
  block(0,.097,0,width-.025,.03,depth-.015,GOLD);
  block(0,(seatY-.04)/2,0,width,seatY-.23,depth,base,GRAIN,.048);
  block(0,seatY-.134,0,width-.018,.021,depth-.01,GOLD);
  block(0,height*.55,rear,width+.07,height*.9,back,base,GRAIN,.081);
  const cell=span/count;
  for(let i=0;i<count;i++){
    const x=cell*(i-(count-1)*.5);
    block(x,seatY-.075,.064,cell-.014,.15,depth-.132,fabric,GRAIN,.07);
    block(x,(seatY+height)*.5,rear+back*.45,cell-.008,height-seatY,.19,fabric,[GRAIN,TUFT,GRAIN],.09);
    block(x,height-.053,rear+back*.45,cell-.1,.012,.176,GOLD);
  }
  for (const s of [-1,1]) {
    const x=s*(span+arm)/2;
    block(x,.506,0,arm,.53,depth,base,[TUFT,GRAIN,GRAIN],.065);
    block(x,.756,0,arm+.016,.06,depth+.017,GOLD,0,.023);
    block(x,.787,0,arm+.028,.178,depth+.046,fabric,[GRAIN,INLAY,GRAIN],.082);
    block(x,.504,front+.004,arm*.73,.384,.021,fabric,[0,INLAY,0],.01);
  }
}

function table({block,turn},w,d,h,legX,legZ,r) {
  const y=h-.105;
  block(0,h-.049,0,w,.098,d,OAK,[GRAIN,GRAIN,INLAY],.035);
  block(0,y,0,w-.033,.024,d-.033,GOLD);
  block(0,y-.035,0,w-.066,.05,d-.066,WALNUT,GRAIN);
  for(const s of [-1,1]){
    block(0,y-.094,s*legZ,legX*2,.098,r,WALNUT,INLAY);
    block(s*legX,y-.094,0,r,.098,legZ*2,WALNUT,INLAY);
    for(const t of [-1,1]) turn(s*legX,t*legZ,[
      [0,r*.86,ESPRESSO],[.029,r,GOLD],[.062,r,OAK],[.104,r*.76,WALNUT],
      [y*.49,r*.62,OAK],[y*.59,r,GOLD],[y*.68,r*1.12,OAK],
      [y*.78,r*.84,WALNUT],[y*.87,r*1.1,GOLD],[y,r*1.1,WALNUT],
    ]);
  }
}

function livingRoom(parts) {
  const {at,block}=parts;
  at(-3.72,3.58,Math.PI);
  upholstered(parts,3.10,.82,1.405,.46,3,VELVET,MOSS);
  // The original secret passage starts inside the padded ends of the sofa.
  // Trim the outside mouths so both entrances read at mouse height.
  for (const s of [-1,1]) {
    at(-3.72+s*1.551,3.53,s*Math.PI/2);
    block(0,.097,0,.302,.194,.031,GOLD);
    block(0,.086,.009,.255,.172,.033,0x130d14);
    block(0,.182,.012,.184,.052,.025,WALNUT,[0,INLAY,0]);
  }
  at(-8.80,1.15,Math.PI/2);
  upholstered(parts,1.30,1.45,1.44,.48,1,0xda6743,0x883738);
  at(-3.20,-.30);
  table(parts,2.05,1.05,.54,.83,.37,.063);

  at(-8.55,-4.82);
  block(0,.145,0,3,.29,1.28,WALNUT,GRAIN,.038);
  block(0,.263,0,3.02,.04,1.294,GOLD);
  block(0,.356,0,2.99,.168,1.264,WHITE,KNIT,.078);
  for(let i=-1;i<=1;i++){
    at(-8.55+i*.8,-3.85,i*.08);
    block(0,.225,0,.61,.45,.61,i ? OAK : CREAM,WICKER,.048);
    block(0,.439,0,.627,.078,.627,0x9f5436,GRAIN,.033);
    block(0,.45,.316,.255,.088,.023,GOLD);
    block(0,.451,.33,.191,.057,.016,ESPRESSO);
  }
  // Gilt volumes sit fully on their shelves, with staggered spine heights.
  at(-6.72,-2.25,Math.PI/2);
  block(0,1.05,-.08,2.55,2.10,.68,WALNUT,[PANEL,GRAIN,GRAIN]);
  block(0,1.91,.25,2.43,.38,.15,ESPRESSO);
  for(const s of [-1,1]){
    block(s*1.215,1.05,.392,.14,2.1,.35,OAK,GRAIN);
    block(s*1.215,1.05,.572,.028,2.1,.016,GOLD);
  }
  for(let row=0;row<4;row++){
    const y=.115+row*.49;
    block(0,y-.04,.414,2.36,.08,.38,OAK,GRAIN);
    block(0,y-.019,.609,2.36,.014,.015,GOLD);
    for(let i=0;i<10;i++){
      const variant=(i*7+row*3+Math.floor(i/3))%4, h=.323+variant*.024;
      block((i-4.5)*.226,y+h*.5,.413+.008*variant,.214,h,.292,WHITE,[GRAIN,SPINE+variant,GRAIN]);
    }
  }
  for(const y of [.038,2.062]) block(0,y,.125,2.61,.076,1.036,OAK,GRAIN,.03);
  at(-3.35,-4.18);
  block(0,.34,0,2.75,.68,.7,WALNUT,GRAIN,.05);
  block(0,.11,0,2.76,.024,.712,GOLD);
  block(0,.65,0,2.765,.06,.715,OAK,GRAIN);
  for(const x of [-.88,0,.88]){
    block(x,.365,.345,.849,.45,.033,OAK,[0,PANEL,0]);
    block(x,.425,.38,.209,.042,.034,GOLD);
  }
}

function diningChair({at,block,turn},x,z,yaw) {
  at(x,z,yaw);
  for(const side of [-1,1]){
    for(const end of [-1,1]){
      turn(side*.23,end*.23,[
        [0,.038,ESPRESSO],[.04,.04,GOLD],[.11,.028,WALNUT],
        [.312,.035,OAK],[.353,.045,GOLD],[.408,.04,WALNUT],
      ],6);
    }
    block(side*.256,.785,-.272,.061,.721,.075,OAK,GRAIN);
  }
  block(0,.431,0,.66,.065,.66,OAK,GRAIN);
  block(0,.484,0,.665,.071,.665,VELVET,TUFT,.034);
  block(0,.801,-.272,.444,.567,.051,MOSS,[GRAIN,INLAY,GRAIN]);
  block(0,1.13,-.272,.654,.09,.094,OAK,GRAIN,.04);
  block(0,1.092,-.272,.526,.018,.099,GOLD);
}

function cupboard({block},w,d,n,base,top,body,door,counterW,counterD,overhang,reverse=false) {
  // Open kickspaces always preserve the mouse-sized route underneath.
  const h=top-base-.113, y=base+h/2;
  block(0,y,0,w,h,d,body,GRAIN);
  block(0,base+.016,0,w+.01,.032,d+.015,0xc59356);
  block(0,top-.099,0,w+.056,.035,d+.046,OAK,GRAIN);
  block(0,top-.046,overhang,counterW,.092,counterD,CREAM,GRAIN,.034);
  const cell=w/n;
  for(const s of reverse ? [-1,1] : [1]) for(let i=0;i<n;i++){
    const x=(i-(n-1)/2)*cell;
    block(x,y,s*(d/2+.011),cell-.042,h-.054,.026,door,[0,PANEL,0]);
    // Break up doors with a brass tab pull, offset from the climbing ladder.
    if (reverse && s===1 && i===1) continue;
    block(x,y+h*.213,s*(d/2+.027),.18,.051,.024,WALNUT);
    block(x,y+h*.213,s*(d/2+.042),.205,.034,.024,GOLD);
  }
}

function kitchen(parts) {
  const {at,block,turn}=parts;
  at(2.78,-2.02);
  table(parts,2.9,1.45,.86,1.18,.46,.082);
  diningChair(parts,1.10,-2.05,Math.PI/2);
  diningChair(parts,4.45,-2.05,-Math.PI/2);
  for(const x of [2,3.55]) diningChair(parts,x,-3.05,0);
  at(3.8,.75);
  cupboard(parts,2.25,1.18,3,.15,.91,0x943c27,0xe97648,2.30,1.196,0,true);
  at(3.2,-4.16);
  cupboard(parts,5.80,1.02,7,.14,.985,MOSS,VELVET,5.95,1.32,.1);
  at(6.72,.80,-Math.PI/2);
  cupboard(parts,5.90,1.10,6,.14,.985,MOSS,VELVET,6.05,1.42,.12);
  // Retro two-door icebox with a postcard and contrast gasket.
  at(6.52,3.65,-Math.PI/2);
  block(0,1.12,-.079,1.55,2.24,1.292,0xb9e2d6,GRAIN,.118);
  block(0,1.135,.55,1.515,2.122,.143,0x24443d);
  block(0,.793,.631,1.53,1.349,.19,0x9bdad1,0,.091);
  block(0,1.86,.631,1.53,.734,.19,0xb9eade,0,.091);
  block(0,.08,.586,1.447,.105,.168,MOSS);
  for (let i=-8;i<=8;i++) block(i*.077,.081,.677,.043,.06,.021,ESPRESSO);
  for(const y of [1.217,1.835]){
    for (const side of [-1,1]) block(-.565,y+.147*side,.754,.076,.076,.09,WALNUT);
    block(-.565,y,.79,.071,.39,.056,GOLD,0,.027);
  }
  block(.196,1.057,.741,.37,.344,.025,WHITE,[0,POSTCARD,0]);
  block(.196,1.217,.767,.073,.056,.038,CHERRY);
  block(.372,1.937,.74,.404,.131,.039,0x3b777a,[0,INLAY,0],.017);

  // East pantry with brass-edged shelves, preserved fruit and tea tins.
  at(9.72,-2.65,-Math.PI/2);
  block(0,1.12,-.104,5.25,2.24,.972,WALNUT,[INLAY,GRAIN,GRAIN]);
  for(const x of [-2.54,0,2.54]) block(x,1.12,.595,.144,2.24,.534,OAK,INLAY);
  for(const y of [.04,2.2]) block(0,y,.147,5.25,.08,1.47,OAK,GRAIN);
  for(let row=0;row<4;row++){
    const y=.189+.516*row;
    block(0,y-.04,.608,5.125,.08,.544,OAK,GRAIN);
    block(0,y-.018,.883,5.125,.022,.011,GOLD);
    for(const side of [-1,1]) for(let i=0;i<5;i++){
      const x=side*(.342+i*.464), k=(i+row+(side===1?2:0))%4;
      if(k<2) {
        const h=k===0 ? .398 : .302;
        block(x,y+h*.5,.636,.414,h,.406,WHITE,[GRAIN,TIN+(i+row)%4,GRAIN]);
        block(x,y+h,.636,.426,.039,.419,GOLD);
      } else {
        const glaze = k===2 ? CHERRY : MOSS;
        turn(x,.638,[[y,.136,ESPRESSO],[y+.041,.168,glaze],[y+.234,.168,glaze],
          [y+.284,.127,CREAM],[y+.323,.128,GOLD],[y+.326,0,GOLD]],7);
      }
    }
  }
}

const LIVING = /^(?:sofa-|reading-chair-|coffee-table-|window-bench-|storage-basket-|bookcase|book-\d|tv-console$)/;
const KITCHEN = /^(?:dining-table-(?:leg|top)$|chair-(?:back|leg|seat)$|island-(?:carcass|counter|panel)|(?:east|north)-(?:lower-cabinets|counter)$|cabinet-door-east-|refrigerator$|fridge-freezer-seam$|pantry-(?:carcass|shelf-|box-))/;
function originalHandle(node) {
  // The bundled kitchen builder leaves its high-poly pulls unnamed.
  if (node.name || node.geometry.type!=="CapsuleGeometry") return false;
  const {x,y,z}=node.position;
  return x===6.09 && y===.52 || x===5.75 && y===1.24 && z===3.15;
}

export function dressFurnishings(engine,I) {
  const world=engine.world, root=world.root;
  if(installed.has(root)) return;
  const material=new I.MeshStandardMaterial({
    map:paintAtlas(root.getObjectByName("living-floor-slab")?.material.map),
    vertexColors:true, roughness:.75,
  });
  const shade=new I.MeshStandardMaterial({
    color:0x381725, vertexColors:true, transparent:true, roughness:1, depthWrite:false,
  });
  function releaseAtlas(){
    material.map?.dispose();
    material.removeEventListener("dispose",releaseAtlas);
  }
  material.addEventListener("dispose",releaseAtlas);
  for(const [room,build,match] of [["living",livingRoom,LIVING],["kitchen",kitchen,KITCHEN]]) {
    const parts=furnitureBuilder(I,material);
    build(parts);
    const visual=parts.mesh(room);
    for(const node of root.children){
      if (!node.isMesh || !(match.test(node.name) || (room==="kitchen" && originalHandle(node)))) continue;
      // A menu frame can already have baked the old furniture. Invalidate
      // its visuals so the next batch rebuild also drops those old copies.
      node.userData.__hearthmouseStructureRemoved=true;
      node.visible=false;
      node.updateMatrix(); node.matrixAutoUpdate=false;
    }
    const shadows=contactMesh(I,world,room,shade);
    root.add(visual,shadows);
    registerRoomRenderGroup(world,room,visual);
    registerRoomRenderGroup(world,room,shadows);
  }
  installed.add(root);
}
