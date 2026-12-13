// The feet are the origin. AI owns position, elevation and facing (+Z).
// Dimensions below are millimetres. A single indexed skin per moving part
// keeps markings, pupils and claws out of the per-frame object graph.
const { PI, sin, cos, hypot, min, max } = Math;
const sides = [-1, 1], ink=0x17132a, ivory=0xfff2cc, glint=0xffffef;
const pigments=new Map();
function linear(x) {
  const c=(x&255)/255;
  return c<.04045 ? c/12.92 : ((c+.055)/1.055)**2.4;
}

class Skin {
  p=[]; c=[]; ix=[];
  point(x,y,z,hex,light=1) {
    if(!pigments.has(hex))pigments.set(hex,[linear(hex>>16),linear(hex>>8),linear(hex)]);
    const rgb=pigments.get(hex);
    this.p.push(x*.001,y*.001,z*.001);
    this.c.push(rgb[0]*light,rgb[1]*light,rgb[2]*light);
  }
  // Shape a closed volume from consecutive rings. The first and last
  // rows taper to poles. Keep just one triangle per segment at each cap.
  rings(n,steps,emit) {
    const base=this.p.length/3;
    for(let j=0;j<=steps;j++)for(let i=0;i<n;i++){
      const a=i*2*PI/n;
      emit(j,sin(a),cos(a),i);
      if(!j)continue;
      const p=base+n*(j-1)+i,q=base+n*(j-1)+(i+1)%n;
      if(j!==1)this.ix.push(p,p+n,q);
      if(j!==steps)this.ix.push(q,p+n,q+n);
    }
  }
  oval(color,x,y,z,w,h,d,n=9,steps=5,roll=0) {
    const s=sin(roll), c=cos(roll);
    this.rings(n,steps,(j,u,v)=>{
      const t=PI*j/steps,r=sin(t),a=u*r*w,b=v*r*h;
      this.point(x+a*c-b*s,y+a*s+b*c,z-d*cos(t),color,.93+.11*v*r);
    });
  }
  // Each row supplies a centre, half width, colour and optional second
  // radius. A reference axis keeps flattened feathers and lips oriented.
  sweep(rows,n=7,alongZ=false) {
    const last=rows.length-1;
    for(let j=0;j<=last;j++){
      const a=rows[max(0,j-1)],b=rows[min(last,j+1)];
      let x=b[0]-a[0],y=b[1]-a[1],z=b[2]-a[2];
      const length=hypot(x,y,z);
      x/=length;y/=length;z/=length;
      const r=rows[j];
      const side=alongZ?[z,0,-x]:[-y,x,0];
      const len=hypot(...side);
      const dx=side[0]/len,dy=side[1]/len,dz=side[2]/len;
      r.push([dx,dy,dz,y*dz-z*dy,z*dx-x*dz,x*dy-y*dx]);
    }
    this.rings(n,last,(j,u,v)=>{
      const row=rows[j], [x,y,z,w,c]=row,h=row.length===7?row[5]:w;
      const [a,b,d,e,f,g]=row[row.length-1];
      this.point(x+u*w*a+v*h*e,y+u*w*b+v*h*f,z+u*w*d+v*h*g,c,.91+.12*(u*b+v*f));
    });
  }
}

function workshop(I,species) {
  const root=new I.Group();
  root.name="regional-"+species;
  const sample=new I.BoxGeometry();
  const Geometry=Object.getPrototypeOf(I.BoxGeometry.prototype).constructor;
  const Attribute=sample.attributes.position.constructor;
  sample.dispose();
  const finish=()=>new I.MeshStandardMaterial({vertexColors:true,roughness:.78});
  const mat=finish(),eyes=finish(),shade=finish();
  eyes.roughness=.34;eyes.emissive.setHex(0xff792d);
  shade.transparent=true;shade.depthWrite=false;
  const geometry=new Set();
  function part(label,surface,parent=root,x=0,y=0,z=0,paint=mat) {
    const g=new Geometry();
    g.setAttribute("position",new Attribute(new Float32Array(surface.p),3));
    g.setAttribute("color",new Attribute(new Float32Array(surface.c),paint===shade?4:3));
    g.setIndex(surface.ix); g.computeVertexNormals();g.computeBoundingSphere();
    geometry.add(g);
    const mesh=new I.Mesh(g,paint);
    mesh.name=species+"-"+label;
    mesh.position.set(x*.001,y*.001,z*.001);
    parent.add(mesh);
    return mesh;
  }
  function pair(label,skin,parent,x,y,z) {
    const a=part(label+"-right",skin,parent,x,y,z);
    const b=new I.Mesh(a.geometry,a.material);
    b.name=species+"-"+label+"-left";
    b.position.copy(a.position);b.position.x*=-1;
    b.scale.x=-1;
    parent.add(b);
    return [b,a];
  }
  function contact(w,d,z){
    const s=new Skin();
    // Wing tips, a rounded head and a tail fan are visible on the floor
    // before a dive even if the bird is out of frame. One fading mesh.
    const bird=species==="owl", n=bird?32:16;
    for(let j=0;j<3;j++)for(let i=0;i<n;i++){
      const t=i*2*PI/n,r=j===0?0:j===1?(bird?.76:.53):1;
      const x=sin(t),z=cos(t);
      const depth=bird ? .47+.53*max(0,1-1.5*Math.abs(x)) : 1;
      s.point(w*r*x,0,d*r*(z*depth-(bird?.31*x*x:0)),0x190f17);
      s.c.push(j===0?.49:j===1?(bird?.4:.31):0);
      if(!j)continue;
      const p=(j-1)*n+i,q=(j-1)*n+(i+1)%n;
      if(j>1)s.ix.push(p,p+n,q);
      s.ix.push(q,p+n,q+n);
    }
    return part("contact",s,root,0,2,z,shade);
  }
  function dispose(){
    root.removeFromParent();
    if(!geometry.size)return;
    for(const g of geometry)g.dispose();
    geometry.clear();mat.dispose();eyes.dispose();shade.dispose();
  }
  return {root,part,pair,eyes,contact,dispose};
}

const ease=t=>t*t*(3-2*t);
function glance(kit,surface,parent,y,z) {
  return kit.part("eyes",surface,parent,0,y,z,kit.eyes);
}

function owl(kit){
  const {root,part,pair}=kit;
  const umber=0x633d31,brown=0xab5d32,oak=0xcd8044,gold=0xffb037,flax=0xffd799,cream=0xfff1cb;
  const breast=new Skin();
  breast.oval(umber,0,0,-26,121,139,104,12,7);
  breast.oval(cream,0,-10,12,104,134,96,13,8);
  for(const side of sides){
    for(let j=0;j<3;j++)for(let i=0;i<2;i++){
      const x=side*(19+42*i),y=-26-32*j;
      const z=12+96*Math.sqrt(1-(x/104)**2-((y+10)/134)**2);
      breast.oval(j%2?oak:brown,x,y,z,5.7,9.6,4.5,5,3,side*.47);
    }
  }
  const fan=new Skin();
  for(let i=-2;i<=2;i++){
    const x=i*21;
    fan.sweep([[x,-26,-74,0,umber],[x,-48,-132,17,brown,23],
      [x,-83,-180,13,umber,25],[x,-88,-194,12,flax,22],[x,-99,-218+5*Math.abs(i),0,umber]],7,true);
  }
  const torso=part("breast",breast,root,0,186,0);

  const tail=part("fan",fan,torso);
  const mask=new Skin();
  mask.oval(brown,0,0,0,136,114,114,14,9);
  for(const a of sides){
    // Pale heart-shaped mask within a scalloped tawny ruff.
    mask.oval(umber,a*48,0,60,84,106,58,11,7,-a*.36);
    mask.oval(cream,a*47,-2,67,78,96,59,13,7,-a*.36);
    for (let j=0; j<10; j++) {
      const angle=.42+.282*j;
      const x=a*(37+84*sin(angle)),y=98*cos(angle);
      mask.sweep([[x*.75,y*.68,91,0,ivory],[x*.92,y*.93,83,10,j%3===1?flax:ivory,8],
        [x*1.06,y,65,0,oak]],4);
    }
    mask.oval(umber,a*54,0,108,48,51,20,10,6);
    mask.sweep([[a*10,30,130,0,brown],[a*49,42,125,13,brown],
      [a*89,50,111,11,oak],[a*119,70,77,0,flax]],7);
    mask.oval(flax,a*32,88,57,8,22,14,6,4,-a*.33);
  }
  mask.sweep([[0,-71,152,0,umber],[0,-38,147,19,0xd46e22,15],
    [0,-17,130,25,gold,25],[0,6,106,0,flax]],9);
  const head=part("mask",mask,torso,0,145,2);
  const gaze=new Skin();
  for(const a of sides){
    gaze.oval(oak,a*54,0,0,41,42,19,10,5);
    gaze.oval(0x110f1d,a*53,1,10,37,39,17,12,7);
    gaze.oval(glint,a*52-10,15,24,8,8,4,7,4);
    gaze.oval(flax,a*52+10,-8,25,3,3,3,6,3);
  }
  const eyes=glance(kit,gaze,head,0,122);

  const feather=new Skin();
  feather.sweep([[0,0,-12,0,umber],[71,24,-8,57,brown,86],
    [165,47,-9,48,brown,75],[254,22,-26,29,umber,60],[306,0,-36,0,umber]],10);
  for(let j=0;j<8;j++){
    const length=441-16*j-1.8*j*j,z=38-36*j;
    // Banded primaries flare towards the wingtips.
    feather.sweep([[63,13,0,0,umber],[length*.54,32-3*j,z*.44,17,brown,35],
      [length*.71,24-6*j,z*.69,13,flax,31],[length*.76,21-6*j,z*.75,13,umber,29],
      [length*.90,4-7*j,z*.94,9,umber,25],[length,-25-7*j,z,0,ink]],6);
    // Short golden coverts over the dark flight feathers and their pale shafts.
    feather.sweep([[58,31,10,0,umber],[127,64-j*3,z*.31,14,j%3?oak:flax,24],
      [223-8*j,48-j*6,z*.62,8,j%2?brown:oak,17],[259-j*10,29-j*5,z*.68,0,flax]],5);
    feather.sweep([[111,21,0,0,umber],[length*.80,9-6*j,z*.81,2,flax,3],
      [length,-25-7*j,z,0,ivory]],3);
    if(j<5)feather.oval(flax,125+j*30,63-j*3,60-j*6,8,7,9,5,3);
  }
  const wings=pair("wing",feather,torso,86,48,0);
  const hooks=new Skin();
  for(const a of sides){
    hooks.oval(flax,a*49,53,-8,33,55,36);
    hooks.sweep([[a*45,118,-35,0,umber],[a*46,82,-18,39,ivory,41],
      [a*50,45,-11,26,flax,24],[a*50,34,-3,0,oak]],7);
    hooks.oval(gold,a*49,20,11,33,17,41);
    for(let j=-1;j<=1;j++){
      const x=a*49+j*19;
      hooks.sweep([[x,15,10,0,oak],[x,14,36,9,gold],
        [x+3*j,16,55,7,umber],[x+7*j,7,65,5,ink],[x+6*j,-2,61,0,ink]],5,true);
    }
  }
  const feet=part("talons",hooks,root);
  return (time,warn,charge,attack,move,blink,pose)=>{
    const folded=pose?.perched??0, bank=pose?.bank??0;
    const sweep=pose?.attack==="sweep", grab=pose?.attack==="grab";
    const bankOut=pose?.phase==="strike" ? ease(min(1,(pose.progress??0)*6)) : 1;
    const spread=attack*(sweep?.17+.76*bankOut:grab?.72:.17);
    const extend=min(1,attack*(pose?.locked||pose?.phase==="recover"?1.55:1));
    const beat=sin(time*6.4)*(.68+.32*move)*(1-folded)*min(1,max(0,1.35+sin(time*2)*1.35));
    torso.rotation.z=bank;
    tail.rotation.y=-.48*bank+.07*sin(time*2.6);
    tail.rotation.x=-.23*charge+.24*attack;
    torso.position.y=.186-.034*charge+.013*attack;
    torso.rotation.x=.08+.63*attack-.46*spread;
    head.rotation.y=pose?.look??.29*sin(time*1.7)*(1-warn);
    head.rotation.z=-bank*.79+.04*sin(time*4);
    head.rotation.x=.18*warn-.13*charge-.43*attack+.37*spread+(pose?.phase==="circle"?.37:0);
    eyes.scale.y=blink;
    for(let j=0;j<2;j++){
      const a=sides[j],wing=wings[j];
      wing.rotation.z=a*((.13+.52*beat)*(1-charge)*(1-attack)+charge*1.04-.41*attack-.68*folded+.61*spread);
      wing.rotation.y=a*(.25+.61*attack-.2*charge+1.1*folded-.58*spread);
    }
    // Bring the feet in front of the breast. During a low pass the tips
    // travel along the ground rather than folding up into the feathers.
    feet.position.set(0,.009*charge+.008*extend,(grab?.158:.122)*extend);
    feet.rotation.x=.061*extend;
    feet.scale.x=1+.54*extend;
  };
}

const speciesTypes={
  owl:[owl,197,172,-11],
  snake:[snake,144,238,-99],
  ferret:[ferret,133,311,-31],
  spider:[spider,156,176,-10],
};

export function makeHunter(I,species){
  if(!Object.hasOwn(speciesTypes,species))throw new RangeError("Unknown Hearthmouse hunter "+species);
  const kit=workshop(I,species);
  const [build,x,z,shift]=speciesTypes[species];
  const pose=build(kit);
  const shadow=kit.contact(x,z,shift);
  const animate=(time,phase,progress=0,speed=0,stance=null)=>{
    const u=min(1,max(0,progress));
    // A sweep follows a dive directly. Keep the talons extended, without
    // replaying the launch pose at ground level.
    const sweep=species==="owl" && phase==="strike" && stance?.attack==="sweep";
    const charge=phase==="windup"?ease(u):phase==="strike"&&!sweep?1-ease(min(1,u*5)):0;
    const attack=sweep?.65+.22*sin(u*PI):phase==="strike"?ease(min(1,u*5))*(1-.35*u):
      phase==="recover"?.65*(1-ease(min(1,2*u))):0;
    const warn=phase==="alert"?ease(u):phase==="windup"||phase==="strike"?1:0;
    const blink=warn||attack?1:min(1,.064+Math.abs((time+.6)%3.9-1.95)*14);
    kit.eyes.emissiveIntensity=.042+.083*warn+charge*(.17+.067*sin(31*time))+.15*attack;
    pose(time,warn,charge,attack,min(1,max(0,speed)),blink,stance);
  };
  animate(0,"patrol");
  return {root:kit.root,shadow,animate,dispose:kit.dispose};
}

// One continuous strip follows a short articulated spine. Only the paired
// position/normal buffers change. Angles and radial distances are shared by
// every frame, including the tight coil just before the snake springs.
function snake(kit){
  const {root,part}=kit;
  const pine=0x114649,jade=0x338967,mint=0x72c479,brass=0xe8ba44,black=0x192734,belly=0xffdb88;
  const n=10,steps=38,neck=12,strip=new Skin(),radii=new Float32Array(steps+1);
  for(let j=0;j<=steps;j++){
    const t=j/steps;
    radii[j]=j===0||j===steps?0:.036*(.73+.27*sin(t*PI*1.4))*min(1,(steps-j)/8);
  }
  const u=new Float32Array(n),v=new Float32Array(n);
  strip.rings(n,steps,(j,s,c,i)=>{
    u[i]=s;v[i]=c;
    const k=(j+Math.round(2*c))%8;
    const pigment=c<-.32?belly:k===1||k===5?brass:k===2||k===4?black:k===3?jade:c>0?mint:pine;
    strip.point(radii[j]*1000*s,radii[j]*1000*c,j*20,pigment);
  });
  const body=part("coil",strip);
  const g=body.geometry, p=g.attributes.position, normal=g.attributes.normal;
  const xs=new Float32Array(steps+1),ys=xs.slice(),zs=xs.slice();
  // Bounds enclose both the relaxed and coiled spine for room occlusion.
  g.computeBoundingBox();
  g.boundingBox.min.set(-.58,0,-.68);
  g.boundingBox.max.set(.58,.32,.19);
  g.boundingSphere.center.set(0,.11,-.22);
  g.boundingSphere.radius=.88;
  p.setUsage(35048);normal.setUsage(35048);

  const skull=new Skin();
  skull.sweep([[0,-6,-51,0,pine],[0,1,-29,55,pine,36],[0,7,-10,60,jade,41],
    [0,2,36,47,jade,30],[0,2,56,30,mint,19],[0,1,62,0,mint]],14,true);
  skull.oval(belly,0,-22,12,50,16,47,13,7);
  const gaze=new Skin();
  for(const a of sides){
    skull.sweep([[a*15,33,29,0,brass],[a*32,34,20,7,brass],[a*55,23,-15,8,pine],
      [a*40,10,-38,0,pine]],6,true);
    skull.oval(black,a*13,10,55,4,2.5,3,7,4);
    skull.sweep([[a*25,-11,38,0,ivory],[a*25,-20,47,7,ivory],[a*23,-46,50,0,ivory]],7);
    gaze.oval(black,a*43,0,0,18,19,18,10,6);
    gaze.oval(0xffad24,a*45,0,4,16,16,16,10,6);
    gaze.oval(ink,a*46,0,18,4,14,3,8,5);
    gaze.oval(glint,a*46-4,6,19,3,3,2,6,4);
  }
  const head=part("head",skull);
  const eyes=glance(kit,gaze,head,15,22);
  const jowl=new Skin();
  jowl.oval(belly,0,-4,26,43,11,44,12,6);
  jowl.oval(0xcb534a,0,2,29,38,7,41,10,4);
  const jaw=part("jaw",jowl,head,0,-24,-13);
  const pink=0xef4058,taste=new Skin();
  taste.sweep([[0,0,-3,0,pink],[0,0,8,3.5,pink],[0,0,38,2.6,pink],[0,0,43,0,pink]],5,true);
  for(const a of sides)taste.sweep([[0,0,32,0,pink],[0,0,38,2.5,pink],[a*12,4,68,0,pink]],5,true);
  const tongue=part("tongue",taste,head,0,-16,53);
  return (time,warn,charge,attack,move)=>{
    const coil=.10+.15*warn+.75*charge;
    const lift=.075+.045*warn+.085*charge-.052*attack+.005*sin(time*3);
    const reach=.058-.055*charge+.029*attack;
    for(let j=0;j<=neck;j++){
      const t=j/neck;
      xs[j]=.015*sin(time*3+t*PI)*(1-attack);
      ys[j]=.036+lift*(1-t*t*(3-2*t));
      zs[j]=reach-(.215-.117*charge)*t;
    }
    for(let j=neck+1;j<=steps;j++){
      const angle=(j-neck)*.191*coil+(.54+.38*move)*(1-coil)*sin(.37*j-4.5*time);
      xs[j]=xs[j-1]+.018*sin(angle);
      zs[j]=zs[j-1]-.018*cos(angle);
      ys[j]=.004+radii[j];
    }
    for(let j=0;j<=steps;j++){
      const a=max(0,j-1),b=min(steps,j+1);
      const dx=xs[b]-xs[a],dy=ys[b]-ys[a],dz=zs[b]-zs[a];
      const planar=Math.sqrt(dx*dx+dz*dz),len=Math.sqrt(planar*planar+dy*dy);
      const rightX=dz/planar,rightZ=-dx/planar,upX=rightZ*dy/len,upY=planar/len,upZ=-rightX*dy/len;
      for(let i=0;i<n;i++){
        const x=u[i]*rightX+v[i]*upX,y=v[i]*upY,z=u[i]*rightZ+v[i]*upZ;
        normal.setXYZ(j*n+i,x,y,z);
        p.setXYZ(j*n+i,xs[j]+x*radii[j],ys[j]+y*radii[j],zs[j]+z*radii[j]);
      }
    }
    p.needsUpdate=normal.needsUpdate=true;
    head.position.set(xs[0],ys[0],zs[0]);
    head.rotation.set(.12+.26*charge-.08*attack,.23*sin(3*time)*(1-warn),.06*sin(2*time));
    eyes.scale.y=1+.05*charge;
    jaw.rotation.x=.04+.48*charge+.44*attack;
    tongue.scale.z=.02+(1-attack)*max(0,sin(time*7))**3;
    tongue.rotation.x=.14+.16*sin(time*32);
  };
}

function ferret(kit){
  const {root,part,pair}=kit;
  const mink=0x543337,cocoa=0x392134,sable=0xa6623b,fawn=0xdba56b,white=0xffebcd,rose=0xdd8266;
  const pelt=new Skin();
  // The long stooped back and short shoulders are visible even head-on.
  pelt.sweep([[0,0,-262,0,mink],[0,4,-231,60,mink,56],[0,11,-161,84,sable,79],
    [0,13,-66,78,fawn,72],[0,2,20,72,sable,65],[0,0,96,76,sable,63],
    [0,7,139,63,mink,61],[0,13,181,0,fawn]],14,true);
  pelt.oval(white,0,-21,111,54,46,62,10,6);
  const body=part("back",pelt,root,0,120,0);
  const plume=new Skin();
  plume.sweep([[0,0,23,0,mink],[0,0,-24,31,sable],[9,5,-87,36,mink],
    [24,23,-148,36,cocoa],[35,43,-208,28,cocoa],[48,59,-247,17,white],[48,68,-271,0,white]],10,true);
  const tail=part("brush",plume,body,0,0,-226);
  const skull=new Skin(),gaze=new Skin();
  skull.oval(white,0,0,0,79,68,70,16,10);
  for(const a of sides){
    skull.oval(sable,a*61,46,-8,30,31,14,10,6);
    skull.oval(white,a*61,47,-2,25,26,12,9,5);
    skull.oval(rose,a*61,47,4,18,19,12,8,5);
    skull.oval(cocoa,a*37,8,46,43,26,23,11,6,a*.17);
    skull.oval(mink,a*63,7,18,17,23,29,8,5);
    skull.oval(white,a*19,-21,64,29,22,27,10,6);
    skull.oval(mink,a*39,33,48,20,6,9,8,4,a*.32);
    for(let j=-1;j<=1;j++){
      skull.sweep([[a*29,-23+5*j,81,0,white],[a*52,-25+8*j,91,1,white],
        [a*88,-27+14*j,99,.75,fawn],[a*125,-32+18*j,88,0,fawn]],3);
    }
    gaze.oval(0xb97939,a*36,0,0,17,17,12,10,6);
    gaze.oval(ink,a*36,1,4,14,15,12,10,6);
    gaze.oval(glint,a*36-4,7,14,4,4,2.7,7,4);
    gaze.oval(white,a*36+5,-5,14,2,2,2,6,3);
  }
  skull.oval(cocoa,0,-8,85,18,13,12,9,5);
  skull.oval(rose,0,-5,87,16,10,12,9,5);
  skull.oval(white,-5,0,96,4,2,2,6,3);
  const head=part("mask",skull,body,0,26,162);
  const eyes=glance(kit,gaze,head,11,62);
  const chin=new Skin();
  chin.oval(white,0,-7,24,30,12,30);
  chin.oval(0x9c373a,0,-2,27,24,8,30);
  const jaw=part("jaw",chin,head,0,-33,28);
  const limbs=[];
  for(const front of [true,false]){
    const limb=new Skin(),knee=front?-8:12;
    limb.sweep([[0,40,-3,0,mink],[0,14,0,front?30:39,mink,39],
      [0,-27,knee,27,cocoa,25],[0,-64,0,19,cocoa,18],[0,-78,14,0,cocoa]],9);
    limb.oval(cocoa,0,-73,15,22,14,31,9,5);
    for(let i=-1;i<=1;i++)limb.oval(mink,12*i,-79,38,7,8,12,6,4);
    limbs.push(...pair(front?"foreleg":"hindleg",limb,root,51,87,front?96:-162));
  }
  return (time,warn,charge,attack,move,blink)=>{
    const stride=sin(time*20)*move, sway=sin(time*10);
    body.position.y=.120-.026*charge-.012*attack+.006*move*sway;
    body.rotation.y=.052*sway*move;
    body.rotation.x=.045*stride+.11*charge-.042*warn;
    head.position.y=.026+.019*warn-.019*attack;
    head.rotation.set(.085+.14*charge-.039*attack,.19*sin(time*2.4)*(1-warn),.04*sway);
    eyes.scale.y=blink*(1-.38*charge);
    jaw.rotation.x=.02+.32*charge+.4*attack;
    tail.rotation.x=-.24+.21*sin(time*4.6)+.66*charge;
    tail.rotation.y=.43*sin(time*4.2)+.19*charge;
    for(let i=0;i<4;i++){
      const limb=limbs[i], k=(i===1||i===2)?-1:1;
      const swing=.58*stride*k+(i<2?-1:1)*(.28*attack-.18*charge);
      limb.rotation.x=swing;
      // Keep the lower paw on the floor through the weight-bearing stroke.
      const support=swing>0?.041:-.003;
      limb.position.y=.087*cos(swing)+support*sin(swing)+.019*move*max(0,cos(time*20)*k);
    }
  };
}

function spider(kit){
  const {root,part,pair}=kit;
  const plum=0x443361,dusk=0x281e44,coal=0x17152e,red=0xe2393e,orange=0xff853d;
  const core=new Skin();
  core.oval(dusk,0,5,-63,80,70,91,15,10);
  core.oval(plum,0,-5,32,72,57,66,15,9);
  for(const a of sides){
    core.oval(red,a*21,70,-65,14,6,32,9,5,-a*.21);
    core.oval(orange,a*18,61,-24,9,6,18,8,4,-a*.27);
    for (let i=0; i<6; i++) {
      const z=-114+16*i;
      const r=Math.sqrt(1-((z+63)/91)**2);
      core.oval(i%2?orange:ivory,a*54*r,5+51*r,z,5,4,6,5,3);
      for (let j=0; j<4; j++) {
        const t=.2+j*.36;
        const x=a*r*75*sin(t),y=r*69*cos(t);
        core.sweep([[x*.91,5+y*.9,z,0,dusk],[x,5+y,z-2,2.3,plum],
          [x*1.15,5+y*1.14,z-10,0,j%2?0xad6d76:0xd29783]],3);
      }
    }
  }
  const jawsStart=core.p.length;
  for(const a of sides){
    core.oval(dusk,a*26,-24,91,21,17,24,8,5);
    core.sweep([[a*38,-13,64,0,plum],[a*51,-21,92,10,coal],
      [a*56,-32,111,9,orange],[a*43,-46,121,11,plum],[a*36,-45,121,0,coal]],7);
    core.sweep([[a*27,-21,98,0,coal],[a*26,-36,111,8,0xe0ba9d],
      [a*21,-48,118,5,ivory],[a*14,-57,115,0,ivory]],6);
  }
  const body=part("carapace",core,root,0,82,0);
  const mouth=body.geometry.attributes.position;
  mouth.setUsage(35048);
  body.geometry.boundingSphere.radius+=.02;
  const gaze=new Skin();
  for(const a of sides){
    for(const [x,y,z,r] of [[20,0,0,18],[48,-4,-16,12],[34,18,-15,8],[60,11,-34,7]]){
      gaze.oval(coal,x*a,y,z,r*1.24,r*1.27,r*1.22,9,5);
      gaze.oval(red,x*a,y,z+r*.47,r,r,r,9,5);
      gaze.oval(glint,x*a-r*.28,y+r*.35,z+1.34*r,r*.26,r*.26,r*.24,6,3);
    }
  }
  const eyes=glance(kit,gaze,body,8,91);
  const legs=[];
  for(let i=0;i<4;i++){
    const z=59-i*33, toeZ=(1.5-i)*69, kneeZ=toeZ*.59;
    const w=i===0||i===3?133:171;
    const leg=new Skin();
    leg.sweep([[0,0,0,0,dusk],[28,9,kneeZ*.28,15,plum],
      [w*.41,35,kneeZ*.68,12,coal],[w*.50,47,kneeZ*.86,12,orange],
      [w*.59,56,kneeZ,15,red],[w*.67,41,kneeZ*1.14,14,coal],
      [w*.8,-6,toeZ*.84,11,plum],[w*.86,-22,toeZ*.90,9,orange],
      [w*.91,-40,toeZ*.93,8,dusk],[w*.95,-65,toeZ,6,coal],[w,-80,toeZ,0,ink]],7);
    // Back-swept bristles are solid, so they also outline the legs in dim rooms.
    for (let t=0;t<8;t++) {
      const x=w*(.66+.033*t),y=45-11*t,z=toeZ*(.68+.043*t);
      leg.sweep([[x,y,z,0,plum],[x+9,y+2,z,2.1,dusk],[x+23-(t%3)*3,y+10,z+3,0,0xbf857c]],3);
    }
    legs.push(...pair("leg-"+i,leg,root,41,80,z));
  }
  // Eight legs still share four skins. Switch the palette and stance on
  // room transitions, never allocate a rig per room or a material per limb.
  let lastVariant=null;
  return (time,warn,charge,attack,move,blink,stance)=>{
    const variant=stance?.variant??"jumper", hunter=variant==="huntsman", house=variant==="weaver";
    const cellar=variant==="cellar", brood=variant==="broodmother";
    if (lastVariant!==variant) {
      lastVariant=variant;
      body.material.color.setHex(hunter?0xffc678:house?0x7bf2ff:cellar?0xb8b4ff:brood?0xff718f:0xffffff);
      kit.eyes.emissive.setHex(hunter?0xffb329:house?0x32d9ef:cellar?0xc997ff:brood?0xff1439:0xff792d);
      body.scale.x=house?1.18:cellar?.77:brood?1.38:1;
      body.scale.z=house?1.2:cellar?.84:brood?1.31:1;
      for (let i=0;i<legs.length;i++) {
        legs[i].scale.x=sides[i%2]*(hunter?1.33:house?.88:cellar?1.49:brood?1.24:1);
        legs[i].scale.z=hunter?1.27:cellar?1.42:brood?1.16:1;
      }
    }
    const spool=stance?.spool>0?ease(1-min(1,stance.spool/.35)):0;
    const sneak=stance?.sneaking && !spool && !charge && !attack;
    const fang=stance?.attack==="fang" ? attack : 0;
    const chatter=sin(time*21)*.0025+.006*(charge+spool)-.005*attack;
    for(let i=jawsStart;i<core.p.length;i+=3) {
      mouth.array[i]=core.p[i]+Math.sign(core.p[i])*chatter;
      mouth.array[i+2]=core.p[i+2]+.013*attack+.007*fang;
    }
    mouth.needsUpdate=true;
    const step=time*(sneak?7:hunter?22:14);
    body.rotation.x=-.18*warn+.3*attack-.13*spool+.09*charge;
    body.scale.y=(hunter?.80:cellar?.82:brood?1.15:1)*(1-.10*charge);
    body.position.y=.082+.004*sin(2*time)-.011*charge+.021*attack+.01*spool-
      (sneak?.011:0)+(brood?.012:0);
    eyes.scale.y=blink;
    // The two tetrapods alternate. Only the leading pair lifts clear of
    // the ground for the threat display, then sweeps in on the pounce.
    for(let i=0;i<legs.length;i++){
      const leg=legs[i], a=sides[i%2],sign=a*(i%4<2?1:-1);
      const reach=i<2 ? charge*.76+attack*.14+spool*(.53+.09*sin(time*40)) : i<4?.31*spool:0;
      leg.rotation.y=a*sign*move*.137*sin(step)+a*attack*(i<4?-.34:.24)-a*spool*(i<2?.54:.03);
      leg.rotation.z=a*(max(0,sign*cos(step))*.17*move+reach);
      leg.scale.y=1-.14*charge;
      leg.position.y=.08*leg.scale.y;
    }
  };
}

// A single transparent draw for the entire net. Strands have real thickness,
// alternating tension and a few bright knots to catch the light near the floor.
export function makeSilkWeb(I) {
  const kit=workshop(I,"silk");
  const net=new Skin();
  const spokes=11;
  const vertex=(i,r)=>{
    const angle=i*2*PI/spokes;
    return [398*r*sin(angle),158+154*r*cos(angle),-150*r*cos(angle)+15*sin(i*4)*r];
  };
  function strand(a,b,radius) {
    const x=(a[0]+b[0])*.5,y=(a[1]+b[1])*.5,z=(a[2]+b[2])*.5;
    net.sweep([[...a,0,0xa2c6eb],[x,y-3,z,radius,0xe3f0fc],[...b,0,glint]],4);
  }
  for (let i=0; i<spokes; i++) {
    const edge=vertex(i,1);
    strand(vertex(i,0),edge,2.2);
    for(let j=1;j<=4;j++) {
      const p=vertex(i,j/4);
      strand(p,vertex(i+1,j/4),1.4);
      if ((j+2*i)%4===0) net.oval(glint,...p,3,4,3,5,3);
    }
    if(edge[1]<120) strand(edge,[edge[0]*1.13,0,edge[2]+90],2.6);
  }
  const surface=kit.part("orb",net);
  const material=surface.material;
  material.transparent=true;
  material.opacity=.77;
  material.depthWrite=false;
  material.emissive.setHex(0x466785);
  material.emissiveIntensity=.64;
  return {root:kit.root,material,dispose:kit.dispose};
}
