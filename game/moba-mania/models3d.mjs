// The same articulated sculptures drive the gallery and live battles. Geometry
// and paints are shared (including across factions) so the field can instance
// the parts by geometry. All dimensions are in battlefield units. Up Y, front +Z.
import * as T from './three.mjs';

const PI=Math.PI, sides=[-1,1], sin=Math.sin, cos=Math.cos;
const ink=0x1e1935, ivory=0xfff0cc, gold=0xffbd49, light=0xffed94, iron=0x506385, silver=0xb8d5ef;
const paints=new Map();
const geo={
  o:new T.SphereGeometry(.5,10,7),
  b:new T.BoxGeometry(1,1,1),
  d:new T.OctahedronGeometry(.5),
  p:new T.IcosahedronGeometry(.5),
  c:new T.CylinderGeometry(.5,.5,1,10),
  t:new T.CylinderGeometry(.33,.5,1,10),
  s:new T.ConeGeometry(.5,1,7),
  r:new T.TorusGeometry(.47,.045,5,22)
};
function group(parent,x=0,y=0,z=0){
  const g=new T.Bone();g.position.set(x,y,z);parent.add(g);return g;
}
function part(parent,shape,color,x,y,z,w,h=w,d=w,rz=0,rx=0,ry=0){
  if(!paints.has(color))paints.set(color,new T.MeshLambertMaterial({color}));
  const m=new T.Mesh(geo[shape],paints.get(color));
  m.scale.set(w,h,d);m.position.set(x,y,z);m.rotation.set(rx,ry,rz,'YXZ');parent.add(m);
  return m;
}
// Tapered quills, cords, horn tips and shafts between points. Positive scales
// throughout: mirrored transforms have undefined winding in an InstancedMesh.
const up=new T.Vector3(0,1,0), axis=new T.Vector3();
function span(p,shape,c,x,y,z,X,Y,Z,w,d=w){
  axis.set(X-x,Y-y,Z-z);
  const m=part(p,shape,c,(x+X)/2,(y+Y)/2,(z+Z)/2,w,axis.length(),d);
  m.quaternion.setFromUnitVectors(up,axis.normalize());return m;
}
function eye(r,p,x,y,z,w,h,c){
  const eye=part(p,'o',c,x,y,z,w,h,1.65,x<0?-.18:.18);
  r.eyes.push(eye);
}
function gem(p,x,y,z,size,color,rim=gold){
  part(p,'d',rim,x,y,z,size,size*1.34,size*.58);
  part(p,'d',color,x,y,z+size*.14,size*.7,size,size*.66);
}
function banner(p,c,edge,x,y,z){
  span(p,'c',0x63362d,x,y-34,z,x,y+5,z,1.8);
  part(p,'s',gold,x,y+5,z,4,7);
  part(p,'c',edge,x,y,z,1.5,21,1.5,PI/2);
  const cloth=group(p,x,y,z);
  part(cloth,'b',c,0,-7,0,17,14,1);
  for(const s of sides){
    part(cloth,'s',c,s*4,-16,0,9,9,1,PI);
    part(cloth,'b',edge,s*7.4,-7,-.3,1,14,1);
    part(cloth,'b',ivory,s*3.25,-9,-.56,1,8,.45,s*.9);
    part(cloth,'b',ivory,s*3.25,-9,.56,1,8,.45,s*.9);
  }
  part(cloth,'d',edge,0,-5,0,9,8,3);return cloth;
}
function crown(p,y,rad,c,glow){
  part(p,'t',c,0,y,0,rad*2.3,5,rad*2.3,PI);
  for(let i=0;i<8;i++){
    const a=i*PI/4,x=rad*sin(a),z=rad*cos(a);
    part(p,'s',i%2?c:gold,x,y+4,z,6,i%2?7:11,5,0,.12,a);
    if(!(i%2))part(p,'d',glow,x,y+1.8,z,3,5,4);
  }
}
function helm(r,h,base,trim,glow){
  part(h,'o',base,0,1,-1,26,26,24);
  part(h,'o',ink,0,-1,4,24,14,17);
  part(h,'t',base,0,5,-.4,28,8,26);
  part(h,'c',trim,0,2,0,28,2,26);
  for(const s of sides){
    eye(r,h,s*4.45,-.7,12,6,2.9,glow);
    part(h,'t',base,s*9,-5.3,6,9,13,10,s*-.22);
    part(h,'o',trim,s*12,-1,2,5,8,8);
  }
  gem(h,0,4,12.9,7,glow,trim);
}
function goblinHead(r,h,c,small=false){
  part(h,'o',c,0,.4,0,28,24,22);
  part(h,'o',c,0,-5,4,22,13,17);
  part(h,'o',0x3b2332,0,-5,12,16,4.3,2.5,.13);
  part(h,'o',0x7ab33b,0,-1.2,12,6,4.5,5);
  for(const s of sides){
    span(h,'s',c,s*10,-1,-1,s*(small?25:23),8,-3,10,6);
    span(h,'s',0xbb7050,s*12,0,1,s*21,6,-1,6,2);
    part(h,'o',0x382337,s*5.8,1,9.8,8,5,3,s*.34);
    eye(r,h,s*5.4,.8,10.9,5.6,3.3,light);
    part(h,'s',ivory,s*6.5,-4.3,12.5,3.9,small?5.5:8,3.4,-s*.11,.12);
    part(h,'o',ink,s*4.8,.6,11.9,1.5,2.7,1);
    if(!small){
      part(h,'r',gold,s*15,-1,1,5,6,7);
      part(h,'b',0x33592d,s*5.5,3,10,11,2.2,2,s*.34);
      part(h,'b',ivory,s*2,-4,13,2.8,1.4,.65);
    }
  }
  if(!small)part(h,'r',gold,0,-2.9,14.7,3.5,3.5,5);
}
function face(r,h,skin,hair,color,style){
  const hood=style==='hood', masked=hood||style==='mask',moth=style==='moth';
  part(h,'o',hood?r.paint:hair,0,1,-3,27,28,24);
  part(h,'o',skin,0,-.4,2,22.5,24,19.5);
  if(masked)part(h,'o',ink,0,-6,4,22.5,13,17);
  else {
    part(h,'o',0xa74554,0,-6.2,10.4,4,1.45,1.3,.09);
    part(h,'o',skin,0,-5.66,10.66,3.8,1.15,1.16,.08);
    part(h,'o',skin,0,-3.45,11.5,2.65,2,1.7);
  }
  for(const s of sides){
    const x=s*4.74;
    const e=group(h,x,-1,10.87);e.rotation.y=s*.32;
    part(e,'o',ink,0,.28,0,moth?8:5.55,moth?8:5.9,1.95);
    eye(r,e,0,-.28,.65,moth?6:3.7,moth?6.8:4,moth?light:color);
    if(!moth)part(e,'o',ink,0,.06,1.5,2.25,3.6,1);
    part(e,'o',0xffffff,-.65,1.1,2.05,1.57);
    part(h,'o',ink,x,3.16,10,6.6,1.34,1.8,s*.18,0,s*.27);
    part(h,'o',masked?r.paint:hair,s*10,1,4,5.6,18,10,s*.14);
    if(!masked){
      part(h,'o',0xe48170,s*7.5,-4,8.8,3.35,1.6,1,0,0,s*.44);
      span(h,'s',hair,s*10,4,3,s*11,-14,6,6);
      span(h,'s',skin,s*9,0,0,s*16,3,-2,5);
      part(h,'d',gold,s*12,-3,2,2.8,5);
    }
  }
  if(hood){
    part(h,'o',r.paint,0,8,0,26,13,24);
    for(const s of sides)part(h,'o',r.paint,s*6.5,6,8,15,5.8,9,s*-.24);
    gem(h,0,6,12,6,light);
  }else{
    for(let j=-2;j<=2;j++){
      part(h,'o',hair,j*4.2,8-Math.abs(j)*.65,6,9,11,10,j<0?-.48:.4);
    }
    span(h,'s',hair,-3,9,9,4,1.6,12,8,6);
  }
}
function hairFan(p,c,y=10){
  for(let i=-2;i<=2;i++){
    const x=i*4;
    span(p,'s',c,x,y,-2,x*1.75,y+12-Math.abs(i)*4,-15,8);
  }
}
function blade(p,edge,metal,guard=gold,length=32,width=8){
  part(p,'c',0x623245,0,1,0,2.2,15);
  part(p,'d',guard,0,-7,0,5,6,4);
  part(p,'d',guard,0,6,0,width+9,6,6);
  part(p,'d',edge,0,6+length*.48,0,width,length,4);
  part(p,'d',metal,0,6+length*.46,1,width*.72,length*.87,3.8);
  gem(p,0,6,2,4,metal,guard);
}
function shield(p,c,trim,glow){
  part(p,'d',trim,0,0,2,23,35,10);
  part(p,'d',c,0,0,4,20,30,9);
  part(p,'d',trim,0,1,6.5,17,5,5);gem(p,0,1,8,9,glow,trim);
  for(const s of sides)part(p,'d',trim,s*6,7,3,9,10,6);
}
function bow(p,c,trim){
  for(const s of sides){
    span(p,'t',c,0,0,2,0,s*13,0,3.5);
    span(p,'s',trim,0,s*12,.6,0,s*22,-7,4);
    span(p,'c',ivory,0,0,-12,0,s*21,-6,.55);
  }
  part(p,'c',gold,0,0,2,4,7);
  span(p,'c',ivory,0,0,-12,0,0,11,1);
  span(p,'s',trim,0,0,10,0,0,16,3);
}
function bell(p,x,y,z,size){
  const g=group(p,x,y,z);g.scale.setScalar(size);
  part(g,'o',0xb76836,0,2,0,9);
  part(g,'t',gold,0,-1,0,12,8);
  part(g,'c',0x8d462f,0,-4,0,13,2);
  part(g,'o',light,0,-6,0,4);
  part(g,'r',gold,0,7,0,5,5,9);
  return g;
}
function wings(r,s,style,a,b){
  const g=group(r.chest,5*s,16,-7);r.wings.push({g,s});
  if(style==='moth'){
    for(const i of [0,1]){
      const leaf=group(g,s*(i?13:18),i?-9:10,0);
      leaf.rotation.z=-s*(i?2.2:.96);
      part(leaf,'o',ink,0,0,0,18,i?32:46,5);
      part(leaf,'o',i?a:b,0,0,0,15,i?29:42,5.6);
      part(leaf,'o',i?b:a,0,4,.3,11,14,6);
      part(leaf,'o',ink,0,6,0,7,9,7);
      part(leaf,'o',light,0,7.5,0,4.4,5,8);
      for(const j of sides)part(leaf,'o',ivory,j*5,0,0,2,2,5);
    }
    return;
  }
  if(style==='rose'){
    for(let i=0;i<6;i++){
      const roll=-s*(1.88-i*.21);
      part(g,'o',i%2?a:b,s*(14+i*2),-12+i*5,-6,12,25+i*2,6,roll,-.25);
    }
    for(let i=0;i<4;i++)part(g,'o',b,s*(11+i*2),i*3-4,0,9,24,6,s*(-1.73+i*.25));
    return;
  }
  if(style==='frost'){
    for(let i=0;i<4;i++){
      const x=s*(13+i*8),y=-19+i*14,z=-21-i*2;
      span(g,'d',a,s*3,0,0,x,y,z,13,8);
      span(g,'d',b,s*6,0,2,x,y,z+2,8,5);
      span(g,'d',ivory,s*6,2,4,x,y,z+4,3,3);
    }
    return;
  }
  if(style==='bat'){
    span(g,'t',ink,0,0,0,s*23,26,-3,5);
    span(g,'s',light,s*22,25,-3,s*26,32,-2,4);
    for(let i=0;i<4;i++){
      const x=s*(6+9*i),y=-15+i*i*2;
      span(g,'s',a,s*(14+i*3),17+i*2,-4,x,y,-7,13,5);
      span(g,'s',b,s*(14+i*3),17+i*2,-2,x,y,-6,3);
    }
    return;
  }
  for(let i=0;i<6;i++){
    span(g,'d',i%2?a:b,s*(3+i*.6),i-3,0,s*(23+i*3),-18+i*10,-9,10,4);
    span(g,'d',i>2?light:b,0,i,1,s*(12+i*3),-7+i*5,-2,6,3);
  }
  gem(g,s*6,2,1,8,a);
}
function staff(p,color,trim){
  part(p,'c',0x673546,0,8,0,2.8,56);
  part(p,'s',trim,0,-18,0,4,10,4,PI);
  part(p,'c',trim,0,27,0,4.5,9);
  for(const s of sides)span(p,'s',trim,s*1,29,0,s*9,43,0,5);
  gem(p,0,38,0,10,color,trim);
}
function orbit(r,count,rad,color,alt,style){
  const ring=group(r.chest,0,19,0);
  r.orbits.push(ring);
  for(let i=0;i<count;i++){
    const a=PI*2*i/count,p=group(ring,sin(a)*rad,0,cos(a)*rad);
    p.rotation.y=a;
    if(style==='bell')bell(p,0,0,0,1);
    else if(style==='scrap'){
      part(p,'p',iron,0,0,0,12,14,12);
      part(p,'b',silver,0,1,0,11,5,11,.45);
      part(p,'c',i%2?color:alt,0,0,0,11,2);
    }else{
      part(p,'d',i%2?color:alt,0,0,0,6,13,6,.35);
      part(p,'d',ivory,0,0,1,3,10,5,.35);
    }
  }
}

// Armor, cloth, edging, light, profile. Profiles adjust the bind skeleton
// to the body, keeping the wrists clear of shields, wings, belts and robes.
const liveries={
  arc:[0x325beb,0x201358,gold,0x53faff,'robe'],
  dragon:[0xcf3324,0x571c34,0xff8c23,0xffde53,'tank'],
  druid:[0x3ca661,0x143937,0xe6b263,0xbbff64,'robe'],
  angel:[0xff4389,0xae215b,ivory,0xffb4d1,'float'],
  ranger:[0x63349a,0x251942,0x9a86ec,0x6effd9,'slim'],
  bulwark:[0x7353c2,0x302252,0xe9b459,0xf8abff,'tank'],
  ember:[0xff6920,0x501531,0xff9226,0xfff089,'slim'],
  seraph:[0x2670ff,0x122463,silver,0x45faff,'float'],
  rivet:[0xff4b20,0x3b2e4d,0xffc132,0x8fffff,'short'],
  brinehook:[0x25918e,0x112b43,0xe89b43,0x61ffd6,'tank'],
  vela:[ivory,0x6e2242,0xf9b840,0xff758a,'slim'],
  solstice:[0xe99d32,0x531439,light,0xfffbce,'robe'],
  ferrite:[0x42819c,0x243451,0x99c7d4,0x76fcff,'tank'],
  cadence:[0xe65798,0x562561,0x56dee4,0xffe582,'float'],
  mirelle:[0x91c43a,0x21514d,0xe58eda,0xe9ff70,'robe'],
  knell:[0xc2824b,0x47223b,0xfac872,0xa8ffd4,'tank'],
  zephyr:[0x28bcb2,0x164359,ivory,0x8efffa,'slim'],
  prism:[0xac4cf9,0x482095,0xff80e8,0x5afff1,'float'],
  grubnak:[0x535277,0x861c29,0xf8a633,0xff5e3d,'tank']
};
function rigBody(r,profile){
  const {paint:a,cloth:b,edge:c,glow:d,chest:g,hip}=r;
  const tank=profile==='tank',slim=profile==='slim',robe=profile==='robe',short=profile==='short';
  r.hover=profile==='float'||['arc','solstice'].includes(r.id);
  const girth=tank?1.27:slim?.86:short?1.08:.93;
  const W=girth*22;
  part(g,'o',b,0,9,0,W,24,17*girth);
  part(g,'t',a,0,13,0,W*1.1,13,18*girth,PI);
  part(g,'c',b,0,5,0,W*.89,5,16*girth);
  part(g,'c',c,0,3,0,W*.9,1.1,16*girth+.4);
  gem(g,0,5,8*girth,5,d,c);
  if(robe||r.hover&&!['seraph','prism'].includes(r.id)){
    const hem=group(g,0,4,0);r.hem=hem;
    part(hem,'t',b,0,-10,0,24,21,19);
    part(hem,'t',c,0,-19,0,25,2,20);
    for(const s of sides){
      part(hem,'d',a,s*4,-9,8.1,10,24,4,-s*.13,-.08);
      part(hem,'d',c,s*5,-11,9.8,1.7,14,1.4,-s*.13,-.08);
    }
  }
  part(g,'o',c,0,18,0,21,6,18);
  part(g,'o',b,0,19,0,20,5,17);
  gem(g,0,15,8.55*girth,tank?10:7,d,c);
  for(const s of sides){
    span(g,'t',c,0,11,8*girth,s*9*girth,18,6.4*girth,2.3);
    const leg=group(hip,s*5*girth,0,0),knee=group(leg,0,-7,0);
    part(leg,'t',ink,0,-4,0,8*girth,10,8,PI);
    part(knee,'t',b,0,-4,0,8.7*girth,8,9,PI);
    part(knee,'o',a,0,-7.4,1.6,9*girth,7,14);
    part(knee,'o',ink,0,-9.55,1.7,9*girth,2.9,14);
    part(knee,'t',c,0,-1.5,0,9*girth,2.5,10,PI);
    if(tank)part(knee,'d',a,0,.2,4,9,11,7);
    leg.rotation.z=s*.11;
    const arm=group(g,s*11.9*girth,16,0);
    const elbow=group(arm,0,-8,0),fist=group(elbow,0,-8,0);
    part(arm,'c',ink,0,-5,0,7*girth,10,7*girth);
    part(arm,'t',c,0,-1,0,12.6*girth,tank?8:6,15*girth);
    part(arm,'o',a,0,1.5,0,13*girth,tank?14:9,14*girth);
    if(tank)part(arm,'d',c,0,.5,8.9,7,8,5);
    part(elbow,'t',a,0,-4,0,9*girth,8,10*girth);
    part(elbow,'c',c,0,-6,0,9.5*girth,2.3,10.5*girth);
    part(fist,'o',tank?iron:ink,0,-1.35,0,8.8*girth,8.8*girth,9*girth);
    const held=group(fist,0,-1.75,2);
    r.arms.push({s,arm,elbow,fist,held});r.legs.push({s,leg,knee});
    if(s>0)r.left=held;else r.right=held;
  }
  if(short)r.hip.scale.set(1,.92,1);
  r.head=group(g,0,tank?34:32,1);
  if(tank)r.head.scale.setScalar(1.04);
  // Every late talent grants the crest with the hero's chosen colors.
  const crest=group(g,0,14,8*girth);r.crest=crest;
  for(const s of sides){
    for(let i=0;i<3;i++)span(crest,'d',i===1?d:c,s*2,0,2,s*(8+i),i*3-2,1,3,1);
  }
}
function cloak(r,split=false){
  const g=group(r.chest,0,17,-6);r.cape=g;
  if(split){
    for(const s of sides){
      const tip=part(g,'d',r.cloth,s*8,-16,-3,17,45,6,s*.2);
      tip.rotation.x=.2;
      span(g,'d',r.edge,0,0,-6,s*10,-34,-10,3,2);
    }
  }else{
    part(g,'t',r.cloth,0,-15,-3,32,35,8,0,.19);
    part(g,'t',r.edge,0,-31,-6,33,2,9,0,.19);
    gem(g,0,-17,-7.7,10,r.paint,r.edge);
    for(const s of sides)part(g,'o',r.cloth,8*s,-16,-5,10,34,7,s*.09,.24);
  }
}
function hairLength(p,c,style='long'){
  for(let i=-2;i<=2;i++){
    const x=i*4.3;
    const end=style==='short'?14:27-2*Math.abs(i);
    span(p,'t',c,x,6,-7,x*1.4,-end,-14,10);
    span(p,'s',c,x*1.4,-end+1,-14,x*1.8,-end-6,-12,7);
  }
}
function longEars(h,a,b){
  for(const s of sides){
    span(h,'s',a,10*s,0,2,23*s,11,-3,7);
    span(h,'s',b,11*s,1,3,20*s,8,-1,4);
  }
}
// Use broad shapes above and behind the shoulders. A top-down view often
// hides the hands and face, especially when the character is walking away.
// Width, height, depth, resting lean, torso turn, gait and shoulder flare.
const stance={
  arc:      [ .94,.98,1,    -.08,.18, 8,.1],
  dragon:   [1.11,1.02,1.1, .16,.28, 9,.13],
  druid:    [1.06,1,1.04,   .08,.21, 8,.16],
  angel:    [ .94,.97,.93, -.07,.02, 9,.25],
  ranger:   [ .95,1.04,.97, .18,.49,12,.07],
  bulwark:  [1.1,1.02,1.11,.04,-.39,7,.1],
  ember:    [1,.94,.97,     .34,-.2,14,.23],
  seraph:   [1,.99,1,       .19,.37,11,.16],
  rivet:    [1.11,.92,1.06, .14,-.32,12,.11],
  brinehook:[1.14,1,1.11,   .13,.27, 7,.09],
  vela:     [ .97,1.05,1,  -.04,-.37,10,.11],
  solstice: [ .93,1.02,.98,-.03,.03, 9,.14],
  ferrite:  [1.08,.97,1.16, .19,.08, 7,.11],
  cadence:  [ .98,.93,.94, -.05,.15,12,.04],
  mirelle:  [1.04,.91,1.05, .13,.11,11,.13],
  knell:    [1,1.04,1.06,  -.06,.22, 7,.13],
  zephyr:   [ .97,.98,.9,   .28,.19,14,.32],
  prism:    [ .93,1.01,.94,-.12,-.12,9,.19],
  grubnak:  [1.05,.99,1.09, .11,.14,9,.16]
};
function streamer(r,parent,x,y,z,s,c,tip,width,length){
  let knot=group(parent,x,y,z);
  for(let i=0;i<4;i++){
    const segment=group(knot);
    const tone=i===3?tip:c;
    part(segment,i===3?'s':'b',tone,0,-length/8,0,width*(1-i*.08),length*.27,1.9,i===3?PI:0);
    r.streamers.push({segment,s,i});
    knot=group(segment,0,-length*.25,0);
  }
}
function hero(r,u){
  const [a,b,c,d,profile]=liveries[r.id]||liveries.arc;
  r.paint=u.cosmetics?.armorTint||a;r.cloth=b;r.edge=c;r.glow=d;
  r.stance=stance[r.id];r.streamers=[];
  rigBody(r,profile);
  const {head:h,chest:g,right:right,left:left,paint:armor}=r;
  const skin=0xfbba91,warm=0xc7815c;
  r.style='blade';
  switch(r.id){
    case 'arc':
      r.style='staff';
      helm(r,h,0x292755,c,d);
      for(const s of sides){
        span(h,'s',silver,s*6,-4,8,s*9,-17,11,8);
        span(h,'s',ivory,s*2,-4,9,s*6,-9,14,5);
      }
      span(h,'s',silver,0,-6,7,0,-22,13,12);
      part(h,'t',armor,0,7,1,44,4,39,-.15);
      cloak(r,true);
      // A segmented, drooping hat and the lightning clasp hold their
      // silhouette from either side of the lane.
      for(const s of sides)span(h,'d',d,s*9,10,2,s*20,16,-8,6,4);
      part(h,'t',c,0,5.8,.6,44,1.9,39,-.15);
      span(h,'t',armor,0,7,0,2,19,-4,23);
      span(h,'t',armor,2,17,-4,10,22,-15,16);
      span(h,'s',armor,9,22,-14,16,14,-23,12);
      part(h,'c',c,0,11,0,22,3,23);
      part(h,'d',d,0,11,11,6,8,5);
      part(h,'o',d,16,14,-23,6);
      staff(right,d,c);orbit(r,3,28,d,silver);
      part(right,'r',d,0,38,0,19,19,40);
      part(left,'b',c,0,5,3,13,5,10);
      part(left,'b',ivory,0,5,4,12.8,3,9);
      part(left,'b',armor,0,7.65,3,13,1.1,10);
      part(left,'d',d,0,8.3,3,9,2,7);
      break;
    case 'dragon':
      helm(r,h,armor,c,d);
      for(const s of sides){
        span(h,'t',c,s*10,6,0,s*16,12,-3,7);
        span(h,'s',ivory,s*16,12,-3,s*18,23,-11,5);
        span(h,'s',b,s*9,-6,3,s*22,4,-6,9);
        for(const i of [0,1])span(g,'s',c,s*(16+4*i),20,-1,s*(21+7*i),29-i*5,-4,6);
        wings(r,s,'bat',armor,c);
      }
      part(h,'t',armor,0,-4,10,16,7,14);
      for(const s of sides){
        part(h,'o',ink,s*4,-2,15,3,2,2);
        part(h,'s',ivory,s*6,-8,14,3,5,3,PI);
      }
      span(h,'d',0xffdb62,0,7,8,0,19,-17,7);
      r.tailBase=group(g);
      for(let i=0;i<4;i++){
        const y=3-i*3;
        span(r.tailBase,'t',armor,0,y,-8-i*7,0,y-3,-17-i*7,13-2*i);
        span(r.tailBase,'s',d,0,y,-13-i*7,0,y+10-i,-18-i*7,5);
      }
      span(r.tailBase,'d',c,0,-5,-33,0,-2,-48,9);
      for(const s of sides)span(right,'d',c,0,11,0,10*s,19,0,7,4);
      blade(right,c,d,0xb8392c,36,13);break;
    case 'druid':
      r.style='staff';face(r,h,warm,0x346953,d,'mask');longEars(h,warm,0xffae75);
      hairLength(h,0x32624b,'short');
      for(let i=-3;i<=3;i++){
        const x=i*5;
        span(g,'d',i%2?0x479a43:0x95c53e,x*.7,29,-6,x*1.65,6,-23+Math.abs(i)*2,13,7);
        span(g,'d',i%2?0x285e2e:armor,x*.6,20,-6,x*1.36,-10,-19,14,6);
      }
      for(const s of sides){
        span(right,'t',0x97502c,0,29,0,s*10,39,0,4);
        span(right,'t',0x92512c,s*10,39,0,s*3,46,0,3);
      }
      for(const s of sides){
        span(h,'t',0x945536,s*6,6,0,s*19,17,0,6);
        span(h,'t',0xab6743,s*18,16,0,s*20,24,-5,4);
        span(h,'s',ivory,s*20,23,-4,s*30,27,-9,4);
        span(h,'s',ivory,s*13,11,0,s*12,23,-1,4);
        span(h,'s',ivory,s*17,15,0,s*29,18,2,5);
        span(h,'d',0x55ce7b,s*7,6,6,s*21,9,3,8,4);
        for(let i=0;i<4;i++)span(g,'d',i%2?d:armor,s*7,19,0,s*(16+i*1.5),12,10-i*5,9,5);
      }
      for(let i=-2;i<=2;i++)span(h,'s',i%2?0xa1ca76:0x82ae68,i*3,-5,9,i*4,-21+Math.abs(i)*4,11,7);
      gem(h,0,6,10,8,d,c);
      staff(right,d,0x9e6038);
      for(const s of sides)span(right,'d',armor,s*3,29,0,s*13,34,-1,8,3);
      break;
    case 'angel':
    case 'seraph': {
      const pink=r.id==='angel',hair=pink?0xffb654:0xa4eeff;
      face(r,h,pink?skin:0xf0b68c,hair,a);hairLength(h,hair,pink?'long':'short');
      if(!pink){
        // Frost cavalry wear a swept-back winged sallet, with the eyes exposed.
        part(h,'t',armor,0,7,-1,30,10,28);
        part(h,'c',silver,0,4,0,31,2.5,29);
        for(const s of sides){
          span(h,'d',c,s*5,7,4,s*17,20,-11,8);
          span(h,'d',d,s*7,10,-3,s*9,16,-23,7);
          part(h,'d',armor,s*11,-1,4,7,20,11,.18*s);
          streamer(r,g,s*3,13,-8,s,armor,d,6.5,31);
        }
        part(h,'d',d,0,11,0,7,13,33,0,.45);
        part(left,'d',d,0,2,3,15,27,8);
        part(left,'d',armor,0,2,5,12,21,7);
      }else{
        for(const s of sides){
          streamer(r,g,s*9,15,-7,s,armor,ivory,6,35);
          part(h,'o',0xf695a9,s*10,5,-8,13,12,12);
          for(let j=0;j<4;j++)part(h,'o',armor,s*12+3*sin(j*PI/2),5+3*cos(j*PI/2),-10,6);
          part(h,'o',ivory,s*12,5,-14,4.5);
        }
      }
      for(const s of sides){
        if(pink)wings(r,s,'rose',0xff89c2,0xffede4);
        else wings(r,s,'frost',armor,d);
        for(let i=0;i<3;i++)span(h,'d',i===1?gold:c,s*(8+i),1+i*2,6,s*(18-i),10+i*3,1,5,4);
      }
      if(pink){
        r.halo=part(h,'r',gold,0,18,0,31,31,42,0,1.23);
        part(h,'d',light,0,14,14,7,13,5);
      }
      gem(h,0,5,12,6,d,gold);
      if(pink){
        r.style='staff';staff(right,a,gold);
        for(const s of sides)part(right,'o',d,s*3.65,40,1,9,11,6,-s*.48);
      }else blade(right,ivory,0x2474ff,silver,39,13);
      break;
    }
    case 'ranger':
      r.style='bow';face(r,h,0x8868a2,b,d,'hood');longEars(h,0x9667bd,b);
      cloak(r,true);
      span(h,'t',armor,0,8,-6,0,15,-17,18);
      span(h,'s',armor,0,15,-16,0,7,-29,12);
      span(h,'d',d,0,11,-4,-7,20,-23,5,8);
      for(const s of sides)span(h,'d',0x00c795,s*5,9,1,s*12,13,-19,4);
      part(h,'o',0x38eac6,0,9,-26,4);
      span(g,'t',0x32224c,1,1,-10,7,22,-13,13);
      span(g,'c',d,7,21,-13,7,24,-13,14);
      for(const s of sides){
        span(right,'t',d,0,s*9,2,0,s*22,-4,4.5);
        span(right,'s',0x6fffd2,0,s*21,-4,0,s*29,2,5.5);
      }
      for(let i=0;i<4;i++){
        const x=6+i*3;
        span(g,'c',gold,5,2,-9,x,35-i,-13,1.65);
        span(g,'d',d,x-1,31-i,-12,x+2,39-i,-13,5,2);
      }
      bow(right,0x7836b2,d);break;
    case 'bulwark':
      cloak(r);helm(r,h,armor,c,d);
      part(h,'t',armor,0,-8,6,19,10,15,PI);
      for(let i=-2;i<=2;i++)part(h,'b',b,i*2.9,-7,13-Math.abs(i)*.35,1.3,6,1.5);
      part(h,'o',c,0,13,0,8,6,8);
      for(let i=0;i<6;i++){
        span(h,'d',i%2?0xce68ee:0xa534b3,0,12,1-i,0,24-.45*i*i,3-i*5,10,11);
      }
      shield(left,armor,c,d);
      left.scale.set(1.24,1.3,1.1);
      for(const s of sides)span(left,'d',0xffd667,s*5,11,5,s*12,19,6,7,4);
      for(let i=0;i<4;i++){
        span(h,'t',i%2?0xbd4bdb:0x9c36c4,0,19-i,-5,0,14-i*2,-25-i,9);
        span(h,'d',i%2?0xd979ff:0xbb42df,0,14-i*2,-24-i,0,0-i*3,-29,10);
      }
      blade(right,silver,ivory,gold,33,11);break;
    case 'ember':
      face(r,h,warm,0x391736,d,'mask');
      part(h,'o',0x54203e,0,12,-6,14,12,14);
      part(h,'t',gold,0,12,-6,15,3,15);
      for(const s of sides){
        streamer(r,g,s*6,20,-9,s,0xff5a18,gold,9,37);
        span(h,'s',armor,s*8,4,1,s*14,9,-13,6);
      }
      part(h,'c',b,0,5,0,27,4,26);gem(h,0,5,13,6,d);
      part(g,'o',armor,0,20,0,26,9,22);
      for(const p of [left,right]){
        blade(p,silver,d,gold,23,8);
        span(p,'d',armor,0,5,0,0,17,-8,6,4);
        span(p,'d',d,0,13,-2,0,31,8,9,3);
        span(p,'d',armor,0,13,-1,0,26,7,5,5);
      }
      part(h,'o',armor,0,13,-11,10,5,10);
      span(h,'d',gold,-4,11,-9,-3,15,-21,7);
      r.style='twin';break;
    case 'rivet':
      face(r,h,warm,0x6e3524,d);r.style='mallet';
      part(h,'o',c,0,7,0,31,18,30);
      part(h,'c',armor,0,5,0,30,3,33);
      part(h,'o',armor,0,9,-1,8,16,30);
      part(h,'c',iron,0,10,12,8,6,8,0,PI/2);
      part(h,'o',d,0,10,15,6,6,3);
      // His wind-up backpack and broad wrench can both be seen over his hat.
      part(g,'b',armor,0,12,-13,21,25,14);
      part(g,'b',iron,0,12,-19,16,17,6);
      r.winder=group(g,0,16,-23);
      part(r.winder,'b',gold,0,0,0,19,4,3);
      for(const s of sides){
        part(r.winder,'r',gold,s*8,0,0,11,11,31);
        part(g,'c',ink,s*10,27,-13,8,22);
        part(g,'c',armor,s*10,37,-13,10,5);
        part(g,'c',d,s*10,39,-13,7,2);
      }
      part(right,'b',silver,0,13,0,10,14,7);
      right.scale.setScalar(1.19);
      for(const s of sides){
        part(h,'c',0x442835,s*5.6,.5,11,11,4,11,0,PI/2);
        part(h,'c',0x238894,s*5.6,.5,13,8.5,2,8.5,0,PI/2);
        part(h,'o',d,s*5.6-1.5,2,14,3,2,1.4,.6);
        part(h,'o',0xa43923,s*4,-5,11,12,5,6,-s*.25);
        part(g,'c',iron,s*8,15,-10,10,26);
        part(g,'c',gold,s*8,26,-10,12,4);
        part(g,'c',ink,s*8,28,-10,8,2);
      }
      part(right,'b',iron,0,9,0,4,28,5);
      for(const s of sides)span(right,'t',silver,s*2,20,0,s*7,29,1,6);
      part(right,'c',gold,0,20,1,8,4,8,0,PI/2);
      part(left,'b',armor,0,3,4,13,11,13);gem(left,0,3,11,6,d);
      part(left,'c',iron,0,3,13,11,3,11,0,PI/2);
      part(left,'c',d,0,3,14.5,7,1,7,0,PI/2);
      left.scale.setScalar(1.26);
      for(let i=0;i<8;i++)part(left,'b',c,6*sin(i*PI/4),3+6*cos(i*PI/4),13,3,3,3,-i*PI/4);
      break;
    case 'brinehook':
      face(r,h,0x56aba3,0x173e46,d);
      part(h,'t',b,0,9,0,29,11,27);
      part(h,'t',c,0,6,1,40,4,35);
      for(let i=0;i<3;i++)span(h,'d',i%2?d:0x41bfba,11,9,-3,21+i*3,18-i*4,-10-i*6,7);
      part(g,'c',b,0,11,-13,20,30);
      for(let i=-1;i<=1;i++)part(g,'c',c,0,11+11*i,-13,21,3);
      // Barnacle clusters and coiled rope decorate the rear silhouette.
      for(let i=-1;i<=1;i++)part(g,'r',0xe7ab68,-9,12+i*2,-12,15,15,39,.25,.41);
      right.scale.setScalar(1.31);
      for(const s of sides){
        part(h,'o',b,s*8,8,5,26,14,17,-s*.38);
        span(h,'t',c,0,5,16,s*21,13,8,2.5);
        part(g,'o',c,s*13,19,1,12,8,14);
        for(let i=0;i<3;i++)part(g,'c',ivory,s*(9+i*3.3),21+i%2*2,2+i*2,3.75,4);
      }
      part(h,'o',ivory,0,10,14,9,8,6);
      for(const s of sides)part(h,'o',ink,s*1.8,10,16.5,2.5);
      part(h,'o',ink,-5,0,11,10,9,5);
      for(let i=-2;i<=2;i++){
        const tendril=group(h,i*3.9,-4,9);r.fringe.push(tendril);
        span(tendril,'t',armor,0,0,0,i,-12,3,5);
        span(tendril,'s',0x45cbaf,i,-11,3,i*3,-19+Math.abs(i)*3,1,3.5);
        part(tendril,'c',gold,i,-9,2,4.8,2);
      }
      part(right,'r',c,0,-6,0,9,9,19);
      for(let i=0;i<4;i++)part(right,'r',i%2?iron:c,0,-9-2*i,0,5,6,15,0,.17,i%2?1.35:.2);
      part(right,'c',iron,0,11,0,5,28);
      part(right,'b',silver,0,6,0,19,4,5);
      for(const s of sides){
        span(right,'t',iron,0,25,0,s*13,18,0,6);
        span(right,'s',silver,s*13,20,0,s*12,12,0,7);
      }
      break;
    case 'vela':
      r.style='guns';face(r,h,0xbe795d,0x452335,d);hairLength(h,0x452335);cloak(r,true);
      part(h,'t',armor,0,7,1,47,3,42,-.14);
      part(h,'c',b,0,6.4,1,47,1.3,42,-.14);
      streamer(r,g,7,18,-9,1,0xc5214d,light,7,29);
      for(const s of sides){
        part(g,'b',b,s*8,1,2,6,12,9,.21*s);
        part(g,'t',c,s*8,3,3,8,3,9);
        span(g,'d',0xb32145,s*5,15,-8,s*14,-13,-15,14,7);
      }
      part(h,'t',armor,0,13,0,26,14,25,-.14);
      part(h,'c',b,0,10,0,25,4,25,-.14);
      gem(h,-1,10,12,6,d,c);span(h,'d',b,8,9,2,19,23,-3,7,3);
      for(const arm of r.arms){
        const p=arm.held;
        part(p,'b',ink,0,1,0,3.4,13,5,0,-.22);
        part(p,'b',armor,0,6,6,5,6,24);
        part(p,'c',c,0,5,3,8,7,8,0,PI/2);
        part(p,'c',ink,0,6,17,5,3,5,0,PI/2);
        for(let i=0;i<3;i++){
          const dot=part(p,'o',gold,arm.s*2.55,6,9+i*2.4,1.4);
          r.rounds.push(dot);
        }
      }
      break;
    case 'solstice':
      face(r,h,0x984d3e,ivory,c);hairLength(h,ivory);crown(h,10,10,armor,0xff5858);
      r.style='staff';staff(right,d,c);
      r.clock=group(g,0,15,-16);
      r.clock.rotation.x=-.38;
      r.clock.rotation.y=-.32;
      part(g,'r',gold,0,1,-5,46,46,50,0,1.3,-.42);
      part(g,'r',d,0,2,-5,51,51,20,0,1.27,-.42);
      for(let i=-1;i<=1;i++)part(h,'d',i?armor:c,i*8,12,-7,7,13,7,i*-.32);
      part(r.clock,'r',c,0,0,0,62,62,90);
      part(r.clock,'r',armor,0,0,0,54,54,35);
      for(let j=0;j<12;j++){
        const angle=PI*j/6;
        part(r.clock,'d',j%3?b:d,sin(angle)*29,cos(angle)*29,1,4,j%3?7:13,9,-angle);
      }
      part(r.clock,'d',gold,11,0,0,36,4,5);part(r.clock,'d',ivory,0,10,0,4,27,5);
      part(left,'s',d,0,7,1,9,10);part(left,'s',d,0,17,1,9,10,9,PI);
      for(const s of sides){part(left,'c',gold,0,12+s*10,1,13,2);part(left,'c',gold,s*5,12,1,1.4,20);}
      break;
    case 'ferrite':
      r.style='fists';helm(r,h,iron,c,d);part(h,'b',ink,0,-2,12,20,9,5);
      r.polarity=part(h,'b',d,0,-1,14.6,17,2,1);
      for(const {arm,held,s} of r.arms){
        const hue=s>0?0xff494a:d;
        part(arm,'b',iron,0,3,0,16,17,21,s*-.1);
        part(arm,'b',hue,0,8,0,16.5,2.8,22,s*-.1);
        part(arm,'b',ink,0,14,0,12,7,16);
        part(arm,'b',hue,0,18,0,13,4,16);
        part(held,'p',iron,0,0,2,20,19,17);
        for(let i=-1;i<2;i++)part(held,'b',c,i*5,-1,8,4,11,5);
        part(held,'b',hue,0,1,10.8,14,2,1);
      }
      // Broken horseshoe magnet with the poles split by color.
      part(g,'b',iron,0,20,-15,46,14,13);
      part(g,'b',c,0,20,-23,28,6,4);
      for(const s of sides){
        const pole=s>0?0xff3845:d;
        part(g,'b',b,s*20,32,-15,14,28,13);
        part(g,'b',pole,s*20,43,-15,15,13,14);
        part(g,'b',silver,s*20,49,-15,15,3,14);
        part(g,'b',pole,s*9,19,-25,7,3,3);
      }
      part(h,'b',iron,0,9,-1,21,11,18);
      part(h,'b',d,0,14,-1,4,2,18);
      orbit(r,3,36,d,0xff4753,'scrap');break;
    case 'cadence':
      r.style='music';face(r,h,0x4f2c6b,0x2c174e,d,'moth');
      for(const s of sides){
        wings(r,s,'moth',armor,c);
        span(h,'t',b,s*3,8,0,s*9,21,-3,1.8);
        part(h,'o',d,s*9,21,-3,4);
      }
      part(g,'o',ivory,0,19,0,28,10,21);
      for(const {g:wing} of r.wings)wing.scale.setScalar(1.12);
      for(const s of sides){
        part(h,'o',armor,s*12,0,-2,9,11,13);
        part(h,'d',d,s*15,0,-2,6,7,9);
      }
      r.chimes=group(g,0,18,-10);
      for(const s of sides){
        const note=group(r.chimes,s*17,13,-6);
        part(note,'o',d,0,0,0,7,5,5,.3);
        part(note,'b',d,2,4,0,2,11,2);
        part(note,'d',d,5,8,0,8,4,3,-.5);
      }
      r.lute=group(g,0,8,14);r.lute.scale.setScalar(1.14);
      part(r.lute,'o',0xbc572f,-6,0,0,17,17,9);
      part(r.lute,'o',gold,-6,0,1,15,15,8);
      part(r.lute,'o',b,-5,0,4.5,7,7,2.6);
      part(r.lute,'b',0x723849,7,0,1,18,5,3);
      part(r.lute,'d',gold,19,0,1,13,8,6);
      for(let i=-1;i<=1;i++)part(r.lute,'b',ivory,5,i*1.2,5,27,.5,.5);
      break;
    case 'mirelle':
      r.style='staff';face(r,h,0x9dd9a1,0x26473f,c);hairLength(h,0x26473f);staff(right,d,b);
      // Lily-pad cape, oversize water-lily and a glass phial on her back.
      for(let i=0;i<9;i++){
        const angle=2*PI*i/9;
        part(g,'o',i%2?b:armor,sin(angle)*10,4,cos(angle)*10,11,30,7,0,-.39,angle);
        part(h,'o',i%2?armor:0x409356,14*sin(angle),8,14*cos(angle),14,7,25,0,-.1,angle);
      }
      part(h,'o',0xa03d82,0,11,0,22,12,22);
      for(let i=0;i<7;i++){
        const angle=2*PI*i/7;
        part(h,'o',i%2?0xe42c92:0xffabc7,8*sin(angle),16,8*cos(angle),8,20,10,0,.88,angle);
      }
      part(h,'o',0xffdc4b,0,19,0,14,11,14);
      part(g,'o',0x839d3b,0,11,-15,21,24,18);
      part(g,'o',0xbee83b,0,13,-17,19,19,17);
      part(g,'c',0xc89647,0,23,-16,12,8);
      part(g,'o',ivory,-4,16,-25,4,6,1);
      left.scale.setScalar(1.29);
      part(left,'o',0xaafa27,0,5,1,13);
      part(left,'c',c,0,12,1,7,5);part(left,'c',0x975e47,0,15,1,6,4);
      break;
    case 'knell':
      cloak(r);helm(r,h,armor,c,d);
      part(h,'t',armor,0,7,0,33,14,32);
      part(h,'c',c,0,2,0,35,3,35);
      part(h,'r',c,0,17,0,12,12,28);
      for(const s of sides)span(h,'t',c,s*7,11,8,s*9,3,11,2);
      // Walking bronze sanctuary. Flare the lower bell and link the
      // shoulder caps to the crown with aged verdigris ridges.
      part(g,'t',b,0,8,0,37,23,29);
      part(g,'t',a,0,3,0,44,11,34);
      part(g,'c',c,0,-1,0,45,3,35);
      part(g,'c',0x479a80,0,4,0,40,3,32);
      part(h,'t',0x478675,0,10,0,25,10,25);
      part(h,'o',c,0,14,0,14,4,14);
      part(h,'r',c,0,18,0,14,14,28,0,0,1.57);
      for(const {arm,s} of r.arms){
        part(arm,'t',0x3e8c75,s*1,5,0,20,12,22);
        part(arm,'c',c,s*1,0,0,21,2,23);
        part(arm,'s',gold,s*1,15,0,7,12);
      }
      orbit(r,3,34,c,d,'bell');
      part(right,'c',b,0,8,0,3.5,32);
      bell(right,0,21,0,1.75);r.style='mallet';
      break;
    case 'zephyr':
      r.style='twin';helm(r,h,armor,d,c);
      for(const s of sides){
        span(h,'d',c,2*s,1,10,s*19,12,-4,7,7);
        for(let i=0;i<4;i++){
          span(g,'d',i%2?d:ivory,s*10,16,-1,s*(20+i*2),17-i*3,-20,6,5);
        }
        const claw=s<0?right:left;
        for(const j of sides)span(claw,'d',j<0?armor:c,0,0,0,0,14*j,11,6,4);
      }
      span(h,'s',gold,0,-2,10,0,-7,22,10);
      hairFan(h,ivory);
      for(let i=-2;i<=2;i++){
        const x=i*6;
        span(g,'d',i%2?d:ivory,0,9,-4,x,-6+3*Math.abs(i),-40+Math.abs(i)*6,8,8);
      }
      for(const s of sides){
        span(h,'d',a,s*8,4,1,s*18,11,-18,10,5);
        span(h,'d',ivory,s*6,7,1,s*16,13,-19,5,3);
      }
      break;
    case 'prism':
      face(r,h,0xcca5f1,0xe9ddff,0x8343bf);hairLength(h,0xd9bbff);
      crown(h,9,10,armor,d);
      for(const s of sides){
        for(let i=0;i<3;i++){
          span(g,'d',[0x5cd8ef,c,a][i],s*6,6,-9,s*(19+i*6),40-i*9,-11,9,9);
          span(g,'d',ivory,s*7,8,-6,s*(19+i*6),40-i*9,-8,2,4);
        }
        const p=s<0?right:left;
        part(p,'d',d,0,11,5,12,19,12);
        part(p,'d',ivory,0,13,7,6,14,10);
      }
      // Eight suspended facets form a broken crystal skirt.
      r.scales=[];
      const spectrum=[0xff8fbb,0xfc87ee,0xaa8dff,0x69bbff,0x57f4ff,0x70fab8,0xffe984,0xff9494];
      for(let i=0;i<8;i++){
        const a=i*.25*PI,fin=group(g,10*sin(a),0,10*cos(a));
        r.scales.push(fin);
        fin.rotation.y=a;
        span(fin,'d',spectrum[i],0,8,-3,0,-14,7,10,7);
        span(fin,'d',ivory,0,6,-1,0,-12,9,2,3);
      }
      part(g,'d',a,0,27,-13,12,48,15);
      part(g,'d',d,0,27,-17,8,38,12);
      for(const s of sides){
        span(g,'d',d,s*4,14,-9,s*31,40,-18,10);
        span(g,'d',c,s*5,12,-10,s*39,24,-14,11);
      }
      orbit(r,4,28,d,c);r.style='fists';break;
    case 'grubnak':
      cloak(r);goblinHead(r,h,0x72a83c);crown(h,10,11,iron,d);
      r.flag=banner(g,0xd91f28,gold,21,58,-15);
      r.flag.scale.set(1.5,1.4,1.75);
      r.flag.rotation.y=-.12;
      part(g,'c',gold,21,58,-15,2,28,2,PI/2);
      span(g,'c',0x78361e,12,5,-12,21,34,-15,2.8);
      right.scale.setScalar(1.21);left.scale.setScalar(1.12);
      part(h,'t',0x343552,0,12,0,20,6,20);
      part(h,'d',d,0,16,0,12,8,12);
      for(const s of sides){
        part(h,'r',gold,s*17,-1,0,7,7,10);
        span(h,'s',ivory,s*6,-7,13,s*9,2,15,4.5);
      }
      r.bannerGlow=group(g,21,52,-15);
      for(let j=0;j<8;j++){
        const alpha=j*PI/4;
        span(r.bannerGlow,'d',j%2?gold:light,8*sin(alpha),8*cos(alpha),0,20*sin(alpha),20*cos(alpha),-1,6);
      }
      for(const {s,arm} of r.arms){
        part(arm,'t',armor,0,3,0,19,10,19,-s*.15);
        for(let i=0;i<3;i++)span(arm,'s',ivory,s*4,5,i*5-5,s*(8+i%2*3),14+i%2*4,i*6-5,4.7);
        part(arm,'o',gold,s*3,1,9,3);
      }
      part(right,'c',0x462530,0,8,0,3.5,34);
      part(right,'b',iron,-4,21,1,14,22,5,-.11);
      part(right,'d',silver,-10,21,1,8,28,6,-.11);
      part(right,'b',armor,-4,22,3,11,18,3,-.11);
      part(right,'o',ink,-6,28,4.6,4,4,1);
      gem(right,-4,19,5,6,gold,b);
      part(left,'c',c,0,5,1,8,7,8);
      span(left,'t',ivory,0,8,1,6,18,5,8);
      break;
  }
}

const rigs=new WeakMap();
const sat=x=>Math.max(0,Math.min(1,x));
// Gesture curves in bind-space: lean, turn, elevation, right/left arm
// pitch and shoulder flare. The engine owns impact times. Blending these
// offsets into the gait leaves moving casters' feet in rhythm.
const gestures={
  'blue-storm':[-.28,.42,3,1.75,.44,.46], forcefield:[.14,0,1,1.22,1.22,.3],
  'spirit-warriors':[-.1,0,6,.7,.7,1.35], 'rift-step':[.56,1.5,9,.5,1.6,.4],
  'dragon-flight':[.54,.28,0,.4,.4,.75], 'flame-ring':[.13,2.4,4,.83,.83,1.1],
  'dragon-shield':[-.17,-.32,1,.6,1.34,.11], 'sky-cleave':[.47,.91,20,1.67,.17,.4],
  'healing-tree':[-.25,.34,0,1.75,1.25,.1], treants:[.32,-.16,0,.73,.73,.76],
  bear:[-.27,.52,4,.92,1.83,.6], wolves:[.28,-.73,3,.25,1.26,.43],
  'rose-light':[-.17,.16,6,.6,1.3,.23], inspire:[-.34,0,8,1.64,1.64,.94],
  sanctuary:[.07,0,12,.44,.44,1.35], 'seraph-lance':[.32,1.15,3,1.42,.15,.24],
  'venom-arrow':[.18,.24,0,1,.42,.16], 'fan-arrows':[.04,-.77,6,1.15,.24,.33],
  'stun-bomb':[.39,-.77,3,.3,1.75,.32], 'long-shot':[-.23,.66,0,.87,.84,.13],
  'shield-bash':[.47,-.61,2,.33,1.24,.21], 'amethyst-guard':[-.13,-.65,0,.78,1.45,.09],
  'rampart-rush':[.7,-.35,4,0,.75,.58], 'royal-quake':[.5,.37,12,1.4,1.14,.32],
  heartseeker:[.12,.8,2,.96,.33,.4], 'cinder-dash':[.84,.27,4,.03,.03,.67],
  'execution-cut':[.2,-1.34,2,1.12,1.4,.1], 'flicker-strike':[.41,1.1,9,.85,.85,.8],
  'glacial-sweep':[.28,-1.15,1,1.18,0,.68], wingburst:[.72,.1,6,.18,.18,.4],
  'northern-inspire':[-.45,.3,11,2,1,.27], winterfall:[.4,1.06,18,1.53,.97,.22],
  screwshot:[.15,-.5,0,.24,1.1,.18], 'bolt-sentry':[.53,.73,1,1.1,.44,.14],
  'shock-mine':[.76,-.31,0,.35,.37,.16], overclock:[-.4,.24,2,1.45,1.4,.43],
  anchorline:[.35,.75,0,1.06,.04,.31], 'sea-legs':[-.22,-.44,4,.33,1.41,.73],
  undertow:[.24,-.75,0,.95,.95,.72], 'captains-wake':[.19,1.2,8,1.91,1,.25],
  'split-shot':[-.08,.1,0,.78,.78,.34], sidestep:[.48,1.5,6,.4,.3,.48],
  'steady-aim':[.03,.65,0,.82,.93,-.33], 'silver-volley':[-.24,0,2,.65,.65,.12],
  hourhand:[.28,.68,0,.97,.44,.22], 'time-ward':[.11,-.45,5,.61,1.34,.55],
  unwind:[-.4,-1.24,6,.5,.63,1.03], 'borrowed-seconds':[-.19,.18,12,1.95,1.21,.48],
  'rail-spike':[.32,.66,0,1.33,.35,.16], 'scrap-barrier':[-.12,0,2,.97,.97,-.2],
  'polarity-pulse':[.46,0,2,1.27,1.27,.48], 'lodestone-storm':[-.44,0,9,1.51,1.51,.7],
  'piercing-note':[.22,.34,3,.7,1,.19], 'sheltering-chime':[-.21,-.44,6,1.2,.84,.87],
  skipbeat:[.14,1.42,12,.54,1.1,.46], 'grand-finale':[-.32,.6,14,1.7,1.7,1.15],
  'spore-dart':[.23,.85,0,1.23,.37,.22], 'bramble-bed':[.64,.63,2,1.03,.48,.25],
  'marsh-remedy':[.12,-.81,1,.38,1.54,.76], 'bloom-tide':[-.42,0,7,1.7,1.7,.68],
  'bronze-peal':[.49,1.1,1,1,.16,.67], 'bell-guard':[-.1,0,0,1.17,1.17,-.13],
  'clapper-charge':[.67,.13,5,.12,.12,.48], 'great-silence':[-.34,.43,9,1.96,1.58,.58],
  'returning-quill':[.23,-1,3,1.24,.18,.76], 'wing-vault':[.63,.34,19,.11,.11,1.2],
  slipstream:[.73,.01,6,-.11,-.11,.52], 'gale-cross':[.12,.76,9,1.42,1.42,-.32],
  'facet-bolt':[.21,.53,2,1.23,.2,.68], 'mirror-veil':[.13,-.62,5,.21,1.32,.37],
  'glass-fault':[.43,0,3,.72,.72,.13], 'spectrum-cross':[-.33,0,13,1.5,1.5,1.2],
  'call-horde':[-.34,-.54,1,.24,1.33,-.21], 'warlord-command':[.2,.69,0,.91,.25,.06],
  'kings-landing':[.54,.75,21,1.4,.55,.4], 'great-horde':[-.43,-.22,4,1.96,1.48,.43]
};
export function makeModel(unit){
  const root=new T.Group(),body=group(root),hip=group(body,0,18,0),chest=group(hip);
  const id=unit.heroId||unit.subtype||unit.kind;
  root.name=id;
  const r={id,body,hip,chest,legs:[],arms:[],wings:[],orbits:[],fringe:[],eyes:[],rounds:[],tail:[],pace:0};
  if(unit.heroId)hero(r,unit);
  else if(unit.kind==='footman'||unit.kind==='archer'||id==='spirit'||id==='goblin')infantry(r,unit);
  else if(['bear','boar','wolf','maw','skybreaker'].includes(id))animal(r,unit);
  else if(['golem','treant','colossus'].includes(id))guardian(r,unit);
  else if(id==='spider')spider(r,unit);
  else if(id==='raptor'||id==='lizard')saurian(r,unit);
  else if(id==='troll')troll(r,unit);
  else if(id==='imp')imp(r,unit);
  else device(r,unit);
  r.base=(r.size||1)*(unit.scale||1);
  r.y=hip.position.y;
  r.blinkHeights=r.eyes.map(e=>e.scale.y);
  rigs.set(root,r);
  animateModel(root,unit,0);
  return root;
}

export function animateModel(root,u,time=0,game){
  const r=rigs.get(root);
  if(!r)return;
  const t=Number.isFinite(time)?time:0,now=game?.time??t,phase=(u.id||0)*1.374;
  const dt=r.last==null?0:Math.max(0,Math.min(.12,t-r.last));r.last=t;
  const alive=u.alive!==false,stun=!!u.status?.stun,recall=u.recallIn>0;
  const desired=u.moving&&alive&&!stun?1:0;
  r.pace+=(desired-r.pace)*(1-Math.exp(-20*dt));
  const run=r.pace,wave=sin(t*2.55+phase),gait=t*(r.stance?.[5]||(r.size<.8?13:r.size>1.2?7.2:10))+phase;
  const a=u.visualAction,age=now-(a?.startedAt??-1e4),p=sat(age/(a?.duration||.4));
  const casting=a?.kind==='cast'&&age>=0&&p<1,gesture=casting?gestures[a.abilityId]:null;
  const special=a?.impactAt>a?.startedAt&&age>=0&&p<1;
  const swing=alive&&!stun?(a?sin(PI*p**.72):sin(PI*sat((u.attackAnim||0)/.32))):0;
  const impact=special?a.impactAt-a.startedAt:0;
  const prep=special?sin(PI*sat(age/impact)):0;
  const attack=special?sin(PI*sat((age-impact)/Math.max(.12,a.duration-impact))):swing;
  const variation=Math.abs(Math.floor((a?.startedAt||0)*13)+(+u.id||0))%3;
  const mode=casting?0:variation;
  const hitAge=now-(u.visualHit?.at??-100),hit=hitAge<0?0:sin(PI*sat(hitAge/.24));
  const birth=u.visualSpawn;
  const grow=birth?sat((now-birth.at)/Math.max(.1,birth.duration||.6)):1;
  const fallen=alive?0:sat((now-(u.visualDeath?.at??now-.42))/.42);
  const win=game?.winner!=null&&game.winner===u.team,loss=game?.winner!=null&&!win;
  const joy=win?(sin(t*6.6)+1)*.5:0;
  const lift=r.hover?6+wave*2:0;
  const leap=gesture?gesture[2]*attack:a?.kind==='pounce'?9*attack:a?.kind==='sky-storm'?17*prep:0;
  const bob=run*(1.6-1.6*cos(2*gait))+(1-run)*wave*.45;
  const scale=r.base*(.06+.94*grow)*(1-.47*fallen);
  const stance=r.stance;
  if(stance)r.body.scale.set(scale*stance[0],scale*stance[1],scale*stance[2]);
  else r.body.scale.setScalar(scale);
  r.body.position.y=(lift+bob+leap+joy*7+sin(PI*grow)*11)*r.base*(1-fallen);
  r.body.rotation.z=fallen*1.48;
  r.hip.position.y=r.y-(stun?3:0)-(loss?4:0)-hit*1.5;
  const twist=(gesture?gesture[1]:mode===1?.8:mode===2?-.5:.34)*attack;
  r.chest.rotation.set(.09*run+(gesture?gesture[0]:.22)*attack-.24*hit-.24*prep+(loss?.45:0),twist+sin(gait)*run*.1,stun?.12*sin(t*26):.018*wave);
  if(stance){
    r.chest.rotation.x+=stance[3]*(1-attack)+.04*run;
    r.chest.rotation.y+=stance[4]*(1-attack);
    r.chest.rotation.z+=.055*run*sin(gait);
  }
  r.chest.position.z=attack*3-hit*2;
  if(r.head){
    r.head.rotation.set((r.quad?-.05:-.155)+.045*wave+(stun?.33:0)+.18*hit-.15*joy+(r.quad?.4*attack:0),
      -.6*twist-(stance?.[4]||0)*.72*(1-attack)+.105*sin(t*.94+phase)*(1-run),.05*sin(t*1.6+phase)+(stun?.23:0));
  }
  const blink=(t+phase)%4.47<.11||!alive;
  for(let i=0;i<r.eyes.length;i++)r.eyes[i].scale.y=r.blinkHeights[i]*(blink?.1:1);
  for(const {s,leg,knee,back} of r.legs){
    const walk=sin(gait)*s*(back?-1:1);
    leg.rotation.x=r.hover?.3+s*.22+.15*wave:walk*.62*run;
    if(knee)knee.rotation.x=(r.hover?.48:.06)+Math.max(0,walk)*.67*run;
    leg.position.y=Math.max(0,-cos(gait)*s*(back?-1:1))*2*run;
  }
  for(const {s,arm,elbow,fist,held} of r.arms){
    const main=s<0,both=r.style==='guns'||r.style==='twin'||r.style==='fists';
    const strikes=both?variation===1?s>0:variation===0?s<0:true:main;
    const flourish=(casting||strikes||r.style==='bow')?attack:0;
    const upcast=recall?1:0;
    const idle=-.15+.055*wave+run*.48*s*sin(gait);
    arm.rotation.x=idle-(gesture?gesture[main?3:4]*attack:.9*flourish)-.73*upcast-.8*prep-1.85*joy;
    arm.rotation.y=-s*(mode===1?.77:-.12)*flourish;
    if(r.id==='ember')arm.rotation.x+=.35*(1-attack)+.42*run;
    if(r.id==='zephyr')arm.rotation.x+=.59*run;
    if(r.id==='grubnak')arm.rotation.x+=.07*wave;
    if(r.id==='bulwark'&&!main)arm.rotation.x-=.37*(1-attack);
    arm.rotation.z=s*(.17+(stance?.[6]||0)+.028*wave+(r.hover?.23:0)+.29*upcast+.25*joy+(gesture?gesture[5]*attack:0));
    if(elbow)elbow.rotation.x=-.52-.22*flourish+.13*run-.2*upcast;
    if(fist&&held){
      // Wrists compensate for elbow flexion so the hand props stay upright.
      held.rotation.set(-arm.rotation.x-(elbow?.rotation.x||0)+.11,0,-s*.27);
      if(r.style==='music'){
        arm.rotation.x=-.45+(main?.34*attack:0);arm.rotation.z=-s*.25;
        elbow.rotation.x=-.92;
      }else if(r.style==='staff'){
        if(main){
          held.rotation.order='ZXY';
          held.rotation.z=.84+.04*wave-.17*flourish;
          held.rotation.x+=.14+.24*flourish-.35*upcast;
        }
      }
      else if(r.style==='guns'){
        arm.rotation.x-=.38;held.rotation.x+=.35-.24*flourish;
        if(u.magazine?.reloadRemaining>0)held.rotation.x-=1.2;
      }else if(r.style==='bow'){
        if(!main){arm.rotation.z=-.3;arm.rotation.x-=.68;if(elbow)elbow.rotation.x=-1;}
        held.rotation.z+=.55*flourish-.28;held.rotation.y=-1.42+.82*flourish;
      }else if(r.style!=='fists'&&(main||both)){
        if(r.id==='ember'){
          held.rotation.order='ZXY';held.rotation.z=s*(-.95+.4*flourish);held.rotation.y=.28*s;
        }
        if(r.id==='brinehook')held.rotation.y=-.33;
        if(r.id==='zephyr')held.rotation.y=s*.48;
        held.rotation.x+=1.4*flourish-.76*upcast;
        held.rotation.z+=s*((mode===2?.84:-.26)*flourish-.32);
      }
    }
  }
  for(const {s,g} of r.wings){
    const flap=sin(t*(r.id==='cadence'?7:3.3)+phase);
    g.rotation.y=s*(.4+.32*flap+.22*run-.28*attack);
    g.rotation.z=s*(.09*flap+.2*attack);
    if(r.id==='seraph')g.rotation.y=s*(.02+.21*flap+.14*run-.2*attack);
    if(r.id==='angel')g.rotation.y=s*(.38+.17*flap+.14*run-.15*attack);
    if(r.id==='dragon')g.scale.setScalar(u.attunement?.until>now?1.38:u.talents?.[18]?1.1:.92+.2*attack);
    if(r.id==='skybreaker')g.scale.setScalar(1.7+prep*.43);
  }
  for(const ring of r.orbits){
    ring.rotation.set(.14*wave,t*1.6+phase,.17+.12*wave);
    for(let i=0;i<ring.children.length;i++){
      const p=ring.children[i];p.position.y=3*sin(t*2+i*PI*.78);
      if(r.id==='ferrite')p.scale.setScalar(i<(u.resonance?.scrap??3)?1:.33);
    }
  }
  if(r.crest)r.crest.visible=!!u.talents?.[18]||u.attunement?.until>now||u.frenzyUntil>now;
  if(r.bannerGlow)r.bannerGlow.visible=u.frenzyUntil>now;
  if(r.head&&r.id==='grubnak'){
    const rally=a?.abilityId==='call-horde'||a?.abilityId==='great-horde';
    r.head.rotation.x-=rally?attack*.39:0;
    r.head.rotation.y+=rally?.4*attack:0;
  }
  if(r.polarity)r.polarity.material=paints.get(u.resonance?.polarity==='pull'?0xff494a:0x76fcff);
  for(let i=0;i<r.rounds.length;i++)r.rounds[i].visible=i<(u.magazine?.rounds??6);
  for(let i=0;i<r.fringe.length;i++)r.fringe[i].rotation.z=.14*sin(t*3+phase+i*.6);
  if(r.halo)r.halo.position.y=18+wave;
  if(r.clock)r.clock.rotation.z=-t*.15-2*attack;
  if(r.cape)r.cape.rotation.x=.12+.08*wave+.48*run+.1*attack;
  if(r.hem)r.hem.rotation.x=.08+.12*run;
  if(r.flag)r.flag.rotation.x=.12+.51*run+.08*sin(t*6);
  if(r.streamers)for(const {segment,s,i} of r.streamers){
    const ripple=sin(t*5+phase-i*.92);
    segment.rotation.x=(i===0?.74+.43*run:.04)+.22*ripple;
    segment.rotation.z=s*(.26+.14*cos(t*4+phase-i*.75));
  }
  if(r.chimes){
    r.chimes.rotation.y=.48*sin(t*2);
    r.chimes.position.y=19+4*wave;
  }
  if(r.winder)r.winder.rotation.z=t*2+attack*1.9;

  if(r.scales)for(let i=0;i<r.scales.length;i++){
    const shard=r.scales[i];
    shard.position.y=2.6*sin(t*2+i*1.7)+attack*5;
    shard.rotation.z=.1*wave+.18*attack;
  }
  if(r.lute)r.lute.rotation.z=.41+.07*wave+.23*attack;
  if(r.jaw)r.jaw.rotation.x=.08+.09*wave+.7*prep+.45*attack;
  if(r.tailBase)r.tailBase.rotation.y=.29*sin(t*2.7+phase)+.2*run;
  if(r.tail.length)for(let i=0;i<r.tail.length;i++){
    r.tail[i].rotation.y=.23*sin(t*3-i*.8+phase);
    r.tail[i].rotation.x=.1*sin(t*2.4-i*.64+phase);
  }
  if(r.spinner)r.spinner.rotation.y=t*1.5+phase;
  if(r.silk)for(const {g,elbow,joint,s,offset} of r.silk){
    // Adjacent pairs take turns carrying weight. Fold all legs before a jump.
    const beat=gait+offset+sin(gait*.5)*.23;
    g.rotation.y=s*(.17*run*sin(beat)+.023*wave);
    g.rotation.z=s*(Math.max(0,cos(beat))*.31*run-.35*prep);
    elbow.rotation.z=s*(.24*prep-.18*attack+.12*run*sin(beat));
    joint.rotation.x=.17*attack;
  }
  if(r.money)r.money.rotation.z=.18*wave+.42*sin(gait)*run;
  if(r.id==='raptor'||r.id==='lizard'){
    r.head.position.z=(r.id==='raptor'?8:13)+3*attack-3*prep;
    r.head.rotation.x+=.32*attack-.27*prep;
  }
  if(r.stone)r.stone.visible=!!(age>=0&&age<impact*.28&&a?.kind==='colossus-rock');
}

// Lane regiments and Grubnak's recruits share an economical three-joint
// gait. Head shapes and regalia are designed to read at lane scale.
function infantry(r,u){
  const {chest:g,hip}=r,gob=u.subtype==='goblin',spirit=u.subtype==='spirit';
  const role=u.goblinRole||u.regiment,brute=role==='brute',ranged=u.kind==='archer'||role==='slinger';
  const flag=u.team?0xf0436d:0x268dfb, under=u.team?0x622042:0x213d75;
  let a=spirit?0x75fffc:gob?0x76b23a:flag;
  const b=spirit?0x3f7ee5:gob?(u.temporary?0x91213d:0x604431):under;
  const c=gob?(u.armored?gold:iron):u.team?gold:silver;
  const elite=role==='elite'||role==='siege';
  r.size=brute?.74:elite?.67:spirit?.64:gob?.43:.49;
  r.hover=spirit;
  if(role==='siege'){
    r.hip.position.y=10;
    part(g,'b',under,0,2,0,31,15,36);
    part(g,'t',iron,0,15,0,36,18,32);
    part(g,'c',flag,0,18,0,30,5);
    part(g,'c',iron,0,20,15,17,40,17,0,1.42);
    part(g,'c',c,0,22,30,20,9,20,0,1.42);
    part(g,'c',ink,0,23,35,13,2,13,0,1.42);
    for(const s of sides)for(const z of [-12,12]){
      part(g,'c',ink,s*16,0,z,19,7,19,PI/2);
      part(g,'c',c,s*19,0,z,13,3,13,PI/2);
    }
    banner(g,a,c,0,52,-16);return;
  }
  part(g,'t',b,0,6,0,20,18,17);
  part(g,'o',gob&&!u.armored?b:spirit?a:c,0,13,0,24,19,20);
  part(g,'t',flag,0,16,0,25,6,21);
  if(gob)part(g,'c',u.armored?gold:ink,0,6,0,21,3,18);
  const h=r.head=group(g,0,30,1);
  if(gob){
    goblinHead(r,h,a,true);
    if(brute||u.armored||role==='shield'){
      part(h,'o',c,0,8,0,32,15,25);
      part(h,'c',ink,0,5,0,31,2,26);
      part(h,'s',flag,0,17,0,9,16);
    }else if(role==='shaman'){
      part(h,'t',0x733ba0,0,8,0,32,6,24);part(h,'s',0xdd63e4,0,17,0,24,23);
    }else if(role==='drummer')hairFan(h,0xe5451b);
    else part(h,'c',flag,0,6,0,26,4,22);
  }else{
    part(h,'o',a,0,0,0,30,29,28);
    part(h,'o',ink,0,-1,6,24,18,19);
    for(const s of sides)eye(r,h,s*4,-.4,14.9,4.8,4.6,spirit?a:ivory);
    if(role==='mage'){
      part(h,'t',gold,0,6,0,43,4,40);
      part(h,'s',flag,0,17,0,29,28);
    }else if(spirit){
      part(h,'r',a,0,19,0,25,25,39,0,PI/2);
      longEars(h,a,ivory);
    }else if(ranged){
      part(h,'s',flag,0,10,-7,24,24,24,0,-1.34);
      part(h,'o',under,0,-7,7,25,11,21);
    }else{
      part(h,'t',c,0,8,0,32,10,31);
      part(h,'t',c,0,-7,10,18,9,12,PI);
      part(h,'o',flag,0,15,-4,9,16,25,0,.62);
      if(u.team)for(const s of sides)span(h,'s',c,s*9,8,0,s*19,17,-3,8);
      if(elite)crown(h,12,10,gold,a);
    }
  }
  if(role==='standard')r.flag=banner(g,flag,c,9,57,-11);
  for(const s of sides){
    const leg=group(hip,5*s,0,0);r.legs.push({s,leg});
    part(leg,'c',b,0,-7,0,8,15);
    part(leg,'o',ink,0,-13,2,10,10,14);
    const arm=group(g,11*s,14,0),fist=group(arm,0,-13,0),held=group(fist,0,0,2);
    r.arms.push({s,arm,fist,held});
    part(arm,'c',gob?a:b,0,-6,0,8,13);
    part(arm,'o',brute||elite?gold:flag,0,0,0,13,12,15);
    part(fist,'o',gob?a:ink,0,0,0,10);
    if(role==='drummer')span(held,'c',gold,0,0,0,-s*5,4,10,2);
    else if(s<0){
      if(role==='shaman'||role==='mage'){
        r.style='staff';staff(held,role==='mage'?a:0xd2ff68,gold);
      }else if(role==='slinger'){
        part(held,'c',b,0,0,0,3,16);
        for(const dir of sides)span(held,'t',ivory,0,7,0,dir*8,17,0,3);
        part(held,'o',iron,0,13,0,9);
      }else if(ranged){r.style='bow';bow(held,b,c);}
      else if(brute){
        part(held,'c',b,0,4,0,4,28);
        part(held,'p',iron,0,18,0,23);
        for(let i=-1;i<=1;i++)part(held,'s',silver,6*i,28,0,5,11,5,-i*.45);
      }else{
        part(held,'d',spirit?a:silver,0,elite?17:12,0,elite?14:8,elite?36:26,5);
        part(held,'b',c,0,3,0,14,3,4);
      }
    }else if(role==='shield'||elite)shield(held,b,c,flag);
    else if(!ranged&&!gob&&role!=='mage'){
      part(held,'d',c,0,0,3,22,28,9);
      part(held,'d',flag,0,0,5,16,22,8);
    }
  }
  if(role==='drummer'){
    part(g,'c',0xaa4d32,0,6,15,24,14);
    part(g,'c',ivory,0,13,15,25,2);
    part(g,'c',gold,0,0,15,25,2);
  }
}

function animal(r,u){
  const {chest:g,hip,id}=r;
  const wolf=id==='wolf',boar=id==='boar',serpent=id==='skybreaker',maw=id==='maw',boss=maw||serpent;
  r.quad=true;r.hover=serpent;
  r.size=serpent?1.55:maw?1.48:boar?.78:wolf?.72:1.08;
  const a=serpent?0x7d52bf:maw?0x1a8588:boar?0x984934:wolf?(u.kind==='summon'?0x528d9e:0x546084):0x8c593e;
  const b=serpent?0x48277d:maw?0x164660:boar?0x492a39:wolf?0x282446:0x503138;
  const c=serpent?0x69efff:maw?0x8dffbc:boar?0xffac55:wolf?0xb5edff:0xffd59c;
  const mark=u.team===0?0x3db0ff:u.team===1?0xff527a:c;
  r.hip.position.y=serpent?30:18;
  part(g,'o',a,0,4,-1,boss?39:26,boss?31:25,44);
  part(g,'o',boss?b:a,0,8,8,boss?37:30,29,31);
  if(wolf||boss)part(g,'o',c,0,1,13,22,24,17);
  for(let i=0;i<(boss?6:4);i++){
    span(g,'s',i%2?b:(boss?mark:a),0,16,15-i*6,0,(boss?38:28)-i*1.9,6-i*6,boss?13:9);
  }
  const h=r.head=group(g,0,boss?15:10,boss?19:17);
  part(h,'o',a,0,0,0,boss?42:26,boss?28:23,boss?34:23);
  if(boss){
    r.jaw=group(h,0,-5,3);
    part(h,'o',a,0,0,12,34,14,26);
    part(r.jaw,'o',c,0,-5,9,33,8,22);
    part(r.jaw,'o',0x87273d,0,-2,11,29,4,20);
    for(let i=-3;i<=3;i++){
      part(h,'s',ivory,i*4,-5,22-i*i*.4,3,8,3,PI);
      part(r.jaw,'s',ivory,i*4,-2,20-i*i*.4,3,6);
    }
    gem(h,0,9,11,10,mark);
  }else{
    part(h,'o',wolf?c:boar?0xd48672:0xdd975b,0,-3,9,boar?17:13,12,12);
    part(h,'o',ink,0,-1,14,boar?11:7,5,4);
  }
  for(const s of sides){
    const q=boss?1.44:1;
    part(h,'o',ink,s*(boss?12:6.7),boss?7:2,boss?13:9,8*q,6*q,6,s*.32);
    eye(r,h,s*(boss?11.5:6),boss?7:2,boss?15.45:11.45,5*q,3.6*q,u.team>=0?mark:0xffd052);
    part(h,'o',ink,s*(boss?11:5.6),boss?7:2,boss?16.45:12.45,1.6*q,3*q,1.1);
    if(!boar&&!wolf&&!boss)part(h,'o',b,s*9,10,-3,10,10,6);
    else{
      span(h,'s',boss?mark:a,s*8,6,1,s*(boss?23:14),boss?21:18,-8,boss?11:9);
      span(h,'s',b,s*8,6,3,s*(boss?22:13),boss?20:16,-4,5);
    }
    if(boar)span(h,'s',ivory,s*7,-7,10,s*13,5,15,5);
    if(boss){
      part(h,'o',ink,s*5,5,21,4,2,3);
      for(let j=0;j<3;j++)span(h,'d',j%2?mark:a,s*12,6-j*6,0,s*31,17-j*10,-9,11,8);
      if(serpent)wings(r,s,'feather',a,c);
    }
    if(!serpent)for(const back of [true,false]){
      const leg=group(hip,s*(boss?14:9),0,back?-12:12);
      r.legs.push({leg,s,back});
      part(leg,'t',b,0,-6,0,10,18,12,PI);
      part(leg,'o',a,0,-13,3,11,10,14);
      if(boss){
        part(leg,'o',a,0,1,0,15,19,16);
        for(let j=-1;j<=1;j++)span(leg,'s',ivory,j*3,-13,7,j*4,-16,13,3.5);
      }
    }
  }
  if(u.leader||u.siege)part(g,'c',mark,0,8,14,boss?39:31,4,boss?34:29,0,PI/2);
  let prev=g;
  const n=serpent?7:maw?4:2;
  for(let i=0;i<n;i++){
    const joint=group(prev,0,i?0:5,i?-9:-16),w=(boss?20:9)*(1-i/n);
    part(joint,'o',i%2?b:a,0,0,-5,w,w,17);
    if(boss)span(joint,'s',mark,0,w*.35,0,0,w*.8,-10,w*.55);
    if(i===n-1)span(joint,'s',c,0,0,0,0,6,-17,boss?11:6);
    prev=joint;r.tail.push(joint);
  }
}

function guardian(r,u){
  const {chest:g,hip,id}=r,tree=id==='treant',boss=id==='colossus';
  r.size=boss?1.43:tree?.91:.75;r.style='fists';
  const a=tree?0x9e6033:0x657575,b=tree?0x623434:0x344353,c=tree?0x78c937:0x48864a;
  const d=u.team===0?0x41d2ff:u.team===1?0xff6a7e:0xd3ff5a;
  part(g,'p',a,0,12,0,38,35,28);
  part(g,'p',b,0,4,0,33,20,24);
  gem(g,0,14,13,13,d,b);
  const h=r.head=group(g,0,29,5);
  part(h,'p',b,0,0,0,30,24,22);
  part(h,'p',a,0,-5,3,22,15,21);
  part(h,'o',ink,0,2,8,22,10,8);
  for(const s of sides){
    eye(r,h,s*5,2,11,6,3.4,d);
    const leg=group(hip,s*8,0,0);r.legs.push({leg,s});
    part(leg,'p',b,0,-4,0,16,17,15);
    part(leg,'p',a,0,-11,1,19,16,23);
    const arm=group(g,s*17,20,0),elbow=group(arm,0,-13,0);
    r.arms.push({s,arm,elbow});
    part(arm,'p',b,0,-8,0,15,23,16);
    part(arm,'p',a,s*3,0,0,26,24,26);
    part(arm,'p',c,s*4,6,-2,25,17,25);
    part(elbow,'p',a,0,-10,1,20,24,24);
    if(boss||tree){
      for(let i=0;i<3;i++){
        const x=s*(i*6-2);
        span(arm,'t',a,x,11,0,x*1.5,19+i*3,0,4);
        part(arm,'p',i%2?c:0x7aba36,x*1.5,20+i*3,0,14,15,13);
      }
      span(h,'s',tree?a:d,s*7,3,0,s*15,19,-5,8);
      for(let i=-1;i<=1;i++)part(elbow,'p',b,i*5,-15,7,7,14,9);
    }
    if(s===-1&&boss)r.stone=part(elbow,'p',a,0,-19,9,26);
  }
  part(h,'p',c,0,9,-1,32,16,26);
  if(tree||boss)part(h,'p',0x83bc34,-2,16,-3,23,15,21);
}

function device(r,u){
  const {chest:g,hip,id}=r,shard=id==='prism-pylon',mine=id==='mine';
  hip.position.y=3;
  const mark=u.team?0xff477c:0x39c9ff;
  part(g,'t',ink,0,2,0,mine?21:29,9);
  part(g,'c',mark,0,5,0,mine?19:25,3);
  if(shard){
    r.spinner=group(g,0,20,0);
    part(r.spinner,'d',0xe8a2ff,0,0,0,22,34,21);
    for(let i=0;i<4;i++)part(r.spinner,'d',i%2?mark:ivory,10*sin(i*PI/2),0,10*cos(i*PI/2),4,19);
  }else if(mine){
    part(g,'o',0xc35521,0,7,0,17,7,17);
    part(g,'o',light,0,10,0,7,4);
  }else{
    part(g,'c',silver,0,10,0,7,12);
    part(g,'o',0xef7625,0,17,0,23,22,22);
    part(g,'c',iron,0,17,10,13,18,13,0,PI/2);
    part(g,'c',mark,0,17,19,10,2,10,0,PI/2);
    part(g,'c',gold,0,25,0,15,6);
  }
}

// Dens can repopulate with a different family of creatures. Each has a
// different body plan so the new occupants are identifiable from above.
function spider(r,u){
  const {chest:g,hip}=r,base=0x412869,edge=0x9651ca,shell=0x62e3ed,eyeLight=0xff70b0;
  r.size=.77;r.hip.position.y=13;r.quad=true;r.silk=[];
  part(g,'o',base,0,3,-7,29,25,29);
  part(g,'p',edge,0,6,-11,27,24,24);
  part(g,'d',shell,0,16,-11,12,17,14);
  if(u.leader)part(g,'r',gold,0,16,-11,20,20,32,0,PI/2);
  const h=r.head=group(g,0,2,10);
  part(h,'o',ink,0,0,0,26,19,21);
  for(const s of sides){
    span(g,'d',shell,s*4,10,-12,s*14,21,-16,8);
    eye(r,h,s*4.3,1,9.7,6,7,eyeLight);
    eye(r,h,s*9,4,6.5,3,3,shell);
    eye(r,h,s*4,6,7.2,3,3,shell);
    span(h,'s',ivory,s*6,-2,8,s*3,-11,12,4.5);
    for(let i=0;i<4;i++){
      const leg=group(hip,s*7,0,i*5-10);
      const z=(i-1.5)*7,side=(i===0||i===3)?10:15;
      span(leg,'t',edge,0,0,0,s*side,10,z,6);
      const elbow=group(leg,s*side,10,z);
      part(elbow,'p',shell,0,0,0,6);
      span(elbow,'t',base,0,0,0,s*7,-14,z*.5,5.6);
      const joint=group(elbow,s*7,-14,z*.5);
      span(joint,'s',edge,0,0,0,-s*3,-10,z*.36,4);
      r.silk.push({g:leg,elbow,joint,s,offset:(i%2)*PI+s*PI*.5});
    }
  }
}

function saurian(r,u){
  const {chest:g,hip}=r,bird=r.id==='raptor';
  const scale=bird?0x2e6ecc:0xdd4520,dark=bird?0x1b2845:0x841832;
  const feather=bird?0x53dff9:0xff941e,belly=bird?ivory:light;
  r.size=bird?.76:.71;hip.position.y=bird?19:13;r.quad=true;
  part(g,'o',scale,0,3,-1,24,24,35);
  part(g,'o',belly,0,1,5,18,18,29);
  if(bird)span(g,'t',scale,0,6,6,0,26,5,17);
  const h=r.head=group(g,0,bird?25:10,bird?8:13);
  part(h,'o',scale,0,0,0,25,21,23);
  part(h,'o',scale,0,-2,9,18,12,20);
  part(h,'o',dark,0,-5,10,17,6,18);
  r.jaw=group(h,0,-5,3);
  part(r.jaw,'o',belly,0,-3,5,16,6,19);
  for(const s of sides){
    part(h,'o',ink,s*7,2,7,9,7,6,s*.3);
    eye(r,h,s*7,2,9.8,5.5,5,gold);
    part(h,'o',ink,s*6.9,2,10.8,1.45,4,1);
    part(h,'o',ink,s*3,.5,17,2.2,2,2);
    span(h,'s',ivory,s*6,-4,13,s*6,-10,14,3.3);
    span(h,'d',feather,s*7,5,-3,s*16,14,-12,8,7);
    for(let i=0;i<(bird?1:2);i++){
      const back=i===0,leg=group(hip,s*9,0,back?(bird?-3:-10):10);
      r.legs.push({leg,s,back});
      part(leg,'o',scale,0,-2,0,11,15,15);
      const y=bird?-16:-10;
      span(leg,'t',dark,0,-4,2,0,y,0,7);
      part(leg,'o',feather,0,y,3,9,7,12);
      for(const j of [-1,0,1])span(leg,'s',ivory,j*2,y,5,j*3,y-3,12,2.7);
    }
    if(bird){
      const arm=group(g,s*9,10,4);r.arms.push({s,arm});
      span(arm,'o',scale,0,0,0,s*5,-4,-12,10);
      for(let j=0;j<3;j++)span(arm,'d',j%2?belly:feather,s*3,-4,1,s*(9+j*2),-3+j*4,-15,5);
    }else for(let i=0;i<3;i++)span(g,'d',feather,s*6,6,5-i*5,s*16,13,2-i*6,6);
  }
  if(u.leader)part(h,'r',gold,0,6,0,26,26,43,0,PI/2);
  for(let j=0;j<4;j++){
    span(h,'s',j%2?feather:gold,0,7,-3*j,0,16-j*2,-9-j*4,7);
    if(!bird)span(g,'d',j%2?gold:feather,0,12,6-j*5,0,25-j*2,1-j*6,9);
  }
  let prev=g;
  for(let j=0;j<4;j++){
    const link=group(prev,0,j?0:2,j?-8:-13);
    part(link,'o',j%2?scale:dark,0,0,-4,15-j*3,14-j*2.7,16);
    if(j===3)for(let i=-1;i<=1;i++)span(link,'d',i?feather:gold,0,0,-5,i*6,4,-22,7);
    prev=link;r.tail.push(link);
  }
}

function troll(r,u){
  const {chest:g,hip}=r,a=0x428575,b=0x1f4649,c=0xa3c652;
  r.size=.81;r.style='fists';
  part(g,'o',a,0,8,0,38,36,29);
  part(g,'o',0x89bc86,0,4,6,28,26,23);
  part(g,'t',b,0,-1,0,36,9,30);
  part(g,'c',0x784336,0,2,0,36,6,33);
  gem(g,0,2,16,8,c);
  const h=r.head=group(g,0,22,7);
  part(h,'o',a,0,0,0,31,25,27);
  part(h,'o',0x689659,0,-5,4,29,15,27);
  part(h,'o',0x472b3c,0,-4,16,19,5,4);
  part(h,'o',0x719d61,0,1,14,9,8,9);
  for(const s of sides){
    span(h,'s',a,s*10,1,1,s*22,7,-3,10);
    part(h,'o',ink,s*6,4,11,8,5,3,s*.4);
    eye(r,h,s*6,4,12,5,4,gold);
    span(h,'s',ivory,s*8,-7,15,s*13,4,18,5);
    const leg=group(hip,s*10,0,0);r.legs.push({s,leg});
    part(leg,'t',b,0,-5,0,12,14,13,PI);
    part(leg,'o',a,0,-13,2,13,10,19);
    const arm=group(g,s*17,16,1),elbow=group(arm,0,-12,0);
    r.arms.push({s,arm,elbow});
    part(arm,'o',a,0,-4,1,15,23,18);
    part(arm,'o',b,s*2,2,0,19,12,22);
    part(elbow,'t',a,0,-6,0,15,16);
    part(elbow,'c',0x93513b,0,-9,0,16,5);
    part(elbow,'o',a,0,-17,2,17,15,18);
    for(let i=0;i<3;i++)span(arm,'d',i%2?b:c,0,5,i*4-5,s*(8+i*2),13-i*3,-7+i*5,8);
  }
  hairFan(h,c,8);
  if(u.leader)crown(h,10,12,0xc67b2a,c);
}

function imp(r,u){
  const {chest:g,hip}=r;
  r.size=.53;r.hover=true;
  part(g,'o',0x7e262a,0,9,0,24,28,18);
  part(g,'c',gold,0,6,0,25,6,19);
  gem(g,0,6,10,9,0x70fcff);
  const h=r.head=group(g,0,30,0);
  part(h,'o',0xe88a23,0,0,0,32,30,28);
  part(h,'o',ink,0,-4,8,26,18,17);
  part(h,'o',ivory,0,-7,15,12,4,3);
  for(const s of sides){
    eye(r,h,s*5,-1,16,6,8,light);
    span(h,'s',gold,s*10,0,1,s*24,12,-5,10);
    span(h,'t',ink,s*9,8,-1,s*16,16,-4,7);
    span(h,'s',gold,s*16,16,-4,s*14,23,-2,5);
    const leg=group(hip,s*5,0,0);r.legs.push({s,leg});
    part(leg,'t',0x7e262a,0,-7,0,9,14);
    part(leg,'o',ink,0,-13,2,11,10,15);
    const arm=group(g,s*13,14,0);r.arms.push({s,arm});
    part(arm,'t',0x7e262a,0,-6,0,8,15);
    part(arm,'o',gold,0,-13,0,11);
    if(s===-1){
      r.money=group(arm,0,-13,1);
      part(r.money,'o',0x854521,0,-8,2,20,20,22);
      part(r.money,'c',gold,0,-1,2,15,4,15);
      part(r.money,'c',gold,0,-7,12,10,2,10,0,PI/2);
    }
    wings(r,s,'bat',0xb64925,gold);
  }
  if(u.leader)crown(h,12,10,0xb96923,0xff6541);
  else gem(h,0,6,13,7,0xa7edff);
}
