import { WAYPOINTS, riverX } from './waypoints.mjs';
// The Shattered Kingdoms. Map logic stays in WORLD; the renderer only decorates it.
// One albedo atlas for the ground and one vertex-coloured draw per visible scenery
// cell. This keeps the same painted map in the downloadable and browser builds.
import * as THREE from './three.mjs';
import { WORLD, RULES, lanePoint, segmentDistance } from './data.mjs';

const {width: W, height: H} = WORLD;
const TAU = Math.PI * 2, {sin, cos} = Math;
const azure={stone:'#bccedd', shade:'#526d85', roof:'#2866a4', flag:'#2696dd', light:'#70f7ff', metal:'#ffcc6d', dark:'#2e4665'};
const rose={stone:'#997688', shade:'#5f445d', roof:'#922948', flag:'#ee4058', light:'#ff9e8a', metal:'#f8a95e', dark:'#382f48'};
const kingdom = team => team ? rose : azure;
const points = [{x:WORLD.river[0].x,y:0}, ...WORLD.river, {x:WORLD.river.at(-1).x,y:H}];
const roads = WORLD.lanes.flatMap(lane=>lane.points.slice(1).map((b,i)=>[lane.points[i],b]));
function inRoad(x,z,r){
  return roads.some(([a,b])=>segmentDistance(x,z,a,b)<r);
}
function inCourt(x,z,r=245) {
  return WORLD.bases.some(base=>Math.hypot(base.x-x,base.y-z)<r);
}
function seeded(seed) {
  return ()=>{seed=(Math.imul(seed,1664525)+1013904223)>>>0;return seed/4294967296;};
}
function structures(){
  const result=[];
  WORLD.bases.forEach(({x,y},team)=>{
    result.push({x,y,team,kind:'core',tier:0});
    for (const lane of WORLD.lanes) for(const tier of [0,1]){
      const t=tier ? .13 : .31;
      result.push({...lanePoint(lane.id,team?1-t:t),team,kind:'tower',tier,lane:lane.id});
    }
  });
  return result;
}

function paintGround(forts) {
  const canvas=document.createElement('canvas');
  canvas.width=2048; canvas.height=Math.round(H*canvas.width/W);
  const c=canvas.getContext('2d',{alpha:false});
  c.scale(canvas.width/W,canvas.height/H);
  const random=seeded(137), pick=a=>a[Math.floor(random()*a.length)];
  function oval(x,y,w,h,color,a=0) {
    c.fillStyle=color;c.beginPath();c.ellipse(x,y,w,h,a,0,TAU);c.fill();
  }
  function stroke(path, color, w){
    c.strokeStyle=color;c.lineWidth=w;c.lineCap=c.lineJoin='round';
    c.beginPath();path.forEach(({x,y},i)=>i?c.lineTo(x,y):c.moveTo(x,y));c.stroke();
  }
  function ring(x,y,r,color,w){
    c.beginPath();c.strokeStyle=color;c.lineWidth=w;c.arc(x,y,r,0,TAU);c.stroke();
  }
  function wash(x,y,r,color,ratio=1) {
    c.save();c.translate(x,y);c.scale(1,ratio);
    const g=c.createRadialGradient(0,0,0,0,0,r);
    g.addColorStop(0,color);g.addColorStop(.5,color+'99');g.addColorStop(1,color+'00');
    c.fillStyle=g;c.fillRect(-r,-r,r*2,r*2);c.restore();
  }
  function compass(x,y,r,base,trim) {
    oval(x,y,r,r,base);ring(x,y,r,trim,3);ring(x,y,r*.84,trim,1.8);
    c.save();c.translate(x,y);
    for(let i=0;i<8;i++) {
      c.rotate(TAU/8);
      c.beginPath();c.moveTo(-.12*r,-r*.41);c.lineTo(0,-r*(i%2?.99:.73));
      c.lineTo(.12*r,-r*.41);c.lineTo(0,-r*.3);c.closePath();c.stroke();
    }
    ring(0,0,r*.31,trim,3);c.restore();
  }
  // Top ridge, sunlit valley, blue-green wetland.
  const gradient=c.createLinearGradient(0,0,0,H);
  ['#41596c','#629578','#75a75d','#629853','#598963','#387575','#244f61'].forEach((color,i)=>gradient.addColorStop(i/6,color));
  c.fillStyle=gradient;c.fillRect(0,0,W,H);
  const moss=['#517a63','#95bf66','#718d50','#b6bb68','#458363','#4c9090','#366458'];
  c.globalAlpha=.39;
  for(let i=0;i<320;i++)wash(random()*W,random()*H,random()*180+62,pick(moss),.66);
  c.globalAlpha=1;
  for(let i=0;i<4900;i++){
    const z=random()*H,x=random()*W,size=random()*26+4;
    oval(x,z,size,.31*size,pick(['#cee86818','#fff49513','#24425313','#173d4c0d']),random()-.5);
  }
  // Frost spills below the mountains; rippled sand borders the tidal flats.
  for(let i=0;i<48;i++){
    const x=random()*W;
    wash(x,-15,100+random()*163,'#c0d4de',.69);
    wash(x,H+42,134+random()*65,'#9eab81',.67);
  }
  for(let i=0;i<210;i++) {
    const x=random()*W,y=random()*240;
    oval(x,y,5+random()*14,2+random()*4,'#b6d0ba40',-.4);
    oval(W-x,H-y*.59,12+random()*22,2+random()*2,'#cee7ba22');
  }
  for(const x of [440,830,1195,2005,2370,2760]){
    const z=193+Math.abs(x-W/2)*.054;
    wash(x,z,140,'#495c69',.56);
  }
  for(let i=0;i<18;i++){
    const x=90+i*174,y=H-70-random()*136;
    if(Math.abs(riverX(y)-x)<134)continue;
    wash(x,y,128,'#bdab77',.52);
    oval(x,y,40+random()*25,15+random()*10,'#6bb4b280',-.21);
    oval(x-6,y,36,12,'#31859a90',-.23);
  }
  // Worn trails connect camp entrances with the river crossings.
  for(const {x,y,type,team} of WORLD.camps){
    const road=[{x,y},{x:x+(team?-105:105),y:y+12},{x:1600,y:y<1100?705:1495}];
    stroke(road,'#95af6e44',76);stroke(road,'#c2b56f39',46);
    wash(x,y,157,'#334d42');wash(x,y,112,{boar:'#aa8754',wolf:'#638975',golem:'#73898b'}[type]);
    for(let j=0;j<28;j++){
      const a=j*TAU/28;
      oval(x+cos(a)*91,y+sin(a)*91,7+random()*5,3+random()*2,'#d4d89a57',a+1.57);
    }
    if(type==='golem')compass(x,y,63,'#4b766d','#92cca0');
  }
  for(const {x,y,r} of WORLD.brush){
    wash(x,y,r*1.28,'#245940');ring(x,y,r,'#aad56891',3);
  }
  stroke(points,'#73bf9660',202);stroke(points,'#bea775',162);stroke(points,'#458c85',149);
  for(let i=0;i<500;i++){
    const y=random()*H,x=riverX(y)+(60+random()*30)*(i%2?1:-1);
    oval(x,y,5+random()*6,7+random()*16,pick(['#88bc665e','#71a25a85','#569c84b8','#397f7c57']),.32);
  }
  for(const {x,y,type} of WORLD.beastPits){
    const moss=type==='colossus';
    wash(x,y,209,moss?'#466346':'#27677a');
    compass(x,y,126,moss?'#537e66':'#467583',moss?'#b3da89':'#9ee0cf');
    ring(x,y,139,'#283d5084',9);
  }
  // Chamfered paving with broad broken colour, bevel highlights and recessed grout.
  function slab(x,y,w,h,color) {
    const k=3+random()*3;
    c.beginPath();c.moveTo(x+k,y);c.lineTo(x+w-4,y);c.lineTo(x+w,y+4);c.lineTo(x+w,y+h-k);
    c.lineTo(x+w-k,y+h);c.lineTo(x+4,y+h);c.lineTo(x,y+h-4);c.lineTo(x,y+k);
    c.closePath();c.fillStyle=color;c.fill();
    c.beginPath();c.moveTo(x+1,y+h-5);c.lineTo(x+1,y+k);c.lineTo(x+k,y+1);c.lineTo(x+w-5,y+1);
    c.strokeStyle='#fff5c437';c.lineWidth=2;c.stroke();
    if(random()<.17)stroke([{x:x+w*.46,y},{x:x+w*.4,y:y+h*.3},{x:x+w*.43,y:y+h*.51}],'#2d354538',1.7);
  }
  const paving=[
    ['#8f999d','#819091','#90a59f','#85989c','#a1a89f'],
    ['#bcae87','#b1a380','#baab8b','#b0a58c','#b5a98c'],
    ['#aa955f','#9e9163','#a99569','#a6966c','#bbab72']
  ];
  for(const {id,points:path} of WORLD.lanes){
    stroke(path,'#1c343c34',169);stroke(path,'#d5cb845c',152);
    stroke(path,['#5d786f','#847951','#787245'][id],134);
    stroke(path,['#708283','#928669','#8b7a50'][id],115);
    for(let i=1;i<path.length;i++){
      const a=path[i-1],b=path[i],d=Math.hypot(b.y-a.y,b.x-a.x);
      c.save();c.translate(a.x,a.y);c.rotate(Math.atan2(b.y-a.y,b.x-a.x));
      for(let j=-2;j<=2;j++){
        const length=j%2?39:48;
        for(let p=(j%2?-6:5);p<d;p+=length) {
          if(Math.abs(j)===2&&random()<.19)continue;
          if(random()<.28&&id===2)continue;
          slab(p,j*22-10,length-2,20,pick(paving[id]));
        }
      }
      for(const side of [-1,1]) for(let p=0;p<d;p+=28){
        if(random()>.27)slab(p,side*59-5,25,11,pick(paving[id]));
        if(random()>.5)oval(p,side*(53+random()*23),13+random()*10,6+random()*4,'#65874d73');
      }
      c.restore();
    }
  }
  WORLD.bases.forEach(({x,y,well},team)=>{
    const k=kingdom(team), dark=team?'#62536a':'#738795', pale=team?'#bd8a89':'#c0d6d1';
    wash(x,y,335,team?'#82506a':'#50798d');
    c.save();c.beginPath();c.arc(x,y,231,0,TAU);c.clip();
    c.fillStyle=dark;c.fillRect(x-250,y-250,500,500);
    c.translate(x,y);c.rotate(Math.PI/4);
    for(let i=-7;i<=7;i++)for(let j=-7;j<=7;j++)
      slab(38*i,38*j,36,36,pick(team?['#856f7e','#917780','#7e6d80']:['#96aab2','#a8b5b5','#95a7ad']));
    c.restore();ring(x,y,231,k.dark,10);ring(x,y,233,k.metal,2);
    ring(x,y,200,dark,14);ring(x,y,200,pale,3);
    c.save();c.translate(x,y);
    for(let i=0;i<24;i++){
      c.rotate(TAU/24);c.fillStyle=k.dark;c.fillRect(-7,-222,14,17);
      c.fillStyle=k.metal;c.fillRect(-3,-220,6,11);
    }
    c.restore();
    compass(x,y,93,k.shade,k.metal);
    ring(well.x,well.y,RULES.wellRadius,k.light+'9a',3);
    wash(well.x,well.y,109,team?'#a64a67':'#307899');compass(well.x,well.y,62,k.roof,k.light);
  });
  for(const {x,y,team,kind} of forts){
    const core=kind==='core', r=core?58:41;
    if(!core)compass(x,y,r+11,kingdom(team).dark,kingdom(team).metal);
    wash(x+10,y-5,r*1.45,'#283146',.79);
    oval(x+r*.52,y-r*.42,r*1.08,r*.82,'#131a3249',-.55);
    oval(x+r*.88,y-r*.79,r*.75,r*.58,'#1c274628',-.55);
  }
  // Painted contact shadows stay stable as the view scrolls and cost no shadow map.
  c.globalAlpha=.69;
  for(const {x,y,r} of WORLD.obstacles){
    wash(x+13,y-6,r*2.4,'#183b43',.79);wash(x,y,r*1.5,'#112c3a',.81);
    oval(x+r*.66,y-r*.58,r*1.37,r*.87,'#13263c7d',-.55);
    oval(x+r*.98,y-r*.97,r*1.1,r*.84,'#13263c59',-.53);
  }
  c.globalAlpha=1;
  for(let i=0;i<16700;i++){
    const x=random()*W,z=random()*H;
    oval(x,z,1+random()*3,.7+random()*.7,pick(['#fff59834','#f4f59731','#223b5329']),-.48);
  }
  const texture=new THREE.CanvasTexture(canvas);
  texture.colorSpace=THREE.SRGBColorSpace;
  return texture;
}

// Small flat-shaded meshes are authored straight into spatial batches instead
// of creating a scene node, material or draw call for every leaf and stone.
class Scenery {
  constructor(){
    this.pos=[];this.tint=[];this.flex=[];this.paint=new THREE.Color();
  }
  vertex(p,c,shade=1,motion=0){
    const rgb=this.paint.set(c);
    this.pos.push(...p);this.tint.push(rgb.r*shade,rgb.g*shade,rgb.b*shade);this.flex.push(motion);
  }
  // Stack of rings in the XZ plane. Each ring is [height, x radius, z radius,
  // horizontal offset, depth offset, colour, shading, wind response].
  lathe(x,z,rings,c,sides=8,yaw=0){
    let prev=null;
    for(const [y,rx,rz=rx,dx=0,dz=0,tint=c,light=1,wind=0] of rings){
      const ring=[];
      for(let i=0;i<sides;i++){
        const a=yaw+TAU*i/sides;
        ring.push([[x+dx+cos(a)*rx,y,z+dz+sin(a)*rz],tint,light,wind]);
      }
      if(prev){
        const v=q=>this.vertex(...q);
        for(let i=0;i<sides;i++){
          const j=(i+1)%sides;
          if(prev.radius){v(prev[i]);v(ring[i]);v(prev[j]);}
          if(rx){v(prev[j]);v(ring[i]);v(ring[j]);}
        }
      }
      ring.radius=rx;prev=ring;
    }
  }
  pillar(x,z,b,t,r,rt,c,n=8,yaw=.39){
    const rings=[[b,r,r,0,0,c,.69],[t,rt]];
    if(rt)rings.push([t,0]);
    this.lathe(x,z,rings,c,n,yaw);
  }
  rock(x,z,r,h,c,a=0,y=-1){
    this.lathe(x,z,[[y,r,r*.85,0,0,c,.51],[y+h*.68,r*.84,r*.71],[y+h,r*.47,r*.37,r*.16],[y+h,0,0,r*.16]],c,6,a);
  }
  box(x,z,b,h,w,d,c,yaw=0) {
    const corners=[[-1,-1],[-1,1],[1,1],[1,-1]].map(([i,j])=>[
      x+i*w*.5*cos(yaw)-j*d*.5*sin(yaw),b,z+j*d*.5*cos(yaw)+i*w*.5*sin(yaw)
    ]);
    const top=corners.map(([x,y,z])=>[x,y+h,z]);
    for(let i=0;i<4;i++) {
      const j=(i+1)%4;
      for(const p of [corners[i],corners[j],top[j],top[j],top[i],corners[i]])this.vertex(p,c,p[1]===b ? .68 : 1);
    }
    for(const i of [0,1,2,0,2,3])this.vertex(top[i],c);
  }
  gem(x,z,b,h,r,c,glint='#fffcd4',lift=0){
    this.lathe(x,z,[
      [b,0,0,0,0,c,.68,lift],[b+h*.58,r,r,0,0,c,1.24,lift],
      [b+h*.71,r*.91,r*.91,0,0,c,1.6,lift],[b+h,0,0,0,0,glint,1.85,lift]
    ],c,5,.9);
  }
  mesh(material){
    const g=new THREE.BufferGeometry();
    g.setAttribute('position',new THREE.Float32BufferAttribute(this.pos,3));
    g.setAttribute('color',new THREE.Float32BufferAttribute(this.tint,3));
    g.setAttribute('flex',new THREE.Float32BufferAttribute(this.flex,1));
    g.computeVertexNormals();
    const m=new THREE.Mesh(g,material);
    m.matrixAutoUpdate=false;return m;
  }
}

function sceneryMaterial(clock,heroes){
  const m=new THREE.MeshLambertMaterial({vertexColors:true,side:THREE.DoubleSide});
  m.onBeforeCompile=shader=>{
    shader.uniforms.seasonTime=clock;
    shader.uniforms.heroes=heroes;
    shader.vertexShader=`
      uniform float seasonTime;
      attribute float flex;
      uniform vec2 heroes[7];
      varying float cutaway;
    `+shader.vertexShader.replace('#include <begin_vertex>',`
      #include <begin_vertex>
      if(flex>0.0){
        float breeze=sin(seasonTime*1.9 + position.z*.055 + position.x*.021);
        transformed.x+=flex*breeze;
        transformed.z+=flex*.42*cos(seasonTime*1.2 + position.x*.081);
      }else if(flex<0.0){
        transformed.y+=sin(seasonTime*2.9-position.x*.015)*(-flex);
      }
      cutaway=0.;
      if(position.y>4.){
        // Fade only the geometry in front of a visible hero, never disclose a hidden enemy.
        for(int i=0;i<7;i++){
          vec2 ray=position.xz-heroes[i];
          float v=length(vec2(ray.x,ray.y-position.y*.8+18.));
          cutaway=max(cutaway,(1.-smoothstep(20.,54.,v))*smoothstep(-6.,12.,ray.y));
        }
      }
    `);
    shader.fragmentShader='varying float cutaway;\n'+shader.fragmentShader.replace('#include <clipping_planes_fragment>',`
      #include <clipping_planes_fragment>
      // Ordered screen-door transparency keeps sorting and early depth rejection.
      if(cutaway>0.){
        vec2 p=mod(floor(gl_FragCoord.xy),2.);
        if((p.x==p.y? p.x*2.:1.+2.*p.x)+.5 < 3.5*cutaway)discard;
      }
    `);
  };
  return m;
}

function decorateWilds(cell,random) {
  const pick=a=>a[Math.floor(random()*a.length)];
  const palettes=[
    ['#194846','#286756','#3f9776','#83c981'], // spruce
    ['#20583c','#3f8947','#7ab34a','#badc67'],
    ['#266054','#339373','#66bc79','#b9de71'],
    ['#3d3551','#644163','#a35368','#ed8e75'],
    ['#255466','#387879','#48a69a','#91d19d'],
    ['#793c53','#b24751','#e46647','#ffbf5a']
  ];
  function pine(b,x,z,r,h,p,a){
    for(let i=0;i<3;i++){
      const y=h*(.21+.211*i),w=r*(1.32-i*.24);
      b.lathe(x,z,[
        [y-5,w*.45,w*.4,0,0,p[0],.62,.18],
        [y,w,w*.91,0,0,p[i],.85,.45],
        [y+h*.21,w*.31,w*.32,-2,0,p[i+1],1.21,.83],
        [y+h*.4,0,0,-3,1,p[i+1],1.26,1.25]
      ],p[i+1],8,a+i*.44);
    }
  }
  function crown(b,x,z,y,w,h,p,a){
    b.lathe(x,z,[
      [y-h*.61,0,0,0,0,p[0],.63,.22],
      [y-h*.36,w*.79,w*.74,0,0,p[1],.88,.54],
      [y+h*.1,w,w*.9,-2,0,p[2],1,.82],
      [y+h*.48,w*.62,w*.56,-3,0,p[3],1,1.1],
      [y+h*.61,0,0,-5,0,p[3],1,1.32]
    ],p[2],7,a);
  }
  function tree(x,z,r){
    const b=cell(x,z), h=r*(2.1+random()*1.45), a=random()*TAU;
    const p=z<700?palettes[pick([0,0,4,1])]:palettes[pick(x<W/2?[1,2,1,4,2]:[5,3,2,4,2,1])];
    b.lathe(x,z,[[-1,r*.54],[6,r*.32],[h*.48,r*.2,r*.2,3,-1]],'#704033',6,a);
    const conifer=z<680||random()<.19;
    if(conifer)pine(b,x,z,r,h*1.26,p,a);
    else {
      crown(b,x,z,h*.72,r*1.12,h*.75,p,a);
      for(const side of [-1,1])crown(b,x+side*r*.61,z+r*.24,h*(.45+random()*.24),r*.71,h*.46,p,a+side);
    }
    if(!conifer&&random()<.36){
      const berry=p===palettes[5]?'#fff185':p===palettes[3]?'#ffa6ae':'#fff7c5';
      for(let n=0;n<6;n++){
        const t=TAU*n/6;
        b.pillar(x+cos(t)*r*.54,z+sin(t)*r*.52,h*.93,h*1.1,1,1+random()*1.6,berry,4);
      }
    }
    for(let j=0;j<4;j++){
      const angle=a+TAU*j/4;
      b.rock(x+r*.72*cos(angle),z+r*.7*sin(angle),r*(.25+random()*.28),6+random()*7,pick([p[0],p[1],'#677571']),angle);
    }
  }
  for(const {x,y:z,r,type} of WORLD.obstacles){
    if(type==='tree')tree(x,z,r);
    else{
      const b=cell(x,z);
      b.rock(x,z,r*1.09,23,'#61717b',x);
      b.rock(x-r*.31,z-4,r*.65,38,'#87959a',z);
      b.rock(x+r*.56,z+8,r*.55,17,'#6f9285',x);
      b.gem(x+r*.56,z+9,12,14,5,z<1100?'#c3fef7':'#ffcd78');
    }
  }
  // Beyond the play bounds the ridge gives way to distant glacier and sea.
  for(let i=0;i<=W;i+=58)for(const side of [0,H]){
    const b=cell(i,side),r=32+random()*36, h=side?10+random()*14:28+random()*88;
    const z=side?H+31:-22;
    if(Math.abs(i-riverX(side))<73)continue;
    b.rock(i,z,r,h,side?pick(['#477875','#5d8b83']):pick(['#485972','#647087','#585f78']),random());
    if(h>86)b.rock(i+r*.14,z,r*.46,h*.26,'#e2f1f5',random(),h*.84);
    if(!side&&random()>.31)tree(i+26,z-5,25+random()*14);
  }
  function tuft(b,x,z,h,p,c) {
    for(let i=-1;i<=1;i++){
      const w=h*.24,dx=i*h*.21;
      b.vertex([x+dx-w,.2,z],p,.73);
      b.vertex([x+dx+w,.2,z],p,.73);
      b.vertex([x+dx+i*w*1.6+1.5,h*(i===0?1:.69),z-h*.18],c,1.14,h*.115);
    }
  }
  for(const {x,y:z,r} of WORLD.brush){
    const b=cell(x,z);
    for(let j=0;j<110;j++){
      const a=j*2.4,d=Math.sqrt(j/110)*r;
      tuft(b,x+cos(a)*d,z+sin(a)*d,12+random()*15,'#1d7151',pick(['#ace25a','#66d35b','#c2f377']));
    }
  }
  for(let i=0;i<3200;i++){
    const x=random()*W,z=random()*H;
    if(inRoad(x,z,70)||Math.abs(x-riverX(z))<66||inCourt(x,z)||
      WAYPOINTS.some(site=>Math.hypot(site.x-x,site.y-z)<site.r+16))continue;
    const b=cell(x,z);
    if(i%17===0){
      const color=pick(['#ffc656','#fc8a88','#c28ff4','#9ee7fb','#fff9bd']);
      for(let j=0;j<4;j++){
        const px=x+random()*17,pz=z+random()*14;
        b.pillar(px,pz,0,2.3,1,5,'#438952',4,j);
        b.pillar(px,pz,2.3,3+random()*3,1,2+random()*2,color,5,j);
      }
    }else if(i%7===0)b.rock(x,z,3+random()*6,2+random()*6,z<520?'#859796':'#76905f',x);
    else tuft(b,x,z,4+random()*7,'#427853',z<1600?'#b3d46b':'#81cb8c');
  }
}

function runningWater(scene,clock,cell,random){
  const positions=[],uv=[],indices=[];
  for(let i=-9;i<=H/10;i++) {
    const z=i<0?34+i*1.3:i*10+34*Math.max(0,1-i/6),x=riverX(z);
    const r=WORLD.riverWidth*.5+sin(z/26)*2;
    for(const sign of [-1,1]){
      positions.push(x+sign*r,i<0?-i*7:-.22,z);
      uv.push(sign,i*10);
    }
    const j=(i+9)*2;
    if(j)indices.push(j-2,j,j-1,j-1,j,j+1);
  }
  const surface=new THREE.BufferGeometry();
  surface.setAttribute('position',new THREE.Float32BufferAttribute(positions,3));
  surface.setAttribute('uv',new THREE.Float32BufferAttribute(uv,2));surface.setIndex(indices);
  const water=new THREE.ShaderMaterial({
    uniforms:{seconds:clock},
    vertexShader:`
      varying vec2 channel;
      void main(){
        channel=uv;
        gl_Position=projectionMatrix*modelViewMatrix*vec4(position,1.);
      }`,
    fragmentShader:`
      varying vec2 channel;
      uniform float seconds;
      void main(){
        float x=channel.x;
        float p=channel.y - 17.*seconds;
        float wave=sin(8.*x + .043*p) + 0.63*sin(16.*x - .081*p) + .35*sin(.16*p + .9*seconds);
        float bank=abs(x) + .036*wave;
        vec3 deep=mix(vec3(.016,.165,.255),vec3(.022,.236,.286),smoothstep(0.,2100.,channel.y));
        vec3 colour=mix(deep,vec3(.067,.546,.54),smoothstep(.04,1.,bank));
        colour+=.016*wave;
        float bright=smoothstep(.0,.15,sin(p*.14+wave*.69)-.85);
        colour+=vec3(.08,.23,.20)*bright*smoothstep(.25,1.55,wave);
        colour+=vec3(.23,.33,.31)*smoothstep(.90,1.,bank);
        if(channel.y<26.){
          float falling=.5+.5*sin(38.*x+.21*sin(p*.3)+wave);
          colour+=vec3(.14,.23,.21)*falling*smoothstep(-1.,0.,-channel.y);
          colour+=vec3(.56,.69,.62)*(1.-smoothstep(3.,18.,abs(channel.y+wave*3.5)));
        }
        gl_FragColor=vec4(colour,1.);
        #include <tonemapping_fragment>
        #include <colorspace_fragment>
      }`
  });
  scene.add(new THREE.Mesh(surface,water));
  for(let i=0;i<178;i++){
    const z=random()*H,x=riverX(z)+(random()<.5?-1:1)*(62+random()*14);
    if(inRoad(x,z,83))continue;
    const b=cell(x,z);
    if(i%4===0) {
      b.pillar(x+(x<riverX(z)?10:-10),z,-.4,.3,6,6,'#5bad67',7,.27);
      b.pillar(x+(x<riverX(z)?10:-10),z,.3,3,1,3,'#ff94b8',5);
    }else b.rock(x,z,4+random()*11,3+random()*8,i%3?'#517674':'#89ac8b',random());
  }
  // Three crossings in different materials, all flush with the simulation plane.
  for(const lane of WORLD.lanes){
    const z=lanePoint(lane.id,.5).y,x=riverX(z),b=cell(x,z),timber=lane.id===2;
    const stone=lane.id===0?'#acb9be':timber?'#aa754a':'#d7bd83',k=lane.id===0?'#516277':timber?'#5a3a32':'#826746';
    b.box(x,z,-1.6,1.64,197,127,k);
    for(let i=-6;i<=6;i++){
      const px=x+i*15;
      b.box(px,z,.03,.39,13.8,113,i%2?stone:timber?'#c1905e':lane.id?'#c8ab75':'#93a4aa');
      for(const s of [-1,1]){
        b.box(px,z+51*s,.35,.22,3,3,k,Math.PI*.25);
        if(Math.abs(i)%3===0){
          const pz=z+62*s;
          b.pillar(px,pz,-.8,15,7,6,k,6);
          b.pillar(px,pz,14,17,7,7,stone,6);
          if(Math.abs(i)===6)b.gem(px,pz,16,14,5,'#89ffed');
        }
      }
    }
    for(const sign of [-1,1]) b.box(x,z+62*sign,6,5,186,6,stone);
    if(lane.id===1){
      // Skybreaker's sun seal is an inlay in the deck, not an obstacle.
      const sx=W/2;
      b.pillar(sx,z,.41,.63,40,40,'#635249',16);
      b.pillar(sx,z,.64,.83,38,38,'#f7ce78',16);
      b.pillar(sx,z,.84,1.04,34,34,'#746152',16);
      for(let j=0;j<12;j++){
        const a=j*TAU/12;
        b.vertex([sx+cos(a)*(j%2?26:33),1.26,z+sin(a)*(j%2?26:33)],'#ffe79e');
        b.vertex([sx+cos(a-.31)*11,1.26,z+sin(a-.31)*11],'#e99c48');
        b.vertex([sx+cos(a+.31)*11,1.26,z+sin(a+.31)*11],'#e99c48');
      }
      b.pillar(sx,z,1.27,1.5,11,11,'#ffde82',12);
    }
  }
}

// Walkable weathered landmarks stay at paving height. The tallest carvings
// use the footprints of actual obstacles so a broken gate never traps a hero.
function landmarks(cell,random) {
  for(const o of WORLD.obstacles){
    if(o.type!=='rock')continue;
    const {x,y:z}=o, b=cell(x,z), k=kingdom(x>W/2);
    if(z<1100){
      // Icebound sentinels mark the mountain path. A carved mask, gem eyes,
      // and a snowcap rise out of the existing rock.
      b.box(x-5,z-3,16,34,20,17,'#75889b',.08);
      b.box(x-5,z+6,29,18,16,7,'#627380');
      b.box(x-5,z+9,35,11,5,6,'#b3c7cc');
      for(const dx of [-6,6])b.gem(x+dx-5,z+10,38,6,2.6,k.light);
      b.box(x-5,z-1,46,4,29,22,'#445970');
      b.box(x-5,z-1,50,4,33,24,'#b5c8cf');
      b.rock(x-6,z,11,6,'#e2f5f7',.14,54);
      for(const dx of [-10,0,10])b.gem(x-5+dx,z+11,46,7,2.2,k.metal);
    }else{
      // Tide shrines, each with a pair of fluttering prayer ribbons.
      b.pillar(x-5,z-3,18,43,11,7,'#886044',6);
      b.pillar(x-5,z-3,38,44,12,12,k.metal,6);
      b.gem(x-5,z-3,43,18,7,k.light);
      b.pillar(x-5,z-3,58,69,20,4,'#3f736b',6);
      b.pillar(x-5,z-3,69,75,4,0,k.metal);
      for(const dx of [-9,9]){
        b.vertex([x-5+dx-2,58,z+9],k.flag);
        b.vertex([x-5+dx+3,58,z+9],k.flag);
        b.vertex([x-5+dx+5,34,z+9],k.metal,1,4);
      }
    }
  }
  // The highest lane runs over the foundations of a ruined aqueduct.
  for(const x of [440,830,1195,2005,2370,2760]){
    const z=193+Math.abs(x-W/2)*.054,b=cell(x,z);
    const stone='#809097',pale='#beccd0';
    for(let i=-3;i<=3;i++){
      const px=x+23*i;
      if(i===0)continue;
      b.box(px,z,-.75,3+random()*3,21,20,stone,i*.02);
      b.box(px,z+21,-.75,2+random()*2,21,17,pale,i*.03);
    }
    for(const side of [-1,1]){
      const px=x+side*68,h=side<0?11:6;
      b.pillar(px,z,4,h+1,16,14,stone,8);
      b.pillar(px,z,h+1,h+3,13,13,pale,8);
      b.rock(px-5,z,8,3,'#dce9e8',0,h+2);
    }
    b.box(x-2,z-14,-.5,7,83,11,'#a8b6bc',.19);
    for(let i=0;i<8;i++)b.rock(x-54+random()*108,z+random()*32,4+random()*4,3+random()*4,'#647887',random());
  }
  // Sunlit tide pools, broken pontoons and small starfish along the strand.
  for(let i=0;i<18;i++){
    const x=90+i*174,z=H-62-random()*147,b=cell(x,z);
    if(Math.abs(riverX(z)-x)<158)continue;
    for(let j=0;j<5;j++){
      const px=x+random()*55-28,pz=z+random()*44-22;
      b.lathe(px,pz,[[-.45,6,4],[3,5,3],[5,0]],j%2?'#ffdeb0':'#ffac89',5,j*.89);
    }
    if(i%3===1){
      for(let j=-2;j<=2;j++)b.box(x+j*14,z,-1,3,12,42+random()*21,'#9a6e53',.21+j*.04);
      for(const sign of [-1,1]){
        b.pillar(x+sign*34,z+18,-1,13,5,4,'#795337',6);
        b.pillar(x+sign*34,z+18,8,10,5,5,'#d2b082',6);
      }
    }else{
      for(let j=0;j<5;j++){
        const a=j*TAU/5,ox=x-20,oz=z+8;
        b.vertex([ox+cos(a)*11,1.5,oz+sin(a)*11],'#ffb466');
        b.vertex([ox-sin(a)*4,2.1,oz+cos(a)*4],'#e87849');
        b.vertex([ox+sin(a)*4,2.1,oz-cos(a)*4],'#f98c4b');
      }
    }
  }
}

function campsAndPits(cell,random){
  for(const {x,y:z,type} of WORLD.camps) {
    const b=cell(x,z);
    for(let i=0;i<9;i++) {
      const a=TAU*i/9+.12,px=x+cos(a)*95,pz=z+sin(a)*86;
      if(type==='golem'){
        b.pillar(px,pz,-.5,6,9,9,'#53656b',6);
        b.gem(px,pz,5,8+random()*10,5,'#9cfeba');
      }else if(type==='wolf'){
        b.rock(px,pz,random()*9+6,random()*8+5,'#5c666d',a);
        for(let j=-1;j<=1;j++)
          b.pillar(px+j*5,pz,0,5+random()*4,1,3,'#ddb4f1',5);
      }else{
        b.rock(px,pz,8,3,'#97724c',a);
        for(let j=-1;j<=1;j++)b.box(px+j*4,pz,1,5,3,10,'#e8b55d',a+j*.18);
      }
    }
  }
  for(const {x,y:z,type} of WORLD.beastPits) {
    const b=cell(x,z),maw=type==='maw',stone=maw?'#51768b':'#58705e',moss=maw?'#79c2bc':'#aac369';
    for(const sign of [-1,1]){
      for(let j=0;j<7;j++){
        const a=-1.03+j*.34,px=x+sign*cos(a)*131,pz=z+sin(a)*131;
        b.rock(px,pz,16,8,stone,a);
        if(j%3===0){
          b.pillar(px,pz,4,16,11,9,stone,6);
          b.pillar(px,pz,16,19,12,11,moss,6);
          if(maw) b.lathe(px,pz,[[19,8],[26,6,6,-sign*3],[37,0,0,-sign*10]],'#fff2bc',6);
          else b.gem(px,pz,18,14,6,'#baee80');
        }
      }
    }
  }
}

function banner(b,x,z,y,k,dir=1) {
  b.pillar(x,z,y,y+39,1.65,1.4,k.metal,5);
  b.gem(x,z,y+38,7,2.9,k.light);
  // Split-tail pennants ripple more toward the tip than at the pole.
  function panel(x0,x1,top,base,colour,z0){
    const v=(dx,dy)=>b.vertex([x+dir*dx,y+dy,z+z0],colour,1,dx*.17);
    v(x0,top);v(x1,top);v(x1,base);v(x1,base);v(x0,base);v(x0,top);
  }
  panel(0,17,36,23,k.flag,0);panel(0,17,23,21,k.metal,0);
  panel(4,8,33,26,k.metal,.15);
  for(const sign of [-1,1]){
    b.vertex([x+dir*17,y+29,z],k.flag,1,2.9);
    b.vertex([x+dir*25,y+29+sign*7,z],k.flag,1,4.1);
    b.vertex([x+dir*17,y+29+sign*7,z],k.flag,1,2.9);
  }
}
function citadels(cell) {
  WORLD.bases.forEach(({x,y:z,well},team)=>{
    const k=kingdom(team),dir=team?-1:1;
    const wx=well.x, b=cell(wx,z);
    // Marble fountain, healing pools and floating orbs around the arrival point.
    for(let i=0;i<14;i++){
      const a=TAU*i/14,px=wx+cos(a)*62,pz=z+sin(a)*62;
      b.box(px,pz,-.6,2.1,8,23,k.stone,a);
      if(i%2===0)b.gem(px,pz,3,7,2.8,k.light,'#fffcd4',-2);
    }
    b.pillar(wx,z,-.6,.2,24,24,k.light,16);
    b.pillar(wx,z,0,.33,21,21,k.flag,16);
    for(let i=0;i<4;i++)b.box(wx,z,.34,.2,5,25,k.light,i*Math.PI/2);
    for(const side of [-1,1]){
      // Low gate foundations avoid creating obstacles in the walkable arena.
      const pz=z+side*187,px=x-dir*69;
      b.pillar(px,pz,-1,4,22,22,k.shade);
      b.pillar(px,pz,4,8,19,19,k.stone);
      b.pillar(px,pz,8,17,12,10,k.roof);
      b.pillar(px,pz,17,20,13,12,k.metal);
      b.gem(px,pz,18,16,6,k.light);
      banner(b,px-dir*12,pz,11,k,dir);
    }
    // Towers beyond the field form the skyline when defending the base.
    const wallX=team?W+13:-13;
    for(let j=-6;j<=6;j++){
      const pz=z+j*78,w=cell(wallX,pz);
      w.box(wallX,pz,-1,38,36,80,k.shade);
      w.box(wallX,pz,35,7,39,80,k.stone);
      for(let i=-1;i<=1;i++)w.box(wallX+dir*12,pz+i*25,42,11,13,14,k.stone);
      if(j%3!==0)continue;
      w.pillar(wallX,pz,-1,72,38,31,k.stone,8);
      w.pillar(wallX,pz,51,58,37,38,k.metal,8);
      w.pillar(wallX,pz,67,79,37,39,k.shade,8);
      w.pillar(wallX,pz,79,84,40,40,k.metal,8);
      w.pillar(wallX,pz,84,109,39,19,k.roof,8);
      w.pillar(wallX,pz,105,139,24,0,k.flag,8);
      w.gem(wallX,pz,129,22,6,k.light);
      banner(w,wallX,pz,130,k,dir);
    }
  });
}

function stronghold({kind,x,y:z,team,tier},material) {
  const b=new Scenery(), ru=new Scenery(),k=kingdom(team),core=kind==='core';
  // The outer plinth stays behind when the crystal is destroyed.
  const radius=core?47:29, n=core?10:8;
  ru.pillar(x,z,-1,4,radius+6,radius+4,k.dark,n);
  ru.pillar(x,z,4,7,radius+2,radius,k.shade,n);
  for(let i=0;i<n;i++){
    const a=i*TAU/n;
    ru.rock(x+cos(a)*radius*.69,z+sin(a)*radius*.69,6+i%5,7+i%4*3,k.shade,a,5);
  }
  b.pillar(x,z,5,13,radius,radius-3,k.stone,n);
  b.pillar(x,z,13,16,radius-2,radius-2,k.metal,n);
  if(core){
    b.pillar(x,z,16,21,35,37,k.roof,10);
    b.pillar(x,z,21,23,37,36,k.metal,10);
    b.pillar(x,z,23,25,30,30,k.light,10);
    b.pillar(x,z,25,26,26,26,k.dark,10);
    b.pillar(x,z,26,27,19,19,k.roof,10);
    b.gem(x,z,30,87,26,k.flag,k.light,-3.2);
    for(const sign of [-1,1]){
      b.lathe(x+37*sign,z-17,[[14,6],[60,4,4,8*sign],[84,0,0,4*sign]],k.metal,5);
      b.gem(x+38*sign,z-15,61,15,4,k.light,'#fff',-4);
    }
    for(let i=0;i<6;i++){
      const a=i*TAU/6,px=x+cos(a)*38,pz=z+sin(a)*38,h=i%3===0?57:38;
      b.pillar(px,pz,10,h,9,6,k.stone,6);
      b.pillar(px,pz,h-9,h-3,9,9,k.roof,6);
      b.pillar(px,pz,h-3,h,9,9,k.metal,6);
      b.gem(px,pz,h-1,19,6,k.light);
      if(i%3===0)banner(b,px,pz,h,k,cos(a));
    }
    for(let i=0;i<5;i++){
      const a=i*TAU/5+.12;
      b.gem(x+cos(a)*29,z+sin(a)*29,55+i%2*9,14,4,k.light,'#fff7cc',-5);
    }
  }else{
    b.pillar(x,z,15,47,22,17,k.shade);
    b.pillar(x,z,40,48,22,26,k.stone);
    b.pillar(x,z,48,52,27,27,k.metal);
    b.pillar(x,z,52,56,24,23,k.roof);
    b.pillar(x,z,56,57,19,19,k.light);
    b.pillar(x,z,57,58,14,14,k.dark);
    b.pillar(x,z,58,59,11,11,k.roof);
    for(let i=0;i<8;i++){
      const a=i*TAU/8,px=x+cos(a)*20,pz=z+sin(a)*20;
      b.box(px,pz,14,27,6,9,i%2?k.roof:k.stone,a);
      b.box(px,pz,55,8,8,9,k.stone,a);
      if(i%2===0)b.pillar(px,pz,63,72,5,0,k.metal,4,a);
    }
    b.box(x,z+22,18,20,11,3,k.roof);
    b.gem(x,z+24,21,15,4,k.light);
    b.gem(x,z,63,tier?39:32,tier?13:11,k.flag,k.light,-2);
    for(const sign of [-1,1]){
      b.box(x+sign*23,z,26,6,14,5,k.metal);
      b.box(x+sign*27,z,15,16,6,4,k.flag);
      b.gem(x+sign*27,z,27,9,3,k.light);
    }
  }
  return {plinth:ru.mesh(material),body:b.mesh(material)};
}

// One batch of soft light sprites for moving river reflections, fireflies,
// crystal blooms and damage embers. Sizes are in world units, so they track
// the same orthographic projection on every device, including high-DPI phones.
function atmosphere(scene,clock,forts) {
  const random=seeded(941);
  const vertices=[],corners=[],params=[],colors=[];
  const quad=[[1,-1],[-1,-1],[1,1],[1,1],[-1,-1],[-1,1]];
  function glow(x,z,y,r,c,a,kind=0){
    const rgb=new THREE.Color(c),seed=random()*TAU;
    for(const [dx,dy] of quad){
      vertices.push(x,y,z);corners.push(dx,dy);
      params.push(r,seed,a,kind);colors.push(rgb.r,rgb.g,rgb.b);
    }
  }
  for(let i=0;i<66;i++){
    const z=random()*H,x=riverX(z)+(random()-.5)*90;
    if(!inRoad(x,z,86))glow(x,z,1,4+random()*8,'#a9fffe',.65,1);
  }
  for(const {x,y} of [...WORLD.camps,...WORLD.brush]){
    for(let j=0;j<6;j++){
      const a=random()*TAU,r=32+random()*62;
      glow(x+r*cos(a),y+r*sin(a),20+random()*25,5,'#fcff94',1.4,2);
    }
  }
  for(const {well} of WORLD.bases){
    const light=well.x<W/2?azure.light:rose.light;
    for(let i=0;i<10;i++)glow(well.x+52*cos(i*TAU/10),well.y+52*sin(i*TAU/10),4,4,light,.65,3);
  }
  for(const fort of forts){
    const {x,y,kind,team}=fort,core=kind==='core';
    fort.fxIndex=params.length+2;
    fort.glow=core ? .45 : .32;
    glow(x,y+(core?26:13),core?77:81,core?54:30,kingdom(team).light,fort.glow);
    for(let i=0;i<5;i++)glow(x+(random()-.5)*39,y+random()*16,core?48:40,6,'#ff9f4b',0,3);
  }
  const g=new THREE.BufferGeometry();
  const attr=new THREE.Float32BufferAttribute(params,4);
  g.setAttribute('position',new THREE.Float32BufferAttribute(vertices,3));
  g.setAttribute('corner',new THREE.Float32BufferAttribute(corners,2));
  g.setAttribute('hue',new THREE.Float32BufferAttribute(colors,3));
  g.setAttribute('style',attr);
  const material=new THREE.ShaderMaterial({
    transparent:true,blending:THREE.AdditiveBlending,depthWrite:false,side:THREE.DoubleSide,
    uniforms:{seconds:clock},
    vertexShader:`
      attribute vec2 corner;
      attribute vec4 style;
      attribute vec3 hue;
      varying vec2 coord;
      varying vec4 tint;
      uniform float seconds;
      void main(){
        coord=corner;
        float phase=style.y;
        float tick=seconds*2.8+phase;
        vec3 pos=position;
        vec2 size=vec2(style.x);
        float light=style.z;
        if(style.w<.5){
          light*=.86+.14*sin(tick);
        }else if(style.w<1.5){
          size.y*=.21;
          pos.z+=11.*sin(.7*tick);
          light*=max(0.,cos(tick+phase));
        }else if(style.w<2.5){
          pos+=vec3(cos(seconds+phase),sin(tick*.71),sin(tick*.41))*13.;
          light*=max(.0,.5+.5*cos(tick));
        }else{
          float t=fract(seconds*.53+phase);
          pos.y+=t*61.;
          pos.x+=sin(phase+t*5.)*5.;
          light*=sin(t*3.14);
        }
        tint=vec4(hue,light);
        vec4 eye=modelViewMatrix*vec4(pos,1.);
        eye.xy+=corner*size;
        gl_Position=projectionMatrix*eye;
      }`,
    fragmentShader:`
      varying vec2 coord;
      varying vec4 tint;
      void main(){
        float h=max(0.,1.-length(coord));
        gl_FragColor=vec4(tint.rgb,tint.a*h*h);
        #include <tonemapping_fragment>
        #include <colorspace_fragment>
      }`
  });
  material.forceSinglePass=true;
  scene.add(new THREE.Mesh(g,material));
  return (fort,unit)=>{
    const hp=unit.alive?unit.hp/unit.maxHp:0;
    const state=!hp?0:hp<=.3?1:hp<=.6?2:3;
    if(state===fort.state)return;
    fort.state=state;
    for(let i=0;i<6;i++){
      const intensity=i===0?fort.glow*state/3:state===1?1.1:state===2 ? .45 : 0;
      for(let j=0;j<6;j++)attr.array[fort.fxIndex+i*24+j*4]=intensity;
    }
    attr.needsUpdate=true;
  };
}

function waypoints(scene,cell,material){
  const glyphs=WAYPOINTS.map(({x,y:z,r,kind,color})=>{
    const b=cell(x,z),glyph=new Scenery(),green=kind==='grove';
    b.pillar(x,z,-1,.18,r+1,r+1,'#293f47',12);
    b.pillar(x,z,.2,.48,r-2,r-2,green?'#43885a':'#437a8f',12);
    b.pillar(x,z,.49,.76,r-5,r-5,green?'#254a42':'#243948',12);
    if(green){
      for(let i=0;i<9;i++){
        const a=i*TAU/9,px=x+cos(a)*30,pz=z+sin(a)*30;
        b.lathe(px,pz,[[0,6,5],[5,7,4],[9,0,0,4*cos(a),4*sin(a)]],'#64bd59',5,a);
        glyph.pillar(px,pz,6,10,2,4,'#ffed99',5,a);
      }
      glyph.box(x,z,.8,.81,10,34,color);
      glyph.box(x,z,.8,.78,34,10,color);
    }else{
      for(const side of [-1,1]){
        b.pillar(x+side*28,z,0,8,6,5,'#638493',6);
        glyph.gem(x+side*28,z,9,11,4,color,'#fff',-1.7);
      }
      for(const side of [-1,1])for(const dz of [-6,6]){
        glyph.box(x+side*7,z+dz,.8,.8,18,6,color,side*.61);
      }
    }
    const mesh=glyph.mesh(material);
    scene.add(mesh);
    return mesh;
  });
  return game=>{
    for(let i=0;i<glyphs.length;i++){
      const site=WAYPOINTS[i],remaining=(game.siteReadyAt?.[i]??0)-game.time;
      glyphs[i].visible=remaining<=0||(!game.online&&game.pointVisible&&!game.pointVisible(game.player?.team??0,site.x,site.y));
    }
  };
}

export function buildTerrain(scene) {
  const still=globalThis.matchMedia?.('(prefers-reduced-motion: reduce)');
  const clock={value:0}, heroes={value:Array.from({length:7},()=>new THREE.Vector2(-500,-500))};
  const material=sceneryMaterial(clock,heroes), cells=new Map(), random=seeded(271829);
  const cell=(x,z)=>{
    const key=Math.floor(x/480)+Math.floor(z/480)*16;
    if(!cells.has(key))cells.set(key,new Scenery());
    return cells.get(key);
  };
  const forts=structures();
  const ground=new THREE.Mesh(new THREE.PlaneGeometry(W,H),new THREE.MeshBasicMaterial({map:paintGround(forts)}));
  ground.rotation.x=-Math.PI/2;ground.position.set(W/2,-.65,H/2);
  scene.add(ground);
  runningWater(scene,clock,cell,random);
  decorateWilds(cell,random);
  campsAndPits(cell,random);
  landmarks(cell,random);
  citadels(cell);
  const updateSites=waypoints(scene,cell,material);
  for(const chunk of cells.values())scene.add(chunk.mesh(material));
  cells.clear();
  for(const fort of forts) {
    const {plinth,body}=stronghold(fort,material);
    scene.add(plinth,body);fort.body=body;
  }
  const updateLight=atmosphere(scene,clock,forts);
  return function updateTerrain(game,seconds) {
    clock.value=still?.matches?0:seconds;
    updateSites(game);
    let count=0;
    const team=game.player?.team??0;
    for(const unit of game.units) {
      if(unit.kind==='hero'&&count<heroes.value.length&&unit.alive&&
          (unit.team===team||!game.canSee||game.canSee(team,unit))){
        heroes.value[count++].set(unit.x,unit.y);
      }else if(unit.kind==='core'||unit.kind==='tower'){
        const fort=forts.find(f=>f.kind===unit.kind&&f.team===unit.team&&
          (unit.kind==='core'||f.lane===unit.lane&&f.tier===unit.tier));
        if(!fort)continue;
        updateLight(fort,unit);
        const body=fort.body;
        body.visible=unit.alive||unit.deathTime>0;
        // The plinth survives. Sink the broken upper levels into it over the
        // same 700 ms as the simulation's collapse presentation.
        const collapse=unit.alive?0:1-Math.min(1,(unit.deathTime||0)/.7);
        const height=unit.kind==='core'?126:108;
        body.position.y=-collapse*collapse*height;
        body.updateMatrix();
      }
    }
    while(count<heroes.value.length)heroes.value[count++].set(-500,-500);
  };
}
