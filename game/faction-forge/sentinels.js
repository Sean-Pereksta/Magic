/**
 * Vanir tree guard and Aesir sky court.
 *
 * Dimensions below are hundredths of a cell. Shells are individually profiled
 * plates with their own UV islands. Only the moving parts are bones.
 * All smaller assemblies are flattened onto their parent before batching.
 */
const PI = Math.PI, sides = [-1, 1];
const court = new Set(['phaser','blade','storm','guardian','wardmaker','architect','golem','runebinder','chronoweaver','miragewarden','eclipseweaver','soulshepherd','gravitytitan']);
const rifles = new Set(['rifleman','marksman','vrocket','railbreaker','suppressor','flakgunner','bunkertrooper']);
const finish = (color, surface = 'metal') => ({ color, surface });

function sculpt(T, b) {
  const vec = ([x,y,z]) => new T.Vector3(x/100,y/100,z/100);
  const aim = (a,z) => new T.Quaternion().setFromUnitVectors(new T.Vector3(0,1,0), vec(z).sub(vec(a)).normalize());
  function mount(bone, xyz, rx=0,ry=0,rz=0) {
    const q = rx?.isQuaternion ? rx : new T.Quaternion().setFromEuler(new T.Euler(rx,ry,rz));
    const p = vec(xyz);
    if (bone.q) {
      p.applyQuaternion(bone.q).add(bone.p);
      q.premultiply(bone.q);
    }
    return {bone:bone.bone || bone,p,q};
  }
  function set(p, mat, geo, x,y,z, rx=0,ry=0,rz=0,sx=1,sy=1,sz=1) {
    const part=b.add(p.bone || p,geo,mat,x/100,y/100,z/100,rx,ry,rz,sx,sy,sz);
    if (p.q) {
      part.position.applyQuaternion(p.q).add(p.p);
      part.quaternion.premultiply(p.q);
    }
    return part;
  }
  // Rows ascend along Y. Each is [height, half width, half depth, offset Z, offset X].
  function shell(p,mat,x,y,z,rows,N=8,twist=0) {
    const pos=[],uv=[],index=[];
    const span=rows.at(-1)[0]-rows[0][0];
    const rings=rows.map(([h,w,d=w,dz=0,dx=0])=>Array.from({length:N},(_,i)=>{
      const a=2*PI*i/N+twist;
      return [(Math.sin(a)*w+dx)/100,h/100,(Math.cos(a)*d+dz)/100];
    }));
    for(let r=0;r<rings.length-1;r++){
      const lo=(rows[r][0]-rows[0][0])/span, hi=(rows[r+1][0]-rows[0][0])/span;
      for(let i=0;i<N;i++){
        const j=(i+1)%N, k=pos.length/3;
        pos.push(...rings[r][i],...rings[r][j],...rings[r+1][j],...rings[r+1][i]);
        uv.push(i/N,lo,(i+1)/N,lo,(i+1)/N,hi,i/N,hi);
        index.push(k,k+1,k+2,k,k+2,k+3);
      }
    }
    for(const r of [0,rows.length-1]){
      const k=pos.length/3;
      for(let i=0;i<N;i++){
        pos.push(...rings[r][i]);
        uv.push(.5+Math.sin(i*2*PI/N)*.5,.5+Math.cos(i*2*PI/N)*.5);
      }
      for(let i=1;i<N-1;i++){
        if(r) index.push(k,k+i,k+i+1);
        else index.push(k,k+i+1,k+i);
      }
    }
    const g=new T.BufferGeometry();
    g.setAttribute('position',new T.Float32BufferAttribute(pos,3));
    g.setAttribute('uv',new T.Float32BufferAttribute(uv,2));
    g.setIndex(index);
    g.computeVertexNormals();
    return set(p,mat,g,x,y,z);
  }
  function rod(p,m,a,z,r,R=r,n=8) {
    const len=vec(a).distanceTo(vec(z));
    const h=mount(p,a,aim(a,z));
    set(h,m,new T.CylinderGeometry(R/100,r/100,len,n),0,len*50,0);
  }
  const box=(p,m,x,y,z,w,h,d,rx,ry,rz)=>set(p,m,new T.BoxGeometry(w/100,h/100,d/100),x,y,z,rx,ry,rz);
  const gem=(p,m,x,y,z,w,h=w,d=w,rz=0)=>set(p,m,new T.OctahedronGeometry(.01),x,y,z,0,0,rz,w,h,d);
  const ring=(p,m,x,y,z,r,th,rx=0,ry=0,rz=0,n=16)=>set(p,m,new T.TorusGeometry(r/100,th/100,5,n),x,y,z,rx,ry,rz);
  return {mount,aim,shell,rod,box,gem,ring};
}

export function buildSentinel(T,b,type,tier=1) {
  const {mount,aim,shell,rod,box,gem,ring}=sculpt(T,b);
  const blue=court.has(type), rifle=rifles.has(type);
  const titan=type==='golem'||type==='gravitytitan', hawk=type==='signalhawk', medic=type==='medic';
  const captain=type==='shieldcap', shield=type==='vguard'||captain, miner=type==='miner';
  const knight=type==='guardian', swords=type==='blade', heavy=knight||titan||shield||type==='breachram';
  const mage=blue&&!heavy&&!swords, mirror=type==='miragewarden';
  const storm=type==='storm', clock=type==='chronoweaver', rune=type==='runebinder';
  const maker=type==='wardmaker'||type==='soulshepherd', architect=type==='architect', phaser=type==='phaser';
  const rail=type==='railbreaker', volley=type==='suppressor', rocket=type==='vrocket', scope=type==='marksman';
  const emp=type==='emp', hood=rune||scope||type==='soulshepherd';
  const ceremonial=captain||clock||tier>=3&&!mage&&!titan&&!swords&&!scope;
  // Keep the role's finish, crest and silhouette even under the rank III trim.
  const tint={
    eclipseweaver:[0x462477,0xc76eff,0x28164d],soulshepherd:[0xc6e9f3,0x68ffcf,0x839acc],
    gravitytitan:[0x443666,0xcf6dff,0x251848],flakgunner:[0x314769,0xff8e32,0x162945],
    breachram:[0x4b576e,0xffbf63,0x5e3725],bunkertrooper:[0xc3922b,0x41edfe,0x214b65],
    runebinder:[0x242d85,0xe185ff,0x34218a], storm:[0x173591,0x87ccff,0x142159],
    wardmaker:[0xb5edf8,0x37ffdc,0x105b83], architect:[0x276ec9,0x59caff,0x152758],
    chronoweaver:[0x353578,0xffb33b,0x252556], miragewarden:[0x9f4299,0xff96ce,0x641067],
    phaser:[0x284abc,0x99a2ff,0x27249d], blade:[0x2a4982,0x31deff,0x204681],
    guardian:[0x244bb5,0x589eff,0x182963], golem:[0x47577e,0x3acaef,0x133263],
    miner:[0xc3782c,0xffad32,0x643624], marksman:[0x1b4d39,0xb6e2fd,0x193929],
    suppressor:[0x45573d,0xff7b25,0x184534], vrocket:[0x117059,0xff5f25,0x154533],
    railbreaker:[0x226b72,0x23fcfb,0x15423f], emp:[0x355949,0x9afc2b,0x174122],
    signalhawk:[0x2e8e6a,0xafff86,0x1b5c33], shieldcap:[0x147047,0xffdc62,0x106e39]
  }[type];
  const dark=finish(blue?0x101b32:0x192328), steel=finish(blue?0x5279ae:0x657973);
  const armor=finish(blue?0x2750a5:0x197453), bright=finish(blue?0x63a2de:0x68b88c);
  const hide=finish(blue?0x242342:0x4b3428,'leather');
  const cloth=finish(tint?.[2]??0x0d553e,'cloth');
  const gold=finish(0xf0b75d), trim=clock||captain?gold:finish(blue?0xcadbf5:0xe7b870);
  const edge=tier>1?gold:trim, pearl=finish(0xe5e9d9);
  const enamel=medic?pearl:tint?finish(tint[0]):armor;
  const plate=titan?finish(0x55698c,'stone'):enamel;
  const lumen=finish(tint?.[1]??0x92ffb0,'glow');
  const ice=finish(tint?.[1]??0x42df90,'crystal');
  const white=finish(0xeaffff,'glow');
  const joint=(p,x,y,z)=>b.joint(p,x/100,y/100,z/100);
  const root=b.root, waist=joint(root,0,45,0), head=joint(waist,0,titan?29:32,2);
  const shoulders=titan?25:heavy||volley?22:mage?17:20;
  const arms=sides.map(s=>joint(waist,s*shoulders,26,0));
  const legs=sides.map(s=>joint(root,s*(titan?11:8.6),45,s*2));
  const mantle=joint(waist,0,29,-7);
  function tree(p,x,y,z,size,m=trim) {
    const f=mount(p,[x,y,z]);
    box(f,m,0,0,0,size*.14,size*1.8,.85);
    for(const s of sides)for(let i=0;i<2;i++){
      const y=size*(.18-i*.62);
      rod(f,m,[0,y,0],[s*size*(.42+i*.27),y+size*.54,0],size*.10,size*.051,4);
    }
    gem(f,m,0,.85*size,0,size*.2,size*.42,.58);
  }
  function star(p,x,y,z,size,m=lumen) {
    gem(p,trim,x,y,z,size*.72,size,.92);
    gem(p,m,x,y,z+.63,size*.43,size*.72,1.1);
    for(const s of sides) gem(p,m,x+size*.72*s,y,z,.23*size,.17*size,.45);
  }
  function path(p,m,points,w=1) {
    for(let i=1;i<points.length;i++)rod(p,m,points[i-1],points[i],w,w,5);
  }
  function runeTile(p,index) {
    const sigils=[
      [[-3,0,1],[0,4,1],[3,0,1],[0,-4,1],[-3,0,1]],
      [[-3,4,1],[1,1,1],[-1,-1,1],[3,-4,1]],
      [[-3,-4,1],[-3,2,1],[0,-1,1],[3,2,1],[3,-4,1]]
    ];
    box(p,armor,0,0,0,9,10,1.5);
    path(p,lumen,sigils[index%3],.78);
    box(p,trim,0,5,0,9,.85,1.85);
    box(p,trim,0,-5,0,9,.85,1.85);
  }

  // Splayed stance, overlapping sabatons, poleyns, greaves and utility belt.
  for(const [i,s] of sides.entries()) {
    const leg=mount(legs[i],[0,0,0],0,s*.16,s*.082);
    shell(leg,hide,0,0,0,[[-42,5,5],[-23,5.5,6,2],[-14,7.25,7,2],[-3,8.2,8],[1,7,7]],8);
    shell(leg,dark,0,-45,0,[[0,6.7,10,2.3],[2,7.5,11,2.5],[4,7,10.6,2.5],[8,6,6]],8,PI/8);
    shell(leg,steel,0,-43,5,[[0,7.1,8.5],[3,7.3,8.7],[5,6.5,6.8],[7,5,4,-2]],8,PI/8);
    shell(leg,plate,0,-39,0,[[0,6.2,6.3],[3,6.9,7],[13,8.1,7.9,2],[15,7,7,2]],8);
    shell(leg,edge,0,-27,2,[[0,8.3,8.3],[1.7,8.6,8.4],[2.3,7.7,8]],8);
    gem(leg,steel,0,-23,8,7.4,6.7,3.2);
    gem(leg,blue?ice:trim,0,-23,10.2,3.3,4,1.5);
    shell(leg,steel,0,-19,1,[[0,7.4,7.5],[9,8.5,8.2],[11,8,7.1]]);
    const tasset=mount(leg,[s*4,-4,6],-.21,s*.46,-s*.15);
    shell(tasset,plate,0,-11,0,[[0,5,1],[2.4,8,2.8],[11,7.8,2.4],[13,5.5,1.8]]);
    box(tasset,edge,0,-8,2.35,11,.95,.7);
    if(tier>1) gem(tasset,lumen,0,-5,2.75,1.5,2.6,.55);
  }
  shell(waist,dark,0,0,0,[[-5,11,7],[0,15,9],[9,11,7],[25,17,10],[30,12,8]],10);
  for(let i=0;i<3;i++){
    shell(waist,i===1?steel:dark,0,6+i*4,.8,[[0,12+i,9+i*.5],[3.8,14+i,10+i*.5],[5.5,12+i,9+i*.5]]);
  }
  shell(waist,hide,0,0,0,[[0,15,10],[5,15,10]],12);
  box(waist,trim,0,2.5,10,8.5,5.5,2);
  box(waist,dark,0,2.5,11,6.3,3.7,1.2);
  gem(waist,lumen,0,2.5,12,2.5,1.6,1.1);
  for(const s of sides) {
    const belt=mount(waist,[s*11,2,7.5],0,s*.62);
    box(belt,hide,0,0,0,6,7,4);
    box(belt,steel,0,2,2,6.6,2,1.4);
    box(belt,trim,0,.1,2.15,1.5,2.3,.84);
  }

  // Breastplate with an inset world tree or a crystal compass.
  shell(waist,plate,0,0,0,[[13,11,9],[17,17,12,1],[24,21,13,1],[29,19,10],[32,12,8]],10);
  for(const s of sides) {
    const chest=mount(waist,[s*10,25,10.6],0,s*.44,s*.29);
    shell(chest,steel,0,-6,0,[[0,4,1],[3,8.4,2.7],[9,8,2.9],[10,6,2.3]]);
    box(chest,edge,0,1,2.9,14,1.3,.77);
    gem(chest,plate,0,-2,2.2,6,2.7,1.9);
    if(blue) gem(chest,lumen,0,1.8,3,3.5,1,1);
  }
  gem(waist,dark,0,22,13.3,10,10,3.1);
  if(titan) {
    ring(waist,trim,0,22,15,8.7,1,0,0,0,8);
    gem(waist,ice,0,22,16,6,9,5);
    star(waist,0,22,20,4);
  } else if(blue) star(waist,0,22,16.2,7.2);
  else tree(waist,0,22,16.4,5.7);
  shell(waist,cloth,0,29,0,[[0,12,10],[2.5,16,13],[4,15,13],[7,10,9]],12);
  shell(waist,edge,0,30,0,[[0,15,12.6],[1.2,16.4,13.4]],12);

  // An angular visor recessed beneath the brim. Face vents are raised inlays.
  shell(head,dark,0,0,0,[[0,6.3,8,2],[4,9,10,1],[13,10,11],[18,8,8]],10);
  shell(head,plate,0,0,0,[[11,11.5,12.3,1],[15,11.9,12.6],[20,9.1,10.5],[22.1,5.5,7],[22.7,3.4,5]],12,PI/12);
  shell(head,edge,0,11,0,[[0,12,13.2,1],[1.6,12.2,13.5,1],[2.3,11.7,12.6,1]],12,PI/12);
  for(const s of sides) {
    const eye=mount(head,[s*4.7,9.6,10.5],0,s*.38,s*.15);
    box(eye,lumen,0,0,0,8.4,2.15,1.7);
    box(eye,white,0,.1,.8,6.2,.72,.45);
    const cheek=mount(head,[s*7.8,2,6.6],0,s*.66,-s*.17);
    shell(cheek,steel,0,0,0,[[-2,1,1],[0,3.8,3.2],[5,4.1,3.4],[7,2.9,3.1]]);
    box(cheek,trim,0,4,3.25,5.5,.95,.8);
    rod(head,dark,[s*8,10,-1],[s*11.75,10,-1],5.4);
    rod(head,trim,[s*11.5,10,-1],[s*12.4,10,-1],4.4,4.1);
    rod(head,plate,[s*12.4,10,-1],[s*12.9,10,-1],3.1);
    if(swords||knight||clock||mirror||captain) {
      const length=ceremonial?1.4:1;
      shell(head,trim,s*11,10,-1,[[0,2,2],[4,3.4,4,-1,s*2],[10*length,2,4,-6,s*5],[15*length,.25,.5,-13,s*6]],6);
      gem(head,lumen,s*13,14,-2,1.25,4,1.8,s*.16);
    }
  }
  if(blue) {
    shell(head,edge,0,0,11,[[0,.75,.8,2],[9,1.4,2.8,1],[13,4,2],[18,1.7,1.6,-1],[24,.3,.3,-5]],6);
    gem(head,ice,0,15,13,2.2,3.4,2);
  } else {
    shell(head,steel,0,0,10,[[0,3,1],[3,5.2,3],[6,4.6,3.3],[8,2,2]]);
    for(let i=-1;i<=1;i++)box(head,dark,2.1*i,4,13-.27*Math.abs(i),1.2,3.1,1);
    if(miner||scope) {
      rod(head,dark,[0,14,10],[0,14,15],4.5,3.8);
      rod(head,lumen,[0,14,15],[0,14,15.6],2.6);
    }
  }
  // Crest running over the crown, visible from the elevated battle camera.
  shell(head,edge,0,0,0,[[14,1.2,14],[20,2.2,11.7],[23,2.3,8],[23.6,.93,6]],8);
  for(const s of sides) {
    const temple=mount(head,[s*5.8,20,0],0,0,-s*.44);
    shell(temple,blue?bright:steel,0,-1,0,[[-.8,3.9,10],[1.5,3.3,8],[2.2,1.8,5]],8);
    rod(temple,trim,[0,1.85,-6],[0,1.85,6],.6,.6,5);
    for(let i=0;i<3;i++)box(head,dark,s*10.95,14.3+i*1.36,-1,.82,.7,5,.12);
    if(tier>=2)rod(head,lumen,[s*12.8,10,-1],[s*13.1,10,-1],1.65);
  }
  if(ceremonial) {
    shell(head,blue?trim:gold,0,18,0,[[0,2,12],[6,2.5,10,-2],[11,.8,8,-8],[13,.38,2,-13]],6);
  }
  // The top and back of the head read from both sides of the board.
  if(hood) {
    shell(head,cloth,0,0,-5,[[-2,15,9],[9,15,14],[18,15,19],[25,11,14],[31,5,8,-9],[33,1,1,-15]],10);
    for(const s of sides) {
      const seam=[[s*14,0,5],[s*13,13,7],[s*9,19,13],[0,23,13]];
      path(head,edge,seam,1.15);
      if(rune)path(head,lumen,[[s*13,10,6],[s*15,18,0],[s*10,26,-6],[0,32,-17]],.85);
    }
  } else if(swords) {
    // White horsehair sweeps backwards in three locks.
    for(const i of [-1,0,1]) shell(head,pearl,i*2.8,19,-5,
      [[0,2,6],[7,3,7,-3,i],[13,3.2,9,-13,i*2],[17,2,6,-24,i*3],[18,.2,.4,-34,i*4]],6);
  } else if(titan) {
    shell(head,plate,0,-3,0,[[0,11,12],[10,15,14],[22,15,15],[25,10,11]],6,PI/6);
    box(head,dark,0,10,12,20,7,4);
    gem(head,lumen,0,10,14,9,3,2);
    for(const s of sides)gem(head,steel,s*6,18,13,8,7,3,s*.37);
  } else if(storm||phaser||architect) {
    for(const j of [-1,0,1]) {
      const h=storm?19:architect?10:14;
      const crest=mount(head,[j*9,17,-1],-.35,0,-j*(architect?.1:.45));
      shell(crest,storm?trim:enamel,0,0,0,[[0,4,5],[5,4,4],[h+3-j*j*4,.2,.4,-4]],4);
      gem(crest,lumen,0,4,3,1.8,h*.4,2);
    }
  } else if(maker) {
    for(const j of [-2,-1,0,1,2])shell(head,pearl,j*4,-16,-8,
      [[0,.5,.5,-12,j*2],[10,4,4,-5,j*2],[27,4,6],[36,2,4]],6);
    ring(head,trim,0,22,-11,11,.95,-.23);
  } else if(miner) {
    shell(head,steel,0,14,0,[[0,16,17],[1.8,16,17],[3,11,12]],12);
    rod(head,dark,[0,17,10],[0,17,17],5.5);
    rod(head,lumen,[0,17,17],[0,17,18],4.4);
  } else if(hawk||captain) {
    for(const s of sides)for(let j=0;j<4;j++) {
      const wing=mount(head,[s*11,12,-2],-.38,0,s*(-.69-.28*j));
      shell(wing,gold,0,0,0,[[0,3,3],[10,2.5,3,-4],[22-j*2,.25,.3,-10]],5);
    }
    if(hawk)gem(head,gold,0,14,14,7,4,11);
  }

  // The shoulder, bent elbow and gauntlet form one rigid joint per arm.
  const hands=[];
  for(const [i,s] of sides.entries()) {
    const arm=arms[i], r=titan?15:heavy||volley?12:mage||scope?8:10;
    const elbow=rifle?[s*1,-17,7]:[s*5,-18,3];
    const palm=rifle?(s<0?[9,-11,19]:[-22,-11,29]):
      s>0&&shield?[-7,-16,20]:[s*3,mage?-10:-20,21];
    const doublet=mount(arm,[s*1,0,0],0,0,-s*.18);
    rod(arm,dark,[0,0,0],elbow,7,6);
    shell(doublet,steel,0,-11,0,[[0,r*.84,r],[4,r*.92,r*1.08],[9,r*.86,r]],8);
    shell(doublet,edge,0,-6,0,[[0,r,r*1.25],[2,r*1.1,r*1.32],[4,r*1.1,r*1.30]],10);
    shell(doublet,plate,0,-4,0,[[0,r*1.12,r*1.32],[5,r*1.12,r*1.34],[11,r*.81,r*1.12],[14,r*.42,r*.7]],10);
    shell(doublet,edge,0,6.8,0,[[0,r*.86,r*1.15],[1.25,r*.73,r*.98],[2,r*.59,r*.85]],10);
    const crown=mount(doublet,[0,10,.2],-PI/2);
    ring(crown,dark,0,0,0,r*.44,.82,0,0,0,8);
    ring(crown,trim,0,0,.44,r*.36,.64,0,0,0,8);
    gem(crown,tier>1?lumen:bright,0,0,.41,r*.24,r*.32,1.1);
    for(const j of sides) gem(crown,edge,0,j*r*.58,-.25,1.95,r*.27,1.28);
    const badge=mount(doublet,[s*r*1.10,1,0],0,s*PI/2);
    if(blue) star(badge,0,0,0,6);
    else if(medic) {
      box(badge,armor,0,0,.3,8,3,1.1);
      box(badge,armor,0,0,.4,3,8,1.1);
    } else tree(badge,0,0,0,4.3);
    if(volley) {
      const striped=finish(0xf7a544);
      for(const x of [-4,0,4])box(doublet,striped,x,1,15.4,2.4,8,1.7,-.21,0,-.41);
      shell(doublet,dark,0,8,0,[[0,10,11],[4,8,9],[7,7,7]],8);
      rod(doublet,striped,[0,14,0],[0,16,0],6.5);
    }
    for(let k=0;k<tier;k++) box(doublet,edge,s*(k-(tier-1)/2)*2.5,2,1.32*r,1.4,4.8,1,-.19);
    for(let j=0;j<10;j++){
      const a=j*PI/5;
      gem(doublet,trim,r*1.11*Math.sin(a),-3,r*1.32*Math.cos(a),.86);
    }
    if(tier===3&&!blue) {
      // Stepped outriggers bolt onto each pauldron. The warm vent slits
      // stay visible from above, even when the weapon hides the breastplate.
      for(let j=0;j<2;j++) {
        const fin=mount(doublet,[s*(r-3+j*4),6-j*7,-1],-.24,0,-s*.46);
        shell(fin,plate,0,0,0,[[-5,5,10],[1,6,12],[9,4,10,-3],[14,2,7,-6]],6);
        shell(fin,gold,0,0,0,[[9,4.3,10.4,-3],[11,3.7,9,-4]],6);
        box(fin,dark,0,3,10.6,6,7,1,.26);
        for(const y of [1,4])box(fin,finish(0xff8835,'glow'),0,y,11.7-y*.22,4.5,1.35,1,.26);
      }
    }
    if(titan) {
      for(const j of [0,1,2]) {
        const rock=mount(doublet,[s*(j*5-4),8,0],0,.23,-s*.27);
        shell(rock,j===0?steel:plate,0,0,0,[[-5,8,13],[6,8,12],[13-j*3,5,8]],5);
        gem(rock,ice,0,7,9,2,5,3);
      }
    } else if(knight||swords||mirror) {
      const h=heavy?16:9;
      for(const j of [0,1]) {
        shell(doublet,j?trim:bright,s*5,5,3-j*8,
          [[0,4,4],[6,3,3,-3,s*3],[h+3*j,.2,.35,-9,s*(heavy?8:6)]],5);
      }
    }
    const len=Math.hypot(...palm.map((v,i)=>v-elbow[i]));
    const bracer=mount(arm,elbow,aim(elbow,palm));
    const w=titan?11:heavy?8:6.6;
    shell(bracer,dark,0,-4,0,[[0,3],[4,w],[len+4,w*.75]],8);
    shell(bracer,plate,0,1,0,[[0,w],[2,w*1.15],[len-7,w*.84],[len-5,w*.76]],8);
    for(let j=0;j<4;j++) {
      const channel=mount(bracer,[0,0,0],0,j*PI/2);
      rod(channel,steel,[0,3,w*1.12],[0,len-7,w*.83],1.02,.72,5);
      if(blue||tier>1) gem(channel,lumen,0,6,w*1.15,.8,1.74,.65);
    }
    for(const u of [2,len-7])rod(bracer,edge,[0,u,0],[0,u+1.4,0],u===2?w*1.18:w*.88);
    const hand=mount(arm,palm);
    hands.push(hand);
    const fist=titan?10:5.6;
    shell(hand,titan?plate:hide,0,0,0,[[-fist,fist*.73,fist*.7],[-fist*.64,fist,fist],[fist*.62,fist,fist],[fist,fist*.63,fist*.8]]);
    for(let j=-1;j<=1;j++) box(hand,steel,0,j*fist*.52,fist*.86,fist*1.49,fist*.44,2.7);
    if(titan) gem(hand,lumen,s*fist,0,0,2,6,6);
  }

  // Folded lappets are wider at the hem and sweep back in long, weighted pleats.
  if((blue&&!titan)||captain||scope||tier===3&&!titan) {
    const fall=phaser?35:mage?65:captain?59:46;
    for(let i=-2;i<=2;i++){
      const j=Math.abs(i), h=fall-j*3.3;
      const fold=mount(mantle,[5.8*i,0,-3+j],.24,j?-.09*i:0,i*.049);
      shell(fold,j===2?enamel:cloth,0,0,0,
        [[-h,5.5,1.2,-3],[-h+5,7,3,-2],[-h*.44,5.5,3.8,-3],[-6,4.6,3,-1],[1,3.7,2]],6);
      box(fold,edge,0,-h+4,-4.55,10,1.35,1,-.17);
      if(j===2) rod(fold,edge,[i*1.7,-1,-1],[i*2.96,-h+2,-4],.89,.62,5);
    }
  }
  if(!blue&&!captain) {
    const pack=mount(waist,[0,19,-14],0,PI);
    shell(pack,dark,0,-13,0,[[0,9,6],[4,12,7],[23,12,7],[26,9,5]],8,PI/8);
    box(pack,plate,0,0,6,15,18,3);
    for(const s of sides) {
      const h=type==='vrocket'||type==='railbreaker'?20:10;
      rod(pack,steel,[s*9,-11,4],[s*9,h,4],3.8);
      rod(pack,edge,[s*9,h,4],[s*9,h+2,4],4,3.1);
      box(pack,lumen,s*9,0,7.6,1.6,14,1);
    }
    if(rocket||rail||medic||emp) {
      for(const s of sides) {
        const pod=mount(pack,[s*(rocket?16:13),10,4],.12,0,-s*.16);
        if(rail) {
          box(pod,steel,0,8,0,7,33,7);
          box(pod,lumen,0,10,0,8,19,8);
          box(pod,dark,0,11,0,8.4,6,8.4);
          gem(pod,lumen,0,25,0,3.3,5,3.3);
        } else {
          const r=rocket?7:emp?5:4.5;
          rod(pod,dark,[0,-12,0],[0,20,0],r);
          rod(pod,rocket?enamel:lumen,[0,0,0],[0,17,0],r+.4);
          for(const y of [0,15,19])rod(pod,edge,[0,y,0],[0,y+1.8,0],r+.9);
          if(rocket)rod(pod,lumen,[0,20,0],[0,29,0],r,.5);
          else if(emp)ring(pod,lumen,0,25,0,6,1.5);
        }
      }
    } else if(volley) {
      for(const s of sides) {
        const packDrum=mount(pack,[s*19,0,1],0,0,s*.18);
        rod(packDrum,dark,[0,-8,0],[0,12,0],9);
        for(let i=0;i<10;i++){
          const t=i*PI/5;
          rod(packDrum,trim,[9*Math.cos(t),-6,9*Math.sin(t)],[9*Math.cos(t),9,9*Math.sin(t)],1.55,1.55,5);
        }
        rod(packDrum,lumen,[0,12,0],[0,14,0],6);
      }
    }
    if(medic) {
      box(pack,armor,0,0,8,11,4,1);
      box(pack,armor,0,0,8,4,11,1.1);
    } else for(let j=-1;j<=1;j++) box(pack,dark,0,j*3.3,7.6,9,1.9,1,-.29);
  }
  const [right,left]=hands;
  if(type==='flakgunner')for(const s of sides){
    for(const x of [21,28]){
      rod(waist,steel,[s*x,23,-10],[s*x,49,12],3.6);
      rod(waist,edge,[s*x,49,12],[s*x,54,16],4);
    }
  }
  if(type==='breachram'){
    for(const s of sides)rod(head,edge,[s*8,5,0],[s*19,25,-3],5,1);
    rod(right,steel,[0,0,-16],[0,0,23],10);
    box(right,edge,0,0,25,30,23,8);
    for(const x of [-10,0,10])box(right,dark,x,0,30,4,21,4);
  }
  if(type==='bunkertrooper'){
    box(waist,steel,0,15,-19,38,42,11);
    for(const y of [2,14,26])box(waist,lumen,0,y,-25,32,4,2);
    ring(left,lumen,0,0,8,17,2,0,0,0,6);
  }
  if(type==='eclipseweaver'||type==='gravitytitan'){
    const y=titan?14:44,z=titan?22:-8,r=titan?11:17;
    gem(waist,dark,0,y,z,r,r,r*.55);
    ring(waist,lumen,0,y,z,r+2,2);
    ring(waist,gold,0,y,z,r+6,1);
  }
  if(type==='soulshepherd'){
    rod(left,edge,[0,0,0],[0,-13,0],1);
    gem(left,lumen,0,-20,0,7,10,7);
    for(const s of sides)rod(left,gold,[s*6,-12,0],[s*6,-28,0],1.5);
  }
  if(rifle) {
    const tool=mount(right,[0,5,1],0,.31);
    const reach=scope?41:rail?38:rocket?26:30;
    if(rocket) {
      rod(tool,steel,[0,3,-24],[0,3,24],7,8,10);
      for(const z of [-24,-16,11,21])rod(tool,edge,[0,3,z],[0,3,z+2],8.5);
      rod(tool,dark,[0,3,24],[0,3,25],6.7);
      rod(tool,finish(0xff9f49,'glow'),[0,3,25],[0,3,26],4.5);
      for(const s of sides)box(tool,armor,s*7,3,-2,3,6,24);
    } else {
      box(tool,dark,0,0,-5,7.4,6,23);
      box(tool,steel,0,2,7,8.5,8.5,26);
      box(tool,enamel,0,4,11,9,5,18);
      box(tool,dark,0,1.7,11,9.4,1.7,22);
      for(const s of sides)box(tool,lumen,s*4.72,1.7,12,.48,.98,12);
      if(rail) {
        for(const s of sides) {
          box(tool,steel,0,2+s*4,27,6.7,3.8,22);
          box(tool,lumen,0,2+s*2,27,6,1,22);
          for(let i=0;i<3;i++)box(tool,edge,0,2+s*4,20+i*4,7,4.3,1);
        }
        gem(tool,ice,0,2,34,2,3,7);
      } else {
        const radius=volley?5.3:2.5;
        rod(tool,dark,[0,2,16],[0,2,reach],radius);
        rod(tool,trim,[0,2,reach-6],[0,2,reach-3],radius*1.26);
        rod(tool,steel,[0,2,reach-3],[0,2,reach+.7],radius*1.21);
        rod(tool,dark,[0,2,reach+.7],[0,2,reach+1],radius*.8);
        if(volley) for(let i=0;i<6;i++){
          const x=Math.cos(i*PI/3)*4,y=2+Math.sin(i*PI/3)*4;
          rod(tool,steel,[x,y,17],[x,y,reach+2],1.75);
        }
      }
      if(scope) {
        rod(tool,dark,[0,9,-5],[0,9,11],2.57,3.5);
        rod(tool,edge,[0,9,9],[0,9,12],3.96);
        rod(tool,lumen,[0,9,12],[0,9,12.5],3);
      } else box(tool,edge,0,6.8,1,4,2.1,10);
    }
    if(tier===3&&type==='rifleman') {
      for(const s of sides) {
        rod(tool,gold,[s*4,5,10],[s*4,0,32],1.35);
        box(tool,enamel,s*4,2,22,3,7,11);
        for(let j=0;j<3;j++)box(tool,lumen,s*5.6,2,19+j*3,.7,5,1.2);
      }
      rod(tool,steel,[0,2,29],[0,2,34],5,4);
      rod(tool,dark,[0,2,34],[0,2,35],3);
    }
    box(tool,hide,0,-4,1,5,10,5);
  }

  function foil(p,rx,ry,rz) {
    const f=mount(p,[0,0,0],rx,ry,rz);
    rod(f,dark,[0,-9,0],[0,10,0],1.7);
    gem(f,edge,0,-10,0,3.2,3.7,2.7);
    for(const s of sides)rod(f,trim,[0,6,0],[s*10,11,0],3,.74,5);
    if(tier===3&&swords) {
      for(const s of sides) {
        shell(f,ice,0,8,0,[[0,2,2],[8,3,3,0,s*4],[28,2,2,0,s*5],[45,.16,.2,0,s*2]],4);
        rod(f,white,[s*4,15,3],[s*2,52,0],.95,.2,5);
      }
    } else {
      shell(f,bright,0,8,0,[[0,2.2,1.6],[6,5,2.5],[29,3,1.7],[42,.18,.15]],4);
      for(const s of sides)rod(f,lumen,[0,11,s*2.3],[0,47,s*.48],.96,.3,5);
    }
    gem(f,edge,0,9,0,5,6,3.2);
    gem(f,lumen,0,9,3,2.1,3,.95);
  }
  if(swords||captain) foil(right,.74,-.24,.31);
  if(swords) foil(left,2.20,.24,-.43);
  if(shield) {
    const pavise=mount(left,[0,0,7],-.055,.2);
    shell(pavise,edge,0,0,0,[[-35,2,1],[-27,16,3],[-19,19,4],[21,19,4],[28,14,3],[33,1,1]],8,PI/8);
    shell(pavise,armor,0,0,2,[[-31,1,1],[-24,14,3],[-17,16,4],[20,16,4],[25,12,3],[29,1,1]],8,PI/8);
    tree(pavise,0,3,6.3,14,pearl);
    for(const s of sides) {
      for(let i=-2;i<=2;i++)gem(pavise,trim,s*15.9,i*9,3.55,1.15);
      rod(pavise,trim,[0,-27,4],[s*13,-18,4.8],.95);
    }
    if(captain)star(pavise,0,20,5.3,5);
    else {
      rod(right,steel,[0,-14,0],[0,15,0],2.4);
      shell(right,steel,0,11,0,[[0,3],[5,6],[13,6],[15,4]]);
      rod(right,lumen,[0,18,0],[0,20,0],6.2);
    }
  }
  if(miner||knight) {
    const p=mount(right,[0,0,0],.36,0,.19);
    rod(p,dark,[0,-19,0],[0,32,0],2.1);
    rod(p,edge,[0,11,0],[0,17,0],2.4);
    for(const s of sides) {
      if(miner) {
        rod(p,steel,[0,29,0],[0,28,s*7],4,3.5);
        rod(p,trim,[0,28,s*7],[0,20,s*17],3.5,.35);
      } else {
        rod(p,steel,[0,28,0],[0,28,s*11],8,10);
        rod(p,edge,[0,28,s*10],[0,28,s*12],10,9);
        rod(p,ice,[0,28,s*12],[0,28,s*14],8,5);
      }
    }
    if(knight) {
      rod(left,steel,[0,0,3],[0,0,8],17,18,12);
      ring(left,trim,0,0,8,17,1.6);
      ring(left,lumen,0,0,8,13,.66);
      star(left,0,0,8.7,11);
    }
  }

  // Each support silhouette has its own device, constellation or orbit.
  let orbit=null;
  if(hawk) {
    for(const s of sides) {
      const wing=mount(waist,[s*10,22,-18],.2,0,-s*.74);
      for(let i=0;i<3;i++){
        const feather=mount(wing,[0,0,0],0,0,-s*.29*i);
        shell(feather,i===1?steel:armor,0,0,0,[[0,4,3],[19,5,4,-4],[37-6*i,.3,.5,-6]],5);
        rod(feather,edge,[0,7,0],[0,32-6*i,-4],1,.37);
      }
    }
    orbit=joint(left.bone,3,-10,21);
    ring(orbit,edge,0,0,0,9,1,0,0,0,8);
    gem(orbit,lumen,0,0,0,5,6,5);
  }
  if(type==='emp'||medic) {
    const p=mount(right,[0,0,0],.23);
    rod(p,dark,[0,-9,0],[0,13,0],2.5);
    shell(p,ice,0,12,0,[[0,4],[4,6],[11,6],[15,4]]);
    for(let i=0;i<3;i++)rod(p,i===1?lumen:trim,[0,13+i*6,0],[0,14+i*6,0],6.7);
    if(medic) {
      box(p,lumen,0,33,0,4,14,3);
      box(p,lumen,0,33,0,14,4,3.1);
    } else ring(p,lumen,0,20,0,11,1.2);
  }
  if(mage) {
    if(maker||storm||clock) {
      const staff=mount(right,[0,0,0],.07,0,.08);
      rod(staff,steel,[0,-46,0],[0,32,0],1.25,1.66);
      for(const h of [-45,-15,9,19,29])rod(staff,edge,[0,h,0],[0,h+2,0],2.25);
      const focus=mount(staff,[0,36,0]);
      if(clock) {
        for(const s of sides) {
          rod(focus,ice,[0,s*9,0],[0,0,0],6,1);
          rod(focus,gold,[0,s*9,0],[0,s*10,0],7);
          rod(focus,gold,[s*6,-9,0],[s*6,9,0],.78);
        }
      } else if(storm) {
        for(const s of sides) {
          rod(focus,trim,[0,-9,0],[s*8,-3,0],2.6,1.8);
          rod(focus,lumen,[s*8,-3,0],[s*7,10,-1],1.8,.1);
        }
        gem(focus,ice,0,2,0,5,13,5);
      } else {
        for(const s of sides) {
          shell(focus,trim,0,-10,0,[[0,4,3],[7,3,3,0,s*9],[14,2,2,0,s*9],[20,.2,.2,0,s*5]],5);
        }
        star(focus,0,0,0,7);
      }
    }
    if(rune) {
      // A rotating seal is held between the gloves. Both binding chains
      // return over the shoulders, readable even from the rear of the board.
      const amethyst=finish(0x9c43ff,'glow');
      orbit=joint(waist,0,22,31);
      ring(orbit,amethyst,0,0,0,20,1.8,0,0,0,28);
      ring(orbit,lumen,0,0,0,13,.68,0,0,0,20);
      for(let i=0;i<8;i++){
        const seal=mount(orbit,[0,0,0],0,0,i*PI/4);
        runeTile(mount(seal,[0,18,0]),i);
        gem(seal,i%2?lumen:white,0,5,0,1.75,i%2?4:7,1);
      }
      for(const s of sides){
        const scroll=mount(waist,[s*23,30,-4],-.16,-s*.75,-s*.32);
        for(let j=0;j<4;j++) {
          const x=s*Math.sin(j*.73)*5, y=10*j-7, z=-j*4;
          const tablet=mount(scroll,[x,y,z],-.4,0,-s*Math.cos(j*.73)*.33);
          runeTile(tablet,j);
          box(tablet,amethyst,0,0,-.9,2.2,9,.75,0,0,.47*s);
        }
      }
    } else if(clock) {
      orbit=joint(waist,0,34,-15);
      ring(orbit,gold,0,0,0,28,2.2,0,0,0,24);
      ring(orbit,lumen,0,0,0,23,.8,0,0,0,24);
      for(let i=0;i<12;i++) {
        const t=mount(orbit,[0,0,0],0,0,i*PI/6);
        box(t,gold,0,30,0,5,5,4);
        gem(t,i%3?gold:lumen,0,25,0,2,i%3?3:6,2);
      }
      for(const s of sides)rod(left,gold,[s*4,6,0],[s*4,20,0],.8);
      for(const h of [6,20])rod(left,ice,[0,h,0],[0,13,0],4,1);
    } else if(maker) {
      orbit=joint(arms[1],1,-7,29);
      ring(orbit,lumen,0,0,0,22,1.6,0,0,0,32);
      for(const n of [3,6])ring(orbit,ice,0,0,0,20,1,0,0,PI/6,n);
      for(let i=0;i<6;i++){
        const panel=mount(orbit,[0,0,0],0,0,i*PI/3);
        gem(panel,ice,0,14,0,5,6,2);
      }
      star(orbit,0,0,0,10);
    } else if(architect) {
      orbit=joint(waist,0,22,29);
      box(orbit,ice,0,0,0,12,12,12);
      for(const s of sides)for(const j of sides) {
        box(orbit,lumen,s*10,j*10,0,1.6,1.6,21);
        box(orbit,trim,0,s*10,j*10,21,1.6,1.6);
        box(orbit,lumen,s*10,0,j*10,1.6,21,1.6);
      }
      for(const s of sides) {
        const tower=mount(waist,[s*23,33,-14],-.2,0,-s*.16);
        shell(tower,enamel,0,-14,0,[[0,3],[12,9],[29,9],[31,7]],4,PI/4);
        box(tower,ice,0,10,0,14,6,14);
        for(const j of sides)box(tower,trim,j*5,15,0,3,18,12);
        gem(tower,lumen,0,20,0,4.5,9,4.5);
      }
    } else if(mirror) {
      orbit=joint(arms[1],1,-7,28);
      ring(orbit,trim,0,0,0,20,1.4,0,0,0,8);
      rod(orbit,enamel,[0,0,-1],[0,0,1],19,19);
      ring(orbit,lumen,0,0,1,17,.85,0,0,.4,8);
      star(orbit,0,0,1.1,13);
      for(const s of sides) {
        const echo=mount(waist,[s*25,39,-15],0,s*.36,-s*.12);
        shell(echo,cloth,0,0,0,[[-16,4,5],[-8,13,9],[0,10,7],[8,9,9],[15,6,6],[18,.5,.5]],7);
        gem(echo,ice,0,7,8,9,10,3);
        for(const j of sides){
          gem(echo,lumen,j*4,7,10,4,1.1,1,j*.24);
          gem(echo,trim,j*8,13,4,2,10,3,-j*.43);
        }
      }
    } else if(storm) {
      orbit=joint(arms[1],3,3,24);
      gem(orbit,ice,0,0,0,7,9,7);
      for(const s of sides){
        const bolt=mount(waist,[s*18,32,-8],-.35,-s*.39,-s*.25);
        path(bolt,lumen,[[0,0,0],[s*12,16,0],[s*4,14,0],[s*14,29,0]],1.75);
        path(bolt,ice,[[s*4,14,0],[s*10,21,2],[s*5,24,4]],1.1);
        path(orbit,lumen,[[0,0,0],[6*s,2,0],[9*s,-2,0],[12*s,4,0]],.88);
      }
    } else {
      orbit=joint(waist,0,39,0);
      for(let i=0;i<5;i++) {
        const shard=mount(orbit,[0,0,0],0,i*PI*2/5);
        gem(shard,ice,0,i%2?4:-3,27,4.6,10,4.6);
        gem(shard,lumen,0,i%2?4:-3,27,1.7,11,5);
      }
      for(const palm of hands) {
        ring(palm,edge,0,12,0,8,1.35);
        gem(palm,lumen,0,12,0,6,7,5);
      }
    }
  }

  // One extra batched joint per Elite design, never one mesh per shard.
  let crest;
  if(tier===3) {
    crest=joint(waist,0,36,-16);
    if(blue) {
      for(let j=-2;j<=2;j++) {
        const shard=mount(crest,[j*17,18-Math.abs(j)*3,0],-.3,0,-j*.37);
        const h=j===0?15:13;
        gem(shard,ice,0,0,0,5,h,4);
        gem(shard,lumen,0,0,1,2.6,h*.89,4);
        gem(shard,gold,0,-h*.55,0,5.5,4,4.7);
        if(j!==0)rod(shard,gold,[0,-h,0],[Math.sign(j)*5,h*.6,0],1.65,.38,5);
      }
    } else {
      for(const s of sides) {
        const vent=mount(crest,[s*21,-8,-3],-.43,0,-s*.32);
        rod(vent,steel,[0,0,0],[0,17,0],4,5);
        for(const y of [9,14])rod(vent,gold,[0,y,0],[0,y+2,0],5.4);
        rod(vent,finish(0xff832c,'glow'),[0,17,0],[0,20,0],4,3);
      }
    }
  }

  // Pure pose function. The renderer may reuse this rig for several figures
  // during a single frame, so no phase or joint deltas are accumulated here.
  return function pose({time=0,phase=0,move=0,attack=0,cast=0,hit=0,death=0,reduce=false}) {
    const t=reduce?0:time, live=1-death, stride=(reduce?0:move)*live;
    const step=t*(heavy?9:13)+phase, gait=Math.sin(step)*stride;
    const breath=reduce?0:Math.sin(t*2.8+phase);
    const action=Math.max(attack,cast);
    const sweep=Math.sin(PI*action), jab=Math.sin(PI*Math.min(1,action*1.7));
    const strike=(reduce?.2:1)*live, flinch=Math.sin(PI*hit)*strike;
    const drive=rifle?-jab*.36:sweep;
    const yaw=(swords||miner||knight?-.35:rifle?-.16:0)-.12*gait;
    waist.rotation.set(.05+.12*stride+.16*strike*drive-.26*flinch+.77*death,
      yaw+(swords||miner||knight?1.06:.22)*drive*strike,.1*flinch+.35*death);
    waist.position.set(0,.45+breath*.005+.025*Math.abs(gait)-.29*death,.064*drive*strike);
    head.rotation.set(-.052-.08*stride-.17*flinch+.31*death,-yaw*.8+.06*breath,0);
    mantle.rotation.set((.18*stride+.043*breath)*(1-death)-death*.81, .06*gait, .04*breath);
    for(let i=0;i<2;i++) {
      const s=sides[i], arm=arms[i], leg=legs[i];
      leg.rotation.x=-s*.46*gait+s*death*.74;
      leg.position.y=.45+.042*Math.max(0,s*Math.cos(step))*stride-.16*death;
      let lift=0, swing=0;
      if(rifle) lift=.3*jab;
      else if(mage||hawk||medic||type==='emp') {
        lift=(i?.60:.38)*sweep;
        swing=s*.28*sweep;
      } else if(shield&&i) lift=.53*jab;
      else if(titan) lift=1.42*jab;
      else {
        lift=(i?.44:1.15)*jab-.29*sweep;
        swing=-s*(.43*jab-.68*sweep);
      }
      arm.rotation.set(-lift*strike+.02*breath+(rifle?.07:s*.22)*gait+.26*death,
        swing*strike,s*(.13*flinch+.38*death));
    }
    if(crest) {
      const power=reduce?0:live*sweep;
      crest.position.y=.36+(blue?.012*breath+.055*power:.048*power);
      crest.rotation.set(blue?.56*power:0,blue?-.6*power:0,blue?.32*power:0);
      crest.scale.set(1+(blue?.21:0)*power,1+(blue?-.18:.34)*power,1);
    }
    if(orbit) {
      const power=strike*sweep;
      if(rune||maker||mirror) {
        orbit.rotation.set(rune?-.5:-.22,0,t*.48+phase+power*1.35);
        orbit.scale.setScalar(1+power*.22);
      } else if(clock) orbit.rotation.set(-.25,0,-t*.32+phase-power*1.57);
      else if(architect)orbit.rotation.set(.79+t*.42,t*1.25+phase+power*1.57,.56);
      else if(phaser)orbit.rotation.set(.2,t*.88+phase+power*1.27,.14);
      else orbit.rotation.set(0,t*1.4+phase,t*.52+phase+power*.79);
    }
  };
}
