// Helion miniatures. Build once per species and tier, then pose only the joints.
// The shell cross-sections carry UVs around their girth and along the spine so
// the chitin grain follows each individual plate, claw and barb.
const SIDES = [-1, 1], PI = Math.PI;
const palettes = {
  //             shell     ridge     luminous tissue
  huskeater:    [0x873022,0xffe5b0,0xff611e],
  scentstalker: [0x5b1b47,0xe84e4d,0xbbff48],
  luremaw:      [0x862123,0xff8257,0xffd3c1],
  hellspawn:    [0xc42e14, 0xff8632, 0xffde64],
  roach:        [0x913629, 0xdc7536, 0xbcff47],
  defiler:      [0x9e2314, 0xfc6724, 0x80e931],
  blood:        [0x9a1233, 0xef3343, 0xff5039],
  matron:       [0x742144, 0xd04b56, 0xffcd75],
  viper:        [0x8b3026, 0xee8139, 0x5bfdd9],
  spitter:      [0x642683, 0xc74aa2, 0xc2ff52],
  carrion:      [0x7c1938, 0xc94e45, 0xff4678],
  burrower:     [0x98452a, 0xe78d48, 0xffb14e],
  siphonleech:  [0x6f1c42, 0xca3754, 0xff547e],
  hiveherald:   [0xb94617, 0xff9626, 0xffea83]
};

// Transport a cross section along a curved path without twisting at verticals.
// Knots are [x, y, z, radius, optional depth radius]. A raised keel creates
// the fluted ridges on the backs of the exoskeleton plates.
function shellGeometry(T, path, steps, keel, axis) {
  const pos=[], uv=[], indices=[], normal=new T.Vector3(), side=new T.Vector3(...axis);
  const centers=path.map(([x,y,z])=>new T.Vector3(x,y,z));
  const tangent=new T.Vector3(), stride=steps+1;
  for(let i=0;i<path.length;i++){
    const center=centers[i], [,,,width,depth=width]=path[i];
    tangent.subVectors(centers[Math.min(i+1,path.length-1)],centers[Math.max(0,i-1)]).normalize();
    if(Math.abs(tangent.dot(side))>.998){
      if(Math.abs(tangent.y)>.95)side.set(1,0,0);
      else side.set(0,1,0);
    }
    normal.crossVectors(tangent,side).normalize();
    side.crossVectors(normal,tangent).normalize();
    for(let j=0;j<=steps;j++){
      const angle=j*2*PI/steps, c=Math.cos(angle), s=Math.sin(angle);
      const x=c*width, y=depth*(s+keel*Math.pow(Math.max(0,s),12));
      pos.push(center.x+x*side.x+y*normal.x,center.y+x*side.y+y*normal.y,center.z+x*side.z+y*normal.z);
      uv.push(j/steps, i/(path.length-1));
      const k=i*stride+j;
      if(i && j)indices.push(k-stride-1,k-stride,k, k-stride-1,k,k-1);
    }
  }
  for(let j=1;j<steps-1;j++){
    const k=(path.length-1)*stride;
    if(path[0][3])indices.push(0,j+1,j);
    if(path[path.length-1][3])indices.push(k,k+j,k+j+1);
  }
  const geo=new T.BufferGeometry();
  geo.setAttribute('position',new T.Float32BufferAttribute(pos,3));
  geo.setAttribute('uv',new T.Float32BufferAttribute(uv,2));
  geo.setIndex(indices);
  geo.computeVertexNormals();
  const normals=geo.attributes.normal;
  for(let i=0;i<path.length;i++){
    const a=i*stride,b=a+steps;
    side.fromBufferAttribute(normals,a).add(normal.fromBufferAttribute(normals,b)).normalize();
    normals.setXYZ(a,side.x,side.y,side.z);
    normals.setXYZ(b,side.x,side.y,side.z);
  }
  return geo;
}

export function buildBrood(T,b,type,tier=1){
  const [base,edge,biolume]=palettes[type]||palettes.hellspawn;
  const material=(color,surface='chitin')=>({color,surface});
  const scale=material(base), rim=material(edge), belly=material(0x4c2130), black=material(0x261624);
  const fang=material(0xffdfa0), gold=material(tier===3?0xffcb68:0xe99a4a,'metal');
  const gem=material(new T.Color(biolume).multiplyScalar(.56).getHex(),'crystal');
  const glow=material(new T.Color(biolume).multiplyScalar(.57).getHex(),'glow');
  const trim=tier>=2?gold:rim;
  const marble=new T.SphereGeometry(1,12,8), bead=new T.SphereGeometry(1,8,6);
  const fleck=new T.SphereGeometry(1,7,5);
  const oval=(p,m,x,y,z,w,h=w,d=w,rx=0,ry=0,rz=0)=>
    b.add(p,Math.max(w,h,d)>.072?marble:Math.max(w,h,d)>.036?bead:fleck,m,x,y,z,rx,ry,rz,w,h,d);
  const sweep=(p,m,path,n=8,keel=0,axis=[1,0,0])=>b.add(p,shellGeometry(T,path,n,keel,axis),m);
  const spike=(p,m,start,bend,end,r,wide=1)=>{
    const path=[];
    for(let k=0;k<=5;k++){
      const t=k/5, u=1-t, v=1.57*t*u;
      const pt=start.map((a,i)=>u*a+t*end[i]+v*(2*bend[i]-a-end[i]));
      path.push([...pt,r*u*(1+.57*t),r*wide*u*(1+.2*t)]);
    }
    sweep(p,m,path,r<.02?6:8);
  };
  function plate(p,x,y,z,w,h,d,m=scale,slope=0){
    const P=(v,a,l,t)=>[x,y+h*a+slope*d*v,z+d*v,w*l,h*t];
    sweep(p,m,[P(-1,.35,0,0),P(-.82,.22,.68,.47),P(-.5,.08,.94,.84),
      P(0,0,1,1),P(.48,-.12,.86,.87),P(.75,-.26,.62,.53),P(.89,-.31,0,0)],12,.32);
    sweep(p,trim,[P(-.99,.35,.016,.014),P(-.77,.91,.10,.072),
      P(-.43,1.22,.12,.08),P(0,1.31,.085,.07),P(.55,.92,0,0)],6);
  }

  const scorpion=type==='defiler', beetle=type==='roach'||type==='huskeater', spider=type==='matron';
  const volatile=type==='blood', wasp=type==='hiveherald', priest=type==='carrion';
  const cobra=type==='viper', worm=type==='burrower'||type==='luremaw', leech=type==='siphonleech';
  const spitter=type==='spitter', ant=type==='hellspawn'||type==='scentstalker';
  const height=spider ? 0.37:wasp ? 0.47:priest ? 0.42:volatile ? 0.275:scorpion ? 0.295:.31;
  const body=b.joint(b.root,0,height,0);
  const legs=[],arms=[],wings=[],feelers=[];
  if(type==='huskeater')for(const s of SIDES){
    spike(body,trim,[s*.13,.06,.08],[s*.27,.15,.23],[s*.18,.33,.31],.078);
  }
  if(type==='scentstalker')for(const s of SIDES){
    spike(body,trim,[s*.094,.1,.09],[s*.14,.2,.03],[s*.21,.27,-.09],.052);
  }
  if(type==='luremaw')sweep(body,trim,[[0,.05,.19,.045],[0,.13,.39,.032],[.09,.08,.52,.018],[.15,.13,.55,.002]],8);
  let tail,hinge,head,orb,headY=ant ? 0.073:spider ? 0.022:scorpion ? 0.065:.012,headZ=scorpion ? 0.162:.209;

  // Three-segment legs with dorsal spurs, armored shins and hooked tarsi.
  // Alternate left and right foot groups to get a tripod gait.
  function legsFor(count,reach,rise,thickness){
    for(const s of SIDES)for(let i=0;i<count;i++){
      const t=i/(count-1)*2-1;
      const z=.145*t-(scorpion ? 0.07:0);
      const p=b.joint(body,s*.115,-.04,z);
      legs.push({p,s,beat:((i%2)*2-1)*s});
      const x=s*(reach-.115)*(1-Math.abs(t)*.17), y=rise-.075*Math.abs(t);
      const dz=t*(spider ? 0.25:.21), ground=.04-height;
      const r=thickness;
      oval(p,belly,0,0,0,r*1.24);
      sweep(p,black,[[0,0,0,r],[x*.31,y*.75,dz*.22,r*.75],[x*.68,y,dz*.56,r*.9]],7);
      sweep(p,scale,[[x*.05,y*.22,dz*.09,r*.74],[x*.3,y*.83,dz*.24,r*1.2],
        [x*.68,y,dz*.56,r],[x*.78,y*.96,dz*.65,r*.38]],8,.28);
      oval(p,trim,x*.71,y,dz*.56,r*1.04,r*1.06,r*1.03);
      spike(p,tier===3?fang:rim,[x*.67,y,dz*.58],[x*.81,y+.034,dz*.58],[x*.91,y+.074,dz*.53-.026],r*.62);
      sweep(p,black,[[x*.68,y,dz*.56,r*.71],[x*.89,.014,dz*.87,r*.75],
        [x*.93,ground*.67,dz,r*.45],[x,ground+.035,dz*1.1,r*.32]],7);
      sweep(p,scale,[[x*.68,y,dz*.55,r*.67],[x*.81,y*.54,dz*.74,r*1.21],
        [x*.9,0,dz*.89,r],[x*.95,ground*.46,dz*1.04,0]],8,.32);
      oval(p,trim,x*.875,.014,dz*.85,r*1.25,r*.46,r*1.26,.28*t,0,s*.36);
      spike(p,scale,[x*.926,ground*.46,dz*.95],[x*.953,ground*.738,dz*1.019],
        [x*1.063,ground*.94,dz*1.075-.037],r*.75);
      spike(p,fang,[x*.94,ground*.68,dz],[x,ground+.026,dz*1.1],[x*.98,ground,dz*1.1+.057],r*.58);
    }
  }

  // Claws are placed relative to the shoulder, so lunging and folding them
  // doesn't stretch or reorient the base legs.
  function claws(mode){
    for(const s of SIDES){
      const p=b.joint(body,s*.12,.01,.087);
      arms.push({p,s});
      const tall=mode==='mantis', digging=mode==='dig';
      const H=tall ? 0.22:digging?-.05:.034;
      sweep(p,belly,[[0,0,0,.057],[.089*s,H*.38,-.02,.074],[.19*s,H,.006,.049],
        [.233*s,H,.113,.056]],10,.15);
      sweep(p,scale,[[s*.059,H*.23,-.019,.062],[s*.138,H*.82,-.036,.077],
        [s*.201,H,0,.059],[s*.234,H,.106,.035]],10,.32);
      oval(p,trim,s*.225,H,.092,.055,.059,.037);
      if(tall){
        spike(p,scale,[.221*s,H,.074],[.201*s,H+.131,.163],[.193*s,H+.21,.223],.052,1.32);
        sweep(p,fang,[[.212*s,H+.16,.176,.032,.04],[.194*s,H+.08,.229,.046,.067],
          [.162*s,H-.014,.263,.036,.065],[.141*s,H-.173,.276,.02,.046],[.106*s,H-.299,.218,0]],9,.28);
        for(let k=0;k<3;k++)spike(p,rim,[s*(.188-k*.021),H+.039-k*.067,.218],
          [s*(.17-k*.029),H+.025-k*.067,.18],[s*(.157-k*.033),H-.022-k*.067,.147],.016);
      }else if(digging){
        plate(p,.214*s,H,.16,.112,.085,.155,scale,-.47);
        for(let k=-1;k<=1;k++)spike(p,fang,[(.209+.057*k)*s,H-.023,.225],
          [(.196+.064*k)*s,H-.079,.281],[(.158+.072*k)*s,H-.188,.327-.032*Math.abs(k)],.037);
      }else{
        plate(p,.216*s,H,.165,.101,.077,.118,scale,.11);
        oval(p,black,.202*s,H-.009,.178,.104,.055,.081);
        // Two opposing, inward-curled hooks with a row of smaller serrations.
        sweep(p,scale,[[.239*s,H,.17,.067],[.291*s,H+.022,.24,.066],
          [.296*s,H+.083,.312,.049],[.244*s,H+.105,.37,.028],[.16*s,H+.115,.424,0]],10,.29);
        spike(p,fang,[.297*s,H+.083,.311],[.244*s,H+.116,.384],[.143*s,H+.121,.436],.039);
        spike(p,trim,[.289*s,H+.046,.219],[.336*s,H+.106,.278],[.315*s,H+.154,.327],.035);
        spike(p,scale,[.156*s,H,.174],[.077*s,H-.055,.272],[.111*s,H-.026,.377],.063);
        spike(p,fang,[.089*s,H-.043,.282],[.102*s,H-.04,.36],[.15*s,H+.007,.412],.036);
        for(let k=0;k<3;k++)spike(p,fang,[s*(.25-k*.008),H+.031+k*.021,.248+k*.03],
          [s*(.223-k*.009),H+.01+k*.021,.268+k*.03],[s*(.181-k*.01),H+.01+k*.021,.274+k*.03],.02);
        oval(p,black,.211*s,H+.078,.177,.048,.028,.057);
        oval(p,gem,.211*s,H+.093,.177,.035,.026,.04);
      }
    }
  }

  if(scorpion){
    legsFor(3,.443,.129,.047);
    claws('pincer');
    oval(body,black,0,0,-.061,.175,.138,.31);
    for(let i=0;i<4;i++){
      const z=.033-i*.084,y=.035-i*.011;
      plate(body,0,y,z,.207-i*.016,.103-i*.008,.14);
      for(const s of SIDES){
        const x=s*(.188-i*.016);
        spike(body,trim,[x*.79,y+.005,z],[x,y+.046,z-.032],[x*1.14,y+.091,z-.108],.043);
        oval(body,glow,x*.86,y+.088,z,.019,.013,.026);
      }
    }
    tail=b.joint(body,0,.01,-.275);
    const spine=[[0,0,0,.079],[0,.087,-.095,.083],[0,.213,-.129,.077],
      [0,.35,-.129,.069],[0,.47,-.081,.065],[0,.544,.014,.061],[0,.563,.128,.063],
      [0,.543,.248,.073],[0,.486,.34,.046],[0,.398,.379,0]];
    hinge=b.joint(tail,0,.563,.128);
    const stinger=b.joint(hinge,0,-.563,-.128);
    sweep(tail,black,spine.slice(0,7),10);
    sweep(stinger,black,spine.slice(6),10);
    for(let i=1;i<8;i++){
      const [x,y,z,r]=spine[i],a=spine[i-1],c=spine[i+1];
      const segment=i<6?tail:stinger;
      const angle=-Math.atan2(c[1]-a[1],c[2]-a[2]);
      oval(segment,scale,x,y,z,r*1.27,r*1.41,r*1.15,angle);
      oval(segment,trim,x,y-(y-a[1])*.43,z-(z-a[2])*.43,r*1.14,r*1.19,r*.31,angle);
      const dy=Math.cos(angle),dz=Math.sin(angle);
      spike(segment,rim,[0,y+.047*dy,z+.047*dz],[0,y+.108*dy,z+.108*dz],
        [0,y+.145*dy-.045*dz,z+.145*dz+.045*dy],.039);
      for(const s of SIDES){
        oval(segment,black,s*r*1.17,y,z,.017,r*.47,r*.75,angle);
        oval(segment,glow,s*r*1.31,y,z,.013,r*.27,r*.49,angle);
      }
    }
    oval(stinger,gem,0,.502,.313,.073,.065,.08);
    spike(stinger,fang,[0,.501,.319],[0,.421,.421],[0,.28,.331],.058);
    spike(stinger,glow,[0,.424,.427],[0,.351,.406],[0,.28,.331],.016);
    for(const s of SIDES)spike(stinger,trim,[s*.054,.564,.269],[s*.069,.53,.357],[s*.021,.462,.42],.033);
  }

  if(ant||beetle||volatile||spider){
    legsFor(ant?2:spider?4:3,spider ? 0.487:.455,spider ? 0.25:ant ? 0.24:.145,beetle ? 0.053:.042);
    if(ant)claws('mantis');
    oval(body,belly,0,0,.016,.151,.135,.249);
    const bulk=ant ? 0.165:volatile ? 0.279:spider ? 0.246:.238;
    const y=ant ? 0.128:.084,z=ant?-.221:-.164;
    orb=b.joint(body,0,y,z);
    oval(orb,volatile?gem:black,0,0,0,bulk,bulk,bulk*1.12);
    if(volatile){
      // Exposed pulsating inner membrane guarded by hooked chitin ribs.
      for(const s of SIDES){
        for(let i=-1;i<=1;i++){
          const a=.224-i*i*.046;
          sweep(orb,scale,[[s*.094,-.204,i*.148,.054],[s*a,-.132,i*.165,.076],
            [s*(a+.05),.012,i*.154,.062],[s*a,.15,i*.156,.034],
            [s*(a-.087),.258,i*.121,.001]],9,.22,[0,0,1]);
          oval(orb,black,s*(a-.058),.195-i*i*.027,i*.14,.056,.062,.056);
          oval(orb,glow,s*(a-.054),.22-i*i*.027,i*.14,.039,.046,.05);
          spike(orb,rim,[s*a,-.028,i*.154],[s*(a+.08),.03,i*.164],
            [s*(a+.111),.104,i*.164-.027],.038);
        }
      }
      plate(orb,0,.24,0,.099,.04,.24);
      for(let i=-1;i<=1;i++)oval(orb,glow,0,.291,.102*i,.034);
    }else{
      const count=ant?3:4;
      for(let i=0;i<count;i++){
        const dz=(i/(count-1)-.5)*bulk*1.53;
        const r=Math.sqrt(1-(dz/bulk)**2);
        plate(orb,0,bulk*.58*r,dz,bulk*r*1.1,bulk*.54*r,bulk*.55,scale,-.21);
        for(const s of SIDES){
          oval(orb,rim,s*bulk*.87*r,bulk*.27*r,dz,.045,.061,.064);
          oval(orb,glow,s*(bulk*.87*r+.029),bulk*.28*r,dz,.026,.037,.043);
          const l=spider ? 0.134:ant ? 0.085:.062;
          spike(orb,trim,[s*.51*r*bulk,r*bulk*.85,dz],[s*.66*r*bulk,r*bulk+l*.56,dz-.044],
            [s*.74*r*bulk,r*bulk+l,dz-.134],.031);
        }
      }
    }
    plate(body,0,.092,.07,.173,.114,.155,scale,-.37);
    if(ant){
      spike(orb,fang,[0,-.01,-.103],[0,.037,-.162],[0,.129,-.246],.057);
      for(const s of SIDES)spike(body,rim,[.093*s,.08,.055],[.124*s,.178,-.018],[.175*s,.33,-.17],.041);
    }
    if(beetle||spider){
      for(const s of SIDES){
        // Roach carries caustic reservoirs. The matron has an elevated crest
        // with an egg cluster on each flank.
        if(beetle){
          plate(orb,.157*s,.085,.055,.101,.146,.213,scale,-.4);
          for(let i=0;i<3;i++){
            const x=s*(.176+i*.015), t=i*.081;
            sweep(orb,belly,[[x,.133,.114-t,.039],[x,.246,.11-t,.056],
              [x,.303+t*.48,.136-t,.038]],8);
            oval(orb,gem,x,.302+t*.48,.137-t,.038,.031,.04);
            oval(orb,glow,x,.319+t*.48,.142-t,.029,.021,.029);
          }
        }else{
          for(let i=-1;i<=1;i++)for(let j=0;j<2;j++){
            const x=s*(.205-i*i*.029+j*.025),h=.07-j*.077;
            oval(orb,fang,x,h,i*.074-.023*j,.052,.058,.054);
            oval(orb,glow,x+s*.039,h+.01,i*.074-.023*j,.018);
          }
          spike(orb,gold,[.104*s,.173,.093],[.137*s,.34,.045],[.111*s,.447,-.029],.053);
        }
      }
    }
  }

  if(cobra||worm||leech){
    // A grounded coil, overlapping ventral scutes, and a raised flexible neck.
    // The leech is lower and wider, with a cluster of hooked tendrils.
    const coil=[], count=19, r=worm ? 0.148:leech ? 0.113:.104;
    for(let i=0;i<=count;i++){
      const t=i/count,angle=t*PI*2.28-PI*.8;
      const radius=(worm ? 0.295:.345)*(1-t*.58);
      const x=Math.sin(angle)*radius,z=Math.cos(angle)*radius-.033;
      const y=r-height+.118*Math.pow(t,3),w=r*Math.min(1,t*3);
      coil.push([x,y,z,w]);
      if(i>1){
        const rot=Math.atan2(Math.cos(angle),-Math.sin(angle));
        oval(body,i%3===0?trim:scale,x,y+w*.23,z,w*1.08,w*.99,w*.72,0,rot);
        if(i%2===0)spike(body,trim,[x,y+w*.83,z],[x*.97,y+w*1.28,z],
          [x-Math.cos(angle)*.055,y+w*1.5,z+Math.sin(angle)*.055],w*.27);
      }
    }
    sweep(body,belly,coil,10,0,[0,1,0]);
    headY=cobra ? 0.422:worm ? 0.318:.206;
    headZ=cobra ? 0.145:worm ? 0.082:.162;
    const neck=[[0,-.128,.024,r],[0,-.042,-.107,r*1.14],[0,.035,-.168,r*1.22],
      [0,headY*.48,-.196,r*1.15],[0,headY*.82,-.147,r],
      [0,headY,-.037,r],[0,headY,headZ,r]];
    sweep(body,belly,neck,12);
    for(let i=0;i<6;i++){
      const [,y,z,w]=neck[i],ny=neck[i+1][1],nz=neck[i+1][2];
      const rot=-Math.atan2(ny-y,nz-z);
      oval(body,scale,0,y,z,w*1.17,w*1.11,.109,rot);
      oval(body,trim,0,y*.75+ny*.25,z*.75+nz*.25,w*1.18,w*1.13,.036,rot);
      for(const s of SIDES){
        oval(body,glow,s*w*1.1,y,z,.019,.029,.046,rot);
        spike(body,rim,[s*w*.95,y,z],[s*w*1.32,y+.057,z-.059],
          [s*w*1.48,y+.084,z-.117],.035);
      }
    }
    if(worm)claws('dig');
    if(cobra){
      for(const s of SIDES){
        // The enamel hood flares out either side of the jaw hinge.
        for(let i=0;i<5;i++){
          const t=i/4,y=.08+t*.36,w=.25+Math.sin(t*PI*.8)*.095;
          sweep(body,i%2?rim:scale,[[s*.042,y,-.106,.09,.053],[s*.17,y+.04,-.102,.101,.042],
            [s*w*.89,y+.087,-.077,.083,.021],[s*(w+.031),y+.141,-.117,0]],8,.28,[0,1,0]);
          spike(body,i%2?glow:fang,[s*.136,y+.019,-.061],[s*.225,y+.07,-.061],
            [s*w,y+.116,-.068],.019);
        }
      }
    }
    if(leech){
      for(const s of SIDES)for(let i=0;i<3;i++){
        const p=b.joint(body,s*.094,.025+i*.026,-.12+i*.081);
        feelers.push({p,s,i});
        const y=.215-i*.144,z=i*.176-.127;
        sweep(p,scale,[[0,0,0,.062],[.121*s,y*.58,z*.34,.046],[.244*s,y,z,.036],
          [.267*s,y+.048,z+.089,.027],[.212*s,y+.108,z+.159,.018],[.142*s,y+.083,z+.12,0]],9);
        for(let j=0;j<3;j++)oval(p,glow,s*(.129+.038*j),y*(.64+.124*j)+.016,z*(.39+.214*j),.022);
        spike(p,fang,[.215*s,y+.106,z+.15],[.169*s,y+.101,z+.14],[.128*s,y+.064,z+.093],.018);
      }
    }
  }

  if(wasp||priest||spitter){
    legsFor(2,.473,.128,.041);
    headY=spitter ? 0.349:.278;
    headZ=spitter ? 0.093:.117;
    oval(body,belly,0,-.067,-.155,.154,.137,.238,-.48);
    for(let i=0;i<4;i++){
      const w=.137-i*.018;
      plate(body,0,-.01-i*.058,-.105-.068*i,w,w*.79,.142,i%2===0?scale:trim,.55);
    }
    spike(body,fang,[0,-.149,-.251],[0,-.225,-.34],[0,-.163,-.444],.062);
    oval(body,black,0,.077,0,.132,.214,.113);
    for(let i=0;i<4;i++){
      const w=.122+i*.013;
      plate(body,0,.013+i*.057,.024,w,.073,.121,scale,-.44);
      oval(body,glow,0,-.021+i*.057,.124,.041,.024,.025);
    }
    if(spitter){
      oval(body,belly,0,.217,-.044,.128,.153,.139);
      for(const s of SIDES){
        oval(body,gem,.168*s,.139,0,.11,.174,.101,-.43,0,-.33*s);
        for(let i=0;i<4;i++){
          const a=i*PI/5-.52;
          const x=s*(.126+.079*Math.cos(a)),y=.177+.125*Math.sin(a);
          spike(body,rim,[x,y,-.08],[x*1.37,y+.063,-.094],[x*1.52,y+.155,-.178],.035);
          oval(body,glow,x,y,.074,.027);
        }
      }
    }else{
      for(const s of SIDES){
        const p=b.joint(body,.082*s,.154,-.087);
        wings.push({p,s});
        // Fluted, overlapping flight vanes with stiff contrasting veins.
        for(let j=0;j<6;j++){
          const t=j/5,x=s*(.358-.223*t),y=(priest ? 0.31:.294)-(priest ? 0.573:.386)*t;
          const z=-.084-.311*t;
          const membrane=priest?(j%2?belly:scale):(j%2?rim:gold);
          sweep(p,membrane,[[0,0,0,.031,.023],[x*.34,y*.56,z*.38,.082,.026],
            [x*.67,y*.92,z*.82,.078,.018],[x*.91,y,z,.05,.012],[x*1.08,y-.028,z-.034,0]],
            9,.24,[0,.8,.6]);
          spike(p,priest?fang:glow,[x*.11,y*.25,.006],[x*.55,y*.844,z*.667+.023],
            [x*1.06,y-.018,z-.021],.011);
          oval(p,black,x*.73,y*.96,z*.84+.01,.032,.042,.018);
          oval(p,glow,x*.73,y*.96,z*.84+.027,.018,.026,.012);
        }
        spike(p,trim,[0,0,0],[.109*s,.245,-.066],[.348*s,.343,-.146],.041);
        const arm=b.joint(body,.109*s,.164,.036);
        arms.push({p:arm,s});
        oval(arm,trim,.045*s,-.02,0,.074,.075,.073);
        sweep(arm,scale,[[0,0,0,.05],[.094*s,-.142,.021,.049],[.135*s,-.182,.109,.054],
          [.091*s,-.149,.201,.041],[.044*s,-.128,.271,.036]],8,.34);
        for(let j=-1;j<=1;j++)spike(arm,fang,[(.041+.018*j)*s,-.131,.256],
          [s*(.044+.026*j),-.101,.316],[(.017+.028*j)*s,-.042,.344],.017);
      }
      orb=b.joint(body,0,.094,.353);
      oval(orb,gem,0,0,0,.087);
      for(let i=0;i<7;i++){
        const x=Math.sin(i*PI*2/7),y=Math.cos(i*PI*2/7);
        oval(orb,glow,x*.075,y*.075,.033,.019);
      }
    }
  }

  head=b.joint(body,0,headY,headZ);
  if(worm||leech||spitter){
    // Concentric rings of hooked mouthparts around a luminous throat.
    const radius=spitter ? 0.13:leech ? 0.152:.18;
    oval(head,scale,0,0,0,radius*1.18,radius*1.18,.131);
    oval(head,black,0,0,.078,radius,radius,.088);
    oval(head,glow,0,0,.14,radius*.45,radius*.45,.033);
    for(let i=0;i<12;i++){
      const x=Math.cos(i*PI/6),y=Math.sin(i*PI/6),r=radius;
      oval(head,i%2?scale:trim,x*r,y*r,.068,.051,.051,.072);
      oval(head,glow,x*r,y*r,.135,.018);
      spike(head,fang,[x*r*.85,y*r*.85,.09],[x*r*.75,y*r*.75,.174],[x*r*.48,y*r*.48,.202],.029);
      if(spitter||i%2===0)spike(head,rim,[x*r,y*r,0],[x*r*1.4,y*r*1.4,-.042],
        [x*r*1.72,y*r*1.72,-.137],.038);
    }
  }else{
    // Recessed multi-eye sockets, brow plate, cheek barbs and paired fangs.
    oval(head,black,0,0,.039,.137,.113,.148);
    plate(head,0,.078,.04,.148,.086,.178,priest?fang:scale,-.28);
    if(scorpion||spider||ant){
      // Raised frontal enamel with a contrasting center seam.
      const crest=spider?gold:rim;
      sweep(head,crest,[[0,.136,-.058,.026,.013],[0,.191,.007,.039,.021],
        [0,.182,.074,.031,.014],[0,.135,.139,.021,.013],[0,.062,.176,0]],8,.28);
    }
    for(const s of SIDES){
      const n=spider?4:3;
      for(let i=0;i<n;i++){
        const x=s*(.054+i*.031),z=.158-i*.031,y=.037-i*.007,r=.037-i*.004;
        oval(head,black,x,y,z,r*1.45,r*1.19,r*1.28,.12,s*.26,s*.3);
        oval(head,glow,x+s*.008,y+.006,z+.016,r*1.27,r*.69,r,.1,s*.26,s*.41);
        if(!i)oval(head,black,x+s*.018,y+.007,z+.048,.008,.02,.009,.1,s*.26,s*.23);
      }
      spike(head,trim,[s*.045,.078,.171],[s*.149,.129,.034],[s*.178,.169,-.091],.03);
      spike(head,scale,[s*.098,-.047,.065],[s*.143,-.045,.119],[s*.161,-.004,.221],.041);
      spike(head,fang,[s*.093,-.028,.138],[s*.101,-.103,.213],
        [s*(cobra ? 0.086:.025),cobra?-.192:-.064,.255],.033);
      if(!priest&&!cobra)for(let k=0;k<2;k++)spike(head,fang,
        [s*(.018+.031*k),-.025,.169],[s*(.016+.031*k),-.051,.19],
        [s*(.015+.024*k),-.069,.186],.012);
      if(ant||wasp||spider){
        const y=wasp ? 0.2:.14,z=ant ? 0.228:-.189;
        spike(head,trim,[s*.062,.132,.063],[s*.128,y+.046,ant ? 0.117:-.003],[s*.182,y+.058,z],.019);
        oval(head,glow,s*.182,y+.058,z,.022,.024,.031);
      }
      if(tier>=2||priest||wasp){
        const l=tier===3 ? 0.244:.201;
        spike(head,gold,[s*.063,.115,-.039],[s*.113,.175,-.105],[s*.094,l,-.189],.044);
        oval(head,gem,.078*s,.145,-.016,.023);
      }
    }
    if(priest)spike(head,fang,[0,.059,.109],[0,.023,.245],[0,-.115,.282],.074,1.33);
    else if(cobra){
      for(const s of SIDES)spike(head,glow,[0,-.036,.175],[0,-.061,.246],[s*.036,-.048,.328],.009);
    }else{
      spike(head,trim,[0,.018,.153],[0,.018,.183],[0,-.033,.221],.035);
    }
  }
  let diadem;
  if(tier===3){
    diadem=b.joint(head,0,.06,0);
    const magma=material(ant?0xff5324:biolume,'glow');
    for(const s of SIDES){
      // Reverse-curved horns with bright seams between the chitin ridges.
      const tip=ant?.39:wasp||priest?.26:.32;
      const horn=(x,y,z,w)=>[s*x,y,z,w,w*.85];
      sweep(diadem,black,[horn(.08,0,.02,.074),horn(.17,.075,-.02,.081),
        horn(.24,.13,-.09,.068),horn(.295,.19,-.18,.05),
        horn(.32,tip*.77,-.235,.029),horn(.28,tip,-.31,0)],9,.23);
      spike(diadem,gold,[s*.246,.145,-.109],[s*.364,tip*.72,-.207],[s*.28,tip,-.31],.038);
      for(let j=0;j<3;j++){
        const x=s*(.12+j*.061),y=.059+j*.054,z=-j*.064;
        oval(diadem,rim,x,y,z,.061,.084,.088,-.54,0,-s*.64);
        oval(diadem,magma,x,y+.016,z+.022,.066,.024,.091,-.54,0,-s*.64);
        spike(diadem,scale,[x,y+.018,z],[x*1.03,y+.093,z-.032],[x*1.11,y+.148,z-.083],.044);
      }
    }
  }

  // Attack and cast are independent, progress-based visual clips. They read no
  // simulation state and can be sampled out of sequence by the shared renderer.
  return function pose({time=0,phase=0,move=0,attack=0,cast=0,hit=0,death=0,reduce=false}={}){
    const t=reduce?0:time,live=1-death;
    const breath=Math.sin(t*3.4+phase)*live, stride=t*15+phase;
    const walk=reduce?0:move*live;
    const wind=Math.sin(Math.min(1,attack/.23)*PI),strike=Math.sin(Math.min(1,Math.max(0,(attack-.13)/.65))*PI)**2;
    const pulse=Math.sin(cast*PI),flinch=Math.sin(hit*PI);
    const force=(reduce ? 0.14:1)*live;
    const thrust=(strike-.37*wind)*force;
    if(diadem){
      const flare=reduce?0:Math.max(strike,pulse,flinch)*live;
      diadem.scale.set(1+.15*flare,1+.17*flare,1);
      diadem.rotation.x=.23*flare;
    }
    body.position.set(0,height+.01*breath+walk*.025*Math.abs(Math.sin(stride))+.052*pulse*force-height*.49*death,
      (cobra ? 0.148:.084)*thrust-.065*flinch*force);
    body.rotation.set(.14*thrust-.15*pulse*force-.19*flinch*force+.19*death,
      .027*breath+.048*walk*Math.sin(stride),.72*death+.11*flinch*force);
    head.position.z=headZ+.067*thrust;
    head.rotation.set(-.037*breath-.13*thrust-.23*pulse*force+.34*death,
      .073*Math.sin(t*1.91+phase)*live,.016*breath+.17*flinch*force);
    for(const {p,s,beat} of legs){
      const step=Math.sin(stride)*beat*walk, lift=Math.max(0,Math.cos(stride)*beat)*walk;
      p.rotation.set(.253*step,-s*.146*step,s*(.23*lift-.025*breath+.77*death));
    }
    for(const {p,s} of arms){
      const slash=thrust*(ant ? 0.91:.31);
      p.rotation.set(slash-.09*breath-.29*wind*force-.23*pulse*force+.51*death,
        s*(.047*breath-.32*thrust+.17*wind*force),s*(-.077*breath+.41*pulse*force-.25*death));
    }
    if(tail){
      tail.position.z=-.275+.061*thrust;
      tail.rotation.set(.046*breath+.75*thrust-.069*wind*force-.79*death,
        .08*Math.sin(t*2.53+phase)*live,.066*Math.sin(t*2.03+phase)*live);
      hinge.rotation.x=-1.3*thrust-.064*breath;
    }
    if(orb){
      const swell=volatile ? 0.047*breath+.31*strike*force:.028*breath+.131*pulse*force;
      orb.scale.setScalar(1+swell);
      if(wasp||priest)orb.position.y=.094+.016*breath+.088*pulse*force;
    }
    for(const {p,s} of wings){
      const flap=Math.sin(t*(wasp?15:4)+phase);
      p.rotation.set(-.13*death,s*(flap*(wasp ? 0.284:.109)*live+.46*pulse*force),
        s*(.074*breath-.48*death));
    }
    for(const {p,s,i} of feelers){
      p.rotation.set(.13*Math.sin(t*4+phase+i)-.45*thrust,s*(.117*breath-.39*thrust),s*(.051*breath-.73*death));
    }
  };
}
