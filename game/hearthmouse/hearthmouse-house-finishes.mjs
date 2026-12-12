// Paint once per world. World-space UVs keep the same board size across
// ceiling cutouts and save a material (and draw call) per piece of wall.
const TAU = Math.PI * 2;
function paint(kind, ctx) {
  let seed = 84133;
  function random(){ seed = (Math.imul(seed,1664525)+1013904223)>>>0; return seed / 4294967296; }
  function rect(c,x,y,w,h){ctx.fillStyle=c;ctx.fillRect(x,y,w,h);}
  function oval(c,x,y,a,b=a,angle=0){
    ctx.fillStyle=c;ctx.beginPath();ctx.ellipse(x,y,a,b,angle,0,TAU);ctx.fill();
  }
  function line(c,w,...points){
    ctx.strokeStyle=c;ctx.lineWidth=w;ctx.beginPath();ctx.moveTo(points[0],points[1]);
    for(let i=2;i<points.length;i+=2)ctx.lineTo(points[i],points[i+1]);
    ctx.stroke();
  }
  function wash(x,y,u,v,...colors){
    const g=ctx.createLinearGradient(x,y,u,v);
    colors.forEach((c,i)=>g.addColorStop(i/(colors.length-1),c));return g;
  }
  function jewel(c,x,y,r){
    ctx.save();ctx.translate(x,y);ctx.rotate(Math.PI/4);rect(c,-r,-r,2*r,2*r);ctx.restore();
  }
  if(kind==="oak"){
    rect("#5e3222",0,0,512,512);
    for(let i=0;i<8;i++){
      const y=64*i, joint=Math.floor(random()*470)+16;
      const tone=["#c38957","#d2986c","#c28553","#be7b48","#cf9160"][i%5];
      rect(wash(0,y,0,y+64,"#f3c791",tone,tone,tone,"#94552e"),0,y+1,512,62);
      for(let j=0;j<34;j++){
        const h=y+4+random()*53, a=1.1+random()*3.4, f=random()*TAU;
        ctx.beginPath();ctx.moveTo(0,h);
        for(let x=0;x<=512;x+=8)ctx.lineTo(x,h+Math.cos(x/512*TAU+f)*a+Math.sin(x/512*TAU*3+f)*a*.42+random()*.55);
        ctx.lineWidth=.3+random()*1.6;ctx.strokeStyle=j%4?"#60331923":"#ffde972a";ctx.stroke();
      }
      rect("#6d372b",joint,y,2,64);rect("#f7c88b",joint+2,y+2,1,59);
      for(const side of [-1,1])for(const end of [10,53]){
        oval("#edc58b",joint+side*8,y+end+1,2.1);oval("#563629",joint+side*8,y+end,2);
      }
      const x=(joint+166)%464+21;
      for(let j=5;j>=1;j--)oval(j%2?"#723c2638":"#e4b67e70",x,y+30,j*4.7,j*1.15);
    }
  } else if(kind==="tile"){
    rect("#475a58",0,0,512,512);
    for(let y=0;y<512;y+=128)for(let x=0;x<512;x+=128){
      rect("#fff0cd",x+1,y+1,126,126);
      rect((x+y)%256?"#bbcec3":"#e7dec8",x+3,y+3,124,124);
      for(const offset of [9,13]) {
        ctx.strokeStyle="#829e9566";ctx.lineWidth=1;ctx.strokeRect(x+offset,y+offset,128-2*offset,128-2*offset);
      }
      for(const i of [0,128])for(const j of [0,128]){
        jewel("#386264",x+i,y+j,13);jewel("#e4b978",x+i,y+j,8);jewel("#25484c",x+i,y+j,5);
      }
      for(let i=0;i<45;i++)oval("#49645d16",x+random()*128,y+random()*128,random()*3,1);
    }
  } else if(kind==="paper"){
    // Botanical block print over stained recessed wainscoting.
    rect(wash(0,0,0,337,"#74472d","#f5d593","#efcd9b","#a9623e"),0,0,512,337);
    for(let x=0;x<513;x+=64){
      rect("#87563730",x+4,0,1,340);
      for(let y=x%128?-52:0;y<388;y+=104){
        line("#86493477",2,x,y-47,x+32,y,x,y+47,x-32,y,x,y-47);
        for(let j=0;j<6;j++)oval("#98493375",x+Math.sin(j*TAU/6)*9,y+Math.cos(j*TAU/6)*14,4,10,-j*TAU/6);
        jewel("#803c3088",x,y,3.5);
      }
    }
    rect("#5f382e",0,334,512,178);
    for(let x=0;x<512;x+=128) {
      rect("#c1894b",x+8,361,112,124);rect("#36272a",x+9,361,111,122);
      rect(wash(x,365,x+52,470,"#48302a","#8c5036","#55342e"),x+15,368,99,109);
      rect("#392427",x+23,376,83,93);rect("#a06443",x+24,378,82,91);
      for(let i=0;i<55;i++)rect("#48252627",x+25+random()*79,379,random()*1.6,89);
    }
    for(const y of [0,17,327,348,485,496])rect(wash(0,y,0,y+14,"#f0c078","#a26c43","#4f2f26","#271b1b"),0,y,512,15);
  } else if(kind==="rug"){
    rect("#822938",0,0,512,512);
    for(let j=0;j<=512;j+=64)for(let i=0;i<=512;i+=64){
      jewel("#a94039",i,j,21);jewel("#692637",i,j,16);
      jewel("#d49353",i,j,6);jewel("#f3c080",i+32,j+32,3);
    }
    for(const d of [5,12,44,49]){
      ctx.strokeStyle="#ecc383";ctx.lineWidth=d===12?5:2;ctx.strokeRect(d,d,512-d*2,512-d*2);
    }
    for(let i=0;i<4;i++){
      rect("#245356",15,15,482,27);
      for(let x=27;x<494;x+=22){jewel("#e0a254",x,28,7);jewel("#7e2822",x,28,4);}
      ctx.translate(512,0);ctx.rotate(Math.PI/2);
    }
    for(let i=0;i<512;i+=3){rect("#10081b23",0,i,512,1);rect("#ffdfa021",i,0,1,512);}
  } else if(kind==="moss"){
    rect("#547445",0,0,512,512);
    for(let j=0;j<2600;j++) {
      const x=random()*512,y=random()*512;
      oval(["#2b482c77","#769d5277","#92a7587d","#35482d69"][j%4],x,y,1+random()*9,random()*4,random()*TAU);
      if(j%7===0)line("#adbf72aa",1,x-5,y+4,x,y,x+2,y+6);
    }
  } else if(["night","horizon","stars"].includes(kind)){
    if(kind==="stars")rect("#14234a",0,0,512,512);
    else rect(wash(0,0,0,486,"#14234a","#274169","#497997","#d7907a"),0,0,512,512);
    for(let i=0;i<150;i++)oval("#ffedb1",random()*512,random()*(kind==="stars"?512:305),.35+random()*.93);
    if(kind==="stars")return;
    if(kind==="night"){
    const halo=ctx.createRadialGradient(279,179,23,279,179,112);
    halo.addColorStop(0,"#ffebb589");halo.addColorStop(1,"#ffffec00");
    rect(halo,0,0,512,512);oval("#fff3ca",279,179,29,45);
    }
    for(let j=0;j<2;j++){
      const c=j?"#0f2133":"#203b55";
      for(let x=-30;x<550;x+=21+random()*17){
        const y=268+j*76+random()*58;
        if(x%7<3){
          for(let i=0;i<6;i++){
            ctx.fillStyle=c;ctx.beginPath();ctx.moveTo(x,y+i*23-82);
            ctx.lineTo(x-8-i*2,y+i*23-33);ctx.lineTo(x+8+i*2,y+i*23-33);ctx.fill();
          }
          rect(c,x-3,y,6,240);
        } else {
          rect(c,x,y,33,251);rect(c,x+6,y-27,4,30);
          line(c,10,x-3,y+2,x+16,y-25,x+35,y+2);
          for(let i=0;i<6;i++)rect(random()>.6?"#ffd581":"#345068",x+4+i%3*10,y+16+Math.floor(i/3)*23,5,13);
        }
      }
    }
  } else if(kind==="clock"){
    rect("#543429",0,0,512,512);
    for(let i=0;i<4;i++){
      for(let j=0;j<7;j++)oval("#e5a654",34+j*11,34+j*11,22-j*2,5,-.78);
      ctx.translate(512,0);ctx.rotate(Math.PI/2);
    }
    for(const [r,c] of [[253,"#271920"],[247,"#f7bf65"],[239,"#704634"],[226,"#f4cb83"],[221,"#ffe2a3"],[167,"#814526"],[164,"#f9d386"],[139,"#275156"]])oval(c,256,256,r);
    ctx.translate(256,256);
    for(let i=0;i<60;i++){
      rect("#573631",-2,-219,4,8);
      if(i%5===0){
        jewel("#532529",0,-191,11);oval("#fbba58",0,-193,4);
        line("#efaf50",3,-14,-85,0,-133,14,-85,0,-44,-14,-85);
      }
      ctx.rotate(TAU/60);
    }
    line("#352638",13,-120,-69,0,0,149,-90);oval("#ecb664",0,0,17);oval("#623326",0,0,9);
  }
}

const cache=new WeakMap();
export function houseFinishes(world,I) {
  if(cache.has(world))return cache.get(world);
  const seed=world.root.getObjectByName("living-floor-slab")?.material.map;
  const styles=new Map();
  function material(kind) {
    if(styles.has(kind))return styles.get(kind);
    const m=new I.MeshStandardMaterial({color:0xffffff,roughness:kind==="tile"?.59:.86});
    if(seed && typeof document!=="undefined"){
      const canvas=document.createElement("canvas");canvas.width=canvas.height=512;
      const ctx=canvas.getContext("2d");
      if(ctx?.ellipse){
        paint(kind,ctx);
        const map=new seed.constructor(canvas);
        map.colorSpace=seed.colorSpace;map.wrapS=map.wrapT=seed.wrapS;
        map.anisotropy=2;
        const glow=["night","horizon","stars"].includes(kind)?1.3:kind==="clock"?.6:kind==="paper"?.115:.095;
        m.map=m.emissiveMap=map;m.emissive.setHex(0xffffff);m.emissiveIntensity=glow;
        if(["night","horizon","stars"].includes(kind)){m.color.setHex(0);m.fog=false;}
      }
    }
    m.userData.houseFinish=true;styles.set(kind,m);return m;
  }
  function finish(node,kind) {
    if(!node || !seed || typeof document==="undefined")return node;
    const m=material(kind);
    if(!m.map)return node;
    node.material=m;
    if(!["oak","tile","paper","moss"].includes(kind))return node;
    const g=node.geometry=node.geometry.clone(), {uv,position}=g.attributes;
    const p=node.position,s=node.scale;
    const span=kind==="paper"?3:kind==="moss"?2.1:kind==="oak"?1.76:1.54;
    const alongX=g.parameters.width*s.x>=g.parameters.depth*s.z;
    for(let i=0;i<uv.count;i++){
      const x=p.x+position.getX(i)*s.x,z=p.z+position.getZ(i)*s.z;
      if(kind==="paper")uv.setX(i,(alongX?x:z)/span);
      else uv.setXY(i,x/span,-z/span);
    }
    return node;
  }
  const api={finish,dispose(){for(const m of styles.values()){m.map?.dispose();m.dispose();}}};
  cache.set(world,api);return api;
}

export function finishInteriors(engine,I) {
  const {world}=engine, {finish}=houseFinishes(world,I);
  if(world.__houseFinished)return;
  world.__houseFinished=true;
  world.root.traverse(node=>{
    if(node.isHemisphereLight){
      // Keep the original evening key and the dark event dimmer, with some
      // warm bounce underneath tables, chins and shelf overhangs.
      node.groundColor.setHex(0xb49789);
      node.color.setHex(0xb6c7df);
    }
    if(!node.isMesh)return;
    const k=node.name;
    if(/^(?:living-floor-slab|study-floor)$/.test(k))finish(node,"oak");
    if(/^(?:kitchen-floor-slab|laundry-floor)$/.test(k))finish(node,"tile");
    if(/^(?:living|study)-rug$/.test(k))finish(node,"rug");
    if(/^(?:rebuilt-main-|north-wall-west|west-wall|east-wall-|partition-(?:north|south))/.test(k))finish(node,"paper");
    if(k==="window-recess")finish(node,"night");
    if(/^nest-(?:front-top|roof|west|north|south)$/.test(k)){
      node.material=node.material.clone();
      node.material.color.setHex(0xad6941);
      node.material.emissive.setHex(0x7d421c);
      node.material.emissiveIntensity=.41;
    }
  });
}
