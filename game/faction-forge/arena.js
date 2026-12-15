// The same grid supports a long horizontal table and the original portrait layout.
// Only the perimeter changes with the chapter. All floor heights remain at y=0.
const CHAPTERS = {
  'contested-forge': [0x4e6066, 0x293743, 0xbd854b, 0xff872a, 0xffed9d],
  'crystal-sanctum': [0x4e637f, 0x303650, 0xa49abf, 0x5dcfff, 0xdeffff],
  'blight-wastes':   [0x515e52, 0x2d3935, 0xb59051, 0x8fe353, 0xfffd91],
  'iron-frontier':   [0x636166, 0x383841, 0xca925e, 0xff5b21, 0xffd069]
};
const TAU = 2 * Math.PI;
const {sin, cos, min, max, floor} = Math;
function sequence(seed) {
  return () => ((seed = Math.imul(seed, 1664525) + 1013904223 >>> 0) / 4294967296);
}

function texture(T, bytes, n) {
  const map = new T.DataTexture(bytes, n, n);
  map.wrapS = map.wrapT = T.RepeatWrapping;
  map.minFilter = T.LinearMipmapLinearFilter;
  map.magFilter = T.LinearFilter;
  map.generateMipmaps = true;
  map.needsUpdate = true;
  return map;
}

// Seamless mineral pattern with a correlated normal map. Keep the source in
// linear space so the same texture can lightly weather both stone and brass.
function mineral(T, n) {
  const rand = sequence(7842), field = new Float32Array(n * n);
  const albedo = new Uint8Array(n * n * 4), normals = new Uint8Array(n * n * 4);
  const ease = x => x*x*(3-2*x), mix = (a,b,x) => a+(b-a)*x;
  for (let size=4, amp=.6; size<=n; size*=2,amp*=.68) {
    const samples = Float32Array.from({length:size*size}, () => 2*rand()-1);
    for (let y=0; y<n; y++) {
      const v=y*size/n, j=floor(v)*size, k=(j+size)%samples.length, ty=ease(v%1);
      for (let x=0; x<n; x++) {
        const u=x*size/n, a=floor(u), b=(a+1)%size, tx=ease(u%1);
        field[y*n+x] += amp*mix(mix(samples[j+a], samples[j+b], tx),mix(samples[k+a], samples[k+b], tx),ty);
      }
    }
  }
  // Weathered score marks cut through the mineral veins.
  for (let i=0; i<n/3; i++){
    const x=n*rand(),y=n*rand(),a=rand()*TAU,len=2+rand()**3*n*.26;
    for(let j=0;j<len;j++) {
      const u=floor(x+cos(a)*j+n)%n, v=floor(y+sin(a)*j+n)%n;
      const wear=sin(j/len*Math.PI)*.59;
      field[v*n+u]-=wear;
      field[((v+1)%n)*n+u]+=wear*.45;
    }
  }
  for (let i=0; i<field.length; i++) {
    const vein = max(0,1-Math.abs(field[i]+.14)*35);
    const fleck = rand()<.006 ? .38 : 0;
    field[i] += vein*.18 - fleck + (rand()-.5)*.25;
    const value = min(255,max(60,219+field[i]*81-fleck*95));
    albedo.set([value, value, value, 255],i*4);
  }
  for (let i=0; i<field.length; i++) {
    const dx = field[i%n===n-1 ? i+1-n : i+1]-field[i];
    const dy = field[(i+n)%field.length]-field[i];
    normals.set([128-dx*61,128-dy*61,254,255],i*4);
  }
  return {map:texture(T,albedo,n), normalMap:texture(T,normals,n)};
}

// Append static faces by finish. This keeps even a fully ornamented arena down
// to a handful of batches and avoids building hundreds of Object3Ds.
function faces(T) {
  const positions=[], colors=[], uv=[];
  function vertex(a, c) {
    positions.push(...a);
    colors.push(c.r,c.g,c.b);
    uv.push(a[0]*.7+a[1]*.32,a[2]*.7+a[1]*.68);
  }
  function tri(a,b,c,tint,second=tint,third=tint) {
    vertex(a,tint); vertex(b,second); vertex(c,third);
  }
  function quad(a,b,c,d,color,top=color) {
    tri(a,b,c,color,color,top);tri(c,d,a,top,top,color);
  }
  function join(lo,hi,color,top=color) {
    for(let i=0;i<lo.length;i++){
      const j=(i+1)%lo.length;
      quad(lo[i],lo[j],hi[j],hi[i],color,top);
    }
  }
  function cap(points,color) {
    for(let i=1;i+1<points.length;i++)tri(points[0],points[i],points[i+1],color);
  }
  function geometry() {
    const g = new T.BufferGeometry();
    g.setAttribute('position',new T.Float32BufferAttribute(positions,3));
    g.setAttribute('color',new T.Float32BufferAttribute(colors,3));
    g.setAttribute('uv',new T.Float32BufferAttribute(uv,2));
    g.computeVertexNormals();
    return g;
  }
  return {tri,quad,join,cap,geometry};
}

function rectangle(x,y,z,w,d,cut) {
  const a=w*.5,b=d*.5;
  return (cut ? [[-a+cut,b],[a-cut,b],[a,b-cut],[a,-b+cut],[a-cut,-b],[-a+cut,-b],[-a,-b+cut],[-a,b-cut]]
    : [[-a,b],[a,b],[a,-b],[-a,-b]]).map(([u,v])=>[x+u,y,z+v]);
}
function ring(x,y,z,r,n=8,angle=0) {
  return Array.from({length:n},(_,i)=>[x+r*sin(angle+i*TAU/n),y,z+r*cos(angle+i*TAU/n)]);
}
function block(batch,x,y,z,w,h,d,color,cut=0) {
  const top = rectangle(x,y+h,z,w,d,cut);
  batch.join(rectangle(x,y,z,w,d,cut),top,color);
  batch.cap(top,color);
}
function post(batch,x,y,z,lower,upper,h,color,n=8,dx=0,dz=0) {
  const top = ring(x+dx,y+h,z+dz,upper,n);
  batch.join(ring(x,y,z,lower,n),top,color);
  batch.cap(top,color);
}
function floorEtching(T, size) {
  const f=faces(T), white=new T.Color(1,1,1), shade=new T.Color(.35,.38,.4);
  const edge=rectangle(0,-.046,0,.981,.981,.056);
  const top=rectangle(0,0,0,.931,.931,.04);
  f.join(rectangle(0,-.165,0,.981,.981,.056),edge,new T.Color(.05,.06,.07),shade);
  f.join(edge,top,shade,new T.Color(1.38,1.37,1.31));
  const panel=rectangle(0,0,0,.894,.894,.038);
  const lip=new T.Color(.8,.82,.83);
  f.join(top,panel,lip,white);
  f.cap(panel,white);
  // Corner dovetails and interrupted gilt tracery, inset into each slab.
  if(size<600){
    const brass=new T.Color(2.62,1.31,.61);
    for(let i=0;i<4;i++){
      const corner=(u,v)=>[[u,v],[v,-u],[-u,-v],[-v,u]][i];
      const at=(u,v)=>{const [x,z]=corner(u,v);return [x,.002,z];};
      f.quad(at(.407,.356),at(.425,.361),at(.425,.228),at(.407,.181),brass);
      f.quad(at(.358,.425),at(.425,.361),at(.407,.35),at(.343,.407),brass);
      f.quad(at(.181,.407),at(.228,.425),at(.358,.425),at(.351,.407),brass);
      f.tri(at(.316,.381),at(.381,.316),at(.31,.31),brass);
    }
  }
  return f.geometry();
}

/** A small flying-forge diorama. Time is in seconds. No simulation state. */
export function buildArena(T, columns, rows, theme, detail=true) {
  const root = new T.Group(), random=sequence(315+rows);
  root.name='Forge arena';
  const [tile,wall,alloy,fire,heart]=(CHAPTERS[theme]||CHAPTERS['contested-forge']).map(c=>new T.Color(c));
  const landscape=columns>rows, cx=columns/2, cz=rows/2;
  const teams=[new T.Color(0xff5070),new T.Color(0x4bdfff)];
  const teamAt=(x,z)=>teams[landscape ? +(x>=cx) : +(z<cz)];
  const tint=(c,k)=>c.clone().multiplyScalar(k);
  const gold=tint(alloy,1.56), dark=tint(wall,.39);
  const ornate=detail&&columns*rows<=512;
  const maps=mineral(T,detail?256:128);
  const standard=(roughness,metalness,ns)=>new T.MeshStandardMaterial({
    ...maps, vertexColors:true, metalness, roughness, normalScale:new T.Vector2(ns,ns)
  });
  const slate=standard(.81,.08,1.3), gilding=standard(.42,.33,.45);
  const unlit=new T.MeshBasicMaterial({vertexColors:true, toneMapped:false});
  function mesh(g,m,count=0) {
    const object=count ? new T.InstancedMesh(g,m,count) : new T.Mesh(g,m);
    object.receiveShadow=m!==unlit;
    root.add(object);
    return object;
  }

  const grid=mesh(floorEtching(T,columns*rows),slate,columns*rows);
  const matrix=new T.Matrix4();
  for(let z=0;z<rows;z++)for(let x=0;x<columns;x++){
    const i=z*columns+x;
    const fade=min(1,min(x+1,z+1,columns-x,rows-z)*.22+.61);
    const tintTeam=teamAt(x,z);
    const tone=tint(tile,(.80+random()*.16+((x+z)%2)*.16)*fade);
    tone.lerp(tint(tintTeam,.3),.075+.09*(1-fade));
    grid.setMatrixAt(i,matrix.makeRotationY(floor(random()*4)*TAU/4).setPosition(x+.5,0,z+.5));
    grid.setColorAt(i,tone);
  }
  const stone=faces(T), metal=faces(T), lit=faces(T);
  block(stone,cx,-.34,cz,columns+.37,.18,rows+.37,dark,.18);
  block(metal,cx,-.29,cz,columns+.63,.052,rows+.63,alloy,.18);
  block(stone,cx,-.238,cz,columns+.65,.075,rows+.65,wall,.18);

  // A central sun compass straddles the divide, set flush with the tiles.
  function band(batch,r,width,y,color) {
    batch.join(ring(cx,y,cz,r,64),ring(cx,y,cz,r-width,64),color);
  }
  const antique=tint(alloy,.58);
  band(metal,1.55,.022,.004,antique);
  band(metal,1.49,.009,.004,alloy);
  band(metal,.58,.035,.004,antique);
  band(metal,.52,.012,.004,gold);
  for(let i=0;i<32;i++){
    const a=i*TAU/32;
    const p=(radius,offset=0)=>[cx+radius*sin(a+offset),.006,cz+radius*cos(a+offset)];
    if(i%4===0){
      const tip=p(i%8===0?1.4:1.06);
      metal.tri(p(.17),tip,p(.38,.36),antique);
      metal.tri(p(.17),p(.38,-.36),tip,alloy);
    } else if(i%2===0){
      metal.tri(p(.7),p(.87,-.055),p(1.08),antique);
      metal.tri(p(.7),p(1.08),p(.87,.055),gold);
    }
    metal.tri(p(1.48,-.026),p(1.48,.026),p(i%4===0?1.35:1.42),alloy);
  }
  band(metal,.186,.052,.007,gold);
  lit.cap(ring(cx,.008,cz,.126,4),heart);
  const line=(distance,offset)=>landscape ? [cx+offset,.005,cz+distance] : [cx+distance,.005,cz-offset];
  for(let i=-min(cx,cz);i<min(cx,cz);i++){
    if(i===-1||i===0)continue;
    lit.quad(line(i+.08,-.012),line(i+.94,-.012),line(i+.94,.012),line(i+.08,.012),tint(fire,.72));
  }

  // A raised rim, with paired rails, luminous team channels and bolted clamps.
  for(let side=0;side<4;side++){
    const alongX=side%2===0, length=alongX?columns:rows;
    const at=(s,r)=>[[s,-r],[columns+r,s],[columns-s,rows+r],[-r,rows-s]][side];
    function course(batch,s,r,y,w,d,h,color,cut=0){
      const [x,z]=at(s,r);
      block(batch,x,y,z,alongX?w:d,h,alongX?d:w,color,cut);
    }
    course(stone,length/2,.17,-.17,length+.01,.34,.185,wall);
    course(metal,length/2,.043,.015,length,.05,.044,alloy);
    course(metal,length/2,.301,.015,length,.064,.07,gold);
    for(let i=0;i<length;i++){
      const team=teamAt(...at(i+.5,0));
      course(metal,i+.5,.172,.014,.935,.157,.031,tint(alloy,.48),.04);
      course(stone,i+.5,.172,.044,.891,.126,.012,dark,.039);
      course(lit,i+.5,.172,.057,.75,.044,.007,tint(team,.69),.017);
      course(metal,i,.17,.017,.098,.328,.082,gold,.018);
      if(ornate){
        const [x,z]=at(i,.17);
        post(stone,x,.101,z,.039,.027,.017,dark,6);
      }
    }
  }

  const burners=[], spill=[];
  function brazier(x,z,size) {
    const t=teamAt(x,z);
    const shoulder=.25*size;
    post(stone,x,-.32,z,.4*size,.34*size,.42,wall);
    post(metal,x,.1,z,.36*size,.36*size,.059,alloy);
    post(stone,x,.159,z,.313*size,.29*size,shoulder,dark);
    post(lit,x,.153+shoulder,z,.3*size,.3*size,.042,t);
    post(metal,x,.192+shoulder,z,.307*size,.393*size,.115,alloy);
    post(metal,x,.307+shoulder,z,.393*size,.393*size,.05,gold);
    post(stone,x,.357+shoulder,z,.336*size,.336*size,.009,dark);
    post(lit,x,.367+shoulder,z,.31*size,.301*size,.003,fire);
    for(let i=0;i<8;i++) {
      const dx=sin(i*TAU/8)*size, dz=cos(i*TAU/8)*size;
      post(metal,x+dx*.324,.22+shoulder,z+dz*.324,.052*size,.012,.245*size,gold,4,dx*.07,dz*.07);
    }
    burners.push([x,.37+shoulder,z,size]);
  }
  for(const x of [-.61,columns+.61]){
    const dir=x<0?-1:1;
    block(stone,x,-.38,cz-.27,.61,.33,rows+1.03,wall,.16);
    for(let i=0;i<rows;i++){
      block(stone,x,-.051,i+.5,.543,.091,.963,tint(wall,.82+random()*.28),.09);
      if(ornate){
        block(metal,x+dir*.219,.04,i+.5,.039,.021,.753,antique);
        if(i%2===0){
          block(stone,x,.041,i+.5,.25,.026,.642,dark,.053);
          for(let k=-1;k<=1;k++)block(metal,x,.068,i+.5+.168*k,.225,.028,.043,alloy);
        }
      }
      if(i%2===1){
        block(metal,x,.041,i+.5,.282,.019,.32,alloy,.109);
        post(stone,x,.06,i+.5,.113,.078,.07,dark,6);
        post(metal,x,.13,i+.5,.078,.023,.044,gold,6);
      }
    }
    brazier(x,-.42,1);
    brazier(x,rows-.018,.88);
    if(ornate)brazier(x,cz,.74);
    for(const z of [1.3,rows-1.3]){
      // Two smaller fluted spires support a forked, folded standard.
      const notch=teamAt(x,z);
      const pole=x+dir*.24;
      post(metal,pole,.016,z,.144,.09,.193,alloy);
      post(stone,pole,.209,z,.092,.064,.934,dark);
      post(metal,pole,1.143,z,.121,.006,.253,gold,4);
      for(let j=0;j<6;j++){
        const edge=i=>[pole-.244+.488*i/6,z+sin(i*1.62)*.045+.102];
        const [x0,z0]=edge(j),[x1,z1]=edge(j+1);
        const a=.272+.05*(3-Math.abs(j-3)),b=.272+.05*(3-Math.abs(j+1-3));
        const dye=tint(notch,(j===0||j===5) ? .87 : .41);
        stone.quad([x0,a,z0],[x1,b,z1],[x1,1.064,z1],[x0,1.064,z0],dye,tint(dye,.71));
      }
      block(metal,pole,1.052,z+.091,.59,.042,.08,alloy);
      lit.cap([[pole,.627,z+.16],[pole+.09,.753,z+.16],[pole,.924,z+.16],[pole-.09,.753,z+.16]],heart);
    }
  }

  block(stone,cx,-.35,-.634,columns+.62,.328,.64,wall,.18);
  for(let i=0;i<columns;i++) {
    const x=i+.5,z=-.67;
    const h=.168+random()*.064;
    block(stone,x,-.024,z,.962,h,.615,tint(wall,.72+random()*.43),.08);
    block(metal,x,h-.024,z,.835,.06,.495,alloy,.1);
    const distance=Math.abs(x-cx);
    if(distance<1 || distance%3===.5){
      const size=distance<1 ? .31 : .139;
      post(stone,x,h,z,.285,.215,size,dark);
      post(lit,x,h+size,z,.218,.208,.068,fire);
      post(metal,x,h+size+.068,z,.214,.009,.19,gold,4);
      if(ornate){
        for(const offset of [-.108,0,.108]){
          block(metal,x+offset,h,z+.217,.036,size,.078,alloy);
        }
      }
      spill.push([x,h+size+.06,z+.16,.87]);
    } else if(theme==='crystal-sanctum'||theme==='blight-wastes'){
      for(let j=-1;j<=1;j++) {
        const high=(j===0 ? .49 : .21)+random()*.157;
        post(stone,x+j*.16,h,z,.128,.004,high,tint(fire,.75),5,j*.129,0);
        post(lit,x+j*.16,h,z+.088,.028,.004,high*.8,fire,4,j*.105,-.057);
      }
      spill.push([x,h+.22,z+.14,.89]);
    } else if(theme==='iron-frontier'){
      for(const dx of [-.21,0,.21]){
        const rise=.22+random()*.151;
        post(stone,x+dx,h,z,.105,.092,rise,dark);
        post(metal,x+dx,h+rise,z,.115,.115,.044,alloy);
        post(lit,x+dx,h+rise+.044,z,.081,.08,.01,fire);
      }
      spill.push([x,h+.396,z,.8]);
    } else {
      block(stone,x,h+.037,z,.73,.043,.367,dark,.09);
      for(let j=-2;j<=2;j++)block(lit,x+j*.12,h+.082,z,.064,.007,.232,tint(fire,.83));
      spill.push([x,h+.086,z,.91]);
    }
  }
  mesh(stone.geometry(),slate);
  mesh(metal.geometry(),gilding);
  mesh(lit.geometry(),unlit);

  const update=forgeFire(T,mesh,burners,spill,fire,heart,random,ornate);
  update(0,true);
  return {root, update, dispose(){
    const materials = new Set(), textures = new Set();
    for(const obj of root.children) {
      obj.geometry.dispose();
      materials.add(obj.material);
      if(obj.isInstancedMesh)obj.dispose?.();
    }
    for(const m of materials) {
      if(m.map)textures.add(m.map);
      if(m.normalMap)textures.add(m.normalMap);
      m.dispose();
    }
    for(const t of textures)t.dispose();
    root.clear();
  }};
}

function forgeFire(T,mesh,burners,spill,fire,heart,random,ornate) {
  const n=64, pixels=new Uint8Array(n*n*4);
  for(let i=0;i<n*n;i++){
    const r=Math.hypot((i%n+.5)/n-.5,(floor(i/n)+.5)/n-.5);
    pixels.set([255,255,255,Math.round(255*max(0,1-2*r)**3)],i*4);
  }
  const halo=mesh(new T.PlaneGeometry(1,1),new T.MeshBasicMaterial({
    color:fire, map:texture(T,pixels,n), transparent:true, depthWrite:false,
    blending:T.AdditiveBlending, toneMapped:false
  }),burners.length*2+spill.length);
  const sparks=ornate?15:3, tongues=ornate?6:3;
  const flame=mesh(new T.OctahedronGeometry(1),new T.MeshBasicMaterial({toneMapped:false}),burners.length*(sparks+tongues));
  flame.frustumCulled=halo.frustumCulled=false;
  const temp=new T.Object3D();
  const seed=Array.from({length:flame.count},(_,i)=>{
    flame.setColorAt(i,i%(sparks+tongues)%3 ? fire : heart);
    return random()*TAU;
  });
  let fixed=false;
  return function update(timeSeconds,reducedMotion=false) {
    if(fixed&&reducedMotion)return;
    fixed=reducedMotion;
    const t=reducedMotion?0:timeSeconds;
    let id=0;
    temp.rotation.set(-.79,0,0);
    spill.forEach(([x,y,z,k],i)=>{
      temp.position.set(x,y,z+.05);
      temp.scale.set(k*(1+.106*sin(4*t+i*19)),k*.63,k);
      temp.updateMatrix();
      halo.setMatrixAt(burners.length*2+i,temp.matrix);
    });
    burners.forEach(([x,y,z,k],i)=>{
      const pulse=.96+.067*sin(t*6.6+i)+.045*sin(t*12.3-i);
      temp.position.set(x,y+.221*k,z);
      temp.rotation.set(-.79,0,0);
      temp.scale.setScalar(1.87*pulse*k);
      temp.updateMatrix();
      halo.setMatrixAt(2*i,temp.matrix);
      temp.position.set(x,.07,z);
      temp.rotation.set(-Math.PI/2,0,0);
      temp.scale.setScalar(2.67*pulse*k);
      temp.updateMatrix();
      halo.setMatrixAt(2*i+1,temp.matrix);
      for(let j=0;j<tongues+sparks;j++,id++){
        const a=seed[id];
        if(j<tongues){
          const r=j===0?0:.153*k;
          const h=(j===0?.38:.24)*k*(1+.22*sin(5.5*t+a));
          temp.position.set(x+sin(j*2.4)*r,y+h*.51,z+cos(j*2.4)*r);
          temp.rotation.set(.21*sin(a+4*t),a,.29*cos(t*5+a));
          temp.scale.set(.119*k,h,.128*k);
        }else{
          const age=(a+t*(.64+.23*sin(a)))%1, r=k*(.168+.206*age);
          const width=.026*(1-age);
          temp.position.set(x+r*cos(a*15+age),y+k*(.13+.79*age),z+r*sin(a*15-age));
          temp.rotation.set(.14,a,.28*sin(a));
          temp.scale.set(width,width*2.12,width);
        }
        temp.updateMatrix();
        flame.setMatrixAt(id,temp.matrix);
      }
    });
    flame.instanceMatrix.needsUpdate=halo.instanceMatrix.needsUpdate=true;
  };
}
