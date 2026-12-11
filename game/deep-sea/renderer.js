/* Deep Sea's forward renderer. All models and surface maps are built locally. */
(() => {
  'use strict';
  const clamp = (n, a, b) => Math.max(a, Math.min(b, n));
  const IDENTITY = new Float32Array([1,0,0, 0,1,0, 0,0,1]);
  const ZERO = {x:0,y:0,z:0};
  const MAT = {skin:0,smooth:0,sand:1,horizon:1.25,rock:2,coral:3,kelp:4,glow:5,metal:6};
  const SPAN = 160;
  const CAMERA = `
    uniform vec3 uCamera;
    uniform mat3 uView;
    uniform vec2 uLens,uClip;
    vec4 projectPoint(vec3 p){
      vec3 v = uView * (p-uCamera);
      return vec4(v.xy*uLens, v.z*uClip.x-uClip.y, v.z);
    }`;
  const MESH_VERT = `
    attribute vec3 aPos, aNormal, aColor, aSkin;
    attribute vec2 aUV;
    ${CAMERA}
    uniform mat3 uBasis;
    uniform vec3 uOffset, uScale, uMapOrigin;
    uniform float uPhase, uBite, uTime, uMat, uSwim;
    varying vec3 vWorld, vNormal, vColor;
    varying vec2 vUV;
    varying float vSurface;
    void main(){
      vec3 p=aPos, n=aNormal;
      float w=aSkin.x;
      if(uMat<0.5){
        float tail=max(0.0,w), fin=max(0.0,-w);
        float wave = uPhase+p.z*.165;
        if(aSkin.y>3.5 && aSkin.y<4.5){
          p.y+=sin(uPhase+p.z*.1)*tail*1.7;
          n.z-=n.y*cos(uPhase+p.z*.1)*tail*.17;
        }else if(aSkin.y>4.5){
          float beat=sin(uPhase*.8+p.z*.37)*tail;
          p.x*=1.+beat*.11;p.y+=beat*.22;
        }else{
          p.x += sin(wave)*tail*(1.65+uSwim*.8);
          n.z -= n.x*cos(wave)*tail*.27;
        }
        p.y += sin(uPhase*.88)*fin*1.38;
        if(aSkin.y>.5 && aSkin.y<1.5){
          float b=uBite*.45;
          p.yz = mat2(cos(b),sin(b),-sin(b),cos(b))*(p.yz-vec2(0.,2.))+vec2(0.,2.);
          n.yz = mat2(cos(b),sin(b),-sin(b),cos(b))*n.yz;
        }else if(aSkin.y>1.5 && aSkin.y<2.5){
          p.y += sin(uPhase*.74+p.z*.6)*abs(w)*.52;
        }else if(aSkin.y>2.5 && aSkin.y<3.5){ p.x+=sin(uPhase*.8+p.y*.5)*abs(w)*.4; }
      }
      vec3 world=uBasis*(p*uScale)+uOffset;
      if(uMat>0.5 && abs(w)>.001){
        float a=uTime*1.23+(world.x+uMapOrigin.x)*.053+(world.z+uMapOrigin.z)*.061;
        world.x += w*(sin(a)*1.35+sin(a*.47)*.85);
        world.z += w*cos(a*.79)*.84;
        n.x += w*.08*cos(a);
      }
      vWorld=world; vNormal=normalize(uBasis*(n/max(abs(uScale),vec3(.001))));
      vColor=aColor; vUV=aUV; vSurface=aSkin.z;
      gl_Position=projectPoint(world);
    }`;
  const MESH_FRAG = `
    precision highp float;
    varying vec3 vWorld, vNormal, vColor;
    varying vec2 vUV;
    varying float vSurface;
    uniform sampler2D uAtlas;
    uniform vec3 uWater, uLight, uCamera, uPlayer, uMapOrigin;
    uniform float uTime, uMat, uFog, uSun, uAlert, uSize, uHero, uGiant, uTerrainFog;
    uniform vec3 uDetailedArea;
    float caustic(vec2 x){
      x *= .077;
      x += .75*vec2(sin(x.y*1.11+uTime*.48),cos(x.x*.93-uTime*.39));
      float a=sin(x.x+x.y*.40+uTime*.36)+.69*sin(x.y*1.33-x.x*.58-uTime*.42);
      float b=sin(x.y*.81+x.x*.38-uTime*.25)+.74*sin(x.x*1.49+x.y*.37+uTime*.33);
      return pow(max(0.,1.-min(abs(a),abs(b))),7.);
    }
    void main(){
      vec3 n=normalize(vNormal), view=normalize(uCamera-vWorld);
      vec3 surfacePoint=vWorld+uMapOrigin;
      if(uMat>1.1 && uMat<1.5 && max(abs(vWorld.x-uDetailedArea.x),abs(vWorld.z-uDetailedArea.y))<uDetailedArea.z)discard;
      vec3 sunDir=normalize(vec3(.38,.86,.32));
      float distanceToEye=length(uCamera-vWorld);
      // Cut a sightline through animals or towers between the chase camera and the player.
      // Discard near the lens as well, so the inside of a passing animal never fills the screen.
      if(uHero<.5 && (uMat<.5 || uMat>1.5)){
        vec3 toHero=uPlayer-uCamera, fromEye=vWorld-uCamera;
        float along=dot(fromEye,toHero)/max(.01,dot(toHero,toHero));
        float lateral=length(fromEye-along*toHero);
        float clearRadius=3.4+along*(3.2+uSize*2.);
        float obstruction=(1.-smoothstep(clearRadius,clearRadius+2.1,lateral))*(1.-smoothstep(.78,.98,along));
        float nearBody=max(9.,min(52.,uGiant*.60));
        float fade=max(1.-smoothstep(nearBody*.38,nearBody,distanceToEye),obstruction);
        vec2 pixel=mod(floor(gl_FragCoord.xy),4.);
        float grain=fract(dot(pixel,vec2(.754877,.569840))+.13);
        if(fade>grain)discard;
      }
      float facing=abs(dot(n,view));
      float top=max(n.y,0.);
      float shine=0., emission=0.;
      vec3 c=vColor;
      if(uMat<.5){
        float scalePattern=texture2D(uAtlas,vUV*vec2(2.4,1.2)).b;
        if(vSurface<.5){
          c *= .87+.20*scalePattern;
          c += vec3(.025,.037,.045)*scalePattern*(1.-facing);
          shine=.4+.36*scalePattern;
        }else if(vSurface<1.5){ shine=.9; }
        else if(vSurface<2.5){
          float rib=pow(.5+.5*cos((vUV.y*14.+vUV.x*.38)*6.283),6.);
          c*=.89+.16*rib; shine=.36;
        }else if(vSurface<3.5){emission=.85;shine=.48;}
        else{ c*=.91+.13*texture2D(uAtlas,vUV*3.).r;shine=.5; }
      }else{
        vec2 st=abs(n.y)>.58?surfacePoint.xz:(abs(n.x)>abs(n.z)?surfacePoint.zy:surfacePoint.xy);
        vec4 map=texture2D(uAtlas,st*.025);
        float broad=texture2D(uAtlas,st*.0065).r;
        if(uMat<1.5){
          float ripple=sin(st.x*.91+st.y*.39+5.4*broad+2.3*map.r);
          float sandGrain=texture2D(uAtlas,st*.24).g;
          c*=.73+.19*broad+.14*map.r+.13*sandGrain+.045*ripple;
          c+=vec3(.12,.094,.051)*pow(sandGrain,7.);
          float shadow=length((vWorld.xz-uPlayer.xz)/vec2(3.7,6.2))/max(uSize,.3);
          c*=1.-.22*exp(-shadow*shadow)*exp(-max(0.,uPlayer.y-vWorld.y)*.023);
        }else if(uMat<2.5 || uMat>5.5){
          float seam=smoothstep(.26,.67,broad*.55+map.g*.45);
          c*=.65+.31*map.r+.26*seam;
          c+=vec3(.035,.065,.047)*top*smoothstep(.45,.70,broad);
          shine=uMat>5.5?.42:.10;
        }else if(uMat<3.5){
          c*=.84+.19*map.g+.09*map.b;shine=.23;
        }else if(uMat<4.5){
          float vein=pow(.5+.5*cos(vUV.x*34.+vUV.y*8.),5.);
          c*=.86+.11*vein+.12*map.r;shine=.40;
        }else{ emission=.91; }
        if(vSurface>2.5 && vSurface<3.5)emission=.42;
      }
      float diffuse=max(dot(n,sunDir),0.);
      float side=max(dot(n,normalize(vec3(-.78,.24,-.54))),0.);
      vec3 lighting=vec3(.44,.54,.61)+uLight*(.16+.43*diffuse*uSun)+vec3(.07,.12,.14)*side;
      if(uMat<.5)lighting+=vec3(.15,.14,.14)+.12*facing;
      c*=lighting;
      float ca=caustic(surfacePoint.xz+surfacePoint.y*vec2(.40,.27));
      c += (.09+c*.24)*uLight*ca*uSun*(.22+.78*top)*exp(-distanceToEye*.003);
      c+=shine*pow(max(dot(n,normalize(view+sunDir)),0.),24.)*(vec3(.25)+uLight*.44);
      c+=shine*pow(1.-facing,3.)*vec3(.07,.14,.17);
      c+=emission*vColor*(.56+.13*sin(uTime*2.+vWorld.z*.03));
      if(uAlert>.0 && vSurface>2.5 && vSurface<3.5)c=mix(c,vec3(1.,.18,.045),uAlert*.80);
      vec3 haze=uWater*(.87+.16*max(view.y*-.5+.5,0.));
      float extinction=uMat>.5 && uMat<1.5?uTerrainFog:uFog;
      if(uGiant>0.){
        // Broad outlines resolve through the water long before their scales or eyes do.
        float range=max(940.,uFog);
        float farBody=smoothstep(range*.20,range*.88,distanceToEye);
        vec3 blueBack=haze*.45+vec3(.018,.074,.11)*(.35+.65*top);
        c=mix(c,blueBack+vColor*(.10+.17*top)+emission*vColor*.86,farBody*.69);
        c+=pow(1.-facing,2.7)*(vec3(.075,.16,.19)+vec3(.83,.22,.09)*uAlert*.52);
        extinction=range;
      }
      float fog=1.-exp(-pow(distanceToEye/extinction,1.47)*1.65);
      gl_FragColor=vec4(mix(c,haze,min(fog,.997)),1.);
    }`;
  const SKY_VERT=`
    attribute vec3 aPos;
    varying vec2 vClip;
    void main(){vClip=aPos.xy;gl_Position=vec4(aPos.xy,.99999,1.);}
  `;
  const SKY_FRAG=`
    precision highp float;
    varying vec2 vClip;
    uniform sampler2D uAtlas;
    uniform vec2 uLens;
    uniform vec3 uCamera,uRight,uUp,uForward,uWater,uLight;
    uniform float uTime,uSun;
    void main(){
      vec3 ray=normalize(uForward+uRight*vClip.x/uLens.x+uUp*vClip.y/uLens.y);
      float level=smoothstep(-.60,.86,ray.y);
      vec3 c=uWater*(.65+.55*level);
      vec3 lightDir=normalize(vec3(.38,.86,.32));
      float sun=max(0.,dot(ray,lightDir));
      c+=uLight*uSun*(pow(sun,6.)*.21+pow(sun,70.)*.24);
      float above=max(.012,ray.y);
      float d=clamp((-3.-uCamera.y)/above,0.,900.);
      vec2 surface=(uCamera+ray*d).xz;
      vec2 wave=vec2(uTime*.004,-uTime*.003);
      vec2 warped=surface*.044+vec2(sin(surface.y*.031+uTime*.22),cos(surface.x*.025-uTime*.19))*.62;
      float warp=texture2D(uAtlas,warped*.54+wave).r;
      float crest=.5+.5*sin(surface.x*.28+surface.y*.23+warp*11.+uTime*.74);
      float crossWave=.5+.5*sin(surface.y*.34-surface.x*.16+warp*8.-uTime*.54);
      float ring=smoothstep(.65,1.,crest*crossWave);
      float underside=smoothstep(.0,.18,ray.y)*uSun*exp(-d*.006);
      c+=underside*(vec3(.015,.075,.07)+uLight*(ring*.13+pow(sun,12.)*crest*.18+(warp-.5)*.14));
      // Sun shafts sample the column in world coordinates to stay anchored as the camera turns.
      vec3 slice=uCamera+ray*92.;
      vec2 sheet=(slice.xz-slice.y*lightDir.xz/lightDir.y)*.011;
      float shafts=texture2D(uAtlas,sheet+wave*.3).r;
      float ribbons=pow(clamp((shafts-.24)*1.5,0.,1.),3.);
      c+=uLight*uSun*ribbons*(.10+.10*level);
      gl_FragColor=vec4(c*(1.-.08*dot(vClip*.7,vClip*.7)),1.);
    }`;
  const POINT_VERT=`
    attribute vec3 aPos;
    attribute vec4 aColor;
    attribute vec2 aUV;
    ${CAMERA}
    uniform float uPixels;
    varying vec4 vColor;
    varying float vKind;
    void main(){
      gl_Position=projectPoint(aPos);vColor=aColor;vKind=aUV.y;
      gl_PointSize=clamp(aUV.x*uPixels/max(.65,gl_Position.w),1.25,80.);
    }`;
  const POINT_FRAG=`
    precision mediump float;
    varying vec4 vColor;varying float vKind;
    void main(){
      vec2 p=gl_PointCoord*2.-1.;float d=length(p);
      if(d>1.)discard;
      float alpha;
      if(vKind<.5){alpha=(1.-d*d)*(1.-d*d);}
      else if(vKind<1.5){
        float rim=exp(-pow((d-.79)*7.,2.));
        float glint=exp(-dot(p+vec2(.34,.36),p+vec2(.34,.36))*22.);
        alpha=.035+.47*rim+.78*glint;
      }else if(vKind<2.5){alpha=exp(-pow((d-.86)*10.,2.));}
      else if(vKind<3.5){alpha=.55*(1.-d*d);}
      else{
        float lobes=.70+.23*sin(p.x*7.+p.y*4.)*cos(p.y*8.-p.x*3.);
        alpha=(1.-smoothstep(.08,1.,d/lobes))*.85;
      }
      gl_FragColor=vec4(vColor.rgb,alpha*vColor.a);
    }`;

  function shaderProgram(gl,vertex,fragment) {
    const program=gl.createProgram(), shaders=[];
    try {
      for(const [type,source] of [[gl.VERTEX_SHADER,vertex],[gl.FRAGMENT_SHADER,fragment]]){
        const shader=gl.createShader(type); shaders.push(shader);
        gl.shaderSource(shader,source);gl.compileShader(shader);
        if(!gl.getShaderParameter(shader,gl.COMPILE_STATUS))throw Error(gl.getShaderInfoLog(shader));
        gl.attachShader(program,shader);
      }
      ['aPos','aNormal','aColor','aUV','aSkin'].forEach((name,i)=>gl.bindAttribLocation(program,i,name));
      gl.linkProgram(program);
      if(!gl.getProgramParameter(program,gl.LINK_STATUS))throw Error(gl.getProgramInfoLog(program));
      const uniforms={};
      for(let i=0;i<gl.getProgramParameter(program,gl.ACTIVE_UNIFORMS);i++){
        const name=gl.getActiveUniform(program,i).name;
        uniforms[name]=gl.getUniformLocation(program,name);
      }
      return {program,uniforms};
    }catch(error){gl.deleteProgram(program);throw error;}
    finally{for(const shader of shaders)gl.deleteShader(shader);}
  }

  // A tileable packed material map: layered noise, grains, overlapping scales and pores.
  function makeAtlas(gl){
    const n=128, data=new Uint8Array(n*n*4);
    function h(x,y){let v=Math.imul(x+37,73856093)^Math.imul(y+11,19349663);v=Math.imul(v^(v>>>13),1274126177);return ((v^(v>>>16))>>>0)/4294967296;}
    function periodic(x,y,size){
      x=x*size/n; y=y*size/n;
      const x0=Math.floor(x),y0=Math.floor(y);
      let u=x-x0,v=y-y0;u*=u*(3-2*u);v*=v*(3-2*v);
      const a=h(x0%size,y0%size),b=h((x0+1)%size,y0%size),c=h(x0%size,(y0+1)%size),d=h((x0+1)%size,(y0+1)%size);
      return (a*(1-u)+b*u)*(1-v)+(c*(1-u)+d*u)*v;
    }
    for(let y=0;y<n;y++)for(let x=0;x<n;x++){
      const i=(x+y*n)*4,grain=h(x,y),sx=((x+((y>>3)%2)*4)%8-3.5)/4,sy=(y%8-2)/4;
      const edge=Math.abs(Math.sqrt(sx*sx+sy*sy)-1.);
      data[i]=255*(.52*periodic(x,y,4)+.29*periodic(x,y,8)+.13*periodic(x,y,16)+grain*.06);
      data[i+1]=255*(grain*.66+.34*periodic(x,y,32));
      data[i+2]=255*(.30+.60*Math.exp(-edge*6)+.1*grain);data[i+3]=255;
    }
    const t=gl.createTexture();gl.bindTexture(gl.TEXTURE_2D,t);
    gl.texImage2D(gl.TEXTURE_2D,0,gl.RGBA,n,n,0,gl.RGBA,gl.UNSIGNED_BYTE,data);
    gl.texParameteri(gl.TEXTURE_2D,gl.TEXTURE_MAG_FILTER,gl.LINEAR);
    gl.texParameteri(gl.TEXTURE_2D,gl.TEXTURE_MIN_FILTER,gl.LINEAR_MIPMAP_LINEAR);
    gl.generateMipmap(gl.TEXTURE_2D);return t;
  }

  function groundTile(cx,cz,floorHeight,seed,habitats,span=SPAN,divisions=12){
    const positions=[],normals=[],colors=[],uvs=[],indices=[],step=span/divisions;
    for(let j=0;j<=divisions;j++)for(let i=0;i<=divisions;i++){
      const x=cx*span+i*step,z=cz*span+j*step,y=floorHeight(x,z);
      const nx=floorHeight(x-2,z)-floorHeight(x+2,z),nz=floorHeight(x,z-2)-floorHeight(x,z+2);
      const l=Math.hypot(nx,4,nz),ny=4/l;
      const pigment=habitats.biomeAt(x,z,seed).ground;
      const variation=.94+.06*Math.sin(x*.073+z*.032)+.04*Math.cos(x*.15-z*.10);
      positions.push(x,y,z);normals.push(nx/l,ny,nz/l);uvs.push(x*.04,z*.04);
      for(let k=0;k<3;k++)colors.push((pigment[k]*(.62+ny*.38)+(1.-ny)*[.12,.14,.17][k])*variation);
      if(i<divisions && j<divisions){
        const a=i+j*(divisions+1),b=a+divisions+1;
        indices.push(a,b,a+1,a+1,b,b+1);
      }
    }
    return {positions,normals,colors,uvs,indices,material:span===SPAN?'sand':'horizon'};
  }

  // Grazeable plants have a branching stem and modeled food buds at (0,1,0).
  // Local Y spans one plant height; X and Z are in meters around the stalk.
  function plantModel(kind){
    const positions=[],normals=[],colors=[],uvs=[],indices=[],weights=[],surface=[];
    const coral=kind==='coralLeaf',glowing=kind==='glowkelp',floating=kind==='floatkelp';
    const frond=coral?[.82,.33,.28]:glowing?[.10,.59,.54]:floating?[.46,.58,.16]:[.23,.51,.17];
    function grid(rows,cols,make){
      const first=positions.length/3;
      for(let i=0;i<=rows;i++)for(let j=0;j<=cols;j++){
        const [p,tint,weight,mat]=make(i/rows,j/cols);
        positions.push(...p);colors.push(...tint);normals.push(0,0,0);weights.push(weight);surface.push(mat||0);uvs.push(j/cols,i/rows);
        if(i && j){const e=first+i*(cols+1)+j,sw=e-cols-1;indices.push(e-1,e,sw,sw,sw-1,e-1);}
      }
    }
    function stem(t){return [Math.sin(t*6.283)*1.02,t,Math.sin(t*Math.PI)*.72];}
    function branch(path,rad,color){
      grid(7,6,(t,u)=>{
        const p=path(t),a=u*Math.PI*2,r=rad*(1.-.69*t);
        return [[p[0]+Math.cos(a)*r,p[1],p[2]+Math.sin(a)*r],color,p[1]*.26];
      });
    }
    function blade(p,a,len,lift,w,phase){
      grid(7,2,(t,u)=>{
        const bend=Math.sin(Math.PI*t),rad=a+Math.sin(t*4.+phase)*.30;
        const reach=len*t,mid=1-Math.abs(2*u-1);
        const half=w*Math.pow(Math.max(.0005,bend),.70)*(1+.11*Math.sin(t*22.+phase));
        const cross=(u*2-1)*half;
        const tint=frond.map((c,i)=>c*(.69+.28*t+.13*mid)+(i===0?.055:0)*t);
        return [[p[0]+Math.cos(rad)*reach-Math.sin(rad)*cross,
          p[1]+lift*t+(.046*mid+.034)*bend,
          p[2]+Math.sin(rad)*reach+Math.cos(rad)*cross],tint,p[1]*.32+bend*.66];
      });
    }
    function bud(cx,cy,cz,rad,vertical){
      const color=coral?[1.,.66,.44]:glowing?[.52,.96,.80]:[.72,.80,.31];
      grid(4,7,(t,u)=>{
        const angle=u*Math.PI*2,lat=(t-.5)*Math.PI;
        return [[cx+Math.cos(angle)*Math.cos(lat)*rad,cy+Math.sin(lat)*vertical,cz+Math.sin(angle)*Math.cos(lat)*rad],
          color.map(c=>c*(.88+.12*t)),.18,3];
      });
    }
    branch(stem,coral?.37:.22,coral?[.51,.21,.23]:[.32,.40,.14]);
    for(let k=0;k<(coral?12:16);k++){
      const t=.09+k*(coral?.068:.053),a=k*2.4+.25,p=stem(t);
      const canopy=Math.sin(t*Math.PI)*.65+.42,len=(coral?4.4:5.3)*canopy*(1+.15*Math.sin(k*3.4));
      if(coral){
        const path=q=>[p[0]+Math.cos(a+q*.30)*len*q,p[1]+.13*q+.044*Math.sin(q*Math.PI),p[2]+Math.sin(a+q*.30)*len*q];
        branch(path,.19,frond);
        for(let b=1;b<=4;b++){
          const v=path(b*.20);
          blade(v,a+(b%2?1.06:-1.28),1.2+.6*canopy,.085,.28,k+b);
        }
        const tip=path(1);bud(...tip,.22,.009);
      }else{
        blade(p,a,len,.13+.045*Math.sin(k),.76*canopy,k);
        if(floating && k%3===0)bud(p[0],p[1]+.025,p[2],.36,.018);
      }
    }
    for(let j=0;j<5;j++){
      const a=j*2.4,s=j===0?0:.45;
      bud(Math.cos(a)*s,1.-j*.007,Math.sin(a)*s,.34,.012);
    }
    for(let i=0;i<indices.length;i+=3){
      const ia=indices[i]*3,ib=indices[i+1]*3,ic=indices[i+2]*3;
      const ax=positions[ib]-positions[ia],ay=positions[ib+1]-positions[ia+1],az=positions[ib+2]-positions[ia+2];
      const bx=positions[ic]-positions[ia],by=positions[ic+1]-positions[ia+1],bz=positions[ic+2]-positions[ia+2];
      const nx=ay*bz-az*by,ny=az*bx-ax*bz,nz=ax*by-ay*bx;
      for(const v of [ia,ib,ic]){normals[v]+=nx;normals[v+1]+=ny;normals[v+2]+=nz;}
    }
    for(let i=0;i<normals.length;i+=3){
      const len=Math.hypot(normals[i],normals[i+1],normals[i+2]);
      if(len<1e-8){normals[i+1]=1;continue;}
      normals[i]/=len;normals[i+1]/=len;normals[i+2]/=len;
    }
    return {positions,normals,colors,uvs,indices,weights,surface,material:coral?'coral':'kelp'};
  }

  function create(canvas){
    if(!canvas || !window.DeepSeaCreatures || !window.DeepSeaHabitats)return null;
    let gl;
    try{gl=canvas.getContext('webgl',{alpha:false,antialias:true,depth:true,stencil:false,premultipliedAlpha:false,powerPreference:'high-performance'});}
    catch(_){return null;}
    if(!gl)return null;
    const creatures=window.DeepSeaCreatures,habitats=window.DeepSeaHabitats;
    const stats={draws:0,creatures:0,giants:0,triangles:0,chunks:0};
    const meshGPU=new Map(),chunks=new Map(),horizon=new Map(),worldOrigins=new WeakMap(),plants=new Map();
    const origin={x:0,y:0,z:0},clip=new Float32Array(2);
    let obstacles=new WeakMap(),turns=new WeakMap(),frame=0,seedKey=null,qualityKey=null,failed=false,lost=false;
    let mesh,sky,points,atlas,skyBuffer,pointBuffer,enabled=new Set();
    const view=new Float32Array(9),basis=new Float32Array(9);
    const particles=new Float32Array(2048*9);
    function initialize(){
      mesh=shaderProgram(gl,MESH_VERT,MESH_FRAG);sky=shaderProgram(gl,SKY_VERT,SKY_FRAG);
      points=shaderProgram(gl,POINT_VERT,POINT_FRAG);atlas=makeAtlas(gl);
      skyBuffer=gl.createBuffer();gl.bindBuffer(gl.ARRAY_BUFFER,skyBuffer);
      gl.bufferData(gl.ARRAY_BUFFER,new Float32Array([-1,-1,0,3,-1,0,-1,3,0]),gl.STATIC_DRAW);
      pointBuffer=gl.createBuffer();enabled=new Set();
      gl.enable(gl.DEPTH_TEST);gl.disable(gl.CULL_FACE);gl.depthFunc(gl.LEQUAL);
      gl.clearColor(.02,.17,.20,1.);failed=false;
    }
    function fail(e){
      if(!failed)console.warn('Deep Sea 3D renderer unavailable:',e);
      failed=true;return false;
    }
    try{initialize();}catch(e){fail(e);return null;}
    canvas.addEventListener('webglcontextlost',e=>{e.preventDefault();lost=true;});
    canvas.addEventListener('webglcontextrestored',()=>{
      lost=false;meshGPU.clear();chunks.clear();horizon.clear();obstacles=new WeakMap();
      try{initialize();}catch(e){fail(e);}
    });
    function attributes(wanted){
      for(const k of enabled)if(!wanted.includes(k)){gl.disableVertexAttribArray(k);enabled.delete(k);}
      for(const k of wanted)if(!enabled.has(k)){gl.enableVertexAttribArray(k);enabled.add(k);}
    }
    function floatPtr(index,count,stride,offset){gl.vertexAttribPointer(index,count,gl.FLOAT,false,stride*4,offset*4);}
    function release(model){
      const entry=meshGPU.get(model);
      if(entry){gl.deleteBuffer(entry.vertex);gl.deleteBuffer(entry.index);meshGPU.delete(model);}
    }
    function upload(model){
      const old=meshGPU.get(model);if(old){old.last=frame;return old;}
      const count=model.positions.length/3,base=worldOrigins.get(model)||ZERO;
      if(count>65535)throw Error('Ocean mesh exceeds the 16-bit index limit');
      const data=new Float32Array(count*14);
      for(let i=0;i<count;i++){
        const j=i*14,n=i*3;
        data[j]=model.positions[n]-base.x;data[j+1]=model.positions[n+1]-base.y;data[j+2]=model.positions[n+2]-base.z;
        data[j+3]=model.normals[n];data[j+4]=model.normals[n+1];data[j+5]=model.normals[n+2];
        data[j+6]=model.colors[n];data[j+7]=model.colors[n+1];data[j+8]=model.colors[n+2];
        data[j+9]=model.uvs[i*2];data[j+10]=model.uvs[i*2+1];
        data[j+11]=model.weights?.[i]||0;data[j+12]=model.articulation?.[i]||0;data[j+13]=model.surface?.[i]||0;
      }
      const vertex=gl.createBuffer(),index=gl.createBuffer();
      gl.bindBuffer(gl.ARRAY_BUFFER,vertex);gl.bufferData(gl.ARRAY_BUFFER,data,gl.STATIC_DRAW);
      gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER,index);
      gl.bufferData(gl.ELEMENT_ARRAY_BUFFER,model.indices instanceof Uint16Array ? model.indices : new Uint16Array(model.indices),gl.STATIC_DRAW);
      const entry={vertex,index,count:model.indices.length,last:frame};meshGPU.set(model,entry);return entry;
    }
    function drawMesh(model,pos=ZERO,scaleX=1,scaleY=1,scaleZ=1,orientation=IDENTITY,phase=0,bite=0,alert=0,swim=0,hero=false,giantSize=0){
      if(!model?.indices?.length)return;
      const g=upload(model),u=mesh.uniforms;
      gl.bindBuffer(gl.ARRAY_BUFFER,g.vertex);gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER,g.index);
      floatPtr(0,3,14,0);floatPtr(1,3,14,3);floatPtr(2,3,14,6);floatPtr(3,2,14,9);floatPtr(4,3,14,11);
      const base=worldOrigins.get(model)||ZERO;
      gl.uniformMatrix3fv(u.uBasis,false,orientation);gl.uniform3f(u.uOffset,pos.x+base.x-origin.x,pos.y+base.y-origin.y,pos.z+base.z-origin.z);
      gl.uniform3f(u.uScale,scaleX,scaleY,scaleZ);gl.uniform1f(u.uMat,MAT[model.material]??0);
      gl.uniform1f(u.uPhase,phase);gl.uniform1f(u.uBite,bite);gl.uniform1f(u.uAlert,alert);gl.uniform1f(u.uSwim,swim);gl.uniform1f(u.uHero,hero?1:0);gl.uniform1f(u.uGiant,giantSize);
      gl.drawElements(gl.TRIANGLES,g.count,gl.UNSIGNED_SHORT,0);stats.triangles+=g.count/3;stats.draws++;
    }
    function cameraUniforms(u,cam,lensX,lensY){
      gl.uniformMatrix3fv(u.uView,false,view);gl.uniform2f(u.uLens,lensX,lensY);
      gl.uniform2fv(u.uClip,clip);gl.uniform3f(u.uCamera,cam.pos.x-origin.x,cam.pos.y-origin.y,cam.pos.z-origin.z);
    }
    function setOrientation(dx,dy,dz){
      const len=Math.hypot(dx,dy,dz)||1;dx/=len;dy/=len;dz/=len;
      const horiz=Math.hypot(dx,dz),rx=horiz?dz/horiz:1,rz=horiz?-dx/horiz:0;
      basis.set([rx,0,rz, dy*rz,horiz,-dy*rx, dx,dy,dz]);return basis;
    }
    function bankOnTurn(fish,yaw,time,amount){
      let turn=turns.get(fish);
      if(!turn){turn={yaw,time,roll:0};turns.set(fish,turn);}
      const dt=time-turn.time;
      if(dt>0){
        const step=Math.atan2(Math.sin(yaw-turn.yaw),Math.cos(yaw-turn.yaw));
        const target=dt<.25?clamp(step/dt*amount,-.47,.47):0;
        turn.roll+=(target-turn.roll)*(1-Math.exp(-7*dt));
        turn.yaw=yaw;turn.time=time;
      }
      const cs=Math.cos(turn.roll),sn=Math.sin(turn.roll);
      for(let i=0;i<3;i++){
        const right=basis[i],up=basis[i+3];
        basis[i]=right*cs-up*sn;basis[i+3]=right*sn+up*cs;
      }
    }

    function drawScene({state,quality=1,floorHeight,seed=1,focal,W,H,width,height}){
      if(lost||failed||gl.isContextLost())return false;
      if(width>0 && height>0 && (canvas.width!==width||canvas.height!==height)){canvas.width=width;canvas.height=height;}
      const w=canvas.width,h=canvas.height;if(!w||!h)return false;
      frame++;stats.draws=stats.creatures=stats.giants=stats.triangles=stats.chunks=0;
      const cam=state.camera,p=state.player,pos=p.pos,time=state.t;
      const f=cam.forward,r=cam.right,up=cam.up,c=cam.pos;
      const lensX=2*focal/W,lensY=2*focal/H;
      view.set([r.x,up.x,f.x,r.y,up.y,f.y,r.z,up.z,f.z]);
      // Local vertex buffers + a moving world origin retain small fin and tooth details far offshore.
      origin.x=Math.floor(c.x/512)*512;origin.y=Math.floor(c.y/512)*512;origin.z=Math.floor(c.z/512)*512;
      const standOff=Math.hypot(c.x-pos.x,c.y-pos.y,c.z-pos.z),altitude=Math.max(0,c.y-floorHeight(c.x,c.z));
      const depth=clamp((-3-pos.y)/1490,0,1),sun=Math.exp(-Math.max(0,-cam.pos.y-4)*.006);
      const fog=clamp(365-depth*157+(p.mods?.visibility||0)*1.25,155,555)+Math.max(0,standOff-80)*1.55;
      const terrainFog=Math.max(fog,Math.min(1250,altitude*.82));
      const far=Math.max(4200,standOff*4.5+3600,terrainFog*3.1),near=clamp(.8+p.size*.005,.8,64);
      clip[0]=(far+near)/(far-near);clip[1]=2*far*near/(far-near);
      // Water from adjoining biomes mingles across a band independent of speed, heading or frame rate.
      const cell=64, bx=Math.floor(pos.x/cell), bz=Math.floor(pos.z/cell);
      let tx=pos.x/cell-bx,tz=pos.z/cell-bz;tx=tx*tx*(3-2*tx);tz=tz*tz*(3-2*tz);
      const water=[0,0,0],light=[0,0,0];
      for(let j=0;j<2;j++)for(let i=0;i<2;i++){
        const weight=(i?tx:1-tx)*(j?tz:1-tz),zone=habitats.biomeAt((bx+i)*cell,(bz+j)*cell,seed);
        for(let k=0;k<3;k++){water[k]+=zone.water[k]*weight*(.96-depth*.42);light[k]+=zone.light[k]*weight;}
      }
      function visible(x,y,z,radius,far){
        const dx=x-c.x,dy=y-c.y,dz=z-c.z,forward=dx*f.x+dy*f.y+dz*f.z;
        if(forward < -radius || forward > far+radius)return false;
        const xLimit=Math.max(0,forward)/lensX+radius*(1+1/lensX);
        const yLimit=Math.max(0,forward)/lensY+radius*(1+1/lensY);
        return Math.abs(dx*r.x+dy*r.y+dz*r.z)<xLimit && Math.abs(dx*up.x+dy*up.y+dz*up.z)<yLimit;
      }
      gl.viewport(0,0,w,h);gl.clear(gl.COLOR_BUFFER_BIT|gl.DEPTH_BUFFER_BIT);
      gl.disable(gl.BLEND);gl.disable(gl.DEPTH_TEST);gl.depthMask(false);
      gl.useProgram(sky.program);attributes([0]);gl.bindBuffer(gl.ARRAY_BUFFER,skyBuffer);floatPtr(0,3,3,0);
      gl.activeTexture(gl.TEXTURE0);gl.bindTexture(gl.TEXTURE_2D,atlas);
      let u=sky.uniforms;
      gl.uniform1i(u.uAtlas,0);gl.uniform3f(u.uCamera,c.x%49152,c.y,c.z%49152);
      gl.uniform3f(u.uRight,r.x,r.y,r.z);gl.uniform3f(u.uUp,up.x,up.y,up.z);gl.uniform3f(u.uForward,f.x,f.y,f.z);
      gl.uniform2f(u.uLens,lensX,lensY);gl.uniform3fv(u.uWater,water);gl.uniform3fv(u.uLight,light);
      gl.uniform1f(u.uSun,sun);gl.uniform1f(u.uTime,time);gl.drawArrays(gl.TRIANGLES,0,3);
      gl.enable(gl.DEPTH_TEST);gl.depthMask(true);gl.useProgram(mesh.program);attributes([0,1,2,3,4]);
      u=mesh.uniforms;cameraUniforms(u,cam,lensX,lensY);
      gl.uniform3f(u.uPlayer,pos.x-origin.x,pos.y-origin.y,pos.z-origin.z);gl.uniform1f(u.uSize,p.size);
      gl.uniform3f(u.uMapOrigin,origin.x%49152,origin.y%49152,origin.z%49152);
      gl.uniform1i(u.uAtlas,0);gl.uniform3fv(u.uWater,water);gl.uniform3fv(u.uLight,light);
      gl.uniform1f(u.uSun,sun);gl.uniform1f(u.uFog,fog);gl.uniform1f(u.uTerrainFog,terrainFog);gl.uniform1f(u.uTime,time);

      if(seed!==seedKey || qualityKey!==quality){
        for(const v of chunks.values())for(const model of v.models)release(model);
        for(const v of horizon.values())release(v.model);horizon.clear();
        chunks.clear();obstacles=new WeakMap();if(seed!==seedKey)turns=new WeakMap();seedKey=seed;qualityKey=quality;
      }
      const focus=standOff>160?pos:c;
      const cx=Math.floor(focus.x/SPAN),cz=Math.floor(focus.z/SPAN),candidates=[];
      const radius=quality===0?2:3;
      gl.uniform3f(u.uDetailedArea,(cx+.5)*SPAN-origin.x,(cz+.5)*SPAN-origin.z,(radius+.5)*SPAN);
      for(let dz=-radius;dz<=radius;dz++)for(let dx=-radius;dx<=radius;dx++){
        const x=cx+dx,z=cz+dz,wx=(x+.5)*SPAN,wz=(z+.5)*SPAN;
        const key=x+','+z,dist=(wx-c.x)**2+(wz-c.z)**2;
        if(!visible(wx,floorHeight(wx,wz)+16,wz,142,terrainFog*1.72))continue;
        candidates.push({x,z,key,dist});
      }
      candidates.sort((a,b)=>a.dist-b.dist);
      // Stream nearest missing geometry first. The opening reef arrives over a few frames.
      let newTiles=0;
      for(const tile of candidates){
        let data=chunks.get(tile.key);
        if(!data){
          if(newTiles>=2)continue;
          const ground=groundTile(tile.x,tile.z,floorHeight,seed,habitats);
          const shapes=habitats.chunk({cx:tile.x,cz:tile.z,span:SPAN,seed,floorHeight,quality});
          data={x:tile.x,z:tile.z,models:[ground,...(Array.isArray(shapes)?shapes:[shapes])].filter(Boolean)};
          const anchor={x:tile.x*SPAN,y:floorHeight(tile.x*SPAN,tile.z*SPAN),z:tile.z*SPAN};
          for(const model of data.models)worldOrigins.set(model,anchor);
          chunks.set(tile.key,data);newTiles++;
        }
        for(const model of data.models)drawMesh(model);
        stats.chunks++;
      }
      for(const [key,data] of chunks)if(Math.abs(data.x-cx)>radius+1||Math.abs(data.z-cz)>radius+1){
        for(const model of data.models)release(model);chunks.delete(key);
      }
      // Large, low-detail bathymetry beyond the garden tiles reveals the basin below open water.
      if(altitude>240 || standOff>180){
        const span=640*Math.pow(2,Math.max(0,Math.floor(Math.log2(Math.max(1,standOff/260,terrainFog/700)))));
        const hx=Math.floor(focus.x/span),hz=Math.floor(focus.z/span);
        let built=0;
        for(let dz=-2;dz<=2;dz++)for(let dx=-2;dx<=2;dx++){
          const tx=hx+dx,tz=hz+dz,x=(tx+.5)*span,z=(tz+.5)*span,y=floorHeight(x,z);
          if(!visible(x,y,z,span*.91,terrainFog*2.1))continue;
          const key=span+'/'+tx+'/'+tz;let entry=horizon.get(key);
          if(!entry){
            if(built>=2)continue;
            const model=groundTile(tx,tz,floorHeight,seed,habitats,span,12);
            worldOrigins.set(model,{x:tx*span,y,z:tz*span});entry={model,last:frame};horizon.set(key,entry);built++;
          }
          entry.last=frame;drawMesh(entry.model);
        }
      }
      if(frame%60===0)for(const [key,entry] of horizon)if(frame-entry.last>90){release(entry.model);horizon.delete(key);}
      for(const o of state.obstacles){
        if(o.landmark)continue;
        if(!visible(o.pos.x,o.pos.y+o.height*.5,o.pos.z,Math.max(o.radius*1.5,o.height*.68),fog*1.25))continue;
        let models=obstacles.get(o);
        if(!models){const model=habitats.obstacle(o,seed,quality);models=Array.isArray(model)?model:[model];obstacles.set(o,models);}
        for(const model of models)drawMesh(model,o.pos);
      }
      let nPoints=0;
      function point(x,y,z,radius,kind,red,green,blue,alpha){
        if(nPoints>=particles.length/9)return;
        const i=nPoints++*9;
        particles[i]=x-origin.x;particles[i+1]=y-origin.y;particles[i+2]=z-origin.z;particles[i+3]=red;particles[i+4]=green;
        particles[i+5]=blue;particles[i+6]=alpha;particles[i+7]=radius;particles[i+8]=kind;
      }
      const vent=habitats.landmark('vents',seed);
      if(visible(vent.x,vent.y+68,vent.z,64,fog*1.1)){
        const phase=state.survival?.ventPhase?.()??0;
        const blast=state.survival?.ventIntensity?.()??(phase>=7&&phase<10?1:0);
        const warning=phase>=4&&phase<7?(phase-4)/3:0;
        const rumble=Math.max(warning*.6,blast),seconds=time*.16;
        const count=quality===0?18:32;
        for(let i=0;i<count;i++){
          const rise=(seconds+i/count)%1,angle=i*2.4+rise*1.3;
          const radius=2+rise*(8+6*blast),curl=Math.sin(time*.78+i*.6)*rise*2.7;
          const x=vent.x+Math.cos(angle)*radius+rise*6+curl,z=vent.z+Math.sin(angle)*radius;
          const y=vent.y+50+rise*65;
          point(x,y,z,(5+rise*16)*(1+rumble*.65),4,.055+.07*rise,.07+.075*rise,.095+.10*rise,(1-rise*.86)*(.57+.32*rumble));
          if(i%3===0 && rumble>.01)point(x,y-1,z,1.0+rumble*1.8,0,1,.42+.26*rise,.12,(1-rise)*rumble);
        }
        if(rumble>.0)point(vent.x,vent.y+55,vent.z,12+rumble*11,0,1,.32,.08,rumble*.62);
      }
      const trench=habitats.landmark('trench',seed);
      if(visible(trench.x,trench.y+48,trench.z,68,fog)){
        for(let i=0;i<26;i++){
          const a=i*2.4+time*(.027+(i%3)*.004),r=13+(i%7)*4.2;
          const x=trench.x+Math.cos(a)*r,y=trench.y+18+i%8*5+Math.sin(time*.52+i)*2.8,z=trench.z+Math.sin(a)*r;
          const pulse=.53+.42*Math.sin(i*2.4+time*.95);
          point(x,y,z,1.3+pulse,0,.21,.92,1,pulse);
          point(x,y,z,4+pulse,0,.24,.51,.98,pulse*.26);
        }
      }
      const district=habitats.frontier?.(pos.x,pos.z,seed);
      if(district?.tier){
        const site=habitats.offshoreSite(district.tier,seed,Math.atan2(pos.x,pos.z));
        if(visible(site.x,site.y+28,site.z,78,fog*1.2)){
          const count=quality===0?14:30;
          for(let i=0;i<count;i++){
            const a=i*2.4+time*.028,beat=.5+.5*Math.sin(time*.82+i*.77);
            if(site.biomeId==='brine'){
              const rr=21+(i%5)*3.3;
              point(site.x+Math.cos(a)*rr,site.y+2.5+beat,site.z+Math.sin(a)*rr,4+beat*2,0,.49,.76,.85,.15+.12*beat);
            }else if(site.biomeId==='ossuary'){
              const rr=11+(i%9)*2.8,drift=(time*.047+i*.7548)%1;
              point(site.x+Math.sin(a)*rr,site.y+4+drift*32,site.z+Math.cos(a)*rr,.6+drift*.8,0,.95,.81,.65,.34*(1-drift*.6));
            }else if(site.biomeId==='rift'){
              const lift=(time*.13+i/count)%1,side=(i%3-1)*9;
              point(site.x+side+Math.sin(a)*3,site.y+5+lift*48,site.z+side*.60+Math.cos(a)*4,1.2+beat*1.1,0,.66,.65,1,.66*(1-lift));
            }
          }
        }
      }
      for(const a of state.plants){
        const b=a.base,t=a.pos,height=Math.max(.5,t.y-b.y);
        if(!visible(b.x,b.y+height*.5,b.z,height*.56+4,fog))continue;
        if(!plants.has(a.kind))plants.set(a.kind,plantModel(a.kind));
        // Tilt and scale to place the edible crown exactly at the current simulation position.
        const dx=t.x-b.x,dz=t.z-b.z,whole=Math.hypot(dx,height,dz),ax=dx/whole,ay=height/whole,az=dz/whole;
        const a0=a.phase,rx=Math.cos(a0),rz=Math.sin(a0),ry=-(ax*rx+az*rz)/Math.max(.01,ay);
        const rl=Math.hypot(rx,ry,rz);basis.set([rx/rl,ry/rl,rz/rl, ax,ay,az,(ry*az-rz*ay)/rl,(rz*ax-rx*az)/rl,(rx*ay-ry*ax)/rl]);
        drawMesh(plants.get(a.kind),b,a.size*1.55,whole,a.size*1.55,basis);
        point(t.x,t.y+.2,t.z,a.glow?2.8:1.4,0,.52,1,.55,a.glow?.85:.48);
      }
      function fishModel(fish,isPlayer){
        const pp=fish.pos,size=fish.size,dx=pp.x-c.x,dy=pp.y-c.y,dz=pp.z-c.z;
        const giant=!isPlayer && fish.type.giant;
        const viewDepth=dx*f.x+dy*f.y+dz*f.z;
        const sight=giant?Math.max(1170,fog*1.4):fog*1.12;
        if(!isPlayer && (fish.removed||!visible(pp.x,pp.y,pp.z,size*17,sight)))return;
        // An animal's very close interior surfaces reveal nothing about its silhouette.
        if(!isPlayer && dx*dx+dy*dy+dz*dz<Math.pow(size*(giant?.52:2.6),2))return;
        const lengthInPixels=(giant?24:12)*size*focal/Math.max(1,viewDepth);
        if(!isPlayer && lengthInPixels<1.6)return;
        const detailLimit=giant?(quality===0?210:135):(quality===0?120:quality===2?45:74);
        const lod=isPlayer||lengthInPixels>detailLimit?1:0;
        const model=creatures.meshFor(fish,isPlayer,lod);
        let fx,fy,fz;
        if(isPlayer){const cp=Math.cos(p.pitch);fx=Math.sin(p.yaw)*cp;fy=Math.sin(p.pitch);fz=Math.cos(p.yaw)*cp;}
        else{fx=fish.dir.x;fy=fish.dir.y;fz=fish.dir.z;}
        setOrientation(fx,fy,fz);
        if(isPlayer || (fish.type.predator && lengthInPixels>36))bankOnTurn(fish,Math.atan2(fx,fz),time,isPlayer?.20:.28);
        const phase=isPlayer?fish.tailPhase:fish.phase;
        const alert=!isPlayer && (fish.attackState==='windup'||fish.attackState==='lunge'||fish.giantPhase==='warning'||fish.giantPhase==='surge')?1:0;
        const swallow=isPlayer && fish.chompT>0?Math.sin(Math.PI*clamp(fish.chompT/.22,0,1)):0;
        const motion=(fish.sprinting||fish.attackState==='lunge'?1:0)+swallow*.7;
        drawMesh(model,pp,size*(1+swallow*.055),size*(1+swallow*.07),size*(1-swallow*.024),basis,phase||0,clamp(Math.max(fish.mouthOpen||0,swallow*.9,alert*.65),0,1),alert,motion,isPlayer,giant?size:0);
        stats.creatures++;
        if(giant){
          stats.giants++;
          // Soft halos follow the actual photophores. A warning sweeps from stern to bow.
          const n=giant==='siphon'?9:7,cycle=(time*(alert?1.85:.44))%1;
          const lamp=alert?[1,.31,.14]:giant==='whale'?[.59,.86,1]:giant==='siphon'?[.60,.91,.97]:[.94,.65,.31];
          for(let j=0;j<n;j++){
            const v=j/(n-1),localZ=giant==='siphon'?-10+22*v:giant==='crown'?2.2+3.4*v:-4+6*v;
            const localX=giant==='siphon'?(j%2?.72:-.72):(j%2?1:-1)*(giant==='crown'?2.8:2.98);
            const localY=giant==='crown'?2.1:giant==='siphon'?.45:.96;
            const wx=pp.x+(basis[0]*localX+basis[3]*localY+basis[6]*localZ)*size;
            const wy=pp.y+(basis[1]*localX+basis[4]*localY+basis[7]*localZ)*size;
            const wz=pp.z+(basis[2]*localX+basis[5]*localY+basis[8]*localZ)*size;
            const pulse=.34+.66*Math.pow(.5+.5*Math.cos((v-cycle)*Math.PI*2),3);
            point(wx,wy,wz,(alert?.95:.54)*size,0,...lamp,pulse*(alert?.75:.37));
          }
        }else if(alert){const head=size*5.1;point(pp.x+fx*head,pp.y+fy*head+.5*size,pp.z+fz*head,size*(2.4+.5*Math.sin(time*27)),0,1,.20,.08,.83);}
      }
      for(const fish of state.fish)fishModel(fish,false);
      for(const giant of state.giants||[])fishModel(giant,false);
      fishModel(p,true);
      const stride=quality===0?2:1;
      for(let i=0;i<state.particles.length;i+=stride){
        const a=state.particles[i],t=a.pos;
        point(t.x,t.y,t.z,a.size*2,0,.66,.87,.90,a.alpha*.86);
      }
      for(const b of state.bubbles){
        const t=b.pos;point(t.x,t.y,t.z,b.r*2,1,.76,.94,1,b.trail?.64:.69);
      }
      for(const b of state.bites){
        const t=b.pos,life=clamp(b.t/b.life,0,1),rad=b.r*(.54+life*1.36);
        const rgb=b.shock?[.50,.95,1]:b.blood||b.hurt?[.97,.17,.24]:b.ink?[.09,.05,.18]:b.plant?[.6,1,.59]:[1,.85,.57];
        point(t.x,t.y,t.z,rad*2,b.ink||b.blood?3:2,...rgb,(1-life)*.84);
        if(b.eat||b.shock||b.plant||b.blood||b.ink)for(let j=0;j<7;j++){
          const a=j*2.40+b.pos.x*.13,l=rad*life*(.50+(j%3)*.22);
          point(t.x+Math.cos(a)*l,t.y+Math.sin(j*4.1)*l,t.z+Math.sin(a)*l,b.ink?rad*.65:.6+1.8*(1-life),b.ink?3:0,...rgb,(1-life)*.77);
        }
      }
      if(p.aegisT>0)point(pos.x,pos.y,pos.z,p.size*17,2,.49,.80,1,.37+.09*Math.sin(time*7));
      if(nPoints){
        gl.useProgram(points.program);attributes([0,2,3]);u=points.uniforms;cameraUniforms(u,cam,lensX,lensY);
        gl.uniform1f(u.uPixels,focal*w/W);
        gl.bindBuffer(gl.ARRAY_BUFFER,pointBuffer);gl.bufferData(gl.ARRAY_BUFFER,particles.subarray(0,nPoints*9),gl.DYNAMIC_DRAW);
        floatPtr(0,3,9,0);floatPtr(2,4,9,3);floatPtr(3,2,9,7);
        gl.depthMask(false);gl.enable(gl.BLEND);gl.blendFunc(gl.SRC_ALPHA,gl.ONE_MINUS_SRC_ALPHA);
        gl.drawArrays(gl.POINTS,0,nPoints);gl.disable(gl.BLEND);gl.depthMask(true);
      }
      if(frame%90===0)for(const [model,g] of meshGPU)if(frame-g.last>180)release(model);
      return true;
    }
    return {stats,draw(options){try{return drawScene(options);}catch(e){return fail(e);}}};
  }
  window.DeepSeaRenderer=Object.freeze({create});
})();
