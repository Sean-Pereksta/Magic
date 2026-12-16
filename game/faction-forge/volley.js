/**
 * Presentation-only projection of the pooled cues in effects.js.
 * A single instanced quad batch covers world-space ribbons, ground decals and
 * camera-facing particles. Durations, recipients and radii belong to the pool.
 */
const PI = Math.PI, TAU = PI * 2, STRIDE = 68, STORM_HEIGHT = 1.72;
const BEAM = 0, SPARK = 1, MIST = 2, BARRIER = 3, MARK = 4, CROSS = 5,
      SHOCK = 6, WOUND = 7, SHARDS = 8, ORB = 9,
      RING = 10, CLOCK = 11, SEAL = 12, POOL = 13, STORM = 14, CRACK = 15, SPILL = 16,
      BIND = 17, HOLLOW = 18, GLYPH = 19;
const vertexShader = /* glsl */`
  attribute vec4 origin, tip, tint, style;
  varying vec2 v;
  varying vec4 ink, fx;
  void main() {
    v = position.xy;
    ink = tint;
    fx = style;
    vec4 a = modelViewMatrix * vec4(origin.xyz, 1.);
    if (style.x < .5) {
      // Ribbons run between two 3D positions. Determine width after projection
      // so a tracer never vanishes when shooting along a column of tiles.
      vec4 b = modelViewMatrix * vec4(tip.xyz, 1.);
      vec2 line = b.xy - a.xy;
      vec2 axis = line / max(.0001, length(line));
      float t = position.x * .5 + .5;
      float w = mix(origin.w, tip.w, t);
      a = mix(a, b, t);
      a.xy += w * (vec2(-axis.y, axis.x) * position.y + axis * position.x * .12);
    } else if (style.x < 9.5 || style.x > 18.5) {
      float c = cos(style.z), s = sin(style.z);
      a.xy += mat2(c,s,-s,c) * (v * vec2(origin.w,tip.w));
    } else {
      a += modelViewMatrix * vec4(v.x * origin.w, 0., v.y * tip.w, 0.);
    }
    a.z += style.w;
    gl_Position = projectionMatrix * a;
  }
`;

const fragmentShader = /* glsl */`
  varying vec2 v;
  varying vec4 ink, fx;
  float line(float x, float w) { return 1. - smoothstep(w*.5, w, abs(x)); }
  float sq(float x) { return x*x; }
  float dash(vec2 p, vec2 a, vec2 b, float width) {
    vec2 d = b-a;
    return line(length(p-a-d*clamp(dot(p-a,d)/dot(d,d),0.,1.)), width);
  }
  void main() {
    float mode = fx.x, phase = fx.y;
    float d = length(v);
    float light = 0., core = 0., absorb = .16;
    if (mode < .5) {
      float edge = max(0., 1. - abs(v.y));
      light = .68 * edge * edge;
      core = mix(.73,.16,phase) * line(v.y, .26);
    } else if (mode < 1.5) {
      float edge = max(0.,1.-d);
      light = edge * edge * (1.5 - d);
      float glint = line(v.x,.042) + line(v.y,.036);
      core = .85 * line(d,.18) + glint * edge * .66 * phase;
    } else if (mode < 2.5) {
      float wisp = sin(v.x*8.+phase) * sin(v.y*9.-phase*.5) +
                   .5*cos(v.x*15.+v.y*10.+phase);
      light = 1. - smoothstep(.13,1.,d+wisp*.12);
      absorb = .94;
    } else if (mode < 3.5) {
      // Fresnel rim and fine tessellation on the shield globe.
      vec2 p = (v + v*d*d*.18) * 3.6;
      vec2 h = abs(fract(vec2(p.x+.5*p.y,p.x-.5*p.y))-.5);
      float cells = line(max(h.x,h.y)-.5,.075);
      float inside = 1. - smoothstep(.89,.96,d);
      light = inside * (.024 + .24*sq(sq(d)) + cells * .11*d) +
              line(d-.91,.055)*(.44+.26*cos(v.y*5.+phase));
      core = .24 * line(d-.915,.036) * line(v.y,.68);
    } else if (mode < 4.5) {
      vec2 a = abs(v);
      light = line(d-.63,.105) + line(min(a.x,a.y),.085)*smoothstep(.37,.53,d);
    } else if (mode < 5.5) {
      light = line(min(abs(v.x),abs(v.y)),.30)*line(max(abs(v.x),abs(v.y)),1.25);
      core = .37 * light;
    } else if (mode < 6.5) {
      light = dash(v,vec2(.22,.84),vec2(-.36,-.04),.19) +
              dash(v,vec2(-.36,-.04),vec2(.33,.09),.17) +
              dash(v,vec2(.33,.09),vec2(-.22,-.88),.18);
    } else if (mode < 7.5) {
      light = dash(vec2(abs(v.x),v.y),vec2(.32,-.69),vec2(.32,.69),.19);
    } else if (mode < 8.5) {
      light = (1. - smoothstep(.7,.94,abs(v.x)+abs(v.y))) * (.8+.25*v.y);
      absorb = .91;
    } else if (mode < 9.5) {
      light = .34 * line(d,1.) + .57 * line(d-.61,.18);
      core = .57 * line(length(v-vec2(-.28,.29)),.21);
    } else if (mode > 18.5) {
      // Forked key glyph. Its silhouette is repeated on the caster and seal.
      vec2 p = abs(v);
      float stem = line(p.x,.085)*line(p.y,.97);
      float wings = dash(p,vec2(.0,.11),vec2(.43,.53),.10);
      float frame = line(p.x+p.y*.72-.63,.069);
      light = max(stem,wings) + .80*frame;
      core = .3*line(p.x,.033)*line(p.y,.86);
    } else {
      // All floor symbols occupy one projected disc each, independent of size.
      float a = atan(v.y,v.x+.00001) + phase;
      float edge = line(d-.949,.042);
      float inner = max(0.,1.-d);
      if (mode < 10.5) {
        light = edge * .86 + .32 * line(d-.89,.16);
      } else if (mode < 12.5) {
        float clock = step(mode,11.5);
        float marks = line(sin(a*6.),.22)*line(d-.82,.078);
        float shape = max(abs(cos(a)),abs(sin(a))) * d;
        float star = max(abs(cos(a+.7854)),abs(sin(a+.7854))) * d;
        float seal = line(min(abs(shape-.47),abs(star-.47)),.023);
        float hand = line(sin(a+phase*3.)*d,.024) * line(d,.7) * step(.0,cos(a+phase*3.));
        light = .75*edge + .29*line(d-.70,.021) + .17*inner +
                mix(.58*seal, marks+.78*hand,clock);
        core = line(sin(a*2.)*d,.049) * line(d-.94,.07) * .82;
      } else if (mode < 13.5) {
        float tide = .86 + .043*sin(a*5.+phase) + .049*sin(a*9.-phase);
        light = .41 * line(d-tide,.06) + .24 * line(d,tide) +
                .09 * line(d+.10*sin(a*3.)-.54,.095);
        absorb = .55;
      } else if (mode < 14.5) {
        light = .65*edge + .24*inner +
                .7*line(abs(fract(a*.795775)-.5)*.64 + d-.72,.04);
      } else if (mode < 15.5) {
        float split = (a+.07*sin(d*19.)+.025*sin(d*66.))*3.5;
        light = line(d*sin(split),.031)*(1.-smoothstep(.48,.98,d))*.85;
        absorb = .72;
      } else if (mode < 16.5) {
        light = sq(inner) * (1. + .1 * sin(23. * d - phase));
        absorb = .06;
      } else if (mode < 17.5) {
        // Two linked triangular sigils inside a ring of chiseled marks.
        float outer = cos(mod(a+1.0472,2.0944)-1.0472)*d;
        float innerTri = cos(mod(a,2.0944)-1.0472)*d;
        float sigil = line(min(abs(outer-.37),abs(innerTri-.37)),.036);
        float teeth = line(sin(a*9.),.39)*line(d-.834,.062);
        light = edge + .79*teeth + .33*line(d-.69,.039) + .9*sigil + .12*inner;
        core = line(sin(a*3.),.15)*line(d-.91,.09)*.44;
      } else {
        // A shadowed pit with a broken sandstone rim, not a glowing spell.
        float bite = d+.036*sin(7.*a)+.03*sin(13.*a)+.025*sin(21.*a);
        float rim = line(bite-.79,.11);
        float strata = .5+.5*sin(34.*d+4.*a);
        light = .045 + .25*strata*d + rim*(.7+.21*sin(14.*a));
        light *= 1.-smoothstep(.83,.96,bite);
        absorb = .98;
      }
    }
    float power = max(0.,ink.w);
    // Premultiplied blending lets soot dim the floor in the same batch in
    // which a hot tracer adds light. Keep HDR-like falloff without a postpass.
    gl_FragColor = vec4(ink.rgb,1.);
    #include <colorspace_fragment>
    gl_FragColor = vec4((gl_FragColor.rgb*light + vec3(core))*power,
                        clamp((light*absorb + core*.28)*power,0.,1.));
    if(mode>17.5 && mode<18.5){
      gl_FragColor.a = min(1.,power)*(1.-smoothstep(.78,.94,d));
    }
  }
`;

function createBatch(T,scene) {
  const capacity = 4096, geometry = new T.InstancedBufferGeometry();
  geometry.setIndex([0,1,2,2,3,0]);
  geometry.setAttribute('position',new T.Float32BufferAttribute([-1,-1,0, 1,-1,0, 1,1,0, -1,1,0],3));
  const buffers = ['origin','tip','tint','style'].map(name=>{
    const attribute = new T.InstancedBufferAttribute(new Float32Array(capacity*4),4);
    geometry.setAttribute(name,attribute.setUsage(T.DynamicDrawUsage));
    return attribute;
  });
  const material = new T.ShaderMaterial({
    vertexShader,fragmentShader,transparent:true,depthWrite:false,side:T.DoubleSide,
    blending:T.CustomBlending,blendSrc:T.OneFactor,blendDst:T.OneMinusSrcAlphaFactor,
    toneMapped:false,forceSinglePass:true
  });
  const mesh = new T.Mesh(geometry,material);
  mesh.name = 'Faction Forge · Volley';
  mesh.frustumCulled = false;
  mesh.visible = false;
  mesh.renderOrder = 12;
  scene.add(mesh);
  let count = 0;
  const colors = new Map();
  function emit(mode,a,b,r,s,tint,strength,phase=0,rotation=0,lift=0) {
    if(count>=capacity || strength<.006)return;
    let rgb = colors.get(tint);
    if(!rgb){rgb=new T.Color(tint);colors.set(tint,rgb);}
    buffers[0].setXYZW(count,a.x,a.y,a.z,r);
    buffers[1].setXYZW(count,b.x,b.y,b.z,s);
    buffers[2].setXYZW(count,rgb.r,rgb.g,rgb.b,strength);
    buffers[3].setXYZW(count,mode,phase,rotation,lift);
    count++;
  }
  function flush() {
    mesh.visible = count>0;
    geometry.instanceCount = count;
    if(count)for(const attribute of buffers){
      attribute.clearUpdateRanges();
      attribute.addUpdateRange(0,count*4);
      attribute.needsUpdate = true;
    }
    count=0;
  }
  function dispose(){scene.remove(mesh);geometry.dispose();material.dispose();colors.clear();}
  return {emit,flush,dispose};
}

/** Pooled text sprites only repaint when a combo changes. */
function createLabels(T,scene) {
  const slots=[];
  let index=0;
  function show(text,color,pos,strength) {
    if(index>=5 || !text || !globalThis.document)return;
    if(!slots[index]){
      const canvas=document.createElement('canvas');
      canvas.width=640;canvas.height=64;
      const ctx=canvas.getContext('2d');
      if(!ctx)return;
      const map=new T.CanvasTexture(canvas);
      map.colorSpace=T.SRGBColorSpace;
      const sprite=new T.Sprite(new T.SpriteMaterial({map,depthTest:false,depthWrite:false,toneMapped:false}));
      sprite.renderOrder=14;scene.add(sprite);
      slots.push({ctx,map,sprite});
    }
    const slot=slots[index++],{ctx,map,sprite}=slot;
    if(slot.text!==text || slot.color!==color){
      slot.text=text;slot.color=color;
      ctx.clearRect(0,0,640,64);
      ctx.font='bold 29px system-ui';ctx.textAlign='center';ctx.textBaseline='middle';
      ctx.lineJoin='round';ctx.lineWidth=9;ctx.strokeStyle='#06121d';ctx.fillStyle=color;
      ctx.strokeText(text,320,32,618);ctx.fillText(text,320,32,618);
      map.needsUpdate=true;
    }
    sprite.position.copy(pos);
    sprite.position.y+=index*.23;
    sprite.scale.set(5.8,.58,1);
    sprite.material.opacity=strength;
    sprite.visible=true;
  }
  function flush(){for(let i=index;i<slots.length;i++)slots[i].sprite.visible=false;index=0;}
  function dispose(){for(const {sprite,map} of slots){scene.remove(sprite);sprite.material.dispose();map.dispose();}slots.length=0;}
  return {show,flush,dispose};
}

function noise(seed) {
  const x = Math.sin(seed * .01391) * 43758.5453;
  return x - Math.floor(x);
}

export function createVolley(T,scene) {
  const batch=createBatch(T,scene), {emit}=batch, labels=createLabels(T,scene);
  const prev=new T.Vector3(),next=new T.Vector3(),tmp=new T.Vector3(),offset=new T.Vector3();
  let low=false,still=false,flash=false;

  const beam=(a,b,r,s,c,p,lift=.05)=>emit(BEAM,a,b,r,s,c,p,0,0,lift);
  const glow=(a,r,c,p,star=0,lift=.13)=>emit(SPARK,a,a,r,r,c,p,star,0,lift);
  const stamp=(mode,a,r,c,p,phase=0)=>emit(mode,a,a,r,r,c,p,phase);
  function spill(pos,r,c,p,phase=0){
    if(low||still)return;
    tmp.set(pos.x,.029,pos.z);
    stamp(SPILL,tmp,r,c,p*(flash?1:.6),phase);
  }
  const icon=(mode,a,r,c,p,angle=0)=>emit(mode,a,a,r,r,c,p,0,angle,.31);

  function projectile(e,a,b,p,c) {
    const missile=e.family==='missile',shot=e.family==='bullet',drain=e.family==='drain',ward=e.family==='ward-shot';
    const arc=still?0:drain ? .23:(e.curve||0)/STRIDE;
    a.y=ward ? .35:.64;b.y=.48;
    const trail=Math.min(p,(shot ? .94:missile?1.62:1.16)/Math.max(.1,a.distanceTo(b)));
    const steps=still||shot?1:low?4:8;
    const width=(shot ? .065:missile ? .105:.12)*(e.rank===3?1.2:1);
    // Lift the path vertically in world space. Both tracer and wake sample
    // the same arc, regardless of device orientation or render cadence.
    for(let i=0;i<=steps;i++){
      const f=i/steps,t=p-trail*(1-f);
      next.lerpVectors(a,b,t);
      next.y+=Math.sin(t*PI)*arc;
      if(i){
        beam(prev,next,width*(f-1/steps),width*f,c,.24+f*.57);
        if(missile&&!low&&!still)emit(MIST,prev,prev,.18-f*.08,.16-f*.06,'#9e9a92',.25*f,i);
      }
      prev.copy(next);
    }
    spill(next,missile?1.18:.76,c,.35);
    if(ward){
      tmp.subVectors(b,a);
      const angle=Math.atan2(-tmp.z*.72,tmp.x)-PI*.5;
      emit(SHARDS,next,next,.09,.206,'#7feeff',1,0,angle,.1);
      glow(next,.186,c,.85,.54);
    }else if(missile){
      offset.subVectors(b,a);offset.y+=Math.cos(p*PI)*arc*PI;offset.normalize();
      tmp.copy(next).addScaledVector(offset,.14);
      prev.copy(next).addScaledVector(offset,-.19);
      beam(prev,tmp,.13,.022,'#d9ecff',.98);
      glow(prev,.29,'#ff8c28',.92,.5);
    }else{
      glow(next,shot ? .17:.27,c,.91,shot ? .15:.65);
      if(!shot)icon(ORB,next,.115,c,.92);
    }
  }

  function runeThread(e,a,b,age,phase,c){
    const arrival=Math.min(1,age/e.flight);
    const power=Math.min(1,(e.duration-age)/190);
    const n=low||still?9:19,theta=Math.atan2(b.z-a.z,b.x-a.x);
    const reach=Math.min(.375,a.distanceTo(b)*.35);
    a.x+=Math.cos(theta)*reach;a.z+=Math.sin(theta)*reach;
    a.y=.78;b.y=.49;
    // A floating key splits into two braids. Fade the tether only after the
    // head meets the actual target. The caster never fires a generic orb.
    icon(GLYPH,a,.275,c,power,phase*.5);
    for(const sign of [-1,1]){
      for(let i=0;i<=n;i++){
        const f=i/n,t=f*arrival;
        const wave=Math.sin(f*PI),twist=t*TAU*2.25-phase*12;
        const bend=wave*sign*Math.cos(twist)*.103;
        next.lerpVectors(a,b,t);
        next.x-=Math.sin(theta)*bend;
        next.z+=Math.cos(theta)*bend;
        next.y+=Math.sin(t*PI)*.22+wave*sign*Math.sin(twist)*.109;
        if(i){
          emit(BEAM,prev,next,.066,.055,sign>0?c:'#9833ff',power*.94,1,0,.09);
          if(!low&&i%5===2)emit(SHARDS,next,next,.041,.071,'#ffcef9',power,0,phase*3);
        }
        prev.copy(next);
      }
    }
    spill(next,.89,'#a030ff',power*.65);
    icon(GLYPH,next,.245,'#fcb4ff',power,phase*5);
    glow(next,.33,'#9c43ff',power*.5,.25,.24);
  }

  function bind(e,a,p,phase,c,alpha){
    const k=e.size===2?1.66:1;
    if(!e.attached){
      // Brief contraction on impact, separate from the persistent restraint.
      const close=still?1:Math.min(1,p*2.25);
      const radius=k*(.79-.35*close);
      spill(a,k*1.23,'#9c43ff',alpha*.69);
      stamp(BIND,a,radius,c,alpha*.95,phase*1.8);
      a.y=.65*k;
      icon(GLYPH,a,k*.296,c,alpha*.92);
      return;
    }
    const r=k*.433,spin=.17*Math.sin(phase*1.6);
    stamp(BIND,a,k*.52,c,.86,spin);
    // Four prisms tether the target to its tile. The rear half of each
    // hoop is occluded by the figure, retaining the shape of a real cage.
    for(let j=0;j<4;j++){
      const angle=j*PI*.5+PI*.25+spin;
      prev.set(a.x+Math.cos(angle)*r,.05,a.z+Math.sin(angle)*r);
      next.copy(prev);next.y=k*(.55+.052*Math.sin(phase*4+j));
      emit(BEAM,prev,next,.052,.035,c,.83,1);
      emit(SHARDS,next,next,k*.061,k*.136,'#f397ff',.96);
      if(!low)glow(next,.153*k,'#881dde',.47);
    }
    for(let j=0;j<2;j++){
      a.y=k*(.175+.193*j+.033*Math.sin(phase*3+j));
      stamp(RING,a,k*.455,c,.69);
    }
  }

  function tunnel(e,a,r,u,alpha){
    const emerge=e.mode==='exit',expand=still?1:Math.min(1,.42+u*6,(1-u)*2.2);
    const radius=r*expand;
    stamp(CRACK,a,radius*1.28,'#e78134',alpha*.77,e.seed%TAU);
    stamp(HOLLOW,a,radius,e.color,alpha,(emerge?1:-1)*u*.84);
    if(still)return;
    // Pull loose stones in as the entry collapses. Dirt and dust burst out
    // at the exit only, framing the Burrower's return above the board.
    const n=low?5:10;
    for(let i=0;i<n;i++){
      const angle=i*TAU/n+u*(emerge ? .21:-.78);
      const size=.05+.044*noise(e.seed+i*35);
      const reach=r*(emerge ? .52+u*.85:1.13-u*.86);
      const h=.04+(emerge?Math.sin(PI*u)*(.16+size*4):.12*(1-u));
      next.set(a.x+Math.cos(angle)*reach,h,a.z+Math.sin(angle)*reach);
      emit(SHARDS,next,next,size,size*1.31,i%2?'#77452c':'#b27945',alpha,0,angle+u*4);
      if(!low&&i%2===0){
        next.y=.135+u*.29;
        emit(MIST,next,next,.195+u*.11,.114+u*.14,'#dbac74',alpha*.41,angle+u);
      }
    }
  }

  function slash(e,a,b,p,c) {
    const angle=Math.atan2(b.z-a.z,b.x-a.x),dist=Math.hypot(b.z-a.z,b.x-a.x);
    const bite=e.mode==='bite'||e.mode==='venom',thrust=e.mode==='sting';
    const steps=low?6:12,head=still?1.02:Math.min(1,p*2.6)*2.12-.96;
    const tail=still?-1.04:Math.max(-1.11,head-2.4*(1-p));
    const reach=Math.min(1.32,Math.max(.45,dist*.76)),power=still ? .45:Math.min(1,(1-p)*2);
    const double=bite||e.rank===3;
    spill(b,.84,c,.5*power);
    for(let j=0;j<=(double?1:0);j++){
      const hand=j?-1:1;
      let last=0;
      for(let i=0;i<=steps;i++){
        const f=i/steps,t=tail+(head-tail)*f;
        const sweep=angle+hand*t*(thrust ? .16:bite ? .51:1);
        const rad=reach*(thrust ? .31+f*.69:1);
        const width=(bite ? .066:e.mode==='shield-slam' ? .17:.12)*Math.sin(f*PI);
        next.set(a.x+Math.cos(sweep)*rad,.55-hand*t*.21+j*.065,a.z+Math.sin(sweep)*rad);
        if(i)beam(prev,next,last,width,c,power,.19);
        prev.copy(next);last=width;
      }
      glow(next,.18,c,power*.55,.5);
    }
  }

  function bolt(e,a,b,p,c,phase) {
    a.y=e.overhead ? STORM_HEIGHT : .78;b.y=.54;
    const power=(1-p)*(e.family==='energy-link' ? .45:.88);
    spill(b,1.22,c,power*.63);
    if(e.family!=='lightning'){
      beam(a,b,e.family==='rail' ? .16:.048,.056,c,power);
      return;
    }
    const seed=e.seed+(flash?Math.floor(phase*13)*149:0),steps=low?7:12;
    prev.copy(a);
    for(let i=1;i<=steps;i++){
      next.lerpVectors(a,b,i/steps);
      if(i!==steps){
        next.x+=(noise(seed+i*37)-.5)*.21;
        next.y+=(noise(seed+i*27)-.5)*.38;
        next.z+=(noise(seed+i*73)-.5)*.21;
      }
      beam(prev,next,.066,.053,c,power,.12);
      if(!low && i%4===2){
        tmp.copy(next);tmp.y+=.13;tmp.x+=i===6?-.19:.18;
        beam(next,tmp,.044,.007,c,power*.85);
      }
      prev.copy(next);
    }
  }

  function draw(e,time,point) {
    const age=time-e.start;
    if(age<0||(!e.attached&&!e.field&&age>=e.duration))return;
    const p=e.field||e.attached?0:Math.min(1,age/e.duration),q=1-p;
    const phase=still?0:age*.001,u=still ? .38:p;
    const r=(e.radius||24)/STRIDE,c=e.color||'#b9deff',seed=e.seed||0;
    const anchor=e.overhead || e;
    const a=point(anchor.x,anchor.y,.031),alpha=Math.min(1,q*4);
    switch(e.family){
      case 'rune-thread':
        runeThread(e,a,point(e.x2,e.y2),age,phase,c);break;
      case 'bullet':case 'missile':case 'orb':case 'acid':case 'drain':case 'emp':case 'ward-shot':
        projectile(e,a,point(e.x2,e.y2),p,c);break;
      case 'slash':
        slash(e,a,point(e.x2,e.y2),p,c);break;
      case 'lightning':case 'energy-link':case 'rail':
        bolt(e,a,point(e.x2,e.y2),p,c,phase);break;
      case 'spark':case 'debris':case 'bubble':case 'swarm':{
        if(still)return;
        const b=point(e.x2,e.y2,.04),arc=.21+noise(seed)*.5;
        const debris=e.family==='debris',bubble=e.family==='bubble';
        a.y=debris||bubble ? .07:.45;
        b.y=bubble ? .55:.025;
        next.lerpVectors(a,b,1-q*q);
        next.y+=Math.sin(p*PI)*arc;
        if(debris)emit(SHARDS,next,next,r*1.5,r,c,q,0,phase*9+seed%6);
        else if(bubble)icon(ORB,next,r*(1+p),c,.7*q);
        else{
          prev.lerpVectors(a,b,1-(q+.11)*(q+.11));
          prev.y+=Math.sin((p-.11)*PI)*arc;
          beam(prev,next,.002,r*.84,c,q);
          glow(next,r*2.23,c,q*.67);
        }
        break;
      }
      case 'muzzle':{
        a.y=.65;
        const angle=e.angle||0;
        const b=point(e.x+Math.cos(angle)*STRIDE,e.y+Math.sin(angle)*STRIDE,.65);
        next.lerpVectors(a,b,.36);
        tmp.lerpVectors(a,b,.36+r*q*1.9);
        beam(next,tmp,r*.77,.01,c,q*(flash ? .93:.45));
        glow(next,.29,c,q*(flash ? .98:.51),.94);
        break;
      }
      case 'hit':
        spill(a,r*2.36,c,q*.35);
        a.y=.53;
        glow(a,r*1.44,c,q*(flash?1:.63),1,.36);break;
      case 'explosion':{
        const expand=.14+.84*Math.sin(Math.min(1,u*1.42)*PI/2);
        spill(a,r*1.54,c,q*.85,u*8);
        if(!low&&!still){
          // Small, hot fragments tumble back to the board as the smoke rises.
          for(let i=0;i<7;i++){
            const angle=i*2.4+noise(seed)*TAU,distance=r*(.22+.69*noise(seed+i*37))*Math.sqrt(u);
            const height=.05+4*u*q*(.32+.91*noise(seed+i*93));
            next.set(a.x+Math.cos(angle)*distance,height,a.z+Math.sin(angle)*distance);
            emit(SHARDS,next,next,.024,.089*q,c,q*.81,0,angle+u*5);
            glow(next,.115,c,q*.6);
          }
        }
        const count=low?4:8;
        for(let i=0;i<count;i++){
          const angle=TAU*i/count+noise(seed),rad=r*expand*.52;
          next.set(a.x+Math.cos(angle)*rad,.2+u*(.28+noise(seed+i*97)*.5),a.z+Math.sin(angle)*rad);
          glow(next,r*.62*expand,i%2?c:e.blood?'#d13351':'#ff791f',q*.73);
        }
        a.y=.32+u*.33;
        glow(a,r*.68,c,q*(flash?1:.64),flash ? .45:0);
        break;
      }
      case 'smoke':case 'cloud':{
        const cloud=e.family==='cloud',n=low?3:6;
        for(let i=0;i<n;i++){
          const t=i/(n-1)-.5;
          next.set(a.x+t*r*1.2,cloud ? STORM_HEIGHT : .26+u*.81,a.z+.08*Math.sin(i*4));
          const size=r*(.36+noise(seed+78*i)*.17)*(cloud?1:.64+u);
          emit(MIST,next,next,size,size*.86,cloud?'#485b73':c,q*(cloud ? .48:.31),phase+i,i);
        }
        break;
      }
      case 'ring':
        stamp(RING,a,r*(.18+.82*(still ? .8:p)),c,q*.67);break;
      case 'ward':case 'shield':case 'temporal':case 'suppression':
      case 'lightning-field':case 'rupture':{
        const mode=e.family==='temporal'?CLOCK:e.family==='lightning-field'?STORM:
          e.family==='rupture'?CRACK:e.family==='suppression'?RING:SEAL;
        stamp(mode,a,r,c,alpha*(e.field ? .54:.75),phase*(mode===CLOCK ? .34:-.23));
        if(e.family==='ward'){
          a.y=.33+Math.sin(phase*2)*.034;
          emit(SHARDS,a,a,.111,.24,c,.91);
          glow(a,.31,c,.42,.42);
        }
        break;
      }
      case 'burrow':
        if(e.mode)tunnel(e,a,r,u,alpha);
        else stamp(CRACK,a,r,c,alpha);
        break;
      case 'toxic':case 'blood-field':case 'splash':
        stamp(POOL,a,r,c,alpha*(e.field ? .77:.98),phase*.2+seed%6);
        if(!low)for(let i=0;i<3;i++){
          const ang=i*2.1+seed%5;
          next.set(a.x+Math.cos(ang)*r*.59,.075+.041*Math.sin(phase*3+i),a.z+Math.sin(ang)*r*.59);
          icon(ORB,next,.062,c,.53*alpha);
        }
        break;
      case 'unit-shield':{
        const size=e.size===2?1.68:1;
        a.y=.47*size;
        emit(BARRIER,a,a,.535*size,.626*size,c,alpha*(e.attached ? .69:1),phase*3,0,.32);
        break;
      }
      case 'binding':case 'status-bound':
        bind(e,a,u,phase,c,alpha);break;
      case 'status-poison':case 'status-shock':case 'status-wound':
        a.x+=e.family==='status-shock'?-.33:.31;
        a.y=e.family==='status-poison' ? .6:.86;
        if(e.family==='status-poison'){
          icon(ORB,a,.087,c,.9*alpha);
          a.y+=.14;a.x+=.069;icon(ORB,a,.06,c,.88*alpha);
        }else icon(e.family==='status-shock'?SHOCK:WOUND,a,.155,c,.97*alpha,.35);
        break;
      case 'shot-cue':case 'status-slow':
        a.y=e.family==='shot-cue' ? .91:.22;
        icon(WOUND,a,.149,c,.91*alpha,e.family==='shot-cue'?0:PI*.5);break;
      case 'healing-unit':
        spill(a,.9,c,q*.66);
        stamp(SEAL,a,.46,c,q*.72,phase);
        a.y=.78+.32*u;
        icon(CROSS,a,.163,c,alpha*.92);
        glow(a,.29,c,.33*q);break;
      case 'mark':
        a.y=.9;
        icon(MARK,a,.226,c,alpha*.89);break;
      case 'afterimage':case 'teleport':case 'charge':{
        const size=e.family==='charge' ? .42+.56*(1-u):.45+.55*u;
        stamp(SEAL,a,r*size,c,q*.91,phase*2);
        a.y=.52;
        emit(SPARK,a,a,r*size,.78,c,.42*q,0);
        if(!still&&!low)for(let i=0;i<5;i++){
          const ang=TAU*i/5+phase*2.3;
          next.set(a.x+Math.cos(ang)*r*size,.14+u*.66,a.z+Math.sin(ang)*r*size);
          prev.copy(next);prev.y+=.39;
          beam(next,prev,.047,.012,c,q*.65);
        }
        break;
      }
      case 'label':
        a.y=1.03+u*.34;
        labels.show(e.text,c,a,Math.min(1,p*8,q*4));break;
    }
  }

  function update(items,time,settings,quality,point){
    low=quality==='low';
    still=!!settings.reducedMotion;
    flash=!still&&settings.screenFlash!==false;
    if(settings.intensity!=='off')for(const item of items)draw(item,time,point);
    batch.flush();
    labels.flush();
  }
  return {update,dispose(){batch.dispose();labels.dispose();}};
}
