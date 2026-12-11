/* Original Deep Sea creature models. Geometry is authored in game units, facing +Z.
   Species share immutable GPU-ready meshes. Only the player rebuilds after an evolution. */
(function () {
  'use strict';
  const PI = Math.PI, TAU = PI * 2;
  const clamp = (x, lo = 0, hi = 1) => Math.max(lo, Math.min(hi, x));
  const mix = (a, b, t) => a + (b - a) * t;
  const tint = (a, b, t) => a.map((x, i) => mix(x, b[i], clamp(t)));
  const rgb = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255);
  const blendPoint = (a, b, t) => a.map((x, i) => mix(x, b[i], t));
  const sub = (a, b) => a.map((x, i) => x - b[i]);
  const cross = (a, b) => [a[1]*b[2]-a[2]*b[1], a[2]*b[0]-a[0]*b[2], a[0]*b[1]-a[1]*b[0]];
  const unit = v => { const n = Math.hypot(...v) || 1; return v.map(x => x / n); };
  const NAVY = rgb('#0b2744'), PEARL = rgb('#edf5e3'), BLACK = rgb('#071323'), GOLD = rgb('#ffcd68');
  const SCALE = 0, SMOOTH = 1, MEMBRANE = 2, LIGHT = 3, HIDE = 4;

  // Smooth, indexed parametric surfaces with separate vertices along material and joint seams.
  class Mesh {
    constructor() {
      this.positions = []; this.normals = []; this.colors = []; this.uvs = [];
      this.weights = []; this.articulation = []; this.surface = []; this.indices = [];
    }
    grid(rows, cols, sample, reverse = false) {
      const base = this.weights.length;
      for (let i = 0; i <= rows; i++) {
        for (let j = 0; j <= cols; j++) {
          const u = i / rows, v = j / cols;
          const { p, n, c, w = 0, joint = 0, mat = SMOOTH, uv = [u, v] } = sample(u, v);
          this.positions.push(...p); this.normals.push(...(n || [0, 0, 0]));
          this.colors.push(...c); this.uvs.push(...uv); this.weights.push(w);
          this.articulation.push(joint); this.surface.push(mat);
        }
      }
      for (let i = 0; i < rows; i++) {
        for (let j = 0; j < cols; j++) {
          const a = base + i * (cols + 1) + j, b = a + 1, c = a + cols + 1, d = c + 1;
          if (reverse) this.indices.push(a, c, b, b, c, d);
          else this.indices.push(a, b, c, b, d, c);
        }
      }
    }
    finish() {
      const p = this.positions, n = this.normals, idx = this.indices;
      const authored = this.weights.map((_, i) => !!Math.hypot(n[i*3], n[i*3+1], n[i*3+2]));
      for (let i = 0; i < idx.length; i += 3) {
        const a = idx[i] * 3, b = idx[i+1] * 3, c = idx[i+2] * 3;
        const x1 = p[b]-p[a], y1 = p[b+1]-p[a+1], z1 = p[b+2]-p[a+2];
        const x2 = p[c]-p[a], y2 = p[c+1]-p[a+1], z2 = p[c+2]-p[a+2];
        const nx = y1*z2-z1*y2, ny = z1*x2-x1*z2, nz = x1*y2-y1*x2;
        for (const k of [a, b, c]) if (!authored[k/3]) { n[k] += nx; n[k+1] += ny; n[k+2] += nz; }
      }
      for (let i = 0; i < n.length; i += 3) {
        const len = Math.hypot(n[i], n[i+1], n[i+2]);
        if (len > .000001) { n[i] /= len; n[i+1] /= len; n[i+2] /= len; }
        else n[i+1] = 1;
      }
      const out = { indices: new Uint16Array(idx), material: 'skin' };
      for (const key of ['positions','normals','uvs','colors','weights','articulation','surface']) out[key] = new Float32Array(this[key]);
      return out;
    }
  }

  function bead(m, center, radii, color, mat, rows, cols, w = 0, joint = 0) {
    m.grid(rows, cols, (u, v) => {
      const lat = (u - .5) * PI, lon = v * TAU;
      const d = [Math.cos(lat)*Math.cos(lon), Math.sin(lat), Math.cos(lat)*Math.sin(lon)];
      return { p: d.map((x,i) => x*radii[i]+center[i]), n: unit(d.map((x,i) => x/radii[i])), c:color, w, joint, mat };
    }, true);
  }

  function tube(m, path, radius, color, rows, sides, options = {}) {
    m.grid(rows, sides, (u, v) => {
      const a = path(u), tangent = unit(sub(path(Math.min(1, u+.001)), path(Math.max(0, u-.001))));
      const axis = Math.abs(tangent[1]) > .88 ? [1,0,0] : [0,1,0];
      const east = unit(cross(tangent, axis)), north = cross(tangent, east);
      const angle = TAU*v, n = east.map((x,i) => x*Math.cos(angle) + north[i]*Math.sin(angle));
      const r = radius(u);
      return { p: a.map((x,i) => x+r*n[i]), n, c:color, mat:options.mat ?? SMOOTH,
        w:options.weight ? options.weight(u) : 0, joint:options.joint || 0 };
    });
  }

  function spike(m, root, tip, radius, color, joint = 0, w = 0) {
    tube(m, t => blendPoint(root, tip, t), t => radius*(1-t)+.002, color, 1, 5,
      { joint, weight:() => w });
  }

  // Each blade has a cambered upper and lower face. The leading and trailing edge
  // meet, while the inner membrane carries UVs for fin rays and a tinted margin.
  function blade(m, edges, normal, flip, base, tip, weight, detail, joint = 0) {
    const rows = detail ? 12 : 5, cols = detail ? 4 : 2;
    for (const face of [1,-1]) {
      m.grid(rows, cols, (u,v) => {
        const [a,b] = edges(u), p = blendPoint(a,b,v);
        const camber = Math.sin(v*PI) * (.05+.12*(1-u)) * face;
        for (let i=0;i<3;i++) p[i] += normal[i] * camber;
        const ray = .08*Math.cos(u*12*PI);
        const margin = Math.max(u**3, v>.76 ? (v-.76)*2.6 : 0);
        return { p, c:tint(base,tip,.15+margin*.82+ray), w:weight(u,v,p),
          joint, mat:MEMBRANE, uv:[v,u] };
      }, face===1 ? flip : !flip);
    }
  }

  // Half-width, half-height profiles, sampled from caudal peduncle to upper lip.
  // Equal intervals in these tables deliberately put more volume near the heads of ambush species.
  const profiles = {
    jack:   [[.10,.15],[.27,.37],[.48,.63],[.67,.86],[.85,.99],[.98,1],[1,.90],[.87,.74],[.57,.48],[.02,.04]],
    reef:   [[.08,.15],[.26,.36],[.46,.69],[.66,.91],[.83,1],[.98,.99],[1,.86],[.89,.73],[.57,.52],[.04,.08]],
    needle: [[.10,.15],[.25,.29],[.49,.60],[.74,.82],[.92,.99],[1,1],[.92,.81],[.65,.57],[.39,.33],[.035,.04]],
    shark:  [[.08,.14],[.15,.27],[.33,.51],[.57,.74],[.78,.94],[.94,1],[1,.93],[.89,.73],[.62,.44],[.05,.06]],
    eel:    [[.02,.035],[.18,.30],[.38,.55],[.57,.75],[.72,.86],[.82,.93],[.92,1],[.99,1],[.81,.73],[.035,.06]],
    ray:    [[.08,.14],[.27,.29],[.51,.50],[.77,.74],[.95,.88],[1,1],[.94,.97],[.85,.83],[.57,.59],[.025,.06]],
    maw:    [[.11,.15],[.24,.29],[.42,.51],[.61,.73],[.83,.87],[.96,.98],[1,1],[.94,.97],[.84,.80],[.045,.11]],
    titan:  [[.10,.17],[.25,.30],[.38,.49],[.62,.75],[.84,.94],[.96,1],[1,.92],[.88,.77],[.68,.60],[.045,.08]]
  };
  const sizes = {
    jack:[-5.2,5.7,1.36,1.94], reef:[-4.4,4.7,1.17,2.28], needle:[-6.15,6.65,.93,1.13],
    shark:[-6.1,6.8,1.79,1.86], eel:[-14,7.5,1.18,1.38], ray:[-4.35,4.7,2.12,1.15],
    maw:[-5.2,6.8,2.66,3.12], titan:[-7.45,7.85,2.68,2.55]
  };

  function family(type, player) {
    if (player) return 'jack';
    const name = type.name;
    if (/Ray|Glider|Netfin/.test(name)) return 'ray';
    if (type.eel || /Eel|Serpent|Reef Ribbon/.test(name)) return 'eel';
    if (type.shark) return 'shark';
    if (/Leviathan/.test(name)) return 'titan';
    if (type.monster || /Grouper/.test(name)) return 'maw';
    if (type.sail || /Needle|Pike|Barracuda|Darter|Dart|Pipefish/.test(name)) return 'needle';
    if (/Tanglet|Finchfish|Nibbler|Guppy|Snapper|Spark Fry|Moonfish|Chromis|Sweepers|Glassfish/.test(name)) return 'reef';
    return 'jack';
  }

  function profileAt(table, t, col) {
    const s = clamp(t) * (table.length-1), i = Math.min(table.length-2, Math.floor(s)), f = s-i;
    const a = table[Math.max(0,i-1)][col], b = table[i][col], c = table[i+1][col], d = table[Math.min(table.length-1,i+2)][col];
    return Math.max(.008, .5*((2*b) + (-a+c)*f + (2*a-5*b+4*c-d)*f*f + (-a+3*b-3*c+d)*f*f*f));
  }

  function anatomy(type, player, visual) {
    const kind = family(type,player), table = profiles[kind];
    let [rear,nose,width,height] = sizes[kind];
    const name = type.name, v = visual;
    if (player) {
      rear *= v.length || 1; nose *= (v.length || 1)*(v.snout || 1);
      width *= (v.head || 1)*(1+(v.muscle || 0)); height *= v.bodyDepth || 1;
    }
    if (/Fleck|Minnow|Shiner|Smelt|Sprat/.test(name)) { width *= .86; height *= .83; }
    if (/Moonfish/.test(name)) { rear *= .80; nose *= .88; width *= .90; height *= 1.68; }
    if (/Pipefish/.test(name)) { rear *= 1.39; width *= .58; height *= .62; }
    if (/Oarfish/.test(name)) { rear *= 1.30; width *= .60; height *= 1.24; }
    if (/Gulper|Lanternjaw/.test(name)) width *= 1.14;
    if (/Hammerhead/.test(name)) { nose *= .85; height *= .87; }
    const jaw = player ? (v.jaw || 1) : 1, hinge = 2;
    function ring(z) {
      const t = clamp((z-rear)/(nose-rear));
      const hw = width*profileAt(table,t,0), hh = height*profileAt(table,t,1);
      const arch = (kind==='ray' ? .09 : .17)*height*Math.sin(t*PI) - .11*height*t;
      return [hw,hh,arch];
    }
    function sweep(z) {
      const t = clamp((2-z)/(2-rear));
      return (kind==='eel' ? .1*t+.85*t*t : .65*t*t);
    }
    return {kind, name, rear, nose, width, height, jaw, hinge, ring, sweep};
  }

  function palette(type, player, v) {
    const base = player ? rgb(v.ghost ? '#30588e' : '#138dad') : rgb(type.color);
    const accent = player ? rgb(v.electric ? '#b8ffff' : '#ffc764') : rgb(type.color2);
    const back = tint(base, NAVY, player ? .53 : .55);
    const side = tint(base, player ? rgb('#72e6d7') : accent, player ? .36 : .15);
    const belly = tint(accent,PEARL,player && v.countershade ? .93 : .63);
    const fin = tint(base, rgb('#0d5476'), .27);
    return {back,side,belly,accent,fin,lamp:player ? rgb('#7ef9eb') : accent};
  }

  function skin(a, pal, type, player, v, t, angle) {
    const h = Math.sin(angle), flank = Math.abs(Math.cos(angle));
    let c = h > 0 ? tint(pal.side,pal.back,h**.8) : tint(pal.side,pal.belly,(-h)**.8);
    const wreath = .09*Math.sin(t*9);
    if (flank>.66 && Math.abs(h-wreath)<.115 && t>.12 && t<.90) {
      c = tint(c,pal.accent,player || v.line ? .82 : .45);
    }
    if (type.stripes || v.stripes || player || a.kind==='reef') {
      const stripe = Math.cos(t*PI*(a.kind==='reef' ? 9 : 15) + .9*h + Math.sin(t*9));
      if (stripe>.48 && h>-.08 && t>.2 && t<.82) c = tint(c,pal.back,.44);
    }
    if (/Grouper|Moray|Stonejaw/.test(a.name) || v.speckles) {
      const s = Math.sin(t*79+Math.sin(angle*13))*Math.cos(angle*12-t*31);
      if (s>.35 && h>-.45) c = tint(c,pal.accent,.48);
    }
    if (player && v.glass) c = tint(c,rgb('#b4e8ff'),.11);
    if (player && v.gloss) c = tint(c,PEARL,clamp(v.gloss*.11,0,.14)*Math.max(0,h));
    return c;
  }

  function hull(m,a,pal,type,player,v,near) {
    const {rear,nose,hinge,ring,sweep,kind}=a, leathery = ['eel','shark','ray','maw','titan'].includes(kind);
    const bodySteps = near ? (kind==='eel' ? 30 : 22) : (kind==='eel' ? 12 : 8), arcSteps = near ? 12 : 5;
    // Joining the two shells at the hinge keeps the jaw mobile while its throat stays attached.
    for (const [start,end,mobile] of [[rear,hinge,false],[hinge,nose,true]]) {
      const rows = Math.max(2, Math.round(bodySteps*(end-start)/(nose-rear)));
      for (const half of [0,1]) {
        m.grid(rows,arcSteps,(u,vv) => {
          const z = mix(start,end,u), t = (z-rear)/(nose-rear), angle = (half+vv)*PI;
          const q = ring(z), r0 = ring(z-.06), r1 = ring(z+.06);
          const cs = Math.cos(angle), sn = Math.sin(angle), lower = half===1 && mobile;
          const jawScale = lower ? mix(1,a.jaw,u*.72) : 1;
          const mouthGap = mobile ? u*(a.gape ?? (kind==='maw' ? .24 : .10)) : 0;
          const side = q[0]*cs*jawScale, up = q[2]+q[1]*sn*jawScale + mouthGap*(half ? -1 : 1);
          const along = [(r1[0]-r0[0])*cs, (r1[1]-r0[1])*sn+r1[2]-r0[2], .12];
          const n = unit(cross([-q[0]*sn,q[1]*cs,0], along));
          const lip = mobile && (vv<.015 || vv>.985) && u>.16;
          return {p:[side,up,z], n, c:lip?tint(pal.back,pal.side,.25):skin(a,pal,type,player,v,t,angle),
            mat:leathery?HIDE:SCALE, w:sweep(z), joint:lower?1:0, uv:[t,(half+vv)*.5]};
        });
        if (mobile) {
          m.grid(rows,2,(u,vv) => {
            const z=mix(start,end,u), [w,,y]=ring(z), f=(a.gape ?? (kind==='maw'?.24:.10))*u, q=half ? a.jaw : 1;
            return {p:[(vv*2-1)*w*mix(1,q,u*.72),y+(half ? -f : f),z],
              n:[0,half ? 1 : -1,0],c:tint(rgb('#371d33'),rgb('#bc7180'),Math.abs(vv*2-1)*.65),joint:half?1:0};
          }, half===1);
        }
      }
    }
  }

  function caudal(m,a,pal,type,visual,near) {
    const {rear,kind,height}=a;
    if (kind==='ray') {
      tube(m,t => [.16*Math.sin(t*PI),.10+t*t*.82,rear+.6-t*8.6],
        t=>.39*(1-t)+.022,pal.back,near ? 12 : 6,near ? 8 : 5,{mat:HIDE,weight:t=>.35+.65*t});
      return;
    }
    if (kind==='eel') {
      blade(m,u=>{
        const z=mix(rear+.10,a.nose*.48,u), q=a.ring(z);
        const rise=(.20+.82*Math.sin(u*PI)**.8)*(a.name.includes('Ribbon')?1.65:1);
        return [[0,q[1]+q[2]-.18,z],[0,q[1]+q[2]+rise,z-.5]];
      },[1,0,0],false,pal.fin,pal.accent,(u,v,p)=>a.sweep(p[2]),near);
      return;
    }
    const tail = Math.min(2.4, visual.tail || 1);
    for (const sign of [1,-1]) {
      const span = height*(kind==='needle'?2:1.52)*tail*(kind==='shark' && sign===1?1.36:1);
      const fork = (kind==='reef' ? 1.7 : 2.65)*tail;
      blade(m,u=>{
        const y=sign*u*span;
        const leading=rear+.58-u*u*fork;
        const chord=(1-u)*((kind==='reef'?2.9:1.75)+Math.sin(u*PI)*1.20)+.025;
        return [[0,y,leading],[0,y,leading-chord]];
      },[1,0,0],sign!==1,pal.fin,pal.accent,(u,v)=>.68+.30*Math.max(u,v),near);
    }
    if (type.sail) for (const side of [-1,1]) {
      spike(m,[side*.22,.04,rear+.8],[side*.74,.10,rear-1.4],.22,pal.side,0,.57);
    }
  }

  function wing(m,a,pal,side,visual,near) {
    const ray = a.kind==='ray', span = ray ? 7.7 : (1.9+a.width*.56)*(visual.sideFins || 1);
    const rootZ = ray ? 1.85 : 1.15, rootX = ray ? .65 : a.ring(rootZ)[0]*.76;
    const rootY = ray ? .04 : -.41*a.height;
    const edges = u => {
      const x = side*(rootX+span*u), y=rootY+(ray ? .54*Math.sin(u*PI)+.44*u : -.65*Math.sin(u*PI)-.48*u);
      const z = rootZ+(ray ? 1.1 : 0) - (ray ? 4.55 : 2.50)*u**1.35;
      const chord = (ray?7.4:2.05)*(1-u)**.82+.03;
      return [[x,y,z],[x,y-.13*Math.sin(PI*u),z-chord]];
    };
    blade(m,edges,[0,1,0],side===1,pal.fin,ray?pal.side:pal.accent,u=>-.04-.95*u**1.35,near);
    if (ray && near) {
      for(let j=1;j<=5;j++){
        const u=.13*j, [front,back]=edges(u);
        const p=blendPoint(front,back,.42+.1*Math.cos(j*3)); p[1]+=.15;
        bead(m,p,[.11,.047,.17],pal.accent,LIGHT,3,6,-.04-.95*u**1.35);
      }
    }
  }

  function dorsal(m,a,pal,type,player,v,near) {
    const sail = type.sail || v.sail, tall = type.dorsal || v.dorsal || sail || a.kind==='reef';
    if (a.kind==='eel' || a.kind==='ray') return;
    const span = sail ? 7.3 : tall ? 3.55 : 2.32;
    const h = (sail ? 3.8 : tall ? 2.20 : 1.13) + Math.min(2.0,(v.dorsal || 0)*.55);
    blade(m,u=>{
      const z=1.43-span*u, q=a.ring(z);
      const y=q[1]+q[2]-.13;
      const peak = sail ? (.31+.68*Math.sin((u*.74+.12)*PI))*(.88+.12*Math.cos(u*18*PI)) :
        .09+.91*Math.max(0,1-Math.abs(u-.26)/(u<.26?.26:.74));
      return [[0,y,z],[0,y+h*peak,z-.7*peak]];
    },[1,0,0],true,pal.fin,pal.accent,(u,v,p)=>a.sweep(p[2]),near,3);
    if (near && (sail || a.kind==='titan')) {
      for(let j=1;j<8;j++){
        const u=j/8,z=1.43-span*u,q=a.ring(z),y=q[1]+q[2]-.13;
        const peak=sail ? (.31+.68*Math.sin((u*.74+.12)*PI))*(.88+.12*Math.cos(u*18*PI)) : .09+.91*Math.max(0,1-Math.abs(u-.26)/(u<.26?.26:.74));
        spike(m,[0,y,z],[0,y+h*peak,z-.7*peak],.07,pal.accent,3,a.sweep(z));
      }
    }
  }

  function face(m,a,pal,type,player,v,near) {
    const {kind,nose,name}=a, hammer=name.includes('Hammerhead');
    const z = hammer?nose*.81:nose*(kind==='maw'?.62:.60), [w,h,y]=a.ring(z);
    if(hammer) {
      // Hydrofoil across the snout; the eyes sit on its extreme ends.
      bead(m,[0,y+.16,z],[3.3,.55,.87],pal.side,HIDE,near?8:4,near?18:10);
    }
    const r = (kind==='maw'?.38:kind==='reef'?.33:.27)*(1+Math.min(.5,v.eyeGlow || 0)*.6);
    for(const side of [-1,1]){
      const ex=hammer?3.02:w*.86, ey=y+(hammer?.21:h*.41);
      const eye=[side*ex,ey,z];
      if(near)bead(m,eye,[r*.79,r*1.22,r*1.30],pal.back,SMOOTH,5,10);
      bead(m,[eye[0]+side*r*.42,ey,z],[r*.63,r,r*1.05],v.eyeGlow||type.glow?pal.lamp:GOLD,
        v.eyeGlow||type.glow||type.predator?LIGHT:SMOOTH,near?6:3,near?10:6);
      bead(m,[eye[0]+side*r*.82,ey,z+.035],[r*.37,r*.73,r*.70],BLACK,SMOOTH,near?5:3,near?8:5);
      if(near)bead(m,[eye[0]+side*r*1.07,ey+r*.32,z+r*.25],[r*.09,r*.18,r*.18],PEARL,LIGHT,3,6);
      if (near && kind!=='ray') {
        const gills = kind==='shark'?5 : 2+Math.min(3,Math.ceil(v.gills || 0));
        for(let j=0;j<gills;j++){
          const baseZ=(kind==='maw'?.6:1.38)-j*.22;
          tube(m,t=>{
            const zz=baseZ+.23*Math.sin(t*PI), [rw,rh,cy]=a.ring(zz);
            const ang=mix(-.58,.49,t);
            return [side*(rw*Math.cos(ang)+.018),cy+rh*Math.sin(ang),zz];
          }, t=>.011+.041*Math.sin(t*PI),pal.back,4,4);
        }
      }
      if (near && (type.predator || v.teeth)) {
        const count = kind==='maw'?7:Math.min(6,3+(v.teeth || 0));
        for(let j=0;j<count;j++){
          const t=(j+1)/(count+2), zz=mix(2.18,nose-.08,t), [rw,,cy]=a.ring(zz);
          const x=side*rw*.92, length=(kind==='maw'?.88:.38)*(.59+.41*Math.sin(t*PI));
          spike(m,[x,cy+.13,zz],[x*.94,cy+.13-length,zz-.09],length*.18,PEARL);
          if (j%2===0 || kind==='maw') {
            const xx=x*mix(1,a.jaw,t*.66);
            spike(m,[xx,cy-.14,zz-.10],[xx*.95,cy-.14+length*.70,zz-.04],length*.14,PEARL,1);
          }
        }
      }
    }
    if (/Pipefish/.test(name)){
      tube(m,t=>[0,.02+.07*t,nose-.90+2.9*t],t=>.25-.15*t,pal.side,near?5:2,near?10:5,{mat:HIDE});
    }
    if (type.sail || name.includes('Needleling') || name.includes('Sawjaw')) {
      const len=type.sail?4.7:2.25;
      spike(m,[0,.08,nose-.95],[0,.02,nose+len],type.sail?.34:.25,pal.side);
      if(name.includes('Sawjaw')) for(let i=0;i<5;i++) for(const side of [-1,1]){
        const zz=nose-.22+i*.43;
        spike(m,[side*.12,.02,zz],[side*(.57-i*.044),.035,zz-.15],.08,PEARL);
      }
    }
    if (kind==='ray') for(const side of [-1,1]) {
      tube(m,t=>[side*(1.15+.48*Math.sin(t*PI)),.20+t*t*.54,nose-1.55+t*2.04],
        t=>.28-.18*t,pal.side,near?8:3,near?8:5,{mat:HIDE});
    }
  }

  function ornament(m,a,pal,type,player,v,near) {
    const light = type.glow || v.glowSpots || v.electric;
    if (/Lantern|Hooklight/.test(a.name) || (player && v.glowSpots)) {
      const z=a.nose*.51, q=a.ring(z), top=q[1]+q[2]-.07;
      const path=t=>[.18*Math.sin(t*PI),top+2.05*Math.sin(t*PI*.83)+.35*t,z+2.65*t];
      tube(m,path,t=>.14-.075*t,pal.side,near?12:6,near?7:4,{joint:3,mat:HIDE});
      bead(m,path(1),[.31,.40,.29],pal.lamp,LIGHT,near?8:4,near?10:6,0,3);
    }
    if (near && light) for(const side of [-1,1]) {
      for(let i=0;i<8;i++) {
        const z=mix(a.rear*.72,a.nose*.53,i/7), [w,h,y]=a.ring(z);
        const r=.065+.048*Math.sin(i/7*PI);
        bead(m,[side*w*.985,y-h*.14,z],[r*.69,r,r*1.55],pal.lamp,LIGHT,3,6,a.sweep(z));
      }
    }
    if(a.kind==='titan' || /Crown Eel/.test(a.name) || v.spines) {
      const count=Math.min(8,4+Math.ceil(v.spines || 0)), crowned=/Crown/.test(a.name);
      for(let i=0;i<count;i++) {
        const z=mix(a.rear*.58,a.nose*.60,i/(count-1)), [w,h,y]=a.ring(z);
        for(const side of [-1,1]){
          const x=side*w*.61, up=y+h*.79, length=(crowned?1.81:1.03)*(1+i/count*.46);
          spike(m,[x,up,z],[x+side*length*.54,up+length,z-length*.67],.17+.09*i/count,
            crowned?GOLD:tint(pal.accent,PEARL,.26),0,a.sweep(z));
        }
      }
    }
    if (v.armor || a.kind==='titan') for(const side of [-1,1]) {
      const count=Math.min(6,3+Math.ceil(v.armor || 0));
      for(let i=0;i<count;i++) {
        const z=mix(-2.3,2.3,i/(count-1)), [w,h,y]=a.ring(z);
        bead(m,[side*w*.82,y+h*.37,z],[.26,.49,.78],tint(pal.back,pal.accent,.26+i*.026),
          HIDE,near?5:3,near?9:5,a.sweep(z));
      }
    }
    if(v.ink) for(const side of [-1,1]){
      const z=-2.2,[w,h,y]=a.ring(z);
      bead(m,[side*w*.67,y-h*.60,z],[.31,.42,.7],rgb('#493d77'),SMOOTH,5,8,a.sweep(z));
    }
  }

  // Piecewise cubic cross-sections give the giants their own hull profiles rather
  // than stretching a reef fish. The moving lower head still shares the bite hinge.
  function giantHull(m,type,kind,rear,nose,width,height,table,gape,near) {
    const a={kind,name:type.name,rear,nose,width,height,gape,jaw:1,hinge:2,
      sweep:z=>.70*clamp((2-z)/(2-rear))**1.7,
      ring:z=>{
        const t=(z-rear)/(nose-rear);
        return [width*profileAt(table,t,0),height*profileAt(table,t,1),
          height*(.19*Math.sin(clamp(t)*PI)-.11*t)];
      }
    };
    const pal=palette(type,false,{});
    hull(m,a,pal,type,false,{},near);
    return {a,pal};
  }

  function cathedralWhale(m,type,near) {
    const {a,pal}=giantHull(m,type,'titan',-9.8,9.2,3.30,2.85,[
      [.05,.10],[.19,.25],[.34,.44],[.56,.69],[.80,.91],[.97,1.0],
      [1,.96],[.98,.88],[.86,.71],[.65,.48],[.09,.12]
    ],.62,near);
    const flukeWeight=z=>.84*clamp((-1-z)/10.5)**1.50;
    for(let i=0;i<m.weights.length;i++){
      const z=m.positions[i*3+2];
      if(z< -1){m.articulation[i]=4;m.weights[i]=flukeWeight(z);}
      else m.weights[i]=0;
    }
    const moon=rgb('#9cecfa'), warm=rgb('#f6cea2'), steel=rgb('#587491'), baleen=rgb('#e3b993');
    const points=[[-4,.27],[-3.05,.45],[-2.42,.34],[-1.65,.61],[-.84,.37],[.12,.47],[.94,.23],[1.85,.38]];
    for(const side of [-1,1]){
      // Humpback-style horizontal flukes with a central notch and a swept trailing margin.
      blade(m,u=>{
        const x=side*(.10+5.00*u), y=.23+.30*u*u;
        const lead=-8.65-.38*u-1.90*u*u;
        const chord=(1-u)*(.16+3.05*Math.sin(Math.sqrt(u)*PI*.90))+.045;
        return [[x,y,lead],[x,y-.20*Math.sin(u*PI),lead-chord]];
      },[0,1,0],side===1,steel,moon,(u,v,p)=>flukeWeight(p[2]),near,4);
      // Long scalloped pectoral flippers and pale ventral leading edges.
      blade(m,u=>{
        const x=side*(2.39+4.72*u), y=-.76-1.08*Math.sin(u*PI*.8)-1.02*u;
        const z=2.5-3.34*u*u+.10*Math.sin(u*9*PI);
        return [[x,y,z],[x,y-.08,z-2.1*(1-u)**.72-.04]];
      },[0,1,0],side===1,pal.fin,warm,u=>-u*.76,near);
      // Individual baleen lamellae border a visibly recessed mouth.
      const count=near?17:8;
      for(let i=0;i<count;i++){
        const t=(i+.36)/count, z=mix(3.16,8.70,t), [w,,y]=a.ring(z), rise=(z-2)/(a.nose-2);
        m.grid(1,1,(u,v)=>{
          const zz=z+(v-.5)*(near?.20:.40)-u*.11;
          return {p:[side*(w*(.995-u*.025)), y+.62*rise-u*(.26+.89*rise),zz],
            n:unit([side,-.05,-.05]),c:tint(baleen,PEARL,.40*(1-u)),mat:HIDE};
        },side!==1);
      }
      // Follow the curvature of the body so the star chains stay on its visible flank.
      function star(p){
        const [z,h]=p,[w,r,y]=a.ring(z);
        return [side*(w+.09)*Math.sqrt(1-h*h),y+h*r,z];
      }
      for(let j=0;j<points.length;j++){
        const p=star(points[j]), rad=j%3===0?.235:.139;
        bead(m,p,[rad*.76,rad,rad*1.1],j%3===0?warm:moon,LIGHT,near?5:3,near?8:5);
        if(j && near) {
          const z0=points[j-1],z1=points[j];
          tube(m,t=>star(blendPoint(z0,z1,t)),()=>.027,steel,3,4,{mat:SMOOTH});
        }
      }
      const z=4.07,[w,h,y]=a.ring(z);
      bead(m,[side*w*.98,y+h*.14,z],[.22,.35,.43],NAVY,SMOOTH,near?7:4,near?10:6);
      bead(m,[side*(w+.09),y+h*.15,z+.035],[.12,.20,.20],warm,LIGHT,near?5:3,near?9:6);
      if(near){
        const zz=3.21,[ww,hh,cy]=a.ring(zz),xx=side*.38;
        bead(m,[xx,cy+hh*Math.sqrt(1-(xx/ww)**2),zz],[.13,.032,.29],NAVY,HIDE,3,8);
      }
    }
    // Three high back ridges break up its skyline like the buttresses of a cathedral.
    for(const rib of [-1,0,1]){
      const x=rib*.89, ridge=u=>{
        const z=mix(-5.9,3.65,u), [w,h,cy]=a.ring(z);
        const xx=x*Math.sin(u*PI)**.45,y=cy+h*Math.sqrt(Math.max(0,1-(xx/w)**2))-.08;
        const peak=(.16+Math.sin(u*PI)**.65)*(1.17-.42*Math.abs(rib))*(.61+.39*Math.cos(u*5*PI)**2);
        return [[xx,y,z],[xx*.97,y+peak,z-.65*peak]];
      };
      blade(m,ridge,[1,0,0],false,pal.back,steel,()=>0,near,3);
    }
    if(near) for(const side of [-1,1]) for(let i=0;i<4;i++){
      const ang=-.38-i*.22;
      tube(m,t=>{
        const z=mix(.36,8.54,t), [w,h,y]=a.ring(z);
        return [side*(w+.018)*Math.cos(ang),y+(h+.025)*Math.sin(ang)-.62*clamp((z-2)/7.2),z];
      },t=>.019+.026*Math.sin(t*PI),steel,10,4,{mat:HIDE,joint:1});
    }
  }

  function riftglassColony(m,near) {
    const violet=rgb('#7061b6'), deep=rgb('#254d75'), ice=rgb('#85f3e9'), rose=rgb('#fac4e9');
    const n=11, zAt=i=>12.0-2.34*i;
    const stem=z=>[.42*Math.sin(z*.31),.50*Math.cos(z*.37)+.018*z,z];
    tube(m,t=>stem(mix(-14.7,13.36,t)),t=>.18+.26*Math.sin(Math.PI*t)**.5,
      tint(violet,ice,.42),near?38:19,near?8:5,{mat:LIGHT});
    // Each nectophore is a ribbed, open bell with an inner luminous organ, a
    // scalloped lip and a separate tapering tentacle. Its skirt pulses in the shader.
    for(let i=0;i<n;i++){
      const z=zAt(i), side=i%2===0?1:-1, mid=stem(z), t=i/(n-1);
      const r=.80+.62*Math.sin((t*.84+.08)*PI), h=1.75+r*.80;
      const cx=mid[0]+side*(.40+.25*Math.sin(t*PI)), y0=mid[1]-.20;
      const lamp=tint(ice,rose,.5+.44*Math.sin(i*.74));
      function bell(u,v){
        const angle=v*TAU, skirt=Math.sin(u*PI*.57), folds=1+.07*Math.cos(angle*7)*u;
        const rr=r*(.065+.94*skirt)*folds;
        return [cx+Math.cos(angle)*rr+side*.38*(1-u),
          y0+h*(1-u**1.40)+.17*u**3*Math.cos(7*angle),
          z+Math.sin(angle)*rr*.82+(.24+.55*Math.sin(i*.79))*(1-u)];
      }
      m.grid(near?7:4,near?21:10,(u,v)=>{
        const flute=.5+.5*Math.cos(TAU*v*7);
        return {p:bell(u,v),c:tint(tint(deep,violet,flute*.49),lamp,.15+.58*(1-u)**3+.16*u**4),
          w:u,joint:5,mat:SMOOTH};
      });
      tube(m,t=>bell(1,t),()=>near?.084:.116,lamp,near?27:13,near?6:4,{mat:LIGHT,weight:()=>1,joint:5});
      bead(m,[cx,y0+.46,z],[.32,.54,.34],lamp,LIGHT,near?7:3,near?10:6);
      const tendrilLength=3.05+3.8*(.5+.5*Math.cos(i*1.83));
      const threads=near?3:1;
      for(let k=0;k<threads;k++){
        const spread=(k-(threads-1)*.5);
        const path=t=>[cx+side*(.25+spread*.38+.58*Math.sin(t*6+i)*t+.73*t*t),
          y0+.12-t*tendrilLength*(1-.13*Math.abs(spread)),
          z+spread*.42-(1.92+1.25*Math.sin(i*1.41)**2)*t*t+.21*Math.sin(t*8+i)*t];
        tube(m,path,t=>(near?.092:.14)*(1-.74*t),tint(violet,lamp,.47),near?12:6,near?5:4,
          {mat:k===0?LIGHT:HIDE,joint:2,weight:t=>.74*t});
        if(near && k===1)bead(m,path(1),[.12,.19,.13],lamp,LIGHT,3,6,.74,2);
      }
    }
    // The forward gas float is long and smooth; the trailing feeding ribbon is serrated.
    bead(m,[0,.60,13.42],[.93,1.14,1.62],tint(violet,rose,.37),SMOOTH,near?10:5,near?16:8);
    for(const side of [-1,1]){
      tube(m,t=>[side*(.25+.55*Math.sin(t*PI)),.84+.62*Math.sin(t*PI),mix(12.35,14.89,t)],
        t=>.045+.072*Math.sin(t*PI),ice,near?11:5,near?6:4,{mat:LIGHT});
    }
    blade(m,u=>{
      const z=mix(-5.14,-14.61,u),[x,y]=stem(z);
      return [[x,y,z],[x+.22*Math.sin(u*8),y+.28+1.2*(1-u)*(.55+.45*Math.cos(u*9*PI)**2),z-.4]];
    },[1,0,0],true,deep,ice,u=>u*.48,near,2);
  }

  function crownedAncient(m,type,near) {
    const {a,pal}=giantHull(m,type,'maw',-9.20,8.02,3.26,2.61,[
      [.07,.12],[.19,.28],[.34,.52],[.62,.79],[.85,.94],[.97,1],
      [1,.96],[.94,.88],[.85,.75],[.74,.65],[.18,.20]
    ],.75,near);
    const mail=rgb('#514863'), bronze=rgb('#b6865d'), ember=rgb('#ffaf68'), ivory=rgb('#f5dfb2');
    for(const side of [-1,1]){
      wing(m,a,pal,side,{sideFins:1.32},near);
      // Hammer-shaped brow, with a swept rear corner and a massive armored outer lobe.
      const brow=u=>{
        const x=side*(1.62+5.06*u), y=1.08+.87*u+.31*Math.sin(u*PI), z=4.26+.83*Math.sin(u*PI)+.75*u;
        return [x,y,z];
      };
      m.grid(near?12:7,near?12:8,(u,v)=>{
        const [x,y,z]=brow(u), ang=v*TAU;
        const r=.08+1.28*Math.sin((.22+.77*u)*PI)**.56;
        const sn=Math.sin(ang),cs=Math.cos(ang);
        return {p:[x,y+sn*r*.68,z+cs*r*(cs<0?1.85:1.14)],c:tint(mail,bronze,.28*Math.max(0,sn)+.55*u**3),
          mat:HIDE};
      },side===1);
      for(let j=0;j<4;j++){
        const u=.21+j*.21, [x,y,z]=brow(u), h=1.18+1.53*j/3;
        const radius=.08+1.28*Math.sin((.22+.77*u)*PI)**.56;
        const root=[x,y+radius*.54,z-.32], elbow=[x+side*.45,y+h,z-.84];
        spike(m,root,elbow,.42,bronze);
        spike(m,elbow,[elbow[0]+side*.27,elbow[1]+.55,elbow[2]+.05],.14,ivory);
        bead(m,[x,y+.09,z+radius*1.13],[.25+j*.057,.23+j*.063,.18],ember,LIGHT,near?6:3,near?8:5);
      }
      const [ex,ey,ez]=brow(.90);
      bead(m,[ex,ey-.16,ez+.46],[.55,.40,.57],NAVY,SMOOTH,near?7:4,near?10:6);
      bead(m,[ex+side*.13,ey-.13,ez+.84],[.32,.25,.26],ember,LIGHT,near?6:3,near?9:6);
      bead(m,[ex+side*.13,ey-.13,ez+1.035],[.10,.19,.10],BLACK,SMOOTH,4,6);
      // Four tiers of overlapping shoulder armor, with gaps of luminous skin beneath.
      for(let j=0;j<5;j++){
        const z=mix(-5.14,2.25,j/4), [w,h,y]=a.ring(z), shade=tint(mail,bronze,.12+j*.036);
        m.grid(near?5:3,near?5:3,(u,v)=>{
          const ang=mix(.02,1.09,u), sweep=.62*Math.sin(u*PI), zz=z+(v-.5)*1.55-sweep;
          const [ww,hh,cy]=a.ring(zz), bump=.19+.25*Math.sin(v*PI)*Math.sin(u*PI);
          return {p:[side*(ww+bump)*Math.cos(ang),cy+(hh+bump)*Math.sin(ang),zz],
            c:tint(shade,bronze,.48*(1-v)**3),w:a.sweep(zz),mat:HIDE};
        },side===1);
        spike(m,[side*w*.82,y+h*.60,z],[side*w*1.14,y+h*1.12,z-1.20],.35,shade,0,a.sweep(z));
      }
      const count=near?10:6;
      for(let j=0;j<count;j++){
        const t=(j+.33)/count,z=mix(2.94,7.80,t), [w,,y]=a.ring(z), rise=(z-2)/(a.nose-2);
        const x=side*w*.965, h=.57+.69*Math.sin(t*PI)**.65;
        spike(m,[x,y+.75*rise,z],[x*.92,y+.75*rise-h,z-.17],h*.21,ivory);
        if(j%2===0)spike(m,[x,y-.75*rise,z-.20],[x*.89,y-.75*rise+h*.76,z+.04],h*.19,ivory,1);
      }
    }
    // A second, swept tail fork behind the rear armor reads distinctly in silhouette.
    caudal(m,a,pal,type,{tail:1.38},near);
    for(let j=0;j<6;j++){
      const z=mix(-6.58,2.75,j/5),[w,h,y]=a.ring(z), rise=.66+j*.21;
      const root=[0,y+h-.19,z], tip=[0,y+h+rise,z-.75];
      spike(m,root,tip,.34+w*.13,tint(mail,bronze,.31),0,a.sweep(z));
      if(j>2)bead(m,[0,y+h+.18,z+.26],[.26,.17,.24],ember,LIGHT,4,6,0);
    }
  }

  const giants={
    whale:{draw:cathedralWhale,color:'#325974',color2:'#afdce3'},
    siphon:{draw:(m,t,n)=>riftglassColony(m,n),color:'#8074c6',color2:'#88f8e9'},
    crown:{draw:crownedAncient,color:'#473852',color2:'#e7b37e'}
  };
  function build(type,player,visual,near) {
    const giant=!player && giants[type.giant];
    if(giant){
      const m=new Mesh();
      giant.draw(m,{...type,color:type.color||giant.color,color2:type.color2||giant.color2},near);
      return m.finish();
    }
    const m = new Mesh(), a = anatomy(type,player,visual), pal = palette(type,player,visual);
    hull(m,a,pal,type,player,visual,near);
    caudal(m,a,pal,type,visual,near);
    if (a.kind!=='eel') for (const side of [-1,1]) wing(m,a,pal,side,visual,near);
    dorsal(m,a,pal,type,player,visual,near);
    face(m,a,pal,type,player,visual,near);
    ornament(m,a,pal,type,player,visual,near);
    return m.finish();
  }

  const npcMeshes = new WeakMap(), playerType = {name:'Reef Runner'}, none = {};
  let lastVisual, lastUpgradeCount, lastStarter, playerMeshes = [];
  function meshFor(fish,player,lod) {
    const level = lod ? 1 : 0;
    let cache, type, visual;
    if(player) {
      type=playerType; visual=fish.visual || none;
      if(lastVisual!==visual || lastUpgradeCount!==fish.upgradeCount || lastStarter!==fish.startingPart) {
        playerMeshes=[]; lastVisual=visual; lastUpgradeCount=fish.upgradeCount; lastStarter=fish.startingPart;
      }
      cache=playerMeshes;
    } else {
      type=fish.type.modelType || fish.type; visual=none;
      cache=npcMeshes.get(type);
      if(!cache) { cache=[]; npcMeshes.set(type,cache); }
    }
    if(!cache[level]) cache[level]=build(type,!!player,visual,!!level);
    return cache[level];
  }
  window.DeepSeaCreatures = Object.freeze({meshFor});
})();
