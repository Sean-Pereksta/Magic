// Hearthmouse • A House of Giants
// Canonical kit in Truth/games/hearthmouse/assets. build.mjs exports the GLBs
// and syncs this module to Magic so the same meshes work on a local server.
// Authored in hundredths of a unit, with +Z facing out and the origin at the
// center of the base. A single material and one indexed draw per object.
export const giantDesigns = Object.freeze({
  living: "Mulberry tufted ottoman",
  kitchen: "Sea glass butcher block",
  pantry: "Preserves rack",
  dining: "Damask sideboard",
  hallway: "Art deco radio",
  bathroom: "Seafoam linen cabinet",
  bedroom: "Cedar dresser",
  children: "Little engine toy chest",
  laundry: "Enamel washing machine",
  utility: "Fuse locker",
  mudroom: "Wellington boot bench",
  "basement-access": "Travel cases",
  basement: "Cider cask",
  garage: "Rolling tool chest",
  study: "Gilt library",
  attic: "Brass steamer trunk",
  greenhouse: "Seedling bench",
  backyard: "Mossy woodpile",
  cache: "Orchard picnic",
  nest: "Woven thimble nest",
  shelf: "Bracketed wall ledge",
  books: "Pocket editions",
  crate: "Produce crate",
  ladder: "Twine ladder",
});

const walnut = 0x593634, cedar = 0x985735, amber = 0xcd8747, maple = 0xe2aa65;
const gold = 0xe5ac4c, brass = 0xa56835, cream = 0xffebb6, ink = 0x312633;
const berry = 0xa03247, red = 0xe35546, plum = 0x622944, sky = 0x82bfc3;
const teal = 0x34706d, navy = 0x293b51, steel = 0x53677b, silver = 0xc0cecc;
const leaf = 0x71954d, sage = 0xa2cb73, pine = 0x30573e, linen = 0xede0c6;
const both = [-1, 1];
const toLinear = n => n < 11 ? n / 3294.6 : ((n / 255 + 0.055) / 1.055) ** 2.4;
const srgb = Array.from({length: 256}, (_, i) => toLinear(i));

export function buildGiantGeometry(id) {
  if (!Object.hasOwn(giantDesigns, id)) throw new RangeError('Unknown Hearthmouse design ' + id);
  const vertices = [], normals = [], colors = [], indices = [];
  // Flat per-facet normals keep the low bevels readable at mouse height.
  // Contact shading is baked into linear RGB, avoiding per-prop lights.
  function face(points, color, shade = 1) {
    const [a, b, c] = points;
    const x = b[0]-a[0], y = b[1]-a[1], z = b[2]-a[2];
    const dx = c[0]-a[0], dy = c[1]-a[1], dz = c[2]-a[2];
    const nx = y*dz-z*dy, ny = z*dx-x*dz, nz = x*dy-y*dx;
    const length = Math.hypot(nx, ny, nz);
    if (length < 1e-6) throw new Error(id + ': empty face');
    const start = vertices.length / 3;
    const r = srgb[color >> 16], g = srgb[(color >> 8) & 255], blue = srgb[color & 255];
    for (const p of points) {
      vertices.push(p[0]/100, p[1]/100, p[2]/100);
      normals.push(nx/length, ny/length, nz/length);
      // Soft blue shadows at the floor, honey light along the upper edge.
      const height = Math.min(1, Math.max(0,p[1]/85));
      const ao = shade * (.66 + .38*height + .065*nx/length + .04*p[0]/50);
      colors.push(Math.min(1, ao*r), Math.min(1, ao*g), Math.min(1, (ao+.14*(1-height))*blue));
    }
    for (let i = 2; i < points.length; i++) indices.push(start, start+i-1, start+i);
  }
  // Profiles are [y, radial scale, optional shade and color of band above]. Rings wind
  // counter-clockwise when viewed from above. No coincident pole vertices.
  function loft(ring, profile, color, transform) {
    let prev;
    for (let row = 0; row < profile.length; row++) {
      const [y, scale] = profile[row];
      const next = ring.map(([x, z]) => transform(x*scale, y, z*scale));
      if (!prev) face(next.slice().reverse(), color, 0.64);
      else for (let i = 0; i < next.length; i++) {
        const j = (i + 1) % next.length;
        face([prev[i], prev[j], next[j], next[i]], profile[row-1][3] ?? color, profile[row-1][2]);
      }
      prev = next;
    }
    face(prev, profile.at(-1)[3] ?? color, 1.06);
  }
  // Local rotations are in degrees, so handles and slanted books share boxes.
  function frame(x, y, z, angle = 0, axis = 'z') {
    if (!angle) return (u,v,w) => [x+u, y+v, z+w];
    const a = Math.cos(angle*Math.PI/180), b = Math.sin(angle*Math.PI/180);
    if (axis === 'x') return (u,v,w) => [x+u, y+v*a-w*b, z+w*a+v*b];
    if (axis === 'y') return (u,v,w) => [x+u*a+w*b, y+v, z+w*a-u*b];
    return (u,v,w) => [x+u*a-v*b, y+v*a+u*b, z+w];
  }
  function box(x,y,z,w,h,d,color,bevel=0,angle=0,axis) {
    const a = w/2, b = h/2, c = d/2;
    const r = Math.min(bevel, a*0.8, c*0.8), k = Math.min(r,b*0.8);
    const ring = r
      ? [[a,c-r],[a,-c+r],[a-r,-c],[-a+r,-c],[-a,-c+r],[-a,c-r],[-a+r,c],[a-r,c]]
      : [[a,c],[a,-c],[-a,-c],[-a,c]];
    const inset = 1 - k/Math.max(a,c);
    loft(ring, r ? [[-b,inset,0.69],[-b+k,1],[b-k,1,1.16],[b,inset]] : [[-b,1],[b,1]], color, frame(x,y,z,angle,axis));
  }
  function round(x,y,z,rx,h,rz,color,n=12,taper=1,angle=0,axis='x') {
    const ring = Array.from({length:n}, (_,i) => [rx*Math.cos(i*2*Math.PI/n), -rz*Math.sin(i*2*Math.PI/n)]);
    loft(ring, [[-h/2,1],[h/2,taper]], color, frame(x,y,z,angle,axis));
  }
  const disk = (x,y,z,r,d,color,n=16) => round(x,y,z,r,d,r,color,n,1,90);
  // Paint relief directly into the indexed mesh. A mark is one convex face
  // (two triangles for trim) and shares the same shader as the solid parts.
  const front = (x,y,z) => [x,y,z];
  const top = (x,z,y) => [x,y,-z];
  const side = sign => (x,y,z) => [sign*z,y,-sign*x];
  const panel = (origin,x,y,z,angle=0) => {
    const pose = frame(x,y,z,angle);
    return (u,v,d=0) => origin(...pose(u,v,d));
  };
  function mark(surface, points, depth, color, shade=1) {
    face(points.map(([u,v]) => surface(u,v,depth)),color,shade);
  }
  function strip(surface,x,y,z,w,h,color,shade=1) {
    mark(surface,[[x-w/2,y-h/2],[x+w/2,y-h/2],[x+w/2,y+h/2],[x-w/2,y+h/2]],z,color,shade);
  }
  function coin(surface,x,y,z,w,h,color,n=10) {
    mark(surface,Array.from({length:n},(_,i)=>[x+w*Math.cos(i*2*Math.PI/n),y+h*Math.sin(i*2*Math.PI/n)]),z,color);
  }
  function diamond(surface,x,y,z,w,h,color) {
    mark(surface,[[x-w,y],[x,y-h],[x+w,y],[x,y+h]],z,color);
  }
  // Split the leaf along its midrib to give each half its own tint.
  function sprig(s,x,y,d,w,h,color) {
    const p = [x+w*.5-h*.25, y+h*.5+w*.25], q = [x+w*.5+h*.25, y+h*.5-w*.25];
    mark(s,[[x,y],[x+w,y+h],p],d,color,1.18);
    mark(s,[[x,y],q,[x+w,y+h]],d,color,.78);
  }
  function bloom(s,x,y,d,r,color,center=gold) {
    for(let i=0;i<6;i++) sprig(s,x,y,d,r*Math.cos(i*Math.PI/3),r*Math.sin(i*Math.PI/3),color);
    coin(s,x,y,d+.13,r*.25,r*.25,center,8);
  }
  // Thin irregular heartwood lines taper at either end.
  function grain(s,x,y,z,w,color) {
    const a=w*.29, b=w*.5;
    mark(s,[[x-b,y],[x-a,y-.48],[x+a,y-.22],[x+b,y+.43],[x,y+.33]],z,color,.76);
  }
  function planks(y,h,wood,seam,rows=5) {
    box(0,y,0,100,h,100,seam,1.4);
    const d=96/rows;
    for(let i=0;i<rows;i++) {
      const q=(i+.5)*d-48;
      strip(top,0,q,y+h/2+.14,96,d-.56,wood,[1,.87,1.1,.91][i%4]);
      grain(top,i%2?17:-10,q-2,y+h/2+.27,51,amber);
      grain(top,i%2?-27:18,q+2,y+h/2+.27,30,amber);
      for(const sign of both) strip(side(sign),q,y,50.15,d-.48,h-2.8,wood,1-i%3*.12);
    }
    for(const sign of both) {
      const s = sign===1?front:(u,v,d)=>[-u,v,-d];
      strip(s,0,y,50.14,96,h-2.8,wood);
      grain(s,11,y,50.25,48,amber);
      grain(s,-28,y+1,50.25,28,amber);
    }
  }
  function feet(h=10, color=walnut) {
    for (const i of both) for (const j of both) {
      const ring=Array.from({length:8},(_,k)=>[6*Math.cos(k*Math.PI/4),-6*Math.sin(k*Math.PI/4)]);
      loft(ring, [[0,.73],[h*.17,.88,1.14,gold],[h*.3,.94],[h*.55,.8],[h*.83,1.12],[h,1.1]], color, frame(i*39,0,j*39));
    }
  }
  function pull(x,y,z,width=16,color=gold) {
    for (const i of both) box(x+i*(width/2-1.5),y,z,3,4,4,brass);
    box(x,y,z+2,width,3,2,color,0.7);
  }
  function bench(color=cedar) {
    for (const i of both) {
      box(i*45,48,0,7,96,94,color,1.2);
      box(i*44,47,47,6,89,3,amber);
      strip(front,i*44,47,48.65,1.2,70,maple);
      for(const y of [9,85]) diamond(front,i*44,y,48.7,2,3,gold);
      const s=side(i);
      strip(s,0,47,48.7,76,77,walnut,.7);
      for (let j=-2;j<=2;j++) strip(s,j*15,47,48.84,14.4,75,color,j%2?.91:1.08);
      for(const h of [11,83]) {
        strip(s,0,h,49,80,6,amber);
        for(const x of [-35,35]) coin(s,x,h,49.2,1.5,1.5,brass,6);
      }
      diamond(s,0,47,49,21,27,walnut);
      diamond(s,0,47,49.16,18,24,amber);
      diamond(s,0,47,49.32,16,21,color);
      bloom(s,0,47,49.48,12,maple);
    }
    box(0,47,-43,86,86,6,walnut);
    box(0,7,0,90,6,94,color,1);
    planks(95,10,maple,walnut);
  }
  function book(x,y,w,h,color,angle=0) {
    box(x,y,34,w,h,16,color,1.3,angle);
    const s=panel(front,x,y,42,angle);
    for(const sign of both) {
      strip(s,0,sign*(h/2-3),.18,w-1,1.2,gold);
      strip(s,0,sign*(h/2-5),.18,w-1,.55,maple);
    }
    strip(s,0,3,.18,w-1,6,walnut);
    strip(s,0,4,.34,w-3,1,cream);
    strip(s,0,2,.34,w-5,.7,gold);
    diamond(s,0,-4,.18,1.8,2.4,gold);
  }
  function caseLatches(y) {
    for (const i of both) {
      box(i*31,y,46,9,18,4,brass,1);
      box(i*31,y+3,48,7,10,3,gold,1);
      coin(front,i*31,y-4,48.2,1.5,1.5,ink,8);
      strip(front,i*31,y-5,48.35,1.3,4,ink);
      strip(front,i*31,y+5,49.7,4,1,cream);
    }
    pull(0,y-10,46,22);
  }
  const around = [front,side(1),(x,y,z)=>[-x,y,-z],side(-1)];
  function inset(s,x,y,z,w,h,field,trim) {
    strip(s,x,y,z,w,h,walnut,.67);
    strip(s,x,y,z+.14,w-2,h-2,trim);
    strip(s,x,y,z+.28,w-5,h-5,field);
    strip(s,x,y+h*.5-1.6,z+.42,w-3,1,cream,.72);
  }
  function veneer(s,y,z,w,h,field=cedar,trim=amber) {
    inset(s,0,y,z,w,h,field,trim);
    for(let i=-2;i<=2;i++) {
      const u = w*.16*i;
      const g=panel(s,u,y+(i%2)*h*.1,z+.5,90);
      grain(g,0,0,0,h*.55,walnut);
      grain(g,0,1,.02,h*.38,trim);
    }
  }
  function arc(s,x,y,d,w,h,color) {
    const r=w/2;
    mark(s,[[x-r,y],[x+r,y],...Array.from({length:11},(_,i)=>[
      x+r*Math.cos(i*Math.PI/10),y+h-r+r*Math.sin(i*Math.PI/10)
    ])],d,color);
  }
  function gleam(s,x,y,d,r) {
    coin(s,x,y,d,r,r,brass,12);
    coin(s,x,y+r*.12,d+.13,.82*r,.82*r,gold,10);
    coin(s,x-r*.22,y+r*.37,d+.26,.36*r,.23*r,cream,8);
  }
  function leafBlade(x,y,z,w,h,depth,color) {
    // A folded blade has four readable facets, including the back when
    // viewed from the climbable ledge immediately above the pot.
    const root=[x,y,z],tip=[x+w,y+h,z+depth],mid=[x+w*.5,y+h*.5,z+depth*.5+3];
    const a=[mid[0]+h*.25,mid[1]-w*.25,mid[2]-3],b=[mid[0]-h*.25,mid[1]+w*.25,mid[2]-3];
    for(const [p,q,r,shade] of [[root,a,mid,1],[a,tip,mid,1.17],[root,mid,b,.77],[b,mid,tip,.88]]) {
      face([p,q,r],color,shade);
      face([r,q,p],color,shade*.72);
    }
  }
  switch (id) {
    case 'living': {
      // Turned feet, scalloped valance, and a cushion with real button wells.
      feet(15);
      box(0,39,0,96,54,96,plum,7);
      box(0,43,0,96.5,39,96.5,berry,6);
      box(0,20,0,97,3,97,amber,1);
      const ring = [[50,38],[50,-38],[47,-47],[38,-50],[-38,-50],[-47,-47],
        [-50,-38],[-50,38],[-47,47],[-38,50],[38,50],[47,47]];
      loft(ring,[[59,.89,.65],[65,.98],[74,1,1,gold],[76,1,1.08],[89,.98,1.17],[97,.92]],berry,front);
      for(const s of around) {
        for(let i=-2;i<=2;i++) {
          const x=i*15;
          mark(s,[[x-7.5,56],[x-7.5,50],[x-5,44],[x,41],[x+5,44],[x+7.5,50],[x+7.5,56]],48.42,amber);
          mark(s,[[x-6.5,57],[x-6.5,51],[x-4.6,45],[x,43],[x+4.6,45],[x+6.5,51],[x+6.5,57]],48.56,plum);
          diamond(s,x,51,48.69,3.7,5,red);
          diamond(s,x,36,48.42,1.5,4,gold);
          if(i!==2) diamond(s,x+7.5,29,48.42,2,2,maple);
        }
      }
      for(const x of [-28,0,28]) for(const z of [-28,0,28]) {
        const points=[[14,14],[14,0],[14,-14],[0,-14],[-14,-14],[-14,0],[-14,14],[0,14]];
        for(let i=0;i<8;i++) {
          const [a,b]=points[i], [u,v]=points[(i+1)%8];
          face([[x+a,99+i%2,z+b],[x+u,100-i%2,z+v],[x,97.2,z]],berry,i%2?1.22:.86);
        }
        coin(top,x,-z,97.57,3,3,plum,8);
        coin(top,x,-z,97.79,1.9,1.9,gold,8);
      }
      break;
    }
    case 'kitchen': {
      // Painted beadboard, arched panels and matching bud pulls.
      box(0,5,0,86,10,84,walnut);
      box(0,48,0,95,80,89,teal,2);
      for (const i of both) {
        const s=side(i);
        inset(s,0,46,47.7,76,68,teal,sky);
        for(let j=-4;j<=4;j++) strip(s,j*7.7,46,48.1,6.95,62,0x7db7ad,j%2?1:.88);
        diamond(s,0,46,48.25,22,27,teal);
        diamond(s,0,46,48.38,19,24,cream);
        diamond(s,0,46,48.51,17,22,teal);
        bloom(s,0,46,48.66,13,sky);
        box(i*23,39,45,44,57,4,sky,1.4);
        arc(front,i*23,14,47.2,36,49,teal);
        arc(front,i*23,16,47.4,32,45,0x74aaa0);
        for(let j=-2;j<=2;j++) {
          const h=42-j*j*1.6;
          strip(front,i*23+j*6.2,16+h/2,47.6,.9,h,teal);
        }
        for(let j=-1;j<=1;j++) {
          const motif=panel(front,i*23,26,47.8,j*31);
          sprig(motif,0,0,0,0,19,teal);
          bloom(motif,0,20,.18,4.8,cream);
        }
        disk(i*8,60,48,2.8,2,gold,8);
        gleam(front,i*8,60,49.2,2.8);
        box(i*23,77,45,44,16,4,sky,1);
        inset(front,i*23,77,47.1,39,12,teal,0x74aaa0);
        pull(i*23,77,47);
      }
      box(0,86,0,98,5,95,walnut,1);
      planks(94,12,maple,cedar,6);
      break;
    }
    case 'pantry': {
      bench(amber);
      box(0,49,0,87,5,97,cedar,1);
      const jam = [0xc94a53,0xda802b,0x6b536e,0x63804e,0xcc5344,0xe19536];
      for(let i=0;i<6;i++) {
        const x=(i%3-1)*26, y=i<3?10:51.5, h=[32,36,26,31,27,35][i];
        const ring=Array.from({length:10},(_,k)=>[11*Math.cos(k*Math.PI/5),-11*Math.sin(k*Math.PI/5)]);
        loft(ring,[[0,.85,.61],[2,1],[h*.25,1,1,linen],[h*.61,1,1.18],[h-8,1],[h-5,.76,.62],
          [h-4,.76,1.1,gold],[h-3,.95,1,brass],[h-1,.95,1,gold],[h,.89,1,gold]],jam[i],frame(x,y,29));
        const cy=y+h*.43;
        coin(front,x,cy,39.65,3.6,3.6,jam[i],9);
        sprig(front,x,cy+2,39.8,3,2,pine);
        coin(front,x-1,cy+1,39.8,1,.8,cream,6);
        strip(front,x-2.4,y+h-8,39.72,1.4,3,cream);
        for(let j=-1;j<=1;j++) strip(front,x+j*2,y+h-2,39.2,.7,1.8,gold);
      }
      break;
    }
    case 'dining': {
      feet(16);
      box(0,52,0,94,76,88,walnut,3);
      for (const i of both) {
        const s=side(i);
        veneer(s,51,47.16,76,58);
        diamond(s,0,51,47.9,22,24,walnut);
        bloom(s,0,51,48.1,17,gold);
        box(i*26,51,44,36,63,4,cedar,2);
        inset(front,i*26,51,46.16,31,56,walnut,amber);
        for(const sign of both) {
          sprig(front,i*28,51,46.75,-i*6,sign*16,amber);
          sprig(front,i*28,51,46.75,i*7,sign*12,brass);
          bloom(front,i*28,51+sign*17,46.91,4.8,maple);
        }
        disk(i*20,53,48,3,3,brass,8);
        gleam(front,i*20,53,49.63,3);
      }
      box(0,92.8,0,99.6,13.6,99.6,cedar,2);
      box(0,99,0,32,2,100,berry);
      for(const i of both) strip(top,i*13,0,100.15,1.4,100,gold);
      for(let j=-2;j<=2;j++) {
        diamond(top,0,j*20,100.16,11,10,plum);
        bloom(top,0,j*20,100.31,8,gold);
      }
      for (const sign of both) {
        const s=sign>0?front:around[2];
        box(0,75,sign*49,32,48,2,berry);
        for (const i of both) strip(s,i*13,75,50.18,1.4,48,gold);
        for(const y of [64,85]) {
          diamond(s,0,y,50.17,11,10,plum);
          bloom(s,0,y,50.34,8,gold);
        }
        for(let x=-14;x<=14;x+=4) box(x,48,sign*49,2,7,2,gold);
      }
      break;
    }
    case 'hallway': {
      feet(10);
      box(0,54,0,100,92,88,walnut,6);
      box(0,54,41,93,84,8,amber,4);
      box(0,54,45,86,76,3,walnut,2);
      for(const sign of both) {
        const s=side(sign);
        veneer(s,54,50.15,64,71);
        for(let i=-3;i<=3;i++) {
          strip(s,i*6,54,50.92,3,46-Math.abs(i)*6,ink);
          strip(s,i*6+1,54,51.05,1,46-Math.abs(i)*6,maple);
        }
      }
      // A radial Bakelite grille with carved rays and a bronze sun.
      arc(front,0,44,46.7,71,46,gold);
      arc(front,0,45,46.85,67,43,ink);
      for(let k=-5;k<=5;k++) {
        const ray=panel(front,0,55,47,k*15);
        mark(ray,[[-3,0],[3,0],[1.5,32],[-1.5,32]],0,amber);
        strip(ray,0,21,.18,.9,21,walnut);
      }
      strip(front,0,50,47.31,66,10,walnut);
      for(const sign of both) {
        for(let i=0;i<3;i++) strip(front,sign*(34+3*i),57,47.54,1.6,24+11*i,gold);
        for(const y of [49,53]) strip(front,sign*20,y,47.58,23,1.4,gold);
      }
      disk(0,55,48,10,2,brass,14);
      gleam(front,0,55,49.16,9);
      inset(front,0,31,46.7,42,16,cream,gold);
      for(let i=-8;i<=8;i++) strip(front,i*2.1,33,47.45,.55,i%4?3:6,walnut);
      strip(front,-5,31,47.6,1.4,10,red);
      for (const i of both) {
        disk(i*31,31,47,8,4,ink);
        gleam(front,i*31,31,49.2,6);
        strip(front,i*31,34,49.6,1.4,4,walnut);
      }
      break;
    }
    case 'bathroom': {
      bench(teal);
      box(0,44,0,88,6,96,sky,1);
      for (const s of both) for (let i=0;i<3;i++) {
        const h = i===2 ? 8:11, x = s*20, y = i===2 ? 36 : 15.5+11*i;
        box(x,y,14,38,h,56,[linen,0xa0c5b2,sky][i],3);
        for(const xoff of [-10,10]) strip(front,x+xoff,y,42.2,2,h-3,cream);
        strip(front,x,y-1.2,42.4,33,.8,0x5f8c83);
      }
      for (let i=0;i<4;i++) {
        const h = [30,18,20,32][i], x = i*20-30;
        const color=[sky,linen,0xd89078,leaf][i];
        const ring=Array.from({length:8},(_,j)=>[8*Math.cos(j*Math.PI/4),-8*Math.sin(j*Math.PI/4)]);
        loft(ring,[[0,.86],[2,1],[h-6,1,1.21],[h-2,.57,.89,teal],[h-1,.71,1,teal],[h+3,.71,1,teal]],color,frame(x,47,25));
        const label=panel(front,x,47+h*.45,33.24);
        coin(label,0,0,0,4,5,cream,10);
        bloom(label,0,0,.2,3,teal);
        strip(label,3,5,.08,1.2,3,linen);
      }
      box(0,97,0,100.2,6.4,100.2,linen,2);
      for(let x=-40;x<=40;x+=10) diamond(front,x,91,50.27,4,2,cream);
      for(let x=-39;x<=40;x+=13) for(const z of [-39,39]) bloom(top,x,z,100.48,5,teal);
      break;
    }
    case 'bedroom': {
      feet(10);
      box(0,50,0,96,82,87,walnut,2);
      for (let i=0;i<3;i++) {
        const y = 23+26*i;
        box(0,y,43,92,24,5,cedar,1.5);
        box(0,y,45,82,18,3,0xaa6343,0.8);
        for(const sign of both) {
          coin(front,sign*23,y,46.66,6,6,walnut,10);
          disk(sign*23,y,48,4,3,gold,10);
          gleam(front,sign*23,y,49.7,4);
          grain(front,sign*26,y+6,46.66,23,amber);
          grain(front,sign*26,y-6,46.66,24,walnut);
          sprig(front,sign*5,y,46.74,sign*10,4,gold);
          sprig(front,sign*5,y,46.74,sign*9,-3,brass);
        }
        diamond(front,0,y,46.87,4,6,walnut);
        coin(front,0,y+1,47.08,1.5,1.5,ink,6);
        strip(front,0,y-1,47.3,1.4,3,ink);
      }
      box(0,94,0,100,12,100,cedar,2);
      for(const sign of both) {
        const s=side(sign);
        veneer(s,48,48.26,73,68);
        for(const k of both) sprig(s,0,48,49.1,16*k,21,amber);
        bloom(s,0,48,49.41,13,maple);
        for(const edge of [s,sign>0?front:around[2]]) strip(edge,0,91,50.2,95,1.2,maple);
      }
      inset(top,0,0,100.21,91,91,cedar,maple);
      for(let j=-3;j<=3;j++) grain(top,0,j*10,100.76,74,amber);
      break;
    }
    case 'children': {
      for (const i of both) for(const j of both) {
        disk(i*33,11,j*37,11,9,navy,12);
        disk(i*33,11,j*41,6,4,red,10);
      }
      box(0,51,0,96,75,90,0x327895,3);
      box(0,17,0,98,8,94,red,1.6);
      box(0,92,0,100,16,100,0xf4bc54,3);
      box(0,87,49,20,5,2,navy,1);
      for(const sign of both) {
        const s=side(sign);
        inset(s,0,52,48.21,74,50,navy,sky);
        for(let i=-3;i<=3;i++) {
          const x=i*9;
          diamond(s,x,65-3*Math.abs(i%3),48.74,2.4,4.5,cream);
          diamond(s,x,65-3*Math.abs(i%3),48.76,4.2,1.8,cream);
        }
        for(const i of [-1,0,1]) {
          const x=20*i;
          mark(s,[[x-12,32],[x+12,32],[x,52-i*2]],48.8+i*.1,teal);
          mark(s,[[x-4,45-i*2],[x+4,45-i*2],[x,52-i*2]],49.15,cream);
        }
        for(const j of both) {
          const stamp=panel(top,sign*24,21*j,100.23,(j+sign)*7);
          inset(stamp,0,0,0,31,30,j*sign===1?red:teal,linen);
          for(let k=0;k<5;k++) {
            const arm=panel(stamp,0,0,.5,k*72);
            mark(arm,[[-4,0],[4,0],[0,11]],0,cream);
          }
        }
      }
      strip(front,0,30,45.23,89,3,gold);
      for(let i=-5;i<=5;i++) strip(front,i*8,28,45.4,3,4,navy);
      // Painted wooden locomotive, with a coal wagon and a trail of steam.
      box(-26,51,46,22,17,3,amber,1);
      box(-26,61,46,25,5,4,cream);
      box(16,54,46,38,19,3,red,1.4);
      box(5,67,46,18,18,3,red,1);
      box(5,68,48,10,9,1,sky);
      box(5,76,46,23,4,4,navy,1);
      box(28,66,46,6,12,4,navy);
      box(28,72,46,11,4,4,navy);
      for (const [x,y,r] of [[26,78,2],[20,80,3],[14,81,2]]) disk(x,y,47,r,2,linen,7);
      for (const x of [-32,-20,5,26]) {
        disk(x,42,47,x===5 ? 11:6,4,navy,12);
        disk(x,42,49,3,2,gold,8);
      }
      break;
    }
    case 'laundry': {
      box(0,49,0,99,98,88,0xb4d4cb,4);
      box(0,95,0,100,10,99,linen,2);
      box(0,81,44,94,15,5,teal,1);
      box(-28,81,47,29,10,3,sky,0.8);
      box(-28,83,49,22,2,1,steel);
      disk(0,81,46,6,6,silver,12);
      for (let i=0;i<4;i++) disk(16+i*7,81,46,1.8,3,i===1 ? red:cream,8);
      const ring=Array.from({length:24},(_,i)=>[32*Math.cos(i*Math.PI/12),-32*Math.sin(i*Math.PI/12)]);
      loft(ring,[[43,1,1,steel],[46,.94,1,linen],[49,.86,1,steel],[49,.78,1,navy],[47,.73,1,navy]],navy,frame(0,40,0,90,'x'));
      for(const [x,y,r,c] of [[-8,34,9,teal],[5,30,8,sky],[10,44,5,steel],[-6,53,4,sky],[-13,49,2,sky]]) {
        coin(front,x,y,47.16,r,r,c,10);
        coin(front,x-.22*r,y+.35*r,47.32,r*.34,r*.19,linen,8);
      }
      for(const i of both) {
        const s=side(i);
        for(let j=-2;j<=2;j++) {
          const h=45+(2-Math.abs(j))*7;
          strip(s,j*13,46,49.67,9,h,0x91b3a9);
          strip(s,j*13+1,46,49.88,6,h-2,0xd8e9dc);
        }
        for(const k of [8,84]) strip(s,0,k,49.74,74,2,teal);
        strip(top,0,43*i,100.2,91,2,teal);
      }
      box(27,40,48,5,18,4,cream,1);
      box(0,6,44,85,3,1,steel);
      break;
    }
    case 'utility': {
      box(0,50,0,100,100,90,steel,2);
      for(const i of both) {
        box(i*23,50,45,45,93,4,navy,1);
        box(i*23,50,47,43,91,2,0x647c83,1);
        for(const h of [12,17,22,78,83,88]) {
          strip(front,i*23,h,48.29,27,2,navy);
          strip(front,i*23,h+1,48.47,27,1,silver);
        }
        box(i*9,50,49,4,21,2,ink,0.6);
        box(i*9,53,50,2,12,1,silver);
        box(i*27,64,48,19,7,1,navy);
        box(i*27,64,49,15,4,1,linen);
        disk(i*9,43,50,1.2,1,gold,8);
        const s=side(i);
        inset(s,0,50,50.18,77,89,steel,navy);
        for(const q of [-30,-25,-20,27,32]) strip(s,0,50+q,50.68,51,2,navy);
        diamond(s,0,52,50.72,21,21,gold);
        diamond(s,0,52,50.89,19,19,ink);
        diamond(s,0,52,51.06,17,17,gold);
        mark(s,[[-9,50],[0,50],[6,65]],51.23,ink);
        mark(s,[[-6,39],[9,54],[0,54]],51.25,ink);
        for(const j of both) strip(top,i*26,0,100.21+j*.16,j>0?3:12,85,j>0?steel:navy);
      }
      break;
    }
    case 'mudroom': {
      bench(cedar);
      for(let i=0;i<4;i++) {
        const x=i*20-30,h=i<2?59:41,c=i<2?teal:gold;
        const shape=Array.from({length:10},(_,j)=>[9*Math.cos(j*Math.PI/5),-16*Math.sin(j*Math.PI/5)]);
        loft(shape,[[10,.91,1,ink],[14,1],[16,1],[22,.92],[26,.61],[27,.3]],c,(a,b,d)=>[x+a,b,11+d*1.9]);
        loft(shape,[[18,.8],[32,.77],[h+10,1,.8,ink],[h+14,1.07,1,amber],[h+17,1.07,1,ink],[h+19,1,1,ink],
          [h+19,.77,.3,walnut],[h+14,.72,1,ink]],c,frame(x,0,0));
        const s=panel(front,x,h+3,15.29);
        diamond(s,0,0,.07,4.4,5,linen);
        diamond(s,0,0,.22,2.8,3.2,i<2?berry:teal);
        strip(front,x,14.8,41.67,7,1.4,cream);
      }
      break;
    }
    case 'basement-access': {
      for(let i=0;i<3;i++) {
        const y=[16,49,83][i];
        box(0,y,0,99.8,i===0 ? 31.9:33.9,90,[teal,cedar,berry][i],4);
        box(0,y+4,0,100,1.6,90.2,walnut,0.7);
        caseLatches(y+4);
        for(const sign of both) {
          box(sign*31,y,0,8,i?34:32,91,brass,1.4);
          const s=side(sign);
          for(const k of both) {
            strip(s,k*34,y,50.13,6,27,walnut);
            for(const j of both) coin(s,k*34,y+j*10,50.3,1.5,1.5,gold,7);
          }
          const sticker=panel(s,0,y,50.45,8-i*7);
          inset(sticker,0,0,0,32,18,[0x905334,teal,berry][i],cream);
          for(const k of [-1,0,1]) diamond(sticker,8*k,0,.52,3.2,4.4,maple);
          for(const k of both) diamond(front,sign*16,y+k*3,45.37,2.6,2.6,cream);
        }
      }
      break;
    }
    case 'basement': {
      // Curved stave profiles with iron rims and octagonal bolt heads.
      planks(103,8,maple,walnut,4);
      const barrel=Array.from({length:12},(_,i)=>[25*Math.cos(i*Math.PI/6),-25*Math.sin(i*Math.PI/6)]);
      for(const i of both) for(const j of both) {
        const x=25*i,z=25*j;
        loft(barrel,[[0,.79,.74],[5,.9,1,steel],[10,.92,.97],[27,.95],[45,.96,1,steel],
          [46,1,1,steel],[52,1,1,steel],[53,.96],[74,.95],[88,.92,1,steel],
          [94,.9,.76],[99,.83,1,walnut]],cedar,frame(x,0,z));
        for(const s of [i<0?side(-1):side(1),j<0?around[2]:front]) {
          const cx=(s===front||s===around[2])?x*j:-z*i;
          for(const y of [7,49,91]) {
            const d=y===49?50.28:48.22;
            coin(s,cx,y,d,1.8,1.8,silver,6);
          }
          const logo=panel(s,cx,29,48.98);
          coin(logo,0,0,0,11,11,walnut,12);
          coin(logo,0,0,.14,10,10,amber,12);
          for(const k of both) coin(logo,k*2,-1,.28,4.8,5.2,berry,8);
          sprig(logo,0,4,.42,5,2,pine);
        }
      }
      break;
    }
    case 'garage': {
      for (const i of both) for (const j of both) {
        disk(i*35,7,j*33,7,10,ink,10);
        box(i*35,12,j*33,8,12,13,steel,1);
        disk(i*35,7,j*39,3,2,silver,8);
      }
      box(0,55,0,98,82,90,berry,2);
      box(0,96,0,100,8,100,steel,2);
      box(0,56,45,91,72,1,ink);
      for(const i of both) {
        const s=side(i);
        inset(s,0,55,49.2,78,66,red,brass);
        for(let j=-3;j<=3;j++) {
          const stripe=panel(s,j*9,76,49.85,19);
          strip(stripe,0,0,0,5,14,ink);
        }
        for(const y of [37,44,51]) strip(s,0,y,49.94,55,3,berry);
        box(i*49,61,0,6,5,47,silver,1);
        strip(top,0,i*42,100.28,92,3,silver);
      }
      for(let i=-5;i<=5;i++) strip(top,i*8,0,100.23,3,74,navy);
      for(let i=0;i<5;i++) {
        const h = i?11:20, y = i ? 34+13*i:30;
        box(0,y,46,87,h,4,red,0.8);
        box(0,y+h/2-2,49,76,2,2,silver,0.6);
        strip(front,-34,y-2,48.25,9,3,cream);
      }
      break;
    }
    case 'study': {
      bench(walnut);
      box(0,50,0,89,5,96,cedar,1);
      box(0,50,48,85,1,1,gold);
      const jackets = [teal,berry,amber,pine,navy,brass,plum];
      for(let i=0;i<2;i++) {
        for(let j=0;j<6;j++) {
          const h = [35,32,28,34,29,36][(j+i*2)%6];
          book(-35+j*11,10+i*42.5+h/2,10,h,jackets[j+i]);
        }
        book(33,25+i*42.5,9,29,jackets[i],14);
      }
      break;
    }
    case 'attic': {
      // Brass-bound oak steamer trunk. The rosette is mirrored on each
      // end so it is still visible when the climb cloth covers the latch.
      box(0,50,0,100,100,90,0x6a4936,4);
      box(0,81,0,100.2,38.3,90.2,cedar,4);
      box(0,61,0,100,4,91,walnut);
      for(const sign of both) {
        box(sign*31,50,0,7,100,92,walnut,1);
        for(const y of [9,91]) {
          box(sign*43,y,0,14,15,93,brass,1.6);
          gleam(front,sign*44,y,46.75,2.5);
        }
        const s=side(sign);
        for(let h=0;h<4;h++) {
          const y=20+h*16;
          strip(s,0,y,50.2,81,15.4,h%2?0x885335:cedar);
          grain(s,h-2,y-3,50.38,71,walnut);
          grain(s,3-h,y+2,50.38,49,amber);
        }
        strip(s,0,61,50.58,82,4,walnut);
        for(const k of both) {
          strip(s,k*35,49,50.77,6,90,brass);
          for(const y of [14,54,68,84]) coin(s,k*35,y,50.92,1.5,1.5,gold,6);
        }
        inset(s,0,43,50.98,41,18,walnut,brass);
        for(const k of both) coin(s,k*15,43,51.5,3,3,gold,8);
        strip(s,0,40,51.66,31,4,amber);
        for(const k of both) strip(s,k*15,42,51.66,3,6,amber);
        for(const y of [21,78]) for(let j=-1;j<=1;j++) diamond(s,j*9,y,50.59,3.5,5,gold);
        strip(top,31*sign,0,100.31,8,89,walnut);
        for(const k of both) strip(top,31*sign+k*2.7,0,100.46,.65,88,amber);
        for(let i=0;i<5;i++) strip(front,31*sign,i*9+9,46.2,4,.74,amber);
      }
      for(const s of [front,around[2],top]) {
        const p=panel(s,0,s===top?0:80,s===top?100.42:45.35);
        diamond(p,0,0,0,21,14,walnut);
        diamond(p,0,0,.15,19,12,gold);
        diamond(p,0,0,.3,17,10,plum);
        bloom(p,0,0,.47,8,maple);
      }
      caseLatches(61);
      for(const sign of both) {
        const sticker=panel(front,17*sign,sign>0?35:23,45.2,sign*17);
        strip(sticker,0,0,0,16,19,cream);
        strip(sticker,0,1,.16,14,15,sign===1?teal:berry);
        mark(sticker,[[-6,-4],[1,6],[6,-4]],.34,cream);
        coin(sticker,-4,5,.34,1.6,1.6,gold,8);
      }
      break;
    }
    case 'greenhouse': {
      bench(pine);
      for(let i=0;i<3;i++) {
        const x=26*(i-1), h=[20,24,18][i], color=i===1?0xd19c43:0xcc6643;
        const shape=Array.from({length:10},(_,k)=>[11*Math.cos(k*Math.PI/5),-11*Math.sin(k*Math.PI/5)]);
        loft(shape,[[10,.7,.77],[13,.77],[h+6,.95,.82,cedar],[h+7,1.04,1.12],[h+11,1.04,1,amber],
          [h+12,.92,1,walnut]],color,frame(x,0,24));
        const motif = panel(front,x,h-1,33.6);
        diamond(motif,0,0,0,3.6,4.3,cream);
        diamond(motif,0,0,.16,2.1,2.6,teal);
        const stalk = panel(front,x,h+12,24,(i-1)*6);
        box(...stalk(0,18),1.6,37,1.6,pine,0,(i-1)*6);
        for(const sign of both) {
          leafBlade(x,h+13,24,11*sign,14,9,sign===1?leaf:sage);
          leafBlade(x,h+15,24,13*sign,22,-9,pine);
          leafBlade(x,h+28,24,12*sign,10,1,sign===1?sage:leaf);
        }
        const flower=panel(stalk,0,45,4);
        for(let k=0;k<8;k++) {
          const p=panel(flower,0,0,0,k*45);
          const a=p(-3,7,1),b=p(3,7,1),t=p(0,12,3),c=p(0,0,-5);
          const petal=[0xf7ead3,0xf2a54c,red][i];
          face([c,b,t],petal,1.24);
          face([a,c,t],petal,.9);
          face([c,a,t],petal,.7);
          face([b,c,t],petal,.7);
        }
        disk(...flower(0,0,-1),4.5,3,brass,9);
        coin(flower,0,0,.7,3.8,3.8,gold,9);
        for(let j=0;j<5;j++) diamond(flower,2*Math.cos(j*1.257),2*Math.sin(j*1.257),.9,.65,.7,cream);
      }
      break;
    }
    case 'backyard': {
      // Fresh-cut log ends, old bark, seams of luminous green moss and ivy.
      for(let i=0;i<3;i++) for(let j=0;j<3;j++) {
        const x=(j-1)*32, y=i*29+16, z=[41,44,46][(i+j)%3];
        disk(x,y,0,16,z*2,(i+j)%2?cedar:walnut,10);
        for(const s of [front,around[2]]) {
          const cx=s===front?x:-x;
          coin(s,cx,y,z+.16,13,13,maple,10);
          coin(s,cx-2,y+1,z+.34,10,10,amber,10);
          coin(s,cx-1,y+1,z+.52,8.4,8.2,maple,10);
          coin(s,cx-1,y+2,z+.7,5.3,5,amber,8);
          coin(s,cx,y+2,z+.88,3,2.8,cedar,7);
          const crack=panel(s,cx,y,z+1,29+i*47+j*116);
          mark(crack,[[2,0],[13,-1],[13,1]],0,walnut);
          mark(crack,[[6,0],[8,0],[10,4]],0,walnut);
        }
        if(j!==1) {
          for(const h of [-3,1,2]) grain(side(j-1),0,y+h,48,61,amber);
        }
      }
      box(0,94,0,100,12,100,pine,4);
      box(0,96,0,99,8.4,99,leaf,3);
      for(const s of around) {
        for(let i=-3;i<=3;i++) {
          const x=i*13, h=8+(i*i*7)%11;
          sprig(s,x,96,50.16,6,-h,sage);
          sprig(s,x+2,92,50.31,-5,-h+5,leaf);
        }
      }
      for(let j=-2;j<=2;j++) for(let i=-2;i<=2;i++) {
        const x=i*18+j,z=j*18-i;
        sprig(top,x,z,100.39,9,4,sage);
        sprig(top,x,z,100.39,-6,7,pine);
        if((i+j)%3===0) bloom(top,x,z-3,100.55,4,cream);
      }
      break;
    }
    case 'cache': {
      // A wax-edged cheese wedge, orchard apple and toasted grains.
      const wedge=[[40,0],[-24,-26],[-32,-15],[-36,0],[-32,15],[-24,26]];
      loft(wedge,[[0,.96,.84],[2,1,1,0xffcb52],[45,1,1.05,amber],[48,.96,1,0xffdb69]],gold,frame(-9,0,22));
      for(const [x,z,r] of [[-15,20,7],[-29,33,5],[7,22,4],[-27,10,3]]) {
        coin(top,x,-z,48.29,r,r,amber,9);
        coin(top,x-.2*r,-z+.13*r,48.5,r*.74,r*.74,brass,9);
      }
      for(const [x,y,r] of [[-21,15,6],[-7,35,4],[7,17,5],[-27,39,2],[-6,8,2]]) {
        const s=frame(x,y,22+.40625*(31-x),Math.atan(.40625)*180/Math.PI,'y');
        coin(s,0,0,.15,r,r,cream,9);
        coin(s,0,.12*r,.27,.95*r,.88*r,amber,9);
        coin(s,-.09*r,.28*r,.4,.78*r,.7*r,brass,8);
      }
      const ring=Array.from({length:14},(_,i)=>[32*Math.cos(i*Math.PI/7),-32*Math.sin(i*Math.PI/7)]);
      loft(ring,[[1,.39,.6],[8,.68,.83],[24,.9],[47,1.04,1.23],[62,.98,1.15],[74,.72,1.08],[78,.47,.77],[74,.2,.68,berry]],red,frame(15,0,-16));
      round(16,84,-16,2.5,24,2.5,walnut,7,.8,-12,'z');
      leafBlade(16,87,-16,-29,8,4,leaf);
      leafBlade(16,87,-16,21,11,5,pine);
      const shine=frame(12,49,17.24,-7,'x');
      coin(shine,0,5,.62,4,6,0xffb173,8);
      coin(shine,5,12,.2,2,2,cream,7);
      for(let i=0;i<5;i++) {
        const seed=frame(34+i%2*9,7,16+i*6,-38);
        loft([[4,0],[0,-5],[-4,0],[0,5]],[[-6,.2],[0,1],[6,.28]],i%2?maple:linen,seed);
      }
      break;
    }
    case 'nest': {
      // Three loops of wicker bend alternately around the posts. Gaps
      // between the strips expose a dark underlay, never the floor.
      round(0,23,0,38,46,38,walnut,20,1.1);
      round(0,46,0,41,14,41,berry,20);
      const point=(i,r,y)=>[Math.sin(i*Math.PI/10)*r,y,Math.cos(i*Math.PI/10)*r];
      for(let i=0;i<20;i++) {
        const a=point(i,42,28);
        box(...a,5,55,6,cedar,0,i*18,'y');
        for(let row=0;row<4;row++) {
          const r=(i+row)%2===0?41:48, q=89-r;
          const y=3+row*13;
          const color=[amber,maple,amber,0xdf9858][(i+row)%4];
          face([point(i,r,y),point(i+1,q,y),point(i+1,q,y+11.7),point(i,r,y+11.7)],color);
        }
      }
      // The covering braid is a hollow, bevelled ring.
      for(let i=0;i<20;i++) {
        const c=i%2?maple:amber;
        for(const [r,h,u,k] of [[44,49,48,53],[48,53,46,58],[46,58,40,59],[40,59,37,52]]) {
          const a=point(i,r,h), b=point(i+1,r,h), g=point(i+1,u,k), d=point(i,u,k);
          face([a,b,g,d],c);
        }
      }
      box(0,69,-18,53,42,33,teal,8,-9,'x');
      const pillow=frame(0,69,-18,-9,'x');
      diamond(pillow,0,2,16.7,12,10,sky);
      bloom(pillow,0,2,16.88,8.2,cream);
      for(let j=-1;j<=1;j++) {
        leafBlade(23,47,-13,10+j*10,41+j*8,6,j?leaf:sage);
      }
      // Draped blanket, contrast stitching and a little repair patch.
      const quilt=frame(0,0,0,-13,'y');
      box(...quilt(0,42,43),27,40,12,berry,2,-13,'y');
      box(...quilt(0,59,28),27,6,35,berry,2,-13,'y');
      for(const sign of both) strip(quilt,sign*10,42,49.22,1.4,35,maple);
      diamond(quilt,0,44,49.19,7,8,cream);
      bloom(quilt,0,44,49.36,5.7,berry);
      for(let j=-3;j<=3;j++) strip(quilt,j*3,28,49.19,1.4,5,gold);
      break;
    }
    case 'shelf': {
      box(0,89,0,100,22,100,cedar,3);
      for(const s of around) {
        for(const y of [82,96]) strip(s,0,y,50.2,94,2.2,maple);
        for(let i=-4;i<=4;i++) diamond(s,i*10,89,50.2,3,4,gold);
        grain(s,21,93,50.2,32,amber);
      }
      for(const i of both) {
        box(i*35,42,-41,10,84,18,walnut);
        box(i*35,72,0,14,12,94,amber);
        box(i*35,40,0,10,85,9,cedar,0,48,'x');
        coin(front,i*35,9,-31.79,2.6,2.6,gold,8);
        coin(front,i*35,43,-31.79,2.6,2.6,gold,8);
        strip(top,i*43,0,100.25,1,90,maple);
      }
      for(let i=-2;i<=2;i++) {
        grain(top,0,i*17,100.2,72,walnut);
        grain(top,i*7,i*17+2,100.2,41,amber);
      }
      break;
    }
    case 'books': {
      for(let i=0;i<4;i++) {
        const y=12.5+25*i,angle=[-3,9,-6,0][i],color=[teal,plum,navy,berry][i];
        const shift = frame(0,y,0,angle,'y');
        const block = (x,y,z,w,h,d,c) => box(...shift(x,y,z),w,h,d,c,0,angle,'y');
        block(0,0,0,90,20,76,linen);
        for(const sign of both) {
          block(0,sign*10.5,0,96,4,84,color);
          for(const s of sign>0?[side(1),around[2]]:[side(-1)]) {
            const page=(u,v,d)=>shift(...s(u,v,d));
            const depth=(s===around[2]?38:45)+.14;
            for(let q=-3;q<=3;q++) strip(page,0,q*2.3,depth,76,.36,q%3?maple:amber);
          }
        }
        // Rounded leather spine from a single extrusion, with gilded bands.
        const shape=[[-9,32],[-12,39],[-8,43],[0,45],[8,43],[12,39],[9,32]];
        loft(shape,[[-48,1],[48,1]],color,(u,v,w)=>shift(v,-u,w));
        for(const sign of both) {
          for(const x of [32,38]) {
            const a=sign*x;
            const rim=[[a-1.2,-8],[a+1.2,-8],[a+1.2,0],[a-1.2,0]];
            for(const k of [-1,1]) {
              const z=k<0?45.2:43.2;
              face(rim.map(([u,v])=>shift(u,v+k*4+4,z-v*k*.25)),gold);
            }
          }
          diamond(shift,sign*25,0,45.2,3,4,gold);
        }
        strip(shift,0,0,45.22,38,12,walnut);
        strip(shift,0,0,45.37,36,10,brass);
        strip(shift,0,0,45.52,35,8,plum);
        for(const k of both) strip(shift,0,k*1.6,45.67,k>0?24:15,1.2,cream);
      }
      inset(top,0,0,100.17,86,70,berry,gold);
      for(const sign of both) {
        for(const j of both) bloom(top,sign*33,j*25,100.72,5,gold);
      }
      diamond(top,0,0,100.73,28,25,gold);
      diamond(top,0,0,100.87,25,22,plum);
      bloom(top,0,0,101,17,maple);
      break;
    }
    case 'crate': {
      planks(95,10,maple,walnut);
      box(0,45,0,90,90,89,walnut);
      for(const s of around) {
        for(let i=0;i<5;i++) {
          const y=9+18*i;
          strip(s,0,y,45.19,92,16,i%2?amber:cedar);
          grain(s,i%2?-17:13,y+4,45.34,46,walnut);
          grain(s,i%2?19:-25,y-2,45.34,23,maple);
        }
        for(const j of both) for(const y of [8,82]) coin(s,44*j,y,50.18,2,2,steel,8);
      }
      for(const sign of both) {
        for (const j of both) box(44*j,45,44*sign,12,90,12,maple);
        box(0,45,47*sign,101,10,6,maple,0,45*sign);
        const s=side(sign);
        inset(s,0,45,45.6,50,39,linen,pine);
        for(const k of both) coin(s,6*k,42,46.14,10,11,berry);
        strip(s,0,54,46.37,2.7,8,walnut);
        sprig(s,0,55,46.55,11,4,pine);
        coin(s,-8,47,46.3,3,2,cream,7);
      }
      break;
    }
    case 'ladder': {
      for(const sign of both) box(sign*43,50,0,12,100,48,cedar,3);
      for(let i=0;i<7;i++) {
        const y=8+i*14;
        box(0,y,23,100,5,39,amber);
        grain(front,0,y,42.65,67,cedar);
        strip(front,0,y+1.6,42.65,100,.72,maple);
        for (const sign of both) {
          box(sign*43,y,12,12,8,70,brass);
          for(let j=-1;j<=1;j++) {
            const twine=panel(front,sign*43+j*4,y,47.25,sign*13);
            strip(twine,0,0,0,3.3,8,cream);
            strip(twine,1,0,.17,.7,7.6,amber);
          }
          diamond(front,sign*43,y,47.6,2.8,2.2,brass);
        }
      }
      break;
    }
  }
  // Normalize after assembly. The artist's hardware, bevels and bindings
  // remain inside the collision envelope, including at nonuniform scales.
  const min = [Infinity, Infinity, Infinity], max = [-Infinity,-Infinity,-Infinity];
  for (let i=0; i<vertices.length; i++) {
    min[i%3] = Math.min(vertices[i],min[i%3]);
    max[i%3] = Math.max(vertices[i],max[i%3]);
  }
  const span = max.map((m,i) => m-min[i]);
  // Reject accidentally oversized marks before normalization masks them.
  if (!span.every(size => size > .62 && size < 1.25)) throw new Error(id + ': invalid authored envelope ' + span);
  for (let i=0; i<vertices.length; i+=3) {
    for (let j=0;j<3;j++) {
      vertices[i+j] = (vertices[i+j]-min[j])/span[j] - (j===1?0:0.5);
      normals[i+j] *= span[j];
    }
    const length = Math.hypot(normals[i],normals[i+1],normals[i+2]);
    for(let j=0;j<3;j++) normals[i+j] /= length;
  }
  if (vertices.length/3 > 65535) throw new Error(id + ': index overflow');
  return {
    positions: new Float32Array(vertices), normals: new Float32Array(normals),
    colors: new Float32Array(colors), indices: new Uint16Array(indices),
  };
}

const aliases = new Map([
  ['master','bedroom'], ['nursery','children'], ['garden','backyard'],
  ['loft','attic'], ['green-house','greenhouse'],
]);
const byRuntime = new WeakMap();

// The bundled build exposes BoxGeometry instead of the complete Three.js SDK.
// Its two base classes let us share indexed buffers with that exact revision.
function runtimeFor(I) {
  if (byRuntime.has(I)) return byRuntime.get(I);
  // Each mesh has this same unit envelope, so reuse its bounds instead
  // of scanning many thousands of points for every unlock.
  const sample = new I.BoxGeometry(1,1,1);
  sample.translate(0,0.5,0);
  sample.computeBoundingBox();
  sample.computeBoundingSphere();
  const runtime = {
    Geometry: I.BufferGeometry ?? Object.getPrototypeOf(sample.constructor.prototype).constructor,
    Attribute: I.BufferAttribute ?? Object.getPrototypeOf(sample.attributes.position.constructor.prototype).constructor,
    material: new I.MeshStandardMaterial({ vertexColors: true, roughness: 0.84, metalness: 0.015 }),
    geometries: new Map(),
    box: sample.boundingBox, sphere: sample.boundingSphere,
  };
  sample.dispose();
  byRuntime.set(I,runtime);
  return runtime;
}

function geometryFor({ Geometry, Attribute, geometries, box, sphere }, id) {
  if (!geometries.has(id)) {
    const data = buildGiantGeometry(id);
    const geometry = new Geometry();
    geometry.setAttribute('position',new Attribute(data.positions,3));
    // Pack once per shared mesh. Normalized WebGL attributes keep all of
    // the gradients while using half the bandwidth for color and normals.
    const normals = Int16Array.from(data.normals, value => Math.round(value*32767));
    const colors = Uint16Array.from(data.colors, value => Math.round(value*65535));
    geometry.setAttribute('normal',new Attribute(normals,3,true));
    geometry.setAttribute('color',new Attribute(colors,3,true));
    geometry.setIndex(new Attribute(data.indices,1));
    geometry.boundingBox = box.clone();
    geometry.boundingSphere = sphere.clone();
    geometries.set(id,geometry);
  }
  return geometries.get(id);
}

// Optional menu warm-up. One asset per idle slot, with no extra meshes or
// timers during gameplay. Demand loads still work if idle time never arrives.
export function warmGiantModels(I) {
  if (!globalThis.requestIdleCallback) return;
  const runtime = runtimeFor(I);
  const pending = Object.keys(giantDesigns).filter(key => !runtime.geometries.has(key));
  function next(deadline) {
    while (pending.length && runtime.geometries.has(pending[0])) pending.shift();
    if (pending.length && deadline.timeRemaining() > 5) geometryFor(runtime,pending.shift());
    if (pending.length) globalThis.requestIdleCallback(next);
  }
  if (pending.length) globalThis.requestIdleCallback(next);
}

export function giantModel(I, name, width=1, height=1, depth=1) {
  const id = Object.hasOwn(giantDesigns, name) ? name : aliases.get(name) ?? 'crate';
  const runtime = runtimeFor(I);
  const mesh = new I.Mesh(geometryFor(runtime,id),runtime.material);
  mesh.name = 'giant-' + id;
  mesh.userData.giantDesign = id;
  mesh.scale.set(width,height,depth);
  mesh.receiveShadow = true;
  return mesh;
}
