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
      const ao = shade * (0.78 + 0.22 * Math.min(1, Math.max(0, p[1]/80)));
      colors.push(Math.min(1, ao*r), Math.min(1, ao*g), Math.min(1, ao*blue));
    }
    for (let i = 2; i < points.length; i++) indices.push(start, start+i-1, start+i);
  }
  // Profiles are [y, radial scale, optional shade of band above]. Rings wind
  // counter-clockwise when viewed from above. No coincident pole vertices.
  function loft(ring, profile, color, transform) {
    let prev;
    for (let row = 0; row < profile.length; row++) {
      const [y, scale] = profile[row];
      const next = ring.map(([x, z]) => transform(x*scale, y, z*scale));
      if (!prev) face(next.slice().reverse(), color, 0.64);
      else for (let i = 0; i < next.length; i++) {
        const j = (i + 1) % next.length;
        face([prev[i], prev[j], next[j], next[i]], color, profile[row-1][2]);
      }
      prev = next;
    }
    face(prev, color, 1.06);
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
  function bead(x,y,z,rx,h,rz,color,n=8,angle=0) {
    const ring = Array.from({length:n}, (_,i) => [rx*Math.cos(i*2*Math.PI/n), -rz*Math.sin(i*2*Math.PI/n)]);
    loft(ring, [[-h/2,0.42,0.7],[-h*0.19,0.96],[h*0.12,1],[h*0.41,0.66],[h/2,0.38]], color, frame(x,y,z,angle));
  }
  function planks(y, h, wood, seam, rows=5) {
    box(0,y,0,99,h-1,99,seam,1);
    for(let i=0;i<rows;i++) box(0,y,(i+0.5)*100/rows-50,100,h,100/rows-0.36,wood,0.66);
  }
  function feet(h=10, color=walnut) {
    for (const i of both) for (const j of both) {
      round(i*39,h/2,j*39,5,h,5,color,8,1.25);
      round(i*39,h*0.82,j*39,6.6,h*0.2,6.6,brass,8);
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
    }
    box(0,47,-43,86,86,6,walnut);
    box(0,7,0,90,6,94,color,1);
    planks(95,10,maple,walnut);
  }
  function book(x,y,w,h,color,angle=0) {
    const transform = frame(x,y,34,angle);
    const stamp = (v,q,c,d=12) => box(...transform(0,v,0),w,q,d,c,0,angle);
    stamp(0,h,color);
    for (const i of both) stamp((h/2-3)*i,1.4,gold,12.6);
    stamp(3,5,linen,12.5);
  }
  function caseLatches(y) {
    for (const i of both) {
      box(i*31,y,46,9,18,4,brass,1);
      box(i*31,y+3,48,7,10,3,gold,1);
      disk(i*31,y-3,49,1.4,1,ink,8);
    }
    pull(0,y-10,46,22);
  }
  switch (id) {
    case 'living': {
      feet(15);
      box(0,39,0,96,54,96,plum,7);
      box(0,43,0,96.5,39,96.5,berry,6);
      box(0,20,0,97,3,97,amber,1);
      box(0,78.92,0,99.8,41.84,99.8,berry,8);
      box(0,77,0,100,2,100,gold,6);
      for (const i of [-32,0,32]) for (const j of [-32,0,32]) {
        round(i,99.85,j,4,0.2,4,plum,10);
        round(i,99.9,j,2,0.3,2,red,8);
      }
      for (const sign of both) for (let i=-36;i<=36;i+=12) {
        disk(i,32,sign*48.3,1.6,1,gold,6);
        box(i,50,sign*48.3,7,7,0.6,plum,0,45);
      }
      break;
    }
    case 'kitchen': {
      box(0,5,0,86,10,84,walnut);
      box(0,48,0,95,80,89,teal,2);
      for (const i of both) {
        box(i*23,39,45,44,57,4,sky,1.4);
        box(i*23,39,47,35,46,1,teal);
        for (let j=-2;j<=2;j++) box(i*23+j*6.6,39,47.6,6,44,1,0x74aaa0);
        disk(i*8,60,49,2.8,2,gold,8);
        box(i*23,77,45,44,16,4,sky,1);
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
      for (let i=0;i<6;i++) {
        const x = (i%3-1)*26, y = i<3 ? 10 : 51.5, h = [32,36,26,31,27,35][i];
        round(x,y+h/2-2,29,11,h-4,11,jam[i],10,0.92);
        round(x,y+h-3.5,29,10,3,10,walnut,10,0.78);
        round(x,y+h-1,29,10,3,10,gold,10);
        round(x,y+h*0.44,29,11.4,11,11.4,linen,10);
        box(x,y+h*0.44,40,6,6,1,jam[i],0,45);
        box(x-4,y+h-8,38,1.4,5,2,cream);
      }
      break;
    }
    case 'dining': {
      feet(16);
      box(0,52,0,94,76,88,walnut,3);
      for (const i of both) {
        box(i*26,51,44,36,63,4,cedar,2);
        box(i*26,51,46,28,53,2,walnut,2);
        disk(i*20,53,48,3,3,brass,8);
      }
      box(0,92.8,0,99.6,13.6,99.6,cedar,2);
      box(0,99,0,32,2,100,berry);
      for (const sign of both) {
        box(0,75,sign*49,32,48,2,berry);
        for (const i of both) {
          box(i*13,99.6,0,1.2,1,100,gold);
          box(i*13,75,sign*49.8,1.2,47,0.5,gold);
        }
        box(0,67,sign*49.8,14,14,0.5,gold,0,45);
        box(0,67,sign*49.95,9,9,0.4,plum,0,45);
        for(let x=-14;x<=14;x+=4) box(x,48,sign*49,2,7,2,gold);
      }
      break;
    }
    case 'hallway': {
      feet(10);
      box(0,54,0,100,92,88,walnut,6);
      box(0,54,41,93,84,8,amber,4);
      box(0,54,45,86,76,3,walnut,2);
      box(0,66,46,75,42,1,ink);
      for (let y=49;y<=85;y+=6) box(0,y,47,74,3.3,2,cedar,0.7);
      for (const x of [-32,-27,27,32]) box(x,67,48,2.5,40,1,gold);
      box(0,31,47,41,12,2,cream);
      for(let i=-8;i<=8;i++) box(i*2.2,34,48,0.48,i%4?3:6,1,walnut);
      box(-5,30,48,1,9,1,red);
      for (const i of both) {
        disk(i*31,31,47,8,4,ink);
        disk(i*31,31,49,5,2,gold);
        box(i*31,34,50,1.4,4,0.4,walnut);
      }
      break;
    }
    case 'bathroom': {
      bench(teal);
      box(0,44,0,88,6,96,sky,1);
      for (const s of both) for (let i=0;i<3;i++) {
        const h = i===2 ? 8:11, x = s*20, y = i===2 ? 36 : 15.5+11*i;
        box(x,y,14,38,h,56,[linen,0xa0c5b2,sky][i],3);
        box(x+5*s,y,42,3,h-3,1.3,cream);
      }
      for (let i=0;i<4;i++) {
        const h = [30,18,20,32][i], x = i*20-30;
        round(x,47+h/2,25,8,h,8,[sky,linen,0xd89078,leaf][i],10);
        round(x,47+h,25,6,6,6,teal,10);
        disk(x,47+h*0.45,33,4,1.2,cream,8);
      }
      box(0,97,0,100.2,6.4,100.2,linen,2);
      for (let x=-45;x<=45;x+=10) box(x,90,48,6,6,1,teal,0,45);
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
          disk(sign*23,y,46,6,2,walnut,10);
          disk(sign*23,y,48,4,3,gold,10);
          disk(sign*23,y,49,2.7,1,brass,8);
        }
        box(0,y,47,4,4,1,walnut,0,45);
      }
      box(0,94,0,100,12,100,cedar,2);
      box(0,91,0,99.5,1,99.5,maple);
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
      for (const [r,z,c] of [[32,44,steel],[30,45,linen],[26,46,steel],[23,47,navy]]) disk(0,40,z,r,4,c,24);
      for (const [x,y,r,c] of [[-8,34,9,teal],[5,30,8,sky],[10,44,5,steel],[-6,53,4,sky],[-13,49,2,sky]]) disk(x,y,49,r,1,c,10);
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
          box(i*23,h,48,27,2,1,navy);
          box(i*23,h+1,49,27,1,1,silver);
        }
        box(i*9,50,49,4,21,2,ink,0.6);
        box(i*9,53,50,2,12,1,silver);
        box(i*27,64,48,19,7,1,navy);
        box(i*27,64,49,15,4,1,linen);
        disk(i*9,43,50,1.2,1,gold,8);
      }
      break;
    }
    case 'mudroom': {
      bench(cedar);
      for(let i=0;i<4;i++) {
        const x = i*20-30, h = i<2?60:40, c = i<2?teal:gold;
        box(x,14,12,18,8,59,ink,2);
        box(x,23,12,17,14,58,c,3);
        round(x,19+h/2,0,8,h,14,c,10,1.16);
        round(x,19+h,0,9.2,7,16,ink,10);
        round(x,19+h,0,9.5,3,16.5,amber,10);
        box(x,10+h,15,5,5,2,linen,0,45);
      }
      break;
    }
    case 'basement-access': {
      for(let i=0;i<3;i++) {
        const y=[16,49,83][i];
        box(0,y,0,99.8,i===0 ? 31.9:33.9,90,[teal,cedar,berry][i],4);
        box(0,y+4,0,100,1.6,90.2,walnut,0.7);
        caseLatches(y+4);
        for(const sign of both) box(sign*31,y,0,8,i?34:32,91,brass,1.4);
      }
      break;
    }
    case 'basement': {
      // Four coopered oak casks support a continuous plank shelf.
      planks(103,8,maple,walnut,4);
      for(const i of both) for(const j of both) {
        const x=25*i,z=25*j;
        round(x,25,z,22,50,22,cedar,12,1.1);
        round(x,74,z,24.2,48,24.2,amber,12,0.91);
        for (const y of [7,48,92]) round(x,y,z,y===48?25:23.2,6,y===48?25:23.2,steel,12);
        round(x,98,z,21,3,21,walnut,12);
        if (j===1) for(const y of [7,48,92]) disk(x,y,y===48?49:48,1.6,2,silver,6);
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
      for(let i=0;i<5;i++) {
        const h = i?11:20, y = i ? 34+13*i:30;
        box(0,y,46,87,h,4,red,0.8);
        box(0,y+h/2-2,49,76,2,2,silver,0.6);
        box(-34,y-2,48,9,3,1,cream);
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
      box(0,50,0,100,100,90,0x6a4936,4);
      box(0,81,0,100.2,38.3,90.2,cedar,4);
      box(0,61,0,100,4,91,walnut);
      for(const sign of both) {
        box(sign*31,50,0,7,100,92,walnut,1);
        for(const y of [9,91]) {
          box(sign*43,y,0,14,15,93,brass,2);
          disk(sign*44,y,47,2,1,gold,8);
        }
      }
      caseLatches(61);
      box(-8,25,45,19,12,1,0xd4b497,0,-16);
      disk(-9,25,46,4,1,teal,10);
      box(11,35,45,11,14,1,berry,0,22);
      box(11,35,46,6,6,1,cream,0,22);
      break;
    }
    case 'greenhouse': {
      bench(pine);
      for (let i=0;i<3;i++) {
        const x=26*(i-1), h=[22,27,20][i];
        round(x,10+h/2,19,8,h,8,0xb25337,10,1.37);
        round(x,h+10,19,12,5,12,0xe78453,10);
        round(x,h+12.5,19,10,1,10,walnut,10);
        round(x,h+26,19,1,27,1,pine,6);
        for (const sign of both) {
          bead(x+sign*5,h+25+sign*4,20,4,16,5,sign===1?leaf:sage,6,-sign*43);
        }
        bead(x,h+42,19,5,18,6,pine,6,12);
        if (i!==1) {
          round(x,h+41,24,1,16,1,pine,6);
          for(let k=0;k<5;k++) disk(x+5*Math.cos(k*1.257),h+51+5*Math.sin(k*1.257),25,4,3,i?red:cream,8);
          disk(x,h+51,27,4,3,gold,8);
        }
      }
      break;
    }
    case 'backyard': {
      for(let i=0;i<3;i++) for(let j=0;j<3;j++) {
        const x=(j-1)*32,y=i*29+16,z=[41,44,46][(i+j)%3];
        disk(x,y,0,16,z*2,(i+j)%2 ? cedar:walnut,10);
        for(const sign of both) {
          disk(x,y,sign*z,13,1.4,maple,10);
          disk(x-2,y+1,sign*(z+0.6),8,1,amber,10);
          disk(x-2,y+2,sign*(z+1),5,1,cedar,10);
        }
      }
      box(0,94,0,100,12,100,pine,4);
      box(0,96,0,99,8.4,99,leaf,3);
      for(let x=-38;x<=40;x+=15) bead(x,88,45,7,13+(x%9),5,leaf,7);
      break;
    }
    case 'cache': {
      // Smoked Gouda, seeds and a miniature red apple.
      const wedge = [[40,0],[-24,-26],[-32,-15],[-36,0],[-32,15],[-24,26]];
      const place = frame(-9,0,22);
      loft(wedge, [[0,1],[48,1]],gold,place);
      loft(wedge, [[2,1.01],[46,1.01]],0xffcb52,place);
      for (const [x,z,r] of [[-15,20,7],[-29,33,5],[7,22,4],[-27,10,3]]) {
        round(x,48,z,r,1,r,amber,9);
        round(x,48.5,z,r*0.75,1,r*0.75,brass,9);
      }
      for (const [x,y,r] of [[-21,15,6],[-7,35,4],[7,17,5]]) {
        const o = frame(x,y,22+0.40625*(31-x),22,'y');
        loft(Array.from({length:9},(_,i)=>[r*Math.cos(i*0.698),-r*Math.sin(i*0.698)]),
          [[-1,1],[2,1]],amber,(u,v,w)=>o(u,-w,v));
      }
      bead(15,40,-16,33,80,32,red,12);
      round(16,84,-16,2.5,24,2.5,walnut,7,0.8,-12,'z');
      bead(3,88,-17,7,29,9,leaf,8,58);
      for(let i=0;i<5;i++) bead(34+i%2*9,7,16+i*6,4,11,5,i%2 ? maple:linen,6,-38);
      break;
    }
    case 'nest': {
      // A low spiral rim, cozy cloth and a pillow with a stitched patch.
      round(0,11,0,38,22,38,cedar,18,1.1);
      round(0,24,0,41,13,41,berry,18);
      for(let i=0;i<18;i++) {
        const a = i*20;
        const x = 41*Math.sin(a*Math.PI/180),z=41*Math.cos(a*Math.PI/180);
        for(let row=0;row<3;row++) {
          const h = 13+row*18+Math.cos(a*Math.PI/90+row*Math.PI)*3;
          box(x,h,z,17,17,10,[amber,maple,amber,cedar][(i+row)%4],0,a,'y');
        }
      }
      box(0,58,-18,53,45,33,teal,10,-9,'x');
      box(0,77,-7,12,12,5,cream,1,45);
      for(let i=-2;i<=2;i++) box(i*7,47,-1,2,6,2,sky);
      for(let j=-1;j<=1;j++) bead(28+j*5,72,-6+j*8,5,35+j*8,6,j ? leaf:sage,6,-22+j*18);
      break;
    }
    case 'shelf': {
      box(0,89,0,100,22,100,cedar,3);
      box(0,83,49,98,4,2,maple);
      for(const i of both) {
        box(i*35,42,-41,10,84,18,walnut,2);
        box(i*35,72,0,14,12,94,amber,2);
        box(i*35,40,0,10,85,9,cedar,1,48,'x');
        disk(i*35,9,-32,2.6,1,gold,8);
        disk(i*35,43,-32,2.6,1,gold,8);
      }
      break;
    }
    case 'books': {
      for (let i=0; i<4; i++) {
        const y=12.5+25*i,angle=[-3,9,-6,0][i],color=[teal,plum,navy,red][i];
        const shift = frame(0,y,0,angle,'y');
        const block = (x,y,z,w,h,d,c,r=0) => box(...shift(x,y,z),w,h,d,c,r,angle,'y');
        block(0,0,0,90,20,76,linen);
        for(const sign of both) block(0,sign*10.5,0,96,4,84,color,1);
        block(0,0,37,96,24,11,color,3);
        for(const x of [-38,-33,33,38]) block(x,0,42,2,18,2,gold);
        block(0,0,42,38,10,2,walnut);
        block(0,0,43,26,2,1,cream);
      }
      break;
    }
    case 'crate': {
      planks(95,10,maple,walnut);
      box(0,45,0,90,90,89,walnut);
      for (const sign of both) {
        for (let i=0;i<5;i++) {
          box(0,9+18*i,44*sign,92,16,4,i%2?amber:cedar);
          box(44*sign,9+18*i,0,4,16,92,i%2?amber:cedar);
        }
        for (const j of both) {
          box(44*j,45,44*sign,12,90,12,maple);
          for (const y of [8,82]) disk(44*j,y,50*sign,2,1,steel,8);
        }
        box(0,45,47*sign,101,10,6,maple,0,45*sign);
      }
      break;
    }
    case 'ladder': {
      for (const sign of both) box(sign*43,50,0,12,100,48,cedar,3);
      for(let i=0;i<7;i++) {
        const y = 8+i*14;
        box(0,y,23,100,5,39,amber,1);
        for (const sign of both) for(const j of both) {
          box(sign*43+j*3,y,12,3,8,70,cream,0,sign*13);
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
    geometry.setAttribute('normal',new Attribute(data.normals,3));
    geometry.setAttribute('color',new Attribute(data.colors,3));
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
