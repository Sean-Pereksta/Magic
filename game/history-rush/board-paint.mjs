// Orthographic model space is x/east, y/towards the player, z/up. All
// scenery shares the terrain camera, including its light and ground shadows.
export const WIDTH = 1000;
export const HEIGHT = 650;
export const project3 = (x, y, z = 0) => ({
  x: 500 + .917 * (x - 500) + .105 * (y - 325),
  y: 333 - .043 * (x - 500) + .799 * (y - 325) - .925 * z,
});

export function random(seed) {
  let bits = 2166136261;
  for (const c of String(seed)) bits = Math.imul(bits ^ c.charCodeAt(0), 16777619);
  return () => {
    bits = (Math.imul(bits, 1664525) + 1013904223) >>> 0;
    return bits / 4294967296;
  };
}

const rgbCache = new Map();
function rgb(hex) {
  if (!rgbCache.has(hex)) {
    const raw = hex.replace('#', '');
    const full = raw.length === 3 ? raw.split('').map(c => c + c).join('') : raw;
    const n = parseInt(full, 16);
    rgbCache.set(hex, [n >> 16 & 255, n >> 8 & 255, n & 255]);
  }
  return rgbCache.get(hex);
}
export function mix(a, b, t) {
  const left = rgb(a), right = rgb(b);
  return '#' + left.map((n, i) => Math.round(n + (right[i] - n) * t).toString(16).padStart(2, '0')).join('');
}
export function shade(color, light) {
  return light >= 0 ? mix(color, '#fff3d2', Math.min(.82, light)) : mix(color, '#152a2e', Math.min(.85, -light));
}
export function path(ctx, points, close = true) {
  ctx.beginPath();
  ctx.moveTo(points[0].x, points[0].y);
  for (let i = 1; i < points.length; i++) ctx.lineTo(points[i].x, points[i].y);
  if (close) ctx.closePath();
}
export function paint(ctx, points, fill, stroke, width = 1) {
  path(ctx, points);
  if (fill) { ctx.fillStyle = fill; ctx.fill(); }
  if (stroke) { ctx.strokeStyle = stroke; ctx.lineWidth = width; ctx.stroke(); }
}
export function line(ctx, points, color, width = 1) {
  path(ctx, points, false);
  ctx.lineWidth = width; ctx.strokeStyle = color; ctx.stroke();
}
export function oval(ctx, x, y, rx, ry, fill, angle = 0) {
  ctx.beginPath();
  ctx.ellipse(x, y, rx, ry, angle, 0, Math.PI * 2);
  ctx.fillStyle = fill; ctx.fill();
}

/** A small indexed-face painter. Back faces disappear in camera space.
 * Sorting takes camera depth into account, including each face's altitude.
 * Individual buildings may rotate about their footprint in world space. */
export function miniature(cx, cy, base, size, rotation = 0) {
  const faces = [], shadows = [], cast = [];
  let hull;
  const cs = Math.cos(rotation), sn = Math.sin(rotation);
  function vertex([x, y, z]) {
    const wx = cx + size * (x * cs - y * sn), wy = cy + size * (x * sn + y * cs), wz = base + size * z;
    return { wx, wy, wz, ...project3(wx, wy, wz) };
  }
  function face(vectors, color, glow = 0) {
    const vertices = vectors.map(vertex);
    const [a, b, c] = vertices;
    if ((b.x-a.x)*(c.y-a.y)-(b.y-a.y)*(c.x-a.x) < .005) return;
    for(const v of vertices) {
      const rise=v.wz-base;
      cast.push(project3(v.wx+rise*.49,v.wy+rise*.42,base+.13));
    }
    const lx = b.wx-a.wx, ly = b.wy-a.wy, lz = b.wz-a.wz;
    const rx = c.wx-a.wx, ry = c.wy-a.wy, rz = c.wz-a.wz;
    const nx = ly*rz-lz*ry, ny = lz*rx-lx*rz, nz = lx*ry-ly*rx;
    const mag = Math.hypot(nx, ny, nz) || 1;
    const lambert = (-.48*nx - .37*ny + .8*nz) / mag;
    const depth = vertices.reduce((sum,v) => sum - .12*v.wx + v.wy + .87*v.wz, 0) / vertices.length;
    faces.push({vertices, color:shade(color, -.21 + .46*lambert + glow), depth});
  }
  function rings(bottom, top, color, topColor = color, glow = 0) {
    for (let i = 0; i < bottom.length; i++) {
      const j = (i+1) % bottom.length;
      face([bottom[i], bottom[j], top[j], top[i]], color, glow);
    }
    face(top, topColor, glow);
  }
  function rect(x, y, z, w, d) {
    return [[x-w/2,y-d/2,z], [x+w/2,y-d/2,z], [x+w/2,y+d/2,z], [x-w/2,y+d/2,z]];
  }
  function box(x,y,z,w,d,h,color,top=color) {
    rings(rect(x,y,z,w,d),rect(x,y,z+h,w,d),color,top);
  }
  function stepped(x,y,z,w,d,h,w2,d2,color,top=color) {
    rings(rect(x,y,z,w,d),rect(x,y,z+h,w2,d2),color,top);
  }
  function circle(x,y,z,r,sides,aspect=1,twist=0) {
    return Array.from({length:sides},(_,i) => {
      const a = Math.PI*2*i/sides + twist;
      return [x+r*Math.cos(a),y+r*aspect*Math.sin(a),z];
    });
  }
  function round(x,y,z,r1,r2,h,color,sides=8,aspect=1,twist=0) {
    rings(circle(x,y,z,r1,sides,aspect,twist),circle(x,y,z+h,r2,sides,aspect,twist),color);
  }
  function roof(x,y,z,w,d,h,color) {
    const [a,b,c,e]=rect(x,y,z,w,d);
    const left=[a[0],y,z+h],right=[b[0],y,z+h];
    face([a,b,right,left],color); face([c,e,left,right],color);
    face([e,a,left],color); face([b,c,right],color);
  }
  function shadow(rx,ry,dx=0,dy=0) {
    const p = vertex([dx,dy,.1]);
    shadows.push([p.x+rx*size*.14,p.y+ry*size*.35,rx*size,ry*size*.68]);
  }
  return {
    box, stepped, round, roof, face, shadow, x:cx, y:cy,
    sortKey: cy-.12*cx+base*.87,
    drawShadow(ctx) {
      if(!hull && cast.length>2) {
        const sequence=cast.sort((a,b)=>a.x-b.x||a.y-b.y);
        const turn=(a,b,c)=>(b.x-a.x)*(c.y-a.y)-(b.y-a.y)*(c.x-a.x);
        const half=points=>{
          const side=[];
          for(const p of points) {
            while(side.length>=2 && turn(side[side.length-2],side[side.length-1],p)<=0)side.pop();
            side.push(p);
          }
          return side.slice(0,-1);
        };
        hull=half(sequence).concat(half([...sequence].reverse()));
        cast.length=0;
      }
      if(hull?.length>2)paint(ctx,hull,'rgba(27,42,37,.28)');
      for(const s of shadows) {
        oval(ctx,...s,'rgba(23,32,22,.086)',-.10);
        oval(ctx,s[0],s[1],s[2]*.73,s[3]*.68,'rgba(20,28,26,.16)',-.10);
      }
    },
    draw(ctx) {
      faces.sort((a,b)=>a.depth-b.depth);
      for (const f of faces) {
        // A fractional same-colour edge closes seams between lit facets.
        paint(ctx,f.vertices,f.color,f.color,.36);
      }
    }
  };
}
