import { edgePort } from './geography-art.mjs';
import { maskEdges, neighborId } from './geography.mjs';

// Match the centerlines in geography-art.riverPaths. Only bends need
// subdivision. Keep the same world coordinates as the roads, before pitch.
const centerlines = new Map();
function channels(mask) {
  if (centerlines.has(mask)) return centerlines.get(mask);
  const edges = maskEdges(mask), lines = [];
  function segment(x, y, endX, endY) {
    const dx=endX-x, dy=endY-y;
    lines.push({x,y,dx,dy,length:Math.hypot(dx,dy)});
  }
  if (edges.length === 2) {
    const [ax,ay]=edgePort(edges[0]), [bx,by]=edgePort(edges[1]);
    let x=ax, y=ay;
    const steps=edges[1]-edges[0]===3 ? 1 : 16;
    for (let i=1;i<=steps;i++) {
      const t=i/steps, u=1-t;
      const a=u*u*(u+3*.35*t), b=t*t*(t+3*.35*u);
      const nx=ax*a+bx*b, ny=ay*a+by*b;
      segment(x,y,nx,ny);
      x=nx; y=ny;
    }
  } else {
    for (const edge of edges) segment(0,0,...edgePort(edge));
  }
  centerlines.set(mask,lines);
  return lines;
}

// Follow the road to the bank. A road often ends exactly in the middle of
// the river hex. In that case find the best continuation on the far side.
function bank(road, index, step, origin, distance, junctions, vx, vy) {
  let p=origin;
  for (let i=index;i>=0 && i<road.points.length;i+=step) {
    const q=road.points[i], dx=q.x-p.x, dy=q.y-p.y, len=Math.hypot(dx,dy);
    if (len>=distance) return {x:p.x+dx*distance/len,y:p.y+dy*distance/len,level:road.level};
    distance-=len;
    p=q;
  }
  if (!junctions) return null;
  const tile=step>0?road.to:road.from;
  let best=null, alignment=.15;
  for (const next of junctions.get(tile.id)||[]) {
    if (next===road) continue;
    const forwards=next.from.id===tile.id;
    const at=forwards?0:next.points.length-1, start=next.points[at];
    if (Math.hypot(start.x-p.x,start.y-p.y)>.1) continue;
    const q=bank(next,at,forwards?1:-1,p,distance,null);
    if (!q) continue;
    const dot=step*((q.x-p.x)*vx+(q.y-p.y)*vy)/Math.hypot(q.x-p.x,q.y-p.y);
    if (dot>alignment) { best=q; alignment=dot; }
  }
  return best;
}

function crossing(road,i,river,line,junctions) {
  const a=road.points[i], b=road.points[i+1];
  const dx=b.x-a.x, dy=b.y-a.y, len=Math.hypot(dx,dy);
  const det=dx*line.dy-dy*line.dx;
  const sine=Math.abs(det)/(len*line.length);
  if (!len || sine<.25) return null;
  const rx=river.x+line.x-a.x, ry=river.y+line.y-a.y;
  const t=(rx*line.dy-ry*line.dx)/det, u=(rx*dy-ry*dx)/det;
  if (t< -1e-6 || t>1.000001 || u< -1e-6 || u>1.000001) return null;
  const hit={x:a.x+t*dx,y:a.y+t*dy};
  if (river.spring && Math.hypot(hit.x-river.x,hit.y-river.y)<3) return null;
  if (river.straight) {
    // A meandering road following the river can jitter from one bank to the
    // other near a hex center. Check the longer bearing as well as the sample.
    const start=road.points[0], end=road.points.at(-1);
    const vx=end.x-start.x, vy=end.y-start.y;
    if (Math.abs(vx*line.dy-vy*line.dx)<.28*line.length*Math.hypot(vx,vy)) return null;
  }
  const side=p=>((p.x-hit.x)*line.dy-(p.y-hit.y)*line.dx)/line.length;
  // On a curved approach one bank can be farther away than the other.
  function footing(index,step) {
    for (let d=1.4+3.9/Math.max(.55,sine);d<=10.5;d+=1.2) {
      const p=bank(road,index,step,hit,d,junctions,dx/len,dy/len);
      if (!p || Math.abs(side(p))>=3.4) return p;
    }
    return null;
  }
  const back=footing(i,-1), front=footing(i+1,1);
  if (!back || !front) return null;
  if (side(front)*side(back)>=0) return null; // touches the river, turns back
  // At a fork reject a span with either abutment in another channel.
  for (const p of [back,front]) {
    for (const l of river.lines) {
      const x=p.x-river.x-l.x, y=p.y-river.y-l.y;
      const f=Math.min(1,Math.max(0,(x*l.dx+y*l.dy)/(l.length*l.length)));
      if ((x-l.dx*f)**2+(y-l.dy*f)**2<2.7**2) return null;
    }
  }
  const x=(front.x+back.x)/2, y=(front.y+back.y)/2;
  const vx=front.x-back.x, vy=front.y-back.y;
  return {x,y,angle:Math.atan2(vy,vx),length:Math.hypot(vx,vy),
    stone:Math.min(road.level,front.level,back.level)>1, sine};
}

// A shallow arch and vertical uprights project toward the top of the board
// regardless of road bearing. Rails, plank joints and coping use world units.
function paint(c,span,zoom) {
  const {x,y,stone,length}=span;
  let angle=span.angle;
  if (Math.cos(angle)<0) angle+=Math.PI;
  const sx=Math.sin(angle), sy=Math.cos(angle), half=length/2;
  const width=stone?2.55:2.18, rise=stone?1.25:.68;
  const pt=(u,v,h=0)=>{
    const lift=rise*(1-u*u)+h;
    return [u*half-lift*sx,v-lift*sy];
  };
  function path(vertices,color,weight=0) {
    c.beginPath(); c.moveTo(...vertices[0]);
    for (let i=1;i<vertices.length;i++) c.lineTo(...vertices[i]);
    if (weight) { c.lineWidth=weight; c.strokeStyle=color; c.stroke(); }
    else { c.closePath(); c.fillStyle=color; c.fill(); }
  }
  function strip(a,b,v,w,shade) {
    path([pt(a,v),pt(b,v),pt(b,w),pt(a,w)],shade);
  }
  const curve=(v,h)=>[-1,-.5,0,.5,1].map(u=>pt(u,v,h));
  c.save(); c.translate(x,y); c.rotate(angle);
  c.lineCap='round'; c.lineJoin='round';
  path(curve(0,-1.4),'#17251d55',2*width+.6);
  path(curve(0,-.64),'#312917b0',2*width);
  if (zoom<.8) {
    path(curve(0,0),stone?'#b5a58c':'#a96e3d',2*width);
    path(curve(0,0),stone?'#f4e5c9':'#efc885',2*width-1.6);
    c.restore(); return;
  }
  const edge=stone?'#584e42':'#542f19';
  // Shade the pier faces and the lip of the arch below the front rail.
  for (const side of [-1,1]) {
    const u=side*.66;
    path([pt(side,width),pt(u,width),pt(u,width,-1.75),pt(side,width,-.95)],edge);
    path([pt(side,width,-.12),pt(u,width,-.12),pt(u,width,-1.3),pt(side,width,-.78)],
      stone?'#978974':'#976037');
  }
  path(curve(width,-.4),edge,.9);
  const count=Math.round(length/(stone?1.85:1.1));
  const shades=stone?['#cabea6','#e2d4b8','#d2c4a9']:['#d7a164','#c48b50','#e6b676'];
  strip(-1,1,-width,width,edge);
  for (let i=0;i<count;i++) {
    const a=2*i/count-1,b=2*(i+1)/count-1;
    strip(a,b,-width,width,shades[i%3]);
    path([pt(a,-width),pt(a,width)],stone?'#756853':'#663e24',.16);
    path([pt(a+.027,-width+.4),pt(a+.027,width-.4)],'#fff2c2',.11);
    if (stone) path([pt(a,.1),pt(b,.1)],'#93846c',.13);
    else if (i%2) path([pt((a+b)/2,-1.35),pt((a+b)/2,.65)],'#985724',.09);
  }
  for (const side of [-1,1]) {
    const v=side*width, height=stone?.64:.82;
    path(curve(v,0),edge,stone?1.16:.68);
    path(curve(v,height),edge,stone?.96:.58);
    path(curve(v,height+.1),stone?'#eadebf':'#f1c27e',stone?.68:.28);
    if (stone) for (let i=1;i<count;i++) {
      const u=i*2/count-1;
      path([pt(u,v-.32,height),pt(u,v+.32,height)],'#867660',.16);
    }
    for (const u of [-.96,0,.96]) {
      path([pt(u,v,-.25),pt(u,v,1.2)],edge,stone?1.12:.81);
      const [a,b]=pt(u,v,1.21), cap=stone?.84:.63;
      c.fillStyle=stone?'#f1e7ca':'#ffd799';
      c.fillRect(a-cap/2,b-cap/2,cap,cap);
    }
  }
  c.restore();
}

export function drawCrossings(c,tiles,geography,visible,pixel,roads,zoom) {
  if (!roads.length) return;
  const nearby=new Map(), junctions=new Map(), spans=[];
  function add(index,key,value) {
    if (!index.has(key)) index.set(key,[]);
    index.get(key).push(value);
  }
  for (const tile of visible) {
    const g=geography.get(tile.id);
    if (!g?.hasRiver || !g.riverMask || tile.fog==='unknown' || tile.terrain==='water') continue;
    const river={...pixel(tile),lines:channels(g.riverMask),spring:g.kind==='source',straight:g.kind==='straight'};
    add(nearby,tile.id,river);
    for (let edge=0;edge<6;edge++) {
      const id=neighborId(tile,edge);
      if (tiles[id]) add(nearby,id,river);
    }
  }
  if (!nearby.size) return;
  for (const road of roads) {
    add(junctions,road.from.id,road); add(junctions,road.to.id,road);
  }
  for (const road of roads) {
    for (const river of nearby.get(road.from.id)||[]) {
      for (let i=0;i<road.points.length-1;i++) {
        const a=road.points[i], b=road.points[i+1];
        if (Math.min(a.x,b.x)>river.x+22 || Math.max(a.x,b.x)<river.x-22 ||
            Math.min(a.y,b.y)>river.y+22 || Math.max(a.y,b.y)<river.y-22) continue;
        for (const line of river.lines) {
          const span=crossing(road,i,river,line,junctions);
          if (span) spans.push(span);
        }
      }
    }
  }
  // Adjacent samples, reciprocal edge ports and several roads meeting at one
  // ford can all describe the same bridge. Favor the most direct crossing.
  const painted=[];
  for (const span of spans.sort((a,b)=>b.sine-a.sine)) {
    if (painted.some(p=>(p.x-span.x)**2+(p.y-span.y)**2<64)) continue;
    paint(c,span,zoom);
    painted.push(span);
  }
}
