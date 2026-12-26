import { paintSpan } from './span-art.mjs';
import { paintFrame, shadow } from './painted.mjs';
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
  // Reach dry ground beyond the 9-unit channel and its sandy shoulders.
  // An oblique road needs a longer span. At a short dead end allow a
  // shorter landing only if it still clears both banks.
  let back,front;
  const target=Math.min(10.5,8.8/Math.sqrt(sine));
  for (const d of [target,11,8.25,7.5]) {
    const before=bank(road,i,-1,hit,d,junctions,dx/len,dy/len);
    const after=bank(road,i+1,1,hit,d,junctions,dx/len,dy/len);
    if (!before||!after||Math.min(Math.abs(side(before)),Math.abs(side(after)))<(d===11?5.35:6.15)) continue;
    back=before;front=after;break;
  }
  if (!back || !front) return null;
  if (side(front)*side(back)>=0) return null; // touches the river, turns back
  // At a fork reject a span with either abutment in another channel.
  for (const p of [back,front]) {
    for (const l of river.lines) {
      const x=p.x-river.x-l.x, y=p.y-river.y-l.y;
      const f=Math.min(1,Math.max(0,(x*l.dx+y*l.dy)/(l.length*l.length)));
      if ((x-l.dx*f)**2+(y-l.dy*f)**2<5.1**2) return null;
    }
  }
  const x=(front.x+back.x)/2, y=(front.y+back.y)/2;
  const vx=front.x-back.x, vy=front.y-back.y;
  const stone=Math.min(road.level,front.level,back.level)>1;
  // The illustrated approaches extend past the cleared river bed. Sample
  // the same lane again there, including a continuation across a road node.
  function landing(reach){
    const start=bank(road,i,-1,hit,reach*.5,junctions,dx/len,dy/len);
    const end=bank(road,i+1,1,hit,reach*.5,junctions,dx/len,dy/len);
    if(!start||!end||side(end)*side(start)>=0)return null;
    const ax=end.x-start.x,ay=end.y-start.y;
    const width=Math.hypot(ax,ay);
    if(width<reach*.88)return null;
    return {x:(start.x+end.x)*.5,y:(start.y+end.y)*.5,angle:Math.atan2(ay,ax),length:width,stone,fitted:true};
  }
  return {x,y,angle:Math.atan2(vy,vx),length:Math.hypot(vx,vy),stone,sine,landing};
}

// Model the deck, near face and underside in road-local coordinates.
// Project height toward screen-up even when a slanted road rotates the span.
function paint(c,span,zoom) {
  const {x,y,stone,length}=span;
  let angle=span.angle;
  if(Math.cos(angle)<0)angle+=Math.PI;
  const sx=Math.sin(angle),sy=Math.cos(angle),half=length/2;
  const width=stone?3.65:3.35,rise=stone?4.7:1.65;
  const edge=stone?'#594638':'#4c2d1a';
  const project=(u,v,h)=>[u*half-h*sx,v-h*sy];
  const deck=(u,v,h=0)=>project(u,v,rise*(1-u*u)+h);
  const line=(v,h=0)=>Array.from({length:17},(_,i)=>deck(i/8-1,v,h));
  function path(vertices,color,weight=0){
    c.beginPath();c.moveTo(...vertices[0]);
    for(let i=1;i<vertices.length;i++)c.lineTo(...vertices[i]);
    if(weight){c.lineWidth=weight;c.strokeStyle=color;c.stroke();}
    else{c.closePath();c.fillStyle=color;c.fill();}
  }
  c.save();c.translate(x,y);c.rotate(angle);
  c.lineCap='round';c.lineJoin='round';
  // A translucent shadow lets the current show through the whole opening.
  path([project(-1,-width,0),project(1,-width,0),project(1,width,-1.7),project(-1,width,-1.7)],'#1125285a');
  if(zoom<.85){
    path(line(0),edge,2*width);
    path(line(0),stone?'#e0cfaf':'#c1864f',2*width-1.5);
    c.restore();return;
  }
  // Taper the landings to meet the narrower cart track at each end.
  for(const end of [-1,1]){
    const w=stone?2.1:1.52;
    path([project(end,-width,0),project(end*1.22,-w,0),project(end*1.22,w,0),project(end,width,0)],stone?'#c3ac86':'#bd8957');
  }
  // The upstream parapet is behind the carriageway.
  function railing(v){
    const high=stone?1.31:1.6;
    if(stone){
      path([...line(v,-.2),...line(v,high).reverse()],'#a08769');
      path(line(v,.1),edge,.32);
      for(let n=1;n<12;n++){
        const u=n/6-1;
        path([deck(u,v),deck(u,v,high)],'#69553e',.145);
      }
    }else{
      for(let n=-4;n<=4;n++){
        const u=n*.24;
        path([deck(u,v,-.4),deck(u,v,high+.45)],edge,.61);
        path([deck(u,v,-.1),deck(u,v,high+.4)],'#e4a664',.22);
      }
      path(line(v,.58),'#82532c',.25);
    }
    path(line(v,high),edge,stone?1.1:.67);
    path(line(v,high+.12),stone?'#fff0c9':'#f4c281',stone?.65:.32);
    for(const u of [-.96,.96]){
      const cap=stone?1.12:.75;
      path([deck(u,v,-.26),deck(u,v,high+.64)],edge,cap+.3);
      path([deck(u,v),deck(u,v,high+.64)],stone?'#c4ac8b':'#a56d3b',cap);
      const [a,b]=deck(u,v,high+.65);
      c.fillStyle=stone?'#fff4d5':'#ffe1a7';c.fillRect(a-cap*.58,b-cap*.43,cap*1.16,cap*.86);
    }
  }
  railing(-width);
  path([...line(-width),...line(width).reverse()],edge);
  const count=stone?12:18;
  const shades=stone?['#dabf98','#d8c6a7','#e8d4af','#cfb999']:['#dc9f5e','#c0874a','#ddae71','#bb793d'];
  for(let i=0;i<count;i++){
    const a=2*i/count-1,b=2*(i+1)/count-1;
    path([deck(a,-width),deck(b,-width),deck(b,width),deck(a,width)],shades[i%4]);
    path([deck(a,-width),deck(a,width)],stone?'#8a704f':'#56351c',stone?.13:.2);
    path([deck(a+.018,-width),deck(a+.018,width)],'#fff0ba',.12);
    if(stone){
      const v=i%2?-1:1;
      path([deck(a,v),deck(b,v)],'#a18b6a',.14);
    }else{
      const u=(a+b)*.5;
      path([deck(u,-1.35),deck(u,.28+i%3*.44)],'#794320',.09);
    }
  }
  path(line(-width+.55),'#633f253f',.9);
  if(stone){
    // Cut a genuine opening out of the face. The projected arch stones
    // radiate from the same spring line, with a larger central keystone.
    const arch=(a,outer=0,v=width)=>project((.58+.144*outer)*Math.cos(a),v,-1.24+(4.56+outer)*Math.sin(a));
    const curve=Array.from({length:17},(_,i)=>arch(Math.PI*i/16));
    // The uninterrupted road bed was painted below us. A recessed band of
    // shaded water hides its far lip, leaving the foreground flow exposed.
    path(curve.slice(2,-2),'#135964');
    path(curve.slice(4,-4),'#103b44');
    path([project(-.21,width,.68),project(-.11,width,.76),project(.02,width,.7)],'#49969a',.15);
    path([...line(width),project(1,width,-1),...curve,project(-1,width,-1)],'#a68e70');
    path(curve,'#443729',.7);
    for(const side of [-1,1]){
      for(let i=0;i<3;i++){
        const a=side*(.67+.11*i),b=side*(.78+.11*i);
        path([deck(a,width),deck(b,width),project(b,width,-1),project(a,width,-1)],
          ['#b29a7c','#d7be98','#baa586'][i]);
        path([deck(a,width),project(a,width,-1)],'#675341',.15);
      }
      for(let i=0;i<3;i++)path([project(.7*side,width,-.7+i),project((.99-.09*i)*side,width,-.7+i)],'#78624b',.16);
      path([project(.59*side,width,-1.2),project(.96*side,width,-1.2)],'#443c30',.54);
      path([project(.57*side,width,-1.55),project(.85*side,width,-1.55)],'#c7e2c7',.19);
    }
    for(let i=0;i<13;i++){
      const a=i*Math.PI/13,b=(i+1)*Math.PI/13,k=i===6?1.25:1;
      const stoneFace=[arch(a),arch(a,k),arch(b,k),arch(b)];
      path(stoneFace,i===6?'#fff0c8':['#ddcca9','#f5e7cb','#d8bc93'][i%3]);
      path([arch(a),arch(a,k),arch(b,k)],'#74593f',.15);
    }
  }else{
    // Exposed braces, caps and footings. Keep all opaque timber off the
    // centre of the water below the raised deck.
    for(const side of [-1,1]){
      const foot=project(.67*side,width,-1.1);
      path([deck(.27*side,width,-.25),foot,deck(.91*side,width,-.25)],edge,.63);
      path([foot,deck(.67*side,width)],'#50311b',.94);
      path([foot,deck(.67*side,width)],'#a26737',.5);
    }
    path(line(width,-.4),edge,1.14);
    path(line(width,-.23),'#ae7543',.47);
  }
  railing(width);
  c.restore();
}

export function drawCrossings(c,tiles,geography,visible,pixel,roads,zoom,art=null,pitch=1) {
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
    if(art?.landmarks&&span.stone&&zoom>=1.18&&Math.abs(Math.sin(span.angle))<.41){
      // Only use the side-view painting for a near-horizontal bearing.
      // A shear along the road keeps every vertical pier upright.
      const w=art.eastbridge?Math.min(57,span.length*2.89):Math.min(39,span.length*1.81);
      const placed=span.landing(w*.896)||span;
      c.save();c.translate(placed.x,placed.y);
      c.transform(1,Math.tan(placed.angle),0,1/pitch,0,0);
      shadow(c,1,3,w*.53,w*.156,'#163431c9');
      if(art.eastbridge){
        for(const x of [-.195,0,.195])shadow(c,x*w,.61,w*.112,w*.079,'#061f1dee');
        c.save();
        c.scale(1,1.24);
        paintFrame(c,art,'viaduct',0,0,w);c.restore();
        for(const side of [-1,1]){
          const x=side*w*.103;
          shadow(c,x,w*.12,w*.037,w*.014,'#021413d9');
          c.beginPath();c.ellipse(x,w*.12,w*.043,w*.013,0,.2,Math.PI-.14);
          c.lineWidth=.17;c.strokeStyle='#efefd9ba';c.stroke();
        }
      }else paintFrame(c,art,'bridge',0,4.21,w);
      c.restore();
    }else if(!art||zoom<.95||!paintSpan(c,span,pitch,art))paint(c,span,zoom);
    painted.push(span);
  }
  return painted;
}
