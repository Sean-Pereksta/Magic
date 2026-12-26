import { maskEdges, shorelineRuns } from './geography.mjs';

export const HEX_RADIUS=25, APOTHEM=HEX_RADIUS*Math.sqrt(3)/2;
const polar=(r,angle)=>[r*Math.cos(angle*Math.PI/180),r*Math.sin(angle*Math.PI/180)];
export const hexVertex=i=>polar(HEX_RADIUS,60*i-30);
export const edgePort=i=>polar(APOTHEM,60*i);
const mul=(p,k)=>p.map(v=>v*k), add=(a,b)=>a.map((v,i)=>v+b[i]);
const mix=(a,b,k)=>a.map((v,i)=>v+(b[i]-v)*k);
const xy=p=>p.map(v=>Number(v.toFixed(5))).join(' ');
const polygon=ps=>'M '+ps.map(xy).join(' L ')+' Z';
export const HEX_PATH=polygon([0,1,2,3,4,5].map(hexVertex));
const layer=(d,fill,stroke,width=1,extra={})=>({d,fill,stroke,width,...extra});
const circle=(x,y,r)=>`M ${x-r} ${y} a ${r} ${r} 0 1 0 ${r*2} 0 a ${r} ${r} 0 1 0 ${-r*2} 0`;

// Shared shoreline endpoints lie exactly 5.5 units from a wet vertex on
// the adjoining dry edge. Both land tiles compute the same world point.
export function shoreGeometry(mask) {
  if (!mask) return [];
  if (mask===63) return [{shore:circle(0,0,13.5),water:HEX_PATH+' '+circle(0,0,13.5),closed:true,
    samples:Array.from({length:37},(_,i)=>polar(13.5,i*10))}];
  return shorelineRuns(mask).map(run=>{
    const first=run[0],last=run.at(-1),a=hexVertex(first),b=hexVertex(last+1);
    const start=mix(a,hexVertex(first-1),.22),end=mix(b,hexVertex(last+2),.22);
    const firstControl=add(start,mul(edgePort((first+5)%6),-.16));
    const lastControl=add(end,mul(edgePort((last+1)%6),-.16));
    const points=[];
    for (const edge of run) {
      points.push(polar(APOTHEM-(run.length===1?6.7:6),edge*60));
      if (edge!==last) points.push(mul(hexVertex(edge+1),.66));
    }
    // Measure the same quadratics used for drawing the coast.
    const samples=[start];
    let shore='M '+xy(start);
    function curve(control,to){
      shore+=' Q '+xy(control)+' '+xy(to);
      const from=samples.at(-1);
      const n=Math.max(2,Math.ceil(Math.hypot(to[0]-from[0],to[1]-from[1])/2.4));
      for(let i=1;i<=n;i++){
        const t=i/n;
        samples.push(mix(mix(from,control,t),mix(control,to,t),t));
      }
    }
    curve(firstControl,mix(firstControl,points[0],.5));
    for(let i=0;i<points.length;i++)curve(points[i],mix(points[i],points[i+1]||lastControl,.5));
    curve(lastControl,end);
    let water=shore+` L ${xy(b)}`;
    for(let i=run.length-1;i>=0;i--) water+=` L ${xy(hexVertex(run[i]))}`;
    water+=' Z';
    return {shore,water,start,end,samples};
  });
}

// Reuse the shoreline's exact water cutouts, including islands and split shores.
const landClips=new Map();
export function landClipPath(mask) {
  if(!landClips.has(mask)) landClips.set(mask,new Path2D(
    HEX_PATH+' '+shoreGeometry(mask).map(g=>g.water).join(' ')
  ));
  return landClips.get(mask);
}

export function coastDrawing(mask,style='beach') {
  const layers=[],rocky=style==='cliff';
  for(const g of shoreGeometry(mask)) {
    layers.push(layer(g.shore,null,rocky?'#4e5b51':'#6a7950',8));
    layers.push(layer(g.shore,null,rocky?'#aba38a':'#d2bc89',5.5));
    layers.push(layer(g.shore,null,rocky?'#d2c8ab':'#eddbad',3.2));
    layers.push(layer(g.water,'#286579',null,0,{fillRule:'evenodd'}));
    layers.push(layer(g.shore,null,'#78b5af',1.9));
    layers.push(layer(g.shore,null,'#e0e8cb',.65));
    // Broken inner surf catches the light without changing the edge contract.
    layers.push(layer(g.shore,null,'#fff4d8',.35,{dash:[1.1,1.6]}));
  }
  return layers;
}

export function riverPaths(mask) {
  const edges=maskEdges(mask);
  if(edges.length===2) {
    const a=edgePort(edges[0]),b=edgePort(edges[1]);
    return [`M ${xy(a)} C ${xy(mul(a,.35))} ${xy(mul(b,.35))} ${xy(b)}`];
  }
  return edges.map(edge=>{
    const p=edgePort(edge),control=mul(p,.45);
    return `M ${xy(p)} C ${xy(control)} 0 0 0 0`;
  });
}
// Paint a little relief into the channel. The same Bezier as riverPaths
// determines the centerline and the bridge anchors. Narrowing the displacement
// to zero near ports keeps both banks aligned on every adjoining tile.
export function streamBed(mask,variant,lines) {
  const edges=maskEdges(mask), bend=edges.length===2;
  const paths=[],stones=[],tops=[],moss=[],riffles=[],eddies=[],banks=[],sand=[];
  let seed=1+mask*13+variant*317;
  const rand=()=>((seed=Math.imul(1664525,seed)+1013904223)>>>0)/4294967296;
  for(const edge of bend?edges.slice(0,1):edges){
    const a=edgePort(edge), d=bend?edgePort(edges[1]):[0,0];
    const b=mul(a,bend ? .35 : .45), c=mul(d,.35);
    const points=[],steps=bend?36:19, phase=rand()*6;
    for(let i=0;i<=steps;i++){
      const t=i/steps,u=1-t;
      const p=add(mul(a,u*u*u),mul(d,t*t*t));
      const center=add(p,add(mul(b,3*u*u*t),mul(c,3*u*t*t)));
      const [dx,dy]=a.map((v,j)=>u*u*(b[j]-v)+2*u*t*(c[j]-b[j])+t*t*(d[j]-c[j]));
      const len=Math.hypot(dx,dy)||1;
      const across=w=>add(center,[-dy*w/len,dx*w/len]);
      const drift=Math.sin(t*Math.PI)**2*(.43*Math.sin(i*.33+phase)+.11*Math.sin(i*1.1));
      const point=across(drift);
      points.push(point);
      // Stop the details short of joins, in particular inside a river fork.
      if(i<3||i>steps-3||!bend&&Math.hypot(...point)<7)continue;
      for(const side of [-1,1]){
        const [x,y]=across(drift+side*(4.34+rand()*1.22));
        const r=.21+rand()**2*1.05;
        if(rand()>.53){
          banks.push(circle(x+.27,y+.31,r*1.12));stones.push(circle(x,y,r));
          tops.push(circle(x-r*.19,y-r*.26,r*.69));
          sand.push(circle(x-r*.32,y-r*.49,r*.31));
        }else moss.push(circle(x,y,r*.96));
      }
      const w=drift+(rand()-.5)*7.4;
      const start=across(w),end=add(across(w+.3*(rand()-.5)),[dx/len,dy/len]);
      const mid=add(mix(start,end,.45),[.12,-.18]);
      (rand()<.32?riffles:eddies).push('M '+xy(start)+' Q '+xy(mid)+' '+xy(end));
    }
    lines?.push(points);
    paths.push('M '+points.map(xy).join(' L '));
  }
  const layers=[];
  // Composite each colour across all branches before starting the next one.
  // This keeps the wet edges out of junctions, even for six-way confluences.
  const bed=paths.join(' ');
  if(bed)for(const [color,width] of [
    ['#38351925',14],['#5c4c2d80',13],['#9f8157',12],['#dfbf89',11.5],
    ['#f4d7a0',10.6],['#685b41',9.85],['#4aafa3',9.42],['#b7e6cc',9.04],
    ['#6ed0b9',8.36],['#3cb0ac',7.58],['#279d9f',6.57],['#158e94',5.3],
    ['#118189',3.9],['#1379849c',2.6],['#10687850',1.4]
  ])layers.push(layer(bed,null,color,width));
  for(const [parts,color] of [[moss,'#8c9249ba'],[banks,'#433522a3'],[stones,'#81785e'],[tops,'#cbb78c'],[sand,'#fbe1ac']])
    if(parts.length)layers.push(layer(parts.join(' '),color,null));
  if(eddies.length)layers.push(layer(eddies.join(' '),null,'#a2e5d4a4',.35));
  if(riffles.length)layers.push(layer(riffles.join(' '),null,'#ecffdfb8',.29));
  return layers;
}
export function riverDrawing(mask,mouthMask=0,active=true,variant=0) {
  if(!active) return [];
  const layers=streamBed(mask,variant);
  if(maskEdges(mask).length<=1) {
    layers.push(layer(circle(0,0,5.14),'#e0c08d',null));
    layers.push(layer(circle(0,0,4.72),'#62cbb9',null));
    layers.push(layer(circle(0,0,4.03),'#218f92',null));
    layers.push(layer('M -2 -.3 Q -1 -2.4 1.2 -1.6 M .4 1.3 q .8 0 1.4 -.7',null,'#c8e3d0',.23));
  }
  return layers.concat(mouthDrawing(mouthMask));
}

export function mouthDrawing(mouthMask=1) {
  const layers=[];
  // A mouth widens into the shoreline water, covers the beach/surf, and
  // finishes flush at the sea edge. It is a filled channel, not an end cap.
  for(const edge of maskEdges(mouthMask)) {
    const u=polar(1,edge*60),v=[-u[1],u[0]],p=(r,w)=>add(mul(u,r),mul(v,w));
    const mouth=`M ${xy(p(6,-1.75))} C ${xy(p(13,-2))} ${xy(p(16,-4.5))} ${xy(p(APOTHEM,-5.5))} L ${xy(p(APOTHEM,5.5))} C ${xy(p(16,4.5))} ${xy(p(13,2))} ${xy(p(6,1.75))} Z`;
    layers.push(layer(mouth,'#286579',null));
    layers.push(layer(`M ${xy(p(8,-.4))} Q ${xy(p(16,-1))} ${xy(p(20,-2.2))}`,null,'#85bbb4',.5));
    layers.push(layer(`M ${xy(p(12,1))} Q ${xy(p(17,1.7))} ${xy(p(21,3))}`,null,'#b0d1be',.35));
  }
  return layers;
}

export function drawingSVG(layers) {
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="-25 -25 50 50" width="512" height="512"><defs><clipPath id="hex"><path d="${HEX_PATH}"/></clipPath></defs><g clip-path="url(#hex)" stroke-linecap="round" stroke-linejoin="round">${layers.map(p=>`<path d="${p.d}" fill="${p.fill||'none'}" fill-rule="${p.fillRule||'nonzero'}" stroke="${p.stroke||'none'}" stroke-width="${p.width}"${p.dash?` stroke-dasharray="${p.dash.join(' ')}"`:''}/>`).join('')}</g></svg>\n`;
}

export class GeographyArt {
  constructor() { this.cache=new Map(); }
  draw(c,g,x,y) {
    if(!g.coastMask&&!g.hasRiver) return;
    // Render the existing shore transparently; opaque coast PNGs would hide water_01.
    if(g.coastMask) this.drawNative(c,{...g,hasRiver:false,riverMask:0,mouthMask:0},x,y);
    if(!g.hasRiver) return;
    // Use the painted channel consistently, even when the older PNG art loads.
    this.drawNative(c,{...g,coastMask:0},x,y);
  }
  drawNative(c,g,x,y) {
    const style=['hills','mountain'].includes(g.ground)?'cliff':'beach';
    const variant=g.hasRiver?(Math.round(x)+Math.round(y*2))&3:0;
    const key=`${g.coastMask}:${g.riverMask}:${g.mouthMask}:${g.hasRiver}:${g.coastMask?style:variant}`;
    let sprite=this.cache.get(key);
    if(!sprite) {
      sprite=document.createElement('canvas');sprite.width=sprite.height=208;
      const ctx=sprite.getContext('2d');ctx.scale(4,4);ctx.translate(26,26);
      ctx.lineCap=ctx.lineJoin='round';
      // A fraction of a pixel of bleed keeps hex antialiasing off the water.
      ctx.save();
      if(g.hasRiver)ctx.scale(1.01,1.01);
      ctx.clip(new Path2D(HEX_PATH));
      if(g.hasRiver)ctx.scale(1/1.01,1/1.01);
      for(const p of [...coastDrawing(g.coastMask,style),...riverDrawing(g.riverMask,g.mouthMask,g.hasRiver,variant)]) {
        const path=new Path2D(p.d);
        if(p.fill){
          ctx.save();
          // Erase only the coast sprite's sea side, revealing the water beneath.
          if(p.fillRule==='evenodd')ctx.globalCompositeOperation='destination-out';
          ctx.fillStyle=p.fill;ctx.fill(path,p.fillRule||'nonzero');ctx.restore();
        }
        if(p.stroke){ctx.strokeStyle=p.stroke;ctx.lineWidth=p.width;ctx.setLineDash(p.dash||[]);ctx.stroke(path);}
      }
      ctx.restore();
      if(this.cache.size>=256) this.cache.delete(this.cache.keys().next().value);
      this.cache.set(key,sprite);
    }
    c.drawImage(sprite,x-26,y-26,52,52);
  }
}
