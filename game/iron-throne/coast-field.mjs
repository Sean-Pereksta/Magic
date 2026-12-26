import { shorelineRuns } from './geography.mjs';
import { hexVertex, shoreGeometry } from './geography-art.mjs';

// Sample in board units, never viewport pixels. Both sides of a chunk
// evaluate the same border cells, including when the camera is moving.
export const SIDE=144, STEP=4, PAD=1, CELLS=SIDE/STEP+2*PAD;
const MAX_DISTANCE=68, SHORE_BUCKET=48, SQRT3=Math.sqrt(3);
const rays=Array.from({length:10},(_,i)=>[Math.cos(i*.2*Math.PI),Math.sin(i*.2*Math.PI)]);
const shapes=new Map(),bays=new Map();
function gridKey(x,y){
  const q=(SQRT3*x-y)/75,r=2*y/75;
  let u=floorHex(q),v=floorHex(r);
  const w=floorHex(-q-r),du=Math.abs(u-q),dv=Math.abs(v-r),dw=Math.abs(w+q+r);
  if(du>dv&&du>dw)u=-v-w;else if(dv>dw)v=-u-w;
  return key(u,v);
}
function includesPoint(points,x,y){
  let inside=false;
  for(let i=0,j=points.length-1;i<points.length;j=i++){
    const [a,b]=points[i],[u,v]=points[j];
    if((b>y)!==(v>y)&&x<(u-a)*(y-b)/(v-b)+a)inside=!inside;
  }
  return inside;
}
const clamp=x=>Math.min(1,Math.max(0,x));
const key=(x,y)=>x*4096+y;
const bucket=x=>Math.floor(x/SHORE_BUCKET);
const floorHex=x=>Math.round(x);

export function bankKind(ground){
  return ground==='desert'?'sand':['hills','mountain'].includes(ground)?'rock':'turf';
}
export function coastSamples(t,g,center) {
  if(!g?.coastMask||t.fog==='unknown')return [];
  if(!shapes.has(g.coastMask))shapes.set(g.coastMask,shoreGeometry(g.coastMask));
  const kind=bankKind(g.ground);
  return shapes.get(g.coastMask).map(({samples})=>samples.map(([u,v],i)=>{
    const [ax,ay]=samples[i-1]||samples[i],[bx,by]=samples[i+1]||samples[i];
    const n=Math.hypot(bx-ax,by-ay)||1;
    // Clockwise coast, land on the right.
    return {x:center.x+u,y:center.y+v,nx:(by-ay)/n,ny:(ax-bx)/n,kind};
  }));
}
export function bankHeight(p){
  const relief=.86+.19*Math.sin(p.x*.21+p.y*.09)+.13*Math.sin(p.y*.31-p.x*.13);
  const height=p.kind==='rock'?6.4:p.kind==='turf'?2.5:0;
  return height*relief*Math.max(0,p.ny);
}

// Region-local distance, open-water direction and fetch. Only terrain and
// exploration enter this field. Ships and towns cast shadows independently.
export class CoastField {
  constructor(tiles,geography,pixel,limit=32){
    this.lines=new Map();this.water=new Set();this.samples=new Map();
    this.fields=new Map();this.limit=limit;this.shallows=new Map();
    for(const t of Object.values(tiles)){
      if(t.fog==='unknown')continue;
      if(t.terrain==='water'){this.water.add(key(t.q,t.r));continue;}
      const g=geography.get(t.id);
      if(!g?.coastMask)continue;
      const p=pixel(t),runs=coastSamples(t,g,p);
      this.shallows.set(key(t.q,t.r),{...p,mask:g.coastMask});
      this.lines.set(t.id,runs);
      for(const run of runs)for(const p of run){
        const k=key(bucket(p.x),bucket(p.y));
        if(!this.samples.has(k))this.samples.set(k,[]);
        this.samples.get(k).push(p);
      }
    }
  }
  wet(x,y) { return this.water.has(gridKey(x,y)); }
  // Placement also needs the sliver of water *inside* coastal hexes. Sample
  // the same polygons as the painted coast, without reading canvas pixels.
  submerged(x,y){
    const id=gridKey(x,y);
    if(this.water.has(id))return true;
    const shore=this.shallows.get(id);
    if(!shore)return false;
    const {mask}=shore;
    x-=shore.x;y-=shore.y;
    if(mask===63)return x*x+y*y>=13.5**2;
    if(!bays.has(mask)){
      const runs=shorelineRuns(mask);
      bays.set(mask,shapes.get(mask).map(({samples},i)=>{
        const edges=runs[i];
        return samples.concat([hexVertex(edges.at(-1)+1)],edges.slice().reverse().map(hexVertex));
      }));
    }
    return bays.get(mask).some(points=>includesPoint(points,x,y));
  }
  exposureAt(x,y){
    let openness=0,dx=0,dy=0;
    for(const [u,v] of rays){
      let fraction=0;
      for(const distance of [16,36,62,94]){
        if(!this.wet(x+u*distance,y+v*distance))break;
        fraction+=.25;
      }
      openness+=fraction;dx+=u*fraction;dy+=v*fraction;
    }
    const norm=Math.hypot(dx,dy)||1;
    return {exposure:openness/rays.length,dx:dx/norm,dy:dy/norm};
  }
  chunk(ix,iy){
    const id=key(ix,iy),old=this.fields.get(id);
    if(old){this.fields.delete(id);this.fields.set(id,old);return old;}
    const count=CELLS*CELLS,x0=ix*SIDE-PAD*STEP,y0=iy*SIDE-PAD*STEP;
    const distance=new Float32Array(count).fill(MAX_DISTANCE**2),shelf=new Uint8ClampedArray(count);
    const exposure=new Uint8ClampedArray(count),direction=new Int8Array(2*count);
    const bank=new Uint8Array(count);
    const max=SIDE+2*PAD*STEP,reach=MAX_DISTANCE/STEP;
    // Splat only the padded coast neighbourhood. Interior ocean chunks do
    // not allocate shoreline geometry or scan the board per sample.
    let coastal=false;
    for(let bx=bucket(x0-MAX_DISTANCE);bx<=bucket(x0+max+MAX_DISTANCE);bx++)
      for(let by=bucket(y0-MAX_DISTANCE);by<=bucket(y0+max+MAX_DISTANCE);by++){
        const nearby=this.samples.get(key(bx,by));
        if(!nearby)continue;
        for(const p of nearby){
          const u=(p.x-x0)/STEP-.5,v=(p.y-y0)/STEP-.5;
          if(u< -reach||u>=CELLS+reach||v< -reach||v>=CELLS+reach)continue;
          coastal=true;
          const a=Math.max(0,Math.ceil(u-reach)),b=Math.min(CELLS-1,Math.floor(u+reach));
          const from=Math.max(0,Math.ceil(v-reach)),to=Math.min(CELLS-1,Math.floor(v+reach));
          const kind=p.kind==='sand'?1:p.kind==='turf'?2:3;
          for(let j=from;j<=to;j++){
            const row=j*CELLS,dy=(j-v)**2;
            for(let i=a;i<=b;i++){
              const k=row+i,dist=((i-u)**2+dy)*STEP**2;
              if(dist<distance[k]){distance[k]=dist;bank[k]=kind;}
            }
          }
        }
      }
    for(let k=0;k<count;k++){
      const x=x0+(k%CELLS+.5)*STEP,y=y0+(Math.floor(k/CELLS)+.5)*STEP;
      const d=distance[k]=Math.sqrt(distance[k]);
      if(!coastal){exposure[k]=255;continue;}
      const {exposure:e,dx,dy}=this.exposureAt(x,y);
      direction[2*k]=dx*127;direction[2*k+1]=dy*127;
      const depth=(bank[k]===1?51:bank[k]===2?31:13)*(1+.16*Math.sin(x*.11+y*.25)+.18*Math.cos(x*.18-y*.09));
      const shallow=clamp(1-d/depth);
      shelf[k]=Math.pow(shallow,.74)*(bank[k]===3?152:246);
      exposure[k]=255*clamp((e-.21)/.72)*(.24+.76*clamp(d/39));
    }
    const field={x0,y0,distance,shelf,exposure,direction,coastal};
    if(this.fields.size>=this.limit)this.fields.delete(this.fields.keys().next().value);
    this.fields.set(id,field);
    return field;
  }
}
