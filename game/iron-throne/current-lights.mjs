// A crest travels along the river's measured course. Reuse the centreline
// and its normals across idle frames. The offset at a shared edge is the
// same on the two runs, so a ripple can move between them in either view.
const fract=n=>n-Math.floor(n);
const noise=n=>fract(Math.sin(n*13.699+4.79)*43758.53);

function profile({points,length,offset}){
  const knots=[];
  let s=0;
  for(let i=0;i<points.length;i++){
    const p=points[i],prev=points[i-1]||p,next=points[i+1]||p;
    s+=Math.hypot(p.x-prev.x,p.y-prev.y);
    const dx=next.x-prev.x,dy=next.y-prev.y,n=Math.hypot(dx,dy)||1;
    knots.push({s,x:p.x,y:p.y,nx:-dy/n,ny:dx/n});
  }
  return {knots,length,offset};
}

export function flowLines(runs){
  return runs.filter(r=>r.length>0&&r.points.length>1).map(profile);
}

export function currentPoint({knots,length},s,side){
  let i=Math.min(knots.length-2,Math.max(0,Math.floor(s*(knots.length-1)/length)));
  while(i>0&&knots[i].s>s)i--;
  while(i+2<knots.length&&knots[i+1].s<s)i++;
  const a=knots[i],b=knots[i+1];
  const f=(s-a.s)/(b.s-a.s||1),g=1-f;
  const nx=g*a.nx+f*b.nx,ny=g*a.ny+f*b.ny;
  return {x:g*a.x+f*b.x+side*nx,y:g*a.y+f*b.y+side*ny,nx,ny};
}

function crest(c,a,b,d,w){
  c.beginPath();c.moveTo(a.x,a.y);
  c.quadraticCurveTo(b.x+b.nx*w,b.y+b.ny*w,d.x,d.y);
  c.quadraticCurveTo(b.x-b.nx*w,b.y-b.ny*w,a.x,a.y);
  c.fill();
}

// Sparse, curved brush marks, longer in the faster centre of the flow.
// The gleam on the concave side breaks into a pair of shorter highlights.
// Fade out over sharp junctions rather than tracing a line along the bank.
export function flowFlecks(c,lines,time,zoom){
  if(zoom<1.18||!lines.length)return;
  const detail=zoom>2.25;
  c.save();
  for(const line of lines){
    const {offset,length}=line;
    for(let k=0;k<3;k++){
      const stride=14.5+k*2.71,advance=time*(k===1?4.35:2.49+.35*k);
      const first=Math.floor((offset-advance)/stride);
      const last=Math.floor((offset+length-advance)/stride);
      for(let j=first;j<=last;j++){
        const seed=k*7129+j;
        const s=(j+.12+.76*noise(seed))*stride+advance-offset;
        const edge=Math.min(s,length-s);
        if(edge<.32)continue;
        const wave=Math.sin(.45*(s+offset)+time*.51+k*1.8+seed);
        const side=3.79*(k-1)+2.7*(noise(seed+163)-.5)+.39*wave;
        const len=Math.min((k===1?2.55:1.48)+noise(seed-13)*2.42,edge);
        const curl=(.66+noise(seed+131)*.78)*wave;
        const a=currentPoint(line,s-len,side-.41*wave);
        const b=currentPoint(line,s,side+curl);
        const d=currentPoint(line,s+len,side+.41*wave);
        const alpha=Math.min(1,edge/2.6)*(.64+.36*Math.sin(seed*5.18+time*1.73));
        c.globalAlpha=alpha*.27;
        c.fillStyle='#6ce1ce';crest(c,a,b,d,.51);
        c.globalAlpha=alpha*.62;
        c.fillStyle='#e3ffe9';crest(c,a,b,d,.17);
        if(detail&&noise(seed+5)>.34){
          const mid=currentPoint(line,s-.11*len,side-.51+.49*curl);
          const back=currentPoint(line,s-len,side-.51-.49*wave);
          const bend=currentPoint(line,s-.48*len,side-.59+.33*curl);
          c.globalAlpha=alpha*.53;
          crest(c,back,bend,mid,.117);
        }
      }
    }
  }
  c.restore();
}
