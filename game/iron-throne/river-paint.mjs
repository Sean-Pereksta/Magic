import { waterSurface } from './sea-paint.mjs';
import { outletSections } from './estuary.mjs';

// Build all branches of the watershed into one stroke. The shared strip has
// no caps at hex boundaries or forks. Its course still comes from streamBed.
export function watercourse(runs,crossings){
  const channel=new Path2D(),edge=new Path2D();
  for(const {points,tileId} of runs){
    const crossing=crossings.has(tileId)&&points.length>25;
    channel.moveTo(points[0].x,points[0].y);
    for(let j=1;j<points.length;j++)channel.lineTo(points[j].x,points[j].y);
    for(const sign of [-1,1]){
      if(crossing)channel.moveTo(points[0].x,points[0].y);
      for(let i=1;i<points.length-1;i++){
        const p=points[i],q=points[i+1],prev=points[i-1];
        const dx=q.x-prev.x,dy=q.y-prev.y,n=Math.hypot(dx,dy)||1;
        const wid=channelWidening(crossing,i,points.length);
        if(crossing)channel.lineTo(p.x-sign*dy*wid/n,p.y+sign*dx*wid/n);
        const s=sign*(7.36+wid+.74*Math.sin(p.y*.56+p.x*.23)+.42*Math.cos(p.x*1.2-p.y*.8));
        const x=p.x-dy*s/n,y=p.y+dx*s/n;
        if(i===1)edge.moveTo(x,y);else edge.lineTo(x,y);
      }
    }
  }
  return {channel,edge};
}

// Let the channel broaden gradually under masonry. Match value and slope at
// both shared hex edges so straight and curved stretches join exactly.
export function channelWidening(crossing,i,length){
  return crossing?3.79*Math.sin(Math.PI*i/(length-1))**2:0;
}
export function drawWatercourse(c,shore,zoom){
  if(!shore.runs.length||!shore.art?.tide)return;
  const water=waterSurface(c,shore.art),[sand,rock,foam,grass]=shore.paints||[];
  const {channel,edge}=shore.channel??=watercourse(shore.runs,shore.crossingTiles);
  c.save();c.lineCap='round';c.lineJoin='round';
  const stroke=(path,width,style,a=1)=>{
    c.strokeStyle=style;c.lineWidth=width;c.globalAlpha=a;c.stroke(path);
  };
  stroke(channel,19.82,'#4d452b',.29);
  if(zoom>1.05){
    stroke(edge,5.35,grass||'#aeab63',.65);
    stroke(edge,3.47,sand||'#d8bb83');
    stroke(edge,2.77,rock||'#8b7350',.73);
  }
  stroke(channel,15.48,'#4c462e',.84);
  stroke(channel,14.96,'#6e9281');
  stroke(channel,14.38,water);
  stroke(channel,14.36,'#66c5b3',.4);
  stroke(channel,13.08,water,.42);
  stroke(channel,11.6,'#1c605c',.13);
  if(zoom>1.05){
    stroke(edge,1.86,foam||'#d6e4bb',.26);
    c.setLineDash([2.24,2.58,1.05,5.42,.91,1.38]);
    stroke(edge,.34,'#ebf8d0',.36);
  }
  c.restore();
}

// At the mouth the same fine marks continue onto the bay. A handful of
// uneven filaments fan out into the current. No opaque wedge or end cap.
export function currentFan(c,run){
  const section=outletSections(run);
  const offset=(i,w)=>{
    const p=section[i];
    return [p.x-p.ty*w,p.y+p.tx*w];
  };
  c.save();c.lineCap='round';
  const p=section[12];
  const wash=c.createRadialGradient(p.x,p.y,0,p.x,p.y,8);
  wash.addColorStop(0,'#58b4a434');wash.addColorStop(1,'#58b4a400');
  c.fillStyle=wash;c.fillRect(p.x-8,p.y-8,16,16);
  for(let j=0;j<19;j++){
    const i=2+(j*23)%24,l=2+j%4;
    const d=4.28*Math.sin(j*13.92),start=offset(i,d),end=offset(i+l,d*(1+l*.078));
    c.beginPath();c.moveTo(...start);
    c.quadraticCurveTo(...offset(i+1,d+.42),...end);
    c.strokeStyle=j%3?'#b0ead7':'#ffefcb';c.globalAlpha=.09+.15*Math.cos(i*7)**2;
    c.lineWidth=.094+.128*Math.sin(j*1.8)**2;c.stroke();
  }
  c.restore();
}
