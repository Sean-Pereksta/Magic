// A small periodic light field displaces the *existing* painted wave crests.
// Its neutral pixels stay transparent, keeping the high-frequency ocean detail
// and the shallows in the cached base. No pixel reads from the game canvas.
const tau=Math.PI*2;
function waveLight(source){
  const tile=document.createElement('canvas');
  const w=tile.width=320,h=tile.height=Math.round(320*source.height/source.width);
  const c=tile.getContext('2d',{willReadFrequently:true});
  c.drawImage(source,0,0,w,h);
  const image=c.getImageData(0,0,w,h),rgba=image.data,light=new Uint8Array(w*h);
  const waves=new Float32Array(light.length*4);
  for(let i=0;i<light.length;i++){
    light[i]=rgba[i*4+1];
    const u=(i%w)*tau/w,v=Math.floor(i/w)*tau/h;
    waves[4*i]=Math.sin(3*u+7*v);waves[4*i+1]=Math.cos(3*u+7*v);
    waves[4*i+2]=Math.sin(11*u-5*v);waves[4*i+3]=Math.cos(11*u-5*v);
  }
  const pattern=c.createPattern(tile,'repeat');
  // A CanvasPattern can snapshot its source. Refresh after each light pass.
  const transform=new DOMMatrix().scale(source.width*.205/w,source.height*.162/h);
  return (ctx,time)=>{
    const a=Math.cos(1.84*time),b=Math.sin(1.84*time);
    const d=Math.cos(2.57*time),e=Math.sin(2.57*time);
    for(let i=0;i<light.length;i++){
      const k=i*4,x=i%w,y=(i-x)/w;
      const swell=waves[k]*a+waves[k+1]*b,chop=waves[k+2]*d+waves[k+3]*e;
      const dx=(x+w+1.85*swell+.9*chop)%w,dy=(y+h+1.45*swell-.79*chop)%h;
      const left=dx|0,top=dy|0,right=left===w-1?0:left+1,next=(top===h-1?0:top+1)*w;
      const frac=dx-left,fy=dy-top;
      const value=(light[top*w+left]*(1-frac)+light[top*w+right]*frac)*(1-fy)
        +(light[next+left]*(1-frac)+light[next+right]*frac)*fy;
      const delta=value-light[i]+(swell-chop)*(2+value*.048);
      rgba[k]=delta>0?142:1;rgba[k+1]=delta>0?247:31;rgba[k+2]=delta>0?241:62;
      rgba[k+3]=Math.min(125,Math.abs(delta)*(delta>0?1.35:1.9));
    }
    c.putImageData(image,0,0);
    const sheen=ctx.createPattern(tile,'repeat')||pattern;
    sheen.setTransform(transform);
    return sheen;
  };
}

function streamPath(points,shift){
  const path=new Path2D();
  for(let i=0;i<points.length;i++){
    const here=points[i],before=points[i-1]||here,after=points[i+1]||here;
    const dx=after.x-before.x,dy=after.y-before.y,n=Math.hypot(dx,dy)||1;
    path.lineTo(here.x-dy*shift/n,here.y+dx*shift/n);
  }
  return path;
}
const bands=[
  [-2.65,[.55,5,1.75,8,1.25,3,1,7],3.1,.27,'#cdfbedad'],
  [-1,[3,6,1.7,12,1,8],4,.38,'#bbf3f09c'],
  [.72,[2.4,5,3.3,8,.8,6],4.75,.38,'#73dfd29c'],
  [2.23,[.65,7,1.4,8,1,5,2.8,7],3.5,.27,'#def9eca8']
];

function surfaceBuffer(layer,w,h){
  layer??=document.createElement('canvas');
  if(layer.width!==w||layer.height!==h){layer.width=w;layer.height=h;}
  return layer;
}
function snapshot(canvas,target){
  const ctx=target.getContext('2d');
  ctx.globalCompositeOperation='copy';ctx.drawImage(canvas,0,0);
  ctx.globalCompositeOperation='source-over';
  return ctx;
}

// Composite the changing water between terrain and all occluders. A cached
// idle frame does not run pathfinding, scatter sprites or touch hit targets.
export class WaterMotion{
  stop(){
    if(this.timer)clearTimeout(this.timer);
    if(this.frame)cancelAnimationFrame(this.frame);
    this.frame=this.timer=null;
  }
  begin(c,shore,zoom){
    this.stop();
    const {width,height}=c.canvas;
    this.matrix=c.getTransform();
    this.c=c;this.shore=shore;this.zoom=zoom;this.particles=[];
    this.lower=surfaceBuffer(this.lower,width,height);
    this.upper=surfaceBuffer(this.upper,width,height);
    this.ground=snapshot(c.canvas,this.lower);
    c.save();c.resetTransform();c.clearRect(0,0,width,height);c.restore();
    if(this.runs!==shore.runs){
      this.runs=shore.runs;
      this.streams=this.runs.map(run=>({run,lines:bands.map(([shift])=>streamPath(run.points,shift))}));
    }
    return this;
  }
  // The same cached frame can carry tiny foreground effects. Keep their
  // local coordinates so the camera and device scaling remain identical.
  addParticles(c,paint){
    this.particles.push({matrix:c.getTransform(),paint});
  }
  finish(){
    snapshot(this.c.canvas,this.upper);
    this.show(performance.now());
  }
  show(now){
    const c=this.c,shore=this.shore,canvas=c.canvas;
    if(canvas.width!==this.upper.width||canvas.height!==this.upper.height)return;
    const t=now*.001;
    c.save();c.resetTransform();c.drawImage(this.lower,0,0);c.setTransform(this.matrix);
    c.lineCap='round';c.lineJoin='round';
    if(shore.sea&&shore.surface){
      this.light??=waveLight(shore.surface);
      c.save();c.clip(shore.sea,'evenodd');
      c.fillStyle=this.light(c,t);c.fill(shore.sea,'evenodd');
      // Thin foam advances and recedes just inside the shoals. Leave an
      // opening at every estuary, where the current is moving out to sea.
      if(this.zoom>1){
        if(this.gaps!==shore.mouths){
          this.gaps=shore.mouths;this.breaks=new Path2D();
          this.breaks.rect(-1000,-1000,20000,20000);
          for(const run of this.gaps){
            const {x,y}=run.points.at(-1);
            this.breaks.moveTo(x+10.6,y);this.breaks.arc(x,y,10.6,0,tau);
          }
        }
        if(shore.mouths.length)c.clip(this.breaks,'evenodd');
        c.strokeStyle=shore.paints?.[2]||'#e3fff8';
        c.globalAlpha=.14+.09*Math.sin(t*2);
        c.lineWidth=6.3+2.1*Math.sin(t*2);
        c.setLineDash([4.8,1.1,1.9,.7,6.1,2.2]);c.lineDashOffset=-t*.55;
        c.stroke(shore.surf);
      }
      c.restore();
    }
    for(const {run,lines} of this.streams){
      for(let i=0;i<bands.length;i++){
        const [,dash,speed,width,color]=bands[i];
        c.lineDashOffset=run.offset-t*speed;c.setLineDash(dash);
        c.strokeStyle=color;c.lineWidth=width;c.stroke(lines[i]);
      }
    }
    c.restore();
    c.save();c.resetTransform();c.drawImage(this.upper,0,0);c.restore();
    for(const {matrix,paint} of this.particles){
      c.save();c.setTransform(matrix);paint(c,now);c.restore();
    }
    if(document.hidden||!canvas.isConnected||!canvas.clientWidth)return;
    const elapsed=performance.now()-now;
    this.timer=setTimeout(()=>{
      this.timer=null;
      if(document.hidden||!canvas.isConnected||!canvas.clientWidth)return;
      this.frame=requestAnimationFrame(time=>{this.frame=null;this.show(time);});
    },Math.max(8,(canvas.width*canvas.height>2500000?57:39)-elapsed));
  }
}

