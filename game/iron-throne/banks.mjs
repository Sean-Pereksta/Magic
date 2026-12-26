import { channelWidening } from './river-paint.mjs';
import { bankHeight } from './coast-field.mjs';
import { paintFrame, shadow } from './painted.mjs';

const variation=(x,y)=>{const n=Math.sin(x*42.137+y*8.378)*8915;return n-Math.floor(n);};
const nearMouth=(p,mouths)=>mouths.some(run=>{
  const end=run.points.at(-1);
  return (p.x-end.x)**2+(p.y-end.y)**2<11**2;
});
function facet(c,color,a,b,h1,h2,top,bottom){
  c.fillStyle=color;c.beginPath();c.moveTo(a.x,a.y+h1*top);c.lineTo(b.x,b.y+h2*top);
  c.lineTo(b.x,b.y+h2*bottom);c.lineTo(a.x,a.y+h1*bottom);c.closePath();c.fill();
}
function stroke(c,a,b,h1,h2,offset,ink,width){
  c.beginPath();c.moveTo(a.x,a.y+h1*offset);c.lineTo(b.x,b.y+h2*offset);
  c.lineWidth=width;c.strokeStyle=ink;c.stroke();
}

export function bankRuns(field,tiles,mouths){
  const result=[];
  for(const tile of tiles)for(const run of field.lines.get(tile.id)||[]){
    const active=run.map((p,i)=>{
      const r=variation(p.x,p.y);
      const exposure=i%4===0?field.exposureAt(p.x+p.nx*5,p.y+p.ny*5).exposure:0;
      return {...p,r,exposure,height:bankHeight(p),mouth:nearMouth(p,mouths)};
    });
    result.push(active);
  }
  return result;
}
export function drawBanks(c,runs,art,zoom,pitch,docks=[],paints=[]){
  if(zoom<.48)return;
  c.save();c.lineCap='round';c.lineJoin='round';
  const rocks=[],detailed=!!art?.limestone;
  // Finish every cut face before placing a single foreground rock. A later
  // tile must never cut a vertical stripe through its neighbour's boulder.
  for(const line of runs){
    for(let i=1;i<line.length;i++){
      const a=line[i-1],b=line[i];
      if(a.mouth||b.mouth||docks.some(d=>!d.river&&Math.abs(d.body.x-a.x)<d.body.rx*.91&&Math.abs(d.body.y-a.y)<d.body.ry+2))continue;
      const rock=a.kind==='rock',sand=a.kind==='sand';
      const h1=a.height*.79/pitch,h2=b.height*.79/pitch;
      // When a cliff turns away, taper the toe shadow into the water.
      // A fixed-width segment produces dark stubs on a near-vertical shore.
      if(h1+h2>.45){
        const foot=Math.min(1,(h1+h2-.45)*.22);
        stroke(c,a,b,h1,h2,.98,'#0524256a',(rock?1.68:1.1)*foot);
        facet(c,paints[rock?1:0]||(rock?'#77674e':'#b48449'),a,b,h1,h2,-.29,1);
        facet(c,a.r>.48?'#35251436':'#513e2040',a,b,h1,h2,-.2,.97);
        stroke(c,a,b,h1,h2,.93,'#3a37275c',.46*foot);
      }
      if(!art?.shoreline||zoom<.86)continue;
      const x=a.x+a.nx*.85,y=a.y+h1+a.ny*.73;
      if(rock&&i%2===1||!rock&&i%3===1&&a.r>(sand?.79:.23)){
        const size=(rock?11.6:sand?4.2:7.9)*(.63+a.r*.72);
        let frame=sand?'reeds':rock&&a.nx>.12?'cliff':a.ny>.13&&a.r>.43?'ledge':'stones';
        if(detailed){
          if(rock)frame=a.r<.23?'boulder':a.r<.48?'spur':a.nx>.24?'roots':a.nx<-.32?'escarpment':'cliff';
          else if(!sand)frame=a.r>.86?'boulder':a.nx>.18&&a.r>.57?'roots':a.r>.53?'shale':'gravel';
        }
        rocks.push({x,y,frame,size});
      }
      if(detailed&&i%2===0&&(rock||a.r>.47)){
        const step=1.08+a.r*1.79;
        rocks.push({frame:a.r>.73?'shale':'boulder',x:x+step*a.nx,y:y+step*a.ny,size:1.3+a.r*3.6});
      }
      if(detailed&&i%3===2&&a.r>.35&&!sand){
        rocks.push({x:x-a.nx*3.8,y:a.y-3.8*a.ny,frame:a.r>.82?'scrub':'tussock',size:2.14+a.r*3.74});
      }
    }
  }
  for(const {x,y,size,frame} of rocks.sort((a,b)=>a.y-b.y)){
    shadow(c,x+.45,y+.14,size*.59,size*.138,'#152d1fc6');
    paintFrame(c,art,frame,x,y,size,pitch);
  }
  c.restore();
}
export function seaWash(c,runs,docks,zoom,phase){
  if(zoom<1.18)return;
  c.save();c.lineCap='round';
  for(const run of runs)for(let i=0;i<run.length;i+=4){
    const p=run[i];
    if(p.mouth||p.exposure<.28)continue;
    if(docks.some(d=>Math.hypot(d.x-p.x,d.y-p.y)<d.width*.56))continue;
    const crest=.5+.5*Math.sin(phase*1.26+p.x*.14+p.y*.065);
    const rise=1.1+crest*1.25+p.height;
    const x=p.x+p.nx*rise,y=p.y+p.ny*rise;
    const w=1.5+p.r*4;
    c.globalAlpha=Math.min(.78,p.exposure*(.33+crest*.62));
    c.beginPath();c.moveTo(x-p.ny*w,y+p.nx*w);
    c.quadraticCurveTo(x+p.nx*1.1,y+p.ny*1.1,x+p.ny*w,y-p.nx*w);
    c.strokeStyle='#e2fff4';c.lineWidth=.24+crest*.35;c.stroke();
  }
  c.restore();
}

// Banks use the channel centreline that already drives the current and the
// bridge intersections. The cut bank faces the viewer, the gravel bar recedes.
export function riverBanks(c,runs,art,zoom,pitch,crossings=new Set(),verges=null){
  if(zoom<1.16||!art?.shoreline)return;
  const rocks=[];
  for(const run of runs){
    const line=run.points,crossing=crossings.has(run.tileId)&&line.length>25;
    for(const side of [-1,1])for(let i=2;i<line.length-1;i+=3){
      const a=line[i-1],b=line[i+1],p=line[i],dx=b.x-a.x,dy=b.y-a.y,l=Math.hypot(dx,dy)||1;
      const r=variation(p.x+side,p.y);
      const end=run.mouth?Math.hypot(line.at(-1).x-p.x,line.at(-1).y-p.y):100;
      if(end<5||r<.21)continue;
      const nx=-side*dy/l,ny=side*dx/l;
      const high=ny<.1&&r>.58;
      const size=(high?8.2:r>.75?5.7:3.7)*(.63+.63*r);
      const dist=7.38+channelWidening(crossing,i,line.length)+(ny>0?size*.29:0)+(end<12?.64:0);
      const x=p.x+nx*dist,y=p.y+ny*dist;
      // Do not bury a bridge abutment under the cut bank. The same
      // clearance is used on the painted lane and around its approaches.
      if(verges?.overlaps(x,y-size*.27/pitch,size*.51+2,size*.42/pitch+1.4))continue;
      const frame=art.limestone?(high?(nx<0?'roots':'escarpment'):r>.76?'boulder':r>.42?'gravel':'shale'):'stones';
      rocks.push({x,y:y+.63,frame,size});
      if(art.limestone&&high&&end>10)rocks.push({x:x+nx*3.4,y:y+ny*3.4,frame:'scrub',size:size*.68});
    }
  }
  for(const {x,y,size,frame} of rocks.sort((a,b)=>a.y-b.y)){
    shadow(c,x+.39,y+.21,size*.61,size*.18,'#102824a7');
    paintFrame(c,art,frame,x,y,size,pitch);
  }
}

// An isolated river node on an imported or partially explored map still
// supplies a working bank. Match its stone fringe to the connected streams.
export function drawSprings(c,springs,art,water,zoom,pitch){
  if(!water)return;
  for(const spring of springs){
    const ring=[];
    for(let i=0;i<24;i++){
      const a=i*Math.PI/12,r=10.8+Math.sin(a*3+spring.x)*.83+.79*Math.cos(5*a+spring.y);
      ring.push({x:spring.x+Math.cos(a)*r,y:spring.y+Math.sin(a)*r});
    }
    c.save();c.lineJoin='round';c.beginPath();
    for(const p of ring)c.lineTo(p.x,p.y);
    c.closePath();c.fillStyle=water;c.fill();
    for(const [width,color] of [[2.74,'#72654190'],[1.38,'#dbc192'],[.46,'#f8eac6']]){
      c.lineWidth=width;c.strokeStyle=color;c.stroke();
    }
    if(zoom>1.1)for(let i=0;i<ring.length;i+=2){
      const p=ring[i],r=variation(p.y,p.x);
      shadow(c,p.x+.3,p.y+.48,2.23,.67);
      paintFrame(c,art,i%6===0?'gravel':r>.6?'shale':'boulder',p.x,p.y+.71,2.6+4*r,pitch);
    }
    c.restore();
  }
}
