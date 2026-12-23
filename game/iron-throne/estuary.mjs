// Distances count back from the last shared river port. Sample the real bend,
// including its displacement, instead of drawing a straight wedge over it.
export function outletSections(run){
  const points=run.points,port=points.at(-1),a=run.edge*Math.PI/3;
  const u=Math.cos(a),v=Math.sin(a);
  let n=points.length-1,p=port,d=0;
  const sections=[];
  for(let k=32;k>=0;k--){
    const dist=18-k;
    while(n>0&&d<dist){
      const q=points[--n];
      d+=Math.hypot(p.x-q.x,p.y-q.y);p=q;
    }
    let x,y,tx=u,ty=v;
    if(dist<=0){x=port.x-dist*u;y=port.y-dist*v;}
    else{
      const q=points[n+1],len=Math.hypot(q.x-p.x,q.y-p.y)||1;
      tx=(q.x-p.x)/len;ty=(q.y-p.y)/len;
      x=p.x+tx*(d-dist);y=p.y+ty*(d-dist);
    }
    const flare=Math.max(0,(13-dist)/14);
    const w=4.56+4.5*flare*flare/(.87+.54*flare);
    sections.push({x,y,tx,ty,w,dist});
  }
  return sections.reverse();
}
function bank(s,side,extra=0){
  const w=side*(s.w+extra);
  return [s.x-s.ty*w,s.y+s.tx*w];
}
function channel(sections,width,inner){
  const path=new Path2D();
  for(const side of [-1,1]){
    for(let k=0;k<sections.length;k++){
      const i=side<0?k:sections.length-1-k;
      path.lineTo(...bank(sections[i],side,width));
    }
  }
  // Keep each translucent bank on its own side of the approaching river.
  // Stacking the sand, gravel and shallows across the *whole* channel
  // introduces a bright stripe before the deep blue wash reaches opacity.
  // The inner cutout closes once the next, narrower wash is fully opaque.
  if(inner!=null){
    for(const side of [1,-1]){
      for(let k=0;k<=9;k++){
        const i=side>0?k:9-k,s=sections[i];
        path.lineTo(...bank(s,side,inner-.15));
      }
    }
  }
  path.closePath();return path;
}

export function paintEstuary(c,run){
  const sections=outletSections(run),a=sections[0],b=sections.at(-1);
  function wash(width,stops,inner){
    const paint=c.createLinearGradient(a.x,a.y,b.x,b.y);
    for(const [at,color] of stops)paint.addColorStop(at,color);
    c.fillStyle=paint;c.fill(channel(sections,width,inner));
  }
  c.save();
  // Let the ocean's own texture show through the spreading plume. The
  // narrowing landward end blends with the shallow edges of the river.
  wash(1.35,[[0,'#cdb17900'],[.19,'#d4b57bec'],[.335,'#fae0ad'],[.403,'#ffd79500'],[1,'#ffd79500']],.56);
  wash(.56,[[0,'#dfd89300'],[.18,'#936f4dde'],[.344,'#c5aa7e'],[.41,'#a4855e00'],[1,'#a4855e00']],.1);
  wash(.1,[[0,'#78cfb900'],[.183,'#a2e3cb'],[.366,'#a9f3d7'],[.485,'#6bdec790'],[.895,'#54d1b800']],-.55);
  wash(-.55,[[0,'#62cbbb00'],[.18,'#51bcb4'],[.35,'#4cc0b5'],[.48,'#41caccab'],[.84,'#26adb600']],-1.28);
  wash(-1.28,[[0,'#229ca000'],[.21,'#269d9e'],[.36,'#24a9ab'],[.49,'#28b1b5a2'],[1,'#25aab400']],-2.18);
  wash(-2.18,[[0,'#13788300'],[.2,'#14828c'],[.345,'#13939c'],[.536,'#1195a480'],[1,'#147f9800']]);
  wash(-3.16,[[0,'#12667400'],[.22,'#10798391'],[.4,'#107b8d73'],[.682,'#17879800']]);
  let seed=run.edge*719+Math.round(a.x*37+a.y*11);
  const rand=()=>((seed=Math.imul(seed,1664525)+1013904223)>>>0)/4294967296;
  c.lineCap='round';
  for(const side of [-1,1]){
    for(let i=4;i<=13;i++){
      const s=sections[i];
      const [x,y]=bank(s,side,.4+rand()*.83),r=.19+rand()*.8;
      for(const [off,scale,color] of [[.24,1.16,'#524a3880'],[0,1,'#847258'],[-.15,.78,'#c0a87d'],[-.29,.47,'#fce2b1']]){
        c.fillStyle=color;c.beginPath();c.ellipse(x+off,y+off,r*scale,r*scale*.75,rand()*1.5,0,Math.PI*2);c.fill();
      }
    }
    for(let j=0;j<46;j++){
      const i=4+Math.floor(rand()*22),s=sections[i],t=sections[i+1];
      const w=-.1-rand()*(s.w-.12),[x,y]=bank(s,side,w);
      c.beginPath();c.moveTo(x,y);c.lineTo(...bank(t,side,w-.25+rand()*.5));
      c.lineWidth=.105+rand()*.23;c.globalAlpha=(.12+rand()*.44)*Math.min(1,(26-i)/10);
      c.strokeStyle=rand()>.2?'#dcffff':'#0a7886';c.stroke();
    }
    c.globalAlpha=1;
  }
  c.restore();
}

