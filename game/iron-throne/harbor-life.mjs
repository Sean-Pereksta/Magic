// Rigid-body heave and roll at the waterline. Fetch comes from the same
// coastline field as the foam. These poses never touch units or hit tests.
export function hullPose(x,y,size,exposure,time){
  const scale=(.27+.73*Math.min(1,Math.max(0,exposure)))*size/33;
  const a=1.72*time+.047*x-.036*y,b=2.61*time+.095*x+.041*y;
  const heave=(.63*Math.sin(a)+.21*Math.sin(b))*scale;
  const roll=(.019*Math.cos(a)+.008*Math.cos(b))*scale;
  return {heave,roll};
}

// A gull follows a banking ellipse above the seaward side of the quay.
// Its body turns with the path tangent. A separate wrist beat folds each
// primary on the upstroke. The projected wings shorten as they rise.
export function gullPose(d,index,time){
  const seed=d.t.q*3.23+d.t.r*.49,span=d.width;
  const angle=.36*time+seed+index*.51+.07*Math.sin(.57*time+seed+index);
  const across=span*(.34+.08*index),away=span*(.154+.036*index);
  const u=across*Math.cos(angle),v=away*Math.sin(angle)+span*.33;
  const du=-across*Math.sin(angle),dv=away*Math.cos(angle);
  const x=d.x+u*d.ny+v*d.nx,y=d.y-u*d.nx+v*d.ny;
  const dx=du*d.ny+dv*d.nx,dy=-du*d.nx+dv*d.ny;
  const effort=Math.max(0,Math.sin(angle*3+index*.8));
  const beat=11.1*time+1.7*index+seed;
  const bank=Math.min(.63,.18+1.1*Math.cos(angle)**4);
  const wing=.11+effort*.8*Math.sin(beat),wrist=wing-.25-.45*effort*Math.cos(beat);
  return {x,y,heading:Math.atan2(dy,dx),height:6+index*1.6+1.13*Math.cos(angle*2)+.18*Math.sin(beat),
    bank,wing,wrist,length:Math.min(2.1,1.12+span*.01)-.13*index};
}

function gull(c,pose,pitch,shadow){
  const {x,y,height,heading,length,wing,wrist,bank}=pose;
  const co=Math.cos(heading),sn=Math.sin(heading);
  const project=(a,b,z=0)=>[a*co-b*sn,pitch*(a*sn+b*co)-(shadow?0:z)*.638];
  c.save();c.translate(x+(shadow?height*.29:0),y+(shadow?height*.18:-height)/pitch);
  c.scale(length,length/pitch);
  c.lineJoin='round';c.lineWidth=.082;
  c.strokeStyle='#263233';c.fillStyle=shadow?'#021a1b':'#fff4da';
  for(const side of [-1,1]){
    const a=wing+bank*side,b=wrist+bank*side;
    const elbow=side*.51*Math.cos(a),rise=.51*Math.sin(a);
    const tip=elbow+side*.58*Math.cos(b),end=rise+.58*Math.sin(b);
    c.beginPath();
    c.moveTo(...project(-.16,0));
    c.lineTo(...project(-.075,elbow,rise));
    c.lineTo(...project(-.31,tip,end));
    c.quadraticCurveTo(...project(.21,elbow,rise),...project(.16,0));
    c.closePath();c.fill();if(!shadow)c.stroke();
  }
  c.beginPath();c.moveTo(...project(-.35,-.087));c.lineTo(...project(-.2,0));
  c.lineTo(...project(-.35,.09));c.quadraticCurveTo(...project(.47,.14),...project(.39,0));
  c.quadraticCurveTo(...project(.37,-.18),...project(-.35,-.087));
  c.closePath();c.fill();if(!shadow)c.stroke();c.restore();
}

export function gulls(c,shore,zoom,time){
  if(zoom<2.5||!shore.fronts?.length)return;
  const scale=c.getTransform();
  let available=2;
  for(const d of shore.fronts){
    if(!d.arcade||d.river||d.width<45||d.t.fog&&d.t.fog!=='visible')continue;
    const x=d.x*scale.a+scale.e,y=d.y*scale.d+scale.f,extent=d.width*scale.a*.9;
    if(x<-extent||y<-extent||x>c.canvas.width+extent||y>c.canvas.height+extent)continue;
    const poses=[gullPose(d,0,time),gullPose(d,1,time)];
    c.save();c.globalAlpha=.27;
    if(shore.sea)c.clip(shore.sea,'evenodd');
    for(const p of poses)gull(c,p,d.pitch,true);
    c.restore();
    for(const p of poses)gull(c,p,d.pitch,false);
    if(--available===0)return;
  }
}
