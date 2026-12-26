import { drawDistricts, extension } from './districts.mjs';
import { paintFrame, pennant, shadow, FRAMES } from './painted.mjs';
import { charge, livery } from './armorial.mjs';
export { waterfronts } from './waterfront-plan.mjs';

// Reflection flecks are discrete brush marks with a diminishing envelope.
// The structure itself is never distorted or shifted.
export function reflection(c,x,y,w,height,color,phase,brightness=1){
  c.save();c.lineCap='round';c.strokeStyle=color;
  for(let i=0;i<34;i++){
    const u=i/34,osc=Math.sin(i*23.4+x*.7+phase*1.28);
    const dx=(.14+.24*u)*w*osc,dw=w*(.09+.24*Math.cos(i*1.8+phase)**2)*(1-u*.6);
    const ay=y+u*height+Math.sin(i*3.1+phase)*.31;
    c.globalAlpha=Math.min(1,brightness*(1-u)**.61*(.32+.56*Math.sin(i*45.4+phase*.55)**2));
    c.beginPath();c.moveTo(x+dx-dw,ay);c.lineTo(x+dx+dw,ay+.26*osc);
    c.lineWidth=Math.max(.115,.039*w*(1.34-u*.71));c.stroke();
    const side=i%2?1:-1,sz=dw*(.18+.38*Math.sin(i*6.9)**2);
    c.globalAlpha*=.83;c.beginPath();c.moveTo(x+dx+side*dw*1.4,ay+.09);
    c.lineTo(x+dx+side*(dw*1.4+sz),ay+.16);c.stroke();
  }
  c.restore();
}
// Broken reflections of the actual roofline, lit stone and wet pilings.
// Sample narrow bands once per camera position. The moving points of light
// are a separate pass over the same waterline.
function quayReflection(c,d,image){
  const w=d.width;
  c.save();c.translate(d.x,d.y);c.scale(w,w/d.pitch);
  for(let i=0;i<66;i++){
    const u=i/66,warp=Math.sin(i*2.28)*.005+Math.sin(i*5.68)*.012*u;
    const sourceY=470-Math.floor((u+.03*Math.sin(i*5.3))*429);
    c.globalAlpha=.46*(1-u)**.94*(.68+.32*Math.sin(i*4.3));
    c.drawImage(image,72,sourceY,2012,9,-.471+warp,.009+u*.208,.932,.0038);
  }
  c.restore();
}
export function portShadows(c,docks,zoom,art){
  for(const d of docks.values()){
    if(d.river)continue;
    const w=d.width;
    if(d.arcade&&d.style==='south'&&art?.westmere&&zoom>=2)quayReflection(c,d,art.westmere);
    for(const {x,y} of d.lights)shadow(c,x,y+w*.017,w*.115,w*.136,'#01191df5');
    for(const {x,y} of d.posts)shadow(c,x+.35,y,w*.105,w*.052,'#011617ec');
  }
}
export function portLights(c,docks,zoom,phase){
  if(zoom<1.2)return;
  for(const d of docks.values()){
    if(d.river)continue;
    const w=d.width,big=d.arcade;
    d.lights.forEach(({x,y},i)=>{
      const reach=d.ny<-.4?-.103:.211;
      reflection(c,x,y,w*(big?.044:.071),w*reach*(1+.26*Math.sin(i*6.89)),i%2?'#ffbe54':'#ffdf88',phase+i,1.64);
      if(zoom>2)reflection(c,x,y,w*.019,w*reach*.71,'#ffe87a',phase+i*.5,1.45);
    });
    d.posts.forEach(({x,y},i)=>{
      ripples(c,x,y,w*(big?.062:.097),phase+i*.47);
      if(zoom>2.4)reflection(c,x,y,w*.048,w*(d.ny<0?-.117:.131),i%2?'#3a1f0e':'#dd9d4c',phase+i*.21,1.05);
    });
  }
}
export function ripples(c,x,y,r,time){
  c.save();c.strokeStyle='#c3f7df';c.lineWidth=.24;c.lineCap='round';
  for(let i=0;i<3;i++){
    const t=(time*.24+i/3)%1;
    c.globalAlpha=.64*(1-t);
    c.beginPath();c.ellipse(x,y,r*(.51+t*.73),r*(.14+.19*t),0,.2+i*.18,Math.PI-.2);c.stroke();
  }
  c.restore();
}
function gateHangings(c,art,d){
  c.save();c.scale(d.width/1774,d.width/1774);
  for(const [x,y,r] of [[727,660,19],[1049,660,19],[578,261,14],[775,261,14],[1011,261,14],[1188,261,14]]){
    c.beginPath();c.moveTo(x-r,y-2*r);c.lineTo(x+r,y-2*r);c.lineTo(x+r,y+1.72*r);
    c.lineTo(x,y+2.43*r);c.lineTo(x-r,y+1.72*r);c.closePath();
    c.fillStyle=livery(d.house);c.fill();c.lineWidth=2.1;c.strokeStyle='#efc159';c.stroke();
    charge(c,art,d.house,x,y,1.08*r);
  }
  c.restore();
}

function seasideTown(c,d,art){
  const w=d.width,v=d.view;
  if(d.style==='south'){
    // Blend the shadows in the recess and the actual ocean under the arcade.
    const shade=c.createLinearGradient(0,.127*w,0,.322*w);
    shade.addColorStop(0,'#031615');shade.addColorStop(.48,'#062729');
    shade.addColorStop(.81,'#0b363810');shade.addColorStop(1,'#0b363800');
    c.fillStyle=shade;c.beginPath();c.moveTo(.076*w,.303*w);
    c.lineTo(.075*w,.188*w);c.quadraticCurveTo(.5*w,.094*w,.917*w,.176*w);
    c.lineTo(.92*w,.323*w);c.closePath();c.fill();
  }
  paintFrame(c,art,v.frame,.5*w,d.style==='south'?.216*w:0,w);
  if(d.style==='north')gateHangings(c,art,d);
  drawDistricts(c,art,d.t,d.house,.5*w,v.height*w,w,v.towers);
  if(art.guilds&&(d.harbor>=2||d.level>=3)){
    const [x,y,height]=v.beacon,h=height*(d.harbor>2?1.22:1);
    extension(c,art,'harbor',d.house,x*w,y*w,h*.39*w,h*w);
  }
  if(d.yard){
    const [x,y,k]=v.yard;
    if(d.working||d.yard>1){
      const frame=(d.working?'yard':'dockyard')+d.yard;
      if(!paintFrame(c,art,frame,x*w,y*w,k*w))extension(c,art,'shipyard',d.house,x*w,y*w,k*w,k*.88*w);
    }
  }
}
function shipwright(c,d,art){
  const w=d.width,v=d.view;
  paintFrame(c,art,v.frame,.5*w,0,w);
  const [u,vp,r]=v.plot;
  const type=d.city||d.town?d.t.market||d.t.merchantGuild||d.city?'merchants':'cottages':
    (d.yard?d.working?'yard':'dockyard':'fisher')+Math.min(3,d.level);
  const size=w*r,x=w*u,y=w*vp;
  shadow(c,x,y-size*.085,size*.58,size*.162,'#231605ee');
  paintFrame(c,art,type,x,y,size);
}
export function hasWaterfront(art,d){
  if(!d)return false;
  const ready=art?.[FRAMES[d.view.frame][0]];
  // Request the upper and lower plate together so a pier is never shown alone.
  const workshop=d.yard&&!d.working?'yards':'shipwrights';
  const top=d.arcade?!d.working&&d.yard<2||art?.[workshop]:d.city||d.town?art?.quayside:art?.[workshop];
  return !!(ready&&top);
}
export function drawWaterfront(c,d,art,zoom){
  if(!hasWaterfront(art,d))return;
  const w=d.width,{view:v,flip}=d;
  c.save();c.translate(d.x,d.y);c.scale(flip?-1:1,1/d.pitch);
  c.translate(-w*v.anchor[0],-w*v.anchor[1]);
  const [a,b,h,k]=v.shade;
  shadow(c,w*a+w*.017,w*b+w*.038,w*h,w*k,'#211a0acf');
  if(d.arcade)seasideTown(c,d,art);
  else shipwright(c,d,art);
  if(d.t.project&&!d.city){
    const {remaining,total}=d.t.project;
    const progress=Math.max(0,Math.min(1,1-remaining/Math.max(1,total)));
    const [x,y]=v.plot||v.beacon;
    extension(c,art,'works'+Math.min(2,Math.floor(3*progress)),d.house,(x-.09)*w,y*w,.351*w,.301*w);
    const height=Math.min(w*.1,Math.max(1.5,6/zoom));
    c.fillStyle='#102c2b';c.beginPath();c.roundRect((x-.2)*w,y*w,.4*w,height,.39*height);c.fill();
    c.fillStyle='#f0ba49';c.fillRect((x-.185)*w,y*w+height*.25,.37*w*Math.max(.055,progress),height*.5);
  }
  if((d.city||d.town)&&d.house){
    const [u,r,j]=v.standard||[v.plot[0]+.168,v.plot[1]-.38,.239];
    // The fabric never reverses a House device or its wind direction.
    c.translate(w*u,w*r);
    if(flip)c.scale(-1,1);
    pennant(c,0,0,w*j,d.house);
  }
  c.restore();
}
