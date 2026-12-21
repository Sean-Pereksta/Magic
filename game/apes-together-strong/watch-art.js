/* Garrison turnarounds. Bearings use the same eight headings as the apes.
   The four uniforms carry their rifles at rest, then shoulder them on aim.
   Shields, tools, sidearms, radios and launchers keep their equipment art. */
(()=>{
'use strict';
const atRest=[
 [[90,15,129,290,63],[332,14,133,293,59],[573,13,111,294,49],[805,14,111,291,49],[1034,14,129,289,66]],
 [[88,325,132,294,66],[330,325,138,295,61],[564,326,129,295,57],[801,325,121,295,54],[1034,325,134,293,67]],
 [[73,638,168,294,80],[323,638,164,295,67],[564,638,150,295,55],[797,638,142,294,60],[1016,638,160,291,84]],
 [[77,952,154,293,75],[322,951,162,296,66],[559,952,138,295,61],[793,952,132,295,61],[1028,951,147,293,71]]
];
const shouldered=[
 [[56,16,147,289,73],[287,17,191,291,72],[532,19,207,290,69],[781,18,195,289,59],[1033,18,151,287,76]],
 [[49,324,153,295,76],[284,323,196,298,73],[526,326,215,296,76],[776,328,202,294,64],[1033,325,155,295,77]],
 [[47,633,156,299,78],[278,634,205,299,77],[527,634,216,301,74],[776,635,195,299,64],[1032,633,157,298,79]],
 [[46,948,155,296,78],[274,948,210,297,81],[519,949,220,298,82],[772,951,201,295,69],[1034,948,163,296,81]]
];
const specialists=[
 [[76,22,137,285,70],[328,21,128,288,62],[576,20,117,289,44],[810,21,118,288,65],[1043,21,135,285,64]],
 [[75,320,139,296,71],[319,320,137,299,72],[570,318,120,301,51],[811,319,118,299,60],[1044,320,133,296,65]],
 [[75,634,142,298,73],[301,634,164,298,87],[541,634,156,298,78],[790,634,157,297,74],[1041,632,140,302,74]],
 [[59,946,170,292,86],[311,945,159,294,72],[554,946,140,292,58],[790,946,147,294,68],[1024,945,165,292,78]]
];
const jobs={guard:0,medic:1,engineer:2,shield:3};
const rows=['canopy','reed','frost','slate','ash','orchard','bamboo'];
const special=new Set(['shield','mortar','engineer','spotter','medic','grenadier','bombardier','rotary']);
const leaders=new Set(['officer','leader','captain','commander']);
const scouts=new Set(['ranger','tracker','flanker','commando','sniper','scout']);
const brutes=new Set(['juggernaut','heavy','breacher']);
const cache=new Map(),PI=Math.PI;
const clamp=(n,a,b)=>Math.min(b,Math.max(a,n));
function getLook(a){
 if(a.eliteGuard||brutes.has(a.role)||a.kind==='machine')return 2;
 if(leaders.has(a.role))return 0;
 if(scouts.has(a.role)||a.kind==='sniper')return 3;
 return 1;
}
function boot(c,f,i,width,swing=0){
 const sole=f.boots?.[i];
 if(!sole)return;
 const unit=f.height/f.h;
 const x=(sole[0]-f.ox)*unit*width+swing,y=(sole[1]-f.floor)*unit;
 const radius=clamp(sole[2]*.61*unit*width,2.35,6.9);
 c.fillStyle='#0a0b08a6';c.beginPath();c.ellipse(x,y-.47,radius,1.21,0,0,2*PI);c.fill();
}
function fitBoots(f,id,index){
 f.boots=window.ATSVisualAssets?.manifest?.boots?.[id]?.[index];
 const depth=Math.max(f.boots?.[0]?.[1]||0,f.boots?.[1]?.[1]||0);
 f.floor=depth||f.h;
 f.trim=(f.h-f.floor)*f.height/f.h;
 return f;
}
function stride(c,f,look,col,phase,travel,still){
 const {im,x,y,w,h,ox}=f,side=[0,.73,1,.73,0][col];
 const W=look===2?1.06:1,unit=f.height/h;
 const hip=Math.floor(h*(f.shield?.849:f.regional?.743:.645)),hipY=(hip-h)*unit;
 const sway=still?0:Math.sin(phase*2*PI),pass=still?0:Math.cos(phase*2*PI);
 const shoulder=travel?Math.abs(sway)*(look===2?.86:1.32):0;
 const split=clamp(Math.round(ox),Math.ceil(w*.3),Math.floor(w*.65));
 // The near boot is drawn above the far boot. A passing leg bends only
 // below the knee, leaving the shoulder, weapon and hip rigidly together.
 for(const i of col>=3?[0,1]:[1,0]){
  const offset=i?split:0,d=i?1:-1,sw=i?w-split:split;
  const dx=(offset-ox)*unit*W,width=sw*unit*W;
  const swing=d*pass,step=Math.max(0,d*sway);
  const lift=step*(2.9+side*2.55)*(travel?.78+.22*travel.step:1);
  const px=swing*side*(f.shield?2.1:look===2?4.9:6.15);
  const kneeSlope=px*.47+side*step*2.4;
  const h1=Math.floor((h-hip)*.5),h2=h-hip-h1;
  const head=hipY-shoulder,mid=hipY*.5-lift*.3-shoulder*.52;
  const base=f.trim-lift;
  if(lift<1.05)boot(c,f,i,W,px);
  c.save();c.translate(dx,head);c.transform(1,0,kneeSlope/(mid-head),1,0,0);
  c.drawImage(im,x+offset,y+hip,sw,h1,0,0,width,mid-head+.6);c.restore();
  c.save();c.translate(dx+kneeSlope,mid);c.transform(1,0,(px-kneeSlope)/(base-mid),1,0,0);
  c.drawImage(im,x+offset,y+hip+h1,sw,h2,0,0,width,base-mid);c.restore();
 }
 c.drawImage(im,x,y,w,hip,-ox*unit*W,-f.height-shoulder,w*unit*W,hip*unit+.52);
}
function specialist(a,p,col){
 const job=jobs[a.role];
 if(job==null||a.frontier&&job===0||a.role==='guard'&&a.kind!=='pistol'||
    job!==3&&(p.state==='aim'||p.state==='fire'))return;
 const im=window.ATSVisualAssets?.get('province-specialists');
 if(!im)return;
 const key='special-'+job+'-'+col;
 const prev=cache.get(key);if(prev?.im===im)return prev;
 const [x,y,w,h,ox]=specialists[job][col];
 const f=fitBoots({im,x,y,w,h,ox,height:job===3?60:56,shield:job===3},'province-specialists',job*5+col);
 cache.set(key,f);return f;
}
function source(a,p,look,col){
 const assets=window.ATSVisualAssets;
 const row=rows.indexOf(a.frontier),aim=p.state==='aim'||p.state==='fire';
 // Regional scouts keep their characteristic camouflage. Officers, heavy
 // teams and other trained posts wear uniforms matched to their duties.
 const k=window.ATSUtil?.hash(a.id)||0;
 const regional=row>=0&&!leaders.has(a.role)&&!brutes.has(a.role)&&!a.eliteGuard&&
  (a.role==='tracker'||a.kind==='pistol'||look!==2&&k%5<2);
 const id=regional?'ascendant':aim?'province-aiming':'province-watchmen',im=assets?.get(id);
 if(!im)return null;
 const key=id+':'+(regional?row:look)+':'+col;
 const prev=cache.get(key);if(prev?.im===im)return prev;
 const frame=regional?assets.manifest.ascendant?.frames?.[25+5*row+col]:(aim?shouldered:atRest)[look][col];
 if(!frame)return null;
 const [x,y,w,h,ox=w*.5]=frame,height=regional?row===3?62:52:look===2?63:look===0?58:56;
 const f=fitBoots({im,x,y,w,h,ox,height,regional,key},id,(regional?row:look)*5+col);
 cache.set(key,f);return f;
}
function draw(r,c,a,p,fallen){
 if(!(a.role||a.siteId||a.frontier||Number.isFinite(a.homeX))||!window.ATSVisualAssets?.manifest?.march)return false;
 if(a.constructing||a.engineerJob||p.state==='radio'||p.state==='throw')return false;
 const look=getLook(a),col=[2,1,0,1,2,3,4,3][p.direction];
 const job=specialist(a,p,col);
 if(!job&&(special.has(a.role)||a.kind==='pistol'&&!a.frontier))return false;
 const f=job||source(a,p,look,col);
 if(!f)return false;
 const reduced=!!r.reducedMotion,step=!!p.stride&&!reduced&&!fallen;
 const moving=step&&p.stride.step>.1,s=clamp(1+(((window.ATSUtil.hash(a.id)>>>5)%17)-8)*.003,.94,1.06);
 c.save();c.scale(s,s);
 if(fallen!=null){c.rotate(fallen*1.54);c.scale(1,1-.23*Math.abs(fallen))}
 else{
  const shadow=r._sentryShade??=(()=>{
   const cv=document.createElement('canvas');cv.width=84;cv.height=30;
   const b=cv.getContext('2d');b.scale(42,15);b.translate(1,1);
   const g=b.createRadialGradient(0,0,0,0,0,1);
   g.addColorStop(0,'#100e0be0');g.addColorStop(.52,'#090c0b68');g.addColorStop(1,'#08090b00');
   b.fillStyle=g;b.fillRect(-1,-1,2,2);return cv;
  })();
  c.save();c.globalAlpha*=.71;c.drawImage(shadow,-15,-5.8,33,9.3);c.restore();
  if(!moving){boot(c,f,0,1);boot(c,f,1,1)}
 }
 if(!reduced&&p.state==='fire')c.transform(1,0,.045*(1-p.phase),1,0,0);
 if(!moving){
  const x=-f.ox*f.height/f.h,w=f.w*f.height/f.h;
  c.drawImage(f.im,f.x,f.y,f.w,f.h,x,-f.height+f.trim,w,f.height);
 }else stride(c,f,look,col,p.phase,p.stride,false);
 if(p.state==='fire'&&!f.regional&&col!==4){
  const dx=col===0?4:(f.w-f.ox-3)*f.height/f.h,dy=-f.height*.815;
  p.muzzle={x:p.mirror?-dx:dx,y:dy};
 }
 c.restore();return true;
}
window.ATSWatchArt={draw,getLook,atRest,shouldered,specialists};
})();
