/* Two-link limbs articulated from the actual dressed turnaround. The coat,
   epaulets, helmet and gauntlets are the ones equipped by this actor. Sole
   and hand paths are measured in the 112-unit art space, about (56,100). */
(()=>{
'use strict';
const pieces=new Map(),clamp=(v,a=0,b=1)=>Math.min(b,Math.max(a,v));
const mix=(a,b,p)=>a+(b-a)*p;
const smooth=v=>{v=clamp(v);return v*v*(3-2*v)};
function part(image,f,x,y,w,h,outline){
 const cv=document.createElement('canvas');cv.width=w*2;cv.height=h*2;
 const c=cv.getContext('2d');c.scale(2,2);c.translate(-x,-y);
 c.beginPath();
 if(outline){
  c.moveTo(...outline[0]);for(let i=1;i<outline.length;i++)c.lineTo(...outline[i]);c.closePath();
 }else c.roundRect(x,y,w,h,Math.min(6,w/2,h/2));
 c.clip();if(f.tile)c.drawImage(f.tile,0,0,112,112);
 else c.drawImage(image,f.x,f.y,f.w,f.h,0,0,112,112);
 return cv;
}
function rig(image,p){
 const f=window.ATSVisualAssets.manifest.characters.frames[p.atlas];
 let back=f?.['4:0'],front=f?.['0:0'];
 if(!front||!back)return null;
 const key=p.atlas+':'+(p.coat?.style||image.atsCoat||0),old=pieces.get(key);
 // The immutable atlas ID identifies the crop. Never pin a full equipment
 // sheet when the visual LRU releases it during an extended campaign.
 if(old)return old;
 if(p.coat?.style){
  front={...front,tile:ATSCoats.tile(p,image,front,0,0)};
  back={...back,tile:ATSCoats.tile(p,image,back,4,0)};
 }
 const strong=p.king||/gorilla|orangutan|tier3|sovereign|glacier|ironwood/.test(key);
 const a=strong?23:19;
 const torso=part(image,back,19,2,74,77,[[19,9],[92,3],[92,30],[79,40],[56+a,54],[56+a,63],[70,70],[57,76],[40,70],[56-a,57],[34,41],[22,35]]);
 // Keep the hands on the last segment. Bend at the elbow, away from the
 // figure, so the arm can gather weight against the wall and extend again.
 const upper=part(image,front,strong?17:21,33,strong?26:22,37,[[16,37],[37,31],[42,43],[41,67],[28,70],[17,62]]);
 const lower=part(image,front,strong?16:19,61,strong?28:26,34);
 const knuckle=part(image,front,18,83,28,20);
 const thigh=part(image,back,strong?28:32,55,strong?28:24,30);
 const shin=part(image,back,31,72,24,30);
 const value={torso,upper,lower,knuckle,thigh,shin,strong};
 if(pieces.size>=40)pieces.delete(pieces.keys().next().value);
 pieces.set(key,value);return value;
}
function segment(c,img,side,x1,y1,x2,y2,width,join,end){
 const dx=x2-x1,dy=y2-y1,len=Math.max(1,Math.hypot(dx,dy));
 c.save();c.translate(x1,y1);c.rotate(Math.atan2(-dx,dy));c.scale(-side,1);
 c.drawImage(img,-width*.5,-join,width,len+join+end);c.restore();
}
function joint(x,y,u,v,reach,side){
 const dx=u-x,dy=v-y,len=Math.max(Math.hypot(dx,dy),.1);
 const arc=Math.sqrt(Math.max(0,reach*reach-len*len*.25));
 // Bend lateral to the chest. With the wrist above the shoulder the
 // elbow still points out, never back through the head.
 return [x+dx*.5+side*arc*Math.max(.55,Math.abs(dy)/len),
  y+dy*.5-side*dx/len*arc*(dy<0?-1:1)];
}
function arm(c,b,s,x,y,u,v){
 const [ex,ey]=joint(x,y,u,v,24,s),k=b.strong?1.12:1;
 segment(c,b.upper,s,x,y,ex,ey,19*k,7,5);
 segment(c,b.lower,s,ex,ey,u,v,20*k,5,3);
 c.save();c.translate(u,v);c.scale(-s,1);c.drawImage(b.knuckle,-10*k,-6.8,20*k,13);c.restore();
}
function leg(c,b,s,x,y,u,v){
 const [kx,ky]=joint(x,y,u,v,17,s);
 segment(c,b.thigh,s,x,y,kx,ky,20,7,5);
 segment(c,b.shin,s,kx,ky,u,v,17,5,2);
}
function motion(a,p){
 if(p.climb)return p.climb;
 if(!a.palisadeClimb)return null;
 const v=window.ATSPalisadePose?.(a);
 if(!v||v.phase==='jump')return null;
 const t=v.phase==='crest'?.855+.145*v.progress:.855*v.progress;
 return {stage:t<.21?'mount':t<.71?'ascent':'summit',p:t<.21?t/.21:t<.71?(t-.21)/.5:(t-.71)/.29,
   height:a.palisadeClimb.height,z:v.height,steps:2};
}
// Convert a fixed point on a particular rung into local pose coordinates.
// The wall is drawn with its near face at (-.37*d,.21*d) in the canonical
// view, reflected for an east-facing curtain. The sprite uses the same
// reflection. The active hand releases only after the other one is planted.
function grip(a,mirror,unit,beat,side,foot=false){
 const t=a.siegeTransition,top=t?.crest;
 if(!top||!t.thickness||!t.steps||!(unit>0))return null;
 const h=t.height,d=t.thickness;
 const cx=((top.x-a.x)-(top.y-a.y))*.8*(mirror?-1:1)-d*.37;
 const cy=((top.x-a.x)+(top.y-a.y))*.42+d*.21+(a.elevation||0);
 // Hind feet lead on the opposite diagonal and catch up just after the hand.
 const offset=foot?(side<0?0:1):side>0?0:1;
 const n=beat+offset-(foot?.28:0);
 const fixed=2*Math.floor(n/2)-offset;
 const v=n-2*Math.floor(n/2);
 const reach=smooth((v-1.035)/.88);
 function at(i){
  const level=Math.min(1,i/t.steps);
  // Seven world units per rung. The last grip rolls over the lip.
  const target=foot?2+.685*h*level:Math.min(h*.58,unit*60)+.62*h*level;
  if(!foot&&target>h-3)return h;
  return Math.min(h-1,Math.max(foot?-2:3,3+Math.round((target-3)/7)*7));
 }
 const y=mix(at(fixed),at(fixed+2),reach);
 const swing=Math.sin(Math.PI*reach);
 const dx=side*((foot?5.25:7.12)-y/h*.62);
 const x=cx+dx+side*swing*(foot?3.9:2.3);
 return {x:x/unit,y:(cy-y+.51*dx-(foot?2.55:.69)*swing)/unit};
}
function draw(r,c,a,p,slot,image,items){
 if(!p.rear||p.human||r.reducedMotion)return false;
 const m=motion(a,p);if(!m||!['mount','ascent','summit'].includes(m.stage))return false;
 const b=rig(image,p);if(!b)return false;
 const stage=m.stage,u=clamp(m.p),mount=stage==='mount',summit=stage==='summit';
 const gather=mount?smooth(u):1,turn=summit?smooth((u-.42)/.58):0;
 const size=p.king?1.36:a.state==='scout'?1.1:a.state==='young'?.63:.95;
 const unit=slot/112*size*(p.king?1:a.bodyScale||1)*(a.champion&&!p.king?(a.species==='gorilla'?1.1:1.05):1);
 const k=slot/112,z=(m.z??a.elevation??a.wallClimbHeight??0)/unit;
 const rim=m.height/unit,steps=m.steps;
 const beat=mount?0:summit?steps:clamp(u)*steps;
 const load=Math.sin(beat*Math.PI),elbow=Math.sin(Math.PI*beat*.5);
 const press=mount?Math.sin(Math.PI*u):summit?Math.sin(Math.PI*u):0;
 const tx=3*gather+load*3.6+turn*4,ty=-1.2*gather+press*(summit?8.5:5)+turn*4;
 const roll=load*.084+press*.08+turn*.115;
 const chestY=ty-54,hipsY=ty-34;
 const hands=[];
 for(const s of [-1,1]){
  const lead=s===1;
  // Each grip has a stationary world height. Over the reach interval
  // only the free hand moves. Advance feet half a beat behind the hands.
  const odd=lead?0:1;
  const hold=Math.floor((beat+odd)/2)*2-odd;
  const reach=smooth(((beat+odd)%2-1.12)/.75);
  const rung=mix(hold,hold+2,reach);
  const desired=Math.min(rim-1.5,67+rung*rim*.685/steps);
  const grasp=smooth((gather-(lead?.02:.23))/(lead?.76:.74));
  const target=grip(a,p.mirror,unit,beat,s);
  const y=mix(-12,target?.y??z-desired,grasp);
  const v=mix(clamp(y,chestY-45,chestY+46),-6+(lead?-2:0),turn);
  const x=mix(s*28,target?.x??(s*12+9+Math.sin(Math.PI*reach)*s*3),grasp);
  const handX=mix(x,s*21+10,turn);
  hands.push({x:handX,y:v});
 }
 c.save();c.scale(k,k);
 for(const s of [-1,1]){
  const q=beat-.3+(s<0?1:0),cycle=(q%2+2)%2;
  const raise=Math.max(0,Math.sin(Math.PI*cycle))*(a.species==='gibbon'?16:12);
  const knee=s===1?1:-1;
  const target=grip(a,p.mirror,unit,beat,s,true);
  const plant=gather*(1-turn);
  const footX=mix(s*13,target?.x??s*13+6+3*knee+3*elbow,plant);
  const footY=plant*(target?clamp(target.y,-25,3):-(3+raise));
  leg(c,b,s,tx+s*11,hipsY,footX,footY);
 }
 for(const [i,s] of [[0,-1],[1,1]]){
  const h=hands[i];arm(c,b,s,tx+s*17,chestY+s*roll*19,h.x,h.y);
 }
 c.save();c.translate(tx,ty-43);c.rotate(roll);c.translate(0,43);
 c.drawImage(b.torso,-37,-98,74,77);c.restore();
 c.restore();
 if(items?.length){
  // Gauntlets remain on the articulated wrists. Sling long equipment
  // across the back while both hands support the body.
  const socket=(x,y)=>({x:x*k,y:y*k}),back=socket(tx-6,ty-48);
  const wallSockets={left:socket(hands[0].x,hands[0].y),right:socket(hands[1].x,hands[1].y),
   body:back,back,hip:socket(tx-10,ty-33),both:back};
  const stowed=items.map(i=>i.id==='cuffs'||i.id==='chainWrap'?{...i,layer:'front'}:
   {...i,socket:i.socket==='hip'?'hip':'back',layer:'front',stowed:i.socket==='both'?.18:-.61});
  window.ATSHeldItemArt.draw(r,c,a,{...p,wallSockets},slot,'front',stowed);
 }
 return true;
}
window.ATSPrimateClimb={draw,rig,grip};
})();
