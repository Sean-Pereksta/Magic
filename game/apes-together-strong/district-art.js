/* New districts share the village's painted atlas and depth pass. A center
   grows side wings with each finished wave. Damaged districts lose them. */
(()=>{
'use strict';
const R=ATSRenderer.prototype,api=ATSDistricts;
const paint=(c,...args)=>window.ATSPainted?.draw(c,...args);
function wing(c,key,x,y,width){
 if(window.ATSProvinceArt?.home(c,key,x,y,width))return;
 const assets=window.ATSVisualAssets,f=assets?.manifest?.settlements?.village?.[key],im=f&&assets.get(f.atlas);
 if(!im)return;
 const k=width/f.rect[2];
 c.drawImage(im,...f.rect,x-f.anchor[0]*k,y-f.anchor[1]*k,width,f.rect[3]*k);
}
const wings={
 homes:['hut','canopyHut'],farms:['garden','orchard'],works:['workShelter','storage'],
 market:['storage','workShelter'],aid:['nursery','rallyGrove'],watch:['barrier','lookout'],bastion:['barrier','lookout']
};
function poly(c,color,points){
 c.beginPath();c.moveTo(points[0],points[1]);
 for(let i=2;i<points.length;i+=2)c.lineTo(points[i],points[i+1]);
 c.closePath();c.fillStyle=color;c.fill();
}
function pennant(c,x,y,color,phase,time){
 if(window.ATSStandards)return ATSStandards.pole(c,x,y,39+5*phase,28,15,color,phase,time*5+x);
 c.save();c.translate(x,y);
 const wave=1.3*Math.sin(time*2.4+x),h=39+5*phase;
 c.fillStyle='#423225';c.fillRect(-2,-h,4,h);
 c.fillStyle='#c6a35c';c.fillRect(-1,-h,1.5,h-2);
 poly(c,'#ffda82',[0,-h-5,3,-h,0,-h+4,-3,-h]);
 c.translate(0,4-h);
 poly(c,'#473321',[1,-1,12,1+wave,25,wave,20,7+wave,25,14+wave,11,15+wave,1,13]);
 poly(c,color,[1,0,12,2+wave,23,1+wave,18,7+wave,23,13+wave,11,14+wave,1,12]);
 poly(c,'#403d36',[2,2,10,4+wave,20,3+wave,16,7+wave,20,11+wave,10,12+wave,2,10]);
 for(let i=0;i<phase;i++){
  const u=6+i*4,v=7+wave;
  poly(c,'#ffe3a0',[u,v-3,u+1.7,v,u,v+3,u-1.7,v]);
 }
 c.restore();
}
function market(c,time,phase){
 c.save();c.translate(-35,12);c.scale(.82,.82);
 c.fillStyle='#533822';c.fillRect(-26,-28,4,28);c.fillRect(21,-28,4,28);
 c.fillStyle='#aa8550';c.fillRect(-25,-28,1,28);c.fillRect(22,-28,1,28);
 poly(c,'#60442a',[-27,-12,26,-12,26,-2,0,4,-27,0]);
 poly(c,'#d3a264',[-27,-12,-13,-17,25,-16,26,-10,0,-6]);
 paint(c,16,-4,-7,38,24);
 const t=1.3*Math.sin(time*2);
 for(let i=0;i<6;i++){
  const x=-30+i*10;
  poly(c,i%2?'#d7bb8d':'#307e75',[x+7,-39,x+17,-39,x+10,-26+t,x+5,-23+t,x,-26+t]);
  poly(c,i%2?'#b98e5b':'#225451',[x,-26+t,x+5,-23+t,x+10,-26+t,x+10,-22+t,x+5,-19+t,x,-22+t]);
 }
 if(phase>1)paint(c,24,87,7,62,48);
 c.restore();
}
function workingWheel(c,time){
 c.save();c.translate(-32,0);c.scale(.8,1);c.rotate(time*.8);
 for(const [radius,color] of [[16,'#492f24'],[14,'#c08741'],[12,'#553520']]){
  c.fillStyle=color;c.beginPath();c.arc(0,0,radius,0,Math.PI*2);c.fill();
 }
 for(let i=0;i<8;i++){
  c.rotate(Math.PI/4);c.fillStyle='#b27f3f';c.fillRect(-1.5,0,3,16);c.fillRect(-4,14,8,4);
  c.fillStyle='#f1c275';c.fillRect(-1,1,1,15);c.fillRect(-4,15,8,1);
 }
 c.fillStyle='#fadd97';c.beginPath();c.arc(0,0,4,0,2*Math.PI);c.fill();c.restore();
}
function decorate(r,c,s,o,phase){
 const kind=o.districtKind,plan=api.plans[kind],time=r.reducedMotion?0:r.time;
 if(!plan)return;
 const distant=r.camera.zoom<.52||r.detailLevel>=3;
 if(phase>0&&!distant){
  if(kind==='works'){
   paint(c,15,40,18,34,30);workingWheel(c,o.staffedBy!=null&&!s.attack?time:0);
  }else if(kind==='market')market(c,time,phase);
  else if(kind==='farms')paint(c,19,-34,10,42,40);
  else if(kind==='homes')paint(c,23,-28,17,22,21+Math.sin(time*6));
  else if(kind==='aid'){
   paint(c,20,-35,8,43,47);
   if(r.time-(o.treatedAt??-10)<2)r.glow?.(c,-25,-12,34,'158,242,188',.42);
  }else{
   wing(c,'barrier',-22,12,48);
   if(s.attack||r.time-(s.warning?.time??-10)<5)paint(c,23,-25,5,16,23+Math.sin(time*7));
  }
 }
 pennant(c,kind==='market'?37:42,5,plan.color,phase,time);
}
for(const method of ['drawHut','drawSettlementProp']){
 const original=R[method];
 R[method]=function(c,o){
  if(!o.districtHub||o.hp<=0||o.stage<4)return original.call(this,c,o);
  const home=this.cityOwners?.get(o),g=this._equipmentGame;
  if(!home||!g||!wings[o.districtKind])return original.call(this,c,o);
  const phase=api.census(g,home).byId.get(o.districtId)?.level||0;
  const pair=wings[o.districtKind];
  if(phase>=2)wing(c,pair[0],-39,-13,64);
  if(phase>=3)wing(c,pair[1],36,-19,70);
  original.call(this,c,o);
  decorate(this,c,home,o,phase);
 };
}
const lodge=R.drawSettlement;
R.drawSettlement=function(c,s){
 const g=this._equipmentGame;
 if(!g||!s.districts?.length||s.lodge?.hp===0)return lodge.call(this,c,s);
 const active=api.summary(g,s).active;
 if(active>=3){
  const rank=active>=10?2:active>=6?1:0;
  for(const side of [-1,1]){
   if(!window.ATSProvinceArt?.home(c,'hut',side*78,-16,88,102,rank+1,1))paint(c,rank*5+1,side*78,-16,88,102);
   if(rank>0&&!window.ATSProvinceArt?.home(c,'lookout',side*96,-19,56,108))paint(c,rank*5+4,side*96,-19,52,106);
  }
 }
 lodge.call(this,c,s);
 if(active>=3){
  const land=window.ATSFrontierLand,t=land?.at(g.world,s.x,s.y);
  for(const side of [-1,1]){
   if(t)land.drawBanner(c,t.id,side*82,15,1.6,this);
   else pennant(c,side*82,15,'#eab05f',Math.min(3,Math.floor(active/3)),this.reducedMotion?0:this.time);
  }
 }
};
})();
