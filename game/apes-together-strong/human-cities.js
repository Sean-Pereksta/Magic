/* Human cities occupy dry, streamed parcels. All district positions are world
   coordinates. Buildings use ordinary site IDs, collision, damage and saves. */
(()=>{
'use strict';
const W=ATSWorld.prototype,C=768,step=124,extent=366;
const names=['Bellhaven','Alderwick','Port Mercer','Crownford','Dunwall Reach','Calder','New Larch','Harrowgate','Eastbridge','Redhaven','Westmere','Highvale'];
const eligible=(w,cx,cy)=>cx%6===0&&cy%3===0&&(cx===6&&cy===0||Math.hypot(cx+.5,cy+.5)>4.6&&w._hashAt(cx,cy,18803)<.63);
const overlaps=(p,x,y,reach)=>p&&Math.abs(p.x-x)<(p.footprintX||p.radius)+reach+16&&Math.abs(p.y-y)<(p.footprintY||p.radius)+reach+16;
function candidate(w,cx,cy){
 if(!eligible(w,cx,cy))return null;
 const key=cx+','+cy,id='site:'+key,prior=w.sites.get(id);
 if(prior)return prior.city?prior:null;
 // An explored empty parcel stays empty, even after eviction.
 if(w.chunks.has(key)||w._coldChunks.has(key))return null;
 const x=(cx+.5)*C,y=(cy+.5)*C;
 const tier=Math.hypot(x,y)>12000?5:Math.hypot(x,y)>7400?4:3;
 const reach=window.ATSFrontierLand?.at(w,x,y)?(tier===5?5:tier===4?4:3)*step:extent;
 for(let i=-1;i<=1;i++)for(let j=-1;j<=1;j++)
  if(overlaps(w.sites.get('site:'+(cx+i)+','+(cy+j)),x,y,reach))return null;
 const old=w._sitePlanCache.get(key);if(old?.city)return old;
 const district=w.districtAt(x,y),entry=(dx,dy)=>({x:x+dx,y:y+dy});
 const entries=[entry(0,-reach),entry(reach,0),entry(0,reach),entry(-reach,0)];
 const districts=['Civic square','Market quarter','Rail yards','Garrison'].map((name,i)=>({name,...entry(i===1||i===2?124:-124,i<2?-124:124)}));
 const name='City of '+names[Math.floor(w._hashAt(cx,cy,1877)*names.length)];
 const city={id,x,y,name,type:'town',city:true,role:'human city',tier,count:12*tier,guards:3+3*tier,radius:470,layout:0,
  region:district.name,district:district.id,entries,districts,entrance:entries[2],approach:[entries[2],{x,y}],
  ...window.ATSFrontierLand?.plan(w,x,y,tier)};
 w._sitePlanCache.set(key,city);return city;
}
const oldPlan=W._sitePlan;
W._sitePlan=function(cx,cy){
 const city=candidate(this,cx,cy);if(city)return city;
 const p=oldPlan.call(this,cx,cy);
 if(!p||this.sites.has(p.id))return p;
 // Reserve the city block before adjacent compounds are generated, so chunk
 // load order cannot change which plot wins a boundary conflict.
 const capital=candidate(this,Math.round(cx/6)*6,Math.round(cy/3)*3);
 return capital&&overlaps(p,capital.x,capital.y,capital.footprintX||extent)?null:p;
};
function nearest(w,x,y){
 let best=null,d=Infinity;
 const ix=Math.round((x/C-.5)/6),iy=Math.round((y/C-.5)/3);
 for(let i=ix-3;i<=ix+3;i++)for(let j=iy-5;j<=iy+5;j++){
  const s=candidate(w,i*6,j*3);if(!s||s.cleared)continue;
  const r=Math.hypot(s.x-x,s.y-y);if(r<d){best=s;d=r}
 }
 return best;
}
const build=W._buildSite;
W._buildSite=function(chunk,plan){
 if(!plan.city||this.sites.has(plan.id))return build.call(this,chunk,plan);
 const s={...plan,objects:[],spawned:false,rescued:false,cleared:false,strength:plan.guards*3+plan.tier*5,alarm:false,lastRaid:0,known:false,
  radioOnline:true,depotOnline:true,barracksOnline:true,lightAngle:0};
 chunk.sites.push(s.id);
 if(chunk._pendingSites)chunk._pendingSites.push(s);else this.sites.set(s.id,s);
 const plots=[];
 const blocks=s.cityHalfBlocks||3;
 for(let i=-blocks;i<blocks;i++)for(let j=-blocks;j<blocks;j++){
  const dx=(i+.5)*step,dy=(j+.5)*step,x=s.x+dx,y=s.y+dy,r=this._roadInfo(x,y);
  if(r.dx<59||r.dy<59||this.waterBlocked(x,y,60))continue;
  plots.push({x,y,dx,dy});
 }
 const put=(type,index,dx,dy,extra={},districtId)=>{
  if(!plots.length)return;
  const district=s.districts.find(d=>d.id&&d.id===districtId);
  if(district){dx=district.x-s.x;dy=district.y-s.y}
  let nearest=0,best=Infinity;
  for(let i=0;i<plots.length;i++){
   const p=plots[i],distance=(p.dx-dx)**2+(p.dy-dy)**2;
   if(distance<best){nearest=i;best=distance;if(!distance)break}
  }
  const {x,y}=plots.splice(nearest,1)[0],id=s.id+':block:'+s.objects.length;
  if(s.frontierKey){
   const home=district||s.districts.reduce((a,b)=>(b.x-x)**2+(b.y-y)**2<(a.x-x)**2+(a.y-y)**2?b:a);
   extra.frontierDistrict=home.id;
   if(type==='house'){extra.civilian=true;extra.combatTarget=false}
   if(districtId&&index!==null)extra.frontierBannerKey=s.frontierKey;
  }
  this._object(chunk,{id,x,y,type,siteId:s.id,cityArt:index,faction:'human',w:68,h:64,r:34,collision:'rect',height:60,hp:260,...extra});
  s.objects.push(id);
 };
 put('house',0,-62,-62,{height:105,hp:520,civilian:true,combatTarget:false},'plaza');
 put('barracks',4,-210,220,{hp:350},'gate');
 put('radio',9,-310,65,{height:104,radioRange:2100},'signal');
 put('depot',5,210,210,{},'depot');
 put('generator',7,310,310,{},'works');
 put('alarm',8,-310,310,{alarmRange:1500,lightRange:155,active:false,height:86});
 for(const [dx,dy] of [[-185,65],[65,185],[-185,-185]])put('cage',null,dx,dy,{w:64,h:51,r:29,height:45,hp:115,count:s.count/3,prisoners:s.count/3});
 if(s.frontierKey){
  put('gate',11,-210,210,{w:72,h:43,r:30,height:64,hp:270,climbable:false},'gate');
  if(s.frontierSize==='capital')put('house',0,-310,-310,{height:135,hp:680,civilian:true,combatTarget:false},'landmark');
 }
 put('house',6,-310,-185);
 put('house',11,310,62);
 put('house',14,185,-185);
 put('house',12,62,-62,{w:44,h:44,height:32,civilian:true,combatTarget:false});
 put('house',13,310,-310,{height:42,civilian:true,combatTarget:false});
 put('house',10,185,310);
 put('house',15,-62,310,{height:65});
 let i=0;
 while(plots.length){
  const p=plots[0],id=[1,2,3,1,10,2,3][(i++ + s.tier)%7];
  put('house',id,p.dx,p.dy,{height:id===1?110:65,civilian:true,combatTarget:false});
 }
};
const terrain=W.terrain;
function parcel(w,x,y){
 const cx=Math.round((x/C-.5)/6)*6,cy=Math.round((y/C-.5)/3)*3;
 const dx=x-(cx+.5)*C,dy=y-(cy+.5)*C;
 if(Math.abs(dx)>5*step||Math.abs(dy)>5*step)return null;
 const city=candidate(w,cx,cy),reach=city?.footprintX||(C/2);
 return city&&Math.abs(dx)<=reach&&Math.abs(dy)<=reach?city:null;
}
W.terrain=function(x,y){
 const t=terrain.call(this,x,y);
 if(t.water)return t;
 const city=parcel(this,x,y);
 if(!city?.city)return t;
 const dx=x-city.x,dy=y-city.y,road=Math.abs(dx-Math.round(dx/step)*step)<21||Math.abs(dy-Math.round(dy/step)*step)<21;
 return {...t,biome:'ruins',compound:true,road:t.road||road};
};
window.ATSHumanCities={nearest,parcel};
if(!window.ATSRenderer)return;
const R=ATSRenderer.prototype,ground=R.drawGroundChunk,object=R.drawObject;
R.drawGroundChunk=function(c,w,bx,by,size,tiles,decoration){
 ground.call(this,c,w,bx,by,size,tiles,decoration);
 const span=size*tiles,cx=(bx+.5)*span,cy=(by+.5)*span,A=window.ATSVisualAssets;
 const frames=A?.manifest?.environment?.frames,im=A?.get('materials-atlas'),paving=A?.get('paving');
 if(!im||!frames?.stone||!frames.road)return;
 for(let i=Math.floor((cx-span/2)/C)-1;i<=Math.floor((cx+span/2)/C)+1;i++)for(let j=Math.floor((cy-span/2)/C)-1;j<=Math.floor((cy+span/2)/C)+1;j++){
  if(i%6||j%3)continue;
  const city=candidate(w,i,j);if(!city)continue;
  const blocks=city.cityHalfBlocks||3,reach=blocks*step;
  if(Math.abs(cx-city.x)>reach+span/2||Math.abs(cy-city.y)>reach+span/2)continue;
  c.save();c.transform(.8,.42,-.8,.42,0,0);c.beginPath();c.rect(-span/2-.6,-span/2-.6,span+1.2,span+1.2);c.clip();
  c.translate(city.x-cx,city.y-cy);
  const ornaments=[];
  const loX=Math.max(-blocks,Math.floor((cx-span/2-city.x)/step)-1),hiX=Math.min(blocks,Math.ceil((cx+span/2-city.x)/step)+1);
  const loY=Math.max(-blocks,Math.floor((cy-span/2-city.y)/step)-1),hiY=Math.min(blocks,Math.ceil((cy+span/2-city.y)/step)+1);
  for(let u=loX;u<hiX;u++)for(let v=loY;v<hiY;v++){
   const x=u*step,y=v*step;
   if(Math.abs(city.x+x+62-cx)>span/2+124||Math.abs(city.y+y+62-cy)>span/2+124)continue;
   // Each road leads through a landscaped median. Keep the original
   // regional highway clear even where its curve cuts across a city block.
   const a=x+62,b=y+62,wx=city.x+a,wy=city.y+b,r=w._roadInfo(wx,wy);
   if(w.waterBlocked(wx,wy,88))continue;
   const n=w._hashAt(i*6+u,j*6+v,4572),free=r.dx<59||r.dy<59;
   // Bake street materials into the normal ground cache. Reflect alternating
   // blocks so matching stone edges meet at chunk boundaries.
   if(paving){
    c.save();c.translate(a,b);c.scale(u%2?-1:1,v%2?-1:1);
    c.drawImage(paving,4,4,504,504,-62.5,-62.5,125,125);
    c.globalAlpha*=.13+.45*n;
    c.drawImage(paving,516,516,504,504,-62.5,-62.5,125,125);
    c.restore();
   }else c.drawImage(im,...frames.road.rect,x,y,step+1,step+1);
   const ox=free&&r.dx<59?(wx>r.x?24:-24):0,oy=free&&r.dy<59?(wy>r.y?24:-24):0;
   const width=ox?42:86,height=oy?42:86;
   const left=a+ox-width/2,top=b+oy-height/2;
   if(paving){
    // Pale flagstone walks surround the warmer brick market courtyards.
    c.drawImage(paving,516,4,504,504,left,top,width,height);
    if(!free&&u>=0&&v<0)c.drawImage(paving,4,516,504,504,left+8,top+8,width-16,height-16);
    c.fillStyle='rgba(28,31,26,.22)';c.fillRect(left,top,width,height);
   }else c.drawImage(im,...frames.stone.rect,left,top,width,height);
   if(free){
    c.drawImage(im,...frames.meadow.rect,a+ox-width/2+4,b+oy-height/2+4,width-8,height-8);
    ornaments.push([a+ox,b+oy, n<.55?13:n<.77?12:14,65]);
    ornaments.push([a+ox+(width>60?31:0),b+oy+(height>60?31:0),65,25]);
   }
   for(const [du,dv] of [[-1,-1],[1,1]]){
    const px=a+du*42,py=b+dv*42;
    if(!free)ornaments.push([px,py,n>.7?65:64,21]);
    if(u===-blocks||u===blocks-1||v===-blocks||v===blocks-1){
     const ex=u===-blocks?x:u===blocks-1?x+step:px,ey=v===-blocks?y:v===blocks-1?y+step:py;
     const road=w._roadInfo(city.x+ex,city.y+ey);
     if(Math.min(road.dx,road.dy)>40)ornaments.push([ex,ey,n>.55?64:65,42]);
    }
   }
  }
  for(const [x,y,id,size] of ornaments){
   c.save();c.translate(x,y);c.transform(.625,-.625,1/.84,1/.84,0,0);
   (id<16?window.ATSCityArt:window.ATSPainted)?.draw(c,id,0,size*.19,size,size);
   c.restore();
  }
  c.restore();
 }
};
R.drawObject=function(c,o){
 if(o.dead||!Number.isInteger(o.cityArt))return object.call(this,c,o);
 const tall=[0,1,8,9].includes(o.cityArt),w=tall?153:139,h=tall?184:128;
 c.save();
 const k=this._urbanKing;
 if(k){const dx=o.x-k.x,dy=o.y-k.y;if(Math.abs((dx-dy)*.8)<w*.55&&(dx+dy)>0&&(dx+dy)*.42<h)c.globalAlpha*=.43}
 const done=window.ATSCityArt?.draw(c,o.cityArt,0,32,w,h);
 if(done&&o.frontierBannerKey)window.ATSFrontierLand?.drawBanner(c,o.frontierBannerKey,w*.24,11,.85);
 c.restore();
 if(!done)return object.call(this,c,o);
 if(o.hp>0&&o.hp<o.maxHp)this.health(c,o.hp/o.maxHp,-h+28,30,'#e39771');
};
const draw=R.draw;
R.draw=function(g,...args){this._urbanKing=g.king;return draw.call(this,g,...args)};
})();

