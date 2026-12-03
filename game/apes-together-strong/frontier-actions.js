/* Warnings lock a world position. The king owns the bounded event list so
   pending casts, pulses and dash hits survive ordinary campaign saves. */
(()=>{
'use strict';
const P=ATSGame.prototype,TAU=Math.PI*2,dist=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const specs={
 canopy:['Snaring vines','#9bea66',87,1.4,3,19,'Leave the green patch. Vines briefly pin apes inside and then slow them.'],
 bamboo:['Reed rush','#fcec63',29,1.1,.48,14,'Step out of the gold lane. The runner dashes along it and hits each ape once.'],
 reed:['Marsh fog','#43dfc8',113,1.4,5,22,'Leave the turquoise mist to recover your movement speed.'],
 frost:['Ice ring','#a3deff',128,1.65,1,21,'Move inside the hollow center or beyond the blue ring to avoid damage and chill.'],
 slate:['Fault pulse','#ceafff',100,1.65,.85,24,'Leave the violet circle before the guard knocks nearby apes back.'],
 ash:['Foundry field','#ff944e',138,1.7,5,26,'Interrupt the orange warning. The field restores nearby damaged structures over time.'],
 orchard:['Harvest bloom','#ffafce',126,1.35,1.2,20,'Interrupt the pink bloom before it heals nearby human allies.']
};
const descriptions=Object.fromEntries(Object.entries(specs).map(([id,s])=>[id,s[0]+'. '+s[6]+' Cooldown '+s[5]+'s.']));
const live=a=>a&&a.hp>0&&!a.dead;
const repairable=(o,h)=>live(o)&&o.hp<o.maxHp&&(o.faction==='human'||h.siteId&&h.siteId===o.siteId)&&['wall','gate','barracks','tower','generator','humanBarricade','heavyBarricade','fieldBarricade'].includes(o.type);
function nearby(g,e,allies=false){
 return (allies?g.humanGrid:g.apeGrid).near(e.x,e.y,e.r).filter(a=>live(a)&&!a.captive&&dist(a,e)<=e.r&&g.world.lineClear(e.x,e.y,a.x,a.y)).slice(0,48);
}
function structures(g,e){return g.world.getObjects(e.x,e.y,e.r).filter(o=>repairable(o,e)&&dist(o,e)<=e.r).slice(0,8)}
function start(g,h,target){
 const id=h.frontier,s=specs[id],list=g.king.frontierEvents??=[];
 if(!s||!live(h)||list.length>=12||h.castReady>g.time||list.some(e=>e.owner===h.id))return false;
 const aimed=['canopy','reed','bamboo'].includes(id),p=aimed?target:h;
 if(!p||aimed&&(dist(h,p)>235||!g.world.lineClear(h.x,h.y,p.x,p.y)))return false;
 const e={id,x:p.x,y:p.y,ox:h.x,oy:h.y,owner:h.id,siteId:h.siteId,r:s[2],start:g.time,at:g.time+s[3],end:g.time+s[3]+s[4],hits:[]};
 if(id==='ash'){if(!structures(g,e).length)return false}
 else if(id==='orchard'){if(!nearby(g,e,true).some(a=>a.hp<a.maxHp))return false}
 else if(!aimed&&(!live(target)||dist(target,e)>e.r||id==='frost'&&dist(target,e)<48))return false;
 if(list.some(a=>a.id===id&&dist(a,e)<e.r*1.3))return false;
 h.castReady=g.time+s[5];h.castLock=id==='bamboo'?e.end:e.at;h.moving=false;
 list.push(e);g.sound?.('warning',.3,h.x);return true;
}
function restore(g,a,n){
 const amount=Math.min(n,a.maxHp-a.hp);if(!(amount>0))return;
 a.hp+=amount;g.effect('text',a.x,a.y,{text:'+'+Math.ceil(amount),color:'#a9ffc3',life:.7});
}
function impact(g,e){
 if(e.id==='ash'){for(const o of structures(g,e))restore(g,o,10);return}
 if(e.id==='orchard'){for(const h of nearby(g,e,true).slice(0,10))restore(g,h,24);return}
 for(const a of nearby(g,e)){
  if(e.id==='canopy'){
   if(!e.hits.includes(a.id)){e.hits.push(a.id);a.vineUntil=g.time+.55}
   a.mistUntil=Math.max(a.mistUntil||0,g.time+.32);
  }else if(e.id==='reed')a.mistUntil=Math.max(a.mistUntil||0,g.time+.4);
  else if(e.id==='frost'&&dist(a,e)>=48){g.hurt(a,12,e);a.chillUntil=g.time+3}
  else if(e.id==='slate'&&!g.blastActive(a)&&!(a.pulseResist>g.time)){
   a.pulseResist=g.time+6;g.launchBlastReaction(a,e,{radius:e.r,power:.35});
  }
 }
}
function dash(g,e,h,dt){
 const x=h.x,y=h.y;g.navigation.move(h,e.x-x,e.y-y,500,Math.min(.08,dt),true);
 const n=Math.max(1,Math.ceil(Math.hypot(h.x-x,h.y-y)/18));
 for(let i=0;i<=n;i++){
  const p={x:x+(h.x-x)*i/n,y:y+(h.y-y)*i/n,r:e.r};
  for(const a of nearby(g,p))if(!e.hits.includes(a.id)){e.hits.push(a.id);g.hurt(a,16,h)}
 }
}
function step(g,dt){
 const events=g.king.frontierEvents;if(!events?.length)return;
 let n=0;
 for(const e of events){
  const h=g.humansById.get(e.owner);
  if(!specs[e.id]||g.time>=e.end)continue;
  if(!e.fired||e.id==='bamboo'){
   if(!live(h)||g.blastActive(h)||h.siegeTransition||!e.fired&&(h.lastHit??-1)>e.start){
    if(h)h.castLock=0;
    g.effect('text',e.ox,e.oy,{text:'Interrupted',color:'#fff2cd',life:.65});continue;
   }
  }
  events[n++]=e;if(g.time<e.at)continue;
  if(e.id==='bamboo')dash(g,e,h,dt);
  else if(!e.fired||g.time>=e.next){
   impact(g,e);e.next=e.id==='ash'?g.time+1:['canopy','reed'].includes(e.id)?g.time+.23:e.end;
  }
  e.fired=true;
 }
 events.length=n;
}
const simulate=P.simulateActor;
P.simulateActor=function(a,dt,kind){
 const elapsed=simulate.call(this,a,dt,kind);
 if(kind!=='human'||!a.frontier||!elapsed||a._simTier===2||this.blastActive(a))return elapsed;
 if(a.castLock>this.time)return 0;
 if(a.state==='combat'&&!a.siegeTransition&&!a.elevation&&!(a.hitTimer>0)&&!(a.castReady>this.time)&&!(a._castCheck>this.time)){
  a._castCheck=this.time+.65+(a.phase||0)*.08;
  if(start(this,a,a.targetId==='king'?this.king:this.apesById.get(a.targetId)))return 0;
 }
 return elapsed;
};
const update=P.update,move=P.move;
P.update=function(dt,...args){
 const result=update.call(this,dt,...args);if(!this.ended)step(this,dt);return result;
};
P.move=function(a,x,y,speed,...args){
 if(a.vineUntil>this.time){a.moving=false;return}
 if(a.chillUntil>this.time||a.mistUntil>this.time)speed*=.48;
 return move.call(this,a,x,y,speed,...args);
};
window.ATSFrontierActions={descriptions,specs,start,step};
if(!window.ATSRenderer)return;
const R=ATSRenderer.prototype,draw=R.draw,ground=R.drawGround,atmosphere=R.drawAtmosphere;
R.draw=function(g,...args){this._frontierGame=g;return draw.call(this,g,...args)};
function oval(c,x,y,w,h,color,angle=0){c.beginPath();c.ellipse(x,y,w,h,angle,0,TAU);c.fillStyle=color;c.fill()}
function glow(c,x,y,r,color){
 const f=c.createRadialGradient(x,y,0,x,y,r);f.addColorStop(0,color+'ab');f.addColorStop(1,color+'00');c.fillStyle=f;c.fillRect(x-r,y-r,2*r,2*r);
}
function paint(r,above){
 const g=r._frontierGame;if(!g)return;
 const c=r.ctx,z=r.camera.zoom,t=r.reducedMotion?0:g.time;
 for(const e of g.king.frontierEvents||[]){
  const s=specs[e.id];if(!s)continue;
  const p=r.project(e.x,e.y),o=r.project(e.ox,e.oy),warn=g.time<e.at,k=Math.min(1,Math.max(0,(g.time-e.at)/(e.end-e.at))),wind=Math.min(1,(g.time-e.start)/(e.at-e.start));
  const col=s[1],w=e.r*1.13137,h=e.r*.59397;
  c.save();c.translate(p.x,p.y);c.scale(z,z);
  if(!above){
   c.globalAlpha=warn?.72+.15*Math.sin(t*8):Math.min(1,(1-k)*4);
   if(e.id==='bamboo'){
    const dx=(o.x-p.x)/z,dy=(o.y-p.y)/z;
    c.save();c.scale(1,.525);c.beginPath();c.moveTo(dx,dy/.525);c.lineTo(0,0);c.lineCap='round';
    for(const [width,color] of [[2*w,col+'dd'],[2*w-5,'#695c22']]){c.lineWidth=width;c.strokeStyle=color;c.stroke()}
    c.restore();
    for(let i=0;i<12;i++){const q=(i/12+t*.75)%1;oval(c,dx*(1-q),dy*(1-q),5,2,col,Math.atan2(dy,dx))}
   }else{
    c.beginPath();c.ellipse(0,0,w,h,0,0,TAU);
    if(e.id==='frost'){c.moveTo(54.3,0);c.ellipse(0,0,54.3,28.5,0,0,TAU)}
    c.fillStyle=col+'42';c.fill('evenodd');c.strokeStyle=col;c.lineWidth=2.5;c.stroke();
    if(warn){c.beginPath();c.ellipse(0,0,w+4,h+3,0,-Math.PI/2,-Math.PI/2+wind*TAU);c.strokeStyle='#fff5c9';c.lineWidth=3;c.stroke()}
    if(!warn&&e.id==='slate'){c.beginPath();c.ellipse(0,0,w*k,h*k,0,0,TAU);c.strokeStyle='#eedfff';c.lineWidth=8*(1-k);c.stroke()}
   }
  }else{
   if(!warn){
    c.globalAlpha=Math.min(1,(1-k)*4);
    const count=r.quality==='low'?10:22;
    for(let i=0;i<count;i++){
     const a=i*2.39996+t*.15,q=(i*.618+t*.6)%1,d=e.id==='frost'?.55+.4*(i%4)/3:e.id==='slate'?k:Math.sqrt((i+.5)/count);
     let x=Math.cos(a)*d*w,y=Math.sin(a)*d*h;
     if(e.id==='reed'){c.globalAlpha=.25*Math.min(1,(1-k)*4);glow(c,x,y-q*18,38,col);continue}
     if(e.id==='bamboo'){x=(o.x-p.x)/z*(1-k);y=(o.y-p.y)/z*(1-k)+Math.sin(i)*12}
     y-=q*26;glow(c,x,y,10,col);
     if(e.id==='canopy'){oval(c,x,y,9,3,'#98d75b',a);oval(c,x+3,y-2,5,1.3,'#e2ff8e',a)}
     else if(e.id==='orchard'){c.fillStyle='#ffe4ef';c.fillRect(x-4,y-1,8,2);c.fillRect(x-1,y-4,2,8)}
     else if(e.id==='frost'){for(let j=0;j<3;j++)oval(c,x,y,6,1,'#e1fbff',j*Math.PI/3+t)}
     else if(e.id==='slate'){oval(c,x,y,7,4,'#67567a',a);oval(c,x,y-2,5,2,col,a)}
     else {c.fillStyle=col;c.fillRect(x,y,3,7);c.fillStyle='#fff7cd';c.fillRect(x,y,2,3)}
    }
   }
   if(warn){
    const x=(o.x-p.x)/z,y=(o.y-p.y)/z-83;
    c.font='bold 12px system-ui';c.textAlign='center';const msg=s[0]+' '+Math.max(0,e.at-g.time).toFixed(1),width=c.measureText(msg).width+14;
    c.fillStyle='#0f1c20eb';c.fillRect(x-width/2,y-13,width,20);c.fillStyle=col;c.fillText(msg,x,y+1);c.fillRect(x-width/2,y+6,width*wind,2);
   }
  }
  c.restore();
 }
}
R.drawGround=function(...args){const out=ground.apply(this,args);paint(this,false);return out};
R.drawAtmosphere=function(...args){const out=atmosphere.apply(this,args);paint(this,true);return out};
})();
