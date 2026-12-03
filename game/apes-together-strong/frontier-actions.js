/* Regional encounters share the normal projectile, movement, perception and
   damage paths. Each specialist chooses a different pace and position. */
(()=>{
'use strict';
const P=ATSGame.prototype,F=ATSForces.prototype;
const styles={
 canopy:{range:485,damage:68,delay:3.1,description:'Sniper. Pauses to aim at one position. Move when the small amber marker appears.'},
 bamboo:{range:192,damage:18,delay:1.85,description:'Hit and run. Fires twice, retreats, then circles back.'},
 reed:{range:255,damage:24,delay:1.3,description:'Skirmisher. Fires while moving sideways and frequently changes direction.'},
 frost:{range:285,damage:21,delay:2.5,description:'Frost shot. A direct hit briefly freezes one ape and slows it while thawing. A blue crystal marks the affected ape.'},
 slate:{range:308,damage:28,delay:2.35,description:'Heavy guard. Plants its feet and fires three quick shots, then pauses.'},
 ash:{range:210,damage:31,delay:1.65,description:'Engineer. Stays near damaged structures and fires occasional single shots.'},
 orchard:{range:215,damage:18,delay:1.5,description:'Medic. Keeps its distance and follows wounded allies between shots.'}
};
const descriptions=Object.fromEntries(Object.entries(styles).map(([k,v])=>[k,v.description]));
const range=F.range,update=F.update,movement=F.combatMovement,shoot=P.shoot,hurt=P.hurt,move=P.move;
F.range=function(h){return styles[h.frontier]?.range??range.call(this,h)};
F.update=function(h,dt){
 if(!styles[h.frontier])return update.call(this,h,dt);
 if(h.state!=='combat'||h.hitTimer>0||h.scoped?.target!==h.targetId||h.scoped?.until+1<this.game.time)h.scoped=null;
 // Suppress the inherited class special while retaining squad commands, alarm
 // duty and village assignments. The roster still stores the original role.
 const role=h.role;h.role='guard';
 try{return update.call(this,h,dt)}finally{h.role=role}
};
F.combatMovement=function(h,a,dt,options={}){
 const g=this.game,s=styles[h.frontier];
 if(!s||h.onWallId||h.siegeTransition||['Fallback','Retreat','Regroup'].includes(options.order))return movement.call(this,h,a,dt,options);
 const dx=a.x-h.x,dy=a.y-h.y,d=Math.hypot(dx,dy)||1,x=dx/d,y=dy/d;
 h.moving=false;
 const go=(u,v,speed)=>g.move(h,u,v,speed,dt);
 const side=(Math.floor(g.time/1.9)+(ATSUtil.hash(h.id)%2))%2?1:-1;
 const support=h.frontier==='ash'||h.frontier==='orchard';
 if(support&&!(h.helpCheck>g.time)){
  h.helpCheck=g.time+.65;
  const medic=h.frontier==='orchard',pool=medic?g.humanGrid.near(h.x,h.y,165):g.world.getObjects(h.x,h.y,155);
  const ally=pool.find(o=>o!==h&&!o.dead&&o.hp>0&&o.hp<o.maxHp&&
    (medic||(o.faction==='human'||h.siteId&&h.siteId===o.siteId)&&['wall','gate','barracks','tower','generator'].includes(o.type))&&
    Math.hypot(h.x-o.x,h.y-o.y)<160&&g.world.lineClear(h.x,h.y,o.x,o.y));
  h.helpPoint=ally?{x:ally.x,y:ally.y}:null;
 }
 if(h.frontier==='bamboo'&&g.time<h.withdrawUntil)go(-x-.42*y*side,-y+.42*x*side,108);
 else if(h.helpPoint){
  const u=h.helpPoint.x-h.x,v=h.helpPoint.y-h.y;
  if(Math.hypot(u,v)>58)go(u,v,67);
 }else if(d>s.range*.91&&!h.scoped)go(x,y,h.frontier==='bamboo'?104:59);
 else if(h.frontier==='reed')go(-side*y+x*(d>200?.6:d<90?-.8:0),side*x+y*(d>200?.6:d<90?-.8:0),62);
 else if(h.frontier==='bamboo'&&!h.volley&&d>118)go(x-.35*y*side,y+.35*x*side,93);
 else if((support||h.frontier==='frost'||h.frontier==='canopy')&&d<85&&!h.scoped)go(-x,-y,52);
 h.dir=Math.atan2(dy,dx);return h.moving;
};
P.shoot=function(h,a){
 const s=styles[h.frontier];
 if(!s)return shoot.call(this,h,a);
 if(this.time<h.withdrawUntil)return;
 const sniper=h.frontier==='canopy';
 if(sniper){
  if(h.lastHit>=h.scoped?.until-1.15)h.scoped=null;
  if(!h.scoped||h.scoped.target!==a.id||this.time>h.scoped.until+1){
   h.scoped={x:a.x,y:a.y,elevation:a.elevation||0,target:a.id,until:this.time+1.15};
   this.sound('warning',.28,h.x);return;
  }
  if(this.time<h.scoped.until)return;
  a=h.scoped;h.scoped=null;
 }
 const first=this.bullets.length,role=h.role,kind=h.kind;
 h.role='guard';h.kind=sniper?'sniper':'rifle';
 try{shoot.call(this,h,a)}finally{h.role=role;h.kind=kind}
 if(this.bullets.length===first)return;
 const b=this.bullets[first],difficulty=this.difficulty==='wanderer' ? .7 : this.difficulty==='relentless'?1.15:1;
 b.damage=s.damage*difficulty;b.frontier=h.frontier;
 const count=h.frontier==='slate'?3:h.frontier==='bamboo'?2:1;
 h.volley=((h.volley||0)+1)%count;
 h.shootTimer=h.volley ? .22 : s.delay/difficulty;
 if(h.frontier==='bamboo'&&!h.volley)h.withdrawUntil=this.time+1.05;
};
P.hurt=function(a,n,src){
 const before=a.hp,result=hurt.call(this,a,n,src);
 if(src?.type==='bullet'&&src.frontier==='frost'&&a.hp>0&&a.hp<before&&!(a.frostImmune>this.time)){
  a.frozenUntil=this.time+.36;a.thawUntil=this.time+1.55;a.frostImmune=this.time+3.8;
 }
 return result;
};
P.move=function(a,x,y,speed,...rest){
 if(a.frozenUntil>this.time){a.moving=false;return}
 return move.call(this,a,x,y,a.thawUntil>this.time?speed*.62:speed,...rest);
};
const restore=ATSGame.fromJSON;
ATSGame.fromJSON=function(...args){
 const g=restore.apply(this,args);
 delete g.king.frontierEvents;
 for(const a of [g.king,...g.apes,...g.humans]){
  for(const key of ['vineUntil','mistUntil','chillUntil','castReady','castLock','pulseResist'])delete a[key];
 }
 return g;
};
window.ATSFrontierActions={descriptions,styles};
if(!window.ATSRenderer)return;
const R=ATSRenderer.prototype,bullets=R.drawBullets,threats=R.drawThreats;
R.drawBullets=function(c,list){
 bullets.call(this,c,list);c.save();c.fillStyle='#91edff';
 for(const b of list)if(b.frontier==='frost'){
  const p=this.project(b.x,b.y,b.z??20);
  c.beginPath();c.arc(p.x,p.y,2.8,0,Math.PI*2);c.fill();
 }
 c.restore();
};
R.drawThreats=function(g){
 threats?.call(this,g);
 const c=this.ctx;c.save();
 for(const h of g.humans){
  const a=h.scoped;if(!a||h.hp<=0||a.until<g.time||h.state!=='combat')continue;
  const p=this.project(a.x,a.y,a.elevation||0);
  if(!this.visible(p,18))continue;
  c.strokeStyle='#ffbf64';c.lineWidth=2;c.beginPath();c.arc(p.x,p.y,7+5*Math.min(1,a.until-g.time),0,Math.PI*2);c.stroke();
  c.fillStyle='#ffbf64';c.fillRect(p.x-1.5,p.y-1.5,3,3);
 }
 const mark=a=>{
  if(!(a.thawUntil>g.time)||a.hp<=0)return;
  const p=this.project(a.x,a.y,(a.elevation||0)+69);if(!this.visible(p,12))return;
  c.fillStyle=a.frozenUntil>g.time?'#ecffff':'#67dfff';c.strokeStyle='#174d76';c.lineWidth=1.5;
  c.beginPath();c.moveTo(p.x,p.y-7);c.lineTo(p.x+4,p.y);c.lineTo(p.x,p.y+7);c.lineTo(p.x-4,p.y);c.closePath();c.fill();c.stroke();
 };
 mark(g.king);for(const a of g.apes)mark(a);
 c.restore();
};
})();
