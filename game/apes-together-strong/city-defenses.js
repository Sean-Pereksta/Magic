/* Human city sentries mark a spot on the ground before firing an ordinary
   projectile. A target may sidestep the mark or use structures for cover. */
(() => {
'use strict';
const reach=265,windup=1.2,reload=3.4,speed=470;
const active=new WeakMap();
const standing=o=>o?.type==='cityTurret'&&o.hp>0&&!o.dead;
const fieldApe=a=>a.hp>0&&!a.captive&&!a.prisoner&&!['free','settled','young'].includes(a.state);
const height=o=>(o.visualHeight||o.height||55)+7;
const aim=o=>standing(o)?o.turretAim||null:null;

function clear(g,o,mark){
  const opts={za:height(o),zb:mark.z,projectile:true};
  return g.siege?g.siege.clearRay(o,mark,opts):g.world.lineClear(o.x,o.y,mark.x,mark.y);
}
function acquire(g,o){
  // Only check sight on the nearest few eligible actors, including the King
  // (the normal ape grid already indexes him).
  for(const a of g.apeGrid.nearest(o.x,o.y,reach,4,fieldApe)){
    const mark={x:a.x,y:a.y,z:(a.elevation||a.wallClimbHeight||0)+18};
    if(!clear(g,o,mark))continue;
    o.turretAim={...mark,started:g.time,fireAt:g.time+windup};
    return;
  }
}
function shoot(g,o,mark){
  const dx=mark.x-o.x,dy=mark.y-o.y,d=Math.hypot(dx,dy);
  if(d<1||!clear(g,o,mark))return;
  const ux=dx/d,uy=dy/d;
  // Start beyond the near face of the tower, so the native bullet integrator
  // still tests all other buildings, including the wall across the street.
  const edge=Math.min((o.w/2||o.r||20)/Math.abs(ux),(o.h/2||o.r||20)/Math.abs(uy));
  const muzzle=Math.min(d*.92,edge+4);
  const x=o.x+ux*muzzle,y=o.y+uy*muzzle,z=height(o)+(mark.z-height(o))*muzzle/d;
  const difficulty=g.difficulty==='wanderer'?.7:g.difficulty==='relentless'?1.15:1;
  g.bullets.push(g.bulletPool.take({x,y,px:x,py:y,z,pz:z,vx:ux*speed,vy:uy*speed,
    vz:(mark.z-height(o))*speed/d,damage:29*difficulty,life:(reach+24-muzzle)/speed,owner:o.id}));
  g.sound('gun',.52,o.x);
  g.effect('muzzle',x,y,{life:.16,color:'#ffdb88',dir:Math.atan2(uy,ux),z});
}
function tick(g){
  const previous=active.get(g)||[],warnings=[];
  // getSites queries only already-loaded chunks around the camera's field
  // army. A distant city never forces chunk generation to update its guns.
  const nearby=g.world.getSites(g.king.x,g.king.y,1000);
  // The same defenses face a dispatched field army while the King stays home.
  for(const group of [g._regionalSites,g._armySites])if(group)for(const site of group)if(site.city&&!nearby.includes(site))nearby.push(site);
  for(const s of nearby){
    if(!s.city||!s.spawned||s.cleared||!s.turretIds?.length)continue;
    for(const id of s.turretIds){
      const o=g.world.objects.get(id);
      if(!standing(o))continue;
      const lock=aim(o);
      if(lock&&g.time>=lock.fireAt){
        // A stale mark in a newly streamed-in city always gets a new warning.
        if(g.time-lock.fireAt<=.36)shoot(g,o,lock);
        delete o.turretAim;o.turretReadyAt=g.time+reload;
      }else if(!lock&&g.time>=(o.turretReadyAt||0)){
        acquire(g,o);
      }
      if(aim(o))warnings.push(o);
    }
  }
  for(const o of previous)if(!warnings.includes(o)&&o.turretAim)delete o.turretAim;
  active.set(g,warnings);
}
const G=ATSGame.prototype,update=G.update;
G.update=function(dt,...args){
  const result=update.call(this,dt,...args);
  if(!this.ended&&this.time>=(this._cityTurretsAt||0)){
    this._cityTurretsAt=this.time+.15;
    tick(this);
  }
  return result;
};
window.ATSCityDefenses={tick,aim};
if(!window.ATSRenderer)return;
const R=ATSRenderer.prototype,draw=R.draw,effects=R.drawEffects;
R.draw=function(g,...args){
  this._cityDefenseGame=g;
  return draw.call(this,g,...args);
};
R.drawEffects=function(c,...args){
  effects.call(this,c,...args);
  const g=this._cityDefenseGame;
  if(!g)return;
  for(const o of active.get(g)||[]){
    const mark=aim(o);
    if(!mark)continue;
    const dot=this.project(mark.x,mark.y),from=this.project(o.x,o.y,height(o)),
      phase=Math.max(0,Math.min(1,(g.time-mark.started)/windup)),zoom=this.camera.zoom;
    if(!this.visible(dot,55)&&!this.visible(from,55))continue;
    c.save();
    c.lineWidth=1.6*zoom;c.strokeStyle='#ffd286';c.setLineDash([6*zoom,5*zoom]);
    c.beginPath();c.moveTo(from.x,from.y);c.lineTo(dot.x,dot.y);c.stroke();c.setLineDash([]);
    c.strokeStyle='#ff805e';c.fillStyle='rgba(244,92,52,.14)';c.lineWidth=2.1*zoom;
    c.beginPath();c.ellipse(dot.x,dot.y,20*zoom,10*zoom,0,0,Math.PI*2);c.fill();c.stroke();
    c.strokeStyle='#fff0bb';c.beginPath();c.ellipse(dot.x,dot.y,(7+9*(1-phase))*zoom,
      (3.5+4.5*(1-phase))*zoom,0,0,Math.PI*2);c.stroke();c.restore();
  }
};
})();
