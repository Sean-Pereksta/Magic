/* A city owns a finite roster. Only nearby cities run this half-second
   director. Individual members still use the regular movement, visibility,
   regional specialties, squad logic and save format. */
(()=>{
'use strict';
const P=ATSGame.prototype,labels=['Patrol','District alert','Garrison mobilized','City lockdown'];
const teams=[
 {name:'Watch',roles:['leader','guard','tracker','rifleman']},
 {name:'Relief',roles:['leader','rifleman','medic','ranger','shield']},
 {name:'Guard',roles:['leader','shield','rifleman','heavy','medic','engineer']}
];
const capacity=s=>32+8*Math.max(0,Math.min(2,(s.tier||3)-3));
const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y),point=p=>({x:p.x,y:p.y});
const nearest=(list,p)=>list.reduce((a,b)=>distance(a,p)<distance(b,p)?a:b);
const local=h=>h.hp>0&&!h.operationId&&!h.raidTarget&&!h.responseAllocated&&!h.prisonGuard;
function state(s){
 return s.cityResponse??={stage:0,remaining:capacity(s),deployed:0,started:0,lastContact:-100,nextWave:0,active:0,teams:0,waves:0};
}
function detach(g,h){
 const old=g.forces.squads.get(h.squadId);if(!old)return;
 old.members=old.members.filter(id=>id!==h.id);
 if(!old.members.length){
  g.forces.squads.delete(old.id);
  const p=g.forces.platoons.get(old.platoonId);
  if(p){p.squads=p.squads.filter(id=>id!==old.id);if(!p.squads.length)g.forces.platoons.delete(p.id)}
 }
}
function organize(g,s,people,posts){
 // Split the ordinary installation guard ring once, before its first update.
 // A squad keeps its district assignment if streaming temporarily unloads it.
 const fresh=people.filter(h=>!h.cityTeam);
 for(let i=0;i<fresh.length;i+=4){
  const members=fresh.slice(i,i+4),post=posts[(i/4)%posts.length];
  for(const [j,h] of members.entries()){
   detach(g,h);h.cityTeam='District watch';h.cityPost=point(post);
   if(!s.cityMustered){
    const pos=g.findOpen(post.x+(j%2?20:-20),post.y+(j<2?20:-20));
    if(!g.world.blocked(pos.x,pos.y,10)&&distance(g.king,pos)>115){
     Object.assign(h,pos,{homeX:pos.x,homeY:pos.y,patrolX:pos.x,patrolY:pos.y});
    }
   }
  }
  g.forces.createSquad(members,post,{order:'Defend Base',siteId:s.id});
 }
 if(fresh.length)s.cityMustered=true;
 const missing=new Map();
 for(const h of people)if(!g.forces.squads.get(h.squadId)?.members.includes(h.id)){
  const key=h.squadId||h.id;if(!missing.has(key))missing.set(key,[]);missing.get(key).push(h)
 }
 for(const members of missing.values())g.forces.createSquad(members,members[0].cityPost||s,{order:'Defend Base',siteId:s.id});
}
function dispatch(g,s,r,people,posts){
 if(!r.remaining||!s.strength||g.time<r.nextWave)return;
 const buildings=s.objects.map(id=>g.world.objects.get(id)).filter(o=>o?.type==='barracks');
 if(buildings.length&&!buildings.some(o=>!o.dead&&o.hp>0))return;
 const peak=capacity(s)+8,stageLimit=[0,16,Math.ceil(peak*.68),peak][r.stage];
 const room=Math.min(stageLimit-people.length,r.remaining,s.strength,g.activeHumanCapacity()-g.humans.length-g.vehicles.reduce((n,v)=>n+Math.max(0,v.troops||0),0));
 if(room<1)return;
 let budget=g.responseBudget-g.forceWeight();
 const team=teams[r.stage-1],members=[];
 // The city sends people from existing districts. Avoid appearing on top of
 // the player, and leave blocked or unaffordable slots in reserve.
 const sources=posts.filter(p=>distance(p,g.king)>145);
 if(!sources.length)return;
 const post=sources[r.waves%sources.length];
 for(let i=0;i<Math.min(room,team.roles.length);i++){
  const role=team.roles[i],cost=g.humanWeight(role);if(cost>budget)continue;
  let pos;
  // Select an unoccupied stretch of street even if the previous squad has
  // not left its district yet. Try a bounded set of slots and defer if full.
  for(let j=0;j<6;j++){
   const k=i+j*team.roles.length,axis=k%2,span=(Math.floor(k/2)%2?-1:1)*(20+Math.floor(k/4)*33);
   const x=post.x+(axis?span:0),y=post.y+(axis?0:span);
   if(g.world.blocked(x,y,10)||Math.hypot(x-g.king.x,y-g.king.y)<120||people.some(a=>Math.hypot(a.x-x,a.y-y)<26)||g.apeGrid.nearest(x,y,65,1,a=>a.hp>0&&!a.captive).length)continue;
   pos={x,y};break;
  }
  if(!pos)continue;
  const h=g.makeHuman(pos.x,pos.y,s);g.forces.assign(h,s,role);
  Object.assign(h,{cityTeam:team.name,cityPost:point(post),state:'search',searchTime:14,reported:true});
  members.push(h);people.push(h);budget-=cost;r.remaining--;r.deployed++;s.strength--;
 }
 if(!members.length){r.nextWave=g.time+2;return}
 g.forces.createSquad(members,r.contact,{order:'Search',siteId:s.id});
 r.waves++;r.lastTeam=team.name;r.nextWave=g.time+[0,8,6,5][r.stage];
}
function direct(g,s,r,people,posts,standDown){
 const groups=new Map();
 for(const h of people){
  const squad=g.forces.squads.get(h.squadId);if(squad&&!groups.has(squad.id))groups.set(squad.id,{squad,h});
  if(standDown){h.returningToPost=true;h.reported=false;h.targetId=null;h.aiming=null;h.state='patrol';h.suspicion=0}
 }
 r.active=people.length;r.teams=groups.size;
 if(!standDown&&(!r.stage||g.time<(r.nextOrders||0)))return;
 r.nextOrders=g.time+2;
 for(const {squad,h} of groups.values()){
  if(!standDown&&(['Fallback','Regroup'].includes(squad.order)||g.time-(h.lastSeenAt??-100)<3))continue;
  const post=h.cityPost||s;
  // Not every district empties into one pile. A portion of the original
  // watch stays home, while relief groups travel to the reported district.
  const hold=h.cityTeam==='District watch'&&distance(post,r.contact||s)>s.radius*.72&&r.stage<3;
  const dest=standDown||hold?post:r.contact;
  squad.objective=point(dest);squad.order=standDown||hold?'Defend Base':'Search';
  if(standDown){squad.observedTargetId=null;squad.density=0;squad.firingLine=null;squad.fallbackPoint=null;squad.fallbackComplete=false}
  for(const id of squad.members){const a=g.humansById.get(id);if(a){a.squadObjective=point(dest);a.squadOrder=squad.order}}
 }
}
function tick(g){
 // Reindex only after the world has added or streamed sites. No world queries
 // generate new chunks, and no timers or renderer work run for dormant cities.
 const sites=g.world.sites;
 if(!g._cityIndex||g._cityIndex.size!==sites.size||g._cityIndex.map!==sites)
  g._cityIndex={size:sites.size,map:sites,list:Array.from(sites.values()).filter(s=>s.city)};
 g._cityAlert=null;
 for(const s of g._cityIndex.list){
  if(!s.spawned||s.cleared){if(s.cityResponse){s.cityResponse.stage=0;s.cityResponse.active=s.cityResponse.teams=0}continue}
  const d=distance(g.king,s),near=d<s.radius+1050,reinforced=g._regionalSites?.has(s)||g._armySites?.has(s);
  if(!near&&!reinforced&&!s.cityResponse?.stage)continue;
  const r=state(s),posts=s.districts?.length?s.districts:s.entries?.length?s.entries:[s];
  const people=g.humans.filter(h=>h.siteId===s.id&&local(h));
  organize(g,s,people,posts);
  const inside=a=>!s.cityFortressVersion||window.ATSHumanCities.inFootprint(s,a.x-s.x,a.y-s.y);
  const visitor=(near||reinforced)&&(d<=s.radius&&g.king.hp>0&&inside(g.king)?g.king:g.apeGrid.nearest(s.x,s.y,s.radius,1,
   a=>a.hp>0&&!a.captive&&!['free','settled','young'].includes(a.state)&&inside(a))[0]);
  let standDown=false;
  if(visitor){
   if(!r.stage){r.started=g.time;r.nextWave=g.time+(s.alarmDown?10:3);s.known=true}
   r.lastContact=g.time;
   // Send a district report, not a continuous exact target lock.
   const district=nearest(posts,visitor);r.contact=point(district);r.district=district.name||'City center';
   // A disabled district can still defend itself but cannot draw a citywide
   // response. Existing squads stay in the world when coordination is lost.
   const elapsed=g.time-r.started-(s.alarmDown?12:0);
   const dark=window.ATSHumanFronts&&!window.ATSHumanFronts.online(g,s,'generator');
   const stage=dark?1:elapsed>=22?3:elapsed>=8?2:1;
   if(stage!==r.stage){
    r.stage=stage;r.nextOrders=0;
    g.notify(s.name+' · '+labels[stage]+' · '+r.district,'red');g.sound('alarm',.45,s.x);
   }
   s.alarm=!s.alarmDown;s.alarmUntil=s.alarm?g.time+12:0;
   dispatch(g,s,r,people,posts);
  }else if(r.stage&&g.time-r.lastContact>=12){
   r.stage=0;standDown=true;s.alarm=false;s.alarmUntil=0;
   if(near)g.notify(s.name+' · Patrols returning to their districts.','gold');
  }
  direct(g,s,r,people,posts,standDown);
  if(near&&r.stage&&(!g._cityAlert||d<distance(g.king,g._cityAlert)))g._cityAlert=s;
 }
}
const update=P.update;
P.update=function(dt,...args){
 const out=update.call(this,dt,...args);
 if(!this.ended&&this.time>=(this._cityClock||0)){this._cityClock=this.time+.5;tick(this);window.ATSMotorPools?.tick(this)}
 return out;
};
// City alarms use their own finite roster. Keep explicit campaign operations
// and settlement raids in the existing military director.
const raid=P.spawnRaid;
P.spawnRaid=function(s,target,village=false,options={}){
 if(s?.city&&!village&&!options.operationId)return false;
 return raid.call(this,s,target,village,options);
};
window.ATSCityResponse={labels,capacity,tick};
if(!window.ATSRenderer)return;
const R=ATSRenderer.prototype,draw=R.draw;
R.draw=function(g,...args){
 const out=draw.call(this,g,...args),s=g._cityAlert,r=s?.cityResponse;
 if(!r?.stage||s.cleared)return out;
 const c=this.ctx,w=Math.min(this.w-24,302),x=(this.w-w)/2,y=12;
 c.save();c.setTransform(this.dpr,0,0,this.dpr,0,0);
 const color=['','#eec16d','#ff995a','#ff6860'][r.stage];
 if(this.w<880||this.h<500){
  const short=this.w<340,width=short?40:68,left=this.w-width-10;
  c.fillStyle='#171f24ed';c.fillRect(left,60,width,23);
  c.fillStyle=color;c.font='bold 11px system-ui';c.textAlign='center';c.textBaseline='middle';
  c.fillText((short?'! ':'Alert ')+r.stage,left+width/2,72);
  c.restore();return out;
 }
 c.fillStyle='#171f24ed';c.fillRect(x,y,w,48);
 c.fillStyle=color;c.fillRect(x,y,4,48);
 c.textAlign='left';c.textBaseline='middle';c.font='bold 14px system-ui';
 c.fillText(labels[r.stage]+' · '+s.name,x+12,y+15,w-20);
 c.fillStyle='#f2e9cc';c.font='12px system-ui';
 c.fillText(r.teams+' squads   ·   '+r.active+' active   ·   '+r.remaining+' reserves',x+12,y+34,w-20);
 c.restore();return out;
};
})();
