/* Shared troop spacing and off-duty village activity. All movement still goes
 * through the live navigation and collision systems. Times are game seconds. */
(() => {
'use strict';
const slots=[[0,0],[-21,-12],[21,-12],[-30,-37],[30,-37],[0,-52]];
const hash=id=>ATSUtil.hash(id)>>>0;
const SQ=Math.sqrt,PI=Math.PI,dist=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const formations=new WeakMap(),villagePlans=new WeakMap(),WINDOW=45;
function followEligible(a) {
  return a&&a.hp>0&&a.state==='follow'&&!a.armyOrder&&!a.kingdomMission&&!a.divisionId&&
    !a.scoutMission&&!a.wallClimb&&!a.palisadeClimb&&!a.siegeTransition&&!a.infiltration;
}
function formation(nav) {
  let f=formations.get(nav);
  if(!f) {
    f={bands:new Map(),members:new Map(),space:new Set(),vacant:[],next:0,history:[],
      trailLength:0,heading:0,lastKing:null,lastTime:-1,updatedBridge:0,cleaner:null};
    formations.set(nav,f);
  }
  return f;
}
function assign(f,a) {
  let entry=f.members.get(a.id);
  if(entry&&entry.actor===a)return entry;
  if(entry)release(f,entry);
  let b=f.space.values().next().value;
  if(!b) {
    const id=f.vacant.pop()??f.next++;
    b={id,members:Array(6).fill(null),count:0,fold:0,until:0,nextSense:0,lastSense:0};
    const ring=Math.floor((SQ(1+8*id/6)-1)/2)+1,prior=3*(ring-1)*ring;
    const angle=(id-prior)/(6*ring)*2*PI+(ring%2)*.32;
    b.side=Math.sin(angle)*ring*88;b.rear=Math.cos(angle)*ring*88;
    f.bands.set(id,b);f.space.add(b);
  }
  const index=b.members.indexOf(null);
  const phase=hash(a.id)%997/997*2*PI;
  entry={actor:a,band:b,index,sine:Math.sin(phase),cosine:Math.cos(phase),
    side:b.side+slots[index][0],rear:b.rear+slots[index][1],sway:a.species==='gibbon'||a.species==='capuchin'?6:3};
  b.members[index]=entry;b.count++;f.members.set(a.id,entry);
  if(b.count===6)f.space.delete(b);
  return entry;
}
function release(f,e) {
  const b=e.band;
  b.members[e.index]=null;f.members.delete(e.actor.id);b.count--;
  if(b.count)f.space.add(b);
  else {f.space.delete(b);f.bands.delete(b.id);f.vacant.push(b.id)}
}
function sampleKing(f,nav,king) {
  if(f.lastTime===nav.time)return;
  f.lastTime=nav.time;
  const last=f.history.at(-1),d=last?dist(last,king):0;
  if(!last||d>260){f.history=[{x:king.x,y:king.y,s:0}];f.trailLength=0;f.heading=king.dir||0}
  else if(d>=7) {
    f.trailLength+=d;f.history.push({x:king.x,y:king.y,s:f.trailLength});
    if(f.history.length>96)f.history.shift();
    const target=Math.atan2(king.y-last.y,king.x-last.x);
    f.heading+=.35*Math.atan2(Math.sin(target-f.heading),Math.cos(target-f.heading));
  }
  f.cos=Math.cos(f.heading);f.sin=Math.sin(f.heading);
  f.sine=Math.sin(f.trailLength/21);f.cosine=Math.cos(f.trailLength/21);
  if(nav.time>=f.updatedBridge) {
    f.bridge=!!nav.world.crossingAt?.(king.x,king.y);
    f.updatedBridge=nav.time+.16;
  }
  // Ordinary followers enter lazily. Release abandoned slots in constant work
  // even when several hundred apes have just obeyed a new field command.
  for(let i=0,budget=Math.min(4,f.members.size);i<budget;i++) {
    f.cleaner??=f.members.values();const next=f.cleaner.next();
    if(next.done){f.cleaner=null;break}
    if(!followEligible(next.value.actor))release(f,next.value);
  }
}
function trail(f,king,back) {
  const history=f.history,s=f.trailLength+dist(king,history.at(-1))-back;
  let lo=0,hi=history.length-1;
  while(lo<hi){const mid=(lo+hi+1)>>1;if(history[mid].s<=s)lo=mid;else hi=mid-1}
  const a=history[lo],b=history[lo+1]||king,span=dist(a,b);
  if(!span||s<=a.s)return {x:a.x,y:a.y};
  const t=Math.min(1,(s-a.s)/span);return {x:a.x+(b.x-a.x)*t,y:a.y+(b.y-a.y)*t};
}
// A band uses one clearance observation per quarter second. Navigation's
// existing per-actor followTarget does the final shore and passage checks.
function bandGoal(nav,king,a) {
  const f=formation(nav);sampleKing(f,nav,king);
  const e=assign(f,a),b=e.band,t=nav.time;
  if(t>=b.nextSense) {
    const elapsed=b.nextSense?Math.min(1,t-b.lastSense):.25;
    b.lastSense=t;b.nextSense=t+.25;
    if(f.bridge||b.members.some(x=>x&&(x.actor._navCrossing||x.actor._followSlot?.scale<.55&&x.actor._followSlot.until>t)))b.until=t+.65;
    b.fold=Math.max(0,Math.min(1,b.fold+(b.until>t?2.8:-1.6)*elapsed));
  }
  // Movement-dependent sway freezes when the King stands still.
  const lateral=e.side+(f.sine*e.cosine+f.cosine*e.sine)*e.sway;
  const x=king.x+f.cos*e.rear-f.sin*lateral,y=king.y+f.sin*e.rear+f.cos*lateral;
  if(!b.fold)return {x,y};
  const narrow=trail(f,king,Math.min(480,18+e.index*19+(b.id%12)*32));
  return {x:x+(narrow.x-x)*b.fold,y:y+(narrow.y-y)*b.fold};
}
const N=ATSNavigation.prototype,nativeSlot=N.followTarget;
N.followTarget=function(a,king,x,y) {
  if(!followEligible(a)||a.retreatUntil>this.time||a.recallOrder&&dist(a,king)>150)return nativeSlot.call(this,a,king,x,y);
  // Cache a world point already approved by native clearance. Keep it fixed
  // until refresh; shifting a previously clear slot can put it inside a wall.
  const old=a._frontierFollow;
  if(!a._navCrossing&&old&&old.until>this.time&&old.revision===this.worldRevision&&
    (king.x-old.kingX)**2+(king.y-old.kingY)**2<=18**2)return old.point;
  const p=bandGoal(this,king,a);
  const point=nativeSlot.call(this,a,king,p.x,p.y),e=formations.get(this).members.get(a.id);
  a._frontierFollow={point,kingX:king.x,kingY:king.y,revision:this.worldRevision,until:this.time+.16+(e.index/6)*.12};
  return point;
};

function arrangeMarch(units,dx,dy) {
  const bands=Math.ceil(units.length/6),width=Math.ceil(Math.sqrt(bands));
  for(let i=0;i<units.length;i+=6) {
    const members=units.slice(i,i+6),ids=members.map(a=>a.id),band=i/6;
    const side=((band%width)-(Math.min(width,bands-Math.floor(band/width)*width)-1)/2)*112;
    const back=Math.floor(band/width)*102;
    for(let j=0;j<members.length;j++){
      const a=members[j];if(!a.armyOrder)continue;
      const lateral=side+slots[j][0],longitudinal=slots[j][1]-back;
      a.armyOrder.offset={x:dx*longitudinal-dy*lateral,y:dy*longitudinal+dx*lateral};
      a.armyOrder.frontierBand={leader:ids[0],slot:j,members:ids};
    }
  }
}
function travel(g,a,goal,d) {
  if(d<70||a._navCrossing||a.siegeTransition||a.onWallId||a.palisadeClimb)return null;
  const band=a.armyOrder.frontierBand,lead=g.apesById.get(band.leader);
  if(!lead||lead.hp<=0||lead.armyOrder?.frontierBand?.leader!==band.leader)return null;
  const dx=(goal.x-a.x)/d,dy=(goal.y-a.y)/d;
  let pace=1;
  if(lead!==a){
    const lag=(lead.x-a.x)*dx+(lead.y-a.y)*dy;
    pace+=Math.max(-.08,Math.min(.18,(lag-38)/370));
  }else if(g.time>=(a._frontierBandCheck||0)){
    a._frontierBandCheck=g.time+.4;
    a._frontierWait=band.members.some(id=>{const peer=g.apesById.get(id);
      if(!peer||peer.hp<=0||peer.armyOrder?.frontierBand?.leader!==a.id)return false;
      const gap=(a.x-peer.x)*dx+(a.y-peer.y)*dy;return gap>100&&gap<260});
  }
  if(lead===a&&a._frontierWait)pace=.9;
  const gait=(a.species==='gibbon'||a.species==='capuchin'?6:3)*Math.sin(d/30+band.slot);
  return {x:goal.x-dy*gait,y:goal.y+dx*gait,pace};
}

function alarm(g,s) {
  return !!(s.attack||s.frontierAlarm?.until>g.time||s.regionalAlarm?.until>g.time);
}
function quietClock(g,s) {
  const active=alarm(g,s);
  // Small durable clock survives a save during an alarm or halfway through a shift.
  let c=s.frontierLeisureClock;
  if(!c||!Number.isFinite(c.at)||c.at>g.time)c=s.frontierLeisureClock={at:g.time,elapsed:0,paused:active};
  if(c.paused!==active){
    if(!c.paused)c.elapsed+=g.time-c.at;
    c.at=g.time;c.paused=active;
    // Coarse offscreen movement may have cached a seat for several seconds.
    // Invalidate that target on the alarm edge, just as a near actor abandons it.
    for(const a of g.settlementMembers?.get(s.id)||[]) {
      if(!a._frontierSeated&&a.activity!=='walking to leisure')continue;
      delete a._frontierSeated;delete a._activityTarget;a._activityAt=0;
    }
  }
  return c.elapsed+(c.paused?0:g.time-c.at);
}
function available(a,s) {
  if(a.hp<=0||!['settled','young'].includes(a.state)||a.kingdomMission||a.armyOrder||a.divisionId||a.trainingFacilityId||
    a.towerId||a.id===s.governorId||a.id===s.leadershipCourse?.id||a.scoutMission||a.villageReport||a.captive||
    a.recoveryRemaining>0||a.expeditionCargo||a.materialProjectId||a.engineerRepairId||a.carrying||a.workTargetId||
    a.frontierGesture||a.hitTimer>0||a.attackTimer>0||a.wallClimb||a.palisadeClimb||a.blastReaction)return false;
  if(a.state==='young')return true;
  if(a.job==='guardian')return !a.garrisonPost||!a.garrisonPost.targetId&&['reserve','emergency'].includes(a.garrisonPost.role);
  if(a.job==='builder'||a.job==='lumber'){
    const projects=s.projects||[],old=s._frontierWork;
    if(!old||old.age!==s.age||old.count!==projects.length)s._frontierWork={
      age:s.age,count:projects.length,busy:projects.some(p=>!p.done&&!p.awaitingPlot&&!p.waiting)
    };
    return !s._frontierWork.busy;
  }
  return !a.job||a.job==='resident';
}
const islandActivities={
  'Tidemill Delta':['sharing fruit','grooming'], 'Emberglass Caldera':['watching stone skips','resting'],
  'Lantern Karst':['watching moths','grooming'], 'Orchard Viaduct':['sharing pears','socializing']
};
function book(g,s,clock) {
  let plan=villagePlans.get(s);
  const members=g.settlementMembers.get(s.id)||[],shift=Math.floor(clock/WINDOW);
  if(plan&&plan.shift===shift&&plan.count===members.length&&
    (plan.revision===g.world.navRevision||g.time<plan.refresh))return plan;
  const habitat=window.ATSHabitats?.label(g.world,s.x,s.y);
  const [label,pose]=islandActivities[habitat]||[['sharing fruit','socializing'],['resting in the shade','resting'],['grooming together','grooming']][(hash(s.id)+shift)%3];
  plan={shift,count:members.length,refresh:g.time+6,revision:g.world.navRevision,seats:new Map(),label,pose};
  villagePlans.set(s,plan);
  const eligible=members.filter(a=>available(a,s));
  // A village without organized posts still keeps half its available guards.
  let unposted=eligible.filter(a=>a.job==='guardian'&&!a.garrisonPost).length;
  unposted=Math.floor(unposted/2);
  const group=eligible.filter(a=>a.job!=='guardian'||a.garrisonPost||unposted-->0);
  if(!s.zones?.length)g.colonies.init(s);
  const center=g.colonies.zone(s,'communal')||s;
  const claimed=new Set();
  for(let base=0;base<group.length;base+=4) {
    const pair=Math.floor(base/4),cohort=(shift+pair)%2;
    const first=base+cohort*2;
    if(first>=group.length)continue;
    const booked=[];
    // Residents share paired seats opposite one another. Physical checks are
    // bounded and run once per booking, independently of visible actor count.
    for(let attempt=0;attempt<4;attempt++){
      const angle=(pair+attempt*.24)*2.39996323,rad=37+Math.sqrt(pair)*30+attempt*9;
      const x=center.x+Math.cos(angle)*rad,y=center.y+Math.sin(angle)*rad;
      const positions=[{x:x-Math.sin(angle)*13,y:y+Math.cos(angle)*13},{x:x+Math.sin(angle)*13,y:y-Math.cos(angle)*13}];
      const keys=positions.map(p=>Math.floor(p.x/12)+','+Math.floor(p.y/12));
      if(keys.some(k=>claimed.has(k))||positions.some(p=>g.world.actorBlocked?.(p.x,p.y,10,'ape')||g.world.waterBlocked?.(p.x,p.y,10)))continue;
      for(let j=0;j<2&&first+j<group.length&&first+j<base+4;j++){
        const a=group[first+j],p=positions[j];claimed.add(keys[j]);
        const seat={x:p.x,y:p.y,id:a.id,partner:null};plan.seats.set(a.id,seat);booked.push(seat);
      }
      break;
    }
    if(booked.length===2){booked[0].partner=booked[1];booked[1].partner=booked[0]}
  }
  return plan;
}
function booking(g,a,s) {
  const clock=quietClock(g,s);
  if(alarm(g,s)||!available(a,s))return null;
  const plan=book(g,s,clock),seat=plan.seats.get(a.id);
  return seat?{plan,seat}:null;
}
function overview(g,s) {
  const clock=quietClock(g,s),onAlert=alarm(g,s);
  if(onAlert)return {resting:0,heading:0,activity:'At defense posts',secondsLeft:WINDOW-clock%WINDOW,alarm:true};
  const plan=book(g,s,clock);
  let resting=0,heading=0;
  for(const seat of plan.seats.values()){
    const a=g.apesById.get(seat.id);
    if(!a||!available(a,s))continue;
    if(dist(a,seat)<=10)resting++;else heading++;
  }
  return {resting,heading,activity:plan.label,secondsLeft:WINDOW-clock%WINDOW,alarm:false};
}
const C=ATSSettlements.prototype,activity=C.activityTarget,tick=C.tick;
C.tick=function(s,...args) {
  const value=tick.call(this,s,...args);quietClock(this.game,s);return value;
};
C.activityTarget=function(a,s) {
  const g=this.game,choice=booking(g,a,s);
  if(!choice){delete a._frontierSeated;return activity.call(this,a,s)}
  const {plan,seat}=choice,arrived=dist(a,seat)<=5;
  a._frontierSeated=arrived;
  a.activity=arrived?plan.pose:'walking to leisure';
  if(arrived&&seat.partner){const peer=g.apesById.get(seat.partner.id);if(peer&&dist(peer,seat.partner)<=10)a.dir=Math.atan2(peer.y-a.y,peer.x-a.x)}
  return {x:arrived?a.x:seat.x,y:arrived?a.y:seat.y,speed:(a.speed||90)*.72,activity:a.activity,carrying:false};
};
const T=ATSApeTactics.prototype,combat=T.combat;
T.combat=function(a,dt,s){
  // Unstaffed reserve guards otherwise have a permanent garrison 'combat'
  // handler even in peace. Allow off-duty guards to reach their booked seats.
  if(s&&a.job==='guardian'&&booking(this.g,a,s))return false;
  if(s&&a._frontierSeated&&(alarm(this.g,s)||!available(a,s)))delete a._frontierSeated;
  return combat.call(this,a,dt,s);
};
window.ATSFrontierLife={overview,bandGoal,arrangeMarch,travel};
})();
