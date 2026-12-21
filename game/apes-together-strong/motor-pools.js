/* Motorized garrisons. Vehicles change from destructible parked equipment
   into regular combat actors at the same coordinates. The installation's
   finite inventory also supplies the campaign director and convoy missions. */
(()=>{
 'use strict';
 const block=124,range=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y),point=p=>({x:p.x,y:p.y});
 const lineups={
  3:['jeep','armored','truck','apc'],
  4:['jeep','armored','apc','truck','command'],
  5:['jeep','armored','apc','truck','ifv','tank']
 };
 function plan(w,s){
  const start=(s.cityCoreBlocks+2)*block;
  // Two lines of bays face an unbroken east-west avenue. Moving the yard
  // one block upland is preferable to putting even one stall on a bank.
  for(const row of [s.cityCoreBlocks-1,1,-1,-3])for(const side of [1,-1]){
   const y=row*block;
   let clear=true;
   for(let i=0;i<=3&&clear;i++)for(const j of [-1,1]){
    const x=s.x+side*(start+(i+.5)*block),v=s.y+y+j*62;
    const road=w._roadInfo(x,v);
    if(!w.dryBank(x,v,58)||w.crossingAt(x,v,90)||i<3&&Math.min(road.dx,road.dy)<55)clear=false;
   }
   if(clear)return {side,start,y};
  }
  return null;
 }
 const zone=(p,x,y)=>p&&p.side*x>p.start&&p.side*x<p.start+3*block&&Math.abs(y-p.y)<block;
 const garage=(p,x,y)=>p&&p.side*x>p.start+3*block&&p.side*x<p.start+4*block&&Math.abs(y-p.y)<block;
 function add(w,chunk,s){
  const p=s.motorPool;if(!p)return;
  s.motorBayIds=[];
  for(const [i,kind] of lineups[s.tier].entries()){
   const spec=window.ATSVehicleSpecs?.[kind],r=w.vehicleRadius(kind);
   const id=s.id+':motor:'+i,dir=p.side>0?Math.PI:0;
   const x=s.x+p.side*(p.start+block*(.5+(i>>1))),y=s.y+p.y+(i%2?45:-45);
   w._object(chunk,{id,siteId:s.id,x,y,r,w:r*2.45,h:r*1.75,type:'vehicle',parked:true,
    vehicleType:kind,dir,angle:dir,faction:'human',motorBay:true,combatTarget:true,
    hp:spec?.hp||230,destructible:true,height:32});
   s.objects.push(id);s.motorBayIds.push(id);
  }
 }
 function apron(c,s){
  const p=s.motorPool;if(!p)return;
  c.save();c.translate(p.side*p.start,p.y);c.scale(p.side,1);
  c.fillStyle='#171c1dda';c.fillRect(12,-111,356,222);
  c.fillStyle='#625f53';c.fillRect(12,-109,354,218);
  c.fillStyle='#353638';c.fillRect(12,-104,350,208);
  for(let i=0;i<9;i++)for(let j=0;j<6;j++){
   const n=(i*31+j*53)%29;
   c.fillStyle='rgba(214,207,183,'+(.06+n*.003)+')';
   c.fillRect(12+i*39,-104+j*35,38,34);
  }
  for(const side of [-1,1]){
   c.save();c.scale(1,side);
   c.fillStyle='#191d1e';c.fillRect(12,89,348,9);
   c.fillStyle='#d29942';
   for(let x=18;x<353;x+=13){
    c.beginPath();c.moveTo(x,89);c.lineTo(x+6,89);c.lineTo(x+11,98);c.lineTo(x+5,98);c.fill();
   }
   for(let i=0;i<3;i++){
    const x=i*block+16;
    c.fillStyle='#dfd3adbd';c.fillRect(x,8,91,2);c.fillRect(x,80,91,2);c.fillRect(x+91,9,2,73);
    c.fillStyle='#16191888';c.fillRect(x+80,18,3,54);
    c.fillStyle='#cfaa63';c.fillRect(x+82,18,4,54);
    c.fillStyle='#181b1c';
    for(let y=21;y<71;y+=14)c.fillRect(x+82,y,4,6);
    c.save();c.translate(x+46,44);c.scale(1,.48);
    const stain=c.createRadialGradient(0,0,1,0,0,48);
    stain.addColorStop(0,'#11121297');stain.addColorStop(1,'#1e1c1b00');
    c.fillStyle=stain;c.fillRect(-48,-48,96,96);c.restore();
   }
   c.fillStyle='#efe5c7ac';
   for(const x of [-45,-22]){
    c.beginPath();c.moveTo(x,36);c.lineTo(x+15,21);c.lineTo(x+23,21);c.lineTo(x+8,36);
    c.lineTo(x+23,51);c.lineTo(x+15,51);c.closePath();c.fill();
   }
   c.restore();
  }
  c.restore();
 }
 function parkList(g,s){
  if(!s.motorBayIds){
   s.motorBayIds=s.objects.filter(id=>{
    const o=g.world.objects.get(id);return o?.parked&&o.type==='vehicle'&&!o.loggingEquipment;
   });
  }
  return s.motorBayIds.map(id=>g.world.objects.get(id)).filter(Boolean);
 }
 function depart(g,o){
  o.dead=true;o.solid=false;o.hp=0;o.dispatched=true;o.hiddenRender=true;
  g.world.navigationChanged(o);
 }
 const armorCost=(kind,spec)=>['tank','apc','ifv'].includes(kind)?spec.budget||spec.weight||0:0;
 function spend(s,kind,cost){
  s.vehicleInventory[kind]=Math.max(0,(s.vehicleInventory[kind]||0)-1);
  s.armorCapacity=Math.max(0,(s.armorCapacity||0)-cost);
 }
 function available(g,s){
  const bays=parkList(g,s),remaining={...s.vehicleInventory};
  // A parked loss is accounted for once, including after save/load. If
  // campaign operations already used the last hull, vacate its stand.
  for(const o of bays)if(!o.dispatched&&(o.dead||o.hp<=0)&&!o.stockLost){
   o.stockLost=true;
   const kind=o.vehicleType;
   if(s.vehicleInventory[kind]>0){
    spend(s,kind,armorCost(kind,g.militaryVehicleProfile(kind).spec));
    remaining[kind]--;
   }
  }
  return bays.filter(o=>{
   if(o.dispatched||o.dead||o.hp<=0)return false;
   if(!(remaining[o.vehicleType]>0)){depart(g,o);return false}
   remaining[o.vehicleType]--;return true;
  });
 }
 function alert(g,s){
  const r=s.cityResponse;
  if(r?.stage>=2&&r.contact&&g.time-r.lastContact<5)return r.contact;
  // At an outpost a sighting must be radioed or the alarm sounded. Aim
  // for the last report, never the current coordinates of a hidden King.
  if(!s.alarm||s.alarmDown||s.alarmUntil<g.time||s.city&&r?.stage)return null;
  for(const h of g.humans)if(h.hp>0&&h.siteId===s.id&&h.reported&&Number.isFinite(h.lastX)&&Number.isFinite(h.lastY))
   return {x:h.lastX,y:h.lastY};
  return s.entrance||s;
 }
 function route(s,o,goal,slot){
  const p=s.motorPool;
  if(!p){
   const side=s.layout===1?-1:1,end=s.y+s.extentY;
   const lane=s.x-side*7,shoulder=s.approach?.[1]||s.entrance||goal;
   const direction=Math.sign(shoulder.x-s.x)||side;
   const rally=Math.min(Math.max(0,Math.abs(shoulder.x-lane)-35),88*Math.max(0,s.motorBayIds.length-slot-1));
   // Pull the lead hull along the passable supply road before stopping.
   // Leave the gate and a vehicle length outside it free for the rear rank.
   // A command base has four vehicles and a second perimeter. Its third
   // hull takes the cross-lane between rings to cover the open door.
   const flank=s.motorBayIds.length>3&&slot===2;
   const apron=end+(flank?49:122);
   return [{x:s.x+side*57,y:o.y},{x:s.x+side*57,y:end-132},
    {x:lane,y:end-126},{x:lane,y:apron},{x:lane+direction*(flank?-149:rally),y:apron}];
  }
  const x=s.x+p.side*(p.start+22),y=s.y+p.y;
  const snap=(v,a)=>a+Math.round((v-a)/block)*block;
  const tx=snap(goal.x,s.x),ty=snap(goal.y,s.y);
  // Alternate cross-streets so supporting armor can cover the trucks
  // and dismount on another corner. No coordinates follow a moving foe.
  const shift=[0,1,-1,0,-1,1][slot%6];
  const beyond=Math.sign(ty-y)||1;
  const approachX=tx+p.side*block*shift;
  const endY=slot===3?ty-beyond*block:ty;
  const first={x,y},crossing={x:approachX,y};
  // If the alarm is on the same avenue, half of a large column
  // takes the next inland street. Leave the river-side lane for carriers.
  if(slot%2&&s.motorBayIds?.length>=5&&Math.abs(goal.y-y)<=block*.76&&p.side*(x-tx)>5*block){
   const turn=tx+p.side*4*block,inside=y-(Math.sign(y-s.y)||1)*block;
   const stop=tx+p.side*block*(slot===5?2:slot===3?1:0);
   return [first,{x:turn,y},{x:turn,y:inside},{x:stop,y:inside}];
  }
  const result=[first,crossing,{x:approachX,y:endY}];
  if(slot>=4)result[2].y=ty-beyond*block;
  return result;
 }
 function begin(g,s,o,goal,state,ready){
  const kind=o.vehicleType,slot=state.sent;
  // Outpost bays feed the same narrow bend before the door. The next
  // driver must wait in the bay until the previous hull clears the turn.
  if(!s.motorPool&&g.vehicles.some(v=>v.siteId===s.id&&v.hp>0&&v.motorDispatch?.phase==='departing'&&
    v.motorDispatch.leg<3&&v.mobilityDamage<100&&v.engineDamage<100))return false;
  if(!g.vehicleRoom(kind)||!(s.vehicleInventory[kind]>0))return false;
  const {spec}=g.militaryVehicleProfile(kind,slot),cost=armorCost(kind,spec);
  if(cost>s.armorCapacity||kind==='tank'&&!g.mobilized&&g.campaignPopulation<200)return false;
  const r=spec.radius||g.world.vehicleRadius(kind),w=g.world;
  if(!w.boundsReady(o.x-r,o.y-r,o.x+r,o.y+r)){
   w.requestCorridor(o,o,{id:'motor:'+s.id});return false;
  }
  // Do not pull a second-row hull through the parked one in front.
  for(const id of s.motorBayIds){
   const b=w.objects.get(id);
   if(b&&!b.dead&&b.hp>0&&Math.abs(b.x-s.x)<Math.abs(o.x-s.x)&&Math.abs(b.y-o.y)<r+(b.r||26))return false;
  }
  if(range(o,g.king)<106||g.vehicles.some(v=>v.hp>0&&range(o,v)<r+(v.radius||25)+20)||
     g.apeGrid.nearest(o.x,o.y,r+25,1,a=>a.hp>0&&!a.captive).length||
     w.vehicleBlocked(o.x,o.y,r,kind,o.id))return false;
  const strength=Math.min(s.strength,s.cityResponse?.remaining??Infinity);
  const headroom=g.activeHumanCapacity()-g.humans.length-g.vehicles.reduce((n,v)=>n+(v.troops||0),0);
  let budget=g.responseBudget-g.forceWeight()-(spec.budget||spec.weight||4);
  if(budget<0)return false;
  const room=ready?Math.min(headroom,spec.capacity||0,strength,s.tier+1):0;
  let troops=0;
  while(troops<room){
   const cost=g.humanWeight(g.forces.militaryRole(troops));
   if(cost>budget)break;
   budget-=cost;troops++;
  }
  if(kind==='truck'&&!troops)return false;
  const path=route(s,o,goal,slot),exit=path[0];
  const v=g.makeMilitaryVehicle(s,kind,goal,troops,null,slot,o);
  if(!v)return false;
  v.dir=v.turretDir=Math.atan2(exit.y-o.y,exit.x-o.x);
  v.hp=Math.max(1,Math.round(v.maxHp*o.hp/o.maxHp));
  v.motorDispatch={origin:point(o),bay:o.id,at:g.time,exit,phase:'departing',path,leg:0,stuck:0};
  if(s.motorPool||goal===s.entrance)v.target=point(path.at(-1));
  if(!s.motorPool){
   const gate=(s.gates||s.objects).map(id=>w.objects.get(id)).find(a=>a?.type==='gate'&&a.y>s.y);
   if(gate)v.motorDispatch.gate=gate.id;
  }
  v.state='combat';
  depart(g,o);spend(s,kind,cost);
  s.strength-=troops;
  if(s.cityResponse){
   s.cityResponse.remaining-=troops;s.cityResponse.deployed+=troops;
  }
  state.sent++;state.lastKind=kind;state.lastLaunch=g.time;
  state.next=g.time+(kind==='tank'?2.5:1.75);
  if(state.sent===1){
   g.notify(s.name+' · Motor pool deploying','red');g.sound('rumble',.52,v.x);
  }
  return true;
 }
 function dispatch(g,s){
  if(!s.spawned||s.cleared||!s.vehicleInventory||!s.motorPool&&(!s.military||!s.extentY||s.prison))return;
  const bays=available(g,s);
  if(!bays.length)return;
  const goal=alert(g,s);
  if(!goal)return;
  const state=s.motorResponse??={sent:0,next:g.time+.5};
  if(s.strength<1||g.time<state.next||s.depotDown||s.fuelDown)return;
  const alive=type=>!window.ATSHumanFronts||ATSHumanFronts.online(g,s,type);
  if(!alive('depot')||!alive('fuel')||s.city&&!alive('generator'))return;
  const capacity=g.world.militaryCapacity(s);
  if(!capacity.depot||!capacity.fuel)return;
  for(const o of bays)if(begin(g,s,o,goal,state,capacity.barracks&&alive('barracks')))return;
 }
 function passage(g,gate,open){
  if(gate.dead||gate.hp<=0||gate.forcedOpen)return;
  if(open){
   if(!gate.solid&&gate.motorUntil==null)return;
   gate.motorUntil=g.time+1.55;
   if(gate.gateState==='open')return;
   gate.openedAt=g.time;
  }else{
   delete gate.motorUntil;
  }
  gate.solid=!open;
  gate.gateState=open?'open':gate.hp<gate.maxHp?'damaged':'closed';
  g.world.navigationChanged(gate);g.visibilityCache?.clear();g.siege?.pathCache?.clear();g._lightsAt=-1;
 }
 function closeGates(g){
  const sites=g.world.sites;
  if(!g._vehicleGates||g._vehicleGates.sites!==sites||g._vehicleGates.size!==sites.size){
   const gates=[];
   for(const s of sites.values())if(s.military&&!s.prison)for(const id of s.gates||[]){
    const gate=g.world.objects.get(id);if(gate?.y>s.y)gates.push(gate);
   }
   g._vehicleGates={gates,sites,size:sites.size};
  }
  for(const gate of g._vehicleGates.gates){
   if(!(gate.motorUntil<=g.time))continue;
   if(gate.dead||gate.forcedOpen){delete gate.motorUntil;continue}
   const blocked=a=>a.hp>0&&Math.abs(a.x-gate.x)<(gate.w||143)/2+(a.radius||12)+6&&
     Math.abs(a.y-gate.y)<(gate.h||22)/2+(a.radius||12)+8;
   // An offset truck may be sitting beside the entrance. Keep the gate
   // open while a hull touches the actual door, not its approach buffer.
   if(blocked(g.king)||g.vehicles.some(v=>blocked(v)&&g.world._touches(gate,v.x,v.y,(v.radius||24)+2))||g.apes.some(blocked))continue;
   // Guards need a chance to step out of the door before it closes. Use
   // ordinary walking collision. A player standing in the gap can hold it.
   let occupied=false;
   // Hold both queues until the last guard clears. Otherwise a fresh
   // sentry can walk back in during the half-second between gate checks.
   // A guard beside the alarm can be clear even while close to the door.
   for(const h of g.humans){
    if(h.hp<=0||Math.abs(h.x-gate.x)>gate.w/2+50||Math.abs(h.y-gate.y)>68)continue;
    if(blocked(h)&&g.world._touches(gate,h.x,h.y,(h.radius||10)+1))occupied=true;
    h._motorClear={id:gate.id,side:h.y>=gate.y?1:-1,until:g.time+.8};
   }
   if(occupied)continue;
   passage(g,gate,false);
  }
 }
 function yieldLane(g,h,dt){
  const a=h._motorClear,gate=g.world.objects.get(a.id);
  if(!gate||gate.dead||gate.forcedOpen||gate.solid||g.time>a.until||h.siegeTransition||h.onWallId){
   delete h._motorClear;return false;
  }
  if((h.y-gate.y)*a.side>=43){h.moving=false;return true}
  // Angle away from the tower at either jamb. Walking straight back
  // can pin a sentry in the corner between its footing and the door.
  const dx=gate.x-h.x;
  const lateral=Math.abs(dx)>gate.w*.13?Math.sign(dx)*54:0;
  g.navigation.move(h,lateral,a.side*60,82,dt,true);
  return true;
 }
 function tick(g){
  closeGates(g);
  const sites=new Set(g.world.getSites(g.king.x,g.king.y,1050));
  for(const s of g._regionalSites||[])sites.add(s);
  for(const s of g._armySites||[])sites.add(s);
  for(const s of sites)dispatch(g,s);
 }
 // Native combat steering can reverse or swerve the instant the last
 // convoy waypoint releases it. Use the same hull spacing on both sides
 // of that handoff. A damaged or stopped vehicle still occupies its lane.
 function clearance(g,v,x,y){
  if(!v.motorDispatch)return true;
  for(const other of g.vehicles){
   if(other===v||other.hp<=0||!other.motorDispatch)continue;
   const gap=(v.radius+other.radius)*(v.motorDispatch.gate?1.01:1.22)+4;
   if(Math.abs(other.x-x)>=gap||Math.abs(other.y-y)>=gap)continue;
   const next=(x-other.x)**2+(y-other.y)**2;
   if(next<gap*gap&&next<(v.x-other.x)**2+(v.y-other.y)**2)return false;
  }
  return true;
 }
 function drive(forces,v,dt){
  const m=v.motorDispatch,g=forces.game;
  if(!m||m.phase!=='departing')return false;
  const path=m.path||[m.exit];
  if(m.gate){
   const gate=g.world.objects.get(m.gate);
   if(gate&&range(v,gate)<108)passage(g,gate,true);
  }
  while(m.leg<path.length&&range(v,path[m.leg])<1.95)m.leg++;
  if(m.leg>=path.length||m.stuck>2.5){
   if(!m.gate&&m.stuck>2.5&&range(v,g.king)<430)v.target=point(v);
   m.phase='deployed';return false;
  }
  if(v.mobilityDamage>=100||v.engineDamage>=100)return true;
  const dest=path[m.leg],dx=dest.x-v.x,dy=dest.y-v.y;
  const r=v.radius+10;
  if(!g.world.boundsReady(v.x-r,v.y-r,v.x+r,v.y+r)){
   g.world.requestCorridor(v,dest,{id:'motor:'+v.siteId});return true;
  }
  const angle=Math.atan2(dy,dx),diff=Math.atan2(Math.sin(angle-v.dir),Math.cos(angle-v.dir));
  // The lead vehicle brakes in front of a close intercept. Carriers
  // dismount here instead of driving through the King's position.
  const bumper=(m.gate?24:58)+v.radius;
  if(range(g.king,v)<bumper&&(g.king.x-v.x)*dx+(g.king.y-v.y)*dy>0&&g.world.lineClear(v.x,v.y,g.king.x,g.king.y)){
   m.phase='deployed';v.target=point(v);return false;
  }
  const spin=(v.vehicleClass==='tank'?.78:1.55)*v.rotationMultiplier*dt;
  const heading=v.dir+Math.max(-spin,Math.min(spin,diff));
  v.dir=heading;
  if(Math.abs(diff)>.48)return true;
  const ux=Math.cos(angle),uy=Math.sin(angle);
  // Keep clear of the preceding bumper through the merge and intersection.
  for(const other of g.vehicles){
   if(other===v||other.hp<=0||!other.motorDispatch)continue;
   const x=other.x-v.x,y=other.y-v.y,along=x*ux+y*uy;
   const gap=m.gate?v.radius+(other.radius||24)+8:80;
   if(along>0&&along<gap&&Math.abs(x*uy-y*ux)<44&&
      (other.motorDispatch.at<m.at||other.motorDispatch.phase==='deployed')){
    if(other.motorDispatch.phase==='deployed'&&range(v,v.target)<165&&(!m.gate||m.leg>3)){
     m.phase='deployed';v.target=point(v);return false;
    }
    if(!other.moving&&other.motorDispatch.phase==='deployed')m.stuck+=dt;
    return true;
   }
  }
  const old=range(v,dest);
  const speed=forces.vehicleSpec(v).speed*(1-v.mobilityDamage*.007)*(1-v.engineDamage*.004)*
   (v.overrun?.08:1)*Math.min(1,.3+old/58,Math.max(.12,(g.time-m.at)*1.2));
  if(!clearance(g,v,v.x+ux*speed*dt,v.y+uy*speed*dt)){
   m.stuck+=dt;
   if(m.stuck>1&&!m.gate&&range(v,g.king)<380){v.target=point(v);m.phase='deployed';return false}
   return true;
  }
  g.navigation.move(v,dx,dy,speed,dt,true);
  v.dir=heading;
  m.stuck=range(v,dest)<old-.01?0:m.stuck+dt;
  return true;
 }
 window.ATSMotorPools={plan,zone,garage,add,apron,tick,dispatch,drive,yieldLane,clearance};
})();
