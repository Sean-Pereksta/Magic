import { gain,profile } from "./hearthmouse-kingdom-core.mjs";
import { hunterForRoom } from "./hearthmouse-regional-hunters.mjs";

const roleOf=(e,m)=>e.__giantCampaign.roles[m.member.id]??"forager";
export function recovering(e,m) {
  const p=profile(e.kingdom,m.member.id);
  if(p.injured) return "Recovering";
  if(p.born && e.snapshot.night<=p.born+1 && !e.__giantCampaign.built.includes("insulation") &&
    !e.colony.some(member=>member.alive && e.__giantCampaign.roles[member.id]==="caretaker")) return "Pup";
  return "";
}
export function availableWorker(e,m) {
  return m.member.alive && !m.trip && !m.carriedFood && !m.__tunnelTransit &&
    !["dead","escaping","hiding","trapped"].includes(m.task) && !recovering(e,m);
}
export function tripPlan(e,site,party) {
  const k=e.kingdom;
  const lead=party.some(m=>roleOf(e,m)==="leader");
  const safe=e.world.kingdomLinks?.some(l=>[l.a.roomId,l.b.roomId].includes(site.room)) ||
    (site.room==="backyard" && k.rooms.includes("oak"));
  const threat=!!hunterForRoom(site.room,e.snapshot.night);
  const risk=e.__giantCampaign.mode==="exploration"?0:Math.max(.02,(threat?.29:.09)+(e.snapshot.night>=9?.06:0)
    -(lead?.08:0)-(safe?.12:0)-(party.length-1)*.02);
  const distance=Math.hypot(site.x-e.world.nestDeposit.x,site.z-e.world.nestDeposit.z);
  const speed=(lead?1.16:1)*(safe?1.12:1);
  const seconds=Math.ceil(2.6*distance/(.72*speed)+4);
  return {risk,speed,seconds,safe};
}
function send(e,m,back){
  const t=m.trip;
  t.back=back;
  t.nextPlan=e.time;
  t.last=e.time;
  t.best=Infinity;
  m.nestActivityGoal=null;
  m.targetFood=back?null:t.target;
  m.task=back?"home":"to-food";
  m.path=[];
  m.pathIndex=0;
  m.__routeMemo=null;
}
export function dispatch(e,site,party){
  if(!site || site.harvested || e.mice.some(m=>m.member.alive&&m.trip?.site===site) || site.y>.05 || !e.gathering.includes(site) || !party.length ||
      party.length>(e.kingdom.rooms.includes("hall")?4:1) || new Set(party).size!==party.length ||
      party.some(m=>!availableWorker(e,m)) || e.snapshot.phase!=="foraging") return false;
  const plan=tripPlan(e,site,party);
  for(const m of party){
    if(m.targetFood?.reservedBy===m.member.id)m.targetFood.reservedBy=null;
    const target={id:"material-"+site.id,mesh:{position:e.playerPosition.clone().set(site.x,0,site.z)}};
    m.trip={site,target,...plan,count:0};
    send(e,m,false);
  }
  return true;
}
export function recall(e,m){
  if(!m.trip || m.__tunnelTransit) return;
  m.trip.stranded=false;
  send(e,m,true);
}
function finish(m){
  m.trip=null;
  m.targetFood=null;
  m.task="waiting";
  m.path=[];
  m.delay=.55;
  m.__secretRoutePlan=null;
}
export function tickWorker(e,m,dt){
  const t=m.trip;
  if(!t){
    if(!m.restingInBurrow)return false;
    m.rig.update(e.time,0,0,false);
    return true;
  }
  if(m.__tunnelTransit) return true;
  // Yield to the existing escape and hiding AI during household disturbances.
  if(m.task==="escaping" || m.task==="hiding"){
    t.interrupted=true;
    return false;
  }
  if(t.interrupted){
    t.interrupted=false;
    send(e,m,t.back);
  }
  if(t.stranded){
    m.rig.update(e.time,0,1,false);
    return true;
  }
  const pos=m.rig.root.position, dest=t.back?e.world.nestDeposit:t.target.mesh.position;
  const distance=Math.hypot(pos.x-dest.x,pos.z-dest.z);
  if(distance<(t.back?.2:.32)){
    if(t.back) {
      if(t.count){
        gain(e.kingdom,e.__giantCampaign,t.site.item,t.count);
        profile(e.kingdom,m.member.id).xp+=2;
        e.notifyBurrow(m.member.name+" returned · +"+t.count+" "+t.site.item);
      }
      finish(m);
    } else {
      const escorted=pos.distanceTo(e.playerPosition)<1.6 && e.playerElevation<.4;
      if(!escorted && Math.random()<t.risk){
        t.stranded=true;
        profile(e.kingdom,m.member.id).injured=2;
        e.notifyBurrow(m.member.name+" needs help · "+t.site.area);
      } else {
        t.site.harvested=true;
        const role=roleOf(e,m);
        const bonus=role==="builder"&&["twig","wood","metal"].includes(t.site.item) ||
          role==="herbalist"&&["herb","mushroom"].includes(t.site.item);
        t.count=(bonus?4:2)+Number(e.kingdom.rooms.includes("depot"));
        send(e,m,true);
      }
    }
    return true;
  }
  if(distance<t.best-.13){t.best=distance;t.last=e.time;}
  if(e.time-t.last>13){
    if(!t.back){send(e,m,true);e.notifyBurrow(m.member.name+" turned back · Route blocked");}
    else finish(m);
    return true;
  }
  if((!m.path.length || m.pathIndex>=m.path.length || e.time-t.last>3) && e.time>=t.nextPlan) {
    t.nextPlan=e.time+1.5;
    e.planMousePath(m);
  }
  if(e.time>=(t.checkThreat??0)){
    t.checkThreat=e.time+.23;
    const cat=e.nearestCat?.(pos);
    if(cat && pos.distanceTo(cat.rig.root.position)<2.4 && e.mouseIsThreatened(m,cat,pos.distanceTo(cat.rig.root.position)) &&
       e.sendMouseToShelter(m,cat)){
      t.interrupted=true;
      t.checkThreat=e.time+3;
      return true;
    }
  }
  const speed=m.speed*t.speed*(t.back && roleOf(e,m)==="courier"?1.3:1);
  const moved=e.followMousePath(m,dt,speed);
  m.rig.update(e.time,moved,0,!!t.count);
  return true;
}
