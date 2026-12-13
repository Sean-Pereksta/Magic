import {roomUnlocked} from "./hearthmouse-expansion-core.mjs";
import {campaignFor,readDawn,saveDawn,visitRoom} from "./hearthmouse-giant-campaign.mjs";
import {updateSummary} from "./hearthmouse-giant-campaign-ui.mjs";
import {interiorGatheringSites} from "./hearthmouse-kingdom-interiors.mjs";
import {outdoorGatheringSites} from "./hearthmouse-kingdom-outdoors.mjs";
import {SITES,syncRoutes,updateRoutePreview,disposeRoutes} from "./hearthmouse-kingdom-routes.mjs";
import {ITEMS,restoreKingdom,slots,pack,deposit,workerLimit,profile,yieldAtDawn} from "./hearthmouse-kingdom-core.mjs";
import {supplyModel,addWorkrooms} from "./hearthmouse-kingdom-goods.mjs";
import {tickWorker,recovering,recall} from "./hearthmouse-kingdom-expeditions.mjs";
import {openBook,burrowIcon} from "./hearthmouse-kingdom-book.mjs";

export function sources(layout){
  return [...interiorGatheringSites(layout),...outdoorGatheringSites(layout)].map((s,i)=>({...s,id:"find-"+i}));
}
function destroy(group){
  if(!group)return;
  group.removeFromParent();
  const resources=new Set();
  group.traverse(o=>{if(o.isMesh){resources.add(o.material);resources.add(o.geometry);}});
  for(const r of resources)r.dispose();
}
const cache=SITES.find(s=>s.id==="cache");
function distance(e,s){
  return Math.hypot(s.x-e.playerPosition.x,s.z-e.playerPosition.z,1.45*(s.y-(e.playerElevation??0)));
}
function inReach(e,s){
  return Math.abs(s.y-e.playerElevation)<.22 && distance(e,s)<=.44;
}
function amount(id){
  if(["thread","twig","leaf","fiber","seed","acorn"].includes(id))return 3;
  return ["needle","key","hook","blueprint","feather","resin"].includes(id)?1:2;
}
export function installBurrow(e,I){
  if(e.openBurrow)return;
  const host=document.querySelector(".game-shell");
  const make=(tag,cls)=>{
    const el=document.createElement(tag);
    el.className=cls;
    host.append(el);
    return el;
  };
  const button=make("button","kb-toggle"),action=make("button","kb-action"),tip=make("span","kb-toast");
  button.innerHTML=burrowIcon("burrow")+"<span>Burrow</span>";
  button.title="Burrow · B";
  button.setAttribute("aria-label","Open the Burrow");
  tip.setAttribute("role","status");
  tip.hidden=action.hidden=true;
  let baseline,group,workrooms,lastAction,timer=0,noticeUntil=0,priorPreview;
  e.restoreBurrow=(v,continuing=false)=>{e.kingdom=restoreKingdom(v,continuing?e.colony.filter(m=>m.alive).length:3);};
  e.restoreBurrow();
  // Legacy campaigns can already have more than three workers.
  e.canGrowColony=()=>e.colony.filter(m=>m.alive).length<workerLimit(e.kingdom);
  e.notifyBurrow=msg=>{tip.textContent=msg;noticeUntil=e.time+2.6;tip.hidden=false;};
  e.collectWebSilk=n=>{
    const ok=pack(e.kingdom,"silk",n);
    e.notifyBurrow(ok?"+"+n+" spider silk":"Bag full · Return to the nest");
    return ok;
  };
  e.tickKingdomMouse=(m,dt)=>tickWorker(e,m,dt);
  e.retryBurrow=()=>{
    if(!baseline)return;
    e.restoreBurrow(baseline.data);
    Object.assign(campaignFor(e),{thread:baseline.thread,roles:{...baseline.roles}});
    e.snapshot.stockpile=baseline.food;
  };
  function refreshNest(){
    destroy(workrooms);
    workrooms=addWorkrooms(e,I,group);
  }
  function provision(){
    destroy(group);
    group=new I.Group();group.name="kingdom-supplies";
    e.world.root.add(group);
    workrooms=null;
    refreshNest();
    const models=new Map();
    e.gathering=e.allSources.filter(s=>["attic","greenhouse"].includes(s.room)||
      (s.room==="dining"&&e.world.kingdomDining)||roomUnlocked(s.room,e.snapshot.night,e.__expansion.temporaryRoomId));
    for(const s of e.gathering){
      if(!models.has(s.item))models.set(s.item,supplyModel(I,s.item));
      const mesh=models.get(s.item).clone();
      mesh.position.set(s.x,s.y+.006,s.z);
      mesh.name="supply-"+s.item;
      mesh.rotation.y=s.x*.71;
      mesh.visible=!s.taken;
      group.add(mesh);
      s.mesh=mesh;
    }
  }
  e.startBurrow=retry=>{
    const k=e.kingdom,c=campaignFor(e);
    if(!retry) baseline={data:structuredClone(k),thread:c.thread,roles:{...c.roles},food:e.snapshot.stockpile};
    if(e.__kingdomControls)e.__kingdomControls.energy=1;
    for(const m of e.mice){
      m.restingInBurrow=recovering(e,m);
      if(m.restingInBurrow==="Pup")m.rig.root.scale.multiplyScalar(.69);
      const p=profile(k,m.member.id);
      m.speed*=1+Math.min(.2,p.xp*.008);
    }
    syncRoutes(e,k.built,I);
    e.allSources=sources(c.layout);
    provision();
    timer=noticeUntil=0;
    e.kingdomLoad=1;
    lastAction=priorPreview=null;
    updateRoutePreview(e,null);
    action.hidden=tip.hidden=true;
  };
  e.settleBurrow=()=>{
    if(e.insideNest())deposit(e.kingdom,campaignFor(e));
    e.kingdom.bag={};
    yieldAtDawn(e);
  };
  e.finishBurrow=()=>{
    for(const m of e.colony)profile(e.kingdom,m.id,e.snapshot.night);
    for(const m of e.mice)m.trip=null;
  };
  function save(){
    if(e.snapshot.phase==="summary"){
      const c=campaignFor(e);
      c.saved=saveDawn(e);
      e.world.setStockpile(e.snapshot.stockpile);
      e.publish(true);
      updateSummary(e,c);
    }
  }
  function built(s){
    syncRoutes(e,e.kingdom.built,I);
    if(s.id==="latch")provision();
    e.notifyBurrow(s.name+" complete");
    timer=0;
  }
  e.openBurrow=(tab="burrow",site=null)=>{
    const intro=e.snapshot.phase==="intro";
    if(e.__giantJournal?.open||e.burrowDialog?.open)return;
    const v=intro?readDawn():null;
    openBook(e,{tab,site,built,save,refreshNest,
      k:intro?restoreKingdom(v?.kingdom,v?.members.filter(m=>m.alive).length):e.kingdom,
      c:v??campaignFor(e),members:v?.members??e.colony,
      sources:intro?sources(v?.layout??0):e.allSources,food:v?.stockpile??e.snapshot.stockpile});
  };
  button.onclick=()=>e.openBurrow();
  function perform(){
    const s=lastAction,k=e.kingdom;
    if(!s||e.__livingHouse.playerTunnelTransit||e.__livingHouse.playerTrap||e.snapshot.phase!=="foraging"||e.burrowDialog?.open||e.__giantJournal?.open||!inReach(e,s))return;
    if(s.worker){
      if(s.worker.trip?.stranded){
        profile(k,s.worker.member.id).injured=0;
        recall(e,s.worker);
        e.notifyBurrow(s.worker.member.name+" is heading home");
      }
    }else if(s.item){
      if(s.taken)return;
      const n=amount(s.item);
      if(!pack(k,s.item,n)){e.notifyBurrow("Bag full · Stash supplies at home");return;}
      s.mesh.visible=false;s.taken=true;
      // Nearby cats can investigate the sound even behind a cabinet.
      const clink=["metal","wire","key","clip","hook"].includes(s.item);
      e.emitNoise?.(e.playerPosition,clink?2.7:1.16);
      if(clink)e.audio?.tone?.(1390,.08,.035,"triangle",810);
      e.notifyBurrow("+"+n+" "+ITEMS[s.item]+" · "+slots(k)+"/"+k.capacity+" slots");
    }else e.openBurrow("workshop",s);
    action.hidden=true;timer=0;
  }
  action.onclick=perform;
  function key(event){
    if(event.altKey||event.metaKey||event.ctrlKey||event.repeat||e.__giantJournal?.open||e.snapshot.phase!=="foraging"||
        e.burrowDialog?.open||document.querySelector("dialog[open]"))return;
    if(event.code==="KeyB"||event.code==="KeyI"||(event.code==="KeyG"&&lastAction)){
      event.stopImmediatePropagation();event.preventDefault();
      if(event.code==="KeyG")perform();
      else e.openBurrow(event.code==="KeyI"?"supplies":"burrow");
    }
  }
  document.addEventListener("keydown",key,true);
  e.tickBurrow=dt=>{
    timer-=dt;if(timer>0||!e.gathering)return;
    timer=.1;
    const k=e.kingdom,pos=e.playerPosition,room=visitRoom(pos.x,pos.z,e.playerElevation);
    if(room&&!k.visited.includes(room))k.visited.push(room);
    workrooms.visible=distance(e,e.world.nestCenter)<4;
    const count=slots(k);
    if(count&&(e.insideNest()||k.built.includes("cache")&&inReach(e,cache)||
      k.rooms.includes("oak")&&inReach(e,{x:-1.33,z:12.45,y:0}))){
      deposit(k,campaignFor(e));e.notifyBurrow("Supplies stored");
    }
    e.kingdomLoad=1-.14*slots(k)/k.capacity;
    const transit=e.__livingHouse.playerTunnelTransit||e.__livingHouse.playerTrap;
    let pick=null,best=.44,pin,near=Infinity;
    for(const s of e.gathering){
      if(s.taken)continue;
      const d=distance(e,s);
      s.mesh.visible=d<6.5;
      if(s.item===k.pinned&&d<near){pin=s;near=d;}
      if(!transit&&d<best&&inReach(e,s)){pick=s;best=d;}
    }
    if(k.pinned==="silk"){
      for(const h of e.__regionalHunters?.rooms.values()??[]){
        if(!h.site || h.cleared)continue;
        const web={x:h.site.wx,y:h.floor,z:h.site.wz,area:"Web · Creep slowly"};
        const d=distance(e,web);
        if(d<near){pin=web;near=d;}
      }
    }
    if(k.follow&&!k.pinned){
      const target=e.mice.find(m=>m.member.alive&&m.member.id===k.follow);
      if(target){
        pin={...target.rig.root.position,area:target.member.name};
        near=distance(e,pin);
      }else k.follow=null;
    }
    for(const s of SITES){
      if(!transit&&!k.built.includes(s.id)&&distance(e,s)<best&&inReach(e,s)){
        pick=s;best=distance(e,s);
      }
    }
    for(const m of e.mice)if(m.trip?.stranded&&m.member.alive){
      const s={...m.rig.root.position,worker:m};
      if(inReach(e,s))pick=s;
    }
    const preview=pick?.cost?pick.id:null;
    if(priorPreview!==preview)updateRoutePreview(e,preview);
    priorPreview=preview;
    if(lastAction!==pick && pick){
      action.textContent=(pick.worker?"Rescue "+pick.worker.member.name:pick.item?"Take "+ITEMS[pick.item]:"Build · "+pick.name)+(e.isTouchOnlyDevice()?"":"  [G]");
    }
    lastAction=pick;
    action.hidden=!pick;
    if(e.time>noticeUntil){
      tip.hidden=!pin||!!pick;
      if(!tip.hidden){
        const angle=Math.atan2(pin.x-pos.x,pos.z-pin.z)+e.yaw;
        const bearing="↑↗→↘↓↙←↖"[Math.round(angle*4/Math.PI)&7];
        tip.textContent=bearing+" "+pin.area+" · "+Math.round(near)+" m"+(pin.y-e.playerElevation>.25?" · Climb":"");
      }
    }
  };
  e.disposeBurrow=()=>{
    document.removeEventListener("keydown",key,true);
    destroy(group);disposeRoutes(e);
    for(const node of [button,action,tip,e.burrowDialog])node?.remove();
  };
}
