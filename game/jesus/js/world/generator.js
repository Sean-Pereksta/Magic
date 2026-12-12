import { seededRandom } from "../common.js";
import { dressScenery } from "./scenery.js";
import { VIEW, PHYSICS } from "../config.js";
import { REGIONS, normalizeBiome, BIOME_ORDER, regionalEnemy } from "./regions.js";
import { TRIAL_ROOMS } from "./trial-rooms.js";
import { roomsFor, roomForId, ROOM_LIBRARY, DYNAMIC_ROOM_LIBRARY, SAFE_FALLBACK_ROOM, CHUNK_WIDTH } from "./rooms.js";
import { validateRoom, validateLevel } from "./room-validator.js";
import { surfaceY, syncMovers, syncHazards } from "../physics.js";
import { routeProofKey } from "./route-proof-key.js";
import { ROUTE_PROOFS } from "./route-proofs.js";
import { explorationRoomsFor } from "./exploration-rooms.js";
import { JOURNEY_BY_ID } from "./journey.js";
import { chapterRoomFor } from "./chapter-rooms.js";
import { planChapter, dressChapterChunk, plannedCollectibles } from "./chapter-paths.js";
import { dressChapterEnemies, chapterSprites } from "../enemies/chapter-enemies.js";

export const LAYOUT_VERSION=6;

// Shuffle encounters between checkpoints. Keep a moving crossing and a
// precision trial in each full stretch, even when a gate takes another slot.
function encounterPlan(count,gates,random) {
  const plan=new Map();
  for(let start=0;start<count-1;start+=5){
    const slots=[1,2,3,4].map(n=>start+n).filter(i=>i<count-1&&!gates.has(i));
    if(start)for(let i=slots.length-1;i>0;i--){
      const j=Math.floor(random()*(i+1));
      [slots[i],slots[j]]=[slots[j],slots[i]];
    }
    if(slots.length)plan.set(slots[0],"moving");
    if(slots.length>1)plan.set(slots[1],"trial");
    if(slots.length>2)plan.set(slots[2],start>0&&random()<.48?"trial":"moving");
  }
  return plan;
}

const clone=value=>JSON.parse(JSON.stringify(value));
const validationCache=new Map();
const modernTemplates=new WeakMap();
// Old saves continue to use the untouched pressure-gate room. New worlds use
// the same moving route with a sealed, animated version of that progression door.
export function layoutTemplate(template,layoutVersion=LAYOUT_VERSION) {
  if(layoutVersion<3||!template.platforms.some(p=>p.pressureGate))return template;
  if(modernTemplates.has(template))return modernTemplates.get(template);
  const result=clone(template);result.id+="-sealed";result.progressionGates=true;
  for(const p of result.platforms)if(p.pressureGate) {
    Object.assign(p,{y:-700,h:1700,frameTop:-700,frameBottom:1000,mandatory:true,exploration:true,appearance:"temple",unlockLocals:[p.switchLocal]});
    Object.assign(result.switches[p.switchLocal],{exploration:true,kind:"pressure"});
    result.platforms.push({x:p.x-130,y:-700,w:300,h:100,kind:"ceiling",oneWay:false});
    result.platforms.push({x:p.x,y:VIEW.floorY-25,w:p.w,h:1000-VIEW.floorY+25,kind:"ground",oneWay:false});
  }
  result.props=result.props.filter(p=>p.switchLocal==null);
  modernTemplates.set(template,result);return result;
}
function numericSeed(value) {
  if(typeof value==="number")return (value>>>0)||1;
  let n=2166136261;for(const char of String(value)){n^=char.charCodeAt(0);n=Math.imul(n,16777619);}return n>>>0;
}
function validationFor(template,abilities) {
  const key=routeProofKey(template);
  // Mandatory paths are proved without permanent or temporary power upgrades.
  if(!validationCache.has(key))validationCache.set(key,ROUTE_PROOFS[key]||validateRoom(template,PHYSICS,{dash:false,wallJump:false,wings:false,sandals:false}));
  return validationCache.get(key);
}
const stateFields=["platforms","movers","hazards","enemies","pickups","props","scenery","switches","vines"];
export function isSecretPickup(pickup) { return Boolean(pickup.secret||["scroll","relic","chest","secret"].includes(pickup.type)); }
const GROUNDED_PICKUPS=new Set(["bread","fish","chest"]);
function supportingSurface(platforms,x,minimumY=-Infinity) {
  return platforms.filter(p=>p.kind!=="wall"&&p.kind!=="gate"&&x>=p.x&&x<=p.x+p.w&&surfaceY(p,x)>=minimumY)
    .sort((a,b)=>surfaceY(a,x)-surfaceY(b,x))[0]||null;
}
function groundPickup(pickup,platforms) {
  if(!GROUNDED_PICKUPS.has(pickup.type))return;
  const center=pickup.x+pickup.w/2;
  const support=supportingSurface(platforms,center,pickup.y+pickup.h-4)||supportingSurface(platforms,center);
  if(!support)return;
  pickup.grounded=true;pickup.groundId=support.id;pickup.groundY=surfaceY(support,center);pickup.y=pickup.groundY-pickup.h;
}
function dressPlatform(platform,index,descriptor,biome,tags) {
  if(!platform.oneWay)return;
  if(platform.kind==="collapsing"){platform.visualKind||="ledge";return;}
  if(platform.kind==="moving"){
    platform.visualKind||="ledge";platform.supportTop=platform.baseY-(platform.axis==="y"?platform.range:0)-160;return;
  }
  const rhythm=(index+descriptor.index)%3;
  platform.visualKind=(tags.has("river")&&rhythm===1)||platform.trialBridge?"bridge":
    platform.branch?"ledge":tags.has("vertical")||tags.has("wind")?rhythm===0?"supported":"ledge":rhythm===0?"ledge":"supported";
  if(platform.arena)platform.visualKind="supported";
  if(platform.visualKind!=="ledge"){
    platform.supportBottom=Math.max(platform.y+150,VIEW.floorY+260);
    platform.supportStyle=["city","ruins"].includes(biome)?"arch":["mountains","storm"].includes(biome)?"rock":"posts";
  }
}
export function finalTemplate(template) {
  const result=clone(template);result.id+="-arena";
  result.platforms=result.platforms.filter(p=>!p.branch&&p.x<1520).map(p=>({...p,w:Math.min(p.w,1660-p.x)}));
  const lastRoute=result.platforms.filter(p=>p.route||p.entry).sort((a,b)=>a.x-b.x).at(-1);
  const stairY=lastRoute.y+Math.max(-75,Math.min(75,VIEW.floorY-lastRoute.y));
  result.platforms.push({x:1660,y:VIEW.floorY,w:1540,h:500,kind:"ground",oneWay:false,exit:true});
  result.platforms.push({x:1520,y:stairY,w:160,h:24,kind:"platform",oneWay:true});
  result.movers=[];result.switches=[];result.enemySpawns=[];
  result.props=result.props.filter(p=>p.switchLocal==null&&p.x<1660);
  result.pickupSpawns=result.pickupSpawns.filter(p=>!isSecretPickup(p)&&p.x<1660);
  return result;
}

// A biome-only caller is a layout 4 client. Explicit old checkpoints always
// use their original generator, including when resumed via the chapter map.
export function createLevel({biome,chapter,region="countryside",seed=1,difficulty=JOURNEY_BY_ID[chapter]?.difficulty||1,mode="journey",
  abilities={},chunkCount=null,peaceful=false,layoutVersion=chapter?LAYOUT_VERSION:4}={}) {
  const node=layoutVersion>=5?JOURNEY_BY_ID[chapter]:null;
  biome=normalizeBiome(node?.region||biome||region);const definition=REGIONS[biome],runSeed=numericSeed(seed);
  const legacy=layoutVersion===1,oldLayout=layoutVersion<=2;
  const count=Math.max(3,Math.min(112,Math.floor(chunkCount||node?.chunks||(legacy?definition.legacyChunks:oldLayout?(definition.previousChunks||definition.chunks):definition.chunks))));
  const width=count*CHUNK_WIDTH;
  const world={
    id:`${biome}-${runSeed}`,layoutVersion,name:definition.name,regionName:definition.name,biome,region:biome,seed:runSeed,
    tier:Math.max(1,Math.min(6,difficulty)),mode,width,height:1700,chunkWidth:CHUNK_WIDTH,chunkCount:count,
    bounds:{left:0,right:width,top:-700,bottom:1000},deathY:1000,
    spawn:{x:80,y:VIEW.floorY-PHYSICS.playerHeight},exit:{x:width-170,y:VIEW.floorY-92,w:110,h:92},
    enemyPool:[...definition.enemyPool],bossId:definition.bossId,hazardTypes:[...definition.hazardTypes],weather:{...definition.weather},
    platforms:[],movers:[],hazards:[],enemies:[],pickups:[],props:[],scenery:[],switches:[],vines:[],bossHazards:[],effects:[],enemyProjectiles:[],
    chunks:[],chunkPlan:[],checkpoints:[],residentLimit:4,furthestX:0,time:0,totalSecrets:0,
    abilities:{dash:true,wallJump:true,wings:false,sandals:false,...abilities},
    _resident:new Map(),_state:{collected:new Set(),dead:new Set(),activated:new Set(),dynamics:new Map()},_streamStart:-1,
  };
  if(node)Object.assign(world,{
    id:chapter+"-"+runSeed,chapter,name:node.name,regionName:node.name,bossId:node.bossId,totalCollectibles:0,
    enemyPool:[...new Set([...world.enemyPool,...chapterSprites(chapter)])],
    hazardTypes:[...new Set([...world.hazardTypes,"water","wind"])],
  });
  const random=seededRandom(runSeed),used=new Map(),checked=new Map();let previous="";
  const gateIndices=new Set();
  if(!oldLayout)for(const fraction of count>=8?[.3,.68]:[.5]) {
    let index=Math.max(1,Math.min(count-2,Math.floor(count*fraction)));
    if(index%5===0)index=Math.min(count-2,index+1);
    gateIndices.add(index);
  }
  const plan=layoutVersion>=4?encounterPlan(count,gateIndices,random):null;
  const itinerary=node?planChapter(world,node,gateIndices,plan,peaceful):null;
  const proof=template=>{if(!checked.has(template))checked.set(template,validationFor(template,world.abilities));return checked.get(template);};
  for(let index=0;index<count;index++) {
    const progress=index/(count-1);
    const effectiveTier=Math.max(2,Math.min(6,world.tier+Math.floor(progress*2)));
    const beat=index%5;
    const moving=plan?plan.get(index)==="moving":beat===1||beat===3;
    const trial=plan?.get(index)==="trial";
    const gateEncounter=gateIndices.has(index);
    const rest=!gateEncounter&&index%(legacy?8:5)===0;
    const stage=itinerary?.[index];
    let chosen=stage?.room;
    if(!chosen){
      let candidates=roomsFor(biome,effectiveTier,{legacy}).filter(r=>r.id!==previous&&proof(layoutTemplate(r,world.layoutVersion)).valid);
      if(!legacy){
        const dynamic=candidates.filter(r=>r.requiresDynamic);
        const staticRooms=candidates.filter(r=>!r.requiresDynamic);
        if(index===count-1)candidates=staticRooms;
        else if(moving)candidates=dynamic.length?dynamic:staticRooms;
        else candidates=staticRooms.length?staticRooms:candidates;
      }
      // Keep the first checkpoint clear, but let each region open on a different
      // easy route. Sloped crests would overlap the starting supply.
      if(index===0){
        const easy=r=>r.difficulty<=2&&!r.tags.includes("slope")&&proof(r).valid;
        const local=candidates.filter(easy);
        candidates=!plan?[SAFE_FALLBACK_ROOM]:local.length?local:ROOM_LIBRARY.filter(easy);
      }
      // Teach local mechanisms first. Once those crossings have appeared,
      // borrow unused routes and dress them with this region's terrain and foes.
      if(plan&&moving&&!candidates.some(r=>!used.has(r.id))){
        candidates=DYNAMIC_ROOM_LIBRARY.filter(r=>r.id!==previous&&r.difficulty<=effectiveTier&&proof(layoutTemplate(r,layoutVersion)).valid);
      }
      if(trial){
        const grade=Math.min(6,2+Math.floor((world.tier-1)*.52+progress*2.55));
        const eligible=TRIAL_ROOMS.filter(r=>r.id!==previous&&r.difficulty<=grade&&proof(r).valid);
        const fresh=eligible.filter(r=>!used.has(r.id)&&r.difficulty>=grade-1);
        const pool=fresh.length?fresh:eligible;
        const highest=Math.max(...pool.map(r=>r.difficulty));
        candidates=pool.filter(r=>r.difficulty===highest);
      }
      if(gateEncounter)candidates=explorationRoomsFor(biome).filter(r=>r.id!==previous&&proof(r).valid);
      if(gateEncounter&&!candidates.length)throw new Error("No physically validated exploration chamber is available");
      if(!candidates.length)candidates=[SAFE_FALLBACK_ROOM];
      // Select among least-used eligible modules, then shuffle ties deterministically.
      const least=Math.min(...candidates.map(r=>used.get(r.id)||0));
      const pool=candidates.filter(r=>(used.get(r.id)||0)<=least);
      chosen=pool[Math.floor(random()*pool.length)];used.set(chosen.id,(used.get(chosen.id)||0)+1);previous=chosen.id;
    }
    const actualTemplate=index===count-1?finalTemplate(chosen):layoutTemplate(chosen,world.layoutVersion);
    const secretCount=actualTemplate.pickupSpawns.filter(isSecretPickup).length+(stage?.sunken?1:0)+(stage?.extraSecrets||0);
    world.totalSecrets+=secretCount;
    world.chunkPlan.push({index,x:index*CHUNK_WIDTH,width:CHUNK_WIDTH,moduleId:chosen.id,name:chosen.name,tags:[...actualTemplate.tags],rest,final:index===count-1,
      tier:effectiveTier,seed:numericSeed(runSeed+Math.imul(index+1,2654435761)),entryY:VIEW.floorY,exitY:VIEW.floorY,
      rhythm:rest?"breather":trial?"precision":plan?(moving?"challenge":"flow"):beat===1?"challenge":beat===3?"variation":"flow",requiresDynamic:Boolean(actualTemplate.requiresDynamic),
      timeOffset:legacy?0:(numericSeed(runSeed+index*7919)%1200)/100,
      secretCount,validation:proof(actualTemplate),...(!oldLayout?{gateEncounter,chamberStyle:actualTemplate.chamberStyle,
        guardian:gateEncounter&&actualTemplate.guardianEligible!==false&&(numericSeed(runSeed+index*1367)%10<6),
        requiredGuardian:gateEncounter&&actualTemplate.guardianEligible!==false&&(numericSeed(runSeed+index*1367)%10<6)&&(numericSeed(runSeed+index*1367)%3===0)}:{})});
    if(stage){
      const descriptor=world.chunkPlan.at(-1);
      if(stage.relay)descriptor.relay=true;
      if(world.layoutVersion>=6&&index===1&&!stage.eventId)descriptor.highGifts=true;
      if(stage.eventId){
        descriptor.eventId=stage.eventId;
        descriptor.expedition=stage.expedition;
        descriptor.tags.push(...stage.eventTags);
      }
      Object.assign(descriptor,{
        district:stage.district,event:stage.event,signature:stage.signature,miniGuardian:stage.miniGuardian,
        supplies:stage.supplies,sunken:stage.sunken,guardian:gateEncounter,
        requiredGuardian:gateEncounter&&!peaceful&&stage.miniGuardian===3,
        rhythm:stage.signature?"signature":gateEncounter?"chamber":rest?"breather":
          chosen.tags.includes("precision")?"precision":chosen.requiresDynamic?"challenge":"flow",
      });
      descriptor.collectibleCount=plannedCollectibles(descriptor,actualTemplate);
      world.totalCollectibles+=descriptor.collectibleCount;
    }
    if(rest||node&&peaceful&&index%2===0)world.checkpoints.push({id:`${world.id}:checkpoint:${index}`,x:index*CHUNK_WIDTH+100,y:VIEW.floorY-PHYSICS.playerHeight,
      w:48,h:68,floorY:VIEW.floorY,chunkIndex:index,rest:true,activated:false});
    if(stage){
      // A lower path earns a healing spring on its third stable ledge.
      // Optional checkpoints must be visited directly, never from above.
      const spring=actualTemplate.platforms.filter(p=>p.trail&&p.branch==="secret")[2];
      if(spring)world.checkpoints.push({id:world.id+":checkpoint:"+index+":spring",
        x:index*CHUNK_WIDTH+spring.x+33,y:spring.y-PHYSICS.playerHeight,w:48,h:68,
        floorY:spring.y,chunkIndex:index,rest:true,optional:true,activated:false});
    }
  }
  const arenaLeft=width-1540;
  world.arena={left:arenaLeft,right:width,top:-220,bottom:1000,floorY:VIEW.floorY,entranceX:arenaLeft+70};
  world.bossTriggerX=arenaLeft+120;
  world.checkpoints.push({id:`${world.id}:checkpoint:arena`,x:arenaLeft+74,y:VIEW.floorY-PHYSICS.playerHeight,w:48,h:68,floorY:VIEW.floorY,chunkIndex:count-1,rest:true,activated:false,arena:true});
  world.validation=validateLevel(world);world.routeValid=world.validation.valid;
  updateWorldStreaming(world,world.spawn.x,0);
  return world;
}

function stampChunk(world,descriptor) {
  const source=chapterRoomFor(descriptor.moduleId)||roomForId(descriptor.moduleId)||SAFE_FALLBACK_ROOM;
  const template=clone(descriptor.final?finalTemplate(source):layoutTemplate(source,world.layoutVersion)),random=seededRandom(descriptor.seed);
  const offset=descriptor.x,prefix=`${world.id}:chunk:${descriptor.index}`;
  const chunk={...descriptor,platforms:[],movers:[],hazards:[],enemies:[],pickups:[],props:[],scenery:[],switches:[],vines:[],tags:[...template.tags]};
  const assign=(items,type)=>items.map((item,index)=>({...item,id:`${prefix}:${type}:${index}`,x:item.x+offset,chunkIndex:descriptor.index}));
  chunk.platforms=assign(template.platforms,"platform");chunk.movers=assign(template.movers,"mover");
  chunk.hazards=assign(template.hazards||[],"hazard");
  for(const p of [...chunk.movers,...chunk.hazards]){
    if(p.baseX!=null)p.baseX+=offset;
    if(p.pivotX!=null)p.pivotX+=offset;
    if(p.anchorX!=null)p.anchorX+=offset;
    if(p.safeWaitX!=null)p.safeWaitX+=offset;
    p.timeOffset=descriptor.timeOffset||0;
  }
  syncMovers({movers:chunk.movers},world.time);
  const styleTags=new Set(template.tags);
  if(styleTags.has("precision"))chunk.platforms.find(p=>p.waitLanding).trialBridge=true;
  chunk.platforms.forEach((p,index)=>dressPlatform(p,index,descriptor,world.biome,styleTags));
  chunk.movers.forEach((p,index)=>dressPlatform(p,index,descriptor,world.biome,styleTags));
  chunk.switches=assign(template.switches||[],"switch");
  for(const p of chunk.platforms)if(p.switchLocal!=null)p.switchId=chunk.switches[p.switchLocal]?.id;
  for(const p of chunk.platforms)if(p.unlockLocals)p.unlockIds=p.unlockLocals.map(i=>chunk.switches[i]?.id);
  chunk.props=assign(template.props||[],"prop");
  for(const p of chunk.props)if(p.switchLocal!=null)p.switchId=chunk.switches[p.switchLocal]?.id;
  chunk.enemies=descriptor.rest||descriptor.final?[]:template.enemySpawns.filter(spawn=>!spawn.guardian||descriptor.guardian).map((spawn,index)=>({
    ...spawn,id:`${prefix}:enemy:${index}`,chunkIndex:descriptor.index,type:regionalEnemy(world,descriptor,spawn,index),
    x:spawn.x+offset,y:spawn.y,w:spawn.w||40,h:spawn.h||52,vx:0,vy:0,patrol:index%2?-1:1,facing:index%2?-1:1,hp:spawn.hp||(spawn.elite?3:2),
    elite:Boolean(spawn.elite),dead:false,homeX:spawn.x+offset,homeY:spawn.y,patrolLeft:spawn.x+offset-45,patrolRight:spawn.x+offset+90,
  }));
  for(const enemy of chunk.enemies)if(enemy.guardBounds)enemy.guardBounds={left:enemy.guardBounds.left+offset,right:enemy.guardBounds.right+offset};
  chunk.pickups=template.pickupSpawns.map((spawn,index)=>({...spawn,secret:isSecretPickup(spawn),id:`${prefix}:pickup:${index}`,chunkIndex:descriptor.index,x:spawn.x+offset,w:28,h:28,collected:false}));
  const gate=chunk.platforms.find(p=>p.mandatory);
  for(const sw of chunk.switches)if(sw.exploration){
    sw.gateId=gate?.id;
    if(descriptor.requiredGuardian)sw.guardianId=chunk.enemies.find(e=>e.guardian)?.id;
  }
  for(const pickup of chunk.pickups)if(pickup.unlockLocal!=null){pickup.unlockId=chunk.switches[pickup.unlockLocal]?.id;pickup.gateId=gate?.id;}
  for(const prop of chunk.props)if(prop.targetX!=null)prop.targetX+=offset;
  if(descriptor.rest)chunk.pickups.push({id:`${prefix}:pickup:rest`,chunkIndex:descriptor.index,x:offset+165,y:VIEW.floorY-52,w:28,h:28,type:"bread",collected:false});
  // Append new IDs so existing checkpoints keep the same collected-item IDs.
  // Supplies sit on the ordinary route, before jumps and combat, in every biome.
  const routes=chunk.platforms.filter(p=>p.route&&!p.temporary);
  const movementSurface=descriptor.index===0?chunk.platforms[0]:routes[0];
  const supply=(type,p,x)=>{if(p)chunk.pickups.push({id:`${prefix}:supply:${type}`,chunkIndex:descriptor.index,x,y:surfaceY(p,x+14)-48,w:28,h:28,type,collected:false});};
  const waterGift=world.chapter?descriptor.index%8===3:descriptor.index%2===0;
  if(!descriptor.relay&&(!world.chapter||descriptor.index%4===3))supply(waterGift?'water':'wind',movementSurface,descriptor.index===0?offset+245:(movementSurface?.x||offset)+20);
  const fireSurface=routes[Math.min(3,routes.length-1)];
  if(!descriptor.relay&&(!world.chapter||descriptor.index%4===2))supply('fireRain',fireSurface,(fireSurface?.x||offset)+25);
  for(const pickup of chunk.pickups)groundPickup(pickup,chunk.platforms);
  // Preserve the hazard phases of saved seeds (the old scenery consumed 30 draws).
  for(let i=0;i<30;i++)random();
  if(!descriptor.eventId&&!descriptor.rest&&!descriptor.final&&!template.requiresDynamic&&!template.authoredHazards){
    const tags=new Set(template.tags);
    if(!world.chapter&&tags.has("river"))chunk.hazards.push({id:`${prefix}:hazard:water`,type:"water",x:offset+305,y:790,w:2550,h:110,active:true});
    if(tags.has("wind"))chunk.hazards.push({id:`${prefix}:hazard:wind`,type:"wind",x:offset+550,y:-170,w:1850,h:760,force:100+world.tier*10,phase:random()*6});
    const type=tags.has("lightning")?"lightning":tags.has("rockfall")?"fallingRock":world.hazardTypes[(descriptor.index+1)%world.hazardTypes.length];
    if(type!=="water"&&type!=="wind") {
      for(const index of [4,8]) {
        const p=chunk.platforms[index];if(!p)continue;
        const timed=["lightning","fallingRock","fireJet"].includes(type);
        chunk.hazards.push({id:`${prefix}:hazard:${index}`,type,x:p.x+p.w*0.55,y:p.y-(timed?78:19),w:timed?38:35,h:timed?78:19,
          period:4.2,warningDuration:0.9,activeDuration:0.65,phase:random()*4.2,timed,warning:false,active:!timed});
      }
    }
    if(tags.has("chase"))chunk.hazards.push({id:`${prefix}:hazard:chase`,type:"chase",x:offset-180,y:-300,w:100,h:1050,
      triggerX:offset+500,endX:offset+2760,speed:315+world.tier*4,active:false,triggered:false});
  }
  if(world.chapter){
    dressChapterChunk(world,chunk,prefix);
    dressChapterEnemies(world,descriptor,chunk.enemies);
  }
  for(const checkpoint of world.checkpoints.filter(c=>c.chunkIndex===descriptor.index)){
    checkpoint.activated=world._state.activated.has(checkpoint.id)||checkpoint.activated;
    const support=supportingSurface(chunk.platforms,checkpoint.x+PHYSICS.playerWidth/2,checkpoint.y+PHYSICS.playerHeight-4);
    if(support){checkpoint.floorY=surfaceY(support,checkpoint.x+PHYSICS.playerWidth/2);checkpoint.groundId=support.id;checkpoint.y=checkpoint.floorY-PHYSICS.playerHeight;}
    chunk.props.push({id:checkpoint.id+":art",x:checkpoint.x,y:checkpoint.floorY,w:52,h:92,kind:"checkpoint",checkpoint,activated:checkpoint.activated});
  }
  dressScenery(chunk,world.biome,prefix);
  syncHazards({hazards:chunk.hazards},world.time);
  for(const field of stateFields)for(const item of chunk[field]){
    if(world._state.collected.has(item.id))item.collected=true;
    if(world._state.dead.has(item.id))item.dead=true;
    if(world._state.activated.has(item.id))item.activated=true;
    const state=world._state.dynamics.get(item.id);
    if(state){
      Object.assign(item,state.values);
      // A collapsing path always recovers even while its chunk is unloaded.
      const elapsed=Math.max(0,world.time-state.time);
      if(item.kind==="collapsing"){
        if(item.dead){item.resetTimer=Math.max(0,(item.resetTimer||4)-elapsed);if(item.resetTimer===0){item.dead=false;item.collapseTimer=null;item.shaking=false;}}
        else if(item.collapseTimer!=null&&elapsed>0){const remaining=item.collapseTimer-elapsed;if(remaining<=-4){item.collapseTimer=null;item.shaking=false;}else if(remaining<=0){item.dead=true;item.resetTimer=4+remaining;item.collapseTimer=0;}else item.collapseTimer=remaining;}
      }
    }
  }
  for(const p of [...chunk.platforms,...chunk.props])if(p.switchId){
    p.open=chunk.switches.some(sw=>sw.id===p.switchId&&sw.activated);
    if(p.open&&p.artFrame)p.artFrame="gate-open";
  }
  for(const p of chunk.platforms)if(p.unlockIds){
    p.open=p.unlockIds.length>0&&p.unlockIds.every(id=>chunk.switches.some(sw=>sw.id===id&&sw.activated));
    if(p.open)p.openProgress=1;
  }
  return chunk;
}

function captureChunk(world,chunk) {
  for(const field of stateFields)for(const item of chunk[field]||[]){
    if(item.collected)world._state.collected.add(item.id);
    if(item.dead&&field!=="platforms")world._state.dead.add(item.id);
    if(item.activated)world._state.activated.add(item.id);
    if(item.kind==="collapsing"||item.type==="chase"){
      const values={};
      for(const key of item.kind==="collapsing"?["dead","collapseTimer","resetTimer","shaking"]:["triggered","active","x"])if(item[key]!=null)values[key]=item[key];
      if(Object.keys(values).length)world._state.dynamics.set(item.id,{time:world.time,values});
    }
  }
  for(const checkpoint of world.checkpoints)if(checkpoint.activated)world._state.activated.add(checkpoint.id);
}

export function updateWorldStreaming(world,playerX=0,cameraX=playerX) {
  if(!world._resident)return world;
  const center=Math.max(0,Math.min(world.chunkCount-1,Math.floor(playerX/CHUNK_WIDTH)));
  const start=Math.max(0,Math.min(world.chunkCount-world.residentLimit,center-1));
  if(start===world._streamStart){world.streaming.playerChunk=center;return world;}
  const end=Math.min(world.chunkCount-1,start+world.residentLimit-1);
  for(const [index,chunk]of world._resident)if(index<start||index>end){captureChunk(world,chunk);world._resident.delete(index);}
  for(let index=start;index<=end;index++)if(!world._resident.has(index))world._resident.set(index,stampChunk(world,world.chunkPlan[index]));
  world.chunks=[...world._resident.values()].sort((a,b)=>a.index-b.index);
  for(const field of stateFields)world[field]=world.chunks.flatMap(chunk=>chunk[field]);
  world._streamStart=start;world.streaming={start,end,resident:world.chunks.length,total:world.chunkCount,playerChunk:center};
  return world;
}

export function persistWorldState(world) {
  if(!world._state)return null;
  for(const chunk of world._resident.values())captureChunk(world,chunk);
  return{version:2,layoutVersion:world.layoutVersion,seed:world.seed,biome:world.biome,...(world.chapter?{chapter:world.chapter}:{}),time:world.time||0,collected:[...world._state.collected].sort(),dead:[...world._state.dead].sort(),activated:[...world._state.activated].sort(),dynamics:[...world._state.dynamics.entries()].sort(([a],[b])=>a.localeCompare(b)),furthestX:world.furthestX||0};
}
export function restoreWorldState(world,snapshot,playerX=world.spawn.x) {
  if(!snapshot||!world._resident)return world;
  if(snapshot.seed!=null&&snapshot.seed!==world.seed)return world;
  if(snapshot.biome!=null&&snapshot.biome!==world.biome)return world;
  if(snapshot.chapter!=null&&snapshot.chapter!==world.chapter)return world;
  world.time=snapshot.time||0;
  world._state={collected:new Set(snapshot.collected||[]),dead:new Set(snapshot.dead||[]),activated:new Set(snapshot.activated||[]),dynamics:new Map(snapshot.dynamics||[])};
  world.furthestX=snapshot.furthestX||0;
  for(const c of world.checkpoints)c.activated=world._state.activated.has(c.id);
  world._resident.clear();world._streamStart=-1;updateWorldStreaming(world,playerX,playerX);return world;
}

// Previous callers receive the same long streamed world through this facade.
export function generateRoom({region="countryside",biome,depth=0,seed=1,journeyDifficulty=null,...rest}={}) {
  return createLevel({region,biome,seed,difficulty:journeyDifficulty||Math.min(6,1+Math.floor(depth/2)),...rest});
}
export { validateLevel, BIOME_ORDER, CHUNK_WIDTH };
