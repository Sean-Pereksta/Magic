import { seededRandom } from "../common.js";
import { VIEW } from "../config.js";
import { COMBOS, MIRACLES } from "../powers/miracles.js";
import { ROOM_LIBRARY, DYNAMIC_ROOM_LIBRARY, EXPLORATION_ROOM_LIBRARY } from "./rooms.js";
import { TRIAL_ROOMS } from "./trial-rooms.js";
import { chooseExpedition, dressExpedition, expeditionGifts } from "./endless-events.js";
import { planRelays } from "./precision-choices.js";
import { FORKS, SIGNATURES } from "./chapter-rooms.js";

// The first four districts frame a single approach to the chapter landmark.
// Ordered preferences teach a local mechanism before combining it with others.
// Borrowed architecture is chosen from the same family and dressed locally.
function itinerary(districts, terrain, crossings, chambers, combo, miracle) {
  return { districts, terrain:terrain.split(" "), crossings:crossings.split(" "), chambers:chambers.split(" "), combo, miracle };
}
const paths = {
  countryside:itinerary(["Wheat fields","Olive terraces","Irrigation canals","Vineyard slopes"],
    "terraces roofs river stepping", "reed-ferry millrace-relay market-balance", "vertical multiple-route elevator", 0,"chariot"),
  sea:itinerary(["Fishing village","Eastern docks","Sea caves","The open sea"],
    "river cave stepping branches", "reed-ferry buried-cistern-ferry thunder-relay", "suspended cave elevator", 1,"seaMiracle"),
  desert:itinerary(["Dune sea","Oasis trail","The sandstone cleft","Dust and thunder"],
    "dunes canyon wind collapse", "canyon-counterweight furnace-caravan thawing-spire", "cave shaft mixed", 3,"intervention"),
  jordan:itinerary(["Reed banks","Timber crossing","Canal falls","The broken dam"],
    "river stepping terraces vertical", "millrace-relay reed-ferry aqueduct-hoist", "elevator suspended multiple-route", 7,"parting"),
  city:itinerary(["Outer walls","Cloth market","Tiled rooftops","Aqueduct arches"],
    "roofs arches walls arena", "market-balance aqueduct-hoist restored-portico", "shaft guardian elevator", 4,"ascent"),
  catacombs:itinerary(["Torchlit descent","Underground lake","The hidden crypt","Chambers of echoes"],
    "cave secret puzzle stairs", "buried-cistern-ferry restored-portico furnace-caravan", "cave mixed shaft", 2,"creation"),
  mountains:itinerary(["Rocky foothills","Frozen gorge","Snow line","Avalanche ridge"],
    "vertical wind rockfall canyon", "cedar-cableway thawing-spire canyon-counterweight", "shaft elevator mixed", 6,"ascent"),
  cedar:itinerary(["Mossy roots","Timber hollow","Hanging gardens","Windward canopy"],
    "vertical branches collapse wind", "cedar-cableway millrace-relay market-balance", "multiple-route suspended shaft", 0,"intervention"),
  ruins:itinerary(["Fallen pillars","Hall of seals","Buried gears","Tumbling towers"],
    "stairs puzzle arches collapse", "restored-portico market-balance tempest-restoration", "guardian elevator mixed", 4,"creation"),
  garden:itinerary(["Olive garden","Still pools","Whispering arbor","The long shadow"],
    "terraces secret branches river", "millrace-relay restored-portico furnace-caravan", "multiple-route cave guardian", 5,"intervention"),
  storm:itinerary(["Cloudline trail","Broken mast","Sky causeway","Eye of the storm"],
    "lightning wind vertical collapse", "thunder-relay tempest-restoration thawing-spire", "suspended mixed elevator", 5,"chariot"),
  gates:itinerary(["Stairs of pearl","Floating gardens","Towers of light","The sky bridge"],
    "vertical terraces arches optional-wings", "aqueduct-hoist tempest-restoration restored-portico", "elevator multiple-route suspended", 6,"ascent"),
};

const score=(room,theme)=>room.tags.reduce((n,t)=>n+Number(theme.terrain.includes(t)),0);
const roomFamilies = Object.fromEntries(Object.entries(paths).map(([chapter,theme])=>{
  const order=(a,b)=>score(b,theme)-score(a,theme);
  const terrain=ROOM_LIBRARY.filter(r=>!r.tags.includes("chase")||["storm","desert"].includes(chapter));
  return [chapter,{
    traversal:terrain.sort(order).slice(0,28),
    moving:[...DYNAMIC_ROOM_LIBRARY].sort(order),
    trials:[...TRIAL_ROOMS].sort(order),
    chambers:EXPLORATION_ROOM_LIBRARY,
    forks:FORKS,
    signature:SIGNATURES[chapter],
  }];
}));
export const routesForChapter=chapter=>roomFamilies[chapter];

function shuffle(items,random) {
  const list=[...items];
  for(let i=list.length-1;i>0;i--){
    const j=Math.floor(random()*(i+1));
    [list[i],list[j]]=[list[j],list[i]];
  }
  return list;
}

const gifts=Object.keys(MIRACLES).filter(id=>!MIRACLES[id].rare);
const pools=new Set(["sea","jordan"]);

// Plan only lightweight descriptors, never a second copy of the full world.
// Short Endless segments still have a distinct entrance, trial, and climax.
export function planChapter(world, node, gates, beats, peaceful=false) {
  const {chapter,chunkCount:count,tier}=world;
  const theme=paths[chapter],family=routesForChapter(chapter);
  const random=seededRandom(world.seed ^ Math.imul(node.index+3,38431));
  const indices=Array.from({length:count-2},(_,i)=>i+1).filter(i=>!gates.has(i)&&i%5!==0);
  const climax=indices.pop();
  const duel=count>=12?indices.find(i=>i>=count*.45):null;
  const encounters=[...gates,duel].filter(i=>i!=null).sort((a,b)=>a-b);
  const eventSpots=shuffle(indices.filter(i=>i!==duel&&i!==1),random);
  const expedition=world.mode==="endless"&&eventSpots.length?chooseExpedition(world):null;
  const specialIndex=expedition?eventSpots.pop():-1;
  const relays=planRelays(world,eventSpots,peaceful);
  const free=eventSpots.filter(i=>!relays.has(i));
  const events=new Map();
  if(duel)events.set(duel,"barrage");
  for(const event of shuffle(duel?["gust","bloom","veil"]:["gust","bloom","veil","barrage"],random)){
    if(!free.length)break;
    events.set(free.pop(),event);
  }
  // A fork or side event can occupy the original trial slot. Preserve at
  // least one deliberate timing test between every pair of rest banks.
  if(world.layoutVersion>=6){
    for(let start=0;start+4<count-1;start+=5){
      const leg=[1,2,3,4].map(n=>start+n);
      if(leg.some(i=>i===climax||relays.has(i)))continue;
      const open=leg.filter(i=>!gates.has(i)&&i!==specialIndex&&
        events.get(i)!=="barrage"&&events.get(i)!=="veil");
      if(!open.length||open.some(i=>beats.get(i)==="trial"))continue;
      const trial=open.find(i=>!beats.has(i))??open.at(-1);
      beats.set(trial,"trial");
    }
  }
  const used=new Set(expedition?[expedition.room.id]:[]);
  let last="",moving=0,chambers=0,fork=0;
  const pick=(candidates,preferred=null)=>{
    const fresh=candidates.filter(r=>!used.has(r.id));
    const available=fresh.length?fresh:candidates.filter(r=>r.id!==last);
    const options=available.length?available:candidates;
    // Bias toward architecture matching the current region without locking
    // out the rest of its library on later seeds.
    const span=random()<.82?Math.min(3,options.length):options.length;
    return options.find(r=>preferred?.(r))||options[Math.floor(random()*span)];
  };
  const bag=shuffle(gifts.filter(g=>pools.has(chapter)||!["livingWater","waterStride"].includes(g)),random);
  const districtNames=[...theme.districts,node.landmark];
  const startBelow=["catacombs","jordan","sea","garden","desert"].includes(chapter);
  return Array.from({length:count},(_,index)=>{
    const progress=index/(count-1),end=index===count-1,signature=index===climax;
    const gate=gates.has(index),rest=index%5===0&&!gate;
    const event=events.get(index)||null;
    const grade=Math.min(6,2+Math.floor((tier-1)*.52+progress*2.55));
    if(index===specialIndex){
      last=expedition.room.id;
      return {...expedition,district:districtNames[Math.floor(progress*5)],signature:false,miniGuardian:0};
    }
    if(relays.has(index))return {room:relays.get(index),district:districtNames[Math.floor(progress*5)],
      relay:true,signature:false,miniGuardian:0,supplies:[],sunken:false,event:null};
    let room;
    if(signature)room=family.signature;
    else if(gate){
      const style=theme.chambers[chambers++];
      // Occasionally draw from the other five chamber plans on replays.
      room=pick(family.chambers,r=>r.chamberStyle===style);
      if(random()<.28)room=pick(shuffle(family.chambers,random));
    }else if(end||!index){
      // The last ground lead-in is a separately proved half-room with the
      // arena attached. Avoid optional switches, steep ascents and hazards.
      const eligible=family.traversal.filter(r=>r.difficulty<=2&&!r.switches.length&&!r.tags.includes("slope"));
      room=pick(eligible);
    }else if(rest||event==="barrage"||event==="veil"){
      const lower=(fork++%2===0)===startBelow;
      room=pick(shuffle(family.forks,random),r=>r.tags.includes("cave")===lower);
    }else if(beats.get(index)==="moving"){
      const preference=theme.crossings[moving++];
      room=pick(family.moving.filter(r=>r.difficulty<=Math.max(2,grade)),r=>r.id===preference);
    }else if(beats.get(index)==="trial"){
      const graded=family.trials.filter(r=>r.difficulty<=grade && r.difficulty>=grade-1);
      room=pick(graded);
    }else{
      room=pick(family.traversal.filter(r=>r.difficulty<=grade));
    }
    used.add(room.id);
    last=room.id;
    const miniGuardian=encounters.indexOf(index)+1;
    const district=districtNames[Math.min(4,Math.floor(progress*5))];
    const combo=COMBOS[theme.combo].slice(1);
    const bonusCombo=(theme.combo+3)%7;
    const sunken=pools.has(chapter)&&index===1&&!gate&&!signature;
    let supplies=[];
    if(signature){
      supplies=chapter==="sea"?["livingWater","seaMiracle"]:[theme.miracle];
    }else if(index===1||index===duel){
      supplies=index===1?combo:COMBOS[bonusCombo===1&&!pools.has(chapter)?2:bonusCombo].slice(1);
    }else if(event==="veil")supplies=["star","magnet"];
    else if(!end){
      // The first bonus leaves the introductory jumps intact.
      const opening=world.layoutVersion>=6&&!index;
      supplies=[opening?bag.find(id=>["star","angels","footsteps","thunder"].includes(id)):bag[index%bag.length]];
    }
    return {room,district,event,signature,miniGuardian,supplies,sunken};
  });
}

const floor=VIEW.floorY;
function addWater(chunk,world,prefix) {
  const chapter=world.chapter,river=chapter==="jordan";
  if(chunk.gateEncounter||chunk.final)return;
  if(!["flood","waterfall"].includes(chunk.eventId)&&!pools.has(chapter)&&!(chunk.tags.includes("river")&&["countryside","catacombs","garden"].includes(chapter)))return;
  // Restrict each water volume to the channel between solid banks. Surface
  // altitude follows the lowest dock so a wave cannot cover a landing.
  const banks=chunk.platforms.filter(p=>p.kind==="ground").sort((a,b)=>a.x-b.x);
  for(let i=1;i<banks.length;i++){
    const a=banks[i-1],b=banks[i],x=a.x+a.w,w=b.x-x;
    if(w<180)continue;
    const pads=chunk.platforms.filter(p=>p.oneWay&&p.x>=x&&p.x<b.x);
    const dam=river&&chunk.signature;
    const low=Math.max(floor,...pads.map(p=>p.y));
    // Match the actual hull below the deck. High cableways and suspended
    // aqueduct barges stay on their rails even when crossing a channel.
    const ferries=chunk.movers.filter(p=>p.motion==="ferry"&&p.baseX>=x&&p.baseX<b.x&&
      p.baseY>=low-42&&p.baseY<=low+100);
    for(const p of ferries)p.vehicle=chapter==="sea"?"boat":"log";
    const waterline=ferries.length?Math.max(...ferries.map(p=>p.baseY+(p.vehicle==="boat"?32:25))):low+76;
    const y=dam?floor-75:waterline;
    const current=river?(chunk.index%3?135:-115):chapter==="sea"?42:0;
    const pool={id:prefix+":channel:"+i,type:"water",x,y,w,h:1000-y,swim:true,current,active:true,chunkIndex:chunk.index};
    if(dam)Object.assign(pool,{tideRange:150,tidePeriod:10,baseY:y,h:1000-y+150});
    chunk.hazards.push(pool);
    if(i===1&&chunk.sunken)chunk.pickups.push({id:prefix+":pearl",type:"relic",secret:true,
      chunkIndex:chunk.index,x:x+w*.55,y:y+50,w:28,h:28,collected:false});
    // An escape step is needed in a deep grotto. Keep it below the dry route.
    if(!dam&&y-b.y>113)for(let h=b.y+90;h<y-32;h+=95){
      chunk.platforms.push({...stepOut(chunk,prefix,i,h),x:b.x-132});
    }
  }
}
function stepOut(chunk,prefix,i,y){
  return {id:prefix+":shore:"+i+":"+y,chunkIndex:chunk.index,branch:"shore",oneWay:true,
    kind:"platform",w:124,h:24,y,visualKind:"ledge"};
}

// Use the same planner for the journal and the resident section. Counting
// the local gifts never instantiates a distant chunk or stores its entities.
function visitGifts(chunk,platforms,gift) {
  const entry=platforms.find(p=>p.entry);
  // Never put a movement buff on top of a saved position. The two halves of
  // a combo are deliberately close enough to learn it in one pass.
  const start=Math.min(entry.w-48-(chunk.supplies.length-1)*68,chunk.gateEncounter?325:230);
  // Rare powers change how the crossing plays. A hop opts into the
  // miracle. Running underneath keeps the original traversal available.
  chunk.supplies.forEach((type,i)=>gift(type,entry.x+start+i*68,entry.y-(MIRACLES[type].rare||chunk.highGifts?136:50),i));
  // A short trail curves out of sight at the first fork. Its fifth light
  // leads under the bank or above the canopy without exposing the treasure.
  const branch=platforms.filter(p=>p.trail);
  if(branch.length){
    const [from,to]=branch;
    for(let i=1;i<=5;i++){
      const u=i/6;
      const x=from.x+from.w-62+u*(to.x-from.x-from.w+138);
      const y=from.y-46+u*(to.y-from.y)-Math.sin(Math.PI*u)*64;
      gift("faith",x,y,"trail-"+i);
    }
  }
  if(chunk.event==="bloom"){
    for(const p of platforms.filter(p=>p.route&&p.oneWay&&p.w>=130).slice(0,5)){
      for(let i=0;i<3;i++)gift("faith",p.x+20+i*38,p.y-64-(i%2)*22,p.id+"-"+i);
    }
  }
  if(chunk.eventId){
    let index=0;
    expeditionGifts(chunk.eventId,platforms,entry.x,(type,x,y,secret)=>gift(type,x,y,"event-"+index++,secret));
  }
}

export function plannedCollectibles(descriptor,template) {
  let count=template.pickupSpawns.length;
  if(descriptor.relay)return count;
  if(descriptor.rest)count++;
  if(descriptor.sunken)count++;
  // Every other section has a traditional movement or fire supply.
  if(descriptor.index%4>=2&&template.platforms.some(p=>p.route&&!p.temporary))count++;
  visitGifts(descriptor,template.platforms,()=>count++);
  return count;
}

export function dressChapterChunk(world,chunk,prefix) {
  // Keep the hazard and deck arrangement identical to the two simulated
  // approaches. Extra gusts, vines and deep water can hide a lower route.
  if(chunk.relay)return;
  const chapter=world.chapter;
  visitGifts(chunk,chunk.platforms,(type,x,y,suffix,secret=false)=>chunk.pickups.push({
    id:prefix+":gift:"+suffix,chunkIndex:chunk.index,type,x,y,w:28,h:28,secret,collected:false,
    // An opt-in hop must not become an automatic pickup with a magnet.
    exploration:world.layoutVersion>=6&&Number.isInteger(suffix)&&(chunk.highGifts||MIRACLES[type].rare),
  }));
  if(chunk.event==="gust"&&!chunk.hazards.some(h=>h.type==="wind")){
    chunk.hazards.push({id:prefix+":gust",type:"wind",chunkIndex:chunk.index,
      x:chunk.x+640,y:-400,w:1750,h:1170,active:true,force:110,phase:.2});
  }
  if(chapter==="storm"){
    for(const h of chunk.hazards)if(h.type==="wind")h.updraft=1300;
  }
  if(chunk.event==="veil"||chapter==="garden"||chapter==="catacombs"){
    for(const p of chunk.platforms)if(p.branch&&p.oneWay)p.secret=true;
  }
  if(!chunk.gateEncounter&&(chapter==="jordan"||chapter==="cedar")){
    for(const p of chunk.platforms.filter(s=>s.trail||s.branch==="upper").slice(0,4)){
      chunk.vines.push({id:prefix+":vine:"+chunk.vines.length,x:p.x+22,y:p.y-45,
        w:28,h:Math.min(425,Math.max(155,floor+120-p.y)),chunkIndex:chunk.index});
    }
    if(chunk.signature||(!chunk.vines.length&&!chunk.final)){
      for(const p of chunk.platforms.filter(s=>s.route&&s.oneWay&&!s.arena&&!s.waitLanding).slice(0,2)){
        chunk.vines.push({id:prefix+":vine:"+chunk.vines.length,x:p.x-42,y:p.y-210,w:28,h:330,chunkIndex:chunk.index});
      }
    }
  }
  if(chapter==="countryside"&&!chunk.tags.includes("river")){
    for(const p of chunk.movers)if(p.motion==="ferry")p.vehicle="cart";
  }
  addWater(chunk,world,prefix);
  if(chunk.eventId)dressExpedition(chunk,prefix);
  if(chunk.miniGuardian&&chunk.enemies.length){
    const e=chunk.enemies.find(e=>e.guardian)||chunk.enemies[0];
    Object.assign(e,{elite:true,miniGuardian:chunk.miniGuardian,hp:5});
  }else if(chunk.event==="barrage"&&chunk.enemies.length){
    chunk.enemies[0].elite=true;
    chunk.enemies[0].hp=4;
  }
}
