import { choose, seededRandom } from "../common.js";
import { VIEW } from "../config.js";
import { roomForId } from "./rooms.js";
import { chapterRoomFor } from "./chapter-rooms.js";

// Reserve one intervening section, leaving the entrance, locked chambers,
// rest banks, regional climax and arena intact. Each event reuses a complete
// validated crossing. Its optional rewards have deterministic pickup IDs.
export const ENDLESS_EVENTS = {
  cityFall: {name:"The collapsing city", room:"siege-scaffold", gift:"breeze",
    chapters:["city","ruins"], tags:["fallingRock"]},
  sandstorm: {name:"Sandstorm", room:"trial-copper-dunes", gift:"angels",
    chapters:["desert"], tags:["wind"]},
  flood: {name:"The rising river", room:"trial-flood-steps", gift:"livingWater",
    chapters:["countryside","sea","jordan","catacombs"], tags:["water"]},
  pursuit: {name:"The great beast gives chase", room:"sand-chase", gift:"sprint",
    chapters:["countryside","cedar","desert","storm"], tags:["chase"]},
  blessing: {name:"A storm of blessings", room:"fork-4", gift:"magnet",
    chapters:["countryside","garden","gates"], tags:[]},
  treasure: {name:"The hidden treasury", room:"fork-5", gift:"star",
    chapters:["sea","jordan","cedar","desert","city","catacombs","ruins","garden"], tags:[],secrets:2},
  avalanche: {name:"Avalanche", room:"mountain-scree", gift:"mantle",
    chapters:["mountains","storm"], tags:["fallingRock"]},
  templeFall: {name:"The falling temple", room:"broken-portico", gift:"pillar",
    chapters:["city","catacombs","ruins"], tags:["fallingRock"]},
  waterfall: {name:"The great falls", room:"river-islands", gift:"waterStride",
    chapters:["sea","jordan","cedar","mountains"], tags:["wind","water"]},
  ascent: {name:"Celestial ascent", room:"cloud-split", gift:"ascent",
    chapters:["garden","mountains","storm","gates"], tags:[]},
};

export function chooseExpedition(world) {
  const random=seededRandom(Math.imul(world.seed,0x9e3779b1)>>>0);
  const eventId=choose(Object.keys(ENDLESS_EVENTS).filter(id=>ENDLESS_EVENTS[id].chapters.includes(world.chapter)),random);
  const event=ENDLESS_EVENTS[eventId];
  return {eventId,expedition:event.name,room:chapterRoomFor(event.room)||roomForId(event.room),
    event:eventId,supplies:[event.gift],extraSecrets:event.secrets||0,eventTags:event.tags};
}

export function dressExpedition(chunk,prefix) {
  const {eventId:id,x,index:chunkIndex}=chunk;
  const pads=chunk.platforms.filter(p=>p.route&&p.oneWay);
  const branch=chunk.platforms.filter(p=>p.trail);
  const hazard=(type,data)=>chunk.hazards.push({type,id:prefix+":event-hazard:"+chunk.hazards.length,chunkIndex,...data});
  // Keep the banks clear and avoid stacking ordinary patrols on a chase or
  // rockfall. The warning is sampled from the same time as the falling stone.
  if(["avalanche","cityFall","templeFall","pursuit"].includes(id))chunk.enemies=[];
  if(id==="avalanche"||id==="cityFall"||id==="templeFall"){
    const avalanche=id==="avalanche";
    // Cascades move down the mountain, while temple stones fall inward from
    // the ends of the gallery. Never aim at a collapsing launch pad.
    const lanes=avalanche?[7,5,3,1]:id==="templeFall"?[1,7,3,5]:[3,7];
    lanes.forEach((slot,i)=>{
      const p=pads[slot];
      hazard("fallingRock",{x:p.x+p.w*.55,y:p.y-110,w:44,h:110,phase:-i*.64,
        timed:true,warningDuration:1.4,activeDuration:.8,period:avalanche?5.2:6,timeOffset:chunk.timeOffset});
    });
  } else if(id==="pursuit"){
    hazard("chase",{creature:true,floorY:VIEW.floorY,x:x-240,y:-130,w:105,h:820,triggerX:x+480,
      endX:x+2750,speed:295,active:false,triggered:false});
  } else if(id==="sandstorm"){
    // A sheltered pocket between opposing gusts lets the runner time the disc.
    for(const [u,phase] of [[530,0],[1780,Math.PI]])hazard("wind",{
      x:x+u,y:-120,w:860,h:820,force:170,active:true,phase,timeOffset:chunk.timeOffset});
  } else if(id==="flood"){
    const river=chunk.hazards.find(h=>h.swim);
    Object.assign(river,{baseY:VIEW.floorY+25,tidePeriod:8,tideRange:126,current:163,
      h:1000-VIEW.floorY+150,timeOffset:chunk.timeOffset});
  } else if(id==="waterfall"){
    const river=chunk.hazards.find(h=>h.swim);
    river.current=155;
    for(const u of [690,1425,2180]){
      // Waterfalls push downward over water, never into a lethal pit.
      hazard("wind",{waterfall:true,x:x+u,y:-560,w:155,h:river.y+560,active:true,
        force:35,updraft:-720,phase:u*.01});
    }
  } else if(id==="treasure"){
    chunk.props.push({id:prefix+":vault",chunkIndex,x:branch[1].x,y:VIEW.floorY+70,w:1310,h:365,
      kind:"chamberBackdrop",chamberStyle:"cave",topAligned:true,atmosphere:true});
  }
}

export function expeditionGifts(id,platforms,x,add) {
  const branch=platforms.filter(p=>p.trail);
  const pads=platforms.filter(p=>p.route&&p.oneWay);
  if(id==="treasure"){
    for(const [i,type] of [[2,"intervention"],[4,"thunder"]]){
      const p=branch[i];
      add(type,p.x+p.w/2-14,p.y-51,true);
    }
  } else if(id==="blessing"){
    // Running low offers protection. The high loop offers an airborne combo.
    for(const [i,low,high] of [[1,"angels","seraphim"],[2,"radiance","sprint"],[4,"heavenBread","lightPath"]]){
      add(low,pads[i].x+60,pads[i].y-54);
      add(high,branch[i].x+80,branch[i].y-54);
    }
    for(let i=0;i<15;i++)add("faith",x+560+i*145,VIEW.floorY-165-Math.sin(i*.8)*60);
  } else if(id==="ascent"){
    // An arc above the normal route is reachable in a single twelve-second
    // ascent. The ordinary landings are always present if the power expires.
    for(let i=0;i<19;i++)add(i===9?"angels":"faith",x+390+i*126,
      VIEW.floorY-170-415*Math.sin(Math.PI*i/18));
  }
}
