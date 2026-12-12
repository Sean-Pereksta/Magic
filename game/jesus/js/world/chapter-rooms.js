import { VIEW } from "../config.js";
import { trialHazard } from "./trial-hazards.js";
import { CHUNK_WIDTH } from "./rooms.js";
import { RELAYS } from "./precision-choices.js";

// Coordinates are local to the section. A positive rise is above the shared
// bank, a negative one is below. The route prover follows the authored order.
const floor = VIEW.floorY;
const bank = (x, w) => ({ x, y:floor, w, h:500, kind:"ground", oneWay:false, safe:true });
const step = (x, rise, w, extra = {}) => ({ x, y:floor-rise, w, h:28, kind:"platform", oneWay:true, ...extra });
const crumble = { kind:"collapsing", temporary:true, recoverable:true, visualKind:"bridge" };
const lift = (range, period, phase=1) => ({ motion:"lift", axis:"y", range, period, phase:Math.PI*phase/2 });
const ride = (range, period, vehicle) => ({ motion:"ferry", axis:"x", range, period, phase:-Math.PI/2, vehicle });
const swing = (period, angleRange=.27) => ({ motion:"pivot", period, angleRange, visualKind:"bridge" });
const form = phase => ({ motion:"timed", period:10, warningDuration:1, activeDuration:7.2, retractDuration:.45, phase, recoverable:true });
const watch = { safe:true, arena:true };
const storm = force => ({ type:"wind", x:630, y:-300, w:1900, h:1080, active:true, force, phase:.3 });

function section(id, name, tags) {
  return { id, name, width:CHUNK_WIDTH, tags:["authored", ...tags], authoredHazards:true,
    platforms:[], movers:[], props:[], hazards:[], switches:[], pickupSpawns:[], enemySpawns:[], checkpointX:100 };
}

function crossing(chapter, name, steps, gust=0) {
  const room=section("sign-"+chapter,name,["signature","movers"]);
  Object.assign(room,{ difficulty:3, requiresDynamic:true, validationWaypoints:[] });
  const push=(p, field="platforms")=>{
    room.validationWaypoints.push({surface:field,index:room[field].length});
    room[field].push(p);
  };
  push({...bank(0,420), entry:true});
  for(const [x,rise,w,action={}] of steps){
    const timed=typeof action==="string";
    const p=step(x,rise,w,{route:true,...(timed?{waitLanding:true}:action)});
    if(p.motion){
      Object.assign(p,{kind:"moving",baseX:x,baseY:p.y,required:true,speed:Math.PI*2/p.period});
      if(p.motion==="pivot")Object.assign(p,{pivotX:x+w/2,pivotY:p.y,length:w});
      push(p,"movers");
    } else push(p);
    if(p.arena){
      room.enemySpawns.push({x:x+w*.65, y:p.y-74, h:74, elite:true, hp:5,
        guardBounds:{left:x+w*.43,right:x+w-35},safeLanding:true});
      room.pickupSpawns.push({x:x+55,y:p.y-48,type:"holyLight"});
    }
    if(timed){
      room.tags.push(action);
      if(["fallingRock","lightning"].includes(action)){
        for(const dx of [-56,56])room.hazards.push({type:action,x:x+w/2+dx-22,y:p.y-100,w:44,h:100,
          period:5.4,phase:dx>0?.48:0,warningDuration:1.25,activeDuration:.8,timed:true,authored:true});
      } else room.hazards.push(trialHazard(action,x+w/2-68,p.y,136,{period:5.3,warningDuration:1.15}));
    }
  }
  push({...bank(2870,CHUNK_WIDTH-2870),exit:true});
  if(gust){room.hazards.push(storm(gust));room.tags.push("wind");}
  return room;
}

// Each climax has a learnable rhythm and an uninterrupted, simulation-tested
// escape route even after every temporary gift runs out.
export const SIGNATURES={
  countryside:crossing("countryside","Storm over the vineyards",[
    [505,35,205],[955,30,200,ride(175,5.8,"cart")],[1440,65,430,"stoneWheel"],
    [1950,95,170,crumble],[2225,50,500,watch],
  ],90),
  sea:crossing("sea","Through the squall",[
    [735,0,220,ride(285,6.4,"boat")],[1270,15,420,"tideRoll"],
    [2070,30,200,ride(310,7.2,"boat")],[2670,5,140],
  ],115),
  desert:crossing("desert","The howling canyon",[
    [485,140,190,lift(140,6.8)],[775,245,430,"sandArc"],[1300,290,190,crumble],
    [1610,205,480,watch],[2190,130,245,swing(6.4)],[2580,50,180],
  ],155),
  jordan:crossing("jordan","Breach at the watermill",[
    [540,5,200],[825,130,210,lift(130,5.6)],[1140,230,175],
    [1410,345,190,lift(125,6.1)],[1680,435,430,"tideRoll"],[2180,260,205],[2510,110,235],
  ]),
  city:crossing("city","The last aqueduct",[
    [500,125,210,lift(125,5.8)],[810,235,420,"skyRibbon"],
    [1340,230,330,swing(7)],[1800,175,220,form(0)],[2130,95,540,watch],
  ]),
  catacombs:crossing("catacombs","The shifting vault",[
    [520,-100,190,form(.2)],[825,-190,410,"riftPulse"],[1340,-85,190,lift(135,6.8,-1)],
    [1650,85,200,lift(140,6.8)],[1960,140,480,watch],[2570,75,180,form(-.5)],
  ]),
  mountains:crossing("mountains","Avalanche at the shrine",[
    [510,175,190,lift(175,6.5)],[805,315,420,"fallingRock"],[1310,405,165,crumble],
    [1560,490,175,crumble],[1840,345,420,"fallingRock"],[2360,210,150],[2625,85,145],
  ],130),
  cedar:crossing("cedar","Above the breaking boughs",[
    [515,75,180],[780,160,165,crumble],[1045,185,320,swing(5.8,.35)],
    [1480,240,185,crumble],[1775,155,425,"thornBloom"],[2300,85,380,swing(7.2)],
  ],180),
  ruins:crossing("ruins","The turning temple",[
    [535,25,365,swing(6.7)],[1010,95,185,lift(90,7.4,-1)],[1290,170,420,"sunDisc"],
    [1810,130,320,swing(6.7,-.33)],[2250,60,180],[2570,30,160,form(-.5)],
  ]),
  garden:crossing("garden","The shadow in the arbor",[
    [525,-70,185],[835,-60,220,form(.35)],[1170,-5,425,"riftPulse"],
    [1720,65,215,form(-.8)],[2060,120,505,watch],[2660,45,130],
  ]),
  storm:crossing("storm","Spire of the tempest",[
    [510,180,195,lift(180,6)],[810,325,420,"lightning"],[1315,400,170,crumble],
    [1580,480,155,crumble],[1830,310,430,"lightning"],[2370,170,165,form(-.2)],[2650,75,130],
  ],175),
  gates:crossing("gates","The bridge of dawn",[
    [500,215,190,lift(215,7)],[770,410,450,"skyRibbon"],[1320,345,230,form(.65)],
    [1660,275,220,form(-.4)],[1980,195,215,form(-1.2)],[2300,115,195,form(-2)],[2610,45,150,form(-2.75)],
  ]),
};

// Complete, reconnecting loops. High paths climb beyond the first camera
// frame. Low paths start under a safe drop-through and finish on a staircase
// that returns to the bank. No optional path spans a mechanism or locked gate.
const forks = [
  ["Crown walk", [40,75,30,-5,0,35,65], [145,235,295,270,225,205]],
  ["Under the bridge", [35,55,95,110,85,35,15], [-75,-150,-240,-195,-120,-45]],
  ["Watchman's way", [55,105,70,20,-45,-15,40], [155,265,335,280,235,210]],
  ["Whisper well", [0,-65,-25,50,80,45,-25], [-105,-195,-280,-235,-160,-75]],
  ["Garden gallery", [35,-35,-80,15,55,90,50], [155,235,270,320,275,220]],
  ["Lost spring", [-35,10,60,90,115,40,-10], [-140,-220,-305,-255,-160,-70]],
];
export const FORKS=forks.map(([name,main,loop],index)=>{
  const below=loop[0]<main[0];
  const r=section("fork-"+index,name,["branches","secret",below?"cave":"vertical"]);
  r.difficulty=2;
  r.platforms.push({...bank(0,350),entry:true});
  const widths=[260,175,270,520,230,195,195],xs=[435,810,1090,1460,2070,2395,2690];
  main.forEach((rise,i)=>r.platforms.push(step(xs[i],rise,widths[i],{route:true,arena:i===3})));
  r.platforms.push({...bank(2980,220),exit:true});
  const split=[545,895,1220,1580,1980,2320];
  loop.forEach((rise,i)=>r.platforms.push(step(split[i],rise,i===3?305:220,{
    branch:below?"secret":"upper",secret:i===2||i===3, trail:true,
  })));
  r.enemySpawns.push({x:1760,y:floor-main[3]-52,safeLanding:true,guardBounds:{left:1660,right:1920}});
  r.pickupSpawns.push({x:635,y:floor-loop[0]-45,type:"holyLight"},
    {x:1685,y:floor-loop[3]-48,type:["scroll","relic","chest","shield","wings","fish"][index],secret:true});
  return r;
});

export const CHAPTER_ROOMS = [...Object.values(SIGNATURES), ...FORKS, ...RELAYS];
export const chapterRoomFor = id => CHAPTER_ROOMS.find(r=>r.id===id);
