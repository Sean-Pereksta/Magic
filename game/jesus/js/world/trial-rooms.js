import { VIEW } from "../config.js";
import { trialHazard } from "./trial-hazards.js";

// Each step specifies the open gap, height relative to the seam (positive
// climbs), and either a landing width or an encounter on a wide terrace.
// The last number is the final gap. Banks on both sides of each mechanism
// let players stop, read its tell, then independently line up the next jump.
const paths = [
  [2,"Reed Pools","river",[[65,20,210],[75,55,"tideRoll"],[70,0,164],[90,-45,"guard"],[80,15,200],[70,65,"thornBloom"],[95,25,170]],80],
  [2,"Orchard Steps","terraces",[[70,45,"thornBloom"],[75,100,175],[75,155,156],[100,80,"guard"],[90,5,"skyRibbon"],[85,-50,185],[70,0,190]],85],
  [2,"Mill Crossing","river",[[85,-35,"guard"],[95,-85,178],[64,-20,"stoneWheel"],[92,35,186],[75,85,155],[110,20,"tideRoll"],[70,0,150]],90],
  [3,"Copper Dunes","dunes",[[95,60,136],[104,125,"sandArc"],[138,45,125],[110,-45,160],[90,30,"sunDisc"],[113,90,"guard"],[145,0,137]],110],
  [3,"Kiln Walk","roofs",[[85,-60,"emberRain"],[92,5,128],[105,85,"guard"],[95,160,145],[128,95,"stoneWheel"],[148,0,126],[98,-60,145]],98],
  [3,"Flood Steps","river",[[95,-80,132],[110,-160,"tideRoll"],[82,-90,145],[102,-12,122],[98,55,"riftPulse"],[100,125,150],[155,25,"guard"]],120],
  [4,"Bell Tower","vertical",[[110,85,110],[100,172,95],[96,260,"skyRibbon"],[138,180,110],[152,60,"sunDisc"],[112,130,"guard"],[165,15,98]],132],
  [4,"Hollow Quarry","cave",[[145,-100,"stoneWheel"],[160,-195,108],[95,-115,96],[104,-32,"riftPulse"],[120,42,116],[130,0,"guard"],[95,80,105]],150],
  [4,"Salt Ravine","canyon",[[100,75,"guard"],[155,-40,"sandArc"],[156,-130,108],[124,-100,94],[97,-15,106],[115,60,"emberRain"],[140,-45,112]],116],
  [5,"Cinder Stair","stairs",[[115,85,88],[101,178,"emberRain"],[155,60,74],[160,-55,"skyRibbon+riftPulse"],[104,36,86],[126,104,"guard"],[175,-5,78]],155],
  [5,"Needle Ridge","vertical",[[152,-35,"skyRibbon"],[105,52,80],[109,143,74],[102,236,"thornBloom+skyRibbon"],[162,116,82],[186,-16,"guard"],[120,56,85]],160],
  [5,"Broken Weir","river",[[155,-95,78],[155,-205,"tideRoll"],[102,-115,90],[102,-25,"stoneWheel+tideRoll"],[110,55,76],[145,0,86],[125,60,"guard"]],170],
  [6,"Tempest Crown","vertical",[[116,90,66],[110,184,"skyRibbon+stoneWheel"],[118,264,60],[170,145,"riftPulse"],[185,0,68],[175,-115,"thornBloom+emberRain"]],98],
  [6,"Sunken Furnace","cave",[[155,-100,"emberRain"],[180,-242,64],[102,-148,58],[107,-55,"sunDisc+riftPulse"],[116,32,68],[150,-46,"stoneWheel"]],130],
  [6,"Shattered Crest","canyon",[[126,74,"sandArc+skyRibbon"],[178,-56,58],[102,36,"skyRibbon"],[106,130,64],[115,218,60],[180,75,"riftPulse+tideRoll"]],175],
];

function buildTrial([difficulty,name,theme,steps,exitGap]) {
  const floor=VIEW.floorY;
  const bank=(x,w)=>({x,w,y:floor,h:500,kind:"ground",oneWay:false});
  const platforms=[{...bank(0,300),entry:true}],hazards=[],enemySpawns=[],pickupSpawns=[];
  const tags=["precision",theme];
  let right=300,branch=null;
  for(const [gap,rise,step] of steps) {
    const x=right+gap,y=floor-rise,guard=step==="guard",timed=!guard&&typeof step==="string";
    const w=guard?370:timed?420:step;
    const pad={x,y,w,h:28,kind:"platform",route:true,oneWay:true};
    platforms.push(pad);
    right=x+w;
    if(guard){
      enemySpawns.push({x:x+235,y:y-52,elite:difficulty>=5});
      branch=pad;
    }else if(timed){
      // Paired lanes share a period and offset the second warning by half
      // a second. Both clear together long enough for one continuous run.
      const lanes=step.split("+"),paired=lanes.length===2;
      const width=paired?100:96+difficulty*12,phase=hazards.length*1.27;
      lanes.forEach((type,i)=>{
        hazards.push(trialHazard(type,paired?x+104+112*i:x+(w-width)/2,y,width,{
          period:5.1-difficulty*.2,warningDuration:1.16-difficulty*.055,
          activeDuration:1.16+difficulty*.1,phase:phase-i*.52,reverse:hazards.length%2===1,
        }));
        tags.push(type);
      });
      pad.waitLanding=true;
    }
  }
  const end=right+exitGap;
  if(end>3000)throw new Error("Trial exceeds its exit bank: "+name);
  platforms.push({...bank(end,3200-end),exit:true});
  // A small optional balcony rewards leaving the direct path over a guard.
  if(branch){
    const x=branch.x+148,y=branch.y-122;
    platforms.push({x,y,w:96,h:24,kind:"platform",oneWay:true,branch:"upper",secret:true});
    pickupSpawns.push({x:x+34,y:y-50,type:"shield",secret:true});
  }
  const validationWaypoints=platforms.flatMap((p,i)=>p.branch?[]:["p-"+i]);
  return {id:"trial-"+name.toLowerCase().replaceAll(" ","-"),name,difficulty,tags,width:3200,
    platforms,hazards,enemySpawns,pickupSpawns,validationWaypoints,authoredHazards:true,
    movers:[],switches:[],props:[],checkpointX:100};
}

export const TRIAL_ROOMS=paths.map(buildTrial);
