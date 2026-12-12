import { VIEW } from "../config.js";
import { CHUNK_WIDTH } from "./rooms.js";
import { trialHazard } from "./trial-hazards.js";

// Each course starts with a choice. A missed jump on the high line falls
// onto the low line. Missing the seal drops the player onto a retry floor.
// Staying on that floor never gets past the closed gate.
const courses = [
  {id:"mill",name:"Millstone ascent",hazard:"stoneWheel",reward:"thunder",heights:[82,162,112],
    steps:[["lift",1640,160,144],["pad",1930,265]],seal:[2190,210]},
  {id:"tide",name:"The shifting docks",hazard:"tideRoll",reward:"angels",heights:[86,135,175],
    steps:[["pad",1540,100],["lift",1800,210,132],["ferry",2110,315,64]],seal:[2440,350]},
  {id:"orchard",name:"The broken canopy",hazard:"thornBloom",reward:"footsteps",heights:[106,186,140],
    steps:[["lift",1630,184,152],["pivot",1915,270],["pad",2185,348]],seal:[2410,276]},
  {id:"sun",name:"The sundial",hazard:"sunDisc",reward:"stillness",heights:[92,176,230],
    steps:[["pad",1540,94],["lift",1810,237,177],["timed",2100,375]],seal:[2370,430]},
];

const floor=VIEW.floorY;
function buildCourse(course,grade) {
  const {id,name,hazard,reward,heights,steps,seal}=course;
  const width=[142,104,76][grade];
  const period=[7.6,6.7,5.9][grade];
  const room={
    id:"relay-"+id+"-"+grade,name,width:CHUNK_WIDTH,difficulty:grade*2+1,
    tags:["authored","precision","relay","movers",hazard],
    exploration:true,authoredHazards:true,checkpointX:100,
    platforms:[],movers:[],switches:[],props:[],hazards:[],pickupSpawns:[],enemySpawns:[],
  };
  function pad(x,rise,w,extra={}) {
    const index=room.platforms.length;
    room.platforms.push({x,y:floor-rise,w,h:28,kind:"platform",oneWay:true,route:true,...extra});
    return {surface:"platforms",index};
  }
  function ground(x,w,extra={}) {
    return pad(x,0,w,{kind:"ground",h:1000-floor,oneWay:false,...extra});
  }
  function support([motion,x,rise,range]) {
    if(motion==="pad")return pad(x,rise,width+8);
    const w=motion==="pivot"?188:width+25,y=floor-rise;
    const settings=motion==="pivot"?{length:w,pivotX:x+w/2,pivotY:y,angleRange:.29}:
      motion==="timed"?{warningDuration:1,activeDuration:period-1.8,retractDuration:.35}:
      {axis:motion==="ferry"?"x":"y",range};
    const index=room.movers.length;
    room.movers.push({
      motion,x,y,baseX:x,baseY:y,w,h:28,oneWay:true,kind:"moving",route:true,
      period,phase:Math.PI/2,speed:Math.PI*2/period,recoverable:true,...settings,
    });
    return {surface:"movers",index};
  }

  const entry=ground(0,360,{entry:true});
  const split=pad(450,30,250,{safe:true});
  const low=pad(460,-108,225,{safe:true});
  const crossing=pad(800,-70,450,{waitLanding:true});
  const high=heights.map((rise,i)=>pad([795,1020,1240][i],rise,width,{
    branch:"upper",...(i===1&&grade?{kind:"collapsing",recoverable:true,temporary:true}:{}),
  }));
  const base=ground(1380,1300);
  const ascent=steps.map(support);
  const [x,rise]=seal;
  const plate=pad(x,rise,width,{landingSeal:true});
  const exit=ground(2680,CHUNK_WIDTH-2680,{exit:true});
  const plateWidth=[90,64,48][grade];
  room.switches.push({
    exploration:true,kind:"pressure",requiresLanding:true,surface:plate,
    x:x+(width-plateWidth)/2,y:floor-rise-26,w:plateWidth,h:26,activated:false,
  });
  room.platforms.push(
    {x:2610,y:-700,w:272,h:100,kind:"ceiling",oneWay:false},
    {x:2680,y:-700,w:72,h:1700,kind:"gate",oneWay:false,mandatory:true,exploration:true,
      frameTop:-700,frameBottom:1000,appearance:"seal",landingSealGate:true,unlockLocals:[0],open:false,
      hint:"Land on the marked plate above the lift"},
  );
  const bands=grade===2?[hazard,"skyRibbon"]:[hazard];
  bands.forEach((type,i)=>room.hazards.push(trialHazard(type,grade===2?914+i*116:941,
    floor+70,grade===2?104:152,{period:5.5-grade*.45,warningDuration:1.2-grade*.1,
      activeDuration:1.3+grade*.15,phase:-.47*i,reverse:i===1})));
  // Exploration items are contact-only. A magnet cannot loot both paths
  // at the split. The lower heal sits safely beyond the warning marks.
  room.pickupSpawns.push(
    {type:"chest",x:1020+width/2-14,y:floor-heights[1]-28,secret:true,exploration:true},
    {type:reward,x:1240+width/2-14,y:floor-heights[2]-51,exploration:true},
    {type:"heavenBread",x:1172,y:floor+22,exploration:true},
  );
  // Guide both approaches and draw the eye up from the recovery floor.
  for(const point of [high[0],low,split,plate]){
    const p=room.platforms[point.index];
    room.pickupSpawns.push({type:"faith",x:p.x+p.w/2-14,y:p.y-(point===plate?95:53)});
  }
  const finish=[{...base,landingX:1440},...ascent,{...plate,unlockLocals:[0]},
    {...base,drop:true,x:2510,returnToGate:true},{...exit,x:2840,exit:true}];
  room.explorationRoute=[entry,split,{...low,drop:true},crossing,...finish];
  room.alternateExplorationRoute=[entry,split,...high,...finish];
  return room;
}

export const RELAYS=courses.flatMap(course=>[0,1,2].map(grade=>buildCourse(course,grade)));

// Reserve one lesson near the start, then a different, harder course on the
// approach to the landmark. Short Endless runs keep their expedition intact.
export function planRelays(world,slots,peaceful){
  const reserved=new Map();
  if(world.layoutVersion<6||!slots.length)return reserved;
  const first={
    countryside:"mill",sea:"tide",desert:"sun",jordan:"tide",city:"mill",catacombs:"sun",
    mountains:"orchard",cedar:"orchard",ruins:"sun",garden:"orchard",storm:"tide",gates:"sun",
  }[world.chapter];
  const alternates=courses.filter(c=>c.id!==first);
  const nearest=fraction=>slots.reduce((a,b)=>
    Math.abs(a-world.chunkCount*fraction)<Math.abs(b-world.chunkCount*fraction)?a:b);
  const grade=peaceful?0:Math.floor((world.tier-1)/2);
  reserved.set(nearest(.12),RELAYS.find(r=>r.id==="relay-"+first+"-"+grade));
  if(world.mode==="journey"&&world.chunkCount>=16&&slots.length>=5){
    const next=alternates[world.seed%alternates.length].id;
    const harder=peaceful?0:Math.min(2,grade+1);
    reserved.set(nearest(.78),RELAYS.find(r=>r.id==="relay-"+next+"-"+harder));
  }
  return reserved;
}
