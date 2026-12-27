import {LANDS} from './lands.mjs';
import {recordTrail,workshopYield} from './trail-ledger.mjs';
import {PAINTINGS,passage} from './path-art.mjs';

// One stage uses the same 250 feet as a standard discovery interval.
// Route selection never consumes the battle or forage random stream.
export const STAGE=76.2, JOURNEY=STAGE*3;
export const destinationNames=[
  ['Canopy Temple','Sunleaf pin','Sunfruit','Welcome the healer','Bring back the lost seed','Rebuild the vine swing'],
  ['Sun Court','Sun disc','Amber','Restore the sundial','Open a buried cache','Summon the rain'],
  ['Prism Grotto','Prism badge','Quartz','Split a prism','Light the grotto','Restore the echo'],
  ['Lantern Landing','Firefly pin','Glow reed','Light the lanterns','Float a lotus','Guide the fireflies'],
  ['Aurora Summit','Aurora pearl','Snow silk','Light the beacon','Find the snowbell','Raise the aurora flag'],
  ['Stormwatch','Lightning pin','Sparkstone','Ground the charge','Raise a storm kite','Ring the cloud chimes'],
  ['Ember Forge','Cinder seal','Lava glass','Stoke the furnace','Quench the blade','Fire a clay charm'],
  ['Moon Gate','Silver bell','Moon petal','Guide a lost friend','Pick a night bloom','Tune the silver bells'],
  ['Star Sanctuary','Star pin','Stardust','Align the stars','Light the skyway','Return a fallen star'],
  ['Crown Court','Royal seal','Royal jade','Salute the ancestors','Restore a mural','Lead the parade'],
  ['Singing Ferry','Reef bell','Reef glass','Mend the ferry bell','Restore the reef','Find the shell choir'],
  ['First Span','Opal spool','Silk thread','Weave a safety cable','Raise a silk banner','Mend the pearl loom'],
  ['Buried Court','Mirage pin','Salt opal','Uncover a spring','Carve a sun seal','Fill a crystal flask']
];
export const acts=[["Sunlit fern gate","Canopy village in tropical trees","Grove pond","Rope bridge over waterfalls","Moss-covered monkey statues"],["Acacia arch","Sandstone stables","Lush watering hole","Red ravine bridge","Field of yellow flowers"],["Cave entrance","Crystal mine elevator","Amethyst pool","Crystal span","Glowing mushroom forest"],["Cattail jetty","Old boat house","Lily pond","Lantern pier","Floating markets"],["Snowy pine trailhead","Ski lodge","Frozen tarn","Ice bridge","Warm lantern strung cedar forest"],["Crags","Windmill","Highland falls","Suspension bridge","Rainbow waterfall"],["Smoldering arch","Blacksmith's forge market","Steam hot springs","Basalt span across lava","Fields of obsidian"],["Blossom arch","Garden gazebos","Mirror lake","Wooden bridge","Glowing lunar mushroom grove"],["Sky arches","Cloud garden","Sacred spring","Floating white stone bridge","Fallen pillars"],["Festival street","Royal palace gardens","River crossing","Carved bridge","Statue plaza"],["Palm cove","Fish market","Reef lagoon","Wide plank pier","Coral pathway above waves"],["Pine cliff trailhead","Suspended artisan village","Icicle lake","Woven silk bridge","Glimmering silk looms"],["Salt arches","Desert caravan oasis","Pink salt pools","Glass overpass","Canyon bends"]];
const number=n=>Number.isFinite(n)?Math.max(0,Math.min(1e9,n)):0;
const integer=n=>Math.floor(number(n));
function idFor(index){return LANDS[index]?.id;}
const landIndex=id=>LANDS.findIndex(x=>x.id===id);

export function journeyBook(state){
  const book=state.meta?.journeys||{};
  return LANDS.map((land,index)=>{
    const data=book[land.id],distance=number(data?.distance),completed=Math.floor((distance+1e-6)/JOURNEY);
    const claimed=Math.min(completed,integer(data?.claimed)),badges=Math.min(integer(data?.badges),7);
    const [goal,pin,material,...tasks]=destinationNames[index];
    return {index,id:land.id,region:land.name,goal,pin,material,tasks,distance,completed,claimed,
      waiting:completed-claimed,badges,stock:integer(data?.stock)};
  });
}

export function recordJourney(state,id,meters){
  if(!Number.isFinite(meters)||meters<=0||state.run?.phase!=='trail'||landIndex(id)<0)return;
  const book=state.meta.journeys??={};
  const row=book[id]??={distance:0,claimed:0,stock:0,badges:0};
  row.distance=number(number(row.distance)+meters);
}

export function itinerary(index,round){
  if(!idFor(index)||!Number.isSafeInteger(round)||round<0)throw Error('Unknown route.');
  // A permutation of 4 entrances × 6 crossings × 4 destinations × 3 lights × 3 tasks.
  // The stride is coprime with 864. Adjacent routes use different scenes and lighting.
  let variant=((round%864)*317+index*227)%864;
  let key=variant;
  const take=n=>{const value=key%n;key=Math.floor(key/n);return value;};
  // Interleave the mirrored versions so that the same gate never repeats
  // on the following visit. Start the first crossing on the rope bridge.
  const entrance=[0,2,1,3][take(4)],crossing=take(6),arrival=take(4),light=take(3),task=take(3);
  return {variant,entrance,crossing,arrival,light,task};
}

export function journeyView(state,id=state.world?.activeLand||idFor(0)){
  const row=journeyBook(state)[landIndex(id)];
  if(!row)throw Error('Unknown destination.');
  const remaining=Math.max(0,row.distance-row.completed*JOURNEY);
  const atGoal=row.waiting>0&&remaining<15.24;
  const round=atGoal?row.completed-1:row.completed;
  const progress=atGoal?1:Math.min(1,remaining/JOURNEY);
  const steps=progress*3,stage=Math.min(2,Math.floor(steps+1e-8)),within=Math.max(0,steps-stage);
  const route=itinerary(row.index,round),value=[route.entrance,route.crossing,route.arrival][stage];
  const index=row.index,part=Math.floor(value/2),stop=[part,2+(part+1)%3,6-part][stage];
  const painting=passage(index,stop)??PAINTINGS[index];
  const mirrored=!!(value%2),where=stage===2?row.goal:acts[index][stop];
  const task=row.tasks[route.task],next=row.waiting?itinerary(index,row.claimed).task:null;
  return {...row,stage,round,progress,within,where,route,task,taskIndex:route.task,atGoal,
    pending:next===null?null:{name:row.tasks[next],task:next,round:row.claimed},
    left:Math.ceil((1-progress)*750-1e-6),stageLeft:Math.ceil((1-within)*250-1e-6),
    painting,mirrored,pose:pathPoint(painting[2],within,mirrored)};
}

// Interpolate by distance along the painted ground line, accounting for the
// perspective and 2:3 frame. A passing traveler crosses each control point.
export function pathPoint(points,progress,mirror=false){
  const t=Math.min(1,Math.max(0,Number(progress)||0)),lengths=[];
  let length=0;
  for(let i=1;i<points.length;i++){
    const [x0,y0]=points[i-1],[x,y]=points[i];
    length+=Math.hypot((x-x0)*2/3,y-y0)/(Math.max(20,y0+15));
    lengths.push(length);
  }
  const d=t*length,i=Math.max(0,lengths.findIndex(n=>n>=d)),prev=lengths[i-1]||0;
  let u=(d-prev)/(lengths[i]-prev||1);
  const [a,b]=points[i],[x,y]=points[i+1],px=a+(x-a)*u,py=b+(y-b)*u;
  const scale=1+(1-py/100)*.58;
  return {x:mirror?100-px:px,y:py,scale,width:Math.max(14,py*.28+9),face:(mirror?a-x:x-a)>0?'right':'left'};
}

export function claimDestination(s,id,round,choice){
  if(!['trail','camp'].includes(s.run?.phase))throw Error('Finish the encounter before visiting a destination.');
  const row=journeyView(s,id),task=row.pending?.task;
  if(!row.waiting||row.claimed!==round||![0,1,2].includes(choice))throw Error('That visit is no longer waiting.');
  const stored=s.meta.journeys[id],first=!(row.badges&(1<<task));
  const stock=(first?3:2)+workshopYield(s);
  recordTrail(s,'visits');
  if(first)recordTrail(s,'pins');
  stored.claimed=row.claimed+1;
  stored.badges=row.badges|(1<<task);
  stored.stock=integer(row.stock+stock);
  const element=LANDS[row.index].types[0];
  if(choice===0)s.run.fruit+=2;
  if(choice===1)s.run.essence[element]=(s.run.essence[element]||0)+2;
  if(choice===2)s.run.items.berry=(s.run.items.berry||0)+1;
  return {first,pin:row.pin,material:row.material,stock,task,name:row.pending.name,element};
}
