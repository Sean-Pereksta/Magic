import {LANDS} from './lands.mjs';
import {recordTrail,workshopYield} from './trail-ledger.mjs';
import {PAINTINGS,passage} from './path-art.mjs';
import {districtPost,passStreet,STAGE,JOURNEY} from './district-post.mjs';

// One stage uses the same 250 feet as a standard discovery interval.
// Route selection never consumes the battle or forage random stream.
export {STAGE,JOURNEY};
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
// The second gates use distinct destination paintings, visits and stamps.
export const otherGates=[
  ['Sunleaf Vault','Water the high nursery','Restore the gate mural','Wake the sun dial'],
  ['Hall of Hours','Refill the coolers','Mend the wagon fresco','Pair the caravan seals'],
  ['Violet Orrery','Feed the crystal beds','Restore the listening room','Set the counterweight'],
  ['Firefly House','Run the reed baths','Mend the ferry picture','Return the glass fireflies'],
  ['Lantern Refuge','Restart the hot spring','Restore the winter roll','Repeat the runners’ call'],
  ['Cloud Dynamo','Cool the storm coils','Mend the bell mural','Match the signal wires'],
  ['The Brassworks','Prime the forge pump','Restore the smith’s seal','Replay the work rhythm'],
  ['Orchid Gate','Water the seedless grove','Mend the orchard mosaic','Light the night clinic'],
  ['Dawn Observatory','Wash the beacon mirrors','Restore the star map','Answer the signal'],
  ['The Sun Throne','Fill the public fountain','Rebuild the petition wall','Balance the royal scales'],
  ['Coral Belfry','Flush the bell chamber','Restore the divers’ chart','Light the harbor'],
  ['Gossamer Gate','Feed the silk mill','Mend the bridge portrait','Match the cable ends'],
  ['The Rain Door','Restore the spring','Mend the city mosaic','Answer the well song']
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
    const claimed=Math.min(completed,integer(data?.claimed)),badges=Math.min(integer(data?.badges),63);
    const [primary,pin,material,...first]=destinationNames[index];
    const [other,...extra]=otherGates[index],tasks=[...first,...extra],gates=[primary,other];
    const goal=gates[itinerary(index,claimed).gate];
    return {index,id:land.id,region:land.name,goal,gates,pin,material,tasks,distance,completed,claimed,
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
  // Each six-visit cycle reaches both gates and all six stamps. Across
  // 144 cycles the coprime step visits every combination of approach,
  // crossing, direction and lighting once for each individual stamp.
  const start=index*227%864,cycle=Math.floor(round%864/6),slot=round%6;
  const seed=start%48+Math.floor(start/96)%3*48;
  const value=(seed+53*slot+49*cycle)%144;
  const gate=(Math.floor(start/48)+slot)%2,task=(Math.floor(start/288)+slot)%3;
  const entrance=[0,2,1,3][value%4],crossing=Math.floor(value/4)%6;
  const arrival=2*gate+Math.floor(value/24)%2,light=Math.floor(value/48);
  const variant=value%24+24*arrival+96*light+288*task;
  return {variant,entrance,crossing,arrival,light,task,gate,stamp:3*gate+task};
}

function stopFor(route,stage,mail,round){
  if(stage===1&&passStreet(mail,round))return 7+mail.choice;
  if(stage===0)return Math.floor(route.entrance/2);
  if(stage===1)return 2+(Math.floor(route.crossing/2)+1)%3;
  return 6-Math.floor(route.arrival/2);
}
// Resolve only the adjacent painting. There is no advance, random draw,
// encounter or saved receipt associated with looking ahead.
export function nextPainting({index,round,stage,route,mail}){
  const next=(stage+1)%3,visit=next===0?round+1:round;
  return passage(index,stopFor(next===0?itinerary(index,visit):route,next,mail,visit));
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
  const index=row.index,mail=districtPost(state,index);
  const stop=stopFor(route,stage,mail,round),changed=stop>=7;
  const painting=passage(index,stop)??PAINTINGS[index];
  const goal=row.gates[route.gate],mirrored=!!(value%2),where=stage===2?goal:changed?mail.place:acts[index][stop];
  const task=row.tasks[route.stamp],next=row.waiting?itinerary(index,row.claimed):null;
  return {...row,goal,stage,stop,round,progress,within,where,route,task,taskIndex:route.stamp,atGoal,changed,mail,
    pending:next===null?null:{name:row.tasks[next.stamp],task:next.stamp,round:row.claimed,
      gate:next.gate,goal:row.gates[next.gate]},
    left:Math.ceil((1-progress)*750-1e-6),stageLeft:Math.ceil((1-within)*250-1e-6),
    painting,mirrored,pose:pathPoint(painting[2],within,mirrored)};
}

// Arc lengths are weighted by perspective. Shape-preserving slopes let the
// feet round the corner but never overshoot either edge of a segment.
const curves=new WeakMap();
function groundCurve(points){
  if(curves.has(points))return curves.get(points);
  const lengths=[0],dx=[],dy=[];
  for(let i=1;i<points.length;i++){
    const [a,b]=points[i-1],[x,y]=points[i];
    const d=Math.hypot((x-a)*2/3,y-b)/Math.max(20,b+15)||Number.EPSILON;
    lengths.push(lengths[i-1]+d);
    dx.push((x-a)/d);
    dy.push((y-b)/d);
  }
  const slopes=v=>points.map((_,i)=>{
    if(!i)return v[0];
    if(i===v.length)return v.at(-1);
    const a=v[i-1],b=v[i];
    return a*b<=0?0:2*a*b/(a+b);
  });
  const curve={lengths,sx:slopes(dx),sy:slopes(dy)};
  curves.set(points,curve);
  return curve;
}
function between(a,b,start,end,t){
  return a+(b-a)*t*t*(3-2*t)+t*(1-t)*((1-t)*start-t*end);
}
export function pathPoint(points,progress,mirror=false){
  const t=Math.min(1,Math.max(0,Number(progress)||0));
  const {lengths,sx,sy}=groundCurve(points);
  const d=t*lengths.at(-1),i=Math.max(0,lengths.findIndex(n=>n>=d)-1);
  const span=lengths[i+1]-lengths[i],u=(d-lengths[i])/(span||1);
  const [a,b]=points[i],[x,y]=points[i+1];
  const px=between(a,x,sx[i]*span,sx[i+1]*span,u);
  const py=between(b,y,sy[i]*span,sy[i+1]*span,u);
  const scale=1+(1-py/100)*.58;
  const narrow=points===PAINTINGS[4][2]?Math.min(1,.78+Math.max(0,py-41)*.009):1;
  return {x:mirror?100-px:px,y:py,scale,width:Math.max(14,py*.28+9)*narrow,face:(mirror?a-x:x-a)>0?'right':'left'};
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
