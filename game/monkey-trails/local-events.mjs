// A visit can always be saved for later. A player's earned turns in each land
// are the difference between its visit receipts and its event receipts.
import {LANDS} from './lands.mjs';
import {journeyBook,itinerary} from './journeys.mjs';
import {earnSeeds,recordTrail} from './trail-ledger.mjs';

const scenes=[
  ['The healer needs matching herbs for the nursery.','The seed pods hum a tune in the canopy.','Light the guide lamps along the old vine bridge.'],
  ['Sunlight must reach every hour mark.','Only a balanced offering opens the stone lid.','The rainmaker taps an invitation on clay pots.'],
  ['Wake the crystals in the order they shimmer.','Tree roots have swallowed the glow of the miners’ lamps.','Match the fossils that share an echo.'],
  ['Each lantern is linked to the ones beside it.','An even cargo keeps the lotus afloat.','The fireflies blink a path out of the reeds.'],
  ['Light the ridge so the night patrol can find its way home.','Two blooms together ring like a bell.','Load just enough ballast to hold the flag.'],
  ['Each rod draws a spark from its neighbors.','Balance the basket under the cloud kite.','The wind plays the bells once. Play them back.'],
  ['The smith has marked a precise weight of fuel.','Find twin stones to cool both sides of the blade.','The kiln vents need to glow together.'],
  ['Repeat the calls of a monkey lost in the bamboo.','Only flowers that bloom in pairs are ready.','Each bell has a different weight. Balance the chimes.'],
  ['Join the constellations by finding matching pairs.','Light every star in the causeway.','Restore the weight of the missing star.'],
  ['The guards are waiting for the ancient drum salute.','Find the matching pieces of the old king’s mosaic.','Set all the rooftop lanterns aglow.'],
  ['The bell needs a counterweight made from beach glass.','Reunite the coral families before the tide turns.','The shells sing in a special order.'],
  ['The weaver recalls the pattern of an old rescue rope.','Balance the silk on both sides of the arch.','Each switch opens the neighboring shutters.'],
  ['Wake the water channels in the canyon wall.','Pair the two halves of each carved seal.','Add just enough salt to float the little crystal boat.']
];
const extraScenes=[
 ['Bring water to the high nursery through the old brass channels.','A pair of bowls is missing from the gate mosaic.','Match the weight on the sundial’s brass arm.'],
 ['Restore cool drinking water to the caravan stop.','Return the wagons to Daro’s old sign.','Match the wax seals on the delayed deliveries.'],
 ['Lead a trickle of spring water into the prism beds.','Reassemble a picture of the old recording hall.','Balance the great listening horn.'],
 ['Run fresh water through the floating baths.','Restore Sella’s view of the river crossing.','Each glass firefly needs its twin on the other bank.'],
 ['Divert the hot spring through the shelter.','Put the refuge back into the old winter picture.','Answer the lamp runners in the same order.'],
 ['Send cooling water along the copper coils.','Restore the builders’ picture of the great bell.','Connect each storm wire to its matching terminal.'],
 ['Connect the furnace pump to the cistern.','A broken tile marks the first day of the forge.','Follow the rhythm of Toru’s hammer.'],
 ['The grove needs a channel from the moonwell.','Put the blue orchard back together.','Light the windows for the night shift.'],
 ['Flush the dust from the sky mirrors.','Restore the view of the capital.','Repeat the sequence from the workers on the terrace.'],
 ['Feed the fountain in the public square.','Fit the pieces of the old palace mosaic together.','Set the brass weights to open the speaking tube.'],
 ['Wash the gravel from the great reef bell.','Mend the tide chart painted above the dock.','Light the harbor markers to guide a late ferry.'],
 ['Bring a steady stream to the water wheel.','Restore a view of the two mountain colonies.','Match each west cable to its partner in the east.'],
 ['Bring a stream through the salt canyon.','Rebuild a picture of the buried gate.','Answer the song beneath the salt.']
];
const patterns=['mel','lwe','elm','lwe','lmw','lwe','wml','emw','mlw','eml','wme','ewl','lmw'];
export const gameNames={m:'Matching pairs',e:'Echo trail',l:'Lantern row',w:'Perfect balance',r:'Waterworks',p:'Mural repair'};
const indexFor=id=>LANDS.findIndex(x=>x.id===id);

export function localEvents(s){
  return journeyBook(s).map(row=>{
    const bank=s.meta.journeys?.[row.id]||{},n=bank.played;
    const played=Math.min(row.claimed,Number.isSafeInteger(n)&&n>0?n:0);
    const route=itinerary(row.index,played),task=route.stamp,primary=patterns[row.index];
    const types=primary+'rp'+[...'melw'].find(k=>!primary.includes(k));
    const kind=types[task],story=(route.gate?extraScenes:scenes)[row.index][route.task];
    return {id:row.id,index:row.index,region:row.region,place:row.gates[route.gate],gate:route.gate,played,task,
      title:row.tasks[task],story,kind,game:gameNames[kind],
      waiting:row.claimed-played,material:row.material,won:(Number(bank.festivals)||0)&63};
  });
}
function randomSequence(index,round){
  let seed=((index+1)*6673+(round+1)*1871)>>>0;
  return n=>{seed=(Math.imul(1664525,seed)+1013904223)>>>0;return Math.floor(n*seed/4294967296);};
}
function shuffle(values,pick){
  for(let i=values.length-1;i>0;i--){const j=pick(i+1);[values[i],values[j]]=[values[j],values[i]];}
  return values;
}
function light(lights,i){return lights.map((v,j)=>Math.abs(i-j)<2?!v:v);}

// Every layout is a chain that visits all nine tiles from the west
// inlet to the east outlet. Bits are north, east, south, west.
const canals=[
 [0,1,2,5,4,3,6,7,8],[0,3,6,7,4,1,2,5,8],
 [0,1,4,3,6,7,8,5,2],[0,3,6,7,8,5,4,1,2]
];
const port=d=>d===-3?1:d===1?2:d===3?4:8;
const rotate=v=>(v*2&15)|(v>>3);
function waterworks(pick){
  const mirror=pick(2),path=canals[pick(canals.length)].map(i=>mirror?(2-Math.floor(i/3))*3+i%3:i);
  const target=Array(9);
  path.forEach((cell,i)=>{
    const entry=i?port(path[i-1]-cell):8;
    const exit=i<8?port(path[i+1]-cell):2;
    target[cell]=entry|exit;
  });
  const pipes=target.map(v=>{for(let n=pick(4);n>0;n--)v=rotate(v);return v;});
  if(pipes.every((v,i)=>v===target[i]))pipes[path[0]]=rotate(pipes[path[0]]);
  return {target,pipes,inlet:path[0],outlet:path[8]};
}
export function flow(p){
  const wet=[];
  let i=p.inlet,input=8;
  while(i>=0&&i<9&&!wet.includes(i)&&p.pipes[i]&input){
    wet.push(i);
    const output=p.pipes[i]^input;
    if((output===8&&i%3===0)||(output===2&&i%3===2))break;
    i+=({1:-3,2:1,4:3,8:-1})[output];
    input=({1:4,2:8,4:1,8:2})[output];
  }
  return wet;
}
export function waterHint(p){
  return p.pipes.findIndex((tile,i)=>tile!==p.target[i]);
}
export function muralHint(p){
  const i=p.tiles.findIndex((tile,j)=>j!==tile);
  if(i<0)return [];
  return [i,p.tiles.indexOf(i)];
}

export function startEvent(s,id){
  const index=indexFor(id),row=localEvents(s)[index];
  if(!row?.waiting)throw Error('Complete a visit here to open the event.');
  if(!['camp','trail'].includes(s.run.phase))throw Error('Finish the encounter before playing.');
  const pick=randomSequence(index,row.played),extra=row.played>=3?1:0;
  const symbols=shuffle(Array.from({length:13},(_,i)=>i),pick).slice(0,4);
  const puzzle={...row,symbols,steps:[],done:false,message:'',assisted:false};
  if(row.kind==='r'){
    Object.assign(puzzle,waterworks(pick));
  }else if(row.kind==='p'){
    puzzle.tiles=shuffle([0,1,2,3,4,5],pick);
    if(!muralHint(puzzle).length)puzzle.tiles.push(puzzle.tiles.shift());
    puzzle.selected=null;
  }else if(row.kind==='m'){
    const pairs=symbols.slice(0,3+extra);
    puzzle.cards=shuffle([...pairs,...pairs],pick);puzzle.found=[];puzzle.open=[];
  }else if(row.kind==='e'){
    puzzle.notes=Array.from({length:4+extra},()=>pick(4));puzzle.progress=0;
  }else if(row.kind==='l'){
    const size=4+extra,picks=shuffle(Array.from({length:size},(_,i)=>i),pick).slice(0,2+extra);
    puzzle.lights=picks.reduce(light,Array(size).fill(true));
    if(puzzle.lights.every(Boolean))puzzle.lights=light(puzzle.lights,1);
  }else{
    puzzle.weights=[1,2+pick(2),4+pick(2),6+pick(3)];
    puzzle.total=puzzle.weights[3]+puzzle.weights[1]+pick(5)+extra*2;
    puzzle.added=0;
  }
  return puzzle;
}
// Find a short solution to the current lights, including after a player's
// wrong turns. On a four- or five-lantern board this costs at most 32 tries.
export function lampHint(lights){
  let best=[];
  for(let mask=1;mask<2**lights.length;mask++){
    const moves=lights.flatMap((_,i)=>mask&(1<<i)?[i]:[]);
    if((!best.length||moves.length<best.length)&&moves.reduce(light,lights).every(Boolean))best=moves;
  }
  return best[0];
}
export function playEvent(p,i){
  if(p.done||!Number.isInteger(i)||i<0||i>=(p.pipes||p.tiles||p.cards||p.lights||p.symbols).length)return p;
  if(p.steps.length>=500)throw Error('Start the puzzle again to keep playing.');
  p.assisted=false;p.message='';
  if(p.kind==='r'){
    p.pipes[i]=rotate(p.pipes[i]);
    const wet=flow(p);
    p.done=wet.length===9&&wet.at(-1)===p.outlet&&!!(p.pipes[p.outlet]&2);
  }else if(p.kind==='p'){
    const j=p.selected;
    if(j===null)p.selected=i;
    else{
      [p.tiles[i],p.tiles[j]]=[p.tiles[j],p.tiles[i]];
      p.selected=null;
      p.done=p.tiles.every((v,k)=>v===k);
    }
  }else if(p.kind==='m'){
    if(p.open.length===2)p.open=[];
    if(p.open.includes(i)||p.found.includes(i))return p;
    p.open.push(i);
    if(p.open.length===2){
      const [x,y]=p.open;
      if(p.cards[x]===p.cards[y]){
        p.found.push(...p.open);p.open=[];p.message='A match!';
      }else p.message='Try another pair.';
    }
    p.done=p.found.length===p.cards.length;
  }else if(p.kind==='e'){
    if(i===p.notes[p.progress]){p.progress++;p.message='Good note!';}
    else {p.progress=0;p.message='Start with the first symbol again.';}
    p.done=p.progress===p.notes.length;
  }else if(p.kind==='l'){
    p.lights=light(p.lights,i);p.done=p.lights.every(Boolean);
  }else{
    if(p.added+p.weights[i]>p.total){p.message='A little too much. Try a lighter piece.';return p;}
    p.added+=p.weights[i];p.done=p.added===p.total;
  }
  p.steps.push(i);
  return p;
}

export function finishEvent(s,p){
  const real=startEvent(s,p.id);
  if(p.played!==real.played||!Array.isArray(p.steps)||p.steps.length>500)throw Error('That event has already ended.');
  for(const step of p.steps)playEvent(real,step);
  if(!real.done)throw Error('Finish the puzzle to earn a prize.');
  const record=s.meta.journeys[real.id],stamp=1<<real.task;
  const first=!(real.won&stamp),seeds=first?3:1;
  record.played=real.played+1;
  record.festivals=real.won|stamp;
  record.stock=(Number.isSafeInteger(record.stock)?record.stock:0)+1;
  earnSeeds(s,seeds);recordTrail(s,'events');
  return {first,id:real.id,title:real.title,material:real.material,index:real.index,kind:real.kind,place:real.place,seeds,more:real.waiting>1};
}
