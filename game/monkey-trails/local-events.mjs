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
const patterns=['mel','lwe','elm','lwe','lmw','lwe','wml','emw','mlw','eml','wme','ewl','lmw'];
export const gameNames={m:'Matching pairs',e:'Echo trail',l:'Lantern row',w:'Perfect balance'};
const indexFor=id=>LANDS.findIndex(x=>x.id===id);

export function localEvents(s){
  return journeyBook(s).map(row=>{
    const bank=s.meta.journeys?.[row.id]||{},n=bank.played;
    const played=Math.min(row.claimed,Number.isSafeInteger(n)&&n>0?n:0);
    const task=itinerary(row.index,played).task,kind=patterns[row.index][task];
    return {id:row.id,index:row.index,region:row.region,place:row.goal,played,task,
      title:row.tasks[task],story:scenes[row.index][task],kind,game:gameNames[kind],
      waiting:row.claimed-played,material:row.material,won:(Number(bank.festivals)||0)&7};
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

export function startEvent(s,id){
  const index=indexFor(id),row=localEvents(s)[index];
  if(!row?.waiting)throw Error('Complete a visit here to open the event.');
  if(!['camp','trail'].includes(s.run.phase))throw Error('Finish the encounter before playing.');
  const pick=randomSequence(index,row.played),extra=row.played>=3?1:0;
  const symbols=shuffle(Array.from({length:13},(_,i)=>i),pick).slice(0,4);
  const puzzle={...row,symbols,steps:[],done:false,message:'',assisted:false};
  if(row.kind==='m'){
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
  if(p.done||!Number.isInteger(i)||i<0||i>=(p.cards||p.lights||p.symbols).length)return p;
  if(p.steps.length>=500)throw Error('Start the puzzle again to keep playing.');
  p.assisted=false;p.message='';
  if(p.kind==='m'){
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
  return {first,id:real.id,title:real.title,material:real.material,index:real.index,seeds,more:real.waiting>1};
}
