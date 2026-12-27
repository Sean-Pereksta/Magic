// One document per nine. Players append one shot at a time to their own log.
// Scores and deck purchases survive tee changes. The shot logs only cover the current hole.
export const course=[
  ['Laurel Bend',4,426],['Buttercup',4,354],['Twin Lanterns',4,451],
  ['The Bell',3,182],['Watchtower',5,549],['Floodgate',3,255],
  ['West Wind',5,564],['The Switchback',4,438],['Old North',5,581]
];
export const holes=new Map(course.map(([name,par,yd],i)=>[18+i,name+' · Par '+par+' · '+yd+' yd']));
export const courseIndex=(d,hole=d.hole)=>18+(d.course-18+hole)%9;
export const parFor=(d,hole=d.hole)=>course[courseIndex(d,hole)-18][1];
export const codePattern=/^[A-Z2-9]{8}$/;
export const ttl=120000,reviewMs=5000,shopMs=30000,price=25;
export const stock=[12,10,3,16,18,28];
export const nameOf=i=>i?'b':'a';
export const last=p=>p.shots.at(-1);
export const finished=p=>!!last(p)?.done;
export const spend=p=>price*p.cart.length;
export const earned=(strokes,par)=>20+5*Math.max(0,par+1-strokes);
export const score=p=>p.scores.reduce((sum,n)=>sum+n,0)+(finished(p)?0:last(p)?.total||0);
export const shopOpens=d=>d.shopAt.toMillis()+reviewMs;
export const deadline=d=>shopOpens(d)+shopMs;
export function makeCode(){
  const alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  return Array.from(crypto.getRandomValues(new Uint8Array(8)),b=>alphabet[b%32]).join('');
}
export function seat(d,uid){
  return d.host===uid?0:d.guest===uid?1:-1;
}
function golfer(){
  return {shots:[],scores:[],gold:75,deck:[],cart:[],ready:false};
}
export function openRoom(uid,name,first,stamp) {
  if(!holes.has(first))throw Error('Unknown tee');
  return {host:uid,hostName:name,guest:'',guestName:'',course:first,hole:0,
    seed:crypto.getRandomValues(new Uint32Array(1))[0],phase:'open',shopAt:null,
    a:golfer(),b:golfer(),pa:'',pb:'',quit:-1,created:stamp,listed:stamp};
}
export function joinRoom(d,uid,name,remove){
  if(!d||d.phase!=='open'||d.guest||d.host===uid||!d.a?.shots||d.listed.toMillis()<Date.now()-ttl)
    throw Error('That lobby has closed or is already full.');
  return {guest:uid,guestName:name,phase:'active',listed:remove};
}
export function mayShoot(d,i){
  if(d.phase!=='active'||(i!==0&&i!==1))return false;
  const mine=d[nameOf(i)],other=d[nameOf(1-i)];
  return !finished(mine)&&(mine.shots.length<=other.shots.length||finished(other));
}
// The opponent's shot stays off screen until you have made the matching shot.
export function visibleShots(d,i){
  const mine=d[nameOf(i)],shots=d[nameOf(1-i)].shots;
  return finished(mine)?shots:shots.slice(0,mine.shots.length);
}
export function nextShot(d,uid,hole,count,shot,stamp){
  const i=seat(d,uid),key=nameOf(i),p=d[key];
  if(d.hole!==hole||!mayShoot(d,i)||p.shots.length!==count)
    throw Error('Shot already confirmed. Reopen the match.');
  const next={...p,shots:p.shots.concat({...shot,seq:count+1})};
  if(shot.done){
    next.scores=p.scores.concat(shot.total);
    next.gold+=earned(shot.total,parFor(d));
  }
  const both=shot.done&&finished(d[nameOf(1-i)]);
  if(!both)return {[key]:next};
  return {[key]:next,phase:hole===8?'done':'shop',shopAt:stamp};
}
// Rules can check a finishing write against a newer rival score before the
// transaction detects its stale read. Re-read once to include the joint finish.
// nextShot still checks the player's original hole and shot count on every try.
export async function commitShot(transact,uid,hole,count,shot,stamp){
  let mayRace=false;
  const write=()=>transact(d=>{
    const patch=nextShot(d,uid,hole,count,shot,stamp);
    mayRace=shot.done&&!patch.phase;
    return patch;
  });
  try{return await write()}
  catch(e){
    if(!mayRace||e.code!=='permission-denied')throw e;
    return write();
  }
}
export function choose(d,uid,hole,id,now=Date.now()){
  const i=seat(d,uid),key=nameOf(i),p=d[key];
  if(i<0||d.phase!=='shop'||d.hole!==hole||p.ready||now<shopOpens(d)||now>=deadline(d))
    throw Error('Shop closed');
  if(id===null)return {[key]:{...p,ready:true}};
  if(!stock.includes(id))throw Error('Unknown card');
  const cart=p.cart.includes(id)?p.cart.filter(c=>c!==id):p.cart.concat(id);
  if(cart.length*price>p.gold)throw Error('Not enough gold');
  return {[key]:{...p,cart}};
}
export function advance(d,hole,now=Date.now()){
  if(d.phase!=='shop'||d.hole!==hole||!(d.a.ready&&d.b.ready||now>=deadline(d)))return null;
  function tee(p){
    return {...p,shots:[],ready:false,cart:[],deck:p.deck.concat(p.cart),gold:p.gold-spend(p)};
  }
  return {a:tee(d.a),b:tee(d.b),phase:'active',hole:hole+1,shopAt:null,pa:'',pb:''};
}
export function result(d,me){
  if(d.phase==='closed')return d.quit===me?'You conceded':'Opponent conceded';
  if(score(d.a)===score(d.b))return 'All square';
  return (score(d.a)<score(d.b)?0:1)===me?'You won the nine':'Opponent won';
}
