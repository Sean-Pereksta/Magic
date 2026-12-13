// Only serializable, campaign-owned values cross dawn. Scene objects and
// in-flight trips belong to one attempt. Thread uses the old journal balance.
export const ITEMS = {
  thread:"Thread", needle:"Needle", clip:"Paper clip", wool:"Wool", fabric:"Fabric", hook:"Hook", wire:"Wire",
  metal:"Scrap metal", cardboard:"Cardboard", wood:"Wood", key:"Brass key", blueprint:"Plans", wax:"Wax",
  silk:"Spider silk", acorn:"Acorn", herb:"Herbs", leaf:"Leaves", twig:"Twigs", fiber:"Plant fiber",
  feather:"Feather", seed:"Seeds", resin:"Resin", mushroom:"Mushrooms", dew:"Dew",
};
export const STAGES = ["Hidden Corner","Cozy Burrow","Family Nest","Mouse Hamlet","Underground Village","Hidden Kingdom"];
// Count the three founding helpers separately from the player.
export const LIMITS = [3,6,10,16,24,42];
export const EXPANSION = [
  {thread:2,fabric:1},{twig:3,leaf:2,wool:1},{wood:2,resin:1,feather:1},
  {metal:2,blueprint:1,resin:2,acorn:4},{silk:3,key:1,feather:3,wood:5,seed:4}
];
export const PACKS = [
  ["Cloth pouch",{thread:2,fabric:1}],["Woven satchel",{fiber:3,thread:3,needle:1}],
  ["Reinforced satchel",{wool:2,wire:2,resin:1}],["Expedition pack",{silk:2,feather:2,hook:1,metal:1}]
];
export const ROOMS = {
  nursery:["Nursery",{wool:1,thread:2},"Raise a pup with food and bedding."],
  hall:["Expedition hall",{twig:2,thread:2,cardboard:1},"Send groups of up to four mice."],
  sawmill:["Carpenter’s shop",{twig:3,needle:1,wire:1},"Shape twigs into boards and salvage wire."],
  clinic:["Infirmary",{herb:2,fabric:2},"Heal injured workers at dawn."],
  garden:["Seed garden",{seed:3,leaf:2,twig:2},"Harvest two meals before dawn."],
  cistern:["Water reservoir",{dew:2,wax:1,metal:1},"Double the yield of your garden."],
  maps:["Map room",{blueprint:1,clip:1},"Reveal supplies in unexplored rooms."],
  depot:["Supply depot",{wood:2,key:1,cardboard:2},"Bring home one extra item per expedition."],
  oak:["Oak outpost",{resin:2,twig:5,acorn:3,feather:1},"Deposit supplies at the old oak and protect garden trips."],
};
export const SNIP_COST = {clip:1,metal:1,wire:1};
export function craftSnips(k,c) {
  if(k.snips || !pay(k,c,SNIP_COST)) return false;
  k.snips=true;
  return true;
}
export const RECIPES = [
  ["Twist cord",{fiber:2},{thread:3}],["Weave cloth",{thread:2,needle:1},{fabric:1}],
  ["Cut boards",{twig:3},{wood:2},"sawmill"],["Strip wire",{metal:1},{wire:3},"sawmill"],
  ["Bend hooks",{clip:1},{hook:2}],["Press insulation",{feather:1,leaf:2},{wool:2}],
  ["Pack trail meals",{acorn:1,mushroom:1},{food:4}],["Dry seeds",{acorn:1},{seed:2}],
];
const valid = n => Number.isSafeInteger(n) && n>=0 && n<=1e6;
const list = a => Array.isArray(a) ? [...new Set(a.filter(x=>typeof x==="string" && x.length<80))] : [];
export function restoreKingdom(v, population=3) {
  const level = Math.max(LIMITS.findIndex(n=>n>=population)+1,valid(v?.level)?Math.min(6,v.level):1,1);
  const stock = Object.fromEntries(Object.entries(v?.stock??{}).filter(([k,n])=>Object.hasOwn(ITEMS,k)&&valid(n)));
  const mice = {};
  for(const [id,m] of Object.entries(v?.mice??{})){
    if(!m || id==="__proto__") continue;
    mice[id]={xp:valid(m.xp)?m.xp:0,born:valid(m.born)?m.born:0,injured:valid(m.injured)?m.injured:0};
  }
  return {version:1,level,stock,mice,snips:v?.snips===true,bag:{},capacity:[2,4,6,8,10].includes(v?.capacity)?v.capacity:2,
    built:list(v?.built),seen:list(v?.seen),visited:list(v?.visited),rooms:list(v?.rooms).filter(id=>Object.hasOwn(ROOMS,id)),
    pinned:Object.hasOwn(ITEMS,v?.pinned)?v.pinned:null};
}
export function profile(k,id,born=0){
  return k.mice[id] ??= {xp:0,born,injured:0};
}
export function gain(k,c,item,count){
  if(!Object.hasOwn(ITEMS,item)||!valid(count)||!count) return false;
  if(item==="thread") c.thread+=count;
  else k.stock[item]=(k.stock[item]??0)+count;
  if(!k.seen.includes(item)) k.seen.push(item);
  return true;
}
export const slots = k => Object.keys(k.bag).reduce((n,id)=>n+(['wood','metal'].includes(id)?2:1),0);
export function pack(k,item,count){
  if(!Object.hasOwn(ITEMS,item)||!valid(count)||!count) return false;
  if(!k.bag[item] && slots(k)+(['wood','metal'].includes(item)?2:1)>k.capacity) return false;
  k.bag[item]=(k.bag[item]??0)+count;
  if(!k.seen.includes(item)) k.seen.push(item);
  return true;
}
export function deposit(k,c){
  for(const [id,n] of Object.entries(k.bag)) gain(k,c,id,n);
  k.bag={};
}
export const available=(k,c,id)=>id==="thread"?c.thread:k.stock[id]??0;
export function affordable(k,c,cost){
  return Object.entries(cost).every(([id,n])=>Object.hasOwn(ITEMS,id)&&valid(n)&&available(k,c,id)>=n);
}
export function pay(k,c,cost){
  if(!affordable(k,c,cost)) return false;
  for(const [id,n] of Object.entries(cost)){
    if(["needle","blueprint","key"].includes(id)) continue;
    if(id==="thread") c.thread-=n;
    else k.stock[id]-=n;
  }
  return true;
}
export function workerLimit(k){return LIMITS[k.level-1]}
export function raisePup(e) {
  const k=e.kingdom,s=e.snapshot;
  if(s.phase!=="summary" || !k.rooms.includes("nursery") || s.stockpile<3 ||
     e.colony.filter(m=>m.alive).length>=workerLimit(k) || !pay(k,e.__giantCampaign,{fabric:1,acorn:1})) return false;
  const m=e.createNewMouse();
  e.colony.push(m);
  profile(k,m.id,s.night);
  s.stockpile-=3;
  s.summary.newMice.push(m.name);
  s.population++;
  s.winterGoal=s.population*8;
  return true;
}
export function yieldAtDawn(e){
  const k=e.kingdom, roles=e.__giantCampaign.roles;
  const staff=e.colony.filter(m=>m.alive).map(m=>roles[m.id]);
  if(k.rooms.includes("garden")) e.snapshot.deliveredTonight+=(k.rooms.includes("cistern")?4:2)+Math.min(3,staff.filter(r=>r==="gardener").length);
  for(const m of e.colony){
    const stats=profile(k,m.id);
    if(stats.injured) stats.injured=Math.max(0,stats.injured-(k.rooms.includes("clinic")||staff.includes("caretaker")?2:1));
  }
}
