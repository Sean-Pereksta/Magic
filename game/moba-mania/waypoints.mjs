import { WORLD, lanePoint } from './data.mjs';

const crossings=WORLD.lanes.map(lane=>lanePoint(lane.id,.5).y);
const points=[{x:WORLD.river[0].x,y:0},...WORLD.river,{x:WORLD.river.at(-1).x,y:WORLD.height}];
export function riverX(z){
  let i=1;
  while(i<points.length-1 && points[i].y<z)i++;
  const a=points[i-1],b=points[i];
  return a.x+(b.x-a.x)*(z-a.y)/(b.y-a.y);
}
export function inCurrent(unit){
  if(Math.abs(unit.x-WORLD.width/2)>126)return false;
  if(crossings.some(y=>Math.abs(unit.y-y)<62))return false;
  return Math.abs(unit.x-riverX(unit.y))<WORLD.riverWidth/2;
}

// Each site has a counterpart at the same distance from the opposite kingdom.
// The simulation owns one shared recharge time per site, never per client.
const sites=[];
function pair(x,y,kind){
  const spec=kind==='grove'?{kind,r:33,cooldown:36,color:'#9bff89'}:{kind,r:30,cooldown:18,color:'#77edff'};
  sites.push({x,y,...spec},{x:WORLD.width-x,y:WORLD.height-y,...spec});
}
pair(1020,730,'grove');
pair(1010,1450,'grove');
pair(1380,1310,'wind');
pair(1410,874,'wind');
export const WAYPOINTS=Object.freeze(sites.map(Object.freeze));

export function activateSite(game,hero){
  if(!hero.alive||hero.kind!=='hero'||hero.status.stun||hero.recallIn)return;
  for(let i=0;i<WAYPOINTS.length;i++){
    const site=WAYPOINTS[i];
    if(Math.abs(hero.x-site.x)>site.r||Math.abs(hero.y-site.y)>site.r||
       (game.siteReadyAt?.[i]??0)>game.time||Math.hypot(hero.x-site.x,hero.y-site.y)>site.r)continue;
    if(site.kind==='grove'){
      if(hero.hp>=hero.maxHp||game.time-hero.lastDamageAt<3)return;
      game.heal(hero,hero.maxHp*.14);
      hero.mana=Math.min(hero.maxMana,hero.mana+hero.maxMana*.08);
    }else{
      if(!hero.moving)return;
      game.applyStatus(hero,'haste',2.5,{factor:.35,attack:0,color:site.color});
    }
    // Lazily created for compatibility with pre-expansion saved matches.
    game.siteReadyAt??=Array(WAYPOINTS.length).fill(0);
    game.siteReadyAt[i]=game.time+site.cooldown;
    game.effect('ring',site.x,site.y,site.r*1.5,site.color,.65,{team:hero.team});
    if(hero.isPlayer)game.float(hero,site.kind==='grove'?'Healing grove':'Wind gate  +35%',site.color);
    return;
  }
}
