/** Grubnak and his band. Orders and morale live on the hero so bot takeover,
 * replays and local saves all use exactly the same state machine. */
const colors=['#d2e37a','#f5c35c','#ffa478','#ff6659'];
const ability=(slot,id,name,description,mana,cooldown,range,radius,extra={})=>({
  id,icon:id,name,description,theme:'copper',color:colors[slot],unlock:[1,2,4,6][slot],mana,cooldown,
  range,radius,type:range?'ground':'self',...extra
});
const pick=(id,name,description,bonuses,slot=0)=>({
  id:'grubnak-'+id,name,description,bonuses,color:colors[slot],
  icon:['call-horde','warlord-command','kings-landing','great-horde'][slot]
});
const tier=(level,...choices)=>({level,choices});
const evolved=(level,slot,name,effect,description,bonuses)=>({
  ...pick('evolved-'+level,name,description,bonuses,slot),evolution:{slot,effect,centered:true}
});
export const GRUBNAK={
  id:'grubnak',name:'Grubnak',title:'King of the Scrap Horde',color:'#bade64',aiRole:'jungler',
  description:'Build a warband, send it to a flank and leap in alongside it. Keep your goblins away from enemy area attacks.',
  hp:880,mana:325,speed:176,range:64,damage:42,attackRate:.95,
  passive:{name:'Strength in Numbers',icon:'great-horde',description:'Each permanent goblin adds 1.5% basic damage and 1% damage reduction. Your basic attacks direct followers. At 100 morale, gain 18% speed, 25% attack speed and half slows for 5s. Morale fades outside combat.'},
  abilities:[
    ability(0,'call-horde','Call the Horde','Recruit two permanent goblins, or heal the army for 25% at capacity. Base limit rises from 3 to 10 at levels 4, 6, 10, 15 and 18. Death disbands the horde.',32,8,0,90),
    ability(1,'warlord-command',"Warlord’s Command",'Tap to regroup, double tap to charge forward. Aim at an enemy to focus, an ally to protect or ground to defend. Stay within 620 of the banner.',0,2,480,42),
    ability(2,'kings-landing',"King’s Landing",'Leap into a 95 damage slam after a short warning, knocking foes up for 0.6s and slowing the area for 2s. Goblins rush in. Hit two heroes for 30 extra morale.',46,11,270,118,{mobility:true}),
    ability(3,'great-horde','The Great Horde','Rally eight temporary goblins and a Brute for 12s. Shield your army for 5s, trigger frenzy and cut command cooldown to 0.7s.',85,40,0,145)
  ],
  talents:[
    tier(3,pick('crowd','Room for One More','Raise your goblin limit by one.',{goblinCap:1}),
      pick('tough','Thick Skins','New goblins gain 25% health.',{goblinHealth:.25},1),
      pick('might','Big Boss','Your basic attacks deal 16% more damage.',{basicDamage:.16},2)),
    tier(5,pick('muster','Fast Muster','Reduce Call the Horde’s base cooldown by 2s.',{goblinMuster:2}),
      pick('wall','Shield Wall','Recruit up to two shield bearers on your next calls. They guard the front rank.',{goblinShields:2},1),
      pick('feast','War Feast','Heal for 2% maximum health when your goblins hit your marked prey. 2s recharge.',{goblinFeast:.02},2)),
    tier(8,pick('sling','Stone Slingers','Recruit up to three ranged Slingers.',{goblinSlingers:3}),
      pick('formation','Hold the Line','While defending or protecting, goblins take 25% less damage.',{goblinWall:.25},1),
      pick('crater','Crater Maker','King’s Landing deals 30% more damage in a 20% wider radius.',{goblinCrater:.3},2)),
    tier(10,pick('trio','Three at a Time','Recruit one additional goblin per call.',{goblinExtra:1}),
      pick('shaman','Bone Shaman','Recruit a Shaman who restores 12% health to nearby goblins every 4s.',{goblinShaman:1},1),
      pick('fury','Thick of It','Take 20% less damage during frenzy.',{goblinFury:.2},2)),
    tier(12,pick('drum','Battle Drummer','Recruit a Drummer to double morale gained from goblin attacks.',{goblinDrum:1}),
      pick('plate','Iron Horde','Equip new recruits with iron armor for 20% damage reduction.',{goblinArmor:.2},1),
      pick('morale','War Cry','Gain 40% more morale from attacks.',{goblinMorale:.4},2),
      evolved(12,0,'Tunnel Network','rush','Call the Horde deploys at a nearby banner and hastens allies near you for 2s.',{goblinTunnel:1})),
    tier(15,pick('legion','Legion','Raise your goblin limit by two.',{goblinCap:2}),
      pick('brute','Brute Squad','Recruit a permanent Brute with a heavy melee attack.',{goblinBrute:1},1),
      pick('combo','Royal Combo','Every third basic attack deals 65% bonus damage.',{goblinCombo:.65},2),
      evolved(15,1,'Stampede','guard','Commands guard nearby allies for 2s. A charging goblin stuns the first enemy for 0.6s, once per 6s.',{goblinStampede:1})),
    tier(18,pick('endless','Endless Horde','Recruit a free goblin every 4s while below your limit.',{goblinEndless:1}),
      pick('guard','Royal Guard','Recruit a second permanent Brute and up to two more Shield Goblins.',{goblinBrute:1,goblinShields:2},1),
      pick('emperor','Goblin Emperor','Double the combat bonuses from living permanent goblins.',{goblinEmperor:1},2),
      evolved(18,3,'Rise of the Kingdom','ward','The Great Horde wards nearby allies and establishes a camp that replaces two fallen reserves every 3s while nearby.',{goblinCamp:1}))
  ]
};

const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const army=(game,h)=>game.units.filter(u=>u.alive&&u.ownerId===h.id&&u.subtype==='goblin');
const owns=(game,u)=>game.units.find(h=>h.id===u.ownerId);
const structure=u=>u.kind==='tower'||u.kind==='core';
const fighting=(game,h,t)=>t?.alive&&t.team!==h.team&&distance(h,t)<=620&&!game.isProtected(t)&&game.canSee(h.team,t);
export const limit=(game,h)=>(h.level>=18?10:h.level>=15?8:h.level>=10?6:h.level>=6?5:h.level>=4?4:3)+game.bonus(h,'goblinCap');
export function initHorde(h){
  h.horde={count:0,cap:3,morale:0,order:'follow',x:h.x,y:h.y,targetId:null,markId:null,markUntil:0,
    doubleUntil:0,frenzyUntil:0,ultimateUntil:0,lastCombat:0,healAt:0,armyHitAt:0,combo:0,
    chargeUntil:0,impactAt:0,camp:null,endlessAt:0,drummer:false};
}

export function tuneHordeSkill(game,h,a){
  if(a.id==='call-horde')a.cooldown-=game.bonus(h,'goblinMuster');
  if(a.id==='kings-landing'&&game.bonus(h,'goblinCrater'))a.radius*=1.2;
  if(a.id==='warlord-command'&&h.horde?.ultimateUntil>game.time)a.cooldown=.7;
  return a;
}

const recruits={
  scrapper:[99,11,31,1.1,9],shield:[184,8,34,1.25,11],slinger:[78,9,174,1.35,9],
  drummer:[106,6,38,1.4,10],shaman:[85,6,126,1.6,10],brute:[245,23,51,1.5,15]
};
const ranks=[['brute','goblinBrute'],['shaman','goblinShaman'],['drummer','goblinDrum'],['shield','goblinShields'],['slinger','goblinSlingers']];
function deploy(game,h,at,count,temporary=false){
  const s=h.horde,group=army(game,h).filter(u=>u.temporary===temporary);
  const b=key=>game.bonus(h,key),limit=temporary?9:s.cap;
  const scale=(1+.055*(h.level-1))*(1+b('summonPower'));
  const occupied=new Set(group.map(u=>u.rank));
  for(let index=0;index<count&&group.length<limit;index++){
    let rank=0;while(occupied.has(rank))rank++;occupied.add(rank);
    const role=temporary?(rank===0?'brute':rank%3===0?'slinger':'scrapper')
      :ranks.find(([name,key])=>group.filter(g=>g.goblinRole===name).length<b(key))?.[0]||'scrapper';
    const [health,attack,range,period,r]=recruits[role];
    const angle=rank*2.4+(temporary?1:0),radius=(temporary?72:37)+rank*2;
    const point=game.safePoint({x:at.x+radius*Math.cos(angle),y:at.y+radius*Math.sin(angle)},r);
    const u=game.addUnit('summon',h.team,point.x,point.y,{
      ownerId:h.id,subtype:'goblin',goblinRole:role,armored:!!b('goblinArmor'),rank,temporary,
      hp:health*scale*(1+b('goblinHealth')),damage:attack*scale*(temporary?.7:1),
      attackRate:period/(1+b('summonHaste')),range,r,level:h.level,lane:h.lane,speed:218,
      lifetime:temporary?Math.max(0,s.ultimateUntil-game.time):0,healAt:game.time+2,
      visualSpawn:{at:game.time,duration:.4,kind:'summon',subtype:'goblin'}
    });
    group.push(u);
    if(!temporary)s.count++;
    if(role==='drummer')s.drummer=true;
    game.expansionSummonCreated(h,u,index);
    if(s.frenzyUntil>game.time)frenzy(game,u,s.frenzyUntil-game.time);
    game.presentation('summon-arrive',u,.65,{subtype:u.subtype,ownerId:h.id,theme:'copper',r:r+18});
  }
}

function dismiss(game,u){
  game.presentation('summon-depart',u,.46,{subtype:'goblin',ownerId:u.ownerId});
  u.alive=false;u.hp=0;u.deathTime=.32;
}
export function hordeDeath(game,u){
  if(u.horde){
    for(const member of army(game,u))dismiss(game,member);
    const cap=u.horde.cap;
    initHorde(u);u.horde.cap=cap;u.frenzyUntil=0;
  }else if(u.subtype==='goblin'&&!u.temporary){
    const s=owns(game,u)?.horde;
    if(s){s.count=Math.max(0,s.count-1);if(u.goblinRole==='drummer')s.drummer=false;}
  }
}
function frenzy(game,u,duration){
  u.frenzyUntil=game.time+duration;
  game.applyStatus(u,'haste',duration,{factor:.18,attack:.25,sourceId:u.ownerId||u.id});
}
function cheer(game,h,n){
  const s=h.horde;
  s.lastCombat=game.time;
  if(n<100&&s.frenzyUntil>game.time)return;
  s.morale=Math.min(100,s.morale+n*(1+game.bonus(h,'goblinMorale')));
  if(s.morale>=100){
    s.frenzyUntil=game.time+5;
    for(const member of [h,...army(game,h)])frenzy(game,member,5);
    game.effect('ring',h.x,h.y,140,'#ffd974',.8,{team:h.team,theme:'copper',ownerId:h.id});
  }
}
export function hordeHit(game,h,source,target){
  if(!h.alive)return;
  const s=h.horde;
  if(source===h){
    s.markId=target.id;s.markUntil=game.time+3;s.combo=(s.combo+1)%3;
    cheer(game,h,target.kind==='hero'?16:9);
  }else if(source.subtype==='goblin'){
    if(s.armyHitAt<=game.time){
      s.armyHitAt=game.time+.45;
      cheer(game,h,s.drummer?10:5);
    }
    if(s.healAt<=game.time&&s.markId===target.id&&s.markUntil>game.time&&game.bonus(h,'goblinFeast')){
      game.heal(h,h.maxHp*.02,h);s.healAt=game.time+2;
    }
    if(s.chargeUntil>game.time&&s.impactAt<=game.time&&!structure(target)&&game.bonus(h,'goblinStampede')){
      game.applyStatus(target,'stun',.6,{sourceId:h.id});s.impactAt=game.time+6;
      game.effect('quake',target.x,target.y,48,'#ffd974',.36,{team:h.team});
    }
  }
}
export function hordeAttack(game,h){
  const s=h.horde;
  return 1+s.count*.015*(1+game.bonus(h,'goblinEmperor'))+(s.combo===2?game.bonus(h,'goblinCombo'):0);
}
export function hordeDefense(game,u){
  if(u.horde){
    const s=u.horde;
    return (1-s.count*.01*(1+game.bonus(u,'goblinEmperor')))*(s.frenzyUntil>game.time?1-game.bonus(u,'goblinFury'):1);
  }
  const h=owns(game,u);
  return (u.armored?.8:1)*(h&&['defend','protect'].includes(h.horde.order)?1-game.bonus(h,'goblinWall'):1);
}

function setOrder(game,h,order,point=h,targetId=null){
  const s=h.horde;
  Object.assign(s,{order,x:point.x,y:point.y,targetId,chargeUntil:order==='charge'?game.time+2.3:0});
  if(order==='follow')s.markId=null;
  if(order!=='follow')s.doubleUntil=0;
  for(const u of army(game,h)){
    u.targetId=null;u.navPath=null;u.scanAt=0;
    if(order==='charge')game.applyStatus(u,'haste',2.3,{factor:.45,sourceId:h.id});
  }
}
export function isCharge(game,h,slot,aim){
  return slot===1&&h?.horde?.doubleUntil>game.time&&aim&&distance(h,aim)<=24;
}
function command(game,h,at,charge){
  const s=h.horde;
  s.doubleUntil=0;
  if(charge){
    const end=game.safePoint({x:h.x+Math.cos(h.angle)*360,y:h.y+Math.sin(h.angle)*360});
    setOrder(game,h,'charge',end);
  }else if(distance(h,at)<=24){
    setOrder(game,h,'follow');s.doubleUntil=game.time+.45;
  }else{
    let best=null,bestDist=Infinity;
    for(const t of game.nearby(at.x,at.y,90)){
      if(t===h||!t.alive||distance(at,t)>t.r+24)continue;
      if(t.team===h.team?t.kind!=='hero':!fighting(game,h,t))continue;
      const d=distance(at,t);
      if(d<bestDist){best=t;bestDist=d;}
    }
    if(best)setOrder(game,h,best.team===h.team?'protect':'attack',best,best.id);
    else setOrder(game,h,'defend',game.safePoint(at,10));
  }
  game.effect('ring',s.x,s.y,52,'#f5c35c',.6,{team:h.team,ownerId:h.id,theme:'copper'});
}
export function castHorde(game,h,a,{at,power,charge,scheduleImpact}){
  const s=h.horde;
  switch(a.id){
    case 'call-horde': {
      s.cap=limit(game,h);
      if(s.count>=s.cap){
        for(const u of army(game,h))game.heal(u,u.maxHp*.25,h,true);
        game.effect('heal',h.x,h.y,112,a.color,.55,{team:h.team});
      }else{
        const tunneled=game.bonus(h,'goblinTunnel')&&s.order!=='follow'&&distance(s,h)<=620;
        deploy(game,h,tunneled?s:h,2+game.bonus(h,'goblinExtra'));
      }
      break;
    }
    case 'warlord-command':command(game,h,at,charge);break;
    case 'kings-landing': {
      const end=game.safePoint(at,h.r);
      game.effect('slash',h.x,h.y,42,a.color,.38,{x2:end.x,y2:end.y,angle:h.angle});
      h.x=end.x;h.y=end.y;h.path=h.navPath=null;
      setOrder(game,h,'charge',end);
      scheduleImpact(game,h,{kind:a.id,...end,r:a.radius,delay:.32,color:a.color,damage:95*power*(1+game.bonus(h,'goblinCrater')),stun:.6,slow:.3,slowDuration:.55});
      break;
    }
    case 'great-horde': {
      for(const u of army(game,h))if(u.temporary)dismiss(game,u);
      s.ultimateUntil=game.time+12;h.cooldowns[1]=0;
      deploy(game,h,h,9,true);
      for(const u of army(game,h))game.shield(u,42*power,5,h);
      if(game.bonus(h,'goblinCamp'))s.camp={x:h.x,y:h.y,nextAt:game.time+3};
      cheer(game,h,100);
      game.effect('quake',h.x,h.y,a.radius,a.color,1,{team:h.team,ownerId:h.id});
      break;
    }
  }
}
export function resolveLanding(game,h,impact){
  if(impact.kind!=='kings-landing'||!h.horde)return false;
  let heroes=0;
  for(const t of game.nearby(impact.x,impact.y,impact.r+55)){
    if(!t.alive||t.team===h.team||structure(t)||distance(t,impact)>impact.r+t.r)continue;
    if(t.kind==='hero')heroes++;
    game.damage(t,impact.damage,h,'physical',false,{heavy:true,abilityId:impact.kind});
    game.applyStatus(t,'stun',impact.stun,{sourceId:h.id});
    if(t.alive)t.knockedUntil=game.time+(t.status.stun?.remaining||0);
  }
  if(heroes>=2)cheer(game,h,30);
  game.effect('quake',impact.x,impact.y,impact.r,impact.color,.7,{team:h.team,theme:'stone',abilityId:impact.kind});
  game.zones.push({type:'field',x:impact.x,y:impact.y,r:impact.r,life:2,maxLife:2,tickIn:0,team:h.team,ownerId:h.id,
    shield:0,applied:new Set(),slow:impact.slow,slowDuration:impact.slowDuration,itemScaled:true,theme:'stone',color:impact.color});
  return true;
}

export function tickHorde(game,h,dt){
  const s=h.horde;
  if(s.frenzyUntil&&game.time>=s.frenzyUntil){s.morale=0;s.frenzyUntil=0;}
  if(s.morale>0&&!s.frenzyUntil&&game.time-s.lastCombat>4)s.morale=Math.max(0,s.morale-dt*6);
  if(s.targetId){
    const t=game.units.find(u=>u.id===s.targetId);
    if(!t?.alive||distance(h,t)>620||(t.team!==h.team&&!fighting(game,h,t)))setOrder(game,h,'follow');
    else{s.x=t.x;s.y=t.y;}
  }
  if(s.order==='charge'&&game.time>=s.chargeUntil||s.order!=='follow'&&distance(s,h)>620)setOrder(game,h,'follow');
  if(s.order==='follow'){s.x=h.x;s.y=h.y;}
  if(s.camp&&game.time>=s.ultimateUntil)s.camp=null;
  if(s.camp&&game.time>=s.camp.nextAt){
    s.camp.nextAt=game.time+3;
    if(distance(s.camp,h)<330)deploy(game,h,s.camp,2,true);
  }
  if(h.talents[18]==='grubnak-endless'&&game.time>=s.endlessAt){
    s.endlessAt=game.time+4;
    if(s.count<s.cap)deploy(game,h,h,1);
  }
}

// Formation offsets use a stable rank, independent of deaths and replacements.
function formation(s,h,u){
  const rank=u.rank,spread=(rank%2?1:-1)*(1+Math.floor(rank/2))*18;
  if(s.order==='charge'||s.order==='defend'){
    const angle=s.order==='charge'?Math.atan2(s.y-h.y,s.x-h.x):h.angle;
    const depth=u.goblinRole==='shield'?36:u.range>100?-48:0;
    return {x:s.x+Math.cos(angle)*depth-Math.sin(angle)*spread,y:s.y+Math.sin(angle)*depth+Math.cos(angle)*spread};
  }
  const radius=(s.order==='protect'?60:44)+Math.floor(rank/6)*30+(u.temporary?28:0);
  const angle=(rank%6)*Math.PI/3+(u.temporary?.5:0)+Math.floor(rank/6)*.32;
  return {x:s.x+Math.cos(angle)*radius,y:s.y+Math.sin(angle)*radius};
}

export function tickGoblin(game,u,dt){
  const h=owns(game,u);
  if(!h?.alive||u.temporary&&game.time>=h.horde.ultimateUntil){dismiss(game,u);return;}
  const s=h.horde;
  if(u.temporary)u.lifetime=s.ultimateUntil-game.time;
  if(u.status.stun)return;
  if(distance(h,u)>920){
    // A recall across the map cannot leave an autonomous camp behind.
    const p=game.safePoint({x:h.x+Math.cos(u.id)*60,y:h.y+Math.sin(u.id)*60},u.r);
    u.x=p.x;u.y=p.y;u.navPath=null;u.targetId=null;
    game.presentation('summon-arrive',u,.5,{ownerId:h.id,subtype:'goblin',theme:'copper'});
  }
  if(u.goblinRole==='shaman'&&u.healAt<=game.time){
    u.healAt=game.time+4;
    for(const ally of army(game,h))if(distance(ally,u)<=165)game.heal(ally,ally.maxHp*.12,h,true);
    game.effect('heal',u.x,u.y,165,'#a2ef75',.55,{team:u.team,theme:'nature',ownerId:h.id});
  }
  const focus=s.order==='attack'?s.targetId:s.order==='follow'&&s.markUntil>game.time?s.markId:null;
  let target=focus?game.units.find(t=>t.id===focus):null;
  if(!fighting(game,h,target)){
    target=u.targetId?game.units.find(t=>t.id===u.targetId):null;
    const radius=s.order==='charge'?360:s.order==='follow'?195:155;
    if(!fighting(game,h,target)||distance(s,target)>radius)target=null;
    if(!target&&!(u.scanAt>game.time)&&distance(u,s)<=radius){
      u.scanAt=game.time+.18+u.id%5*.015;
      const nearby=game.findTarget(u,s.order==='charge'?108:180,false);
      if(nearby&&distance(s,nearby)<=radius&&distance(h,nearby)<=620)target=nearby;
    }
  }
  u.targetId=target?.id??null;
  if(target){
    const gap=distance(u,target);
    if(gap<=u.range+target.r+u.r*.35)game.basicAttack(u,target);
    else game.moveToward(u,target,dt);
  }else{
    const goal=formation(s,h,u);
    if(distance(u,goal)>13)game.moveToward(u,game.safePoint(goal,u.r),dt);
  }
}

export function hordeBotAim(game,h,a,target,retreat){
  const s=h.horde;
  if(a.id==='call-horde')return s.count<s.cap||army(game,h).some(u=>u.hp<u.maxHp*.5)?h:null;
  if(retreat)return a.id==='warlord-command'&&s.order!=='follow'?h:null;
  if(!fighting(game,h,target))return null;
  const gap=distance(h,target);
  if(a.id==='warlord-command')return gap>72&&gap<a.range&&s.targetId!==target.id?target:null;
  if(a.id==='kings-landing')return !structure(target)&&gap<a.range+50&&h.hp>h.maxHp*.4?target:null;
  return (target.kind==='hero'||target.kind==='beast')&&gap<260?h:null;
}
