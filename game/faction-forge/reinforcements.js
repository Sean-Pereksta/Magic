// Additional recruits are available to every account. Their signatures use the
// same simulation clock and placement checks as the rest of the army.
const recruit=(name,emoji,faction,role,hp,dmg,range,cd,spd,armor,extra={})=>({
  name,emoji,faction,role,base:{hp,dmg,range,cd,spd,armor},...extra
});
export const RECRUITS=Object.freeze({
  flakgunner:recruit('Flak Gunner','🎯','Vanir','back',15,3,5,1200,1,1),
  breachram:recruit('Breach Ram','🐏','Vanir','front',30,4,1,1600,1,2),
  bunkertrooper:recruit('Bunker Trooper','🧱','Vanir','back',16,2,3,1500,1,1),
  eclipseweaver:recruit('Eclipse Weaver','🌘','Aesir','back',11,2,5,1400,1,0),
  soulshepherd:recruit('Soul Shepherd','🏮','Aesir','back',10,2,4,1500,1,0),
  gravitytitan:recruit('Gravity Titan','🌌','Aesir','front',31,4,1,1700,1,2,{size:2}),
  huskeater:recruit('Husk Eater','🪲','Helions','front',26,3,1,1400,1,1),
  scentstalker:recruit('Scent Stalker','🐺','Helions','front',15,4,1,900,2,0),
  luremaw:recruit('Luremaw','🪝','Helions','front',19,3,2,1500,1,1)
});
export const RECRUIT_GUIDE={
  flakgunner:['Interception','Stops one rocket within 3 tiles every 4s. Skips a shot.','Bullets and magic bypass flak.','Stay close to a clustered firing line.','control','Rockets','Storm Seer','Field Medic','Flak Screen','Recharge 0.5s faster.'],
  breachram:['Displacement','Every third hit shoves 2 tiles. Collisions deal 3 to both.','Large units cannot be pushed.','Compress a screen against the shooters behind it.','control','Packed fronts','Sentinel Golem','Rockets','Impact Drive','Add 2 collision damage or push every second strike.'],
  bunkertrooper:['Fortification','One 12 HP bunker halves ranged hits on 3 shooters after 2s.','Melee bypasses cover. Barriers never stack.','Protect clustered ranged troops. Moving out loses cover.','sustain','Ranged fire','Viper','Riflemen','Reinforced Walls','Gain 2 more shared barrier HP.'],
  eclipseweaver:['Range denial','Every 8s cut enemy range by 2 for 3s in a 2-tile radius.','Melee fighters ignore darkness.','Force distant shooters into melee reach.','control','Marksman','Hell Spawn','Blademasters','Long Night','Extend darkness by 0.5s.'],
  soulshepherd:['Resurrection','Once, revive a nearby ally at 35% HP after 2s.','Cannot revive summons, Shepherds or a revived ally.','Keep the Shepherd alive until the soul returns.','sustain','Burst damage','Miners','Sentinel Golem','Guiding Light','Restore 5 more percentage points of HP.'],
  gravitytitan:['Grouping','Every 7s pull up to 4 foes inward and deal 2 magic damage.','Large units resist the pull.','Group targets for lightning and sweeping attacks.','control','Clusters','Marksman','Storm Seer','Deep Space','Affect a fifth enemy.'],
  huskeater:['Attrition','Feed on 3 nearby ally deaths for 5 HP or 2 from summons.','Only the closest hungry Eater feeds.','Screen it with expendable swarms.','sustain','Attrition','Railbreaker','Hell Spawn','Endless Hunger','Raise the armor cap or increase meal size.'],
  scentstalker:['Healer hunter','Hunt healers for 4s. First bite deals +4 damage.','Shields and self-heals leave no scent.','Use steady damage to bait a heal.','assassin','Field Medic','Vanir Guard','Defiler','Blood Trail','Improve chase speed or extend the hunt.'],
  luremaw:['Isolation','Every 6s reel an exposed foe 2 tiles closer on a clear line.','A cheap screen blocks the tongue.','Leave a lane clear to reel in shooters.','control','Backline','Shield Captain','Siphon Leech','Grasping Maw','Strengthen the fallback pull or shorten the cooldown.']
};

const alive=u=>u.hp>0&&!u.illusion;
const ready=(u,now)=>alive(u)&&!(u.statusShockUntil>now||u.bindUntil>now);
const dist=(a,b,h)=>h.distance?.(a,b)??Math.max(Math.abs(a.x-b.x),Math.abs(a.y-b.y));
const closest=(u,h)=>(a,b)=>dist(u,a,h)-dist(u,b,h);
function fx(h,kind,u,v,now,extra={}){
  h.event?.({kind,unitType:u.type,sourceId:u.id,targetId:v.id||u.id,x:u.x,y:u.y,targetX:v.x,targetY:v.y,at:now,...extra});
}
function move(u,x,y,units,h){
  if(!h.canMoveTo?.(u,units,x,y))return false;
  u.x=x;u.y=y;return true;
}
function cluster(units,r,h){
  let best=null,count=0;
  for(const a of units){
    const n=units.filter(b=>dist(a,b,h)<=r).length;
    if(n>count){best=a;count=n;}
  }
  return best;
}
export function interceptRocket(u,t,now,st,h){
  if(u.type!=='vrocket')return false;
  const gun=st.field.units.find(v=>v.type==='flakgunner'&&v.p===t.p&&ready(v,now)&&
    !(v.nextFlak>now)&&dist(v,t,h)<=(v.flakRadius||3));
  if(!gun)return false;
  gun.nextFlak=now+(gun.flakCd||4000)-(gun.legendary?500:0);
  gun.nextAtk=Math.max(gun.nextAtk||0,now)+gun.cd;
  fx(h,'shield',gun,t,now);
  return true;
}
export function bunkerDamage(field,v,dmg,attacker){
  if(!(attacker?.range>1)||dmg<2)return dmg;
  const wall=field.bunkers?.find(b=>b.hp>0&&b.p===v.p&&b.ids.includes(v.id)&&
    Math.max(Math.abs(b.x-v.x),Math.abs(b.y-v.y))<=2);
  if(!wall)return dmg;
  const blocked=Math.min(wall.hp,Math.floor(dmg/2));
  wall.hp-=blocked;
  return dmg-blocked;
}
function build(u,field,now,h){
  const walls=field.bunkers??=[];
  const ranged=field.units.filter(v=>alive(v)&&v.p===u.p&&v!==u&&v.range>1&&v.type!=='bunkertrooper'&&
    !walls.some(b=>b.ids.includes(v.id))).sort(closest(u,h));
  const center=cluster(ranged,2,h);
  if(!center)return;
  const ids=ranged.filter(v=>dist(v,center,h)<=2).sort(closest(center,h)).slice(0,u.wallCount||3).map(v=>v.id);
  walls.push({x:center.x,y:center.y,p:u.p,ids,hp:(u.wallHp||12)+(u.legendary?2:0),wire:!!u.wire});
  u.built=true;
  fx(h,'ward',u,center,now,{radius:2,duration:2500});
}
export function trackHeal(source,target,st,now,h){
  if(!source||source.id===target.id||!alive(source))return;
  for(const u of st.field.units){
    if(u.type!=='scentstalker'||u.p===source.p||!ready(u,now)||u.nextHunt>now||dist(source,u,h)>(u.scentRadius||6))continue;
    u.prey=source.id;u.nextHunt=now+7000;
    u.huntUntil=now+(u.feral?(u.legendary?3000:2000):4000);
    u.huntSpeed=u.scentRadius&&!u.legendary?0:1;
    u.biteBonus=u.feral?7:4;
    fx(h,'mark',u,source,now);
  }
}
export function ramHit(u,t,st,now,h){
  if(u.type!=='breachram')return;
  u.ramHits=(u.ramHits||0)+1;
  if(u.ramHits%(u.longStroke&&u.legendary?2:3)||t.hp<=0||t.size===2)return;
  const dx=Math.sign(t.x-u.x),dy=Math.sign(t.y-u.y),units=st.field.units;
  for(let i=0;i<(u.pushTiles||2);i++){
    const x=t.x+dx,y=t.y+dy;
    if(move(t,x,y,units,h))continue;
    const blocker=units.find(v=>v.p===t.p&&v.hp>0&&v!==t&&dist(v,{x,y},h)===0);
    if(blocker&&!u.longStroke){
      const amount=(u.collision||3)+(u.legendary?2:0);
      for(const v of [t,blocker])h.applyDamage(v,amount,st,u);
    }
    break;
  }
  fx(h,'slam',u,t,now);
}
function reel(u,foes,units,now,h){
  const inLine=foes.filter(t=>{
    const dx=Math.abs(u.x-t.x),dy=Math.abs(u.y-t.y),d=Math.max(dx,dy);
    return t.size!==2&&d>=3&&d<=5&&(!dx||!dy||dx===dy);
  }).sort((a,b)=>dist(u,b,h)-dist(u,a,h));
  for(const t of inLine.slice(0,u.forked?2:1)){
    const dx=Math.sign(u.x-t.x),dy=Math.sign(u.y-t.y);
    let clear=true;
    for(let x=t.x+dx,y=t.y+dy;x!==u.x||y!==u.y;x+=dx,y+=dy){
      if(!h.canMoveTo?.(t,units,x,y)){clear=false;break;}
    }
    if(!clear)continue;
    for(let i=0;i<(u.deepHook?3:u.forked&&!u.legendary?1:2);i++){
      if(!move(t,t.x+dx,t.y+dy,units,h))break;
    }
    fx(h,'binding',u,t,now);
    u.nextReel=now+(u.deepHook?(u.legendary?7000:8000):6000);
    break;
  }
}
export function recruitDeath(v,st,now,h){
  if(v.illusion||v.deathClaimed)return;
  v.deathClaimed=true;
  const nearby=st.field.units.filter(u=>u.p===v.p&&u!==v&&ready(u,now)&&dist(u,v,h)<=3).sort(closest(v,h));
  const eater=nearby.find(u=>u.type==='huskeater'&&(u.meals||0)<(u.gorge?2:u.bonePlate&&!u.legendary?2:3));
  if(eater){
    eater.meals=(eater.meals||0)+1;
    if(eater.bonePlate)eater.armor=(eater.armor||0)+1;
    else{
      const gain=eater.gorge?(v.summoned?(eater.legendary?4:3):(eater.legendary?10:8)):(v.summoned?2:5);
      eater.maxhp+=gain;eater.hp+=gain;
    }
    fx(h,'healing',eater,eater,now);
  }
  if(v.summoned||v.revived||v.type==='soulshepherd')return;
  const shepherd=nearby.find(u=>u.type==='soulshepherd'&&!u.spentSoul);
  if(shepherd){
    shepherd.spentSoul=true;
    shepherd.soul={...v};
    shepherd.returnAt=now+2000;
    fx(h,'healing',shepherd,v,now,{duration:2000});
  }
}
function resurrect(u,units,now,h){
  const v=u.soul;
  // Restore the original body and its spent abilities, even if its old tile is occupied.
  for(let r=0;r<=Math.max(h.width||8,h.height||16);r++){
    for(let dx=-r;dx<=r;dx++)for(let dy=-r;dy<=r;dy++){
      if(Math.max(Math.abs(dx),Math.abs(dy))!==r)continue;
      if(!move(v,v.x+dx,v.y+dy,units,h))continue;
      v.revived=true;v.hp=Math.max(1,Math.round(v.maxhp*((u.returnHp||.35)+(u.legendary ? .05 : 0))));
      if(u.vengeful)v.vengeanceUntil=now+4000;
      delete v.deathClaimed;delete u.soul;
      units.push(v);fx(h,'healing',u,v,now);return;
    }
  }
}
export function tickRecruits(st,now,h){
  const field=st.field,units=field.units;
  const start=field.startedAt||(field.recruitStart??=now);
  if(field.bunkers?.length){
    for(const v of units)v.inBunker=field.bunkers.some(b=>b.hp>0&&b.ids.includes(v.id)&&dist(b,v,h)<=2);
  }
  for(const wall of field.bunkers||[]){
    if(!wall.wire)continue;
    const enemy=units.find(v=>alive(v)&&v.p!==wall.p&&Math.abs(v.x-wall.x)<=1&&v.y===wall.y+(wall.p===0?-1:1));
    if(enemy){enemy.wireUntil=now+1000;wall.wire=false;fx(h,'binding',enemy,enemy,now);}
  }
  for(const u of units){
    if(!ready(u,now))continue;
    if(u.type==='soulshepherd'&&u.soul&&now>=u.returnAt)resurrect(u,units,now,h);
    if(u.type==='bunkertrooper'&&!u.built&&now>=start+2000)build(u,field,now,h);
    if(u.type==='luremaw'&&now>=(u.nextReel??start+1000))reel(u,units.filter(v=>v.p!==u.p&&alive(v)),units,now,h);
    if(u.type==='eclipseweaver'&&now>=(u.nextEclipse??start+1000)){
      const foes=units.filter(v=>v.p!==u.p&&alive(v)&&v.range>1);
      const radius=u.shadowRadius||2,center=cluster(foes,radius,h);
      if(!center)continue;
      const duration=(u.darkMs||3000)+(u.legendary?500:0);
      for(const v of foes)if(dist(center,v,h)<=radius){
        const power=u.darkPower||2;
        if(!(v.darkUntil>now)||power>=v.darkPowerTaken){
          v.darkPowerTaken=power;v.darkUntil=now+duration;
        }
      }
      u.nextEclipse=now+8000;fx(h,'temporal',u,center,now,{radius,duration});
    }
    if(u.type!=='gravitytitan')continue;
    if(!u.vortex&&now>=(u.nextGravity??start+1000)){
      const center=cluster(units.filter(v=>v.p!==u.p&&alive(v)),3,h);
      if(!center)continue;
      u.vortex={x:center.x,y:center.y,at:now+1000};
      u.nextGravity=now+7000;fx(h,'temporal',u,center,now,{radius:3,duration:1000});
    }
    if(!u.vortex||now<u.vortex.at)continue;
    const center=u.vortex;delete u.vortex;
    const targets=units.filter(t=>t.p!==u.p&&alive(t)&&dist(center,t,h)<=3).sort(closest(center,h)).slice(0,u.legendary?5:4);
    for(const t of targets){
      if(t.size!==2)for(let i=0;i<(u.horizon?2:1);i++){
        if(!move(t,t.x+Math.sign(center.x-t.x),t.y+Math.sign(center.y-t.y),units,h))break;
      }
      if(!u.horizon)h.applyDamage(t,u.collapse?3:2,st,u);
    }
    fx(h,'slam',u,center,now,{radius:3});
  }
}
