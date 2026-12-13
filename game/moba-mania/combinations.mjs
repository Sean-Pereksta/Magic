// The pair order matters. Use match time for the window and internal cooldown,
// so a saved match or a bot handoff cannot repeat the finisher.
export const combos={
  arc:['EQ','Thunderhead','Storm over a field calls three extra thunderbolts.'],
  dragon:['RF','Dragonheart','Cleave in dragon armor to ignite and grow for 6s.'],
  druid:['QE','Old Growth','Summon treants after a tree to fortify your animals and treants.'],
  angel:['EQ','First Light','Release an extra healing pulse around yourself.'],
  ranger:['QE','Thorn Volley','Follow venom with a fan to poison nearby foes.'],
  bulwark:['ER','Bulwark','Charge out of your guard to shield nearby allies.'],
  ember:['EQ','Flare','After a dash, Heartseeker grants 3s of attack haste.'],
  seraph:['EQ','Frostwake','Follow up Wingburst with a slowing ice field.'],
  rivet:['ER','Ground Wire','Deploy consecutive devices to shield all nearby machinery.'],
  brinehook:['QR','Riptide','Undertow after Anchorline slows surrounding foes.'],
  vela:['EQ','Quickdraw','Sidestep into Split Shot to accelerate your next attacks.'],
  solstice:['ER','Rewind','Unwind after a ward refunds part of your first two cooldowns.'],
  ferrite:['ER','Iron Will','Pulsing after a barrier grants a second shield.'],
  cadence:['QE','Duet','Chime after a note grants a burst of team movement speed.'],
  mirelle:['EQ','Nightshade','Cast a dart from brambles to poison nearby foes.'],
  knell:['ER','Carillon','Charge after a guard to shield the frontline.'],
  zephyr:['QR','Tailwind','Slipstream after a quill accelerates your team.'],
  prism:['EQ','Refraction','Shoot after placing a mirror to refund Q and E cooldown.']
};
export function describeCombinations(heroes){
  for(const [id,[keys,name,info]] of Object.entries(combos)){
    const passive=heroes[id].passive;
    passive.description+=' Lv 8 · '+keys[0]+' → '+keys[1]+' within 4s · '+name+' (14s). '+info;
  }
}
export function link(game,h,slot,at,color){
  const spec=combos[h.heroId];
  if(!spec||h.level<8||!h.alive)return;
  const [keys,name]=spec,prev=h.lastLink;
  h.lastLink={key:'QERF'[slot],at:game.time};
  if(h.linkReady>game.time||!prev||game.time-prev.at>4||prev.key+h.lastLink.key!==keys)return;
  if(h.heroId==='arc'&&!game.zones.some(z=>z.type==='field'&&z.ownerId===h.id&&Math.hypot(z.x-at.x,z.y-at.y)<z.r))return;
  h.linkReady=game.time+14;
  h.attunement={name,until:game.time+(h.heroId==='dragon'?6:3)};
  const allies=[],enemies=[];
  for(const u of game.nearby(h.x,h.y,300)){
    if(!u.alive||['tower','core'].includes(u.kind)||Math.hypot(h.x-u.x,h.y-u.y)>268)continue;
    if(u.team===h.team)allies.push(u);
    else if(game.canSee(h.team,u))enemies.push(u);
  }
  game.effect('ring',h.x,h.y,120,color,.55,{team:h.team});
  game.float(h,name,color);
  const amount=28+4*h.level;
  switch(h.heroId){
    case 'arc': {
      for(let i=0;i<3;i++){
        const a=i*2.094,delay=.65+i*.32;
        game.zones.push({type:'bomb',shape:'circle',x:at.x+65*Math.cos(a),y:at.y+65*Math.sin(a),r:52,
          team:h.team,ownerId:h.id,theme:'arcane',damage:amount*.58,delay,tickIn:delay,maxDelay:delay,life:delay+.1,maxLife:delay+.1,color});
      }
      break;
    }
    case 'dragon':game.applyStatus(h,'haste',6,{factor:.12,attack:.2,sourceId:h.id});break;
    case 'druid':case 'rivet':
      for(const u of allies)if(u.ownerId===h.id&&u.kind==='summon')game.shield(u,amount,4,h);break;
    case 'angel':for(const u of allies)if(u.kind==='hero')game.heal(u,amount,h);break;
    case 'bulwark':case 'knell':for(const u of allies)if(u.kind==='hero')game.shield(u,amount,3,h);break;
    case 'ranger':case 'mirelle':for(const u of enemies)game.applyStatus(u,'poison',3,{dps:amount*.28,sourceId:h.id});break;
    case 'ember':case 'vela':game.applyStatus(h,'haste',3,{attack:.32,factor:.07,sourceId:h.id});break;
    case 'seraph':case 'brinehook':
      for(const u of enemies)game.applyStatus(u,'slow',1.55,{factor:.31,sourceId:h.id});
      game.effect('frost',h.x,h.y,268,color,.6,{team:h.team});break;
    case 'solstice':case 'prism':for(const i of [0,1])h.cooldowns[i]=Math.max(0,h.cooldowns[i]-1.2);break;
    case 'ferrite':game.shield(h,2*amount,4,h);break;
    case 'cadence':case 'zephyr':for(const u of allies)if(u.kind==='hero')game.applyStatus(u,'haste',3,{factor:.23,sourceId:h.id});break;
  }
}
