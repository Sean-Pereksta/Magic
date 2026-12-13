// Timed rewards belong to the capturing hero, independent of the camp timer.
const boons={
  wolf:['Wolf stride','#a5dfff','12% faster movement'],
  golem:['Stone hide','#ffdd7d','12% less incoming damage'],
  boar:['Bramble rush','#ef9b70','18% faster attacks'],
  raptor:['Thunder rush','#f8d567','25% faster attacks'],
  troll:['Bog vigor','#8dbb64','4% of direct damage returned as health'],
  lizard:['Cinder tooth','#ff6e34','Basic attacks scorch enemies'],
  imp:['Gold fever','#ffda48','20% more gold on final hits'],
  spider:['Astral silk','#aa9aff','Regenerate 7 more mana per second'],
  treant:['Old roots','#b2df5b','Regenerate 1% max health per second'],
  skybreaker:['Skyfire','#ffc061','15% more damage']
};
export function bless(game,hero,id){
  if(!hero?.alive||hero.kind!=='hero'||!boons[id])return;
  const [name,color,detail]=boons[id];
  hero.blessing={id,name,color,until:game.time+(id==='skybreaker'?45:35)};
  game.effect('ring',hero.x,hero.y,85,color,.7,{team:hero.team});
  game.float(hero,name,color);
  if(hero.isPlayer)game.announceFor(hero,name+' · '+detail,'camp');
}
export const blessed=(u,id,t)=>u?.blessing?.id===id&&u.blessing.until>t;
export function regiment(game,u,i){
  if(game.time<95)return;
  const open=!game.units.some(v=>v.alive&&v.kind==='tower'&&v.lane===u.lane&&v.team!==u.team&&v.tier===1);
  const rank=i===0?(open?'elite':'shield'):i===2&&game.time>=180?'standard':
    i===3&&game.time>=135?'mage':i===4&&game.waveNumber%3===2?'siege':null;
  if(!rank)return;
  u.regiment=rank;
  const [name,hp,damage]={
    shield:['Shieldbearer',1.35,.87],elite:['Crown Guard',2.1,1.6],standard:['Banner Guard',1.12,.9],
    siege:['Siege Construct',1.5,.87],mage:['Battle Mage',1,.88]
  }[rank];
  u.name=name;u.hp=u.maxHp=Math.round(u.hp*hp);u.damage*=damage;
  if(rank==='siege')u.range=220;
}
export function raiseBanner(game,u){
  if(u.bannerAt>game.time)return;
  u.bannerAt=game.time+3;
  for(const ally of game.nearby(u.x,u.y,165)){
    if(ally.alive&&ally.team===u.team&&['footman','archer'].includes(ally.kind)&&Math.hypot(ally.x-u.x,ally.y-u.y)<160)
      game.applyStatus(ally,'haste',3,{attack:.15,factor:.05,sourceId:u.id});
  }
}
export function skybreaker(game){
  if(game.waveNumber<22||(game.waveNumber-22)%12||game.units.some(u=>u.alive&&u.team===-1&&u.subtype==='skybreaker'))return;
  const tier=1+Math.floor(game.time/100);
  game.addUnit('beast',-1,1600,1100,{subtype:'skybreaker',name:'Skybreaker',tier,level:tier,scale:1.32,
    lane:1,r:42,hp:2650+620*tier,damage:62+14*tier,speed:114,range:96,attackRate:1.34,
    homeX:1600,homeY:1100,aggroUntil:0,slamIn:2.8,pitId:'sun-bridge'});
  game.announce('Skybreaker descends at the central crossing. Claim 45s of Skyfire!','beast');
}
export function skyStorm(game,u,target,power){
  u.slamIn=u.hp/u.maxHp<.4?4:6;
  game.visualAction(u,'sky-storm',1.7,{impactAt:game.time+.85,toX:target.x,toY:target.y});
  for(let i=0;i<5;i++){
    const delay=.85+.25*i,r=i===0?95:64,angle=Math.PI*.5*i+game.time;
    const x=target.x+(i?115*Math.cos(angle):0),y=target.y+(i?115*Math.sin(angle):0);
    game.zones.push({type:'sky-storm',theme:'arcane',shape:'circle',x,y,r,life:delay+.1,maxLife:delay+.1,
      delay,maxDelay:delay,tickIn:delay,ownerId:u.id,team:-1,damage:70*power,color:'#f3a6ff',slow:.22,createdAt:game.time});
  }
}
export function campAttack(game,u,target,dt){
  u.prepareIn=(u.prepareIn??2.5)-dt;
  if(u.prepareIn>0)return;
  u.prepareIn=6;
  const angle=Math.atan2(target.y-u.y,target.x-u.x),delay=.82;
  const boar=['boar','lizard','raptor'].includes(u.subtype),wolf=['wolf','spider','imp'].includes(u.subtype);
  const point=wolf?target:u;
  game.visualAction(u,'pounce',1.1,{impactAt:game.time+delay,angle,toX:target.x,toY:target.y});
  game.zones.push({type:'wild-strike',shape:boar?'cone':'circle',x:point.x,y:point.y,r:boar?152:wolf?60:115,
    ...(boar?{range:152,arc:1.5,angle,charge:97}:{}),life:delay+.1,maxLife:delay+.1,delay,maxDelay:delay,tickIn:delay,
    ownerId:u.id,team:-1,damage:u.damage*1.4,color:boons[u.subtype]?.[1]||'#ffa661',slow:wolf?.38:.22,createdAt:game.time});
}

// A side can scout the current pack, but clearing it changes the next occupant.
// Matching camps on the other side follow the same cycle.
const cycles={boar:['boar','lizard','troll'],wolf:['wolf','raptor','imp'],golem:['golem','spider','treant']};
const species={
  boar:['Bramble Boar',225,23,112,15],wolf:['Wild Wolf',175,26,150,13],golem:['Grove Golem',315,28,87,19],
  lizard:['Ember Lizard',195,25,132,14],troll:['Bog Troll',345,33,86,21],
  raptor:['Thunder Raptor',182,25,158,13],imp:['Golden Imp',150,24,172,12],
  spider:['Crystal Spider',195,23,142,15],treant:['Elder Treant',312,32,91,20]
};
export function nextPack(camp){
  const group=cycles[camp.type]||cycles.boar;
  const subtype=group[(camp.cycle||0)%group.length];
  camp.cycle=((camp.cycle||0)+1)%group.length;
  const [name,hp,damage,speed,r]=species[subtype];
  return {name,hp,damage,speed,r,subtype};
}
