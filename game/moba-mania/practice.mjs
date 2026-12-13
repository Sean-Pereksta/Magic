import {hordeDeath} from './grubnak.mjs';
import {HEROES,WORLD} from './data.mjs';

const $=id=>document.getElementById(id);
function reset(game){
  const h=game.player;
  if(!h.alive)game.respawn(h);
  h.hp=h.maxHp;h.mana=h.maxMana;h.status={};h.cooldowns.fill(0);h.gold=99999;
}
function targetSpot(game){
  const p=game.player;
  return game.safePoint({x:p.x+Math.cos(p.angle)*142,y:p.y+Math.sin(p.angle)*142},56);
}
function spawnRival(game,id){
  const pos=targetSpot(game);
  const target=game.makeHero(id,1,0);
  target.bot=false;target.x=pos.x;target.y=pos.y;target.practice=true;
  target.name=HEROES[id].name+' · Target';target.level=game.player.level;
  game.refreshStats(target);target.hp=target.maxHp;
  game.rebuildGrid();
}
export function setupTraining(game){
  game.training=true;
  game.waveIn=Infinity;game.beastIn=Infinity;
  game.units=game.units.filter(u=>u.kind!=='hero'||u.isPlayer);
  const p=game.player;
  Object.assign(p,game.safePoint({x:WORLD.width/2-130,y:WORLD.height/2}));
  reset(game);spawnRival(game,$('practice-rival').value);
}
export function practiceControls(begin,getGame,open,leave){
  for(const h of Object.values(HEROES))$('practice-rival').append(new Option(h.name,h.id));
  $('practice-rival').value='bulwark';
  $('hall-practice').onclick=()=>begin(null,{practice:true});
  $('practice-tools').onclick=()=>{if(getGame()?.training)open('practice-options');};
  $('practice-close').onclick=()=>$('practice-options').close();
  $('practice-leave').onclick=()=>{if(getGame()?.training)leave();};
  const execute=(name,fn)=>{
    $('practice-'+name).onclick=()=>{
      const game=getGame();if(!game?.training||game.online)return;
      fn(game,game.player);$('practice-options').close();
    };
  };
  execute('up',(g,p)=>g.gainXP(p,p.xpNext-p.xp));
  execute('max',(g,p)=>g.gainXP(p,999999));
  execute('heal',reset);
  execute('talents',(g,p)=>{if(p.horde)hordeDeath(g,p);p.talents={};p.evolution={};g.refreshStats(p);reset(g);});
  execute('hero',g=>{if(g.units.filter(u=>u.practice).length<18)spawnRival(g,$('practice-rival').value);});
  execute('camp',g=>{
    if(g.units.filter(u=>u.practice).length>=18)return;
    const id='practice-'+g.nextId;
    g.spawnCamp({id,type:$('practice-animal').value,...targetSpot(g)});
    for(const u of g.units)if(u.campId===id)u.practice=true;
    g.rebuildGrid();
  });
  execute('clear',g=>{g.units=g.units.filter(u=>!u.practice);g.rebuildGrid();});
}
