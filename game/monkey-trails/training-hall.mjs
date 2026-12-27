// The clockwork hall on a practice save. These are in-memory copies only.
// They share the raid and duel engine, but never create a ticket or reward.
import {SPECIES, MOVES, syncProgression} from './core.mjs';
import {
  newDuel, duelAction, newRaidAttempt, raidAction, availableMoves,
  snapshotTeam, socialMoveEffect, SOCIAL_COMBAT_VERSION
} from './social-combat.mjs';

const bosses=Object.values(SPECIES).filter(p=>p.rarity==='ultra');
export const bossCount=bosses.length;
const pilots=[
  ['nacreon','KingTide','spark','macaque','guardBreak','heavyPalm','Soak a target, then hit it twice.'],
  ['bridgeback','FrostCable','icicleBurst','langur','seedDrain','fieldMend','Hold the line with shields and healing.'],
  ['orrakai','Crownfall','dawnPalm','capuchin','energySip','spark','Set up a heavy hit with a quick follow-up.']
];
export function hall(){
  return {crew:0,boss:0,match:null,records:{},wins:0,attempts:0};
}
function guest(species,a,b,stage){
  const p={id:'loan-'+species,species,level:16,stage,types:SPECIES[species].types||[],
    learned:[],loadout:['strike',a,b,'brace'],gear:{}};
  syncProgression(p);
  return p;
}
export function choices(s){
  let own=[];
  try{
    // Derive a safe lineup even when the player has a pending encounter.
    if(s?.mode==='practice')own=snapshotTeam(structuredClone(s));
  }catch(e){
    if(!/conscious/.test(e.message))throw e;
  }
  return [{members:own,label:'My crew',note:own.length?'Use a healthy copy of your current lineup.':'Revive a teammate or try a pair.'},
    ...pilots.map(([id,a,b,r,c,d,note])=>{
      const partner=guest(r,c,d,1),host=guest(id,a,b,2);
      host.rider=partner;
      return {members:[host],label:SPECIES[id].name,note};
    })];
}
export function guardian(h){
  return bosses[h.boss];
}
export function recordKey(h){return h.crew+'-'+h.boss;}
export function start(h,s,kind){
  if(s.mode!=='practice'||!['duel','raid'].includes(kind))throw Error('Open Practice to visit the training hall.');
  const pick=choices(s)[h.crew],team=pick?.members;
  if(!team?.length)throw Error('Choose a conscious team or a guest pair.');
  if(!guardian(h))throw Error('Choose a guardian.');
  const seed=7319+h.boss*127;
  const m={local:true,status:'ready',me:{uid:'player'},kind,best:h.records[recordKey(h)]||0};
  if(kind==='raid'){
    m.raid=newRaidAttempt(team,h.boss+1,seed,SOCIAL_COMBAT_VERSION,1);
    m.raid.log[0]='Ten actions. The clockwork guardian cannot hurt you.';
  }else{
    const mirror=team.map((member,i)=>{
      const p=structuredClone(member);
      p.id='mirror-'+i;
      if(p.rider)p.rider.id='partner-'+i;
      return p;
    });
    m.duel=newDuel({id:'player',name:'You',team},{id:'clock',name:'Mirror',team:mirror},seed+13*h.attempts);
  }
  h.match=m;
  return m;
}
function recipient(team){
  let best=-1,fraction=Infinity;
  for(const [i,p] of team.entries())if(p.hp>0&&p.hp/p.maxHp<fraction){best=i;fraction=p.hp/p.maxHp;}
  return best;
}
// Decide using the visible stance, charging technique, health and own moves.
// No knowledge of what the player will pick next, no changes to the trail RNG.
function counter(d,p){
  const team=d.teams[1],foe=d.teams[0][d.active[0]],host=team[d.active[1]];
  const options=availableMoves(p,d.turnCounts[1],team,d).filter(x=>x.available);
  const ranked=options.map(o=>{
    const move=MOVES[o.id];
    let score=move.power?move.power*socialMoveEffect(move,foe.types,d.version):0;
    if(move.switch)score=-1;
    if((move.guard||o.id==='brace')&&foe.charging&&!host.guard)score=82;
    if(move.heal&&host.hp<host.maxHp*.4&&d.turnCounts[1]%3!==2)score=47;
    if(o.releasing)score=100;
    if(move.shield&&host.shield<=0&&d.turnCounts[1]%5===1)score=32;
    if(move.breakShield&&foe.shield>0)score+=28;
    return {...o,score};
  });
  const best=ranked.sort((a,b)=>b.score-a.score)[0];
  if(!best)throw Error('No available mirror move.');
  return best.id;
}
function result(h){
  const m=h.match;
  if(m.duel?.status==='finished'){
    h.attempts++;
    if(m.duel.winner===m.me.uid)h.wins++;
  }
  if(m.raid?.status==='finished'){
    const r=m.raid;
    r.log[r.log.length-1]='Training complete. '+Math.round(r.totalDamage)+' damage.';
    h.records[recordKey(h)]=Math.max(r.totalDamage,m.best);
  }
}
export function opponent(h){
  const m=h.match,d=m?.duel;
  if(!d||d.turn!==1||d.status!=='active')return;
  const team=d.teams[1],host=team[d.active[1]],index=recipient(team);
  duelAction(d,'clock',{type:'move',id:counter(d,host),targetIndex:index,
    ...(host.rider?{riderId:counter(d,host.rider),riderTarget:index}:{}),expectedSequence:d.sequence});
  result(h);
}
export function move(h,kind,action){
  const m=h.match;
  if(!m||kind!==m.kind)throw Error('This practice match has ended.');
  if(kind==='raid')raidAction(m.raid,action);
  else duelAction(m.duel,'player',action);
  result(h);
  return m.duel?.status==='active'&&m.duel.turn===1;
}
