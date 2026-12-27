/** Campaign definitions and strategic selection shared by UI and server replay. */
import {comboStatus} from './combos.js';
import {evolutionFor} from './evolutions.js';
import {STARTER_DECKS,sanitizeRoster} from './decks.js';
import {COMBAT_ROLES,counterProfile} from './combat-rules.js';
export const CAMPAIGN_CHAPTERS = Object.freeze([
  {id:1,title:'Sparks on the Frontier',theme:'iron-frontier',description:'Draft a balanced army and learn to protect the Vanir gunline.'},
  {id:2,title:'The Aesir Awakening',theme:'crystal-sanctum',description:'Break magical defenses and control the rhythm of battle.'},
  {id:3,title:'The Blight Rising',theme:'blight-wastes',description:'Survive swarms, poison, burrowing ambushes and sustained pressure.'},
  {id:4,title:'The Broken Pact',theme:'contested-forge',description:'Adapt to layered counters and coordinated elite compositions.'},
  {id:5,title:'The Last Crucible',theme:'contested-forge',description:'Defeat each faction’s strongest combined strategies and claim the Forge.'}
]);
const R = (...entries) => entries.map(([type,count=1,lvl=1])=>({type,count,lvl}));
/** Scenario identity is kept while every enemy recruits from a legal five-type deck. */
export function createAIDeck(faction,{roster=[],name=''}={}){
  const starter=STARTER_DECKS.find(deck=>deck.faction===faction)||STARTER_DECKS[0];
  const troops=[...new Set([...roster.map(row=>row.type),...starter.troops])].slice(0,5);
  return {id:'ai-'+faction.toLowerCase(),name:name||starter.name,faction,troops};
}
export const AI_DECK_ARCHETYPES=Object.freeze({
 Vanir:[['Iron Vanguard',['vguard','marksman','suppressor','vrocket','medic']],['Precision Execution',['vguard','marksman','railbreaker','signalhawk','medic']],['Mobile Disruption',['miner','rifleman','marksman','emp','medic']],['Barrage Line',['vguard','vrocket','suppressor','rifleman','medic']],['Siege Engineers',['breachram','bunkertrooper','flakgunner','rifleman','vrocket']]],
 Aesir:[['Arcane Tempest',['guardian','phaser','storm','runebinder','wardmaker']],['Temporal Control',['guardian','chronoweaver','phaser','runebinder','wardmaker']],['Mirror Ambush',['blade','storm','phaser','miragewarden','wardmaker']],['Crystal Siege',['golem','architect','storm','phaser','runebinder']],['Black Sun',['gravitytitan','eclipseweaver','soulshepherd','blade','storm']]],
 Helions:[['Blight Swarm',['hellspawn','roach','defiler','spitter','blood']],['Buried Ambush',['roach','viper','burrower','defiler','carrion']],['Corrosive Execution',['roach','defiler','spitter','blood','siphonleech']],['Brood Detonation',['hellspawn','matron','hiveherald','defiler','blood']],['Feeding Frenzy',['huskeater','scentstalker','luremaw','hellspawn','spitter']]]
});
/** Higher skill chooses complete counter compositions, with seeded tie breaks. */
export function chooseAIDeck(faction,enemyDeck,difficulty=.65,rng=Math.random){
 const options=AI_DECK_ARCHETYPES[faction]||AI_DECK_ARCHETYPES.Vanir;
 const enemies=(enemyDeck?.troops||[]).map(type=>({type,armor:COMBAT_ROLES.defender.includes(type)?3:0,size:type==='golem'?2:1,range:COMBAT_ROLES.ranged.includes(type)?4:1,cd:COMBAT_ROLES.defender.includes(type)?1700:1000}));
 const skill=typeof difficulty==='number'?Math.max(0,Math.min(1,difficulty)):.65;
 let index=0;
 if(enemies.length&&rng()<skill){
   const ranked=options.map(([name,types],i)=>({i,score:types.reduce((score,type)=>score+enemies.reduce((sum,target)=>{const counter=counterProfile({type},target),screenPenalty=COMBAT_ROLES.assassin.includes(type)&&COMBAT_ROLES.defender.includes(target.type)?1.2:0;return sum+(counter.multiplier-1)*6+counter.penetration*(target.armor>0?1.2:0)-screenPenalty;},0),0)})).sort((a,b)=>b.score-a.score||a.i-b.i);
   const best=ranked.filter(entry=>Math.abs(entry.score-ranked[0].score)<.05);index=best[Math.min(best.length-1,Math.floor(rng()*best.length))].i;
 }else if(skill>.45)index=Math.min(options.length-1,Math.floor(rng()*options.length));
 const [name,types]=options[index];return {id:'ai-'+faction.toLowerCase()+'-'+index,name,faction,troops:[...types]};
}
const definitions = [
  ['First Sparks','Vanir','Iron Recruit','balanced',R(['rifleman',1]),'Protect a frontline while your shooters attack.'],
  ['Hold the Line','Vanir','Gatekeeper','spearhead',R(['vguard',1],['rifleman',1]),'Draft a durable frontline before adding more backline.'],
  ['Long Sight','Vanir','SteelHawk','protected_backline',R(['marksman',1],['vguard',1]),'Use mobility to punish a protected sniper.'],
  ['Cover and Fire','Vanir','IronWarden','protected_backline',R(['suppressor',1],['rifleman',2]),'Control tools protect steady damage dealers.'],
  ['The Barrage','Vanir','FrostRanger','wide',R(['vrocket',1],['vguard',1],['medic',1]),'Spread your army and interrupt the artillery.'],
  ['Frontier Command','Vanir','Marshal Cinder','protected_backline',R(['shieldcap',1,2],['rifleman',2],['signalhawk',1]),'Boss: break the command drone’s coordinated gunline.'],
  ['The Crystal Gate','Aesir','Rune Watcher','spearhead',R(['guardian',1],['phaser',1]),'Anti-armor tools help break the crystal guard.'],
  ['Sanctuary','Aesir','Moonwarden','protected_backline',R(['wardmaker',1],['guardian',1],['phaser',1]),'Disrupt wards rather than trading into endless protection.'],
  ['Fractured Sky','Aesir','Stormcaller','wide',R(['storm',2],['blade',1]),'Keep swarms away from chained lightning.'],
  ['The Living Rampart','Aesir','Aegis Regent','spearhead',R(['golem',1],['architect',1],['runebinder',1]),'Find a way through a large tank and layered control.'],
  ['Mirror Crossing','Aesir','Prism Keeper','wide',R(['miragewarden',1],['phaser',2],['guardian',1]),'Area attacks punish fragile mirror duplicates.'],
  ['The Hourglass Throne','Aesir','The Timeless Queen','protected_backline',R(['chronoweaver',1,2],['blade',1,2],['wardmaker',1],['golem',1]),'Boss: collapse the time field before a sustained brawl.'],
  ['A Thousand Footsteps','Helions','AshenWolf','wide',R(['hellspawn',2],['roach',1]),'Area damage is vital against a swarm advance.'],
  ['Poisoned Ground','Helions','Toxin Keeper','spearhead',R(['defiler',1],['spitter',1],['roach',1]),'Avoid an armored brawl in acid and poison.'],
  ['Beneath the Rampart','Helions','Deepclaw','ambush',R(['burrower',2],['viper',1],['defiler',1]),'Control and detection protect a fragile backline.'],
  ['The Brood Chamber','Helions','Broodkeeper','protected_backline',R(['matron',1,2],['hellspawn',1],['defiler',1]),'Focus the summoner before its brood overwhelms you.'],
  ['Blood Tithe','Helions','CrimsonVale','spearhead',R(['siphonleech',2],['carrion',1],['blood',1]),'Wound and ranged burst limit sustained life drain.'],
  ['The Feeding Crown','Helions','The Blood Sovereign','spearhead',R(['siphonleech',1,2],['matron',1,2],['defiler',1,2],['carrion',1]),'Boss: combine anti-heal with support disruption.'],
  ['Broken Signals','Vanir','Silent General','ambush',R(['miner',2,2],['signalhawk',1,2],['marksman',1,2]),'Defend against flanks and coordinated priority fire.'],
  ['Railway to Ruin','Vanir','Rail Marshal','protected_backline',R(['railbreaker',1,2],['vguard',2,2],['suppressor',1]),'Avoid lining up behind armored targets.'],
  ['Reflections at War','Aesir','Mirror Marshal','wide',R(['miragewarden',1,2],['storm',1,2],['blade',1,2],['runebinder',1]),'Protect your supports while clearing decoys.'],
  ['Swarm Accord','Helions','Hive Negotiator','protected_backline',R(['hiveherald',1,2],['hellspawn',2,2],['matron',1,2]),'Break the commander’s pheromone formation.'],
  ['Clockwork Siege','Aesir','Fracture Lord','spearhead',R(['chronoweaver',1,3],['golem',1,2],['architect',1,2],['phaser',1,2]),'Use precise disruption against an entrenched temporal defense.'],
  ['The Shattered Pact','Aesir','Prismatic Regent','wide',R(['miragewarden',1,3],['chronoweaver',1,2],['blade',1,3],['storm',1,2]),'Boss: defeat both misdirection and tempo control.'],
  ['Forge of Iron','Vanir','The Iron Chancellor','protected_backline',R(['railbreaker',1,3],['signalhawk',1,3],['shieldcap',1,2],['rifleman',1,2],['emp',1,2]),'An elite gunline is vulnerable to well-supported dives.'],
  ['Voice of the Hive','Helions','The Crimson Herald','spearhead',R(['hiveherald',1,3],['matron',1,3],['hellspawn',2,2],['siphonleech',1,2]),'Kill the commander and clear newborn reinforcements.'],
  ['The Unending Hour','Aesir','Eternal Architect','protected_backline',R(['chronoweaver',1,3],['golem',1,3],['wardmaker',1,3],['phaser',1,2],['runebinder',1,2]),'Target the backline that sustains a powerful tank.'],
  ['The Last Ambush','Helions','The Underking','ambush',R(['viper',1,3],['burrower',1,3],['blood',1,2],['carrion',1,3],['defiler',1,2]),'Layer control and reveal threats before the ambush connects.'],
  ['Three Crowns','Vanir','Triune War Council','wide',R(['railbreaker',1,3],['signalhawk',1,2],['vguard',1,3],['medic',1,3],['vrocket',1,2]),'Recognize the opposing counters and adapt each draft.'],
  ['The Last Crucible','Helions','The Forge Sovereign','protected_backline',R(['hiveherald',1,3],['siphonleech',1,3],['matron',1,3],['defiler',1,3],['roach',1,3],['burrower',1,2]),'Final boss: defeat an elite army through counters and synergy.']
];
export const CAMPAIGN_UNLOCKS = Object.freeze({
  'forge-06':'signalhawk','forge-12':'chronoweaver','forge-18':'siphonleech',
  'forge-20':'railbreaker','forge-24':'miragewarden','forge-26':'hiveherald'
});

export const CAMPAIGN_MISSIONS = Object.freeze(definitions.map((entry,number)=>{
  const [title,faction,name,formation,preparedRoster,objective]=entry;
  const deck=createAIDeck(faction,{roster:preparedRoster,name:title});
  const roster=sanitizeRoster(preparedRoster,deck);
  const chapter=Math.floor(number/6)+1,index=number%6+1,boss=index===6;
  const skill=Number(Math.min(.96,.32+number*.021+(boss?.035:0)).toFixed(3));
  const id='forge-'+String(number+1).padStart(2,'0');
  const relics=chapter>=4?(faction==='Helions'?['swarm_instinct']:faction==='Aesir'?['arcane_battery']:['anti_armor_rounds']):[];
  const tactics=chapter>=4?(formation==='ambush'?['forced_march']:['bodyguard']):[];
  const unlockedTroops=[...new Set([
    ...Object.entries(CAMPAIGN_UNLOCKS).filter(([key])=>Number(key.slice(6))<=number+1).map(([,key])=>key),
    ...roster.map(r=>r.type).filter(key=>Object.values(CAMPAIGN_UNLOCKS).includes(key))
  ])];
  const aiStyle=['early_combos','sustained_upgrades','defensive_evolution','legendary_army'][number%4];
  const opponent={name,faction,deck,skill,difficulty:skill,formation,roster,relics,tactics,unlockedTroops,aiStyle};
  return Object.freeze({id,number:number+1,chapter,index,title,theme:CAMPAIGN_CHAPTERS[chapter-1].theme,
    boss,objective,rewards:{cards:boss?12:6,dust:boss?40:20,roundCards:3},replayRewards:{cards:2,dust:5,roundCards:3},
    unlockTroop:CAMPAIGN_UNLOCKS[id]||null,prerequisite:number?'forge-'+String(number).padStart(2,'0'):null,
    opponent,deck,aiFaction:faction,difficulty:skill,aiStyle,startingRoster:roster});
}));
export const MISSIONS = CAMPAIGN_MISSIONS;

export function getMission(id) {
  const alias=/^c([1-5])m([1-6])$/i.exec(String(id));
  if (alias) id='forge-'+String((Number(alias[1])-1)*6+Number(alias[2])).padStart(2,'0');
  return CAMPAIGN_MISSIONS.find(m=>m.id===id)||null;
}
const missionProgress = progress => progress?.campaign?.missions || progress?.missions || {};
const completed = p => !!p && (p.completed===true || Number(p.stars)>0);
export function missionAccessible(id,progress) {
  const mission=getMission(id);if (!mission) return false;
  return !mission.prerequisite || completed(missionProgress(progress)[mission.prerequisite]);
}
export function nextMission(progress) {
  const records=missionProgress(progress);
  return CAMPAIGN_MISSIONS.find(m=>!completed(records[m.id])&&missionAccessible(m.id,progress))||null;
}
export function campaignCompletion(progress) {
  const records=missionProgress(progress);
  const count=CAMPAIGN_MISSIONS.filter(m=>completed(records[m.id])).length;
  const stars=CAMPAIGN_MISSIONS.reduce((sum,m)=>sum+Math.max(0,Math.min(3,Number(records[m.id]?.stars)||0)),0);
  return {completed:count,total:30,stars,maxStars:90,percent:Math.round(count/30*100),endlessUnlocked:count===30};
}
export function missionStars({won,lives=0}={}) {
  if (!won) return 0;
  return lives>=3 ? 3 : lives>=2 ? 2 : 1;
}
export function unlocksForMission(id) {const mission=getMission(id);return mission?.unlockTroop?[mission.unlockTroop]:[];}

/** Both sides begin a campaign with an actual deployed army. Without this,
 * a prepared boss plus three draft cards fights a player's three-card army.
 * Starting battle ranks are scenario preparation, independent of Forge tiers. */
export function playerStartingRoster(faction,mission,deck) {
  if(!mission)return [];
  const chapter=Math.max(1,Math.min(6,mission.chapter||1));
  deck=deck?.faction===faction?deck:STARTER_DECKS.find(item=>item.faction===faction);
  const types=deck?.troops;
  if(!types)return [];
  const tankRank=chapter>=5?3:chapter>=3?2:1;
  const damageRank=chapter>=6?3:chapter>=4?2:1;
  const roster=[{type:types[0],count:1,lvl:tankRank},{type:types[1],count:1,lvl:damageRank}];
  if(chapter>=2 || mission.number===1 || mission.boss)roster.push({type:types[2],count:1,lvl:chapter>=5?2:1});
  if(chapter>=3)roster.push({type:types[3],count:1,lvl:chapter>=5?2:1});
  if(chapter>=6)roster.push({type:types[4],count:1,lvl:2});
  return sanitizeRoster(roster,deck);
}

export function createEndlessMission(stage=1) {
  stage=Math.max(1,Math.min(10000,Math.floor(Number(stage)||1)));
  const templates=[CAMPAIGN_MISSIONS[24],CAMPAIGN_MISSIONS[26],CAMPAIGN_MISSIONS[29],CAMPAIGN_MISSIONS[27],CAMPAIGN_MISSIONS[23]];
  const template=templates[(stage-1)%templates.length];
  // Difficulty raises ranks and rotates synergies without adding independent bodies.
  const deck={...template.opponent.deck,id:'ai-endless-'+stage,name:'Crucible '+stage,troops:[...template.opponent.deck.troops]};
  const roster=sanitizeRoster(deck.troops.map((type,index)=>({type,count:1,lvl:Math.min(3,(template.opponent.roster.find(row=>row.type===type)?.lvl||1)+Math.floor(stage/5))})),deck);
  const formation=['protected_backline','wide','spearhead','ambush'][(stage-1)%4];
  const skill=Math.min(.985,.9+stage*.004);
  return {id:'endless-'+stage,stage,number:30+stage,chapter:6,index:stage,title:'Crucible Challenge '+stage,
    theme:template.theme,boss:stage%5===0,objective:'Defeat rotating elite compositions before Crucible pressure begins after '+Math.round(Math.max(8000,60000-stage*450)/1000)+' seconds.',
    prerequisite:'forge-30',rewards:{cards:stage%5===0?2:1,dust:stage%5===0?15:10},replayRewards:{cards:1,dust:5},unlockTroop:null,
    deck,aiFaction:template.aiFaction,difficulty:skill,startingRoster:roster,
    pressure:{startsAfterMs:Math.max(8000,60000-stage*450),intervalMs:Math.max(600,3000-stage*12),damage:1+Math.floor((stage-1)/30)},
    opponent:{...template.opponent,deck,name:template.opponent.name+' '+stage,roster,formation,skill,difficulty:skill,unlockedTroops:Object.values(CAMPAIGN_UNLOCKS)}};
}

/** Endless raises urgency after tactical AI/army strength reaches its bounded
 * ceiling. Pressure is a declared mission hazard, not hidden enemy HP buffs. */
export function prepareBattle(st,mission,now=st.field?.startedAt||0) {
  if(!mission?.stage||!st.field)return;
  const pressure=mission.pressure||createEndlessMission(mission.stage).pressure;
  st.field.endlessPressure={stage:mission.stage,p:0,nextAt:now+pressure.startsAfterMs,
    intervalMs:pressure.intervalMs,damage:pressure.damage,startsAfterMs:pressure.startsAfterMs};
}
export function tickCampaignHazards(st,now) {
  const pressure=st.field?.endlessPressure;
  if(!pressure||now<pressure.nextAt)return;
  for(const u of st.field.units||[])if(u.hp>0&&u.p===pressure.p&&!u.illusion){u.hp-=pressure.damage;u.statusShockUntil=Math.max(u.statusShockUntil||0,now+500);}
  pressure.nextAt=now+pressure.intervalMs;
}

const fronts=new Set(['gravitytitan','breachram','huskeater','scentstalker','luremaw','vguard','miner','shieldcap','blade','guardian','golem','hellspawn','defiler','blood','viper','burrower','siphonleech']);
const support=new Set(['bunkertrooper','soulshepherd','medic','wardmaker','architect','matron','carrion','signalhawk','chronoweaver','miragewarden','hiveherald']);
const splash=new Set(['vrocket','storm','defiler','blood']);
const assassins=new Set(['scentstalker','miner','blade','viper','burrower']);
const tanks=new Set(['gravitytitan','breachram','huskeater','vguard','guardian','golem','shieldcap','defiler']);
const swarm=new Set(['hellspawn','matron','hiveherald']);
const countMatching=(roster,keys)=>(roster||[]).reduce((sum,r)=>sum+(keys.has(r.type)?Math.max(1,Number(r.count)||1):0),0);
const skillFor = value => typeof value==='number' ? Math.max(0,Math.min(1,value)) : ({easy:.4,normal:.65,medium:.65,hard:.9,expert:.98}[value]??.65);
export const AI_PLAYSTYLES=Object.freeze({
  early_combos:{name:'First Sparks',description:'Assembles Basic partnerships and attacks early.',partner:1.4,upgrade:.6,evolution:.7,enhancement:.9},
  sustained_upgrades:{name:'Veteran Core',description:'Develops a reliable core and keeps enough bodies on the field.',partner:1,upgrade:1.3,evolution:1,enhancement:1},
  defensive_evolution:{name:'Living Fortress',description:'Builds a durable frontline with defensive specializations.',partner:.9,upgrade:1,evolution:1.35,enhancement:1.2},
  legendary_army:{name:'Legendary Forge',description:'Prepares upgraded partners for Legendary combinations.',partner:1.05,upgrade:1.5,evolution:1.15,enhancement:1.1}
});
export function resolveAIPlaystyle(context={}){
  const selected=context.aiStyle||context.playstyle;
  if(AI_PLAYSTYLES[selected])return selected;
  const identity=String(context.name||context.opponentName||'Veteran Core');
  let value=0;for(const char of identity)value=(value*31+char.charCodeAt(0))>>>0;
  return Object.keys(AI_PLAYSTYLES)[value%4];
}
const allCombos=(roster,enhancements=[])=>['Aesir','Helions','Vanir'].flatMap(faction=>comboStatus(roster,faction,enhancements));

/** Selects an index from the actual issued pack. The server and local AI use the
 * existing game's evaluator plus targeted support/formation/upgrade scoring. */
export function scoreAIDraft(card,context={},hooks={}) {
  const mine=context.myRoster||[],enemy=context.enemyRoster||[];
  let score=Number(hooks.evaluateDraftCard?.(card,mine,enemy,context.myRelics||[],context.enemyRelics||[])?.score)||0;
  const styleKey=resolveAIPlaystyle(context),style=AI_PLAYSTYLES[styleKey];
  const kind=card.type==='special'?card.special:card.type,key=card.for||card.key;
  const own=mine.find(r=>r.type===key&&r.count>0),bodies=mine.reduce((sum,r)=>sum+Math.max(0,Number(r.count)||0),0);
  const mineFront=countMatching(mine,fronts),mineSwarm=countMatching(mine,swarm),mineSupports=countMatching(mine,support);
  const enemyFront=countMatching(enemy,fronts),enemySwarm=countMatching(enemy,swarm),enemyTanks=countMatching(enemy,tanks);
  const enemySplash=countMatching(enemy,splash),enemyAssassins=countMatching(enemy,assassins);
  if (card.type==='troop') {
    if(context.deck&&!context.deck.troops.includes(card.key))return -1000;
    if (!hooks.evaluateDraftCard) {score+=fronts.has(card.key)&&mineFront<2?3:0;score+=splash.has(card.key)&&enemySwarm>=2?4:0;score+=assassins.has(card.key)&&countMatching(enemy,support)>=1?3:0;}
    if (card.key==='railbreaker'||card.key==='marksman') score+=enemyTanks*2.1-(enemySwarm>=2?2:0);
    if (card.key==='signalhawk') score+=(mine.length>=2?1.5:-2)+(enemy.some(r=>r.type==='burrower')?2:0);
    if (card.key==='chronoweaver') score+=(mine.length>=2?2:-2)+(enemyFront>=3?1:0);
    if (card.key==='miragewarden') score+=enemyAssassins*1.5+mineSupports*.5-enemySplash;
    if (card.key==='siphonleech') score+=(enemyFront>0?1.5:0)-(enemy.some(r=>r.type==='carrion')?2:0);
    if (card.key==='hiveherald') score+=mineSwarm>=2?3.5:-2;
    if (card.key==='scentstalker'&&enemy.some(r=>r.type==='medic'||r.type==='wardmaker'))score+=4;
    if (card.key==='flakgunner'&&enemy.some(r=>r.type==='vrocket'))score+=4;
    if (card.key==='bunkertrooper')score+=mine.some(r=>COMBAT_ROLES.ranged.includes(r.type))?2:-2;
    if (card.key==='huskeater'&&mineSwarm)score+=2;
    if (card.key==='soulshepherd')score+=mineFront>0?2:-2;
    if (card.key==='eclipseweaver'&&enemy.some(r=>COMBAT_ROLES.ranged.includes(r.type)))score+=2;
    if (support.has(card.key)&&mineSupports>=2) score-=3;
    if (tanks.has(card.key)&&countMatching(mine,tanks)>=2)score-=5;
    score+=.15; // prefer a useful body over unrelated special cards
  } else if (kind==='upgrade') {
    score+=own?2+Math.min(3,Number(own.count)||1)*.75+((own.lvl||1)===2?2:0):-10;
    if(own)score+=2*style.upgrade;
  } else if(kind==='evolution'){
    score+=own&&!context.evolutions?.[key]?3*style.evolution:-12;
    if(own&&(own.lvl||1)===1)score+=1.25;
    if(styleKey==='defensive_evolution'&&['vguard','shieldcap','guardian','wardmaker','golem','architect','defiler','carrion','medic'].includes(key))score+=2;
    if(styleKey==='defensive_evolution'&&['shield-pulse','counter-shield','shield-on-hit','heal-pulse','triage','many-mirrors','wide-time','strong-time','counter'].includes(evolutionFor(key,card.path)?.signature))score+=3;
    if(context.evolutions?.[key])score-=8;
  } else if(kind==='combo'){
    const combo=allCombos(mine,context.comboEnhancements).find(combo=>combo.id===card.key);
    score+=combo&&!combo.missing?.length?3.5*style.enhancement:-12;
    if((context.comboEnhancements||[]).includes(card.key))score-=12;
  } else if (card.type==='formation') {
    if (card.key==='wide') score+=enemySplash>=1?3:0;
    if (card.key==='spearhead') score+=countMatching(mine,tanks)>=2?2:0;
    if (card.key==='protected_backline') score+=mineSupports>=1&&enemyAssassins>=1?3:0;
    if (card.key==='ambush') score+=countMatching(mine,assassins)>=2?3:0;
    if (card.key===context.formation) score-=3;
  } else if (card.type==='relic') {
    if (card.key==='swarm_instinct') score+=mineSwarm>=2?3:-2;
    if (card.key==='arcane_battery') score+=mine.some(r=>['wardmaker','architect','storm','chronoweaver'].includes(r.type))?2:-2;
    if (card.key==='anti_armor_rounds') score+=enemyTanks>=2?2.5:0;
    if ((context.myRelics||[]).includes(card.key)) score-=4;
  } else if (card.type==='tactic') {
    if (card.key==='bodyguard') score+=mineSupports&&enemyAssassins?2:0;
    if (card.key==='sabotage') score+=enemyTanks>=2?2:0;
    if ((context.myTactics||[]).includes(card.key)) score-=4;
  }
  // A partnership is scored by actual combo requirements, rather than the
  // legacy 'best with' text. Only issued cards are ever considered.
  const before=allCombos(mine,context.comboEnhancements),next=mine.map(r=>({...r}));
  if(kind==='troop'){const entry=next.find(r=>r.type===key);if(entry)entry.count++;else next.push({type:key,count:1,lvl:1});}
  else if(own&&(kind==='upgrade'||kind==='evolution')){const entry=next.find(r=>r.type===key);entry.lvl=kind==='upgrade'?Math.min(3,(entry.lvl||1)+1):Math.max(2,entry.lvl||1);}
  if(['troop','upgrade','evolution'].includes(kind)){
    for(const combo of allCombos(next,context.comboEnhancements)){
      const prior=before.find(value=>value.id===combo.id);if(!prior)continue;
      if((prior.missing?.length||0)>0&&!combo.missing?.length)score+=4.5*style.partner;
      else if((combo.missing?.length||0)<(prior.missing?.length||0))score+=1.1*style.partner;
      if(!combo.missing?.length&&(combo.level||0)>(prior.level||0))score+=2.1*style.upgrade;
    }
  }
  // Recognize opposing engines and choose readable counters while keeping an
  // army that can fight before investing in expensive developments.
  const enemyEngines=allCombos(enemy,context.enemyComboEnhancements).filter(combo=>!combo.missing?.length);
  if(kind==='troop'||kind==='upgrade'||kind==='evolution')for(const combo of enemyEngines){
    if(combo.units.includes('vrocket')&&assassins.has(key))score+=2;
    if(combo.units.includes('storm')&&assassins.has(key))score+=1.5;
    if(combo.units.includes('blood')&&['guardian','runebinder','suppressor','emp','vrocket','storm'].includes(key))score+=1.5;
    if(combo.units.includes('matron')&&splash.has(key))score+=2;
    if(combo.units.includes('golem')&&['railbreaker','emp','marksman'].includes(key))score+=1.5;
  }
  if(kind==='troop'){
    if(mineFront===0)score+=fronts.has(key)?6:-3;
    if(mineSupports>=Math.max(1,bodies/2)&&support.has(key))score-=3;
    if(styleKey==='defensive_evolution'&&tanks.has(key))score+=1.5;
    if(styleKey==='early_combos'&&assassins.has(key))score+=.8;
  }else if(['upgrade','evolution','combo'].includes(kind)&&bodies<3)score-=3;
  if(!mineFront&&kind!=='troop')score-=3;
  if(styleKey==='legendary_army'&&kind==='upgrade'&&(own?.lvl||1)===2)score+=2;
  return score;
}

export function chooseAIDraft(pack,context={},rng=Math.random,hooks={}) {
  if (!Array.isArray(pack)||!pack.length) return -1;
  const skill=skillFor(context.difficulty??context.skill);
  const ranked=pack.map((card,index)=>({index,score:scoreAIDraft(card,context,hooks)})).sort((a,b)=>b.score-a.score||a.index-b.index);
  // Believable occasional mistakes use a seeded RNG, never invent a draft card.
  if (ranked.length>1 && rng()<(1-skill)*.32) return ranked[Math.min(ranked.length-1,1+Math.floor(rng()*(ranked.length-1)))].index;
  const best=ranked.filter(r=>Math.abs(r.score-ranked[0].score)<.05);
  return best[Math.min(best.length-1,Math.floor(rng()*best.length))].index;
}
export const AI_NAMES=Object.freeze(['IronWarden','AshenWolf','FrostRanger','CrimsonVale','SteelHawk']);
export function practiceOpponent(mmr=1200,rng=Math.random) {
  const rating=Math.max(100,Math.round(Number(mmr)||1200));
  const faction=['Vanir','Aesir','Helions'][Math.min(2,Math.floor(rng()*3))];
  const archetypes={Vanir:[['vguard','marksman','suppressor','vrocket','medic'],['vguard','marksman','railbreaker','signalhawk','medic']],Aesir:[['guardian','phaser','storm','runebinder','wardmaker'],['blade','storm','runebinder','chronoweaver','wardmaker']],Helions:[['hellspawn','roach','defiler','spitter','blood'],['roach','viper','burrower','defiler','carrion']]};
  const keys=archetypes[faction][rating>=1400?1:0];
  const deck=createAIDeck(faction,{roster:keys.map(type=>({type,count:1}))});
  return {name:AI_NAMES[Math.min(AI_NAMES.length-1,Math.floor(rng()*AI_NAMES.length))],isAI:true,
    estimatedMmr:Math.max(100,rating+Math.round((rng()-.5)*120)),difficulty:Math.max(.35,Math.min(.95,.55+(rating-1200)/2000)),
    faction,deck,aiStyle:Object.keys(AI_PLAYSTYLES)[Math.min(3,Math.floor(rng()*4))],ranked:false};
}
