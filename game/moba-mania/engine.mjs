import { activateSite, inCurrent } from './waypoints.mjs';
import { signalTeam } from './signals.mjs';
import { link } from './combinations.mjs';
import { nextPack, bless, blessed, campAttack, regiment, raiseBanner, skybreaker, skyStorm } from './wilds.mjs';
import { HEROES, DIFFICULTIES, WORLD, RULES, lanePoint, segmentDistance, xpToNextLevel, beastScaling } from './data.mjs';
import { initHorde, limit as hordeLimit, tuneHordeSkill, resolveLanding, tickHorde, tickGoblin, hordeDeath, hordeAttack, hordeDefense, hordeHit, castHorde, isCharge, hordeBotAim } from './grubnak.mjs';
import { FRONTIER_HEROES } from './hero-frontier-data.mjs';
import { castFrontierSkill, frontierBotAim } from './hero-frontier.mjs';
import { castHeroSkill, botSkillAim } from './hero-skills.mjs';
import { prismPlacement, refractPrismBolt, tickPrismPylon } from './prism.mjs';
import { ITEMS, sell, itemBonus, purchaseState, killRewardBonus, modifyItemStatus } from './items.mjs';
import { chooseRiverFight, answerSwarm, riverJob, sidestepWarning, makeMetrics, canSee, updateVision, scoutJungle, strength, assignTeamJobs, nextBuildItem, chooseBotTalent, isExpansionHero, expansionBotAim, expansionTargetBias, expansionBotMovement } from './strategy.mjs';
import { serializeGame, restoreGame } from './save-state.mjs';
import { avertLethal, onCast, onDamage, onHeal, onShield, onKill, onItemKill, onSummon, tickProgression, scheduleImpact, interruptGreatSilence } from './progression.mjs';
import { initExpansionHero, adjustExpansionAbility, castExpansionSkill, resolveExpansionImpact, tickExpansionDevice, tickExpansionHero, tickExpansion, expansionAttackPreview, prepareExpansionAttack, expansionProjectileDamage, onExpansionProjectileHit, onExpansionHealthLoss, onExpansionKill, onExpansionDeath, cancelExpansionChannel } from './hero-expansion.mjs';
import { selectTimeWardTarget, onSolsticeAbsorb, onSolsticeHealthLoss, clearSolsticeWard, solsticeDamageFactor } from './solstice-runtime.mjs';
import { initResonanceHero, adjustResonanceAbility, castResonanceSkill, resolveResonanceImpact, onResonanceDamage, onResonanceProjectileHit, tickResonanceHero, tickResonance, onResonanceDeath } from './resonance-heroes.mjs';

const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));
const dist=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const lerp=(a,b,t)=>a+(b-a)*t;
const structure=u=>u.kind==='tower'||u.kind==='core';
const hostile=(a,b)=>a.team!==b.team && b.alive;
const COLORS={physical:'#fff1cf',magic:'#86d8ff',fire:'#ff9e5b',poison:'#a9ee78',heal:'#98f2b8',shield:'#beccff'};
const COMBAT_COLORS={steel:'#ffe8b5',fire:'#ff9948',arcane:'#69cfff',nature:'#8fe69a',poison:'#b0e86b',holy:'#ffa8d6',frost:'#9deaff',violet:'#bf97ff',stone:'#d7b68c',copper:'#e6a261',tide:'#8fe1ce',ivory:'#f4efdc',time:'#e7b951',magnet:'#ec727e',resonance:'#ffc89c'};
const HERO_THEMES={grubnak:'copper',arc:'arcane',dragon:'fire',druid:'nature',angel:'holy',ranger:'poison',bulwark:'violet',ember:'fire',seraph:'frost',rivet:'copper',brinehook:'tide',vela:'ivory',solstice:'time',ferrite:'magnet',cadence:'resonance',mirelle:'nature',knell:'copper',zephyr:'tide',prism:'violet'};
const PRESENTATION_TYPES=new Set(['ground-mark','structure-collapse','summon-arrive','summon-depart','beast-capture','reward-gold','reward-item','reward-level']);
const effectPool=type=>type==='combat-burst'?'burst':PRESENTATION_TYPES.has(type)?'presentation':'spell';
const movementStatus=layers=>{
  const strongest=layers.reduce((best,s)=>(s.factor||0)>(best.factor||0)?s:best,layers[0]);
  return {...strongest,layers,remaining:Math.max(...layers.map(s=>s.remaining)),factor:Math.max(...layers.map(s=>s.factor||0)),
    attack:Math.max(...layers.map(s=>s.attack||0)),frost:layers.some(s=>s.frost)};
};
const guardStatus=layers=>{
  const strongest=layers.reduce((best,layer)=>layer.factor<best.factor?layer:best,layers[0]);
  return {...strongest,layers,remaining:Math.max(...layers.map(layer=>layer.remaining))};
};
const hasMovement=move=>Math.hypot(Number(move?.x)||0,Number(move?.y)||0)>.05;

/** Deterministic, DOM-free battle simulation; all durations are seconds. */
export class Game {
  constructor({hero='arc',difficulty='normal',seed=Date.now(),teams=null,soloDraft=null}={}) {
    this.difficulty=DIFFICULTIES[difficulty]?difficulty:'normal';
    this.seed=Number(seed)>>>0||1; this.randomState=this.seed;
    this.time=0; this.paused=false; this.winner=null; this.units=[]; this.projectiles=[];
    this.effects=[]; this.texts=[]; this.events=[]; this.zones=[]; this.nextId=1; this.eventId=1;
    this.stats={kills:[0,0],towers:[0,0],beasts:[0,0],damage:[0,0]};
    this.waveIn=RULES.firstWave; this.waveNumber=0; this.beastIn=RULES.firstBeast; this.beastIndex=0;
    this.teamPlans=[{type:'lanes',lane:1,until:20},{type:'lanes',lane:1,until:20}];
    this.planIn=1; this.order=null; this.aim={x:600,y:1100}; this.moveTarget=null;this.attackOrder=null;this.attackHeld=false;
    this.campStates=WORLD.camps.map(c=>({...c,respawnIn:0,spawned:false,scoutedEmptyUntil:[0,0]}));
    this.grid=new Map(); this.navCache=new Map();
    this.lastSeen=[{},{}];this.assignments=[{},{}];this.pendingBeastChoice=null;this.scheduledImpacts=[];this.progressionDepth=0;
    if(teams){
      this.online=true;this.humanControls=new Map();this.teamOrders=[null,null];this.pendingBeastChoices=[null,null];
    }
    const rosters=teams||this.soloRosters(hero,soloDraft);
    for(let team=0;team<2;team++) {
      const base=WORLD.bases[team];
      this.addUnit('core',team,base.x,base.y,{r:48,hp:7200,range:290,damage:90,attackRate:1.15,name:team?'Rose Crystal':'Azure Crystal'});
      for(let lane=0;lane<3;lane++)for(let tier=0;tier<2;tier++) {
        const p=lanePoint(lane,team?1-(tier===0?.31:.13):(tier===0?.31:.13));
        this.addUnit('tower',team,p.x,p.y,{r:28,hp:tier===0?5200:6500,range:270,damage:tier===0?82:98,attackRate:1.05,lane,tier,name:WORLD.lanes[lane].name+' '+(tier?'inner':'outer')+' tower'});
      }
      const roster=rosters[team];
      const jungleSlot=roster.findIndex(id=>HEROES[id].aiRole==='jungler'||id==='druid'||id==='ranger'||id==='ember');
      roster.forEach((id,slot)=> {
        const h=this.makeHero(id,team,slot,!this.online&&team===0&&slot===0);
        h.role=slot===jungleSlot?'jungler':HEROES[id].aiRole==='support'||id==='angel'?'support':'laner';
        if(h.isPlayer){this.player=h;this.playerId=h.id;}
      });
    }
    for(const camp of this.campStates)this.spawnCamp(camp);
    this.rebuildGrid();
    this.announce('Protect your crystal. Break a lane, then destroy theirs.','start');
  }
  soloRosters(hero,draft=null){
    const chosen=HEROES[hero]?hero:'arc';
    const partners={grubnak:['cadence','prism'],arc:['dragon','druid'],dragon:['angel','ranger'],druid:['bulwark','seraph'],angel:['dragon','ember'],ranger:['bulwark','seraph'],bulwark:['arc','ember'],ember:['bulwark','angel'],seraph:['bulwark','ranger'],rivet:['brinehook','solstice'],brinehook:['vela','angel'],vela:['brinehook','solstice'],solstice:['dragon','rivet'],ferrite:['cadence','ranger'],cadence:['ferrite','vela'],mirelle:['knell','zephyr'],knell:['prism','mirelle'],zephyr:['prism','knell'],prism:['zephyr','mirelle']};
    const allies=[chosen,...(partners[chosen]||Object.keys(HEROES).filter(id=>id!==chosen).slice(0,2))];
    const pool=Object.keys(HEROES).filter(id=>!allies.includes(id));
    // A seeded shuffle drafts distinct opposing heroes; Impossible adds one extra opponent.
    for(let i=pool.length-1;i>0;i--){const j=Math.floor(this.random()*(i+1));[pool[i],pool[j]]=[pool[j],pool[i]];}
    const enemies=[],enemyCount=DIFFICULTIES[this.difficulty].enemyHeroes||3;
    for(const roles of [['bulwark','dragon','seraph','brinehook','ferrite','knell','grubnak'],['ranger','ember','arc','vela','zephyr','prism'],['angel','druid','seraph','solstice','rivet','cadence','mirelle']]){
      const selected=pool.find(id=>!enemies.includes(id)&&roles.includes(id)&&!(id==='druid'&&enemies.includes('arc')));
      if(selected)enemies.push(selected);
    }
    for(const id of pool)if(enemies.length<enemyCount&&!enemies.includes(id)&&!(['arc','druid'].includes(id)&&enemies.some(h=>['arc','druid'].includes(h))))enemies.push(id);
    for(const id of pool)if(enemies.length<enemyCount&&!enemies.includes(id))enemies.push(id);
    // Solo-only overrides leave the local player in seat 0. Reserve explicit
    // picks first, then fill vacancies with the original seeded draft.
    if(Array.isArray(draft)){
      const defaults=[...allies.slice(1),...enemies],used=new Set([chosen]);
      const picks=defaults.map((_,i)=>{
        const id=draft[i];
        if(typeof id!=='string'||!Object.hasOwn(HEROES,id)||used.has(id))return null;
        used.add(id);return id;
      });
      for(let i=0;i<picks.length;i++)if(!picks[i]){
        const id=[defaults[i],...defaults,...pool].find(key=>!used.has(key));
        used.add(id);picks[i]=id;
      }
      return [[chosen,...picks.slice(0,2)],picks.slice(2)];
    }
    return [allies,enemies];
  }
  controlFor(hero){return this.humanControls?this.humanControls.get(hero?.id):this;}
  setHumanControl(hero,human){
    if(!this.humanControls||hero?.kind!=='hero'||!this.units.includes(hero))return false;
    if(hero.isPlayer===human)return false;
    cancelExpansionChannel(this,hero);
    if(human)this.humanControls.set(hero.id,{aim:null,moveTarget:null,attackOrder:null,attackHeld:false,input:{}});
    this.cancelPlayerOrder(hero);
    if(!human)this.humanControls.delete(hero.id);
    hero.isPlayer=human;hero.bot=!human;hero.thinkIn=0;hero.recallIn=0;hero.brain={};
    return true;
  }
  teamOrder(team){return this.online?this.teamOrders[team]:team===0?this.order:null;}
  beastChoice(team){return this.online?this.pendingBeastChoices[team]:team===0?this.pendingBeastChoice:null;}
  setBeastChoice(team,choice){
    if(this.online)this.pendingBeastChoices[team]=choice;
    else if(team===0)this.pendingBeastChoice=choice;
  }
  random(){let x=this.randomState;x^=x<<13;x^=x>>>17;x^=x<<5;this.randomState=x>>>0;return this.randomState/4294967296;}
  serialize(){return serializeGame(this);}
  static restore(snapshot){return restoreGame(Game,snapshot);}
  canSee(team,unit){return canSee(this,team,unit);}
  visionSources(team){return this.units.filter(u=>u.alive&&u.team===team&&!u.noVision).map(u=>({x:u.x,y:u.y,r:u.kind==='hero'?580:structure(u)?520:u.kind==='summon'?360:u.siege?430:300}));}
  pointVisible(team,x,y){
    return this.units.some(u=>{
      if(!u.alive||u.team!==team||u.noVision)return false;
      const r=u.kind==='hero'?580:structure(u)?520:u.kind==='summon'?360:u.siege?430:300;
      return (x-u.x)**2+(y-u.y)**2<=r*r;
    });
  }
  lastHitDamage(attacker,target){
    if(!attacker?.alive||!target?.alive||attacker.team===target.team||this.isProtected(target))return 0;
    let value=expansionAttackPreview(this,attacker)*this.heroDamageMultiplier(attacker,target);
    if(structure(target)){
      if(attacker.kind==='footman'||attacker.kind==='archer')value*=.32;
      if(attacker.kind==='summon')value*=.22;
      value*=.55+Math.min(.45,this.time/600*.45);
      if(target.kind==='core')value*=1-this.units.filter(u=>u.alive&&u.kind==='tower'&&u.tier===1&&u.team===target.team).length*.22;
    }
    if(['bulwark','angel'].includes(attacker.heroId)&&['footman','archer','camp'].includes(target.kind))value*=1.65;
    if(target.team===-1)value*=1+this.bonus(attacker,'jungleDamage');
    if(attacker.horde)value*=hordeAttack(this,attacker);
    if(target.horde||target.subtype==='goblin')value*=hordeDefense(this,target);
    if(blessed(target,'golem',this.time))value*=.88;
    if(blessed(attacker,'skybreaker',this.time))value*=1.15;
    if(attacker.regiment==='siege'&&structure(target))value*=2.7;
    if(target.status.guard)value*=target.status.guard.factor;
    return Math.max(0,value-(target.shield||0));
  }
  progressionHook(fn,...args){if(this.progressionDepth)return;this.progressionDepth++;try{fn(this,...args);}finally{this.progressionDepth--;}}
  resolveHeroImpact(hero,impact){return resolveLanding(this,hero,impact)||resolveResonanceImpact(this,hero,impact)||resolveExpansionImpact(this,hero,impact);}
  expansionSummonCreated(hero,summon,index=0){this.progressionHook(onSummon,hero,summon,index);}
  addUnit(kind,team,x,y,opts={}) {
    const u={id:this.nextId++,kind,team,x,y,r:12,hp:100,maxHp:100,mana:0,maxMana:0,alive:true,angle:team?Math.PI:0,
      moving:false,attackAnim:0,attackTimer:.1,status:{},shield:0,shieldTime:0,level:1,speed:120,range:42,damage:20,attackRate:1,
      lane:1,targetId:null,vx:0,vy:0,splashIn:0,deathTime:0,...opts};
    u.maxHp=opts.maxHp??u.hp;u.maxMana=opts.maxMana??u.mana;
    this.units.push(u);return u;
  }
  makeHero(heroId,team,slot,isPlayer=false){
    const def=HEROES[heroId],well=WORLD.bases[team].well;
    const h=this.addUnit('hero',team,well.x+(team?-1:1)*(slot===0?45:slot===3?-60:-20),well.y+[0,-77,77,0][slot],{heroId,name:isPlayer?def.name:def.name+' · '+(team?'Rose':'Azure'),
      hp:def.hp,mana:def.mana,speed:def.speed,range:def.range,damage:def.damage,attackRate:def.attackRate,r:17,
      isPlayer,bot:!isPlayer,slot,lane:slot===0||slot===3?1:slot===1?0:2,role:slot===2?'jungler':heroId==='angel'?'support':'laner',
      xp:0,xpNext:xpToNextLevel(1),level:1,cooldowns:[0,0,0,0],talents:{},kills:0,deaths:0,assists:0,gold:0,goldEarned:0,items:[],lastGoldGain:null,shopIn:1,respawnIn:0,aiState:'departing',
      thinkIn:this.random()*.25,brain:{},lastDamageAt:-100,contributors:{},supportContributors:{},supporters:{},combatTargets:{},metrics:makeMetrics(),streak:0,evolution:{},recallIn:0,baseHp:def.hp,baseMana:def.mana});
    if(heroId==='grubnak')initHorde(h);
    initExpansionHero(h);initResonanceHero(h);return h;
  }
  bonus(hero,key){
    if(!hero?.heroId)return 0;
    let value=itemBonus(hero,key);for(const t of HEROES[hero.heroId].talents){const selected=t.choices.find(c=>c.id===hero.talents[t.level]);value+=selected?.bonuses?.[key]||0;}
    return value;
  }
  getAbility(hero,slot){
    const raw=HEROES[hero?.heroId]?.abilities[slot];if(!raw)return null;
    let radius=raw.radius*(1+this.bonus(hero,'area')),range=raw.range*(1+this.bonus(hero,'range')+this.bonus(hero,'abilityRange'));
    if(raw.id==='flame-ring')radius*=1+this.bonus(hero,'flameRadius');
    if(raw.id==='stun-bomb')radius*=1+this.bonus(hero,'bombRadius');
    if(raw.id==='royal-quake')radius*=1+this.bonus(hero,'quakeRadius');
    if(raw.id==='glacial-sweep'){radius*=1+this.bonus(hero,'sweepRadius');range*=1+this.bonus(hero,'sweepRadius');}
    if(raw.id==='northern-inspire')radius*=1+this.bonus(hero,'inspireArea');
    if(raw.id==='rampart-rush')range*=1+this.bonus(hero,'rushDistance');
    if(raw.id==='cinder-dash'||raw.id==='flicker-strike')range*=1+this.bonus(hero,'dashDistance');
    if(hero.horde)return tuneHordeSkill(this,hero,{...raw,range,radius,cooldown:raw.cooldown*(1-Math.min(.5,this.bonus(hero,'cooldown')))});
    return adjustResonanceAbility(this,hero,adjustExpansionAbility(this,hero,{...raw,range,radius,cooldown:raw.cooldown*(1-Math.min(.5,this.bonus(hero,'cooldown')))}));
  }
  availableTalents(hero){return HEROES[hero?.heroId]?.talents.filter(t=>t.level<=hero.level&&!hero.talents[t.level])||[];}
  chooseTalent(hero,tierLevel,choiceId){
    if(!hero?.heroId||hero.level<tierLevel||hero.talents[tierLevel]||this.winner!==null)return false;
    const t=HEROES[hero.heroId].talents.find(t=>t.level===tierLevel),choice=t?.choices.find(c=>c.id===choiceId);if(!choice)return false;
    const oldHp=hero.maxHp,oldMana=hero.maxMana;hero.talents[tierLevel]=choiceId;this.refreshStats(hero);
    hero.hp=Math.min(hero.maxHp,hero.hp+hero.maxHp-oldHp);hero.mana=Math.min(hero.maxMana,hero.mana+hero.maxMana-oldMana);
    this.effect('level',hero.x,hero.y,52,HEROES[hero.heroId].color,.75);
    if(hero.isPlayer)this.announceFor(hero,choice.name+' learned.','talent');return true;
  }
  refreshStats(hero){
    if(hero.horde)hero.horde.cap=hordeLimit(this,hero);
    const def=HEROES[hero.heroId];hero.maxHp=Math.round((def.hp+(hero.level-1)*62)*(1+this.bonus(hero,'hp')));
    hero.maxMana=Math.round((def.mana+(hero.level-1)*18)*(1+this.bonus(hero,'mana')));
    hero.damage=(def.damage+(hero.level-1)*4.2)*(1+this.bonus(hero,'damage'))*(1+this.bonus(hero,'basicDamage'));
    hero.range=def.range*(1+this.bonus(hero,'range')+this.bonus(hero,'basicRange'))*(1+(hero.status.steadyAim?.rangeBonus||0));hero.speed=def.speed*(1+this.bonus(hero,'speed'));
    hero.attackRate=def.attackRate/(1+this.bonus(hero,'attackSpeed'));
  }
  sellItem(hero,itemId){return sell(this,hero,itemId);}
  undoPurchase(hero,itemId){return sell(this,hero,itemId,true);}
  buyItem(hero,itemId){
    if(hero?.kind!=='hero'||!this.units.includes(hero)||this.winner!==null)return false;
    const state=purchaseState(hero,itemId);if(!state.ok)return false;
    const oldHp=hero.maxHp,oldMana=hero.maxMana;
    hero.gold-=state.cost;hero.items.push(...state.materials,state.item.id);this.refreshStats(hero);
    // A health upgrade adds its new capacity once; it never heals a dead hero or refills missing HP.
    if(hero.alive){hero.hp=Math.min(hero.maxHp,hero.hp+hero.maxHp-oldHp);hero.mana=Math.min(hero.maxMana,hero.mana+hero.maxMana-oldMana);}
    if(!hero.bot)hero.receipt={id:itemId,count:state.materials.length+1,at:this.time,hp:hero.hp,mana:hero.mana,x:hero.x,y:hero.y,earned:hero.goldEarned,safe:dist(hero,WORLD.bases[hero.team].well)<RULES.wellRadius};
    if(hero.isPlayer)this.announceFor(hero,state.item.name+' equipped. Its bonuses are active.','purchase');
    if(state.item.tier>=3)this.presentation('reward-item',hero,2.1,{ownerId:hero.id,itemId:state.item.id,name:state.item.name,followId:hero.id});
    return true;
  }
  gainXP(hero,amount){
    if(hero?.kind!=='hero'||!Number.isFinite(amount)||amount<=0||hero.level>=RULES.maxLevel)return;
    hero.xp+=amount;
    while(hero.level<RULES.maxLevel&&hero.xp>=hero.xpNext){
      const fromLevel=hero.level;hero.xp-=hero.xpNext;hero.level++;hero.xpNext=xpToNextLevel(hero.level);
      const oldHp=hero.maxHp,oldMana=hero.maxMana;this.refreshStats(hero);
      if(hero.alive){hero.hp=Math.min(hero.maxHp,hero.hp+(hero.maxHp-oldHp)+65);hero.mana=Math.min(hero.maxMana,hero.mana+(hero.maxMana-oldMana)+35);}
      this.effect('level',hero.x,hero.y,60,'#ffe38e',.9);this.float(hero,'LEVEL '+hero.level,'#ffe38e');
      this.presentation('reward-level',hero,1.1,{ownerId:hero.id,fromLevel,toLevel:hero.level,level:hero.level,followId:hero.id});
      if(hero.isPlayer)this.announceFor(hero,'Level '+hero.level+(this.availableTalents(hero).length?' · choose a talent':' · growing stronger'),'level');
    }
    if(hero.level===RULES.maxLevel){hero.xp=0;hero.xpNext=0;}
  }
  announce(text,type='info',audience){this.events.push({id:this.eventId++,text,time:this.time,type,...audience});if(this.events.length>60)this.events.shift();}
  announceFor(hero,text,type){this.announce(text,type,this.online?{heroId:hero.id}:undefined);}
  effect(type,x,y,r,color,life=0.6,extra={}){
    const e={type,x,y,r,color,life,maxLife:life,createdAt:this.time,...(this._castSource?{theme:this.combatTheme(this._castSource),ownerId:this._castSource.id,abilityId:this._castSource.visualAction?.abilityId}:{}),...extra};
    this.effects.push(e);
    // Brief cosmetic bursts have their own budget; a busy fight cannot push out
    // long-lived fields, healing trees or other gameplay-readable spell effects.
    const pool=effectPool(type),limit=pool==='burst'?96:pool==='presentation'?48:400;
    if(this.effects.length>limit){
      let count=0,oldest=-1;
      for(let i=0;i<this.effects.length;i++)if(effectPool(this.effects[i].type)===pool){count++;if(oldest<0)oldest=i;}
      if(count>limit)this.effects.splice(oldest,1);
    }
    // Stamps describe resolved magic, never the windup warning. They do not deal
    // damage and live in the small presentation pool rather than the spell pool.
    const mark=type==='flame'?'scorch':type==='frost'?'frost':type==='quake'?'quake':e.abilityId==='sky-cleave'&&type==='ring'?'scorch':type==='explosion'&&r>=40?(e.theme==='fire'?'scorch':e.theme==='poison'?'poison':e.theme==='stone'?'slam':null):null;
    if(mark)this.groundMark(mark,{x,y},r,e.theme||'stone',{team:e.team,ownerId:e.ownerId});
    return e;
  }
  visualAudience(subject){return [0,1].filter(team=>subject.id!=null?this.canSee(team,subject):this.pointVisible(team,subject.x,subject.y));}
  presentation(type,subject,life=1,extra={}){
    if(!PRESENTATION_TYPES.has(type)||!subject||!Number.isFinite(subject.x)||!Number.isFinite(subject.y))return null;
    const theme=extra.theme||this.combatTheme(subject),seed=(Math.imul(subject.id||0,73856093)^Math.imul(Math.round(this.time*1000),83492791)^Math.imul(Math.round(subject.x),19349663)^Math.round(subject.y)^Math.imul(type.length,2654435761))>>>0;
    return this.effect(type,subject.x,subject.y,extra.r??((subject.r||16)+18),extra.color||COMBAT_COLORS[theme]||'#d7b68c',life,
      {theme,seed,team:subject.team,visibilityId:subject.id,visibleTo:this.visualAudience(subject),...extra});
  }
  groundMark(mark,at,r,theme,extra={}){
    if(this.effects.some(e=>e.type==='ground-mark'&&e.mark===mark&&this.time-e.createdAt<.7&&Math.hypot(e.x-at.x,e.y-at.y)<Math.min(40,r*.35)))return null;
    return this.presentation('ground-mark',at,mark==='poison'?3.5:mark==='frost'?4.5:6,{...extra,mark,theme,r:clamp(r,16,180)});
  }
  visualAction(unit,kind,duration,extra={}){
    unit.visualAction={kind,startedAt:this.time,impactAt:this.time,duration,angle:unit.angle||0,fromX:unit.x,fromY:unit.y,toX:unit.x,toY:unit.y,...extra};
  }
  combatTheme(source,type='magic',context={}){
    if(COMBAT_COLORS[context.theme])return context.theme;
    if(type==='fire')return 'fire';
    if(type==='poison')return 'poison';
    if(source?.kind==='beast'||source?.kind==='camp')return 'stone';
    if(context.basic&&(source?.range<=100||source?.heroId==='ranger'||source?.kind==='archer'))return 'steel';
    return HERO_THEMES[this.owner(source)?.heroId]||(structure(source||{})?'arcane':type==='physical'?'steel':'arcane');
  }
  combatBurst(target,source,fx,theme,power=1,extra={}){
    if(!target||!Number.isFinite(target.x)||!Number.isFinite(target.y))return null;
    theme=COMBAT_COLORS[theme]?theme:'steel';
    const interval=fx==='hit'?.055:fx==='heal'?.18:fx==='shield-hit'?.09:0;
    if(interval&&this.effects.some(e=>e.type==='combat-burst'&&e.fx===fx&&e.theme===theme&&e.visibilityId===target.id&&e.maxLife-e.life<interval))return null;
    const life=fx==='death'||fx==='shield-break'?.65:fx==='heal'?.6:fx==='cast'?.9:.38;
    // Visual scatter must never consume the battle RNG or an entity/event ID.
    const seed=(Math.imul(target.id||0,73856093)^Math.imul(source?.id||0,19349663)^Math.imul(Math.round(this.time*1000),83492791)^Math.imul(Math.round(target.x),31)^Math.round(target.y)^Math.imul(fx.length,2654435761))>>>0;
    const visibleTo=[0,1].filter(team=>this.canSee(team,target));
    return this.effect('combat-burst',target.x,target.y,clamp((target.r||12)+18,18,60),COMBAT_COLORS[theme],life,
      {team:source?.team,...extra,fx,theme,power:clamp(Number.isFinite(power)?power:1,.5,2),angle:Number.isFinite(extra.angle)?extra.angle:source&&Number.isFinite(source.x)&&Number.isFinite(source.y)?Math.atan2(target.y-source.y,target.x-source.x):target.angle||0,seed,visibilityId:target.id,visibleTo});
  }
  float(unit,text,color='#fff1cf',importance){this.texts.push({importance,x:unit.x+(this.random()-.5)*18,y:unit.y-unit.r-8,text:String(text),color,life:1,maxLife:1});if(this.texts.length>100)this.texts.shift();}
  heal(target,amount,source=null,quiet=false){
    if(!target?.alive||structure(target)||amount<=0)return 0;
    const owner=this.owner(source);
    if(target.status.blight)amount*=.65;
    const n=Math.min(target.maxHp-target.hp,amount*(1+this.bonus(source,'healing'))*this.allyProtectionMultiplier(owner,target));target.hp+=n;
    if(n>0&&owner?.kind==='hero'){
      owner.metrics.healingDone+=n;this.recordSupport(owner,target);
      this.progressionHook(onHeal,owner,target,n);
    }
    if(n>=6&&!quiet){this.float(target,'+'+Math.round(n),COLORS.heal);this.combatBurst(target,source,'heal',HERO_THEMES[owner?.heroId]||'nature',.6+Math.sqrt(n)/15);}return n;
  }
  shield(target,amount,duration=5,source=this._castSource||null){
    if(!target.alive||structure(target))return;
    const owner=this.owner(source);
    amount*=this.allyProtectionMultiplier(owner,target);
    const added=Math.max(0,amount-target.shield);
    if(added>0){
      target.shieldLayers??=[];target.shieldLayers.push({sourceId:owner?.kind==='hero'?owner.id:null,amount:added});
      target.shieldVisual={theme:this.combatTheme(source||target),startedAt:this.time,amount};
    }
    target.shield=Math.max(target.shield,amount);target.shieldTime=Math.max(target.shieldTime,duration);
    if(added>0&&owner?.kind==='hero')this.progressionHook(onShield,owner,target,added);
  }
  recordSupport(source,ally,enemy=null){
    if(source?.kind!=='hero'||ally?.kind!=='hero'||source.id===ally.id||source.team!==ally.team)return;
    ally.supporters??={};ally.supporters[source.id]=this.time;
    const record=foe=>{if(foe?.alive&&foe.kind==='hero'&&foe.team!==ally.team){foe.supportContributors??={};foe.supportContributors[source.id]=this.time;}};
    if(enemy)record(enemy);
    for(const [id,at] of Object.entries(ally.combatTargets||{}))if(this.time-at<=8)record(this.units.find(u=>u.id===Number(id)));
  }
  absorbShield(target,amount,attacker){
    const absorbed=Math.min(target.shield,amount);target.shield-=absorbed;let remaining=absorbed;
    for(const layer of target.shieldLayers||[]){
      const value=Math.min(layer.amount,remaining);layer.amount-=value;remaining-=value;
      const source=this.units.find(u=>u.id===layer.sourceId&&u.kind==='hero');
      if(source&&value>0){source.metrics.shieldingDone+=value;this.recordSupport(source,target,attacker);}
      if(value>0)onSolsticeAbsorb(this,target,layer,value,attacker);
      if(remaining<=0)break;
    }
    target.shieldLayers=(target.shieldLayers||[]).filter(layer=>layer.amount>0);return absorbed;
  }
  owner(source){return source?.kind==='hero'?source:this.units.find(u=>u.id===source?.ownerId)||source;}
  heroDamageMultiplier(source,target){
    if(!this.online||source?.kind!=='hero'||target.kind!=='hero'||source.team===target.team)return 1;
    const attacker=HEROES[source.heroId]?.specialty, defender=HEROES[target.heroId]?.specialty;
    return (attacker?.outgoingHeroDamage??1)*(defender?.incomingHeroDamage??1);
  }
  allyProtectionMultiplier(source,target){
    if(!this.online||source?.kind!=='hero'||target.kind!=='hero'||source.id===target.id||source.team!==target.team)return 1;
    return HEROES[source.heroId]?.specialty?.allyProtection??1;
  }
  isProtected(unit){
    if(unit.kind==='tower'&&unit.tier===1)return this.units.some(u=>u.alive&&u.kind==='tower'&&u.team===unit.team&&u.lane===unit.lane&&u.tier===0);
    if(unit.kind==='core')return [0,1,2].every(lane=>this.units.some(u=>u.alive&&u.kind==='tower'&&u.team===unit.team&&u.lane===lane&&u.tier===1));
    return false;
  }
  damage(target,amount,source,type='physical',quiet=false,context={}){
    if(!target?.alive||!Number.isFinite(amount)||amount<=0||this.winner!==null)return 0;
    if(source&&source.team===target.team)return 0;
    if(this.isProtected(target)){if(!quiet&&source?.isPlayer&&(!target.protectTextAt||this.time-target.protectTextAt>1)){this.float(target,'SHIELDED','#a6b7f0');target.protectTextAt=this.time;}return 0;}
    const owner=this.owner(source);
    amount*=this.heroDamageMultiplier(owner,target);
    if(target.kind==='hero'){
      delete target.receipt;
      amount*=1-Math.min(.40,itemBonus(target,type==='physical'?'armor':'magicResist'));
    }
    if(owner?.receipt)delete owner.receipt;
    if(structure(target)){
      if(source&&(source.kind==='footman'||source.kind==='archer'))amount*=.32;
      if(source?.kind==='summon')amount*=.22;
      // Early fortification leaves room to farm; a core is sturdier while side defenses survive.
      amount*=.55+Math.min(.45,this.time/600*.45);
      if(target.kind==='core')amount*=1-this.units.filter(u=>u.alive&&u.kind==='tower'&&u.tier===1&&u.team===target.team).length*.22;
    }
    if(source?.kind==='summon'&&target.kind==='hero')amount*=.65;
    if(structure(source)&&target.kind==='summon')amount*=1.5;
    if(source?.kind==='hero'&&['bulwark','angel'].includes(source.heroId)&&['footman','archer','camp'].includes(target.kind))amount*=1.65;
    if((target.kind==='camp'||(target.kind==='beast'&&target.team===-1))&&owner?.heroId)amount*=1+this.bonus(owner,'jungleDamage');
    if(blessed(target,'golem',this.time))amount*=.88;
    if(blessed(source,'skybreaker',this.time))amount*=1.15;
    if(source?.regiment==='siege'&&structure(target))amount*=2.7;
    if(target.status.guard)amount*=target.status.guard.factor;
    if(target.horde||target.subtype==='goblin')amount*=hordeDefense(this,target);
    if(source?.horde&&context.basic)amount*=hordeAttack(this,source);
    if(source?.temporary&&structure(target))amount*=.4;
    amount*=solsticeDamageFactor(this,target);
    const impact=amount,shieldTheme=target.shieldVisual?.theme||target.status.guard?.visualTheme||this.combatTheme(target);
    let absorbed=0;
    if(target.shield>0){absorbed=this.absorbShield(target,amount,owner);amount-=absorbed;if(absorbed>8&&!quiet)this.float(target,Math.round(absorbed),'#b8caff');}
    target.lastDamageAt=this.time;target.recallIn=0;
    if(target.team===-1&&source){target.aggroId=source.id;target.aggroUntil=this.time+7;}
    if(owner?.kind==='hero'&&owner.team!==target.team&&impact>0){target.contributors??={};target.contributors[owner.id]=this.time;if(target.team>=0)this.stats.damage[owner.team]+=Math.min(target.hp,amount);}
    if(owner?.kind==='hero'&&target.kind==='hero'&&owner.team!==target.team){
      owner.combatTargets??={};owner.combatTargets[target.id]=this.time;target.combatTargets??={};target.combatTargets[owner.id]=this.time;
      for(const [id,at] of Object.entries(owner.supporters||{}))if(this.time-at<=8){target.supportContributors??={};target.supportContributors[id]=this.time;}
      owner.revealedUntil=this.time+2;target.revealedUntil=this.time+2;
    }
    if(target.kind==='hero'&&owner?.kind==='hero'&&owner.alive&&owner.team!==target.team){
      for(const tower of this.units)if(structure(tower)&&tower.team===target.team&&tower.alive&&dist(tower,target)<=tower.range+target.r&&dist(tower,owner)<=tower.range+owner.r){
        tower.aggroId=owner.id;tower.aggroUntil=this.time+3;tower.targetId=owner.id;
      }
    }
    const actual=Math.min(target.hp,amount);target.hp-=amount;
    onSolsticeHealthLoss(this,target,source,actual);onExpansionHealthLoss(this,target,source,actual);
    if(owner?.kind==='hero'){owner.metrics.damageDealt+=actual;if(target.kind==='hero')owner.metrics.damageToHeroes+=actual;if(structure(target))owner.metrics.damageToStructures+=actual;}
    if(target.kind==='hero')target.metrics.damageTaken+=actual;
    const heavy=actual>=120||context.heavy===true;
    if(actual>1&&!quiet)this.float(target,Math.round(actual),COLORS[type]||type,heavy?'heavy':target.isPlayer||owner?.isPlayer?'direct':'ambient');
    if(!quiet&&(target.isPlayer||owner?.isPlayer)&&(actual>0||absorbed>0)&&(target.kind==='hero'||structure(target)||heavy)){
      const kind=absorbed>0?'block':heavy?'heavy':'impact';
      const players=[target,owner].filter(hero=>hero?.isPlayer);
      for(const hero of players){
        const control=this.controlFor(hero);
        if(control&&(control.combatCue?.at!==this.time||kind==='block'||kind==='heavy'&&control.combatCue.kind==='impact'))control.combatCue={at:this.time,kind};
      }
    }
    if(!quiet&&(actual>0||absorbed>0))target.visualHit={at:this.time,angle:context.angle??Math.atan2(target.y-(source?.y??target.y),target.x-(source?.x??target.x)),power:clamp(Math.sqrt(actual+absorbed)/15,.3,1.5)};
    if(absorbed>0&&(!quiet||target.shield<=0))this.combatBurst(target,source,target.shield>0?'shield-hit':'shield-break',shieldTheme,.6+Math.sqrt(absorbed)/14,{angle:context.angle??Math.atan2(target.y-(source?.y??target.y),target.x-(source?.x??target.x))});
    if(actual>0&&!quiet)this.combatBurst(target,source,'hit',this.combatTheme(source,type,context),.55+Math.sqrt(actual)/13,{angle:context.angle??Math.atan2(target.y-(source?.y??target.y),target.x-(source?.x??target.x))});
    if(target.hp<=0&&!avertLethal(this,target))this.kill(target,source);
    if(actual>0&&context.basic&&owner?.horde&&!this.progressionDepth)hordeHit(this,owner,source,target);
    if(actual>0&&!this.progressionDepth)onResonanceDamage(this,source,target,actual,context);
    if(actual>0&&source?.alive&&!context.periodic&&!structure(target)){
      if(blessed(source,'troll',this.time))this.heal(source,actual*.04,source,true);
      if(blessed(source,'lizard',this.time)&&context.basic&&target.alive)this.applyStatus(target,'burn',2,{dps:7+source.level,sourceId:source.id});
    }
    if(actual>0)this.progressionHook(onDamage,source,target,actual,context);
    return actual;
  }
  kill(target,source){
    if(!target?.alive||source?.team===target.team)return;
    const visibleTo=this.visualAudience(target);
    target.visualDeath={at:this.time,kind:target.kind,visibleTo};
    if(structure(target))this.presentation('structure-collapse',target,target.kind==='core'?1.3:1.05,{kind:target.kind,visibleTo,theme:target.kind==='core'?'arcane':'stone',color:target.team===0?'#64caff':'#ff98be',r:target.kind==='core'?125:58});
    if(target.kind==='summon')this.presentation('summon-depart',target,.65,{subtype:target.subtype,ownerId:target.ownerId,visibleTo});
    this.combatBurst(target,source,'death',structure(target)?'stone':this.combatTheme(target,'physical'),target.kind==='hero'||structure(target)?1.7:.8);
    target.alive=false;target.hp=0;target.deathTime=.7;target.shield=0;target.shieldLayers=[];delete target.shieldVisual;
    clearSolsticeWard(this,target);onExpansionDeath(this,target);onResonanceDeath(this,target);
    if(target.horde||target.subtype==='goblin')hordeDeath(this,target);
    const owner=this.owner(source),team=owner?.team??source?.team;
    this.effect(target.kind==='core'?'explosion':'ring',target.x,target.y,target.kind==='core'?170:target.r*2.5,target.team===0?'#64caff':target.team===1?'#ff98be':'#e5d698',.7);
    const growth=1+Math.min(3,Math.max(0,this.time-120)/180);
    const xp=(target.kind==='hero'?150+target.level*12:target.kind==='tower'?115:target.kind==='camp'?55:target.kind==='beast'?200+40*((target.tier||1)-1):target.kind==='footman'?22:target.kind==='archer'?28:target.kind==='summon'&&!target.temporary?9:0)*(['footman','archer','camp','beast'].includes(target.kind)?growth:1);
    // XP and item multipliers stay personal. Participation pays a smaller flat stipend.
    const killer=owner?.kind==='hero'&&owner.team!==target.team&&(team===0||team===1)?owner:null;
    let assistants=[];
    if(team===0||team===1){
      assistants=this.units.filter(u=>{
        const hitAt=Math.max(target.contributors?.[u.id]??-Infinity,target.kind==='hero'?(target.supportContributors?.[u.id]??-Infinity):-Infinity),age=this.time-hitAt;
        return u.kind==='hero'&&u.team===team&&u.team!==target.team&&u.id!==killer?.id&&Number.isFinite(hitAt)&&age>=0&&age<=RULES.assistWindow;
      });
      if(killer)this.gainXP(killer,xp*(1+killRewardBonus(killer,'xp')));
      for(const hero of assistants)this.gainXP(hero,xp*RULES.assistXpFraction);
    }
    if(team===0||team===1){
      for(const ally of this.units){
        if(ally.kind!=='hero'||ally.team!==team||ally===killer)continue;
        const assist=assistants.includes(ally);
        const lane=['footman','archer'].includes(target.kind)&&ally.alive&&dist(ally,target)<=360;
        const objective=target.kind==='tower'||target.kind==='beast'&&target.team===-1;
        const amount=objective?(assist?55:30):target.kind==='hero'&&assist?65:lane?5:0;
        if(amount){
          ally.gold+=amount;ally.goldEarned+=amount;ally.metrics.goldEarned+=amount;
          ally.lastGoldGain={amount,bonus:0,time:this.time,x:ally.x,y:ally.y,shared:true};
        }
      }
    }
    const shutdown=target.kind==='hero'?Math.min(300,Math.max(0,(target.streak||0)-2)*60):0;
    const baseGold=(target.kind==='hero'?180+target.level*10:target.kind==='tower'?130:target.kind==='camp'?40:target.kind==='beast'?180+40*((target.tier||1)-1):target.kind==='footman'?18:target.kind==='archer'?24:target.kind==='summon'&&!target.temporary?6:0)+shutdown;
    const bonusGold=killer?Math.floor(baseGold*(killRewardBonus(killer,'gold')+(blessed(killer,'imp',this.time)?.2:0))+1e-9):0,gold=baseGold+bonusGold;
    if(killer&&gold){
      killer.gold+=gold;killer.goldEarned+=gold;killer.lastGoldGain={amount:gold,bonus:bonusGold,time:this.time,x:target.x,y:target.y};
      killer.metrics.goldEarned+=gold;killer.metrics.lastHits++;if(shutdown){killer.metrics.shutdowns++;this.announce(HEROES[killer.heroId].name+' claims a '+shutdown+' gold shutdown bonus!','kill');}
      if(target.kind==='footman'||target.kind==='archer')killer.metrics.minionLastHits++;
      if(target.kind==='camp'||target.kind==='beast'&&target.team===-1)killer.metrics.jungleLastHits++;
      if(killer.isPlayer){this.float(killer,'+'+gold+' GOLD','#ffd76b');this.presentation('reward-gold',target,1.05,{amount:gold,ownerId:killer.id,visibleTo,theme:'holy',color:'#ffd76b'});}
    }
    if(target.kind==='hero'){
      if(target.isPlayer)this.cancelPlayerOrder(target);
      target.deaths++;target.metrics.deaths++;target.streak=0;target.respawnIn=7+target.level*1.25+Math.min(8,this.time/120);target.recallIn=0;target.status={};
      if(team===0||team===1){this.stats.kills[team]++;if(killer){killer.kills++;killer.streak++;killer.metrics.heroKills++;killer.metrics.bestStreak=Math.max(killer.metrics.bestStreak,killer.streak);}
        for(const hero of assistants){hero.assists++;hero.metrics.assists++;}
      }
      this.announce((owner?.heroId?HEROES[owner.heroId].name:source?.name||'The wilds')+' defeated '+HEROES[target.heroId].name+'.','kill');
    }
    if(target.kind==='tower'){
      if(team===0||team===1)this.stats.towers[team]++;
      if(killer)killer.metrics.towersDestroyed++;
      this.announce((target.team===0?'Azure':'Rose')+' '+WORLD.lanes[target.lane].name.toLowerCase()+' '+(target.tier?'inner':'outer')+' tower has fallen!','tower');
    }
    if(target.kind==='camp'){
      const camp=this.campStates.find(c=>c.id===target.campId);
      if(camp&&!this.units.some(u=>u.alive&&u.kind==='camp'&&u.campId===camp.id)){camp.respawnIn=RULES.campRespawn;camp.spawned=false;bless(this,killer,target.subtype);}
    }
    if(target.kind==='beast'&&target.team===-1&&(team===0||team===1)){
      this.stats.beasts[team]++;
      if(target.subtype==='skybreaker')for(const ally of this.units)if(ally.team===team&&ally.kind==='hero')bless(this,ally,'skybreaker');
      if(killer)killer.metrics.beastsCaptured++;
      const lane=this.teamPlans[team]?.lane??target.lane,p=lanePoint(lane,.5);
      const tier=target.tier||1;
      const colossus=target.subtype==='colossus',power=beastScaling(tier,true);
      const dispatch=team===0&&!this.online||this.online&&this.units.some(u=>u.team===team&&u.isPlayer);
      const allied=this.addUnit('beast',team,p.x,p.y,{subtype:target.subtype,name:target.name,tier,level:tier,scale:1+Math.min(.3,(tier-1)*.04),r:34,hp:(colossus?1600:1250)*power.health,damage:(colossus?105:85)*power.damage,speed:colossus?88:116,range:colossus?72:58,attackRate:colossus?1.4:1.05,lane,waypoint:0,siege:true,siegeIn:1,dispatchIn:dispatch?4:0});
      allied.visualSpawn={at:this.time,duration:1.1,kind:'capture',subtype:allied.subtype};
      this.presentation('beast-capture',allied,1.1,{subtype:allied.subtype,tier,theme:'arcane',color:team?'#ff98be':'#66d8ff',fromX:target.x,fromY:target.y,r:95});
      allied.path=this.lanePath(lane,team,allied);allied.waypoint=0;
      if(dispatch)this.setBeastChoice(team,{beastId:allied.id,team,lane,expiresAt:this.time+4});
      this.effect('level',p.x,p.y,120,team?'#ff98be':'#66d8ff',1.3);
      this.announce((team===0?'Azure':'Rose')+' claimed tier '+tier+' '+target.name+'! It marches '+WORLD.lanes[lane].name.toLowerCase()+'.','beast');
    }
    if(target.kind==='core'){
      this.winner=1-target.team;this.announce(this.online?(this.winner===0?'Azure wins!':'Rose wins!'):this.winner===0?'VICTORY · The Rose Crystal is shattered!':'DEFEAT · The Azure Crystal has fallen.','end');
    }
    if(killer){onExpansionKill(this,killer,target);onItemKill(this,killer,target);this.progressionHook(onKill,killer,target);}
  }
  chooseBeastLane(lane,beastId,hero=this.player){
    const team=hero?.team??0,choice=this.beastChoice(team);
    if(!choice||choice.beastId!==(beastId??choice.beastId)||this.time>choice.expiresAt||!Number.isInteger(lane)||lane<0||lane>2)return false;
    const beast=this.units.find(u=>u.id===choice.beastId&&u.alive&&u.siege&&u.team===team);
    if(!beast||beast.dispatchIn<=0)return false;
    const p=lanePoint(lane,.5);Object.assign(beast,{x:p.x,y:p.y,lane,waypoint:0,dispatchIn:0,navPath:null,navGoal:null});beast.path=this.lanePath(lane,beast.team,beast);
    this.setBeastChoice(team,null);this.announce(beast.name+' marches '+WORLD.lanes[lane].name.toLowerCase()+'.','beast');return true;
  }
  applyStatus(target,type,duration,extra={}){
    if(!target.alive||structure(target))return;
    ({duration,extra}=modifyItemStatus(this,target,type,duration,extra));
    if(this.online&&target.kind==='hero'&&(type==='stun'||type==='slow')){
      const source=(extra.sourceId==null?this._castSource:this.units.find(unit=>unit.id===extra.sourceId));
      const specialty=HEROES[source?.heroId]?.specialty;
      if(source?.team!==target.team&&specialty?.controlDuration){
        duration*=specialty.controlDuration;
        if(type==='slow'&&extra.factor<.85)extra={...extra,factor:Math.min(.85,extra.factor*specialty.slowStrength)};
      }
    }
    if(type==='stun'){
      cancelExpansionChannel(this,target);
      interruptGreatSilence(this,target);
    }
    if(type==='guard')extra={visualTheme:this.combatTheme(this.units.find(u=>u.id===extra.sourceId)||this._castSource||target),...extra};
    if(type==='stun'&&target.kind==='hero'){
      duration*=1-Math.min(.35,this.bonus(target,'tenacity'));
      const chained=(target.ccRecoveryUntil||0)>this.time;
      if(chained)duration*=.55;
      target.ccRecoveryUntil=this.time+duration+2;
      target.ccResilient=chained;
    }
    const old=target.status[type];
    if((type==='burn'||type==='poison')&&old&&old.sourceId===extra.sourceId){
      // A smaller item burn cannot replace a full spell burn or extend its
      // stronger damage beyond the lifetime of the original application.
      if((old.dps||0)>(extra.dps||0))return;
      if((extra.dps||0)>(old.dps||0)){target.status[type]={...extra,remaining:duration};return;}
    }
    if(type==='haste'||type==='slow'||type==='guard'){
      // Each strength keeps its own lifetime.
      const layers=old?.layers|| (old?[{...old}]:[]);
      const fields=type==='guard'?['factor','sourceId']:['factor','attack','frost','color'];
      const same=layers.find(s=>fields.every(key=>s[key]===extra[key]));
      if(same)same.remaining=Math.max(same.remaining,duration);else layers.push({...extra,remaining:duration});
      target.status[type]=type==='guard'?guardStatus(layers):movementStatus(layers);
    }else target.status[type]={...old,...extra,remaining:Math.max(duration,old?.remaining||0)};
  }
  spawnWave(team){
    const scaling=1+Math.floor(this.time/105)*.12;
    for(let lane=0;lane<3;lane++)for(let i=0;i<5;i++){
      const p=lanePoint(lane,team?.985:.015),ranged=i>=3;
      const u=this.addUnit(ranged?'archer':'footman',team,p.x+(team?1:-1)*i*15,p.y+(i%3-1)*15,{hp:Math.round((ranged?100:155)*scaling),damage:(ranged?23:17)*scaling,
        range:ranged?185:34,speed:ranged?107:113,r:ranged?9:11,attackRate:ranged?1.12:.9,lane,waypoint:0});
      regiment(this,u,i);
      u.path=this.lanePath(lane,team,u);
    }
  }
  lanePath(lane,team,from){
    const points=WORLD.lanes[lane].points.map(p=>({...p}));if(team)points.reverse();
    if(!from)return points;
    let nearest=0,best=Infinity;for(let i=0;i<points.length-1;i++){const d=segmentDistance(from.x,from.y,points[i],points[i+1]);if(d<best){best=d;nearest=i;}}
    const path=points.slice(nearest+1);
    while(path.length>1&&dist(from,path[0])<72)path.shift();
    return path;
  }
  spawnCamp(camp){
    const config=nextPack(camp);
    for(let i=0;i<3;i++){
      const angle=i*Math.PI*2/3,u=this.addUnit('camp',-1,camp.x+Math.cos(angle)*30,camp.y+Math.sin(angle)*30,{...config,hp:config.hp*(i===0?1.4:.7),damage:config.damage*(i===0?1.2:.75),
        campId:camp.id,homeX:camp.x,homeY:camp.y,range:36,attackRate:1.2,aggroUntil:0,leader:i===0});
      u.scale=i===0?1.15:.8;
    }
    camp.spawned=true;camp.respawnIn=0;
  }
  spawnBeast(index=0){
    const pit=WORLD.beastPits[index%WORLD.beastPits.length];
    if(this.units.some(u=>u.alive&&u.kind==='beast'&&u.team===-1&&u.pitId===pit.id))return null;
    const tier=1+Math.floor(this.time/RULES.beastInterval),power=beastScaling(tier);
    const u=this.addUnit('beast',-1,pit.x,pit.y,{subtype:pit.type,pitId:pit.id,tier,level:tier,scale:1+Math.min(.3,(tier-1)*.04),name:pit.type==='maw'?'River Maw':'Moss Colossus',hp:1350*power.health,damage:50*power.damage,
      speed:95,range:65,r:36,attackRate:1.2,lane:pit.lane,homeX:pit.x,homeY:pit.y,aggroUntil:0,slamIn:4});
    this.effect('explosion',u.x,u.y,150,'#e8ca77',1.2);this.announce('Tier '+tier+' '+u.name+' awakens between the lanes! Defeat it to summon a siege beast.','beast');return u;
  }
  recall(hero){
    if(!hero?.alive||hero.kind!=='hero'||hero.recallIn>0||this.winner!==null||this.paused)return false;
    cancelExpansionChannel(this,hero);if(hero.isPlayer)this.cancelPlayerOrder(hero);
    hero.recallIn=RULES.recallTime;hero.recallStart={x:hero.x,y:hero.y};hero.targetId=null;
    if(hero.isPlayer)this.announceFor(hero,'Recalling · stay still for '+RULES.recallTime+' seconds.','recall');return true;
  }
  command(type,lane=1,hero=this.player,quick=false){
    return signalTeam(this,hero,type,lane,quick);
  }
  cast(hero,slot,aim){
    const a=this.getAbility(hero,slot);
    const charge=isCharge(this,hero,slot,aim);
    if(!a||!hero.alive||hero.level<a.unlock||(hero.cooldowns[slot]>0&&!charge)||hero.mana<a.mana||hero.status.stun||this.paused||this.winner!==null)return false;
    if(!aim||!Number.isFinite(aim.x)||!Number.isFinite(aim.y))return false;
    this.rebuildGrid();
    const dx=aim.x-hero.x,dy=aim.y-hero.y,d=Math.hypot(dx,dy)||1,angle=d>1&&!(a.id==='warlord-command'&&d<=24)?Math.atan2(dy,dx):hero.angle;
    let at={x:clamp(hero.x+dx/d*Math.min(d,a.range),28,WORLD.width-28),y:clamp(hero.y+dy/d*Math.min(d,a.range),28,WORLD.height-28)};
    if(a.id==='time-ward'&&!selectTimeWardTarget(this,hero,at))return false;
    if(a.id==='bolt-sentry'||a.id==='shock-mine'){
      const placement=this.safePoint(at,a.id==='bolt-sentry'?15:12);
      if(dist(hero,placement)>a.range+1||!this.clearLine(hero,placement,4))return false;
    }
    if(a.id==='mirror-veil'){
      at=prismPlacement(this,hero,at,a.range);
      if(!at)return false;
    }
    initExpansionHero(hero);initResonanceHero(hero);cancelExpansionChannel(this,hero);
    delete hero.receipt;hero.mana-=a.mana;hero.cooldowns[slot]=a.cooldown;hero.recallIn=0;hero.angle=angle;hero.attackAnim=.32;
    this.visualAction(hero,'cast',.42,{abilityId:a.id,angle,toX:at.x,toY:at.y});
    hero.revealedUntil=this.time+2;this._castSource=hero;
    const power=(1+(hero.level-1)*.075)*(1+this.bonus(hero,'damage'))*(1+this.bonus(hero,'spellDamage'));
    const zone=(type,duration,props={})=>{
      props={...(type==='field'?{slow:.25,slowDuration:.6}:{}),...props};
      if(props.slow){
        const scaled=modifyItemStatus(this,{team:1-hero.team},'slow',props.slowDuration||1.1,{factor:props.slow,sourceId:hero.id});
        props.slow=scaled.extra.factor;props.slowDuration=scaled.duration;props.itemScaled=true;
      }
      return this.zones.push({type,x:at.x,y:at.y,r:a.radius,life:duration,maxLife:duration,ownerId:hero.id,team:hero.team,tickIn:0,theme:this.combatTheme(hero),...props});
    };
    const area=(center,r,damage,type='magic',status=null)=>{
      for(const target of this.nearby(center.x,center.y,r+55))if(hostile(hero,target)&&dist(center,target)<r+target.r){this.damage(target,damage*(structure(target)?.35:1),hero,type);if(status)this.applyStatus(target,status.type,status.duration,{...status,sourceId:hero.id});}
    };
    const shieldAmount=n=>n*(1+this.bonus(hero,'shield'))*(1+(hero.level-1)*.08);
    switch(a.id){
      case 'call-horde':case 'warlord-command':case 'kings-landing':case 'great-horde':
        castHorde(this,hero,a,{at,power,charge,scheduleImpact});break;
      case 'blue-storm':
        zone('storm',3.6,{delay:.55,tickIn:.55,damage:44*power*(1+this.bonus(hero,'stormDamage')),color:a.color,detonated:false});
        this.effect('storm',at.x,at.y,a.radius,a.color,3.6,{delay:.55,team:hero.team});break;
      case 'forcefield':
        zone('field',5,{shield:shieldAmount(130),color:a.color,applied:new Set(),healing:this.bonus(hero,'fieldHeal')});
        this.effect('field',at.x,at.y,a.radius,a.color,5,{team:hero.team});break;
      case 'spirit-warriors':this.summon(hero,'spirit',3+this.bonus(hero,'spiritCount'),at,14);break;
      case 'rift-step':{
        const end=this.safePoint(at,hero.r);this.effect('blink',hero.x,hero.y,55,a.color,.5);hero.x=end.x;hero.y=end.y;hero.path=null;hero.pathGoal=null;
        this.effect('explosion',hero.x,hero.y,a.radius,a.color,.7);area(hero,a.radius,130*power);break;}
      case 'dragon-flight':this.fireSkill(hero,angle,{type:'dragon',color:a.color,r:a.radius,range:a.range,speed:420,damage:105*power,pierce:99,damageType:'fire',burn:9*power*(1+this.bonus(hero,'burnDamage')),burnDuration:4+this.bonus(hero,'burnDuration')});break;
      case 'flame-ring':this.effect('flame',hero.x,hero.y,a.radius,a.color,.9);area(hero,a.radius,95*power*(1+this.bonus(hero,'flameDamage')),'fire',{type:'burn',duration:4+this.bonus(hero,'burnDuration'),dps:12*power*(1+this.bonus(hero,'burnDamage'))});break;
      case 'dragon-shield':this.applyStatus(hero,'guard',5+this.bonus(hero,'guardDuration'),{factor:.5});this.shield(hero,shieldAmount(100),5+this.bonus(hero,'guardDuration'));this.effect('shield',hero.x,hero.y,hero.r+18,a.color,.7,{followId:hero.id});break;
      case 'sky-cleave':{
        const end=this.safePoint(at,hero.r),start={x:hero.x,y:hero.y};hero.x=end.x;hero.y=end.y;hero.path=null;hero.pathGoal=null;
        this.effect('slash',start.x,start.y,35,a.color,.45,{x2:hero.x,y2:hero.y,angle});scheduleImpact(this,hero,{kind:'sky-cleave',x:hero.x,y:hero.y,r:a.radius,delay:.35,color:a.color,damage:130*power,stun:1,damageType:'fire'});break;}
      case 'healing-tree':zone('tree',8+this.bonus(hero,'treeDuration'),{healing:22+hero.level*2.5,slow:this.bonus(hero,'treeSlow'),color:a.color});this.effect('tree',at.x,at.y,a.radius,a.color,8+this.bonus(hero,'treeDuration'),{team:hero.team});break;
      case 'treants':this.summon(hero,'treant',2,at,16+this.bonus(hero,'summonDuration'));break;
      case 'bear':this.summon(hero,'bear',1+this.bonus(hero,'bearCount'),at,18+this.bonus(hero,'summonDuration'));break;
      case 'wolves':{
        const target=this.nearby(at.x,at.y,132).filter(u=>u.kind==='hero'&&hostile(hero,u)&&this.canSee(hero.team,u)&&dist(at,u)<=105+u.r)
          .sort((a,b)=>dist(at,a)-dist(at,b)||a.id-b.id)[0];
        const hunt=target?{huntTargetId:target.id,huntUntil:this.time+3}:{};
        this.summon(hero,'wolf',3+this.bonus(hero,'wolfCount'),at,15+this.bonus(hero,'summonDuration'),hunt);
        if(target)this.effect('wolf-hunt',target.x,target.y,target.r+12,a.color,3,{followId:target.id,team:hero.team,ownerId:hero.id});
        break;}
      case 'rose-light':zone('heal',3.2,{healing:35+hero.level*3,damage:27*power,color:a.color});this.effect('heal',at.x,at.y,a.radius,a.color,3.2,{team:hero.team});break;
      case 'inspire':
        this.effect('ring',at.x,at.y,a.radius,a.color,1);for(const ally of this.nearby(at.x,at.y,a.radius+45))if(ally.alive&&ally.team===hero.team&&!structure(ally)&&dist(ally,at)<a.radius+ally.r)this.applyStatus(ally,'haste',5+this.bonus(hero,'inspireDuration'),{factor:.3,attack:.25});break;
      case 'sanctuary':
        this.effect('field',at.x,at.y,a.radius,a.color,1.1,{team:hero.team});for(const ally of this.nearby(at.x,at.y,a.radius+45))if(ally.alive&&ally.team===hero.team&&dist(ally,at)<a.radius+ally.r)this.shield(ally,shieldAmount(190),6);break;
      case 'seraph-lance':this.fireSkill(hero,angle,{type:'lance',color:a.color,r:a.radius,range:a.range,speed:590,damage:150*power,pierce:99,healing:110,damageType:'magic'});break;
      case 'venom-arrow':this.fireSkill(hero,angle,{type:'poison',color:a.color,r:a.radius,range:a.range,speed:565,damage:70*power,pierce:0,poison:15*power*(1+this.bonus(hero,'poisonDamage')),poisonDuration:5+this.bonus(hero,'poisonDuration'),damageType:'poison'});break;
      case 'fan-arrows':{
        const n=5+this.bonus(hero,'fanCount');for(let i=0;i<n;i++)this.fireSkill(hero,angle+(i-(n-1)/2)*.155,{type:'arrow',color:a.color,r:a.radius,range:a.range,speed:550,damage:52*power,pierce:0,damageType:'physical'});break;}
      case 'stun-bomb':zone('bomb',.6,{delay:.55,tickIn:.55,damage:80*power,stun:1.4+this.bonus(hero,'stunDuration'),color:a.color});this.effect('poison',at.x,at.y,a.radius,a.color,.6,{delay:.55,team:hero.team});break;
      case 'long-shot':this.fireSkill(hero,angle,{type:'longshot',color:a.color,r:a.radius,range:a.range,speed:830,damage:205*power*(1+this.bonus(hero,'longshotDamage')),pierce:3,damageType:'physical'});break;
      default:if(!castFrontierSkill(this,hero,a,{at,angle,power,area,shieldAmount,zone})&&!castResonanceSkill(this,hero,a,{aim,angle,at,power,area,shieldAmount,zone})&&!castExpansionSkill(this,hero,a,{aim,angle,at,power,area,shieldAmount,zone}))castHeroSkill(this,hero,a,{aim,angle,at,power,area,shieldAmount,zone});break;
    }
    if(a.mobility||['rift-step','sky-cleave'].includes(a.id)){hero.visualAction.toX=hero.x;hero.visualAction.toY=hero.y;hero.visualAction.snapMotion=true;}
    this.combatBurst(hero,hero,'cast',this.combatTheme(hero),.8,{
      // Basic attacks can replace visualAction on the next tick. Preserve the
      // resolved endpoints and talent-adjusted radius for the cast's own life.
      angle,abilityId:a.id,cast:{...hero.visualAction,radius:a.radius}
    });
    const control=hero.isPlayer?this.controlFor(hero):null;
    if(control&&a.id!=='warlord-command'){
      control.moveTarget=null;
      if(control.attackOrder)hero.attackTimer=Math.max(hero.attackTimer,.16);
      if(a.mobility||['rift-step','sky-cleave'].includes(a.id)){
        // A deliberate dash disengages. Ordinary spells preserve the attack order.
        this.cancelPlayerOrder(hero);
      }
    }
    // Free orders must not recharge items, restore mana or trigger other cast procs.
    if(a.id==='warlord-command'){
      if(!charge&&this.bonus(hero,'goblinStampede')){
        for(const ally of this.nearby(hero.x,hero.y,140))if(ally.team===hero.team&&dist(hero,ally)<120)this.applyStatus(ally,'guard',2,{factor:.82,sourceId:hero.id});
        this.effect('shield',hero.x,hero.y,120,a.color,.5,{team:hero.team});
      }
      this._castSource=null;return true;
    }
    const restore=this.bonus(hero,'castHeal');if(restore)this.heal(hero,hero.maxHp*restore,hero);
    link(this,hero,slot,at,a.color);
    this.progressionHook(onCast,hero,a,{at,angle,power,slot});this._castSource=null;
    return true;
  }
  summon(hero,subtype,count,at,lifetime,options={}){
    // A fresh cast replaces that owner's old same-species summons; no unbounded army stacking.
    for(const old of this.units)if(old.alive&&old.kind==='summon'&&old.ownerId===hero.id&&old.subtype===subtype){this.presentation('summon-depart',old,.65,{subtype,ownerId:hero.id});old.alive=false;old.deathTime=.25;}
    const config={spirit:{hp:240,damage:28,speed:184,range:43,r:13},treant:{hp:420,damage:27,speed:124,range:46,r:19},bear:{hp:740,damage:61,speed:151,range:50,r:23},wolf:{hp:200,damage:31,speed:218,range:37,r:12}}[subtype];
    const scale=(1+(hero.level-1)*.08)*(1+this.bonus(hero,'summonPower'));
    for(let i=0;i<count;i++){
      const angle=i*Math.PI*2/count,p=this.safePoint({x:at.x+Math.cos(angle)*35,y:at.y+Math.sin(angle)*35},config.r);
      const summoned=this.addUnit('summon',hero.team,p.x,p.y,{...config,hp:config.hp*scale,damage:config.damage*scale,subtype,ownerId:hero.id,lifetime,attackRate:.95/(1+this.bonus(hero,'summonHaste')),lane:hero.lane,level:hero.level,...options});
      if(subtype==='bear'){
        const scaled=modifyItemStatus(this,{team:1-hero.team},'slow',1.2,{factor:.3,sourceId:hero.id});
        summoned.onHitSlow={factor:scaled.extra.factor,duration:scaled.duration,itemScaled:true};
      }
      summoned.visualSpawn={at:this.time,duration:subtype==='treant'?.65:subtype==='bear'?.5:.45,kind:'summon',subtype};
      this.presentation('summon-arrive',summoned,.7,{subtype,ownerId:hero.id,theme:this.combatTheme(hero),r:config.r+22});
      this.progressionHook(onSummon,hero,summoned,i);
      this.effect('level',p.x,p.y,40,HEROES[hero.heroId].color,.6);
    }
  }
  fireSkill(hero,angle,props){
    props={...props};
    for(const type of ['burn','poison'])if(props[type]&&!props.itemScaled){
      const scaled=modifyItemStatus(this,{team:1-hero.team},type,props[type+'Duration'],{dps:props[type],sourceId:hero.id});
      props[type]=scaled.extra.dps;props[type+'Duration']=scaled.duration;
    }
    if(props.slow&&!props.itemScaled){
      const scaled=modifyItemStatus(this,{team:1-hero.team},'slow',props.slowDuration||2,{factor:props.slow,sourceId:hero.id});
      props.slow=scaled.extra.factor;props.slowDuration=scaled.duration;
    }
    if(props.burn||props.poison||props.slow)props.itemScaled=true;
    const p={id:this.nextId++,abilityId:this._castSource?.visualAction?.abilityId,x:hero.x+Math.cos(angle)*(hero.r+8),y:hero.y+Math.sin(angle)*(hero.r+8),prevX:hero.x,prevY:hero.y,angle,
      vx:Math.cos(angle)*props.speed,vy:Math.sin(angle)*props.speed,team:hero.team,ownerId:hero.id,sourceId:hero.id,sourceKind:hero.kind,life:props.range/props.speed,hit:new Set(),theme:this.combatTheme(hero,props.damageType||'magic',{basic:props.type==='arrow'||props.type==='longshot'}),...props};
    this.projectiles.push(p);return p;
  }
  basicAttack(unit,target){
    if(!unit?.alive||!target?.alive||!hostile(unit,target)||this.isProtected(target)||unit.attackTimer>0||unit.status.stun||unit.recallIn||(unit.team>=0&&!this.canSee(unit.team,target)))return false;
    const d=dist(unit,target);if(d>unit.range+target.r+unit.r*.35)return false;
    const expansion=prepareExpansionAttack(this,unit);if(expansion===false)return false;
    if(unit.receipt)delete unit.receipt;
    unit.attackTimer=unit.attackRate/(1+(unit.status.haste?.attack||0)+(blessed(unit,'boar',this.time)?.18:blessed(unit,'raptor',this.time)?.25:0))*(expansion?.intervalFactor||1);unit.attackAnim=.26;unit.angle=Math.atan2(target.y-unit.y,target.x-unit.x);
    if(!(unit.visualAction?.impactAt>this.time))this.visualAction(unit,'attack',.32,{toX:target.x,toY:target.y});
    if(expansion?.sixthRound&&unit.visualAction)unit.visualAction.sixthRound=true;
    unit.revealedUntil=this.time+2;
    if(unit.range>100){
      const color=unit.kind==='tower'||unit.kind==='core'?(unit.team?'#ff98bc':'#87d5ff'):HEROES[unit.heroId]?.color||'#edd8a0';
      let attackDamage=expansion?.damage??unit.damage;
      if(unit.regiment==='mage'){
        this.zones.push({type:'mage-pulse',shape:'circle',theme:'arcane',x:target.x,y:target.y,team:unit.team,ownerId:unit.id,r:55,
          delay:.52,maxDelay:.52,life:.62,maxLife:.62,tickIn:.52,damage:attackDamage,color:'#da9afe'});
        return true;
      }
      if(structure(unit)){
        const continuing=unit.focusId===target.id&&this.time-(unit.lastShotAt??-100)<3.2;
        unit.focusShots=target.kind==='hero'?(continuing?Math.min(3,(unit.focusShots||0)+1):0):0;
        unit.focusId=target.id;unit.lastShotAt=this.time;
        if(target.kind==='hero')attackDamage*=1.35*(1+unit.focusShots*.25);
      }
      this.projectiles.push({id:this.nextId++,x:unit.x,y:unit.y-8,prevX:unit.x,prevY:unit.y-8,angle:unit.angle,team:unit.team,ownerId:unit.ownerId??unit.id,sourceId:unit.id,sourceKind:unit.kind,
        targetId:target.id,speed:structure(unit)?650:unit.kind==='archer'?400:520,life:2.5,type:unit.heroId==='ranger'||unit.kind==='archer'?'arrow':'bolt',color,r:structure(unit)?6:4,damage:attackDamage,pierce:0,hit:new Set(),basic:true,theme:this.combatTheme(unit,'physical',{basic:true}),...expansion?.projectile});
    }else{
      this.effect('slash',unit.x,unit.y,unit.range,'#ffe7b9',.2,{angle:unit.angle,x2:target.x,y2:target.y});
      const dealt=this.damage(target,expansion?.damage??unit.damage,unit,'physical',false,{basic:true});
      if(unit.subtype==='bear')this.applyStatus(target,'slow',unit.onHitSlow?.duration??1.2,{factor:unit.onHitSlow?.factor??.3,sourceId:unit.ownerId??unit.id,itemScaled:!!unit.onHitSlow?.itemScaled});
      if(unit.siege&&structure(target))this.damage(target,unit.damage*(unit.subtype==='colossus'?.6:.2),unit,'physical',true);
      if(unit.siege&&unit.subtype==='maw')for(const other of this.nearby(target.x,target.y,95))if(other.alive&&other.team!==unit.team&&(other.kind==='footman'||other.kind==='archer')&&other.id!==target.id&&dist(other,target)<85)this.damage(other,unit.damage*.8,unit,'physical',true);
      const life=this.bonus(unit,'lifesteal');if(life)this.heal(unit,dealt*life,unit,true);
    }
    return true;
  }
  update(dt,input={}){
    if(this.paused||this.winner!==null||!Number.isFinite(dt)||dt<=0)return;
    if(!this.online)this.playerCommands(input);
    let left=Math.min(dt,2);while(left>1e-8&&this.winner===null){const step=Math.min(.05,left);this.step(step,input);left-=step;}
  }
  step(dt,input){
    this.time+=dt;this.waveIn-=dt;this.beastIn-=dt;
    if(this.beastIn<=15&&this.beastIn>0&&this.warnedBeastIndex!==this.beastIndex){this.warnedBeastIndex=this.beastIndex;this.announce('River beast awakens in '+Math.ceil(this.beastIn)+' seconds. Prepare the river!','beast');}
    for(const team of [0,1]){const choice=this.beastChoice(team);if(choice&&this.time>=choice.expiresAt)this.setBeastChoice(team,null);}
    if(this.waveIn<=0){skybreaker(this);this.spawnWave(0);this.spawnWave(1);this.waveNumber++;this.waveIn+=RULES.waveInterval;}
    if(this.beastIn<=0){this.spawnBeast(this.beastIndex++);this.beastIn+=RULES.beastInterval;}
    for(const camp of this.campStates)if(!camp.spawned){camp.respawnIn-=dt;if(camp.respawnIn<=0)this.spawnCamp(camp);}
    this.rebuildGrid();this.planIn-=dt;if(this.planIn<=0){this.planIn=1.6;this.planTeams();}
    for(const unit of this.units){
      unit.moving=false;unit.vx=unit.vy=0;unit.attackAnim=Math.max(0,unit.attackAnim-dt);unit.attackTimer=Math.max(0,unit.attackTimer-dt);unit.splashIn=Math.max(0,unit.splashIn-dt);
      if(!unit.alive){unit.deathTime=Math.max(0,unit.deathTime-dt);if(unit.kind==='hero'){unit.respawnIn=Math.max(0,unit.respawnIn-dt);if(unit.respawnIn===0)this.respawn(unit);}continue;}
      this.tickStatuses(unit,dt);if(!unit.alive)continue;
      if(unit.kind==='hero'){
        tickExpansionHero(this,unit,dt);
        tickResonanceHero(this,unit,dt);
        if(unit.horde)tickHorde(this,unit,dt);
        for(let i=0;i<4;i++)unit.cooldowns[i]=Math.max(0,unit.cooldowns[i]-dt);
        if(blessed(unit,'treant',this.time))this.heal(unit,unit.maxHp*.01*dt,unit,true);
        unit.mana=Math.min(unit.maxMana,unit.mana+(3.7+(blessed(unit,'spider',this.time)?7:0)+this.bonus(unit,'manaRegen'))*dt);
        if(this.time-unit.lastDamageAt>6)this.heal(unit,1.5*dt,null,true);
        const well=WORLD.bases[unit.team].well;
        if(dist(unit,well)<RULES.wellRadius){this.heal(unit,unit.maxHp*.17*dt,null,true);unit.mana=Math.min(unit.maxMana,unit.mana+unit.maxMana*.2*dt);}
        const control=unit.isPlayer?this.controlFor(unit):null;
        const playerInput=this.online?control?.input:input;
        if(control&&unit.recallIn>0&&(Math.hypot(playerInput.move?.x||0,playerInput.move?.y||0)>.05||playerInput.moveTo||playerInput.attack)){unit.recallIn=0;}
        if(unit.recallIn>0){unit.recallIn-=dt;if(unit.recallIn<=0){unit.x=well.x;unit.y=well.y;unit.path=null;unit.targetId=null;this.effect('blink',unit.x,unit.y,70,HEROES[unit.heroId].color,.8);if(control)control.moveTarget=null;}continue;}
        if(unit.status.stun)continue;
        if(control)this.tickPlayer(unit,dt,playerInput,control);
        else if(unit.bot)this.tickBot(unit,dt);
        activateSite(this,unit);
      }else if(unit.subtype==='goblin')tickGoblin(this,unit,dt);
      else if(unit.kind==='summon'&&unit.stationary)this.tickSummon(unit,dt);
      else if(unit.status.stun)continue;
      else if(structure(unit))this.tickStructure(unit);
      else if(unit.team===-1)this.tickNeutral(unit,dt);
      else if(unit.kind==='summon')this.tickSummon(unit,dt);
      else if(unit.siege)this.tickSiege(unit,dt);
      else this.tickLaneUnit(unit,dt);
    }
    tickProgression(this,dt);
    tickExpansion(this,dt);
    tickResonance(this,dt);
    this.tickProjectiles(dt);this.tickZones(dt);
    for(const e of this.effects){e.life-=dt;if(e.followId){const u=this.units.find(u=>u.id===e.followId);if(u){e.x=u.x;e.y=u.y;}}}
    for(const t of this.texts){t.life-=dt;t.y-=25*dt;}
    this.effects=this.effects.filter(e=>e.life>0);this.texts=this.texts.filter(t=>t.life>0);
    this.units=this.units.filter(u=>u.alive||u.kind==='hero'||structure(u)||u.deathTime>0);
    updateVision(this);
  }
  tickStatuses(u,dt){
    if(u.shieldTime>0){u.shieldTime-=dt;if(u.shieldTime<=0){u.shield=0;u.shieldLayers=[];delete u.shieldVisual;}}
    for(const [key,s] of Object.entries(u.status)){
      if(s.layers){
        for(const layer of s.layers)layer.remaining-=dt;
        const active=s.layers.filter(layer=>layer.remaining>0);
        if(active.length)u.status[key]=key==='guard'?guardStatus(active):movementStatus(active);else delete u.status[key];
        continue;
      }
      s.remaining-=dt;
      if((key==='burn'||key==='poison')&&s.dps){
        const source=this.units.find(v=>v.id===s.sourceId);
        if(s.proc)this.progressionDepth++;
        try{this.damage(u,s.dps*dt,source,key==='burn'?'fire':'poison',true,{periodic:true});}finally{if(s.proc)this.progressionDepth--;}
        s.textIn=(s.textIn||0)-dt;if(s.textIn<=0){this.float(u,Math.round(s.dps*.6),key==='burn'?COLORS.fire:COLORS.poison);s.textIn=.6;}
      }
      if(s.remaining<=0)delete u.status[key];
    }
  }
  respawn(h){
    const well=WORLD.bases[h.team].well;h.x=well.x+(h.team?-1:1)*(h.slot===0?45:h.slot===3?-60:-20);h.y=well.y+([0,-77,77,0][h.slot]||0);h.hp=h.maxHp;h.mana=h.maxMana;h.alive=true;h.status={};h.shield=0;h.recallIn=0;
    h.cooldowns=h.cooldowns.map(c=>Math.min(c,3));h.contributors={};h.supportContributors={};h.supporters={};h.combatTargets={};h.shieldLayers=[];delete h.shieldVisual;delete h.visualAction;delete h.visualHit;delete h.visualDeath;delete h.visualSpawn;h.brain={};h.path=null;h.pathGoal=null;h.targetId=null;h.thinkIn=0;h.aiState='departing';h.ccRecoveryUntil=0;
    delete h.lastLink;delete h.attunement;delete h.blessing;
    delete h.timeWard;delete h.displacementRecoveryUntil;if(h.heroId==='vela'){initExpansionHero(h);this.refreshStats(h);}
    if(h.isPlayer)this.cancelPlayerOrder(h);this.effect('level',h.x,h.y,60,HEROES[h.heroId].color,.9);
  }
  validPlayerTarget(target,hero=this.player){return !!target&&target.alive&&hostile(hero,target)&&!this.isProtected(target)&&this.canSee(hero.team,target);}
  playerAttackSearchRadius(hero=this.player){return Math.max(360,hero.range+140);}
  nearestPlayerEnemy(hero=this.player,priority='nearest'){
    // Automatic attacks engage locally. Explicit orders can pursue targets farther.
    let nearest=null,distance=Infinity;const radius=this.playerAttackSearchRadius(hero);
    for(const target of this.units)if(this.validPlayerTarget(target,hero)){
      const d=dist(hero,target)-target.r;
      if(d>radius)continue;
      const preferred=priority==='hero'?target.kind==='hero':priority==='structure'?structure(target):
        priority==='creature'?target.kind!=='hero'&&!structure(target):false;
      const score=priority==='low'?target.hp:priority==='percent'?target.hp/target.maxHp:d-(preferred?1000:0);
      if(score<distance){nearest=target;distance=score;}
    }
    return nearest;
  }
  cancelPlayerOrder(hero=this.player){
    const control=this.controlFor(hero);
    if(control){control.attackOrder=null;control.moveTarget=null;}
    if(hero){hero.targetId=null;hero.path=null;hero.pathGoal=null;hero.navPath=null;hero.navGoal=null;hero.navTime=0;}
  }
  attackNearest(hero=this.player,priority='nearest'){
    if(!['nearest','hero','structure','creature','low','percent'].includes(priority))return false;
    const control=this.controlFor(hero);
    if(!control||!hero?.alive||this.paused||this.winner!==null)return false;
    this.cancelPlayerOrder(hero);hero.recallIn=0;
    const target=this.nearestPlayerEnemy(hero,priority);
    control.attackOrder={type:'attack',targetId:target?.id??null,explicit:false};
    if(priority!=='nearest')control.attackOrder.priority=priority;
    hero.targetId=control.attackOrder.targetId;return true;
  }
  attackTarget(targetId,hero=this.player){
    const target=this.units.find(u=>u.id===targetId),control=this.controlFor(hero);
    if(!control||!hero?.alive||this.paused||this.winner!==null||!this.validPlayerTarget(target,hero))return false;
    this.cancelPlayerOrder(hero);hero.recallIn=0;
    control.attackOrder={type:'attack',targetId:target.id,explicit:true};hero.targetId=target.id;return true;
  }
  movePlayerTo(point,hero=this.player){
    const control=this.controlFor(hero);
    if(!control||!hero?.alive||this.paused||this.winner!==null||!Number.isFinite(point?.x)||!Number.isFinite(point?.y))return false;
    cancelExpansionChannel(this,hero);this.cancelPlayerOrder(hero);hero.recallIn=0;control.moveTarget=this.safePoint(point,hero.r);return true;
  }
  playerCommands(input,hero=this.player){
    const control=this.controlFor(hero);
    if(!control||!hero)return;
    const pressed=!!input.attack&&!control.attackHeld;control.attackHeld=!!input.attack;
    if(!hero.alive)return;
    // Moving cancels a chase even while stunned.
    const moving=hasMovement(input.move),freshMovement=moving&&!control.movementHeld;
    control.movementHeld=moving;
    if(moving){
      if(hero.channel&&!freshMovement)return;
      cancelExpansionChannel(this,hero);this.cancelPlayerOrder(hero);hero.recallIn=0;
    }
    else if(Number.isFinite(input.moveTo?.x)&&Number.isFinite(input.moveTo?.y))this.movePlayerTo(input.moveTo,hero);
    else if(pressed)this.attackNearest(hero);
  }
  tickPlayer(h,dt,input,control=this.controlFor(h)){
    const hasAim=Number.isFinite(input.aim?.x)&&Number.isFinite(input.aim?.y);
    if(hasAim)control.aim=input.aim;
    if(h.channel){h.angle=h.channel.angle;return;}
    if(hasAim)h.angle=Math.atan2(input.aim.y-h.y,input.aim.x-h.x);
    const mx=Number(input.move?.x)||0,my=Number(input.move?.y)||0;
    if(Math.hypot(mx,my)>.05){this.moveDirect(h,mx,my,dt);return;}
    if(control.moveTarget){if(dist(h,control.moveTarget)<12)control.moveTarget=null;else this.moveToward(h,control.moveTarget,dt);return;}
    const order=control.attackOrder;
    if(!order)return;
    let target=this.units.find(u=>u.id===order.targetId);
    if(!order.explicit||!this.validPlayerTarget(target,h)){
      const previousId=target?.id, nearest=this.nearestPlayerEnemy(h,order.priority);
      const edge=u=>dist(h,u)-u.r;
      if(!this.validPlayerTarget(target,h)||edge(target)>this.playerAttackSearchRadius(h)||
        (nearest&&(order.priority||edge(nearest)+18<edge(target))))target=nearest;
      order.targetId=target?.id??null;order.explicit=false;
      if(target?.id!==previousId){h.path=null;h.pathGoal=null;h.navPath=null;h.navGoal=null;h.navTime=0;}
    }
    h.targetId=target?.id??null;
    if(target){
      h.angle=Math.atan2(target.y-h.y,target.x-h.x);
      if(dist(h,target)>h.range+target.r+h.r*.35)this.moveToward(h,target,dt);
      this.basicAttack(h,target);
    }
  }
  tickStructure(u){
    const valid=t=>t?.alive&&t.team>=0&&t.team!==u.team&&!structure(t)&&dist(u,t)<=u.range+t.r&&this.canSee(u.team,t);
    let target=this.units.find(t=>t.id===u.aggroId&&u.aggroUntil>this.time&&valid(t));
    if(!target)target=this.units.find(t=>t.id===u.targetId&&valid(t));
    if(!target){
      const options=this.nearby(u.x,u.y,u.range+50).filter(valid);
      options.sort((a,b)=>((a.kind==='hero'?160:0)+dist(a,u))-((b.kind==='hero'?160:0)+dist(b,u)));target=options[0];
    }
    u.targetId=target?.id??null;
    if(target)this.basicAttack(u,target);
    else{u.focusId=null;u.focusShots=0;}
  }
  tickLaneUnit(u,dt){
    if(u.regiment==='standard')raiseBanner(this,u);
    let target=this.units.find(v=>v.id===u.targetId&&v.alive&&v.team!==u.team&&v.team>=0&&dist(v,u)<290&&!this.isProtected(v)&&this.canSee(u.team,v));
    if(!target)target=this.findTarget(u,225,false);
    if(target){u.targetId=target.id;if(!this.basicAttack(u,target)&&dist(u,target)>u.range+target.r+u.r*.3)this.moveToward(u,target,dt);}
    else{
      u.targetId=null;const path=u.path||this.lanePath(u.lane,u.team,u);u.path=path;
      while(u.waypoint<path.length&&dist(u,path[u.waypoint])<28)u.waypoint++;
      const goal=path[u.waypoint]||WORLD.bases[1-u.team];this.moveToward(u,goal,dt);
    }
  }
  tickSummon(u,dt){
    if(tickPrismPylon(this,u,dt))return;
    if(tickExpansionDevice(this,u,dt))return;
    u.lifetime-=dt;if(u.lifetime<=0){this.presentation('summon-depart',u,.65,{subtype:u.subtype,ownerId:u.ownerId});u.alive=false;u.deathTime=.4;this.effect('ring',u.x,u.y,35,'#a9e1cc',.4);return;}
    const owner=this.units.find(v=>v.id===u.ownerId),ownerTarget=this.units.find(v=>v.id===owner?.targetId&&v.alive&&this.canSee(u.team,v));
    const hunted=u.huntUntil>this.time?this.units.find(v=>v.id===u.huntTargetId&&hostile(u,v)&&this.canSee(u.team,v)&&dist(u,v)<460):null;
    const target=hunted||(ownerTarget&&dist(u,ownerTarget)<460?ownerTarget:this.findTarget(u,300,true));
    if(target){u.targetId=target.id;if(!this.basicAttack(u,target)&&dist(u,target)>u.range+target.r)this.moveToward(u,target,dt);}
    else if(owner?.alive&&dist(u,owner)>65)this.moveToward(u,{x:owner.x+Math.cos(u.id)*42,y:owner.y+Math.sin(u.id)*42},dt);
    else if(!owner?.alive)this.tickLaneUnit(u,dt);
  }
  tickNeutral(u,dt){
    const home={x:u.homeX,y:u.homeY};let target=this.units.find(v=>v.id===u.aggroId&&v.alive&&v.team>=0&&dist(v,home)<280);
    if(target&&u.aggroUntil>this.time&&dist(u,home)<270){
      if(u.kind==='camp'&&u.leader)campAttack(this,u,target,dt);
      if(u.kind==='camp')for(const ally of this.nearby(u.x,u.y,140))if(ally.kind==='camp'&&ally.campId===u.campId&&!ally.aggroId){ally.aggroId=target.id;ally.aggroUntil=this.time+6;}
      if(!this.basicAttack(u,target)&&dist(u,target)>u.range+target.r)this.moveToward(u,target,dt);
      if(u.kind==='beast'){
        u.slamIn-=dt;
        if(u.slamIn<=0){
          const scale=beastScaling(u.tier).special;
          if(u.subtype==='skybreaker')skyStorm(this,u,target,scale);
          else if(u.subtype==='maw'){
            u.slamIn=5.5;const angle=Math.atan2(target.y-u.y,target.x-u.x),delay=.75;
            this.visualAction(u,'maw-bite',delay+.3,{impactAt:this.time+delay,angle,toX:target.x,toY:target.y});
            this.zones.push({type:'maw-bite',shape:'cone',x:u.x,y:u.y,r:195,range:195,angle,arc:Math.PI*.58,life:delay+.1,maxLife:delay+.1,delay,maxDelay:delay,tickIn:delay,ownerId:u.id,team:-1,damage:95*scale,color:'#e8b170',charge:120,createdAt:this.time,fromX:u.x,fromY:u.y});
          }else{
            u.slamIn=6.5;const angle=Math.atan2(target.y-u.y,target.x-u.x);
            this.visualAction(u,'colossus-rock',1.66,{impactAt:this.time+.8,angle,toX:target.x,toY:target.y});
            for(let i=0;i<3;i++){
              const p=this.safePoint({x:u.x+Math.cos(angle)*(80+i*80),y:u.y+Math.sin(angle)*(80+i*80)},12),delay=.8+i*.28;
              this.zones.push({type:'colossus-rock',shape:'circle',x:p.x,y:p.y,r:67,life:delay+.1,maxLife:delay+.1,delay,maxDelay:delay,tickIn:delay,ownerId:u.id,team:-1,damage:75*scale,color:'#b1d783',slow:.4,createdAt:this.time,fromX:u.x,fromY:u.y});
            }
          }
        }
      }
    }else{
      if(u.aggroId)u.contributors={};
      u.aggroId=null;if(dist(u,home)>20)this.moveToward(u,home,dt);
      if(u.hp<u.maxHp)u.hp=Math.min(u.maxHp,u.hp+u.maxHp*.09*dt);
    }
  }
  tickSiege(u,dt){
    if(u.dispatchIn>0){u.dispatchIn=Math.max(0,u.dispatchIn-dt);return;}
    if(u.subtype==='colossus'){
      u.siegeIn=(u.siegeIn||0)-dt;
      if(u.siegeIn<=0){
        u.siegeIn=3;
        for(const ally of this.nearby(u.x,u.y,155))if(ally.alive&&ally.team===u.team&&(ally.kind==='footman'||ally.kind==='archer')&&dist(u,ally)<145)this.shield(ally,45*beastScaling(u.tier,true).ward,3.2,u);
        this.effect('ring',u.x,u.y,145,'#b6d987',.55,{team:u.team});
      }
    }
    this.tickLaneUnit(u,dt);
  }
  findTarget(u,range,includeNeutral=false){
    const options=this.nearby(u.x,u.y,range+60).filter(t=>hostile(u,t)&&(includeNeutral||t.team>=0)&&dist(t,u)<=range+t.r&&!this.isProtected(t)&&(u.team<0||this.canSee(u.team,t)));
    options.sort((a,b)=>this.targetScore(u,a)-this.targetScore(u,b));return options[0]||null;
  }
  targetScore(u,t){
    let score=dist(u,t);if(t.kind==='hero')score-=55;if(structure(t))score+=80;if(t.team===-1)score+=60;
    if(u.kind==='hero'){score-=Math.max(0,1-t.hp/t.maxHp)*75;const focus=this.teamPlans[u.team]?.focusId;if(t.id===focus)score-=100;}
    return score+expansionTargetBias(this,u,t);
  }
  tickProjectiles(dt){
    for(const p of this.projectiles){
      p.life-=dt;if(p.life<=0)continue;p.prevX=p.x;p.prevY=p.y;
      if(p.targetId){const target=this.units.find(u=>u.id===p.targetId&&u.alive);if(!target||(p.visibleOnly&&!this.canSee(p.team,target))){p.life=0;continue;}p.angle=Math.atan2(target.y-p.y,target.x-p.x);p.vx=Math.cos(p.angle)*p.speed;p.vy=Math.sin(p.angle)*p.speed;}
      p.x+=p.vx*dt;p.y+=p.vy*dt;
      let terrainHit=false;
      if(p.terrainCollision&&!this.clearLine({x:p.prevX,y:p.prevY},p,Math.min(8,p.r))){
        const length=Math.hypot(p.x-p.prevX,p.y-p.prevY),dx=(p.x-p.prevX)/(length||1),dy=(p.y-p.prevY)/(length||1);let traveled=0;
        p.x=p.prevX;p.y=p.prevY;
        while(traveled<length){
          const step=Math.min(4,length-traveled),next={x:p.x+dx*step,y:p.y+dy*step};
          if(!this.clearLine(p,next,Math.min(8,p.r)))break;
          p.x=next.x;p.y=next.y;traveled+=step;
        }
        terrainHit=true;
      }
      const source=this.units.find(u=>u.id===p.sourceId)||(p.sourceId!==p.ownerId?{id:p.sourceId,kind:p.sourceKind||'summon',team:p.team,ownerId:p.ownerId}:this.units.find(u=>u.id===p.ownerId))||{id:p.sourceId,kind:p.sourceKind,team:p.team,ownerId:p.ownerId};
      const candidates=this.nearby((p.prevX+p.x)/2,(p.prevY+p.y)/2,Math.hypot(p.x-p.prevX,p.y-p.prevY)/2+70).filter(u=>u.alive&&!p.hit.has(u.id)&&u.id!==p.sourceId&&
        (p.targetId?u.id===p.targetId:(u.team!==p.team||p.healing&&!structure(u)||p.prismRelay&&u.subtype==='prism-pylon'&&u.ownerId===p.ownerId))&&(!p.expansion||!this.isProtected(u))&&(!p.visibleOnly||this.canSee(p.team,u))&&(!p.terrainCollision||this.clearLine({x:p.prevX,y:p.prevY},u,Math.min(8,p.r)))&&segmentDistance(u.x,u.y,{x:p.prevX,y:p.prevY},{x:p.x,y:p.y})<u.r+p.r);
      candidates.sort((a,b)=>Math.hypot(a.x-p.prevX,a.y-p.prevY)-Math.hypot(b.x-p.prevX,b.y-p.prevY));
      for(const target of candidates){
        if(p.prismRelay&&target.team===p.team&&target.subtype==='prism-pylon'){
          refractPrismBolt(this,target,p,source);p.life=0;break;
        }
        p.hit.add(target.id);
        if(target.team===p.team&&p.healing)this.heal(target,p.healing,source);
        else{
          const actual=this.damage(target,expansionProjectileDamage(this,p,source,target)*(structure(target)&&!p.basic ? .4 : 1),source,p.damageType||'physical',false,{basic:!!p.basic,theme:p.theme,angle:p.angle,abilityId:p.abilityId});
          onExpansionProjectileHit(this,p,source,target,actual);
          onResonanceProjectileHit(this,p,source,target,actual);
          if(actual>0&&!p.basic&&(p.poison||p.burn))this.groundMark(p.poison?'poison':'scorch',{x:target.x,y:target.y},Math.min(32,p.r+14),p.poison?'poison':'fire',{ownerId:p.ownerId,team:p.team,visibilityId:target.id,visibleTo:target.alive?this.visualAudience(target):target.visualDeath?.visibleTo||[]});
          if(p.burn)this.applyStatus(target,'burn',p.burnDuration,{dps:p.burn,sourceId:p.ownerId,itemScaled:!!p.itemScaled});
          if(p.poison)this.applyStatus(target,'poison',p.poisonDuration,{dps:p.poison,sourceId:p.ownerId,itemScaled:!!p.itemScaled});
          if(p.basic&&source?.heroId&&this.bonus(source,'lifesteal'))this.heal(source,actual*this.bonus(source,'lifesteal'),source,true);
          p.pierce--;if(p.pierce<0){p.life=0;break;}
        }
      }
      if(terrainHit)p.life=0;
      if(p.x<0||p.y<0||p.x>WORLD.width||p.y>WORLD.height)p.life=0;
    }
    this.projectiles=this.projectiles.filter(p=>p.life>0);
  }
  tickZones(dt){
    for(const z of this.zones){
      z.life-=dt;z.tickIn-=dt;if(z.tickIn>0)continue;
      const source=this.units.find(u=>u.id===z.ownerId);if(!source){z.life=0;continue;}
      const units=this.nearby(z.x,z.y,z.r+55).filter(u=>u.alive&&dist(u,z)<z.r+u.r);
      if(['maw-bite','colossus-rock','sky-storm','wild-strike'].includes(z.type)){
        if(!source.alive){z.life=0;continue;}
        for(const t of units)if(t.team!==z.team&&t.team>=0&&(!z.arc||Math.abs(Math.atan2(Math.sin(Math.atan2(t.y-z.y,t.x-z.x)-z.angle),Math.cos(Math.atan2(t.y-z.y,t.x-z.x)-z.angle)))<=z.arc/2)){
          this.damage(t,z.damage,source,'physical',false,{periodic:true});this.applyStatus(t,'slow',1.2,{factor:z.slow||.25});
        }
        if(z.charge){const p=this.safePoint({x:source.x+Math.cos(z.angle)*z.charge,y:source.y+Math.sin(z.angle)*z.charge},source.r);source.x=p.x;source.y=p.y;}
        this.effect('explosion',z.x,z.y,z.r,z.color,.6,{theme:z.theme||this.combatTheme(source,'physical')});z.life=0;
      }else if(z.type==='mage-pulse'){
        if(source.alive){
          for(const t of units)if(t.team===1-z.team)this.damage(t,z.damage,source,'magic',false,{periodic:true});
          this.effect('explosion',z.x,z.y,z.r,z.color,.34,{theme:'arcane',team:z.team});
        }
        z.life=0;
      }else if(z.type==='bomb'||z.type==='wild-slam'){
        for(const t of units)if(t.team!==z.team){this.damage(t,z.damage*(structure(t)?.35:1),source,z.type==='bomb'?'magic':'physical',false,{periodic:true});if(z.stun)this.applyStatus(t,'stun',z.stun,{sourceId:source.id});else this.applyStatus(t,'slow',1.5,{factor:.35,sourceId:source.id});}
        this.effect('explosion',z.x,z.y,z.r,z.color,.6,{theme:z.theme||this.combatTheme(source,'physical')});z.life=0;
      }else if(z.type==='storm'){
        const damage=z.damage*(z.detonated?1:1.65);z.detonated=true;for(const t of units)if(t.team!==z.team)this.damage(t,damage*(structure(t)?.35:1),source,'magic',false,{periodic:true});
        this.effect('explosion',z.x,z.y,z.r,z.color,.4,{theme:z.theme||this.combatTheme(source)});z.tickIn=.7;
      }else if(z.type==='field'){
        for(const t of units)if(t.team===z.team){if(z.shield&&!z.applied.has(t.id)){this.shield(t,z.shield,5,source);z.applied.add(t.id);}if(z.healing)this.heal(t,z.healing*.5,source);}
        else this.applyStatus(t,'slow',z.slowDuration??.6,{factor:z.slow??.25,sourceId:source.id,itemScaled:!!z.itemScaled});z.tickIn=.5;
      }else if(z.type==='tree'||z.type==='heal'){
        for(const t of units)if(t.team===z.team)this.heal(t,z.healing,source);
        else {if(z.damage)this.damage(t,z.damage*(structure(t)?.35:1),source,'magic',false,{periodic:true});if(z.slow)this.applyStatus(t,'slow',z.slowDuration??1.1,{factor:z.slow,sourceId:source.id,itemScaled:!!z.itemScaled});}
        z.tickIn=1;
      }
    }
    this.zones=this.zones.filter(z=>z.life>0);
  }
  rebuildGrid(){this.grid.clear();for(const u of this.units)if(u.alive){const key=(Math.floor(u.x/160))+','+(Math.floor(u.y/160));let list=this.grid.get(key);if(!list)this.grid.set(key,list=[]);list.push(u);}}
  nearby(x,y,r){const result=[];for(let gx=Math.floor((x-r)/160);gx<=Math.floor((x+r)/160);gx++)for(let gy=Math.floor((y-r)/160);gy<=Math.floor((y+r)/160);gy++){const list=this.grid.get(gx+','+gy);if(list)result.push(...list);}return result;}
  speed(u){
    const current=u.kind==='hero'&&!u.status.slow&&inCurrent(u)?1.09:1;
    return u.speed*current*(blessed(u,'wolf',this.time)?1.12:1)*(1-(u.status.slow?.factor||0)*(u.frenzyUntil>this.time?.5:1))*(1+(u.status.haste?.factor||0))*(1-(u.status.steadyAim?.penalty||0));}
  safePoint(p,r=17){
    const out={x:clamp(p.x,r+15,WORLD.width-r-15),y:clamp(p.y,r+15,WORLD.height-r-15)};
    for(let pass=0;pass<3;pass++)for(const o of WORLD.obstacles){const dx=out.x-o.x,dy=out.y-o.y,d=Math.hypot(dx,dy),min=r+o.r;if(d<min){const a=d?Math.atan2(dy,dx):0;out.x=o.x+Math.cos(a)*(min+1);out.y=o.y+Math.sin(a)*(min+1);}}
    out.x=clamp(out.x,r+15,WORLD.width-r-15);out.y=clamp(out.y,r+15,WORLD.height-r-15);return out;
  }
  clearLine(a,b,r=17){return !WORLD.obstacles.some(o=>Math.abs(o.x-(a.x+b.x)/2)<Math.abs(a.x-b.x)/2+o.r+r&&Math.abs(o.y-(a.y+b.y)/2)<Math.abs(a.y-b.y)/2+o.r+r&&segmentDistance(o.x,o.y,a,b)<o.r+r+3);}
  moveDirect(u,dx,dy,dt){
    const length=Math.hypot(dx,dy);if(length<.01)return;dx/=length;dy/=length;const speed=this.speed(u),oldX=u.x,oldY=u.y;
    const p=this.safePoint({x:u.x+dx*speed*dt,y:u.y+dy*speed*dt},u.r);
    if(u.bot){
      const target=u.brain?.action!=='retreat'&&this.units.find(v=>v.id===u.brain?.targetId&&v.alive);
      if(this.towerThreatOnPath(u,p,target||null,false)){u.aiState='waiting for wave';return;}
    }
    u.x=p.x;u.y=p.y;
    if(Math.hypot(u.x-oldX,u.y-oldY)>.001)cancelExpansionChannel(this,u);
    u.vx=(u.x-oldX)/dt;u.vy=(u.y-oldY)/dt;u.moving=Math.hypot(u.vx,u.vy)>3;if(u.moving){u.angle=Math.atan2(u.vy,u.vx);u.recallIn=0;}
    if(u.moving&&u.splashIn<=0&&inCurrent(u)){u.splashIn=.22;this.effect('splash',u.x,u.y,15,'#a1e6ef',.38);}
  }
  moveToward(u,goal,dt){
    if(!goal||!Number.isFinite(goal.x)||!Number.isFinite(goal.y))return;
    let target=goal;
    if(!this.clearLine(u,goal,u.r)){
      if(!u.navPath||!u.navGoal||dist(u.navGoal,goal)>95||u.navTime<this.time){u.navPath=this.findPath(u,goal,u.r);u.navGoal={x:goal.x,y:goal.y};u.navTime=this.time+2.5;}
      while(u.navPath?.length&&dist(u,u.navPath[0])<24)u.navPath.shift();if(u.navPath?.length)target=u.navPath[0];
    }else{u.navPath=null;u.navGoal=null;}
    if(u.bot){
      const combatTarget=u.brain?.action!=='retreat'&&this.units.find(v=>v.id===u.brain?.targetId&&v.alive);
      const danger=this.towerThreatOnPath(u,target,combatTarget||null,false);
      if(danger){
        // A terrain detour can cross a tower even when the requested straight route is safe.
        u.navPath=null;u.navGoal=null;u.navTime=0;u.aiState='waiting for wave';
        if(dist(u,danger)<danger.range+u.r+70)this.moveDirect(u,u.x-danger.x|| (u.team?1:-1),u.y-danger.y,dt);
        return;
      }
    }
    if(dist(u,target)<5)return;
    let dx=target.x-u.x,dy=target.y-u.y;
    // Small local repulsion preserves the readable five-unit formation.
    let sx=0,sy=0;for(const other of this.nearby(u.x,u.y,50)){if(other===u||structure(other)||!other.alive||other.noCollision)continue;const d=dist(u,other),min=u.r+other.r+3;if(d>0&&d<min){sx+=(u.x-other.x)/d*(min-d)*2;sy+=(u.y-other.y)/d*(min-d)*2;}}
    const len=Math.hypot(dx,dy)||1;dx=dx/len*100+sx;dy=dy/len*100+sy;this.moveDirect(u,dx,dy,dt);
  }
  findPath(from,to,r=17){
    const size=64,cols=Math.ceil(WORLD.width/size),rows=Math.ceil(WORLD.height/size),key=(x,y)=>y*cols+x;
    const start={x:clamp(Math.floor(from.x/size),0,cols-1),y:clamp(Math.floor(from.y/size),0,rows-1)},goal={x:clamp(Math.floor(to.x/size),0,cols-1),y:clamp(Math.floor(to.y/size),0,rows-1)};
    let blockedCells=this.navCache.get(r);
    if(!blockedCells){blockedCells=new Uint8Array(cols*rows);for(let y=0;y<rows;y++)for(let x=0;x<cols;x++)blockedCells[key(x,y)]=WORLD.obstacles.some(o=>Math.hypot(o.x-(x+.5)*size,o.y-(y+.5)*size)<o.r+r+8)?1:0;this.navCache.set(r,blockedCells);}
    const blocked=(x,y)=>x<0||y<0||x>=cols||y>=rows||blockedCells[key(x,y)]===1;
    if(blocked(goal.x,goal.y)){
      let found=false;for(let radius=1;radius<5&&!found;radius++)for(let y=-radius;y<=radius&&!found;y++)for(let x=-radius;x<=radius;x++)if(!blocked(goal.x+x,goal.y+y)){goal.x+=x;goal.y+=y;found=true;break;}
    }
    const startKey=key(start.x,start.y),goalKey=key(goal.x,goal.y),open=[{...start,g:0,f:0}],cost=new Map([[startKey,0]]),came=new Map(),closed=new Set();
    let endKey=startKey,steps=0;
    while(open.length&&steps++<2000){
      let best=0;for(let i=1;i<open.length;i++)if(open[i].f<open[best].f)best=i;
      const current=open.splice(best,1)[0],k=key(current.x,current.y);if(closed.has(k))continue;closed.add(k);endKey=k;if(k===goalKey)break;
      for(const [dx,dy] of [[1,0],[-1,0],[0,1],[0,-1],[1,1],[1,-1],[-1,1],[-1,-1]]){
        const x=current.x+dx,y=current.y+dy;if(blocked(x,y)||(dx&&dy&&(blocked(current.x+dx,current.y)||blocked(current.x,current.y+dy))))continue;
        const nk=key(x,y),g=current.g+(dx&&dy?1.414:1);if(g>=(cost.get(nk)??Infinity))continue;
        cost.set(nk,g);came.set(nk,k);open.push({x,y,g,f:g+Math.hypot(x-goal.x,y-goal.y)});
      }
    }
    if(endKey!==goalKey)return [this.safePoint(to,r)];
    const path=[];while(endKey!==startKey){const x=endKey%cols,y=Math.floor(endKey/cols);path.push({x:(x+.5)*size,y:(y+.5)*size});endKey=came.get(endKey);if(endKey===undefined)break;}
    path.reverse();path.push(this.safePoint(to,r));
    // A* supplies routing; prune the staircase into collision-safe straight segments.
    const smooth=[];let current=from,i=0;while(i<path.length){let far=i;for(let j=i;j<path.length;j++)if(this.clearLine(current,path[j],r))far=j;else break;smooth.push(path[far]);current=path[far];i=far+1;}
    return smooth;
  }
  planTeams(){
    for(let team=0;team<2;team++){
      const heroes=this.units.filter(u=>u.kind==='hero'&&u.team===team&&u.alive),enemyHeroes=this.units.filter(u=>u.kind==='hero'&&u.team===1-team&&u.alive&&this.canSee(team,u));
      const structures=this.units.filter(u=>u.alive&&structure(u)&&u.team===team);
      let danger=null,best=0;
      for(const s of structures){const foes=this.nearby(s.x,s.y,430).filter(u=>u.alive&&u.team===1-team&&!structure(u)&&dist(u,s)<430&&this.canSee(team,u));const score=foes.reduce((n,u)=>n+(u.kind==='hero'?3:u.siege?4:.5),0)*(s.kind==='core'?2:1)+(foes.length?1-s.hp/s.maxHp:0);if(score>best){best=score;danger=s;}}
      const cfg=DIFFICULTIES[this.difficulty],old=this.teamPlans[team];
      const core=structures.find(s=>s.kind==='core');
      const coreThreat=core&&this.nearby(core.x,core.y,400).some(u=>u.alive&&u.team===1-team&&!structure(u)&&dist(core,u)<370&&this.canSee(team,u));
      if(coreThreat){this.teamPlans[team]={type:'defend',lane:1,x:core.x,y:core.y,until:this.time+5};continue;}
      const order=this.teamOrder(team);
      if(order?.until>this.time){this.teamPlans[team]={...order};continue;}
      if(danger&&best>=3){this.teamPlans[team]={type:'defend',lane:danger.lane??1,x:danger.x,y:danger.y,until:this.time+5};continue;}
      if(this.time>60&&cfg.coordination>.5&&(!old||old.type==='beast'||this.time%75<40)){
        const fight=chooseRiverFight(this,team,heroes,enemyHeroes);
        if(fight){this.teamPlans[team]=fight;continue;}
      }
      if(this.time>65){
        const scores=[0,1,2].map(lane=>{
          const tower=this.nextStructure(team,lane),allies=this.units.filter(u=>u.alive&&u.team===team&&u.lane===lane&&!structure(u)&&u.kind!=='hero'),foes=enemyHeroes.filter(h=>h.lane===lane);
          return {lane,score:(tower?.kind==='core'?8:tower?.tier?4:0)+allies.length*.3-(foes.length*1.3)+(tower?1-tower.hp/tower.maxHp:0)*2};
        }).sort((a,b)=>b.score-a.score);
        const lane=old?.type==='push'&&old.until>this.time?old.lane:scores[0].lane;
        const forward=this.nextStructure(team,lane),focus=enemyHeroes.filter(h=>dist(h,forward||WORLD.bases[1-team])<550).sort((a,b)=>a.hp/a.maxHp-b.hp/b.maxHp)[0];
        this.teamPlans[team]={type:'push',lane,focusId:focus?.id,until:old?.type==='push'&&old.until>this.time?old.until:this.time+18};
      }else this.teamPlans[team]={type:'lanes',lane:1,until:65};
    }
    for(const team of [0,1])assignTeamJobs(this,team,this.teamPlans[team]);
  }
  nextStructure(team,lane){return this.units.find(u=>u.alive&&u.kind==='tower'&&u.team!==team&&u.lane===lane&&u.tier===0)||this.units.find(u=>u.alive&&u.kind==='tower'&&u.team!==team&&u.lane===lane&&u.tier===1)||this.units.find(u=>u.alive&&u.kind==='core'&&u.team!==team);}
  botConfig(hero){return hero.team===0&&this.difficulty==='easy'?DIFFICULTIES.normal:DIFFICULTIES[this.difficulty];}
  canDiveTower(h,tower,target){
    if(!target?.alive||target.team===h.team||target.team===-1||this.isProtected(target))return false;
    const cfg=this.botConfig(h),health=h.hp/h.maxHp;
    const local=this.units.filter(u=>u.alive&&!structure(u)&&dist(u,tower)<tower.range+140);
    const defenders=local.filter(u=>u.kind==='hero'&&u.team===tower.team&&this.canSee(h.team,u));
    const friends=local.filter(u=>u.kind==='hero'&&u.team===h.team);
    const shields=h.shield||0,guard=h.status.guard?.factor||1;
    const towerDamage=tower.damage*1.35*1.75*guard;
    const exitTime=Math.max(0,tower.range+60-dist(h,tower))/Math.max(1,this.speed(h));
    const defenderDamage=defenders.reduce((sum,u)=>sum+u.damage/Math.max(.3,u.attackRate),0);
    const exposure=towerDamage*(2+Math.ceil(exitTime/tower.attackRate))+defenderDamage*1.5;
    const survives=h.hp+shields-exposure>h.maxHp*.35;
    if(structure(target)&&target.hp<=h.damage*2.2&&health>.55&&survives)return true;
    if(target.kind==='hero'){
      // A wave does not excuse attacking a hero: retaliation redirects the tower onto the attacker.
      const close=dist(h,target)<=h.range+target.r+this.speed(h)*1.1;
      const finishable=target.hp<=h.damage*2.1&&target.hp/target.maxHp<.22;
      const backing=friends.some(u=>u.id!==h.id&&u.hp/u.maxHp>.55)||defenders.length===1;
      return cfg.coordination>.9&&health>.72&&close&&finishable&&backing&&friends.length>=defenders.length&&survives;
    }
    const aggro=tower.aggroId===h.id&&tower.aggroUntil>this.time||tower.targetId===h.id;
    if(aggro||health<Math.max(.48,cfg.retreat+.12)||defenders.length>friends.length+1)return false;
    // Escort real, healthy frontliners already inside range; nearby units outside range cannot tank.
    const frontline=local.filter(u=>u.team===h.team&&u.id!==h.id&&u.kind!=='hero'&&dist(u,tower)<=tower.range+u.r&&u.hp>tower.damage*1.25);
    const tank=local.find(u=>u.id===tower.targetId&&u.team===h.team&&u.id!==h.id&&u.hp+(u.shield||0)>tower.damage*3);
    return frontline.reduce((sum,u)=>sum+u.hp,0)>tower.damage*3||!!tank;
  }
  towerThreatOnPath(h,goal,target=null,stopAtReach=true){
    if(!goal||!Number.isFinite(goal.x)||!Number.isFinite(goal.y))return null;
    const d=dist(h,goal),reach=stopAtReach&&target?h.range+target.r+h.r*.3:0;
    const travel=Math.max(0,d-reach),end={x:h.x+(goal.x-h.x)/(d||1)*travel,y:h.y+(goal.y-h.y)/(d||1)*travel};
    const threats=this.units.filter(u=>u.alive&&structure(u)&&u.team===1-h.team&&segmentDistance(u.x,u.y,h,end)<u.range+h.r+30);
    threats.sort((a,b)=>dist(h,a)-dist(h,b));
    return threats.find(tower=>{
      // Moving out of danger is always allowed; avoid blocking a retreat with its own safety check.
      const now=dist(h,tower),after=dist(end,tower);
      if(now<tower.range+h.r+30&&after>now+.01&&(end.x-h.x)*(h.x-tower.x)+(end.y-h.y)*(h.y-tower.y)>0)return false;
      return !this.canDiveTower(h,tower,target);
    })||null;
  }
  waitOutsideTower(h,tower,dt){
    const dx=h.x-tower.x,dy=h.y-tower.y,d=Math.hypot(dx,dy)||1;
    const away=d>1?{x:dx/d,y:dy/d}:{x:h.team?1:-1,y:0};
    const goal={x:tower.x+away.x*(tower.range+h.r+85),y:tower.y+away.y*(tower.range+h.r+85)};
    h.targetId=null;h.aiState=dist(h,tower)<tower.range+h.r?'leaving tower fire':'waiting for wave';
    if(dist(h,goal)>10)this.moveToward(h,goal,dt);
  }
  tickBot(h,dt){
    h.shopIn-=dt;if(h.shopIn<=0){h.shopIn=2;this.botShop(h);}
    const cfg=this.botConfig(h);h.thinkIn-=dt;
    if(h.thinkIn<=0){h.thinkIn=cfg.think;this.thinkBot(h,cfg);}
    const brain=h.brain||{};
    if(brain.action==='retreat'){
      const well=WORLD.bases[h.team].well;
      if(dist(h,well)>95){
        const foes=this.nearby(h.x,h.y,420).filter(u=>u.team===1-h.team&&u.alive&&this.canSee(h.team,u));
        if(!foes.length&&this.time-h.lastDamageAt>3.5&&dist(h,well)>450){this.recall(h);return;}
        this.moveToward(h,well,dt);
      }
      this.botCast(h,cfg,null,true);return;
    }
    const target=this.units.find(u=>u.id===brain.targetId&&u.alive&&this.canSee(h.team,u));
    if(h.channel&&expansionBotMovement(this,h,target,cfg,dt))return;
    if(cfg.dodge&&sidestepWarning(this,h,dt))return;
    if(!target&&brain.targetId){const seen=this.lastSeen[h.team][brain.targetId];if(seen&&this.time-seen.time<4)brain.goal={x:seen.x,y:seen.y};brain.targetId=null;}
    if(target){
      const dangerous=this.towerThreatOnPath(h,target,target);
      if(dangerous){this.waitOutsideTower(h,dangerous,dt);this.botCast(h,cfg,null,true);return;}
      h.targetId=target.id;
      if(brain.action==='flank'&&brain.goal&&dist(h,brain.goal)>45&&dist(h,target)>150){this.moveToward(h,brain.goal,dt);return;}
      this.botCast(h,cfg,target,false);
      if(!target.alive)return;
      if(expansionBotMovement(this,h,target,cfg,dt))return;
      const d=dist(h,target),reach=h.range+target.r;
      if(brain.action==='swarm'&&brain.goal){
        if(d<=reach+h.r*.35)this.basicAttack(h,target);
        this.moveToward(h,brain.goal,dt);return;
      }
      if(d<=reach+h.r*.35){
        if(brain.action==='farm'&&target.hp>this.lastHitDamage(h,target)&&this.units.some(u=>u.alive&&u.team===h.team&&u.id!==h.id&&u.targetId===target.id&&dist(u,target)<u.range+target.r+30))return;
        this.basicAttack(h,target);
        if(h.range>150&&d<115&&target.kind==='hero'&&cfg.coordination>.65)this.moveToward(h,{x:h.x+(h.x-target.x)*1.1,y:h.y+(h.y-target.y)*1.1},dt);
      }else if(brain.action==='support'&&brain.goal)this.moveToward(h,brain.goal,dt);
      else this.moveToward(h,target,dt);
    }else if(brain.goal){
      this.botCast(h,cfg,null,false);
      h.targetId=null;const dangerous=this.towerThreatOnPath(h,brain.goal);
      if(dangerous){this.waitOutsideTower(h,dangerous,dt);return;}
      this.moveToward(h,brain.goal,dt);
    }
  }
  botShop(hero){
    if(!hero?.bot||!hero.alive)return false;
    const next=nextBuildItem(hero);
    return next&&purchaseState(hero,next.id).ok?this.buyItem(hero,next.id):false;
  }
  thinkBot(h,cfg){
    for(const tier of this.availableTalents(h))this.chooseTalent(h,tier.level,chooseBotTalent(h,tier).id);
    const health=h.hp/h.maxHp;
    if(health<cfg.retreat||(h.brain?.action==='retreat'&&(health<.88||h.mana/h.maxMana<.65))){h.brain={action:'retreat'};h.aiState='retreating';return;}
    if(h.mana<15&&health<.7){h.brain={action:'retreat'};h.aiState='recovering';return;}
    const plan=this.teamPlans[h.team],job=this.assignments[h.team][h.id],foes=this.nearby(h.x,h.y,380).filter(u=>u.alive&&u.team===1-h.team&&!structure(u)&&dist(u,h)<380&&this.canSee(h.team,u)),allies=this.nearby(h.x,h.y,430).filter(u=>u.alive&&u.team===h.team&&dist(u,h)<430);
    const enemyPower=foes.reduce((n,u)=>n+strength(this,u),0),allyPower=allies.reduce((n,u)=>n+strength(this,u),0);
    if(cfg.coordination>.6&&enemyPower>allyPower*1.65&&health<.72){h.brain={action:'retreat'};h.aiState='outnumbered';return;}
    if(plan.type!=='defend'&&job?.type!=='hold'){
      if(plan.type==='beast'&&cfg.coordination>.5&&riverJob(this,h,plan,cfg))return;
      if(answerSwarm(this,h,foes,cfg))return;
    }
    const lastHit=foes.filter(u=>['footman','archer'].includes(u.kind)&&dist(h,u)<=h.range+u.r+115&&u.hp<=this.lastHitDamage(h,u)*1.8&&!this.towerThreatOnPath(h,u,u)).sort((a,b)=>a.hp-b.hp)[0];
    if(lastHit&&health>.45&&h.attackTimer<.35){h.brain={action:'farm',targetId:lastHit.id};h.aiState='securing last hit';return;}
    if(plan.type==='defend'||job?.type==='hold'){
      const assignment=job?.type==='hold'?job:plan;
      h.lane=assignment.lane;const pos={x:assignment.x??lanePoint(assignment.lane,h.team?.75:.25).x,y:assignment.y??lanePoint(assignment.lane,h.team?.75:.25).y};
      const defense=this.nearby(pos.x,pos.y,500).filter(u=>u.alive&&u.team===1-h.team&&!structure(u)&&dist(u,pos)<500&&this.canSee(h.team,u)).sort((a,b)=>dist(h,a)-dist(h,b))[0];
      h.brain={action:'defend',targetId:defense?.id,goal:pos};h.aiState=(job?.type==='hold'?'holding ':'defending ')+WORLD.lanes[h.lane].name.toLowerCase();return;
    }
    const vulnerable=allies.filter(u=>u.kind==='hero'&&u.id!==h.id).sort((a,b)=>a.hp/a.maxHp-b.hp/b.maxHp)[0];
    const specialty=HEROES[h.heroId].specialty?.id;
    if((h.heroId==='bulwark'||specialty==='tank')&&vulnerable&&vulnerable.hp/vulnerable.maxHp<.7){
      const aggressor=foes.filter(u=>u.kind==='hero'&&dist(u,vulnerable)<220).sort((a,b)=>dist(a,vulnerable)-dist(b,vulnerable))[0];
      if(aggressor){h.brain={action:'peel',targetId:aggressor.id};h.aiState='protecting '+HEROES[vulnerable.heroId].name;return;}
    }
    if((h.heroId==='angel'||h.heroId==='seraph'||specialty==='support')&&cfg.coordination>.6&&vulnerable&&foes.length){
      const target=foes.filter(u=>u.kind==='hero').sort((a,b)=>dist(a,vulnerable)-dist(b,vulnerable))[0]||foes[0];
      const angle=Math.atan2(vulnerable.y-target.y,vulnerable.x-target.x),gap=h.heroId==='angel'||specialty==='support'?115:55;
      h.brain={action:'support',targetId:target.id,goal:this.safePoint({x:vulnerable.x+Math.cos(angle)*gap,y:vulnerable.y+Math.sin(angle)*gap},h.r)};
      h.aiState='supporting '+HEROES[vulnerable.heroId].name;return;
    }
    const threat=foes.filter(u=>u.kind==='hero').sort((a,b)=>this.targetScore(h,a)-this.targetScore(h,b))[0];
    if(threat&&dist(h,threat)<285&&(!plan||plan.type!=='beast'||dist(h,threat)<190)){
      const canFlank=h.heroId==='ember'&&cfg.coordination>.6&&threat.hp/threat.maxHp>.4&&!threat.status.stun&&dist(h,threat)>160;
      const angle=Math.atan2(h.y-threat.y,h.x-threat.x)+(h.id%2?1:-1)*.8;
      h.brain={action:canFlank?'flank':'fight',targetId:threat.id,...(canFlank?{goal:this.safePoint({x:threat.x+Math.cos(angle)*140,y:threat.y+Math.sin(angle)*140},h.r)}:{})};h.aiState=canFlank?'flanking':'fighting';return;
    }
    if(plan.type==='beast'&&riverJob(this,h,plan,cfg))return;
    const teammates=this.units.filter(u=>u.kind==='hero'&&u.team===h.team&&u.id!==h.id),behind=teammates.length&&h.level+1.5<teammates.reduce((n,u)=>n+u.level,0)/teammates.length;
    const directed=this.teamOrder(h.team)?.until>this.time;
    const shouldJungle=!directed&&((h.role==='jungler'&&(this.time<150||plan.type==='lanes'||(h.level<12&&this.time%100<45)))||(!foes.some(u=>u.kind==='hero')&&health>.6&&plan.type!=='defend'&&(behind||h.level<8&&this.time%90<25)));
    if(shouldJungle){
      const site=scoutJungle(this,h.team).sort((a,b)=>dist(h,a)-dist(h,b))[0];
      if(site){const target=site.targets.sort((a,b)=>dist(h,a)-dist(h,b))[0];h.brain={action:'jungle',targetId:target?.id??null,goal:{x:site.x,y:site.y}};h.aiState=target?'clearing jungle':'scouting jungle';return;}
    }
    if(plan.type==='push'&&cfg.coordination>.5)h.lane=plan.lane;
    const laneUnits=this.units.filter(u=>u.alive&&u.team===1-h.team&&u.lane===h.lane&&!structure(u)&&u.team>=0&&this.canSee(h.team,u));
    laneUnits.sort((a,b)=>dist(h,a)-dist(h,b));
    const target=laneUnits.find(u=>dist(h,u)<500)||this.nextStructure(h.team,h.lane);
    const friendlyWave=this.units.filter(u=>u.alive&&u.team===h.team&&u.lane===h.lane&&(u.kind==='footman'||u.kind==='archer'||u.siege));
    const forward=friendlyWave.sort((a,b)=>h.team?a.x-b.x:b.x-a.x)[0];
    if(target&&structure(target)){
      const tank=forward&&dist(forward,target)<target.range+80;
      const close=dist(h,target)<target.range+150;
      if(!tank&&close){
        const away=Math.atan2(h.y-target.y,h.x-target.x);h.brain={action:'wait',goal:{x:target.x+Math.cos(away)*(target.range+100),y:target.y+Math.sin(away)*(target.range+100)}};h.aiState='escorting wave';return;
      }
    }
    // Travel via the lane until near battle; do not cut through every forest on the way out.
    let goal=target||WORLD.bases[1-h.team];
    if(dist(h,goal)>520){
      const path=this.lanePath(h.lane,h.team,h);goal=path[0]||goal;
      h.brain={action:'push',goal};
    }else h.brain={action:'push',targetId:target?.id,goal:{x:goal.x,y:goal.y}};
    h.aiState='pushing '+WORLD.lanes[h.lane].name.toLowerCase();
  }
  botCast(h,cfg,target,retreat){
    // Thinking cadence, spell range checks and mana reserves differ by difficulty; stats do not.
    if(h.nextCastAt>this.time)return;h.nextCastAt=this.time+cfg.think*.8;
    const friends=this.nearby(h.x,h.y,330).filter(u=>u.alive&&u.team===h.team&&!structure(u)&&dist(h,u)<330);
    const hurt=friends.sort((a,b)=>a.hp/a.maxHp-b.hp/b.maxHp)[0],foes=this.nearby(h.x,h.y,320).filter(u=>u.alive&&u.team!==h.team&&!structure(u)&&dist(h,u)<320&&this.canSee(h.team,u));
    const order=h.heroId==='bulwark'&&h.brain?.action==='peel'?[0,3,1,2]:h.heroId==='angel'&&hurt?.hp/hurt?.maxHp<.6?[2,0,1,3]:h.heroId==='ember'&&target?.hp/target?.maxHp<.4?[2,3,0,1]:[0,1,2,3];
    const swarmSkill=h.brain?.action==='swarm'?({arc:0,dragon:1,ranger:2,bulwark:3,seraph:3,prism:2,grubnak:2,knell:3,mirelle:1})[h.heroId]:null;
    if(swarmSkill!=null)order.unshift(order.splice(order.indexOf(swarmSkill),1)[0]);
    for(const slot of order){
      const a=this.getAbility(h,slot);if(h.level<a.unlock||h.cooldowns[slot]>0||h.mana<a.mana)continue;
      let aim=target?{x:target.x+(target.vx||0)*.35*cfg.lead,y:target.y+(target.vy||0)*.35*cfg.lead}:{x:h.x,y:h.y};
      let should=false;
      if(h.horde){
        const customAim=hordeBotAim(this,h,a,target,retreat);should=!!customAim;
        if(customAim)aim={x:customAim.x,y:customAim.y};
      }else if(FRONTIER_HEROES[h.heroId]){
        const customAim=frontierBotAim(this,h,a,aim,target,retreat);should=!!customAim;
        if(customAim)aim={x:customAim.x,y:customAim.y};
      }else if(isExpansionHero(h)){
        const customAim=expansionBotAim(this,h,a,target,retreat,cfg);should=!!customAim;if(customAim)aim={...customAim};
      }else if(['bulwark','ember','seraph'].includes(h.heroId)){
        const customAim=botSkillAim(this,h,a,target,retreat,cfg);should=!!customAim;if(customAim)aim={...customAim};
      }else switch(a.id){
        case 'healing-tree':case 'rose-light':should=!!hurt&&hurt.hp/hurt.maxHp<.82||a.id==='rose-light'&&foes.length>=2;aim=hurt&&hurt.hp/hurt.maxHp<.85?{x:hurt.x,y:hurt.y}:aim;break;
        case 'forcefield':case 'sanctuary':should=foes.length>0&&friends.some(u=>u.kind==='hero'&&u.hp/u.maxHp<.78);aim=hurt?{x:hurt.x,y:hurt.y}:aim;break;
        case 'inspire':should=!!target&&friends.length>=2&&dist(h,target)<320;aim=hurt?{x:hurt.x,y:hurt.y}:aim;break;
        case 'dragon-shield':should=foes.length>0&&h.hp/h.maxHp<.8;break;
        case 'flame-ring':should=foes.some(u=>dist(h,u)<a.radius+u.r);break;
        case 'spirit-warriors':case 'treants':case 'bear':case 'wolves':should=!!target&&dist(h,target)<360&&!retreat;break;
        case 'rift-step':case 'sky-cleave':should=!!target&&!retreat&&dist(h,target)>115&&dist(h,target)<a.range+70&&h.hp/h.maxHp>.5;break;
        default:should=!!target&&dist(h,target)<a.range+target.r&&!retreat;
      }
      if(slot===swarmSkill&&a.type==='ground'&&dist(h,h.brain.center)<a.range){
        aim={...h.brain.center};should=true;
      }
      if(!should)continue;
      if(h.heroId==='bulwark'&&target?.status.stun&&[0,2,3].includes(slot)&&target.status.stun.remaining>.3)continue;
      if(a.type==='line'||a.type==='cone'||a.type==='ground'&&!['warlord-command','healing-tree','rose-light','forcefield','sanctuary','inspire','marsh-remedy'].includes(a.id)){
        aim.x+=(this.random()-.5)*cfg.aimError;aim.y+=(this.random()-.5)*cfg.aimError;
      }
      if(a.mobility||a.id==='rift-step'||a.id==='sky-cleave'){
        const d=dist(h,aim),end={x:h.x+(aim.x-h.x)/(d||1)*Math.min(d,a.range),y:h.y+(aim.y-h.y)/(d||1)*Math.min(d,a.range)};
        if(this.towerThreatOnPath(h,end,target,false))continue;
      }
      if(this.cast(h,slot,aim))break;
    }
  }
}

