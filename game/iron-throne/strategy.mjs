import { economicNeeds } from './trade-economy.mjs';
import { advancePactPolitics } from './pact-politics.mjs';
import { castProfile } from './cast.mjs';
import { premiumExpansionScore, premiumObjectives } from './ambition-ai.mjs';
import { chooseRoyalDecree, openingActive, openingEnabled } from './opening.mjs';
import { prepareNavalEconomy, directNavalForces, navalInvasionReady } from './naval-ai.mjs';
import { initializeCommanders } from './command-state.mjs';
import { difficulty, settlementAmbition, validateDifficulty } from './difficulty.mjs';
import { recruitAIGeneral, prepareGenerals, prepareAIGeneralObjectives } from './generals.mjs';
import { vassalOrder, vassalArmyOrder } from './vassals.mjs';
import { worstWarPosition } from './war-desperation.mjs';
import { personalWillingness } from './emotions.mjs';
import { marriageSupport } from './marriage.mjs';
import { planningView, scoutOrder, requestAlliedIntelligence, refreshHouseKnowledge } from './ai-knowledge.mjs';
import { operationArmyOrder, prepareOperationAI, updateOperations } from './operations.mjs';
import { memberOperation, operationMember } from './cooperation-state.mjs';
import { rankObjectives, strategicLocation } from './strategic-geography.mjs';
import { runStrategicDiplomacy, proposeCooperation } from './strategic-diplomacy.mjs';
import { isAiHouse } from './house-control.mjs';
import { activePlan, assaultAssessment, createPlan, dangerousTiles, militaryPlan, plannedArmyOrder, preparePlans, proposeInvasion, recordPlanAction, transitionPlan } from './plans.mjs';
import { runAISpies } from './espionage.mjs';
import { BUILDINGS, QUALITY, REGIONS, RESOURCES, RESOURCE_VALUES, UNITS } from './data.mjs';
import { buildingLevel, cityOrderBonus, constructionSpec, fortMaximum, tileProduction } from './economy.mjs';
import { chooseFormation, familyCount } from './warfare.mjs';
import { PLAYER, alive, armiesOf, atWar, build, buildCheck, canAfford, canEnter, declareWar, distance, economyProjection, findPath, kingdom, log, makePeace, mergeArmies, neighbors, orderArmy, passable, recruit, recruitCheck, recruitmentCost, relation, settlements, sizeOf, strength, treaty } from './core.mjs';

export const STRATEGY_GOALS = {
  ECONOMY: 'Developing the economy', RECOVER: 'Securing supplies', DEFEND: 'Defending the realm',
  GUARD_FRONTIER: 'Guarding the frontier', ATTACK: 'Conducting a campaign', MUSTER: 'Gathering an army',
  SUPPORT_ALLY: 'Supporting an ally', HONOR_PLEDGE: 'Honoring an agreement', EXPAND: 'Expanding the realm',
  ELIMINATED: 'House defeated'
};
const HISTORY_LIMIT = 6, ACTION_LIMIT = 32;
const troopCount = forces => forces.reduce((n, a) => n + sizeOf(a), 0);
const forcePower = forces => forces.reduce((n, a) => n + strength(a) * (a.confidence ?? 1), 0);
const nearby = (s, forces, tile, radius) => forces.filter(a => distance(s.tiles[a.tile], tile) <= radius);
const stableScore = (a, b) => b.score - a.score || a.tile.id.localeCompare(b.tile.id) || a.type.localeCompare(b.type);

export function initializeStrategy(s) { validateDifficulty(s);initializeCommanders(s); s.strategy ??= { lastTurn: 0, history: [] }; s.strategy.acted??={}; }
function reportFor(s, owner) {
  const round = s.strategy?.history.at(-1);
  return round?.turn === s.turn ? round.houses.find(h => h.owner === owner) : null;
}
export function recordStrategyAction(s, owner, action) {
  recordPlanAction(s,owner,action);
  const report = reportFor(s, owner);
  if (!report) return;
  if (report.actions.length < ACTION_LIMIT) report.actions.push(action);
  else report.omitted++;
}

function assess(s, k) {
  const view = planningView(s, k.id);
  const desperation = worstWarPosition(s, k.id, view);
  s = view;
  const tiles = Object.values(s.tiles).filter(t => t.owner === k.id && passable(t));
  const towns = settlements(s, k.id), forces = armiesOf(s, k.id);
  const enemies = s.armies.filter(a => atWar(s, k.id, a.owner));
  const enemyTowns = settlements(s).filter(t => atWar(s, k.id, t.owner));
  const threats = towns.map(tile => ({ tile, enemy: forcePower(nearby(s, enemies, tile, 5)), own: forcePower(nearby(s, forces, tile, 3)) }))
    .filter(t => t.enemy > Math.max(8, t.own * .75)).sort((a, b) => (b.enemy - b.own) - (a.enemy - a.own) || a.tile.id.localeCompare(b.tile.id));
  const wary = (s.intelligence?.reports||[]).filter(r=>r.owner===k.id&&r.detail>=2&&r.snapshot.target===k.id&&(r.operationId||['invasion','jointWar','infrastructure'].includes(r.snapshot.type))&&(!r.snapshot.status||['Preparing','Committed','Executing'].includes(r.snapshot.status))&&s.turn-r.turn<=6).at(-1)?.house || Object.entries(k.relations).filter(([id, r]) => alive(s, id) && r.wariness >= 30 && r.trust < 35)
    .sort((a, b) => b[1].wariness - a[1].wariness)[0]?.[0];
  const pledges = s.pledges.filter(p => p.debtor === k.id && p.status === 'pending' && !p.breached && !p.operationId &&
    (['DEFEND', 'POSITION', 'WITHDRAW', 'JOINT_WAR', 'BUILD_DEFENSES'].includes(p.intent.type)||p.formalProposalId&&['PLEDGE_ATTACK','PLEDGE_DEFEND','PLEDGE_BUILD','PLEDGE_WITHDRAW'].includes(p.intent.type))).sort((a, b) => a.deadline - b.deadline);
  const { income } = economyProjection(s, k.id);
  const needs=economicNeeds(s,k.id);
  const reserves=Object.fromEntries(needs.map(n=>[n.resource,n.reserve+n.obligations]));
  const crisis=needs.some(n=>['food','gold'].includes(n.resource)&&n.state==='Critical');
  return { view:s, desperation, tiles, towns, home: towns.find(t => t.capital === k.id) || towns[0], forces, enemies, enemyTowns, threats, wary, pledges, income, reserves, needs, crisis, war: enemyTowns.length > 0 };
}

function chooseGoal(c) {
  if(c.desperation?.score>=55)return ['DEFEND','Military losses make preserving the remaining realm our first duty.'];
  if (c.threats.length) return ['DEFEND', 'Enemy forces threaten a settlement.'];
  if (c.pledges.length) return ['HONOR_PLEDGE', 'A ratified agreement takes priority.'];
  if (c.crisis) return ['RECOVER', 'Food and treasury reserves need rebuilding.'];
  if (c.war) return ['ATTACK', 'Gathering forces and seeking a favorable enemy target.'];
  if (c.wary) return ['GUARD_FRONTIER', 'Distrust of a neighboring House calls for stronger defenses.'];
  return ['ECONOMY', 'Developing production, trade and a sustainable army.'];
}

function protectedPeace(s, a, b) {
  return ['peace', 'non-aggression', 'alliance', 'vassalage'].some(type => treaty(s, a, b, type));
}
function considerWar(s, k, c) {
  if(c.desperation?.score>=30||s.turn<difficulty(s).warTurn||c.war||c.crisis||c.threats.length||troopCount(c.forces)<20)return;
  const world=s; s=planningView(world,k.id);
  if(s.intrigue?.plans.some(p=>p.actor===k.id&&activePlan(p)&&militaryPlan(p))||vassalOrder(s,k.id))return;
  // Establish a recruiting economy before discretionary conquest. A larger
  // aggression score must not consume the population needed for expansion.
  if(difficulty(s).coordination>=2&&c.towns.length<2&&settlementAmbition(s,k,c)>1)return;
  if(difficulty(s).coordination>=2&&c.towns.length<3&&settlementAmbition(s,k,c)>=3&&Object.values(s.tiles).some(t=>{
    if(t.fog==='unknown')return false;const error=buildCheck(s,k.id,t.id,'town');return !error||error.startsWith('Missing ');
  }))return;
  const ours = forcePower(c.forces);
  const candidates = s.kingdoms.filter(o => o.id !== k.id && alive(s, o.id) && !protectedPeace(s, k.id, o.id)).map(o => {
    const r = relation(s, k.id, o.id), theirForces = armiesOf(s, o.id);
    const allyAttacked = s.kingdoms.some(ally => ally.id !== k.id && treaty(s, k.id, ally.id, 'alliance') &&
      relation(s, k.id, ally.id).trust >= 45 && atWar(s, o.id, ally.id));
    const opportunity=k.ambition+difficulty(s).ambition>1.05&&r.opinion<30&&r.trust<40;
    const motive = opportunity || r.grievance >= 40 || r.opinion < -20 || k.aggression >= .75 && r.opinion < 10 || allyAttacked;
    if (!motive || r.dependency >= 30 || r.trust >= 45 ) return null;
    const tile = rankObjectives(s,k.id,settlements(s,o.id),c.home)[0]?.tile;
    if (!tile) return null;
    return { type: o.id, tile, score: r.grievance - r.opinion + (allyAttacked ? 35 : 0) - distance(c.home, tile) * 3 };
  }).filter(Boolean).sort(stableScore);
  for (const candidate of candidates.slice(0, 2)) {
    // Commit to preparation before sufficient troops exist; paid recruitment resolves the shortfall.
    // Probe geography without crossing a third party's closed borders. The
    // hypothetical war is read-only; real declarations use the shared rules.
    const probe = { ...s, wars: [...s.wars, [k.id, candidate.type].sort().join(':')] };
    if (!findPath(probe, c.home.id, candidate.tile.id, k.id).length) {
      if(navalInvasionReady(s,k.id,candidate.type)){declareWar(world,k.id,candidate.type);recordStrategyAction(world,k.id,{kind:'war',target:candidate.type,reason:'A prepared fleet opens an amphibious front.'});break;}
      continue;
    }
    const plan=proposeInvasion(world,k,candidate.type,candidate.tile);
    if(plan){plan.requiredForces=Math.min(300,Math.max(30,Math.ceil(troopCount(armiesOf(s,candidate.type))*difficulty(s).preparation)));plan.preparationReason=ours<forcePower(armiesOf(s,candidate.type))?'Recruit and concentrate before declaring war.':'Prepare supplies and a legal route.';}
    break;
  }
}

function canSpend(k, c, cost, essential = false) {
  return canAfford(k, cost) && Object.entries(cost).every(([r, n]) =>
    k.resources[r] - n >= (essential && r === 'gold' ? 0 : c.reserves[r]));
}

// Preferences break close decisions among viable plans. They never create
// orders, override a threatened settlement, or alter the Classic AI.
const courtPriorities = {
  envoy:      { decree: 'influence',    builds: ['envoyOffice', 'chancery', 'tradeOutpost'] },
  conqueror:  { decree: 'mobilization', builds: ['town', 'siegeWorks', 'armory'] },
  steward:    { decree: 'prosperity',   builds: ['farm', 'storehouse', 'lumber'] },
  marshal:    { decree: 'mobilization', builds: ['barracks', 'stable', 'range'] },
  builder:    { decree: 'prosperity',   builds: ['quarry', 'workshop', 'wall'] },
  warden:     { decree: 'influence',    builds: ['watchtower', 'wall', 'range'] },
  merchant:   { decree: 'prosperity',   builds: ['market', 'tradeOutpost', 'harbor'] },
  admiral:    { decree: 'mobilization', builds: ['harbor', 'lumber', 'tradeOutpost'] },
  spymaster:  { decree: 'influence',    builds: ['intelligenceOffice', 'watchtower', 'envoyOffice'] }
};
function courtPriority(s, owner) {
  if (s.cast?.mode !== 'changing') return null;
  const ruler = castProfile(owner, s.cast.byHouse[owner]);
  return ruler?.portraitIndex ? courtPriorities[ruler.role] : null;
}
export function chooseAIOpeningDecree(s, owner) {
  const k=kingdom(s,owner);
  if(!k||!openingEnabled(s,owner)||!openingActive(s,owner)||k.opening.decree)return null;
  const view=planningView(s,owner),needs=economicNeeds(view,owner),objectives=premiumObjectives(view,owner,needs),towns=settlements(view,owner);
  const contested=objectives.some(o=>o.rival&&o.distance<=10);
  const wary=Object.values(k.relations).some(r=>r.wariness>=30&&r.trust<35);
  const security=wary||view.wars.some(w=>w.split(':').includes(owner))||view.armies.some(a=>atWar(view,owner,a.owner)&&towns.some(t=>distance(view.tiles[a.tile],t)<=5));
  const tradeOpportunity=needs.some(n=>n.need>5&&Object.values(view.tiles).some(t=>t.fog!=='unknown'&&t.owner&&t.owner!==owner&&t.resource===n.resource));
  const crisis=needs.some(n=>['food','gold'].includes(n.resource)&&n.state==='Critical');
  const scores={prosperity:30+(crisis?18:0)+k.greed*12+(objectives.length?4:0),
    mobilization:k.aggression*44+k.ambition*12+(security?30:0)+(contested?12:0),
    influence:k.honor*24+(tradeOpportunity?20:0)+(wary?12:0)+(k.paranoia>.7?6:0)};
  const priority = courtPriority(s, owner);
  if (priority && !crisis && !security) scores[priority.decree] += 18;
  const decree=Object.keys(scores).sort((a,b)=>scores[b]-scores[a]||a.localeCompare(b))[0];
  return chooseRoyalDecree(s,owner,decree).ok?decree:null;
}
// A watchtower's six-hex radius has at most 127 cells, even on a large map.
export function unexploredAtTower(s, tile) {
  let count = 0;
  for (let dr = -6; dr <= 6; dr++) {
    const start = Math.max(-6, -6 - dr), end = Math.min(6, 6 - dr);
    for (let dq = start; dq <= end; dq++) {
      if (s.tiles[`${tile.q + dq},${tile.r + dr}`]?.fog === 'unknown') count++;
    }
  }
  return count;
}

function buildingCandidates(s, k, c) {
  const pending = type => c.tiles.filter(t => t.project?.type === type).length;
  const totalLevel = type => c.tiles.reduce((n, t) => n + buildingLevel(t, type), 0);
  const highestLevel = type => Math.max(0, ...c.tiles.map(t => buildingLevel(t, type)));
  const tier = s.turn < 8 ? 1 : s.turn < 20 ? 2 : 3;
  const specialty = REGIONS[k.id].troops;
  const plans=(s.intrigue?.plans||[]).filter(p=>p.actor===k.id&&activePlan(p));
  const campaign=plans.some(militaryPlan);
  const strategic=difficulty(s).coordination>=2;
  const opening=openingActive(s,k.id),objectives=c.premiumObjectives||premiumObjectives(s,k.id,c.needs);
  const grow=(strategic||opening)&&!c.crisis&&!c.threats.length&&c.towns.length+pending('town')<settlementAmbition(s,k,c);
  const fortifications = c.enemyTowns.some(t => (t.walls > 0 || (t.fortIntegrity ?? fortMaximum(t)) > 0) && c.enemies.some(e=>e.tile===t.id)) || plans.some(p=>p.requiredSiege>0);
  const need = (resource, stock, flow) => {
    const n=c.needs.find(n=>n.resource===resource);
    return n.state==='Critical'?140:n.state==='Needed'?100: n.state==='Useful'?65:n.production<flow?35:0;
  };
  const weights = {
    farm: need('food', 70, 5), lumber: need('wood', 60, 6), quarry: need('stone', 50, 5), mine: need('iron', 35, 4),
    ranch: specialty === 'cavalry' ? need('horses', 20, 3) : 0,
    workshop: !totalLevel('workshop') ? 98 : need('tools', 22, 3),
    armory: !totalLevel('armory') ? 60 : need('arms', 16, 3),
    market: need('gold', strategic?150:80, strategic?12:6) || (k.greed > .7 ? 35 : 15),
    tradeOutpost: totalLevel('tradeOutpost') < (s.turn > 16 ? 3 : 1) ? 35 + k.greed * 15 : 0,
    harbor: !totalLevel('harbor') ? 35 + k.greed * 15 : 0,
    barracks: highestLevel('barracks') < tier ? (c.war ? 90 : 50) : 0,
    range: specialty === 'archer' && highestLevel('range') < tier ? (c.war ? 95 : 65) : 0,
    stable: specialty === 'cavalry' && highestLevel('stable') < tier ? (c.war ? 95 : 65) : !totalLevel('stable') && s.turn>=6 ? 68 : 0,
    siegeWorks: (c.war || campaign) && fortifications && highestLevel('siegeWorks') < (c.enemyTowns.some(t => t.walls >= 120) ? 3 : 1) ? 140 : 0,
    intelligenceOffice: s.turn>=6 && (!strategic||c.towns.length>=2&&k.resources.gold>=140) && highestLevel('intelligenceOffice')< (s.turn>=24?3:s.turn>=14?2:1) ? (c.war || c.wary ? 100 : 45) : 0,
    wall: c.threats.length ? 220 : c.wary ? (strategic?85:220) : c.war ? 75 : 0,
    watchtower: (c.war || c.wary) && totalLevel('watchtower') < c.towns.length*2 ? 82 : 0,
    envoyOffice: s.turn >= 4 && !totalLevel('envoyOffice') ? 28 + k.honor * 10 : 0,
    chancery: s.turn >= 16 && !totalLevel('chancery') ? 22 : 0,
    city: s.turn >= 12 && !c.crisis && !c.threats.length ? 54 : 0,
    storehouse: RESOURCES.some(r => r !== 'gold' && k.resources[r] > 540) && totalLevel('storehouse') < c.towns.length ? 28 : 0,
    town: !c.crisis && !c.threats.length && k.population >= (opening?45:strategic?50:70) && c.towns.length + pending('town') < settlementAmbition(s,k,c) ? 60 + k.ambition * 15 + (difficulty(s).expansion-1)*55 + (grow?28:0) : 0
  };
  const priority = courtPriority(s, k.id);
  if (priority && !c.crisis && !c.threats.length) {
    for (const type of priority.builds) if (weights[type] > 0) weights[type] += 16;
  }
  for(const p of plans) if(p.building && weights[p.building]>0) weights[p.building]+=35;
  const defensePledge = c.pledges.find(p => ['BUILD_DEFENSES','PLEDGE_BUILD'].includes(p.intent.type));
  const candidates = [];
  const sites = weights.town ? [...c.tiles, ...Object.values(s.tiles).filter(t => t.fog!=='unknown' && !t.owner && passable(t) && neighbors(s, t).some(n => n.owner === k.id))] : c.tiles;
  for (const [type, weight] of Object.entries(weights)) {
    if (!weight || pending(type)) continue;
    for (const tile of sites) {
      if (tile.owner !== k.id && type !== 'town') continue;
      if (type === 'wall' && (buildingLevel(tile, type) >= (c.threats.length ? 3 : 1) && tile.walls >= buildingLevel(tile, type) * 60)) continue;
      if (['barracks', 'range', 'stable'].includes(type) && buildingLevel(tile, type) >= tier) continue;
      const error = buildCheck(s, k.id, tile.id, type);
      if (error && !error.startsWith('Missing ')) continue;
      const spec = constructionSpec(tile, type, s, k.id);
      const costWeight = Object.entries(spec.cost).reduce((n, [r, v]) => n + v * RESOURCE_VALUES[r], 0);
      const quality = QUALITY[tile.quality] || 1;
      let score = weight - costWeight / 35 - distance(c.home, tile) * .2;
      if (['barracks','range','stable','siegeWorks'].includes(type) && buildingLevel(tile, type)) score += 20;
      if (['farm','lumber','quarry','mine','ranch'].includes(type)) {
        const copy = { ...tile, building: type, levels: { ...tile.levels, [type]: spec.level } };
        const r = Object.keys(BUILDINGS[type].yield)[0];
        score += (tileProduction(copy, k.id)[r] - tileProduction(tile, k.id)[r]) * .7;
        if(tile.premiumYield===r)score+=18+(objectives.find(o=>o.tile.id===tile.id)?.score||0)*.3;
      }
      if(tile.premiumYield==='gold'&&['market','tradeOutpost','harbor'].includes(type))score+=24;
      if (type === 'watchtower') score += unexploredAtTower(s, tile)*.6;
      if (type === 'town') score += neighbors(s, tile).reduce((n,t)=>n+(t.resource?(QUALITY[t.quality]||1)*Math.min(8,c.needs.find(x=>x.resource===t.resource)?.value||1):0),0)+quality+premiumExpansionScore(s,k.id,tile,objectives);
      if (type === 'wall') score += c.threats.find(t => t.tile.id === tile.id)?.enemy || (tile.id === c.home.id ? 5 : 0);
      if (nearby(s, c.enemies, tile, 2).length && !['wall','watchtower'].includes(type)) score -= 90;
      candidates.push({ type, tile, score, cost: spec.cost, level: spec.level, kind: 'build', essential: type === 'farm' && c.crisis || type === 'market' && c.income.gold < 0 });
    }
  }
  if (defensePledge) {
    const tile = s.tiles[defensePledge.intent.targetId], spec = constructionSpec(tile, 'fort', s, k.id);
    const error = buildCheck(s, k.id, tile?.id, 'fort');
    if (spec && (!error || error.startsWith('Missing '))) candidates.push({ type: 'fort', tile, score: 260, cost: spec.cost, level: spec.level, kind: 'build', essential: true });
  }
  // Fill gaps in owned settlement connections; never spend orders paving a
  // disconnected foreign corridor or endlessly upgrading existing roads.
  if (!pending('road') && c.towns.length > 1) {
    const target = c.towns.find(t => t.id !== c.home.id && !findPath(s, c.home.id, t.id, k.id, true).length);
    if (target) for (const id of findPath(s, c.home.id, target.id, k.id)) {
      const tile = s.tiles[id];
      if (tile.road || buildCheck(s, k.id, id, 'road')) continue;
      const spec = constructionSpec(tile, 'road', s, k.id);
      candidates.push({ type: 'road', tile, score: 58, cost: spec.cost, level: spec.level, kind: 'build' });
      break;
    }
  }
  return candidates.sort(stableScore);
}

function recruitmentCandidates(s, k, c, recruited) {
  if (recruited >= Math.min(8,(c.war || c.threats.length || (s.intrigue?.plans||[]).some(p=>p.actor===k.id&&activePlan(p)&&militaryPlan(p)) ? 2 : 1)+cityOrderBonus(s,k.id)) || k.population < (c.threats.length ? 28 : 42)) return [];
  const plans=(s.intrigue?.plans||[]).filter(p=>p.actor===k.id&&activePlan(p)&&militaryPlan(p));
  const count = troopCount(c.forces);
  if(difficulty(s).coordination>=2&&!c.threats.length&&k.population<58&&count>=30)return [];
  const weakestDefense = c.enemyTowns.length ? Math.min(...c.enemyTowns.map(t => c.enemies.filter(e => e.tile === t.id).reduce((n, e) => n + strength(e, true, t), 0) + 14)) : 0;
  const commitment=operationMember(memberOperation(s,k.id),k.id);
  const desired = c.war || plans.length ? Math.min(350, Math.max(60, ...plans.map(p=>p.requiredForces), commitment?.requiredTroops||0, troopCount(c.enemies) * 1.1, weakestDefense * 1.3 / Math.max(.8, forcePower(c.forces) / Math.max(1, count)))) : 24 + c.towns.length * 12;
  if (!c.threats.length && (c.crisis || c.income.food < 0 && k.resources.food < 100)) return [];
  const totals = Object.fromEntries(['infantry','ranged','mounted','siege'].map(f => [f, c.forces.reduce((n, a) => n + familyCount(a, f), 0)]));
  const specialty = REGIONS[k.id].troops, mountedEnemy = c.enemies.reduce((n, a) => n + familyCount(a, 'mounted'), 0) > troopCount(c.enemies) * .25;
  const proportions = specialty === 'cavalry' ? {infantry:.45,ranged:.15,mounted:.4} : specialty === 'archer' ? {infantry:.45,ranged:.45,mounted:.1} : {infantry:.65,ranged:.25,mounted:.1};
  const siegeNeeded = (c.war && c.enemyTowns.some(t => (t.walls > 0 || (t.fortIntegrity ?? fortMaximum(t)) > 0) && c.enemies.some(e=>e.tile===t.id)) || plans.some(p=>p.requiredSiege>0)) && totals.siege < Math.max(4,commitment?.requiredSiege||0) && totals.infantry >= 12;
  const candidates = [];
  for (const tile of c.tiles.filter(t => ['town','city','fort'].includes(t.building))) for (const [type, unit] of Object.entries(UNITS)) {
    if (unit.legacy || recruitCheck(s, k.id, tile.id, type) || unit.family === 'siege' && !siegeNeeded || unit.family !== 'siege' && count >= desired) continue;
    const shortage = (proportions[unit.family] || 0) - totals[unit.family] / Math.max(1, count);
    const score = (c.threats.length ? 145 : c.war || plans.length ? 90 : 52) + shortage * 60 + unit.attack * 2 +
      (unit.family === 'siege' && siegeNeeded ? 45 + (unit.breach || 0) : 0) + (type === 'spearman' && mountedEnemy ? 25 : 0) + (type==='scout' && !c.forces.some(a=>a.scout||a.units.scout>0||a.units.lightCavalry>0) ? 100 : 0);
    candidates.push({ kind: 'recruit', type, tile, cost: recruitmentCost(tile, type, null, s, k.id), score, essential: c.threats.length > 0 });
  }
  return candidates.sort(stableScore);
}

function develop(s, k) {
  let recruited = 0;
  const available = k.commands;
  let objectives;
  if(runAISpies(s,k))recordStrategyAction(s,k.id,{kind:'spy'});
  for (let n = 0; n < available && k.commands > 0; n++) {
    const c = assess(s, k), view = c.view;
    objectives??=premiumObjectives(view,k.id,c.needs);
    c.premiumObjectives=objectives;
    const buildings = buildingCandidates(view, k, c);
    // Keep the best future project for the trade planner even when an
    // affordable alternative is the right use of this round's resources.
    k.economicPlan = buildings[0] ? { type: buildings[0].type, tile: buildings[0].tile.id } : null;
    const options = [...buildings, ...recruitmentCandidates(view, k, c, recruited)].sort(stableScore);
    const expansion=(difficulty(s).coordination>=2||openingActive(s,k.id))&&!c.threats.length&&buildings.find(b=>b.type==='town');
    // Save for an actual legal settlement instead of buying an endless stream
    // of cheaper troops. Production that resolves its material shortfall and
    // emergency defenses remain eligible while those reserves accumulate.
    const saving=expansion&&!canSpend(k,c,expansion.cost);
    const developsSupply=o=>o.kind==='build'&&Object.keys(BUILDINGS[o.type].yield||{}).some(r=>k.resources[r]<expansion.cost[r]||c.income[r]<3);
    const choice = expansion&&canSpend(k,c,expansion.cost)?expansion:options.find(o => canSpend(k, c, o.cost, o.essential) && (!saving||o.essential||developsSupply(o)) && (o.kind !== 'build' || !buildCheck(view, k.id, o.tile.id, o.type)));
    if (!choice) break;
    const before = troopCount(armiesOf(s, k.id));
    const result = choice.kind === 'build' ? build(s, k.id, choice.tile.id, choice.type) : recruit(s, k.id, choice.tile.id, choice.type);
    if (!result.ok) break;
    if (choice.kind === 'recruit') recruited++;
    recordStrategyAction(s, k.id, choice.kind === 'build' ? { kind: 'build', tile: choice.tile.id, building: choice.type, level: choice.level } :
      { kind: 'recruit', tile: choice.tile.id, unit: choice.type, count: troopCount(armiesOf(s, k.id)) - before });
    if (choice.type === 'town' && k.goal === 'ECONOMY') k.goal = 'EXPAND';
  }
  const report = reportFor(s, k.id);
  if(report)report.orders = available - k.commands;
}

function command(s, k, a, target, order = 'move', avoid = null, view = null) {
  const result = orderArmy(s, k.id, a.id, target.id, order, avoid);
  if (!result.ok) return false;
  a.formation = chooseFormation(a, (view||planningView(s,k.id)).armies.find(e => e.tile === target.id && atWar(s, k.id, e.owner)), target);
  recordStrategyAction(s, k.id, { kind: target.id === a.tile ? 'hold' : 'march', army: a.id, from: a.tile, tile: target.id });
  return true;
}
function directArmies(s, k, c, breach=null) {
  const world=s; s=c.view||planningView(world,k.id);
  const issue=(a,target,order='move',avoid=null)=>command(world,k,a,target,order,avoid,s);
  for (const tile of new Set(c.forces.map(a => a.tile))) if (armiesOf(world, k.id).filter(a => a.tile === tile).length > 1 && !armiesOf(world,k.id).some(a=>a.tile===tile&&a.scout)) {
    if(breach&&c.forces.some(a=>a.id===breach.army&&a.tile===tile))continue;
    mergeArmies(world, k.id, tile); recordStrategyAction(world, k.id, { kind: 'merge', tile });
  }
  c.forces = armiesOf(world, k.id);
  const assignedPledges = new Set();
  for (const a of [...c.forces].sort((a, b) => strength(b) - strength(a) || a.id.localeCompare(b.id))) {
    if(breach?.army===a.id&&issue(a,s.tiles[breach.tile],'attack'))continue;
    const location = s.tiles[a.tile], nearestEnemy = [...c.enemies].sort((x, y) => distance(location, s.tiles[x.tile]) - distance(location, s.tiles[y.tile]))[0];
    a.formation = chooseFormation(a, nearestEnemy, location);
    const safeTowns = c.towns.filter(t => forcePower(nearby(s, c.enemies, t, 1)) < strength(a, true, t)).sort((x, y) => distance(location, x) - distance(location, y));
    const refuge = safeTowns[0] || c.home;
    // Dedicated reconnaissance survives the starting muster and never becomes
    // a two-soldier assault or an impossible combat pledge.
    if(a.scout){
      if(scoutOrder(world,k,a,c,s))recordStrategyAction(world,k.id,{kind:'march',army:a.id,from:a.tile,tile:a.target});
      else if(!issue(a,refuge,'retreat'))issue(a,location,'hold');
      continue;
    }
    if(a.retreats>(a.lastRegroupRetreats||0)){a.regroupTarget=Math.max(24,Math.ceil(sizeOf(a)*1.4));a.lastRegroupRetreats=a.retreats;}
    if(a.regroupTarget&&sizeOf(a)>=a.regroupTarget&&a.morale>=.8)delete a.regroupTarget;
    if(vassalArmyOrder(world,k,a,c))continue;
    if (a.regroupTarget || a.morale < .55 || !canEnter(s, k.id, location)) {
      if (!issue(a, refuge, 'retreat')) issue(a, location, 'hold');
      continue;
    }
    if(c.desperation?.score>=55){
      const home=c.home,localEnemy=nearby(s,c.enemies,home,3).find(e=>!e.remembered&&assaultAssessment(s,k,a,s.tiles[e.tile]).assault);
      if(c.desperation.score<75&&localEnemy&&issue(a,s.tiles[localEnemy.tile],'attack'))continue;
      const homeSafe=forcePower(nearby(s,c.enemies,home,1))<forcePower(c.forces)*1.3;
      const shelter=homeSafe?home:refuge;
      if(!issue(a,shelter,a.tile===shelter.id?'hold':'retreat'))issue(a,location,'hold');
      continue;
    }
    if(!c.threats.length&&a.commandId&&s.commanders?.roster.some(g=>g.commandId===a.commandId&&g.objective))continue;
    if (scoutOrder(world,k,a,c,s)) { recordStrategyAction(world,k.id,{kind:'march',army:a.id,from:a.tile,tile:a.target}); continue; }
    const pledge = c.pledges.find(p => !['BUILD_DEFENSES','PLEDGE_BUILD'].includes(p.intent.type) && (!assignedPledges.has(p.id) || p.intent.type === 'WITHDRAW'));
    if (pledge) {
      const target = ['WITHDRAW','PLEDGE_WITHDRAW'].includes(pledge.intent.type) ? refuge : pledge.intent.type === 'JOINT_WAR' ?
        settlements(s, pledge.intent.targetId).sort((x, y) => distance(location, x) - distance(location, y))[0] : s.tiles[pledge.intent.targetId];
      if (target && issue(a, target,pledge.intent.type==='PLEDGE_ATTACK'?'attack':'move')) { assignedPledges.add(pledge.id); continue; }
    }
    if (c.threats.length) {
      const danger = c.threats[0], invader = nearby(s, c.enemies, danger.tile, 5).sort((x, y) => distance(location, s.tiles[x.tile]) - distance(location, s.tiles[y.tile]))[0];
      const intercept = invader && !invader.remembered && assaultAssessment(s,k,a,s.tiles[invader.tile]).assault;
      if (issue(a, intercept ? s.tiles[invader.tile] : danger.tile, intercept ? 'attack' : 'move')) continue;
    }
    const plan=operationArmyOrder(world,k,a,c)||plannedArmyOrder(world,k,a,c);
    if(plan){recordStrategyAction(world,k.id,{kind:a.path.length?'march':'hold',army:a.id,from:a.tile,tile:a.target||a.tile});continue;}
    if (c.war) {
      const avoid = dangerousTiles(s,k,a);
      const candidates = [...new Set([...c.enemyTowns, ...c.enemies.map(e => s.tiles[e.tile])])].map(tile => {
        const assessment=assaultAssessment(s,k,a,tile);
        return { tile, assessment, score: distance(location,tile)-strategicLocation(s,tile,k.id).value/5+assessment.lossFraction*8-(tile.capital?2:0)-(a.target===tile.id?3:0) };
      }).filter(x=>x.assessment.assault).sort((x,y)=>x.score-y.score||x.tile.id.localeCompare(y.tile.id));
      let moved = false;
      for (const { tile } of candidates.slice(0, 3)) {
        if (!findPath(s, a.tile, tile.id, k.id, false, avoid).length) continue;
        if (issue(a, tile, 'attack', avoid)) {
          const plan=atWar(s,k.id,tile.owner)&&createPlan(world,k.id,'invasion',{target:tile.owner,targetTile:tile.id,objective:`Attack ${tile.name||tile.id}.`,delay:0,requiredForces:16});
          if(plan){if(!plan.assignedArmies.includes(a.id))plan.assignedArmies.push(a.id);transitionPlan(world,plan,'Executing','A favorable field objective received real attack orders.');}
          moved = true; break;
        }
      }
      if (moved) continue;
      // Reinforcements muster together at a safe forward settlement. A weak
      // detachment never receives a suicide attack just to appear active.
      const rally = [...(safeTowns.length ? safeTowns : c.towns)].sort((x, y) =>
        Math.min(...c.enemyTowns.map(t => distance(x, t))) - Math.min(...c.enemyTowns.map(t => distance(y, t))))[0];
      if (k.goal === 'ATTACK') k.goal = 'MUSTER';
      if (issue(a, rally)) continue;
    }
    const ally = settlements(s).filter(t => t.owner !== k.id && treaty(s, k.id, t.owner, 'alliance') &&
      relation(s, k.id, t.owner).trust + personalWillingness(s,k.id,t.owner) + marriageSupport(s,k.id,t.owner) >= 40 && nearby(s, c.enemies, t, 4).length).sort((x, y) => distance(location, x) - distance(location, y))[0];
    if (ally && issue(a, ally)) { k.goal = 'SUPPORT_ALLY'; continue; }
    if (!issue(a, refuge)) issue(a, location, 'hold');
  }
}

function considerRivalPeace(s) {
  for (const war of [...s.wars]) {
    const [a, b] = war.split(':');
    if ([a, b].some(id=>!isAiHouse(s,id)) || !alive(s, a) || !alive(s, b)) continue; // The player ratifies their own peace.
    const start = s.diplomacy.warHistory.filter(w => [w.attacker, w.defender].includes(a) && [w.attacker, w.defender].includes(b)).at(-1)?.turn ?? s.turn;
    const willing=[a,b].every(id=>{
      const view=planningView(s,id),exhausted=troopCount(armiesOf(view,id))<18;
      const recent=view.militaryEvents.some(e=>e.turn>s.turn-6&&[a,b].includes(e.attacker)&&[a,b].includes(e.defender));
      return s.turn-start>=12 && (exhausted || !recent && s.turn-start>=20);
    });
    if(!willing)continue;
    makePeace(s, a, b);
    s.treaties.push({ id: `treaty-${s.nextId++}`, type: 'peace', parties: [a, b], expires: s.turn + 8 });
    for (const [owner, house] of [[a, b], [b, a]]) {
      recordStrategyAction(s, owner, { kind: 'peace', house });
      if (!s.wars.some(w => w.split(':').includes(owner))) {
        kingdom(s, owner).goal = 'ECONOMY';
        const report = reportFor(s, owner);
        if (report) { report.goal = 'ECONOMY'; report.reason = 'A peace agreement allows the realm to rebuild.'; }
      }
    }
    log(s, `${kingdom(s, a).name} and ${kingdom(s, b).name} end their exhausted campaign with an eight-turn peace.`, 'diplomacy');
  }
}

export function runStrategyTurn(s, onProgress = () => {}, onlyOwner = null) {
  if (s.outcome) return;
  initializeStrategy(s);
  if (onlyOwner?s.strategy.acted[onlyOwner]>=s.turn:s.strategy.lastTurn>=s.turn) return;
  for (const k of s.kingdoms.filter(k=>!onlyOwner||k.id===onlyOwner)) refreshHouseKnowledge(s,k.id);
  for (const k of s.kingdoms.filter(k=>!onlyOwner||k.id===onlyOwner)) requestAlliedIntelligence(s,k.id);
  runStrategicDiplomacy(s,onlyOwner);
  for(const k of s.kingdoms.filter(k=>isAiHouse(s,k.id)&&alive(s,k.id)&&(!onlyOwner||k.id===onlyOwner)))prepareOperationAI(s,k);
  updateOperations(s);
  const rivals = s.kingdoms.filter(k => isAiHouse(s,k.id)&&(!onlyOwner||k.id===onlyOwner));
  let round=s.strategy.history.find(r=>r.turn===s.turn);
  if(!round){round={turn:s.turn,houses:[]};s.strategy.history.push(round);s.strategy.history=s.strategy.history.slice(-HISTORY_LIMIT);}
  for(const k of rivals)if(!round.houses.some(h=>h.owner===k.id))round.houses.push({owner:k.id,goal:'ECONOMY',reason:'',orders:0,actions:[],omitted:0});
  // Every living House acts exactly once; the starting House rotates so
  // contested decisions do not always favor the same kingdom.
  const total = rivals.filter(k => alive(s,k.id)).length;
  let completed = 0;
  onProgress({phase:'ai',completed,total});
  const offset = (s.turn - 1) % Math.max(1,rivals.length);
  for (const k of [...rivals.slice(offset), ...rivals.slice(0, offset)]) {
    if(s.strategy.acted[k.id]>=s.turn)continue;
    s.strategy.acted[k.id]=s.turn;
    const report = reportFor(s, k.id);
    if (!alive(s, k.id)) { report.goal = 'ELIMINATED'; report.reason = 'No settlements remain.'; continue; }
    refreshHouseKnowledge(s,k.id);
    chooseAIOpeningDecree(s,k.id);
    let c = assess(s, k);
    const breach=advancePactPolitics(s,k.id,c);
    if(breach){
      recordStrategyAction(s,k.id,{kind:'war',house:breach.target});
      c=assess(s,k);
    }
    if(c.desperation?.score>=55){
      const partner=s.kingdoms.filter(o=>o.id!==k.id&&alive(s,o.id)&&!atWar(s,k.id,o.id)&&!treaty(s,k.id,o.id,'alliance')&&atWar(s,o.id,c.desperation.enemy)&&relation(s,k.id,o.id).trust>=10)
        .sort((a,b)=>relation(s,k.id,b.id).trust-relation(s,k.id,a.id).trust)[0];
      if(partner)proposeCooperation(s,k.id,partner.id,'alliance',{target:c.desperation.enemy,reason:'Military losses threaten our survival; seek a reliable partner against our shared enemy.'});
    }
    if(c.desperation?.score>=75){for(const p of s.intrigue.plans.filter(p=>p.actor===k.id&&activePlan(p)&&militaryPlan(p)))transitionPlan(s,p,'Abandoned','Preserve the remaining realm after catastrophic military losses.');}
    else preparePlans(s,k,c);
    considerWar(s, k, c); c = assess(s, k);
    [k.goal, report.reason] = chooseGoal(c);
    const tax = k.happiness < 40 ? 'low' : c.income.gold < 2 && k.resources.gold < 70 && k.happiness >= 60 ? 'high' : 'medium';
    if (tax !== k.tax) { k.tax = tax; recordStrategyAction(s, k.id, { kind: 'tax', policy: tax }); }
    prepareNavalEconomy(s,k.id);develop(s, k); recruitAIGeneral(s,k.id);
    if(!c.desperation||c.desperation.score<55)preparePlans(s,k,assess(s,k));
    if(!vassalOrder(s,k.id)&&!c.threats.length)prepareAIGeneralObjectives(s,k.id);
    directArmies(s, k, assess(s, k),breach);
    if(!vassalOrder(s,k.id)&&!c.threats.length&&(!c.desperation||c.desperation.score<55))prepareGenerals(s,k.id);
    directNavalForces(s,k.id);
    report.goal = k.goal;
    if (!report.orders && !report.actions.some(a => ['march','war'].includes(a.kind))) report.reason =
      c.tiles.some(t => t.project) ? 'Existing projects are underway; holding positions and rebuilding reserves.' :
        k.economicPlan ? 'Saving for the next project while maintaining the army.' : 'Holding secure positions and rebuilding population and reserves.';
    onProgress({phase:'ai',completed:++completed,total});
  }
  if(!onlyOwner)considerRivalPeace(s);
  s.strategy.lastTurn = s.turn;
}

export function finishStrategyRound(s) {
  const round = s.strategy?.history.at(-1);
  if (round?.turn !== s.turn) return;
  for (const report of round.houses) for (const action of report.actions) if (action.kind === 'march') {
    action.arrivedAt = s.armies.find(a => a.id === action.army)?.tile || null;
  }
  log(s, `${round.houses.filter(h => h.goal !== 'ELIMINATED').length} rival Houses completed round ${s.turn}. Their actions are recorded under Realm → Rival Turns.`, 'council');
}

export function validateStrategySave(s) {
  initializeStrategy(s);
  const fail = () => { throw new Error('Damaged rival strategy data.'); };
  const integer = (n, min, max) => Number.isInteger(n) && n >= min && n <= max;
  const state = s.strategy;
  if(!state.acted||typeof state.acted!=='object'||Array.isArray(state.acted)||Object.entries(state.acted).some(([id,turn])=>!s.kingdoms.some(k=>k.id===id)||!integer(turn,0,s.turn)))fail();
  if (!integer(state.lastTurn, 0, s.turn) || !Array.isArray(state.history) || state.history.length > HISTORY_LIMIT) fail();
  let previous = 0;
  for (const round of state.history) {
    if (!round || !integer(round.turn, previous + 1, state.lastTurn) || !Array.isArray(round.houses) || round.houses.length > s.kingdoms.length || new Set(round.houses.map(h => h?.owner)).size !== round.houses.length) fail();
    previous = round.turn;
    for (const h of round.houses) {
      if (!h || (!s.controllers && h.owner === PLAYER) || !s.kingdoms.some(k => k.id === h.owner) || !Object.hasOwn(STRATEGY_GOALS, h.goal) || typeof h.reason !== 'string' || h.reason.length > 240 ||
        !integer(h.orders, 0, 8) || !integer(h.omitted, 0, 1000) || !Array.isArray(h.actions) || h.actions.length > ACTION_LIMIT) fail();
      for (const a of h.actions) {
        if (!a || !['build','complete','recruit','march','hold','merge','war','peace','tax','spy'].includes(a.kind)) fail();
        if (['build','complete','recruit','march','hold','merge'].includes(a.kind) && !s.tiles[a.tile]) fail();
        if (['build','complete'].includes(a.kind) && (!Object.hasOwn(BUILDINGS, a.building) || !integer(a.level, 1, BUILDINGS[a.building].maxLevel))) fail();
        if (a.kind === 'recruit' && (!Object.hasOwn(UNITS, a.unit) || !integer(a.count, 1, 12))) fail();
        if (['march','hold'].includes(a.kind) && (typeof a.army !== 'string' || a.army.length > 80 || !s.tiles[a.from] || a.arrivedAt != null && !s.tiles[a.arrivedAt])) fail();
        if (['war','peace'].includes(a.kind) && (!s.kingdoms.some(k => k.id === a.house) || a.house === h.owner)) fail();
        if (a.kind === 'tax' && !['low','medium','high'].includes(a.policy)) fail();
      }
    }
  }
  if (state.history.length && previous !== state.lastTurn) fail();
}
