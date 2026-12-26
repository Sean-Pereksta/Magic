import { initializeCast, restoreCast } from './cast.mjs';
import { validateRepairs } from './reparations.mjs';
import { validateConvictions } from './convictions.mjs';
import { FOUNDING_WAGON, OPENING_RESOURCES, openingCommandBonus, applyOpeningRecruitment, validateOpening } from './opening.mjs';
import { validateKingdomDevelopments } from './kingdom-developments.mjs';
import { validateFormalProposals } from './formal-proposal-state.mjs';
import { foodAccounting } from './food-security.mjs';
import { migrateTradePackages } from './trade-package.mjs';
import { movementBudget, canSpendMovement, effectiveArmySpeed } from './movement-timing.mjs';
import { orderLandNavalAttack, resolveLandNavalAttack } from './naval-ranged.mjs';
import { initializeNaval, allArmies, syncCargo, SHIPS } from './naval-state.mjs';
import { shoreNodes } from './naval-graph.mjs';
import { revalidateBoardingOrder, resolveArmyBoarding, validateNaval, resolveShipConstruction } from './naval.mjs';
import { validateSequential } from './sequential.mjs';
import { validateVassals } from './vassals.mjs';
import { validateDifficulty } from './difficulty.mjs';
import { initializeCommanders, validateCommanders, syncCommanders, markPlayerOverride, generalUpkeep, generalForArmy, GENERAL_QUALITIES } from './command-state.mjs';
import { validateCourtIntelligence } from './court-intelligence.mjs';
import { recordWarBaseline, validateWarBaselines } from './war-desperation.mjs';
import { emotionalEvent, validateEmotions } from './emotions.mjs';
import { marriageWar, validateMarriage } from './marriage.mjs';
import { SAVE_LIMIT } from './local-save.mjs';
import { initializeFog, validateFog, knowledgeView, routeView, visionTiles, refreshKnowledge } from './fog.mjs';
import { initializeCooperation } from './cooperation-state.mjs';
import { validateCooperation } from './cooperation-validation.mjs';
import { recordOperationAction } from './operations.mjs';
import { generateWorld } from './world-generation.mjs';
import { initializeFounding, validateFoundingSave, STARTING_RADIUS, capitalSeparation } from './founding.mjs';
import { MAP_PROFILES } from './map-profiles.mjs';
import { calculatePopulationChange, populationCapacity } from './population.mjs';
export { populationCapacity } from './population.mjs';
import { isHumanHouse } from './house-control.mjs';
import { initializePlans, validatePlans } from './plans.mjs';
import { initializeEspionage, spyUpkeep, validateEspionage } from './espionage.mjs';
import { updateAttitudes, validatePolitics } from './politics.mjs';
import { damageStructure, structureAttackCheck, structuresAt, validateStructures } from './structures.mjs';
import { BUILDINGS, CAMPAIGN_HOUSES, WORLD_SIZES, LEGACY_WORLD_SIZES, INTENT_TYPES, RESOURCES, SAVE_VERSION, TERRAINS, UNITS } from './data.mjs';

import { validateCouncilSave } from './council-state.mjs';
import { changeRelation, initializeLiving, recordPoliticalMemory, tradeBlocked, validateLivingSave } from './living.mjs';

import { buildingLevel, buildingSpec, cityOrderBonus, completeConstruction, constructionDuration, constructionSpec, emptyUnits, migrateEconomy, productionPlan, storageCapacity, validateExpansion } from './economy.mjs';
import { damageFortifications, familyCount, fortificationDefense, inflict, protection, resolveFieldBattle, siegePower } from './warfare.mjs';

import { initializeStrategy, recordStrategyAction, runStrategyTurn, validateStrategySave } from './strategy.mjs';
import { automaticLossSamples, interceptOfflineEncounter, pendingEncounter, validateOfflineBattles } from './offline-encounters.mjs';
import { worldTileKeys, worldTiles } from './world-index.mjs';

export const PLAYER = 'ashen';
import { tileId, distance, neighbors, passable } from './world-hex.mjs';
export { tileId, distance, neighbors, passable } from './world-hex.mjs';
export const getTile = (s, id) => s.tiles[id];
export const kingdom = (s, id) => s.kingdoms.find(k => k.id === id);
export function settlements(s, owner) {
  const result = [];
  for (const id of worldTileKeys(s)) {
    const tile = s.tiles[id];
    if ((tile.building === 'city' || tile.building === 'town') && (!owner || tile.owner === owner)) result.push(tile);
  }
  return result;
}
export const armiesOf = (s, owner) => s.armies.filter(a => a.owner === owner);
export const militaryArmiesOf = (s, owner) => allArmies(s).filter(a=>a.owner===owner);
export const sizeOf = a => Object.values(a.units).reduce((sum, n) => sum + n, 0);
export const alive = (s, id) => s.knowledgeView ? !!kingdom(s,id)?.knownAlive : settlements(s, id).length > 0;
export const pair = (a, b) => [a, b].sort().join(':');
export const atWar = (s, a, b) => a !== b && s.wars.includes(pair(a, b));
export const treaty = (s, a, b, type) => s.treaties.find(t => t.parties.includes(a) && t.parties.includes(b) && (!type || t.type === type) && t.expires > s.turn);
export const canAfford = (k, cost) => Object.entries(cost).every(([r, n]) => Number.isFinite(n) && n >= 0 && k.resources[r] >= n);
export function pay(k, cost, sign = -1) { for (const [r, n] of Object.entries(cost)) k.resources[r] += sign * n; }
export function log(s, message, kind = 'world', visibility = {}) { s.events.unshift({ turn: s.turn, message, kind, ...visibility }); s.events = s.events.slice(0, 100); }
export function random(s) { let x = s.rng >>> 0; x ^= x << 13; x ^= x >>> 17; x ^= x << 5; s.rng = x >>> 0; return s.rng / 4294967296; }
export function relation(s, a, b) { return kingdom(s, a).relations[b]; }
export function remember(s, owner, text, importance = 5) {
  const k = kingdom(s, owner);
  k.memories.push({ turn: s.turn, text, importance });
  if (k.memories.length > 30) {
    const old = k.memories.splice(0, 10).sort((a, b) => b.importance - a.importance);
    k.memorySummary = `${k.memorySummary} ${old.slice(0, 3).map(m => `T${m.turn}: ${m.text}`).join(' ')}`.slice(-900);
  }
}
export function shiftRelation(s, a, b, opinion, trust = 0, reason = 'Diplomatic relations changed.') {
  changeRelation(s, a, b, { opinion, trust }, reason);
}
export function declareWar(s, a, b) {
  const feudal=s.treaties.find(t=>t.type==='vassalage'&&t.vassal===a&&t.liege===b&&t.expires>s.turn);
  if(feudal&&!isHumanHouse(s,a)&&s.fealty?.[a]?.status!=='Rebel')return false;
  if (!alive(s, a) || !alive(s, b) || a === b || atWar(s, a, b)) return false;
  emotionalEvent(s,b,a,'betrayal',{key:`war:${s.turn}`,text:'Declared war after our shared diplomatic history.'});
  marriageWar(s,a,b);
  const broken = s.treaties.filter(t => t.parties.includes(a) && t.parties.includes(b));
  s.treaties = s.treaties.filter(t => !broken.includes(t));
  if (broken.length) {
    for (const k of s.kingdoms.filter(k => k.id !== a)) changeRelation(s, k.id, a, { opinion: -12, trust: -20, grievance: 20, aggression: 15 }, 'A signed treaty was broken by a declaration of war.');
    remember(s, b, `${kingdom(s, a).name} broke our treaty.`, 10);
  }
  s.diplomacy.warHistory.push({ id: s.nextId++, turn: s.turn, attacker: a, defender: b });
  s.diplomacy.warHistory = s.diplomacy.warHistory.slice(-80);
  s.wars.push(pair(a, b)); recordWarBaseline(s,a,b); changeRelation(s, b, a, { opinion: -30, trust: -20, grievance: 25, aggression: 20 }, 'War declared against our House.');
  recordPoliticalMemory(s, b, a, 'war', `${kingdom(s, a).name} declared war on us.`, 9);
  for (const k of s.kingdoms.filter(k => ![a, b].includes(k.id) && treaty(s, k.id, b, 'alliance'))) changeRelation(s, k.id, a, { opinion: -20, trust: -12, grievance: 20 }, `Attacked our ally, ${kingdom(s, b).name}.`);
  for (const p of s.pledges.filter(p => p.status === 'pending' && p.debtor === a && p.creditor === b)) p.breached = true;
  log(s, `${kingdom(s, a).name} declares war on ${kingdom(s, b).name}.`, 'war', {public:true});
  return true;
}
export function makePeace(s, a, b) {
  if(s.warBaselines)delete s.warBaselines[pair(a,b)];
  s.wars = s.wars.filter(w => w !== pair(a, b));
  for (const army of s.armies) if ((army.owner === a || army.owner === b) && army.path.length) army.path = [];
}

export function createGame(seed = 8147, preset = 'random', houseCount = 6, difficulty = 'medium', castMode = 'classic') {
  if(!Object.hasOwn(WORLD_SIZES,houseCount))throw new Error('Choose 6, 8, 10 or 12 Houses.');
  const roster=CAMPAIGN_HOUSES.slice(0,Number(houseCount));
  seed = Number(seed) >>> 0 || 8147;
  const s = { ambitionVersion:1, difficulty, version: SAVE_VERSION, ...WORLD_SIZES[houseCount], seed, rng: seed, preset, turn: 0, nextId: 1, tiles: {}, kingdoms: [], armies: [], treaties: [], wars: [], pledges: [], events: [], militaryEvents: [], conversations: {}, diplomaticTurns: 0, outcome: null };
  for (const house of roster) {
    const k = { ...house, opening:{charterUsed:false,decree:null,decreeTurn:null,foundingWagonReceived:false}, resources: Object.fromEntries(Object.entries(OPENING_RESOURCES).map(([resource,amount])=>[resource,amount-(FOUNDING_WAGON[resource]||0)])), population: 80, happiness: 70, tax: 'medium', commands: 5, relations: {}, memories: [], memorySummary: '', goal: 'ECONOMY', lastGiftTurn: -1 };
    for (const other of roster) if (other.id !== k.id) k.relations[other.id] = { opinion: k.honor > .8 ? 18 : k.aggression > .8 ? -12 : 5, trust: 15 };
    s.kingdoms.push(k);
  }
  initializeCast(s, castMode); initializeNaval(s); validateDifficulty(s); initializeCommanders(s); initializeFounding(s);
  generateWorld(s, preset);
  s.commerce = {offers:[],lastOfferTurn:0,cooldowns:{},aiTrades:{}};
  log(s, `FOUND YOUR KINGDOM. Inspect the world, then choose your capital. Starting capitals must be at least ${capitalSeparation(s)} hexes apart.`, 'council', {public:true});
  initializeFog(s); initializeStrategy(s); initializeLiving(s); initializePlans(s); initializeCooperation(s); initializeEspionage(s); updateAttitudes(s);
  return s;
}

export function rebuildTerritory(s) {
  if(s.worldGeneration)return rebuildRegionalTerritory(s);
  const anchors = worldTiles(s).filter(t => t.owner && ['city', 'town', 'fort', 'watchtower'].includes(t.building));
  for (const t of worldTiles(s)) {
    if (anchors.includes(t)) continue;
    if (t.project && t.project.owner === t.owner && ['town', 'fort'].includes(t.project.type)) continue;
    const candidates = anchors.map(a => ({ a, d: distance(a, t) })).filter(x => x.d <= (x.a.building === 'fort' ? 2 : x.a.building === 'watchtower' ? 1 : 3));
    candidates.sort((a, b) => a.d - b.d || (a.a.owner === t.owner ? -1 : b.a.owner === t.owner ? 1 : a.a.id.localeCompare(b.a.id)));
    t.owner = candidates[0]?.a.owner || null;
  }
}
// New worlds spread influence along usable land. Legacy saves keep their original rules.
function rebuildRegionalTerritory(s) {
  const tiles=worldTiles(s),anchors=tiles.filter(t=>t.owner&&['city','town','fort','watchtower'].includes(t.building)),claims=new Map();
  for(const a of anchors){
    const radius=a.building==='fort'?2:a.building==='watchtower'?1:a.capital?STARTING_RADIUS:3;
    const queue=[a],seen=new Set([a.id]);
    for(let i=0;i<queue.length;i++){
      const t=queue[i],d=distance(a,t);if(d>radius)continue;
      const before=claims.get(t.id);
      if(!before||d<before.d||d===before.d&&(a.owner===t.owner&&before.a.owner!==t.owner||a.owner!==t.owner&&before.a.owner!==t.owner&&a.id<before.a.id))claims.set(t.id,{a,d});
      for(const n of neighbors(s,t))if(passable(n)&&!seen.has(n.id)&&distance(a,n)<=radius){seen.add(n.id);queue.push(n);}
    }
  }
  for(const t of tiles){
    if(anchors.includes(t)||t.project&&t.project.owner===t.owner&&['town','fort'].includes(t.project.type))continue;
    t.owner=claims.get(t.id)?.a.owner||null;
  }
}
export function commandLimit(s, owner, turn=s.turn) { return Math.min(8, 3 + openingCommandBonus(s,owner,turn) + cityOrderBonus(s,owner) + worldTiles(s).filter(t=>t.owner===owner).reduce((n,t)=>n+buildingLevel(t,'workshop'),0)); }
export function buildCheck(s, owner, id, type) {
  const t=s.tiles[id],k=kingdom(s,owner),b=BUILDINGS[type];
  if(s.phase==='founding')return 'Found all kingdoms before construction begins.';
  if(s.outcome)return 'This campaign has ended.';
  if(!b||!k||!t)return 'Unknown construction.';
  const frontier=type==='town'&&!t.owner&&neighbors(s,t).some(n=>n.owner===owner);
  if(t.owner!==owner&&!frontier)return 'Build inside your borders; towns may claim adjacent neutral land.';
  if(!passable(t))return 'This terrain is impassable.';
  if(t.project)return 'Construction is already underway here.';
  if(s.armies.some(a=>a.tile===id&&atWar(s,owner,a.owner)))return 'Enemy troops occupy this tile.';
  if(k.commands<1)return 'No construction orders left this turn.';
  const spec=constructionSpec(t,type,s,owner);
  if(!spec)return 'Maximum level reached.';
  if(['harbor','envoyOffice','chancery','intelligenceOffice'].includes(type)&&!['city','town'].includes(t.building))return 'Requires a town or city.';
  if(b.settlement&&!['city','town','fort'].includes(t.building))return 'Requires a town, city or fort.';
  if(type==='city'&&!['town','city'].includes(t.building))return 'Select a town or city to upgrade.';
  if(!b.settlement&&!['road','city'].includes(type)&&t.building&&t.building!==type&&!(type==='shipyard'&&buildingLevel(t,'shipyard')))return 'This tile already has a different building.';
  if(b.terrain&&!b.terrain.includes(t.terrain))return `Requires ${b.terrain.join(' or ')} terrain.`;
  if(b.navigable&&!shoreNodes(s,id).length)return 'Requires access to navigable ocean or river water.';
  if(b.resource&&t.resource!==b.resource)return `Requires a ${b.resource} deposit.`;
  if(b.coastal&&t.terrain!=='coast'&&!neighbors(s,t).some(n=>n.terrain==='water'))return 'Requires a coastal settlement.';
  if(type==='tradeOutpost'&&!t.road&&!neighbors(s,t).some(n=>n.road))return 'Requires a road on this tile or an adjacent tile.';
  for(const [id,level] of Object.entries(b.requires||{}))if(buildingLevel(t,id)<level)return `Requires ${buildingSpec(id,level).name} here.`;
  if(type==='town'&&settlements(s).some(c=>distance(c,t)<4))return 'Towns must be at least 4 hexes apart.';
  if(type==='town'&&k.population<45)return 'At least 45 population is needed to found another town.';
  if(!canAfford(k,spec.cost))return `Missing ${Object.entries(spec.cost).filter(([r,n])=>k.resources[r]<n).map(([r,n])=>`${n-k.resources[r]} ${r}`).join(', ')}.`;
  return null;
}
export function build(s,owner,id,type) {
  const error=buildCheck(s,owner,id,type);if(error)return {ok:false,error};
  const k=kingdom(s,owner),t=s.tiles[id],spec=constructionSpec(t,type,s,owner);pay(k,spec.cost);k.commands--;t.owner=owner;
  if(spec.charter)k.opening.charterUsed=true;
  const turns=constructionDuration(s,owner,t,type,spec);
  t.project={type,remaining:turns,total:turns,level:spec.level,repair:spec.repair,owner};return {ok:true};
}
export function recruitmentCost(t,type,count=null,s=null,owner=null) {const u=UNITS[type];return u&&applyOpeningRecruitment(s,owner,type,Object.fromEntries(Object.entries(u.cost).map(([r,n])=>{const cost=buildingLevel(t,'siegeFoundry')&&u.family==='siege'?Math.ceil(n*.8):n;return [r,count===null?cost:Math.ceil(cost*count/u.count)];})));}
export function buildHighway(s,owner,fromId,toId) {
  const from=s.tiles[fromId],to=s.tiles[toId],k=kingdom(s,owner);
  if(s.outcome||!k||from?.owner!==owner||to?.owner!==owner||fromId===toId||!['city','town'].includes(from.building)||!['city','town'].includes(to.building))return {ok:false,error:'Choose two owned settlements connected by roads.'};
  const path=findPath(s,fromId,toId,owner,true);
  if(!path.length)return {ok:false,error:'Complete a continuous road connection first.'};
  const tiles=[from,...path.map(id=>s.tiles[id])];
  if(tiles.some(t=>t.owner!==owner||t.project||s.armies.some(a=>a.tile===t.id&&atWar(s,owner,a.owner))))return {ok:false,error:'The corridor must be owned, secure and free of other construction.'};
  const projects=tiles.filter(t=>buildingLevel(t,'road')<3).map(t=>{const specs=BUILDINGS.road.levels.slice(buildingLevel(t,'road'));return {tile:t,total:specs.reduce((n,b)=>n+b.turns,0),cost:specs.reduce((all,b)=>{for(const [r,n]of Object.entries(b.cost))all[r]=(all[r]||0)+n;return all;},{})};});
  if(!projects.length)return {ok:false,error:'This corridor is already a Royal Highway.'};
  const cost=projects.reduce((all,p)=>{for(const [r,n]of Object.entries(p.cost))all[r]=(all[r]||0)+n;return all;},{});
  if(k.commands<1||!canAfford(k,cost))return {ok:false,error:`A highway needs one order and ${Object.entries(cost).map(([r,n])=>`${n} ${r}`).join(', ')}.`};
  pay(k,cost);k.commands--;
  for(const p of projects)p.tile.project={type:'road',owner,level:3,total:p.total,remaining:p.total};
  return {ok:true,tiles:projects.length,cost};
}
export function recruitCheck(s,owner,id,type,count=null) {
  if(s.phase==='founding')return 'Found all kingdoms before recruitment begins.';
  const t=s.tiles[id],k=kingdom(s,owner),u=UNITS[type];
  if(s.outcome||!u||!k||t?.owner!==owner||!['city','town','fort'].includes(t.building))return 'Muster at an owned town, city or fort.';
  if(s.armies.some(a=>a.tile===id&&atWar(s,owner,a.owner)))return 'The muster ground is under attack.';
  for(const [building,level] of Object.entries(u.requires||{}))if(buildingLevel(t,building)<level)return `Requires ${buildingSpec(building,level).name} here.`;
  if(k.commands<1||k.population-(count??u.count)<20)return 'Need an order and enough population to leave 20 civilians.';
  const cost=recruitmentCost(t,type,count,s,owner);
  if(!canAfford(k,cost))return `Missing ${Object.entries(cost).filter(([r,n])=>k.resources[r]<n).map(([r,n])=>`${n-k.resources[r]} ${r}`).join(', ')}.`;
  return null;
}
export function recruit(s,owner,id,type) {
  const error=recruitCheck(s,owner,id,type);if(error)return {ok:false,error};
  const t=s.tiles[id],k=kingdom(s,owner),u=UNITS[type];
  let army=s.armies.find(a=>a.owner===owner&&a.tile===id&&!a.scout);
  if(!army){army={id:`army-${s.nextId++}`,owner,tile:id,units:emptyUnits(),formation:'balanced',retreats:0,morale:1,order:'hold',path:[],target:null};s.armies.push(army);}
  const bonus=u.family==='infantry'?Math.min(k.population-u.count-20,Math.max(0,buildingLevel(t,'barracks')-1)):0;
  pay(k,recruitmentCost(t,type,null,s,owner));k.population-=u.count+bonus;k.commands--;army.units[type]=(army.units[type]||0)+u.count+bonus;
  army.morale=Math.min(1,army.morale+(buildingLevel(t,'barracks')>=2?.04:0)+(buildingLevel(t,'greatStable')&&u.family==='mounted'?.05:0));
  recordOperationAction(s,owner,{kind:"recruit",unit:type,count:u.count+bonus});
  return {ok:true,armyId:army.id};
}
export function recruitLocalMustering(s,owner,armyId,count) {
  const a=s.armies.find(a=>a.id===armyId&&a.owner===owner),t=a&&s.tiles[a.tile],k=kingdom(s,owner);
  if(!a||!Number.isInteger(count)||count<1||count>5||!['city','town'].includes(t.building))return {ok:false,error:'No eligible settlement.'};
  const error=recruitCheck(s,owner,t.id,'levy',count);if(error)return {ok:false,error};
  const cost=recruitmentCost(t,'levy',count,s,owner);
  pay(k,cost);k.population-=count;k.commands--;a.units.levy+=count;
  recordOperationAction(s,owner,{kind:'recruit',unit:'levy',count});return {ok:true,count};
}
export function canEnter(s, owner, t) { return !!(passable(t) && (!t.owner || t.owner === owner || atWar(s, owner, t.owner) || treaty(s, owner, t.owner, 'alliance') || treaty(s, owner, t.owner, 'vassalage') || treaty(s, owner, t.owner, 'access'))); }
export function moveCost(a, b) { return (a.road && b.road ? [.5,.5,.4,.3][Math.min(buildingLevel(a,'road'),buildingLevel(b,'road'))] : TERRAINS[b.terrain].cost) + (a.river !== b.river && (a.river || b.river) && !(a.road && b.road) ? 1 : 0); }
export function findPath(s, startId, endId, owner, roadsOnly = false, avoid = null) {
  const start = s.tiles[startId], goal = s.tiles[endId];
  if (!start || !goal || !passable(goal)) return [];
  // Peace or an expired alliance must let stranded armies leave. This grants
  // only a contiguous exit route, never fresh entry into closed borders.
  const exitOwner = !roadsOnly && !canEnter(s, owner, start) && goal.owner !== start.owner ? start.owner : null;
  const open = [{ id: startId, f: 0 }], costs = new Map([[startId, 0]]), came = new Map(), closed = new Set();
  while (open.length) {
    open.sort((a, b) => a.f - b.f || a.id.localeCompare(b.id)); const current = open.shift().id;
    if (closed.has(current)) continue;
    if (current === endId) {
      const path = []; let id = endId;
      while (id !== startId) { path.unshift(id); id = came.get(id); }
      return path;
    }
    closed.add(current);
    for (const n of neighbors(s, s.tiles[current])) {
      if (avoid?.has(n.id)) continue;
      const exiting = exitOwner && n.owner === exitOwner && s.tiles[current].owner === exitOwner;
      if (!passable(n) || (roadsOnly ? !n.road || (n.owner && n.owner !== owner && (tradeBlocked(s, owner, n.owner) || (!treaty(s, owner, n.owner, 'trade') && !treaty(s, owner, n.owner, 'alliance')))) : !canEnter(s, owner, n) && !exiting)) continue;
      const cost = costs.get(current) + moveCost(s.tiles[current], n);
      if (cost >= (costs.get(n.id) ?? Infinity)) continue;
      costs.set(n.id, cost); came.set(n.id, current);
      // Minimum edge is 0.3: the heuristic must not overestimate road travel.
      open.push({ id: n.id, f: cost + distance(n, goal) * .3 });
    }
  }
  return [];
}
export function orderStructureAttack(s, owner, armyId, targetId, type, mode = 'attack', avoid = null, source = 'player') {
  const a = s.armies.find(a => a.id === armyId && a.owner === owner), t = s.tiles[targetId];
  if(!visionTiles(s,owner).has(targetId))return {ok:false,error:'Observe this location before targeting a structure.'};
  const error = structureAttackCheck(s, a, t, type, mode);
  if (error) return {ok:false,error};
  const path = mode === 'bombard' || a.tile === targetId ? [] : findPath(routeView(s,owner),a.tile,targetId,owner,false,avoid);
  if (mode === 'attack' && a.tile !== targetId && !path.length) return {ok:false,error:'No legal route to this structure.'};
  delete a.embarkOrder;delete a.boardingNotice;
  a.path = path; a.target = targetId; a.order = mode; a.structureTarget = type;
  if(source==='player')markPlayerOverride(s,a);
  return {ok:true,path};
}
export function orderArmy(s, owner, armyId, targetId, order = 'move', avoid = null, source = 'player') {
  const a = s.armies.find(a => a.id === armyId && a.owner === owner);
  if (s.outcome || !a || !['move', 'attack', 'retreat', 'hold', 'ranged'].includes(order)) return { ok: false, error: 'Select one of your armies.' };
  const t = s.tiles[targetId];
  if(order==='ranged')return orderLandNavalAttack(s,owner,a,targetId);
  if(order==='attack'&&t?.terrain==='water'&&routeView(s,owner).fleets.some(f=>f.tile===targetId&&atWar(s,owner,f.owner)))return orderLandNavalAttack(s,owner,a,targetId);
  if (order === 'attack' && targetId === a.tile && t?.owner && atWar(s, owner, t.owner) && structuresAt(t).length)
    return orderStructureAttack(s,owner,armyId,targetId,structuresAt(t).find(type => type !== 'road') || 'road','attack',avoid,source);
  if (order === 'hold' || targetId === a.tile) { delete a.embarkOrder;delete a.boardingNotice;a.path = []; a.target = null; a.structureTarget = null; a.order = 'hold'; if(source==='player')markPlayerOverride(s,a); return { ok: true }; }
  const path = findPath(routeView(s,owner), a.tile, targetId, owner, false, avoid);
  if (!path.length) return { ok: false, error: 'No legal route. Neutral borders require an alliance or a declaration of war.' };
  delete a.embarkOrder;delete a.boardingNotice;
  a.path = path; a.target = targetId; a.structureTarget = null; a.order = order;
  if(source==='player')markPlayerOverride(s,a);
  return { ok: true, path };
}
export function mergeArmies(s, owner, id, source = 'player', generalId = undefined) {
  if (s.outcome) return { ok: false, error: 'This campaign has ended.' };
  const group = armiesOf(s, owner).filter(a => a.tile === id);
  if (group.length < 2) return { ok: false, error: 'Bring two armies to the same tile first.' };
  const commands=[...new Set(group.map(a=>a.commandId).filter(Boolean))];
  const chosen=generalId===undefined?(commands.length===1?commands[0]:null):s.commanders?.roster.find(g=>g.owner===owner&&g.id===generalId)?.commandId;
  if(commands.length>1&&!commands.includes(chosen))return {ok:false,error:'Choose the commanding general before combining these armies.',chooseCommander:true};
  if(generalId!==undefined&&!commands.includes(chosen))return {ok:false,error:'Choose a general already commanding one of these armies.'};
  if(group.some(a=>a.embarkOrder))return {ok:false,error:'Cancel boarding before combining armies.'};
  const base = group[0];
  if(!group.every(a=>a.scout))delete base.scout;
  for(const x of allArmies(s))if(commands.includes(x.commandId)&&x.commandId!==chosen){delete x.commandId;x.path=[];x.target=null;x.order=x.embarkedFleetId?'embarked':'hold';x.structureTarget=null;delete x.embarkOrder;markPlayerOverride(s,x);}
  if(chosen)base.commandId=chosen;
  base.movementSpent=Math.max(...group.map(a=>a.movementTurn===s.turn?a.movementSpent||0:0));base.movementTurn=s.turn;
  if(group.some(a=>a.resolvedTurn===s.turn))base.resolvedTurn=s.turn;
  base.commandBaseline=group.reduce((n,a)=>n+(a.commandBaseline||sizeOf(a)),0);
  if(group.some(a=>a.playerOverride===`${s.turn}:${owner}`)||source==='player')markPlayerOverride(s,base);
  for (const a of group.slice(1)) { for (const u of Object.keys(UNITS)) base.units[u] = (base.units[u]||0) + (a.units[u]||0); s.armies = s.armies.filter(x => x !== a); for (const p of s.intrigue?.plans || []) if (p.assignedArmies.includes(a.id)) p.assignedArmies = [...new Set(p.assignedArmies.map(id => id === a.id ? base.id : id))]; }
  base.path = []; base.order = 'hold'; base.target = null; base.structureTarget = null; syncCommanders(s); return { ok: true };
}
export function splitArmy(s, owner, armyId, source = 'player') {
  if (s.outcome) return { ok: false, error: 'This campaign has ended.' };
  const a = s.armies.find(a => a.id === armyId && a.owner === owner);
  if (!a || sizeOf(a) < 12) return { ok: false, error: 'At least 12 soldiers are needed to split an army.' };
  if(a.embarkOrder)return {ok:false,error:'Cancel boarding before splitting this army.'};
  const b = { ...a, id: `army-${s.nextId++}`, units: {}, path: [], target: null, order: 'hold' };
  for (const u of Object.keys(UNITS)) { b.units[u] = Math.floor((a.units[u]||0) / 2); a.units[u] = (a.units[u]||0) - b.units[u]; }
  a.path = []; a.order = 'hold'; a.target = null; a.structureTarget = null; b.structureTarget = null; s.armies.push(b); const baseline=a.commandBaseline||sizeOf(a)+sizeOf(b);b.commandBaseline=Math.floor(baseline/2);a.commandBaseline=baseline-b.commandBaseline; if(source==='player'){delete b.commandId;delete b.commandBonus;delete b.commandMove;markPlayerOverride(s,a);markPlayerOverride(s,b);} return { ok: true, armyId: b.id };
}
export function strength(a, defending = false, t = null) {
  let total = Object.entries(a.units).reduce((n, [type, count]) => n + count * (UNITS[type]?.[defending ? 'defense' : 'attack']||0), 0) * a.morale;
  if (defending && t) total *= protection(t) * (a.formation === 'defensive' ? 1.25 : 1) * (1 + fortificationDefense(t).wallBonus * .7 * familyCount(a,'ranged') / Math.max(1,sizeOf(a)));
  if (!defending && t?.terrain === 'plains') total *= 1 + Math.min(.25, familyCount(a,'mounted') / Math.max(1, sizeOf(a)));
  return total * (1+Math.max(0,Math.min(.25,a.commandBonus||0)));
}
function casualties(a, ratio) { inflict(a, Math.ceil(sizeOf(a)*ratio)); }
function retreat(s, a, from) {
  const tiles = neighbors(s, from).filter(t => canEnter(s, a.owner, t) && t.id !== a.tile && !s.armies.some(e => e.tile === t.id && atWar(s, e.owner, a.owner)));
  tiles.sort((x, y) => Number(y.owner === a.owner) - Number(x.owner === a.owner));
  if (tiles[0]) { a.tile = tiles[0].id; a.path = []; a.order = 'hold'; a.structureTarget = null; a.target = null; a.morale = Math.max(.1,a.morale-.04); }
  else casualties(a, .6);
}
function battle(s,attacker,defender,t,{amphibious=false}={}) {
  const event={id:s.nextId++,turn:s.turn,attacker:attacker.owner,defender:defender.owner,attackerArmyId:attacker.id,defenderArmyId:defender.id,attackerArmyName:attacker.name||attacker.id,defenderArmyName:defender.name||defender.id,tile:t.id,from:attacker.tile,action:'battle',before:[sizeOf(attacker),sizeOf(defender)]};
  const from=s.tiles[attacker.tile];
  const result=resolveFieldBattle(attacker,defender,t,{roll:()=>random(s),riverCrossing:from.river!==t.river&&(from.river||t.river)&&!(buildingLevel(from,'road')>=2&&buildingLevel(t,'road')>=2),surrounded:[attacker,defender].map(a=>neighbors(s,s.tiles[a.tile]).filter(n=>canEnter(s,a.owner,n)&&!s.armies.some(e=>e.tile===n.id&&atWar(s,e.owner,a.owner))).length===0)});
  const loser=result.loser===0?attacker:defender;
  const retreatFrom=loser.tile;
  if(sizeOf(loser)>0&&!(amphibious&&loser===attacker))retreat(s,loser,s.tiles[loser.tile]);
  if(loser===attacker){attacker.path=[];attacker.order='hold';attacker.structureTarget=null;attacker.target=null;}
  Object.assign(event,result,{winner:result.winner===0?attacker.owner:defender.owner,after:[sizeOf(attacker),sizeOf(defender)],retreat:sizeOf(loser)>0&&loser.tile!==retreatFrom?loser.tile:null,retreatOwner:loser.owner});
  event.casualties=[attacker,defender].map((a,i)=>Object.fromEntries(Object.entries(event.composition[i]).map(([id,n])=>[id,n-(a.units[id]||0)])));
  s.militaryEvents.push(event); refreshKnowledge(s);
  if(!s.projectionOnly){
    const winner=event.winner,losing=winner===attacker.owner?defender.owner:attacker.owner;
    for(const [a,b]of [[winner,losing],[losing,winner]])changeRelation(s,a,b,{respect:3},'Faced this rival in battle.');
    emotionalEvent(s,losing,winner,'defeat',{key:`battle:${event.id}`,scale:Math.min(2,Math.max(.25,event.before.reduce((a,b)=>a+b,0)/160)),text:`Defeated our army at ${t.name||t.id}.`});
    emotionalEvent(s,winner,losing,'victory',{key:`battle:${event.id}`,text:`Faced a rival in battle at ${t.name||t.id}.`});
    for(const ally of s.kingdoms.filter(k=>![winner,losing].includes(k.id)&&treaty(s,k.id,winner,'alliance')&&atWar(s,k.id,losing))){
      const home=settlements(s,ally.id).find(t=>t.capital===ally.id);
      const saved=home&&distance(home,t)<=2&&event.before.reduce((a,b)=>a+b,0)>=120;
      if(saved)emotionalEvent(s,ally.id,winner,'rescue',{key:`rescue:${s.turn}`,text:`Broke the enemy army threatening our capital, ${home.name||home.id}.`});
    }
  }
  log(s,`${kingdom(s,event.winner).name} wins at ${t.name||t.id}; ${sizeOf(loser)===0?'the opposing army is destroyed':result.routed?'the opposing line routs':'the opposing line withdraws'}.`,'battle',{audience:s.kingdoms.filter(k=>[event.attacker,event.defender].includes(k.id)||s.fog?.houses[k.id]?.battles.includes(event.id)).map(k=>k.id)});
  if(result.winner===0&&sizeOf(attacker)>0&&t.owner!==attacker.owner){
    const damage=damageFortifications(t,siegePower(attacker,t,{assault:true}));
    if(damage)event.phases[0].notes.push(`Successful assault damages fortifications by ${damage}.`);
  }
  s.armies=s.armies.filter(a=>sizeOf(a)>0);
  return result;
}
// Read-only estimates use the actual clash + retreat resolver, with isolated
// armies, event lists and RNG. Nothing is read from or written to campaign RNG.
export function projectedBattleLosses(s,armyId,targetId) {
  const attacker=s.armies.find(a=>a.id===armyId&&!a.remembered&&sizeOf(a)>0),t=s.tiles[targetId];
  if(!attacker||!t||t.fog&&t.fog!=='visible'||s.knowledgeView&&s.knowledgeView!==attacker.owner)return null;
  const enemies=s.armies.filter(a=>!a.remembered&&a.tile===targetId&&sizeOf(a)>0&&atWar(s,attacker.owner,a.owner));
  const defender=enemies[0];
  const fortifications=fortificationDefense(t);
  if(!defender){
    if(!t.owner||!atWar(s,attacker.owner,t.owner)||!['city','town','fort','watchtower'].includes(t.building)||attacker.tile!==targetId&&!findPath(s,attacker.tile,targetId,attacker.owner).length)return null;
    return {kind:'capture',enemyOwner:t.owner,fortifications,yours:{low:0,high:0},theirs:{low:0,high:0}};
  }
  const path=attacker.tile===targetId?[]:findPath(s,attacker.tile,targetId,attacker.owner);
  if(attacker.tile!==targetId&&!path.length)return null;
  const approach=path.length>1?path.at(-2):attacker.tile;
  const before=[sizeOf(attacker),sizeOf(defender)];
  const general=attacker.commandId&&generalForArmy(s,attacker);
  const quality=Number.isInteger(general?.quality)&&GENERAL_QUALITIES[general.quality]?general.quality:-1;
  // Scouting uncertainty is additional to the variation of the actual clash.
  // Preserve both tails if the sample includes a rout. Never reveal the RNG.
  const margin=[.21,.16,.12,.08,.045,.015][quality+1];
  const command={name:quality<0?null:general.name,grade:GENERAL_QUALITIES[quality]?.name||'No general',quality,margin};
  const seeds=Array.from({length:32},(_,i)=>Math.imul(i+1,0x9e3779b1)>>>0);
  let samples=[[],[]],support=0;
  const observed=s.armies.filter(a=>!a.remembered&&(a.owner===attacker.owner||!s.tiles[a.tile]?.fog||s.tiles[a.tile].fog==='visible'));
  if(s.offlineBattles?.enabled&&!s.controllers&&!s.sequential&&!s.online&&!s.network){
    const advancing={...attacker,tile:approach};
    const view={...s,armies:observed.map(a=>a===attacker?advancing:a)};
    ({samples,support}=automaticLossSamples(view,advancing,defender,t,seeds));
  }else{
    for(const rng of seeds){
      // The field resolver mutates only the two engaged armies and the site.
      const a={...attacker,units:{...attacker.units},tile:approach},d={...defender,units:{...defender.units}};
      const simulation={...s,projectionOnly:true,armies:observed.map(x=>x===attacker?a:x===defender?d:x),events:[],militaryEvents:[],rng};
      battle(simulation,a,d,structuredClone(t));
      [a,d].forEach((x,side)=>samples[side].push(before[side]-sizeOf(x)));
    }
  }
  const ranges=samples.map((values,side)=>{
    const low=Math.min(...values),high=Math.max(...values),count=before[side];
    const padding=Math.ceil(margin*count);
    return {low:Math.max(0,low-padding),high:Math.min(count,high+padding)};
  });
  return {kind:'battle',fortifications,attackerId:armyId,defenderId:defender.id,enemyOwner:defender.owner,
    yours:ranges[0],theirs:ranges[1],command,before,support,multipleDefenders:enemies.length>1};
}
export function capture(s, a, t) {
  if (!t.owner || t.owner === a.owner || !atWar(s, a.owner, t.owner)) return true;
  if (!sizeOf(a) || s.armies.some(e=>e.tile===t.id&&sizeOf(e)>0&&atWar(s,a.owner,e.owner))) return false;
  if (['city', 'town', 'fort', 'watchtower'].includes(t.building)) {
    const previous = t.owner;
    emotionalEvent(s,previous,a.owner,t.capital===previous?'capitalLost':'defeat',{key:`capture:${t.id}:${s.turn}`,text:`Captured ${t.name||t.id}${t.capital===previous?', our capital':''}.`});
    s.militaryEvents.push({ id: s.nextId++, turn: s.turn, attacker: a.owner, defender: previous, tile: t.id, from: a.tile, action: 'capture', winner: a.owner, troopLosses:[0,0] });
    changeRelation(s, previous, a.owner, { opinion: -15, grievance: 20, aggression: 12 }, `${t.name || 'A settlement'} was captured.`);
    t.owner = a.owner; t.project = null; t.siege = null;
    log(s, `${kingdom(s, a.owner).name} captures ${t.name || 'a fort'} from ${kingdom(s, previous).name}.`, 'war', {audience:[a.owner,previous]});
    remember(s, previous, `${kingdom(s, a.owner).name} captured ${t.name || t.id}.`, 10);
    rebuildTerritory(s);
  } else { t.owner = a.owner; t.project = null; t.siege = null; }
  return true;
}
// The army remains cargo until it wins an actual landing. Ships never capture land.
export function resolveAmphibiousLanding(s,a,targetId) {
  const t=s.tiles[targetId];if(!canEnter(s,a.owner,t))return false;
  const enemy=s.armies.find(e=>e.tile===targetId&&sizeOf(e)>0&&atWar(s,a.owner,e.owner));
  if(enemy){const result=battle(s,a,enemy,t,{amphibious:true});if(result.winner!==0||!sizeOf(a))return false;}
  if(s.armies.some(e=>e.tile===targetId&&sizeOf(e)>0&&atWar(s,a.owner,e.owner)))return false;
  if(!capture(s,a,t))return false;
  a.tile=targetId;a.path=[];a.target=null;a.structureTarget=null;a.order='hold';a.resolvedTurn=s.turn;a.movementTurn=s.turn;a.movementSpent=effectiveArmySpeed(s,a);return true;
}
export function zoneOfControl(s, a, t) {
  return neighbors(s, t).some(n => s.armies.some(e => e.tile === n.id && sizeOf(e)>0 && atWar(s, a.owner, e.owner)));
}
export function resolveMovement(s, owner = null) {
  if(pendingEncounter(s))return {paused:true};
  syncCommanders(s);
  // Stable, alternating initiative avoids one house always moving first.
  const armies = s.armies.filter(a=>!owner||a.owner===owner).sort((a, b) => a.id.localeCompare(b.id));
  if (s.turn % 2 === 0) armies.reverse();
  for (const a of armies) {
    if (!s.armies.includes(a) || sizeOf(a) === 0 || a.resolvedTurn===s.turn) continue;
    if(a.embarkOrder&&!revalidateBoardingOrder(s,a))continue;
    a.resolvedTurn=s.turn;
    if(a.movementTurn!==s.turn){a.movementTurn=s.turn;a.movementSpent=0;}
    if(a.order==='ranged'){resolveLandNavalAttack(s,a);continue;}
    if(a.embarkOrder&&!a.path.length){resolveArmyBoarding(s,a);continue;}
    if (a.structureTarget) {
      const t = s.tiles[a.target];
      if (!visionTiles(s,a.owner).has(a.target)||structureAttackCheck(s,a,t,a.structureTarget,a.order)) { a.path=[]; a.target=null; a.structureTarget=null; a.order='hold'; }
      else if (a.order === 'bombard' || a.tile === a.target) {
        const enemy = s.armies.find(e => e.tile === t.id && sizeOf(e) > 0 && atWar(s,a.owner,e.owner));
        if (enemy && a.order === 'attack') {
          const encounter=interceptOfflineEncounter(s,a,enemy,t,{kind:'structure',attackerId:a.id,targetId:t.id,from:a.tile});
          if(encounter){if(encounter.paused)return {paused:true};continue;}
          const result=battle(s,a,enemy,t);
          if(result.winner===0&&sizeOf(a)&&['city','town','fort','watchtower'].includes(t.building)&&capture(s,a,t)){a.path=[];a.target=null;a.structureTarget=null;a.order='hold';}
        }
        else damageStructure(s,a,t,a.structureTarget,a.order);
        a.movementSpent=effectiveArmySpeed(s,a);continue;
      }
    }
    const startingBudget = movementBudget(s,a);
    let budget = startingBudget;
    let encounterHandled = false;
    while (a.path.length && budget > 0) {
      const t = s.tiles[a.path[0]], from = s.tiles[a.tile];
      const exiting = from.owner && !canEnter(s, a.owner, from) && s.tiles[a.target]?.owner !== from.owner && t?.owner === from.owner;
      if ((!canEnter(s, a.owner, t) && !exiting) || !t || distance(from, t) !== 1) { a.path = []; break; }
      // A slow siege stack can spend its entire turn crossing one costly edge.
      const cost = moveCost(from, t); if (!canSpendMovement(cost,budget,startingBudget)) break;
      const occupy=['city','town','fort','watchtower'].includes(t.building);
      const structureAttack=a.structureTarget&&a.target===t.id;
      const enemy = s.armies.find(e => e.tile === t.id && sizeOf(e)>0 && atWar(s, a.owner, e.owner));
      if (enemy) {
        a.movementSpent=effectiveArmySpeed(s,a);
        const encounter=interceptOfflineEncounter(s,a,enemy,t,{kind:'move',attackerId:a.id,targetId:t.id,from:a.tile});
        if(encounter){if(encounter.paused)return {paused:true};encounterHandled=true;break;}
        const result=battle(s,a,enemy,t);
        // Occupy in this resolution only after every hostile army has left. A
        // trapped or second defender still contests the tile, regardless of HP.
        if(result.winner!==0||!sizeOf(a)||s.armies.some(e=>e.tile===t.id&&sizeOf(e)>0&&atWar(s,a.owner,e.owner)))break;
        if((occupy||!structureAttack)&&!capture(s,a,t))break;
        a.tile=t.id;a.path.shift();refreshKnowledge(s);
        if(occupy&&structureAttack){a.structureTarget=null;a.target=null;a.path=[];}
        break;
      }
      if ((occupy || !structureAttack) && !capture(s, a, t)) break;
      if(occupy&&t.owner===a.owner&&structureAttack)a.structureTarget=null;
      a.tile = t.id; a.path.shift(); budget -= cost; a.movementSpent=Math.min(effectiveArmySpeed(s,a),(a.movementSpent||0)+cost); refreshKnowledge(s);
      if (zoneOfControl(s, a, t)) break;
    }
    if(encounterHandled)continue;
    if (a.structureTarget && a.tile === a.target) damageStructure(s,a,s.tiles[a.target],a.structureTarget,a.order);
    if (!a.path.length && !a.structureTarget) { a.order = 'hold'; a.target = null; }
    if(a.embarkOrder)resolveArmyBoarding(s,a);
    a.morale = Math.min(1, a.morale + .04);
  }
  s.armies = s.armies.filter(a => sizeOf(a) > 0);
  s.militaryEvents = s.militaryEvents.slice(-100);
}

export function economyProjection(s, owner) {
  if(s.knowledgeView===owner&&s.ownAccounting)return structuredClone(s.ownAccounting.economy);
  // Take one local inventory per forecast. Construction and ownership can
  // change within a turn, so no tile or balance survives the call.
  const owned=[],centres=[];
  for(const id of worldTileKeys(s)){
    const tile=s.tiles[id];
    if(tile.owner===owner)owned.push(tile);
    if(tile.building==='city'||tile.building==='town')centres.push(tile);
  }
  const k=kingdom(s,owner),{income,gross,stalls}=productionPlan(s,owner,owned);
  const towns=centres.filter(t=>t.owner===owner);
  for(const t of owned)if(t.building)income.gold--;
  income.gold -= spyUpkeep(s, owner) + generalUpkeep(s,owner);
  income.gold += Math.floor(k.population * ({ low: .08, medium: .17, high: .28 }[k.tax]));
  const food=foodAccounting(s,owner,gross.food,owned);
  income.food=food.net;
  for (const a of militaryArmiesOf(s, owner)) { income.gold -= Math.ceil((sizeOf(a)+familyCount(a,'mounted')+familyCount(a,'siege')*2) / 9); }
  const crew=(s.fleets||[]).filter(f=>f.owner===owner).reduce((n,f)=>n+f.ships.reduce((m,v)=>m+v.crew,0),0)+(s.shipQueues||[]).filter(q=>q.owner===owner).reduce((n,q)=>n+SHIPS[q.type].crew,0);
  income.gold-=Math.ceil(crew/9);
  // Each connected pair pays once to each eligible kingdom, never per path tile.
  const partners = centres.filter(t => t.owner === owner || (treaty(s, owner, t.owner, 'trade') && !tradeBlocked(s, owner, t.owner)));
  const seen = new Set(); let routes = 0;
  for (const a of towns) for (const b of partners) {
    const key = pair(a.id, b.id);
    if (a.id === b.id || seen.has(key) || !a.road || !b.road) continue;
    seen.add(key);
    const route=findPath(s,a.id,b.id,owner,true);
    if (route.length) { const quality=Math.min(buildingLevel(a,'road'),...route.map(id=>buildingLevel(s.tiles[id],'road')));income.gold += (quality-1)*4; income.gold += (b.owner === owner ? 6 : 10) + buildingLevel(a,'market')*2 + buildingLevel(a,'merchantGuild')*3; routes++; }
  }
  return { income, gross, stalls, routes, food };
}
// Forecast completed construction, using the same calculation as resolution.
export function populationProjection(s, owner) {
  if(s.knowledgeView===owner&&s.ownAccounting?.population)return structuredClone(s.ownAccounting.population);
  let projected=s;
  if(worldTiles(s).some(t=>t.project?.owner===owner&&t.project.remaining===1)){
    // Forecasting construction changes ownership on the grid and may
    // modify levels and damage on completed sites. Keep those changes local
    // without duplicating every House's correspondence and exploration.
    projected={...s,tiles:{}};
    for(const t of worldTiles(s)){
      if(t.project&&t.project.owner===t.owner&&t.project.remaining===1){
        const site=structuredClone(t);
        completeConstruction(site);
        projected.tiles[t.id]=site;
      }else projected.tiles[t.id]={...t};
    }
    rebuildTerritory(projected);
  }
  return {...calculatePopulationChange(projected,owner,economyProjection(projected,owner).income),capacity:populationCapacity(s,owner),nextCapacity:populationCapacity(projected,owner)};
}
export function resolveEconomy(s) {
  for (const t of worldTiles(s)) if (t.project) {
    if (t.project.owner !== t.owner) { t.project = null; continue; }
    if (--t.project.remaining <= 0) {
      const name=buildingSpec(t.project.type,t.project.level||1).name;
      recordStrategyAction(s,t.owner,{kind:'complete',tile:t.id,building:t.project.type,level:t.project.level||1});
      completeConstruction(t);
      if(isHumanHouse(s,t.owner))log(s,`${name} completed at ${t.name||t.id}.`,'economy',{audience:[t.owner]});
    }
  }
  rebuildTerritory(s);resolveShipConstruction(s);
  for (const k of s.kingdoms) {
    if (!alive(s, k.id)) continue;
    const { income } = economyProjection(s, k.id);
    const population=calculatePopulationChange(s,k.id,income);
    for (const r of RESOURCES) k.resources[r] = Math.min(Math.max(k.resources[r],storageCapacity(s,k.id,r)), k.resources[r]+income[r]);
    const deficit = population.shortage;
    if (deficit) {
      const protection=worldTiles(s).some(t=>t.owner===k.id&&buildingLevel(t,'greatGranary'))?.5:1;
      for (const a of militaryArmiesOf(s, k.id)) {casualties(a, .06*protection);a.morale=Math.max(.1,a.morale-.12*protection);}
      k.happiness = population.happinessAfter; k.population = population.nextPopulation;
      if (isHumanHouse(s,k.id)) log(s, `${k.name}: Food or gold ran out. Soldiers deserted and population fell.`, 'economy',{audience:[k.id]});
    } else {
      k.happiness = population.happinessAfter; k.population = population.nextPopulation;
    }
    for (const r of RESOURCES) k.resources[r] = Math.max(0, Math.min(99999, k.resources[r]));
    k.commands = commandLimit(s, k.id, s.turn+1);
  }
  s.armies = s.armies.filter(a => sizeOf(a) > 0);
  for(const f of s.fleets||[])syncCargo(f);
}

export function strategicThreat(s, owner, t) {
  s=knowledgeView(s,owner);
  return s.armies.reduce((value, a) => value + (a.owner === owner ? -1 : atWar(s, a.owner, owner) ? 1 : 0) * strength(a) / (1 + distance(t, s.tiles[a.tile])), 0);
}
export function strategyTurn(s, onProgress) { return runStrategyTurn(s, onProgress); }
export function checkVictory(s) {
  if(s.phase==='founding')return;
  if (!s.controllers && !alive(s, PLAYER)) { s.outcome={won:false,reason:'Your last settlement has fallen. Your house survives in the chronicles.'}; return; }
  const houses=s.controllers?s.kingdoms.filter(k=>alive(s,k.id)).map(k=>k.id):[PLAYER];
  s.crownProgress ||= {};
  for(const actor of houses){
    const cities=settlements(s),owned=settlements(s,actor),rivals=s.kingdoms.filter(k=>k.id!==actor&&alive(s,k.id));
    const allies=rivals.filter(k=>treaty(s,actor,k.id,'alliance')||treaty(s,actor,k.id,'vassalage')).map(k=>k.id);
    const progress=s.controllers?(s.crownProgress[actor]||0):s.diplomaticTurns;
    const next=allies.length>rivals.length/2&&allies.length>0?Math.min(3,progress+1):0;
    s.crownProgress[actor]=next;if(actor===PLAYER)s.diplomaticTurns=next;
    const conquest=owned.length>=Math.ceil(cities.length*.6),accord=next>=3;
    if(!s.outcome&&(conquest||accord))s.outcome={won:actor===PLAYER||allies.includes(PLAYER),winnerHouseId:actor,coalition:accord?[actor,...allies]:[actor],reason:s.controllers?`${kingdom(s,actor).name} claims the crown through ${accord?'the Crown Accord':'territorial dominance'}.${accord?` Allied victors: ${allies.map(id=>kingdom(s,id).name).join(', ')}.`:''}`:conquest?'Conquest: your banners fly above at least 60% of all settlements.':'The Crown Accord: a majority of surviving houses recognizes your leadership for three turns.'};
  }
}

export function parseSave(raw) {
  if (typeof raw !== 'string' || raw.length > SAVE_LIMIT) throw new Error('Save is too large or unreadable.');
  const s = JSON.parse(raw);
  delete s.knowledgeView; delete s.projectionOnly; delete s.ownAccounting; delete s.lastSeenArmies; delete s.lastSeenFleets;
  const number = (n, min = 0, max = 100000) => Number.isFinite(n) && n >= min && n <= max;
  if (![1, 2, SAVE_VERSION].includes(s?.version) || !WORLD_SIZES[s.kingdoms?.length] || ![WORLD_SIZES[s.kingdoms.length],LEGACY_WORLD_SIZES[s.kingdoms.length]].some(size=>s.width===size.width&&s.height===size.height) || !!s.controllers && s.kingdoms.length !== 6 || !Number.isInteger(s.turn) || !number(s.turn, s.phase==='founding'?0:1) || !number(s.rng, 0, 4294967295) || !number(s.nextId, 1) || !s.tiles || Object.keys(s.tiles).length !== s.width*s.height || !Array.isArray(s.kingdoms) || new Set(s.kingdoms.map(k=>k?.id)).size !== s.kingdoms.length) throw new Error('Unsupported or damaged campaign save.');
  validateDifficulty(s);validateSequential(s);
  for(const field of ['roundPrepared','roundFinished'])if(s[field]!==undefined&&(!Number.isInteger(s[field])||s[field]<0||s[field]>s.turn))throw new Error('Damaged round accounting.');
  const oldVersion=s.version;
  if(oldVersion<3) migrateEconomy(s);
  for (const h of CAMPAIGN_HOUSES.slice(0,s.kingdoms.length)) {
    const k = kingdom(s, h.id);
    if (!k || !RESOURCES.every(r => number(k.resources?.[r])) || !['low', 'medium', 'high'].includes(k.tax) || !number(k.population) || !number(k.commands, 0, 8) || !number(k.happiness, 0, 100) || !Array.isArray(k.memories) || k.memories.length > 30 || k.memories.some(m => typeof m.text !== 'string' || m.text.length > 1000 || !number(m.turn) || !number(m.importance, 0, 10)) || typeof k.memorySummary !== 'string' || k.memorySummary.length > 900) throw new Error('Damaged kingdom data.');
    for (const other of CAMPAIGN_HOUSES.slice(0,s.kingdoms.length).filter(o => o.id !== h.id)) if (!number(k.relations?.[other.id]?.opinion, -100, 100) || !number(k.relations?.[other.id]?.trust, -100, 100)) throw new Error('Damaged diplomacy data.');
    Object.assign(k, h); // Presentation/personality comes from trusted content, not save strings.
  }
  for (let r = 0; r < s.height; r++) for (let q = 0; q < s.width; q++) {
    const t = s.tiles[tileId(q, r)];
    if (!t || t.id !== tileId(q, r) || t.q !== q || t.r !== r || !Object.hasOwn(TERRAINS, t.terrain) || (t.owner && !kingdom(s, t.owner)) || (t.building && (!Object.hasOwn(BUILDINGS,t.building)||BUILDINGS[t.building].settlement||['road','wall'].includes(t.building))) || !number(t.walls, 0, 180)) throw new Error('Damaged map data.');
    if (t.project && (!Object.hasOwn(BUILDINGS, t.project.type) || !number(t.project.remaining, 1, 8) || !kingdom(s, t.project.owner))) throw new Error('Damaged construction data.');
  }
  if (!Array.isArray(s.armies) || s.armies.length > 500 || new Set(s.armies.map(a => a.id)).size !== s.armies.length) throw new Error('Damaged army data.');
  for (const a of s.armies) if (!kingdom(s, a.owner) || !s.tiles[a.tile] || !number(a.morale, .1, 1) || !Object.keys(UNITS).every(u => Number.isInteger(a.units?.[u]) && number(a.units[u])) || !Array.isArray(a.path) || a.path.length > s.width*s.height || a.path.some(id => !s.tiles[id])) throw new Error('Damaged army orders.');
  for (const list of ['treaties', 'pledges', 'wars', 'events']) if (!Array.isArray(s[list]) || s[list].length > 1000) throw new Error('Damaged campaign history.');
  for (const t of s.treaties) if (!['alliance', 'peace', 'trade', 'vassalage', 'non-aggression', 'access', 'embargo', 'recurring'].includes(t.type) || t.parties?.length !== 2 || t.parties.some(id => !kingdom(s, id)) || !number(t.expires)) throw new Error('Damaged treaty data.');
  for (const p of s.pledges) if (!kingdom(s, p.debtor) || !kingdom(s, p.creditor) || !p.intent || !INTENT_TYPES.includes(p.intent.type) || !number(p.intent.giveAmount, 0, 1000) || !RESOURCES.includes(p.intent.giveResource) || !number(p.deadline) || !number(p.created) || !number(p.held, 0, 2) || !['pending', 'fulfilled', 'broken', 'released'].includes(p.status)) throw new Error('Damaged pledge data.');
  for(const p of s.pledges)if(p.resolvedTurn!==undefined&&(!Number.isSafeInteger(p.resolvedTurn)||p.resolvedTurn<p.created||p.resolvedTurn>s.turn||!['fulfilled','broken'].includes(p.status)))throw new Error('Damaged pledge resolution date.');
  for(const p of s.pledges)if(p.pendingWarParties!==undefined&&(!Array.isArray(p.pendingWarParties)||p.pendingWarParties.length>2||new Set(p.pendingWarParties).size!==p.pendingWarParties.length||p.intent.type!=='JOINT_WAR'||!kingdom(s,p.intent.targetId)||p.pendingWarParties.some(id=>![p.debtor,p.creditor].includes(id))))throw new Error('Damaged pending war commitment.');
  if (s.outcome && (typeof s.outcome.won !== 'boolean' || typeof s.outcome.reason !== 'string')) throw new Error('Damaged result.');
  if (!Array.isArray(s.militaryEvents) || s.militaryEvents.length > 100 || s.militaryEvents.some(e => !kingdom(s, e.attacker) || !kingdom(s, e.defender) || !number(e.turn) || !s.tiles[e.tile])) throw new Error('Damaged military history.');
  if (!s.conversations || typeof s.conversations !== 'object' || !number(s.diplomaticTurns, 0, 3)) throw new Error('Damaged campaign data.');
  for (const history of Object.values(s.conversations)) if (!Array.isArray(history) || history.length > 60 || history.some(m => typeof m.text !== 'string' || m.text.length > 2000 || !['player', 'ruler', 'council'].includes(m.role))) throw new Error('Damaged conversation data.');
  if (oldVersion === 1) initializeLiving(s);
  s.version=SAVE_VERSION;
  migrateTradePackages(s);
  validateNaval(s,{loading:true});validateCommanders(s);
  restoreCast(s); validateConvictions(s); validateRepairs(s);
  validateLivingSave(s); validateCouncilSave(s); validateFormalProposals(s);
  validateEmotions(s); validateMarriage(s); validateCourtIntelligence(s);
  validateFoundingSave(s); validateOpening(s);
  if(s.worldGeneration&&(!Object.hasOwn(MAP_PROFILES,s.mapProfile)||!Number.isInteger(s.seed)||!Number.isInteger(s.generation?.attempt)||s.generation.attempt<0||s.generation.attempt>=96))throw new Error('Damaged regional world metadata.');
  validateExpansion(s);
  validateStrategySave(s);
  validateStructures(s);
  validatePlans(s); validateCooperation(s); validateVassals(s); validateEspionage(s); validatePolitics(s); validateFog(s); validateWarBaselines(s); validateKingdomDevelopments(s);
  validateOfflineBattles(s);
  return s;
}
