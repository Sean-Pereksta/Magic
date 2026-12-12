// The four sprite families remain the asset keys. Combat, arena layouts,
// colors and signatures belong to the chapter, not to the loaded sprite.
function guardian(name, bossId, color, lesson, deck, stages, moves, health) {
  return { name, bossId, color, lesson, deck, stages, moves, health };
}
export const CHAPTER_GUARDIANS = {
  countryside: guardian("Thornbound Beast", "warBeast", "#bdda6b", "Leap the thorns and light the vineyard beacon", "cart", [
    ["Wild Hedgerow", "hedge", "charge", "slam"],
    ["The Broken Fence", "hedge", "targetedLeap", "shockwave", "charge"],
    ["Briar Rush", "hedge", "dashCombo", "targetedLeap", "arcVolley"],
  ], ["pursue","retreat","enragedChase"], 12),
  sea: guardian("Leviathan of the Deep", "pitLord", "#71e4ff", "Ride the boats and light their beacons above the waves", "boat", [
    ["First Swell", "breaker", "slam", "shockwave"],
    ["Cross Current", "breaker", "targetedLeap", "radial", "slam"],
    ["High Tide", "breaker", "dashCombo", "sweep", "targetedLeap"],
  ], ["wallToWall","pursue","retreat"], 14),
  desert: guardian("The Pit Lord", "pitLord", "#ff9a52", "Leave the marked sand before it erupts", "dune", [
    ["Ember Wake", "fissures", "slam", "fireVolley"],
    ["Molten Crown", "fissures", "targetedLeap", "fallingFire", "slam"],
    ["The Abyss Opens", "fissures", "fireEruption", "movingHazard", "dashCombo"],
  ], ["pursue","wallToWall","enragedChase"], 16),
  jordan: guardian("Flood Warden", "templeJudge", "#57ead4", "Climb onto the logs as the flood rises", "log", [
    ["Broken Dam", "deluge", "sweep", "targetCircle"],
    ["Falling Water", "deluge", "orbVolley", "fallingLight", "sweep"],
    ["Undertow", "deluge", "breaker", "targetCircle", "radial"],
  ], ["hover","platformShift","retreat"], 16),
  city: guardian("Iron Centurion", "warBeast", "#ffb885", "Slip between the falling iron gates", "lift", [
    ["On Patrol", "portcullis", "charge", "arcVolley"],
    ["The Barricade", "portcullis", "dashCombo", "sweep", "slam"],
    ["Last Stand", "portcullis", "targetedLeap", "fallingDebris", "charge"],
  ], ["pursue","wallToWall","retreat"], 17),
  catacombs: guardian("The Forgotten Keeper", "templeJudge", "#bd9aff", "Read the shifting seals before the crypt closes", "seal", [
    ["Buried Vault", "crypt", "orbVolley", "targetCircle"],
    ["The Unseen Door", "crypt", "judgmentLanes", "fallingDebris", "sweep"],
    ["The Last Seal", "crypt", "alternatingSafeZones", "radial", "targetCircle"],
  ], ["hover","platformShift","retreat"], 18),
  mountains: guardian("The Crag Colossus", "pitLord", "#9bdeff", "Hold jump in the updrafts to climb above the rockfall", "crag", [
    ["Loose Stone", "avalanche", "slam", "fallingDebris"],
    ["North Wind", "avalanche", "targetedLeap", "shockwave", "arcVolley"],
    ["The Summit Falls", "avalanche", "dashCombo", "targetedLeap", "fallingDebris"],
  ], ["pursue","wallToWall","enragedChase"], 19),
  cedar: guardian("The Ancient Briar", "warBeast", "#8dea7a", "Run between the roots or escape into the branches", "bough", [
    ["Deep Roots", "thicket", "charge", "arcVolley"],
    ["The Living Wood", "thicket", "hedge", "targetedLeap", "shockwave"],
    ["Windfall", "thicket", "dashCombo", "slam", "sweep"],
  ], ["retreat","pursue","enragedChase"], 20),
  ruins: guardian("The Temple Judge", "templeJudge", "#ecc47f", "Dodge the orbiting seals from a turning platform", "wheel", [
    ["Scales of Stone", "orrery", "orbVolley", "judgmentLanes"],
    ["The High Court", "orrery", "alternatingSafeZones", "radial", "sweep"],
    ["Final Decree", "orrery", "judgmentLanes", "targetCircle", "fallingLight"],
  ], ["hover","platformShift","retreat"], 21),
  garden: guardian("The Shadow of Doubt", "celestialTrial", "#c1b2ff", "Follow the pool of moonlight through the shadows", "mist", [
    ["Stillness", "eclipse", "orbVolley", "sweep"],
    ["The Veil", "eclipse", "targetCircle", "alternatingSafeZones", "radial"],
    ["Before the Dawn", "eclipse", "dashCombo", "fallingLight", "orbVolley"],
  ], ["hover","platformShift","wallToWall"], 21),
  storm: guardian("The Storm Herald", "celestialTrial", "#9ebaff", "Move off the charged ledge before the strike", "cloud", [
    ["The First Flash", "conductor", "targetCircle", "orbVolley"],
    ["Twin Storms", "conductor", "radial", "fallingLight", "sweep"],
    ["Eye of the Storm", "conductor", "dashCombo", "judgmentLanes", "radial"],
  ], ["hover","platformShift","wallToWall"], 22),
  gates: guardian("The Celestial Trial", "celestialTrial", "#ffe497", "Light the beacons through waves, rockfall and lightning", "dawn", [
    ["Crossing the Waters", "breaker", "deluge", "orbVolley", "hedge"],
    ["Ascent to the Summit", "avalanche", "thicket", "orrery", "radial"],
    ["The Gates Open", "dawn", "conductor", "eclipse", "judgmentLanes"],
  ], ["hover","platformShift","wallToWall"], 24),
};

export function chapterDefinition(base, chapter, biome) {
  const spec = CHAPTER_GUARDIANS[chapter];
  if (!spec || spec.bossId !== base.id) return base;
  const phases = spec.stages.map(([name, ...attacks], index) => ({
    ...base.phases[index], name, attacks, index,
  }));
  const exposingAttacks = [...new Set([...base.exposingAttacks, ...phases.map(p => p.attacks[0])])];
  return { ...base, chapter, spec, name:spec.name, region:biome || base.region, health:spec.health,
    phases, exposingAttacks, movement:spec.moves };
}

// Sky decks are optional advantages. Even a player who skipped every
// traversal unlock has an unbroken floor and a route to the two low decks.
export function chapterArena(definition) {
  const { spec, region } = definition;
  const width = 1440, floorY = 468;
  const platforms = [{ x:0, y:floorY, w:width, h:530, kind:"ground", oneWay:false }];
  const movers = [];
  for (let index=0; index<4; index++) {
    const side = index%2 ? 1 : -1, edge = index===0 || index===3;
    const p = {
      id:"deck-"+index, x:120+index*328, y:edge?365:290, w:216, h:25, oneWay:true,
      kind:"moving", deck:spec.deck, phase:side>0?Math.PI:0, period:5, axis:"y", range:0,
    };
    switch(spec.deck) {
      case "cart": Object.assign(p,{ y:edge?393:356, axis:"x", range:40, period:4.2 }); break;
      case "boat": Object.assign(p,{ y:edge?362:335, range:18, period:3.6 }); break;
      case "dune": Object.assign(p,{ y:edge?364:331, range:edge?24:56, period:5.8 }); break;
      case "log": Object.assign(p,{ y:edge?361:341, axis:"x", range:48, period:4.4 }); break;
      case "lift": Object.assign(p,{ y:edge?355:303, range:edge?30:85, period:6.2 }); break;
      case "seal": Object.assign(p,{ y:edge?363:278, motion:"timed", period:6.5, activeDuration:3.9 }); break;
      case "crag": Object.assign(p,{ y:edge?354:234, range:edge?18:26 }); break;
      case "bough": Object.assign(p,{ motion:"pivot", angleRange:.19, length:p.w }); break;
      case "wheel": Object.assign(p,{ motion:"pivot", angleRange:.34, period:4.5, length:p.w }); break;
      case "mist": Object.assign(p,{ motion:"timed", period:5.9, timeOffset:index*.6, activeDuration:3.1 }); break;
      case "cloud": Object.assign(p,{ axis:"x", range:46, period:4.9 }); break;
      case "dawn": Object.assign(p,edge ? { range:18 } : { motion:"pivot", length:p.w, angleRange:.25 }); break;
    }
    if (["cart","boat","log"].includes(spec.deck)) p.vehicle=spec.deck;
    movers.push(p);
  }
  const props = definition.id==="warBeast" ? [335,1185].map(x=>({
    type:"breakableColumn", x, y:floorY-132, w:38, h:132, hp:1,
  })) : [];
  return {
    id:definition.chapter, region, width, left:0, right:width, top:-230, bottom:1000, floorY,
    spawn:{x:132,y:406}, bossSpawn:{x:796,y:floorY-definition.size.h-(definition.flying?142:0)},
    platforms, movers, props, height:1000,
    updrafts:["mountains","gates"].includes(definition.chapter) ? [350,1000] : [],
  };
}
