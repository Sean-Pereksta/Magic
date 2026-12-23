import { CAMPAIGN_HOUSES } from './data.mjs';
import { hash } from './world-hex.mjs';

// Only the assignment travels with the campaign. Both the game and the dialogue
// worker resolve names, motives and traits from this trusted, versioned roster.
const VERSION = 1;
const roster = new Map();
const houseTraits = ['aggression', 'honor', 'greed', 'ambition', 'paranoia'];

function add(houseId, key, role, principle, aim, fear, concession, redLine, forgiveness, voice, ruler, traits) {
  const house = CAMPAIGN_HOUSES.find(h => h.id === houseId);
  const choices = roster.get(houseId) || [];
  const changes = traits ? Object.fromEntries(houseTraits.map((field, i) => [field, traits[i]])) : {};
  choices.push(Object.freeze({
    ...house, ...changes, ruler: ruler || house.ruler, motto: ruler ? principle : house.motto,
    characterId: houseId + ':' + key, portraitIndex: choices.length, role,
    principle, aim, fear, concession, redLine, forgiveness, voice
  }));
  roster.set(houseId, choices);
}

// The first ruler of each House is its original ruler, with unchanged gameplay
// values. Alternate traits follow the field order in houseTraits above.
add('ashen', 'regent', 'envoy', 'The crown serves the realm.', 'Unite rival courts by consent.',
  'Being crowned by one faction alone.', 'A short mutual peace.', 'An ally demanding submission.',
  'A witnessed truce.', 'Ask what each side owes the realm.');
add('ashen', 'elin', 'envoy', 'Every seat deserves a hearing.', 'Keep smaller Houses independent.',
  'A neighbor swallowed by a great power.', 'Access for relief.', 'A bargain over an absent ally.',
  'Consult the injured House first.', 'Name the quietest party at the table.', 'Lady Elin', [.2, .91, .3, .61, .4]);
add('ashen', 'garrick', 'conqueror', 'A border lasts only if held.', 'Secure the roads to the crown.',
  'A front opening behind him.', 'Gold for passage.', 'A march through his lands without leave.',
  'Withdraw before bargaining.', 'Count marches and use terse commands.', 'Lord Garrick', [.85, .52, .4, .94, .58]);

add('wintermere', 'ysella', 'warden', 'An oath outlasts the winter.', 'Build a circle of reliable allies.',
  'Having to break her own word.', 'Time to settle a debt.', 'Denying a broken oath.',
  'Name the breach and keep a smaller promise.', 'Quote the original promise, then the date.');
add('wintermere', 'halden', 'steward', 'A full granary is a quiet winter.', 'Carry the northern towns through lean seasons.',
  'Trading away the last reserve.', 'Smaller installments.', 'A levy that empties the granaries.',
  'Replenish the stores before asking again.', 'Measure the cost in mouths fed and days left.', 'Steward Halden', [.16, .78, .66, .38, .67]);
add('wintermere', 'ilyra', 'marshal', 'Relief must arrive in time.', 'Keep a reserve ready for every ally.',
  'An isolated garrison left waiting.', 'Passage for relief forces.', 'A promised army that never comes.',
  'Send the first detachment early.', 'Ask where reinforcements will meet and when.', 'Marshal Ilyra', [.71, .89, .22, .68, .59]);

add('thornwall', 'cassian', 'builder', 'A wall shelters both sides of a pact.', 'Hold the approaches to his capital.',
  'A friendly column turning at his gates.', 'Stone for fortifications.', 'Unannounced troops near home.',
  'Move the force back and seek permission.', 'Describe the vulnerable approach before bargaining.');
add('thornwall', 'brina', 'builder', 'A sound gate buys time.', 'Fortify the smaller settlements first.',
  'A town falling while the capital prospers.', 'Tools for rebuilding.', 'Stripping a border garrison.',
  'Replace the missing guard.', 'Talk in repairs, materials and labor.', 'Dame Brina', [.31, .81, .42, .56, .84]);
add('thornwall', 'cedric', 'marshal', 'The shield belongs in front.', 'Earn command of a joint defense.',
  'A charge abandoned by his allies.', 'A brief defensive pact.', 'Deserting a shared front.',
  'Stand beside his troops in danger.', 'Praise courage by naming a concrete deed.', 'Sir Cedric', [.72, .92, .25, .74, .32]);

add('sunspire', 'dorian', 'merchant', 'A profitable peace endures.', 'Make his markets indispensable.',
  'Dependence on a single supplier.', 'A discount for reliable supply.', 'An embargo by a partner.',
  'Reopen trade on better terms.', 'Price the alternative before quoting his terms.');
add('sunspire', 'samira', 'envoy', 'Even a rival needs a way home.', 'Broker peace between trading rivals.',
  'A humiliated ally seeking revenge.', 'An unpublicized compromise.', 'Demanding public humiliation.',
  'Offer a face-saving concession.', 'Make the other side an author of the solution.', 'Lady Samira', [.21, .87, .56, .7, .47]);
add('sunspire', 'karim', 'admiral', 'No port thrives under a blockade.', 'Keep sea lanes open by force.',
  'A trapped fleet.', 'A short commercial pact.', 'Closing access after granting it.',
  'Restore passage first.', 'Ask which route remains open.', 'Prince Karim', [.74, .54, .7, .83, .51]);

add('vesper', 'nyra', 'spymaster', 'Good counsel prevents bloodshed.', 'Keep rival alliances divided.',
  'Her leverage becoming common knowledge.', 'A private warning.', 'Exposing a confidence.',
  'Share verifiable intelligence.', 'Hint at a consequence and leave the choice open.');
add('vesper', 'caro', 'spymaster', 'Verify before you trust.', 'Learn who backs each border threat.',
  'Acting on a planted report.', 'A limited intelligence exchange.', 'An accusation without evidence.',
  'Supply a detail he can check.', 'Separate what was seen from what was inferred.', 'Lord Caro', [.44, .42, .53, .75, .97]);
add('vesper', 'sabine', 'merchant', 'Credit is earned in small sums.', 'Turn punctual trade into political influence.',
  'A chain of unpaid obligations.', 'A smaller first payment.', 'Borrowing while already in arrears.',
  'Settle the oldest unpaid debt.', 'Compare what was promised with what arrived.', 'Lady Sabine', [.23, .67, .96, .79, .53]);

add('redharbor', 'oren', 'conqueror', 'No stranger commands our tide.', 'Control the approaches to his homeland.',
  'Paying tribute to a weaker rival.', 'A ceasefire after withdrawal.', 'A demand for submission.',
  'Recognize his independence.', 'Speak bluntly of the cost of resistance.');
add('redharbor', 'vera', 'admiral', 'The harbor guards the realm.', 'Maintain a fleet able to relieve allies.',
  'Being drawn inland while the coast is exposed.', 'Help securing a crossing.', 'Leaving the coast undefended.',
  'Provide cover for the withdrawal.', 'Name a destination and a fallback.', 'Admiral Vera', [.66, .76, .46, .7, .62]);
add('redharbor', 'osric', 'steward', 'Bread comes before banners.', 'Keep coastal families supplied through war.',
  'A campaign consuming the seed grain.', 'Food in return for tools.', 'An open-ended supply commitment.',
  'Deliver provisions in advance.', 'Ask who feeds the soldiers after the battle.', 'Steward Osric', [.24, .85, .47, .45, .57]);

add('stormholt', 'maera', 'warden', 'The watch is a shared duty.', 'Build a line of allied early warning.',
  'A warning dismissed until too late.', 'Intelligence on a shared danger.', 'Ignoring an ally in peril.',
  'Act on the next warning.', 'Lead with a risk, then offer a safeguard.');
add('stormholt', 'arlen', 'builder', 'Build for the lean years.', 'Link defended settlements across the frontier.',
  'An isolated settlement without support.', 'Materials for a joint defense.', 'A plan without a supply route.',
  'Secure an approach to the town.', 'Point to the weak link in a plan.', 'Lord Arlen', [.32, .74, .41, .69, .79]);
add('stormholt', 'thessa', 'conqueror', 'Claim the pass before the storm.', 'Expand toward contested resources.',
  'A rival taking the initiative.', 'Shared spoils for early help.', 'A partner racing her to an agreed prize.',
  'Yield the contested claim.', 'Offer a short choice tied to a deadline.', 'Lady Thessa', [.86, .46, .69, .96, .34]);

add('goldmere', 'lucan', 'merchant', 'A sound bargain pays twice.', 'Make peace more profitable than conquest.',
  'A war erasing years of trade.', 'Gold to settle a dispute.', 'An alliance that forbids commerce.',
  'Resume a modest exchange.', 'Compare the returns of peace and war.');
add('goldmere', 'isolde', 'builder', 'Put wealth to work.', 'Invest surplus in durable cities.',
  'Idle wealth inviting raids.', 'Stone for a growing town.', 'Funding a war without a clear end.',
  'Show what the settlement will build.', 'Name the project and its beneficiary.', 'Duchess Isolde', [.27, .75, .65, .77, .61]);
add('goldmere', 'perrin', 'envoy', 'Prosperity needs willing neighbors.', 'Bind neighbors through mutual aid.',
  'A coalition of resentful debtors.', 'A grace period.', 'Collective punishment for one breach.',
  'Repair the harm directly.', 'Ask which concession would make agreement possible.', 'Lord Perrin', [.15, .93, .54, .53, .38]);

add('ravenfell', 'sera', 'spymaster', 'We remember what others forget.', 'Prevent a second betrayal by any ally.',
  'An old enemy returning through a proxy.', 'A probationary truce.', 'Rewriting a witnessed agreement.',
  'Correct the record and make restitution.', 'Recall one specific precedent, if known.');
add('ravenfell', 'nessa', 'marshal', 'Orders bind both sides.', 'Build a disciplined defensive coalition.',
  'Contradictory orders splitting a relief army.', 'A narrower military objective.', 'Changing targets without warning.',
  'Confirm a single target in advance.', 'Repeat the objective in plain words.', 'Lady Nessa', [.69, .87, .28, .72, .71]);
add('ravenfell', 'renwick', 'spymaster', 'Every claim needs a witness.', 'Spot rival preparations before they mature.',
  'An ally hiding a second bargain.', 'An exchange of reports.', 'Demanding blind trust.',
  'Offer corroboration from another source.', 'Pose one pointed question about the evidence.', 'Lord Renwick', [.39, .48, .56, .81, .98]);

add('oakwarden', 'edric', 'warden', 'Good neighbors put down roots.', 'Keep ancestral borders peaceful.',
  'A feud passed on to the next generation.', 'Renewable non-aggression.', 'Attacking a protected neighbor.',
  'Make the neighbor whole.', 'Speak of the lasting cost of a short advantage.');
add('oakwarden', 'linet', 'steward', 'The wounded eat before the court.', 'Protect civilians and rebuild after sieges.',
  'A famine following victory.', 'A shipment of food.', 'Seizing the last of a town’s stores.',
  'Send aid to those who suffered.', 'Name the people bearing the cost.', 'Lady Linet', [.13, .97, .22, .36, .44]);
add('oakwarden', 'jory', 'warden', 'A clear trail saves lives.', 'Watch the approaches to every allied town.',
  'A surprise attack through friendly territory.', 'A warning or scouting report.', 'Concealing a threat on a shared border.',
  'Give early notice of the next danger.', 'Ask where the threat was last seen.', 'Sir Jory', [.57, .8, .29, .58, .88]);

add('dawnreach', 'alia', 'conqueror', 'There is always another horizon.', 'Win the race for new settlements.',
  'Being hemmed in by cautious allies.', 'Trade for passage.', 'An ally blocking peaceful expansion.',
  'Offer another route.', 'Look ahead to the next opportunity.');
add('dawnreach', 'idris', 'merchant', 'A road is worth more than a raid.', 'Open new markets beyond the frontier.',
  'A single closed border severing trade.', 'Resources for access.', 'Charging twice for the same passage.',
  'Honor the original price.', 'Describe what each end of the route gains.', 'Lord Idris', [.32, .58, .92, .8, .39]);
add('dawnreach', 'calla', 'marshal', 'Ride first for those who stood with us.', 'Lead a fast relief force.',
  'Arriving after the town has fallen.', 'A limited escort.', 'A false call for aid.',
  'Give advance notice of a real danger.', 'Ask how many turns remain.', 'Lady Calla', [.78, .9, .32, .83, .28]);

add('saltwynd', 'torren', 'admiral', 'Our sails know no borders.', 'Protect a network of trading ports.',
  'One rival owning every crossing.', 'Trade access.', 'An exclusive claim on the sea.',
  'Reopen the contested route.', 'Ask what can move freely under the terms.');
add('saltwynd', 'mara', 'admiral', 'A convoy keeps its slowest ship.', 'Defend vulnerable partners at sea.',
  'Losing a weaker ally to a raid.', 'A defensive commitment.', 'Leaving a promised escort behind.',
  'Protect the next crossing.', 'Start with the most exposed partner.', 'Lady Mara', [.68, .87, .44, .64, .65]);
add('saltwynd', 'silas', 'envoy', 'A safe return makes the next voyage possible.', 'Keep routes open between hostile courts.',
  'A reprisal against a neutral party.', 'A temporary peace.', 'Punishing neutral trade.',
  'Guarantee neutral passage.', 'Restate a shared interest before discussing the dispute.', 'Lord Silas', [.21, .8, .62, .56, .48]);

export function castProfile(houseId, characterId) {
  const choices = roster.get(houseId);
  if (!choices) return null;
  return characterId === undefined ? choices[0] : choices.find(p => p.characterId === characterId) || null;
}

export function seededRuler(seed, houseId, mode = 'classic') {
  const choices = roster.get(houseId);
  if (!choices) return null;
  if (mode === 'classic') return choices[0];
  if (mode !== 'changing') throw new Error('Choose Classic or Changing Courts.');
  return choices[hash(seed, 'cast', VERSION, houseId) % choices.length];
}

const humanSeat = (s, id) => s.controllers ? s.controllers[id]?.kind === 'human' : id === 'ashen';

export function initializeCast(s, mode = 'classic') {
  const byHouse = {};
  for (const {id} of s.kingdoms) {
    byHouse[id] = seededRuler(s.seed, id, humanSeat(s, id) ? 'classic' : mode).characterId;
  }
  s.cast = { version: VERSION, mode, byHouse };
  restoreCast(s);
}

export function restoreCast(s) {
  // Legacy saves already have the original House traits restored by parseSave.
  if (s.cast === undefined) return;
  const fail = () => { throw new Error('Damaged court assignment.'); };
  const { version, mode, byHouse } = s.cast || {};
  if (version !== VERSION || !['classic', 'changing'].includes(mode) || !byHouse ||
      typeof byHouse !== 'object' || Array.isArray(byHouse) ||
      Object.keys(byHouse).length !== s.kingdoms.length || Object.keys(s.cast).length !== 3) fail();
  for (const k of s.kingdoms) {
    const profile = castProfile(k.id, byHouse[k.id]);
    if (!Object.hasOwn(byHouse, k.id) || typeof byHouse[k.id] !== 'string' || !profile ||
        ((mode === 'classic' || humanSeat(s, k.id)) && profile.portraitIndex !== 0)) fail();
    for (const key of ['ruler', 'motto', ...houseTraits]) k[key] = profile[key];
  }
}
