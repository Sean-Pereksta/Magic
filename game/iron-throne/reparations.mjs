import { RESOURCES } from './data.mjs';
import { alive, atWar, canAfford, kingdom, log, pay, treaty } from './core.mjs';
import { isHumanHouse } from './house-control.mjs';
import { changeRelation, recordTrade, tradeBlocked } from './living.mjs';
import { recordPledgeStory } from './stories.mjs';

const deposit = amount => Math.ceil(amount * 3 / 5);
const isBreach = p => p?.status === 'broken' && typeof p.id === 'string' && p.id && !p.delivered && !p.operationId && !p.repairOf &&
  p.intent?.type === 'PROMISE' && Number.isInteger(p.intent.giveAmount) && p.intent.giveAmount > 0 &&
  RESOURCES.includes(p.intent.giveResource) && p.debtor !== p.creditor;
const isPrivateDebt = (s, p) => isBreach(p) && isHumanHouse(s, p.creditor) && !isHumanHouse(s, p.debtor);
const blocked = (s, p) => s.outcome || !alive(s, p.creditor) || !alive(s, p.debtor) ||
  atWar(s, p.debtor, p.creditor) || tradeBlocked(s, p.debtor, p.creditor);
const affordable = (s, p, amount) => canAfford(kingdom(s, p.debtor), { [p.intent.giveResource]: amount }) &&
  kingdom(s, p.creditor).resources[p.intent.giveResource] + amount <= 100000;

// The offer is the debtor's decision. A model can discuss it but cannot set
// terms, see private reserves, approve a transfer, or override a refusal.
function willingness(s, p) {
  const debtor = kingdom(s, p.debtor), r = debtor.relations[p.creditor];
  return debtor.honor * 50 - debtor.greed * 12 + r.trust * .3 + r.opinion * .15 +
    (treaty(s, p.debtor, p.creditor, 'alliance') ? 15 : 0);
}

export function repairOptions(s, actor, pledgeId) {
  const p = s.pledges.find(x => x.id === pledgeId);
  if (!p || p.creditor !== actor || p.repair || !isPrivateDebt(s, p) || s.outcome) return [];
  if (s.knowledgeView || s.projectionOnly) return s.knowledgeView === actor ? p.repairOptions || [] : [];
  if (blocked(s, p)) return [];
  const { giveAmount: amount, giveResource: resource } = p.intent;
  const options = [], consent = willingness(s, p), first = deposit(amount);
  if (consent >= 20 && affordable(s, p, amount)) {
    options.push({choice:'full', label:`Receive ${amount} ${resource} now`, paid:amount, deadline:s.turn});
  }
  if (consent >= 10 && first < amount && s.pledges.length < 1000 && affordable(s, p, first)) {
    options.push({choice:'split', label:`Receive ${first} ${resource} now and ${amount - first} by turn ${s.turn + 2}`,
      paid:first, deadline:s.turn + 2});
  }
  options.push({choice:'forgive', label:`Forgive ${amount} ${resource}`, paid:0, deadline:s.turn});
  return options;
}

export function repairPledge(s, actor, pledgeId, choice) {
  // Never execute from a client projection or accept an amount from a client.
  const option = !s.knowledgeView && !s.projectionOnly &&
    repairOptions(s, actor, pledgeId).find(o => o.choice === choice);
  if (!option) return {ok:false, error:'Those repayment terms are no longer available.'};
  const p = s.pledges.find(x => x.id === pledgeId), debtor = kingdom(s, p.debtor);
  const { giveAmount, giveResource } = p.intent, { paid, deadline } = option;
  const repair = {status:choice === 'split' ? 'agreed' : paid ? 'settled' : 'forgiven', paid, deadline, turn:s.turn};
  if (choice === 'split') {
    repair.followUpId = 'pledge-' + s.nextId++;
    s.pledges.push({
      id:repair.followUpId, repairOf:p.id, debtor:p.debtor, creditor:actor,
      intent:{type:'PROMISE', giveAmount:giveAmount - paid, giveResource, receiveAmount:0,
        receiveResource:giveResource, duration:2, targetId:''},
      created:s.turn, deadline, status:'pending', delivered:false, held:0, breached:false, loan:true
    });
  }
  if (paid) {
    const cost = { [giveResource]: paid };
    pay(debtor, cost);
    pay(kingdom(s, actor), cost, 1);
    recordTrade(s, p.debtor, actor, giveResource, paid, 'repayment');
    changeRelation(s, actor, p.debtor, {grievance:-5, trust:choice === 'split' ? 2 : 5}, 'Payment on a broken oath.');
  } else {
    changeRelation(s, p.debtor, actor, {opinion:6, trust:3}, 'A debt was forgiven.');
  }
  p.repair = repair; // The missed promise remains broken, even after restitution.
  recordPledgeStory(s, p);
  const message = paid ? `${debtor.name} paid ${paid} ${giveResource}.${repair.followUpId ? ' The balance is due by turn ' + deadline + '.' : ''}` :
    `${kingdom(s, actor).name} forgave ${debtor.name} a debt of ${giveAmount} ${giveResource}.`;
  log(s, message, 'diplomacy', {audience:[p.debtor, actor]});
  return {ok:true};
}

export function canPayRepair(s, p) {
  const original = s.pledges.find(x => x.id === p.repairOf);
  return !s.knowledgeView && !s.projectionOnly && p.status === 'pending' && !p.breached && !p.delivered &&
    original?.repair?.status === 'agreed' && original.repair.followUpId === p.id &&
    !blocked(s, p) && affordable(s, p, p.intent.giveAmount);
}

export function finishRepair(s, p) {
  const original = s.pledges.find(x => x.id === p.repairOf);
  const repair = original?.repair;
  if (repair?.status !== 'agreed' || repair.followUpId !== p.id || !['fulfilled', 'broken'].includes(p.status)) return;
  repair.status = p.status === 'fulfilled' ? 'settled' : 'failed';
  if (p.status === 'fulfilled') repair.paid += p.intent.giveAmount;
  recordPledgeStory(s, original);
}

// Keep an unsettled debt past the ordinary history window. A settled pair
// leaves together so restoring a save can always verify the two-way link.
export function retainRepair(s, p) {
  if (p.repairOf) {
    const original = s.pledges.find(x => x.id === p.repairOf);
    return original?.repair?.status !== 'settled';
  }
  if (!p.repair) return isPrivateDebt(s, p);
  // Even a surrendered seat must keep the original until the link resolves.
  if (['agreed', 'failed'].includes(p.repair.status)) return true;
  return !!p.repair.followUpId && s.pledges.slice(-60).some(x => x.id === p.repair.followUpId);
}

export function validateRepairs(s) {
  const fail = () => { throw new Error('Damaged pledge repair.'); };
  if (!Array.isArray(s.pledges) || s.pledges.length > 1000) fail();
  const byId = new Map(), duplicate = new Set();
  for (const p of s.pledges) {
    if (!p) fail();
    if (byId.has(p.id)) duplicate.add(p.id);
    byId.set(p.id, p);
  }
  for (const p of s.pledges) {
    if (p.repairOptions !== undefined) fail();
    if (p.repair === undefined && p.repairOf === undefined) continue;
    if (typeof p.id !== 'string' || !p.id || duplicate.has(p.id)) fail();
    if (p.repairOf !== undefined) {
      const original = byId.get(p.repairOf);
      if (p.repair !== undefined || original?.repair?.followUpId !== p.id) fail();
      continue;
    }
    const r = p.repair;
    if (!r || !isBreach(p) || Object.keys(r).some(k => !['status','paid','turn','deadline','followUpId'].includes(k)) ||
        !Number.isInteger(r.turn) || r.turn < p.created || r.turn > s.turn) fail();
    const total = p.intent.giveAmount;
    if (r.followUpId === undefined) {
      if (!['settled', 'forgiven'].includes(r.status) || r.deadline !== r.turn ||
          r.paid !== (r.status === 'settled' ? total : 0)) fail();
      continue;
    }
    const follow = byId.get(r.followUpId), first = deposit(total);
    if (!follow || follow.repairOf !== p.id || follow.debtor !== p.debtor || follow.creditor !== p.creditor ||
        follow.loan !== true || follow.operationId || follow.formalProposalId || follow.conditionHouseId ||
        follow.intent?.type !== 'PROMISE' || follow.intent.giveResource !== p.intent.giveResource ||
        follow.intent.receiveAmount !== 0 || first >= total || follow.intent.giveAmount !== total - first ||
        follow.created !== r.turn || follow.deadline !== r.deadline || r.deadline !== r.turn + 2 ||
        !['agreed','settled','failed'].includes(r.status) ||
        follow.status !== ({agreed:'pending',settled:'fulfilled',failed:'broken'})[r.status] ||
        follow.delivered !== (r.status === 'settled') || r.paid !== (r.status === 'settled' ? total : first)) fail();
  }
}
