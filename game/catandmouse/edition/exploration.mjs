// Mutable per-match item state stays outside the shared, immutable world.
export function createFinds(map) {
  const available = [...(map.finds ?? [])];
  let blueprintUntil = 0, relicUntil = 0, nextHeal = 0;
  function step(team, structures, time, event) {
    for (const actor of team.values()) {
      if (!actor.hp) continue;
      for (let i = available.length - 1; i >= 0; i--) {
        const find = available[i];
        if ((actor.x - find.x) ** 2 + (actor.y - find.y) ** 2 > .88 ** 2) continue;
        available.splice(i, 1);
        const { kind } = find;
        const value = kind === 'crate' ? 18 : kind === 'blueprint' ? 45 : 30;
        if (kind === 'crate') actor.cheese += value;
        else if (kind === 'blueprint') blueprintUntil = time + value * 1000;
        else {
          if (time >= relicUntil) nextHeal = time;
          relicUntil = time + value * 1000;
        }
        if (kind !== 'crate') for (const mouse of team.values()) {
          mouse.blueprintUntil = blueprintUntil;
          mouse.relicUntil = relicUntil;
        }
        event('discovery', find, { kind, entityId: actor.id, value });
      }
    }
    if (time < blueprintUntil) for (const b of structures.values()) {
      b.bonusUntil = Math.max(b.bonusUntil || 0, blueprintUntil);
    }
    if (time < relicUntil && time >= nextHeal) {
      nextHeal = time + 2000;
      for (const mouse of team.values()) if (mouse.hp > 0) mouse.hp = Math.min(mouse.maxHp, mouse.hp + 5);
    }
  }
  return { step, remaining: () => available.slice() };
}
