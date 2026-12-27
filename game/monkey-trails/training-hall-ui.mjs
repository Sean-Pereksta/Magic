import {SPECIES,ELEMENTS,MOVES} from './core.mjs';
import {availableMoves} from './social-combat.mjs';
import {bonus} from './sidekicks.mjs';
import {duo,pairedControls} from './sidekick-ui.mjs';
import {portrait} from './art.mjs';
import {vignette} from './vignettes.mjs';
import {enamel} from './paint.mjs';
import {guardian,choices,bossCount,recordKey} from './training-hall.mjs';

export function pairFor(model){
  const fight=model[model.kind],team=fight.team||fight.teams[0],index=fight.team?fight.active:fight.active[0];
  return {team,index,fight,h:team[index],r:team[index].rider,turn:fight.turnCounts[0]};
}

export function trainingPair(model,move,preferred='',targets={}){
  const {team,index,fight,h,r,turn}=pairFor(model),m=MOVES[move];
  if(!r||!h.loadout.includes(move))throw Error('Choose a move for the active pair.');
  const list=availableMoves(r,turn,team,fight).map(o=>{
    const ability=MOVES[o.id];
    return {id:o.id,ability,cost:o.cost,usable:o.available,
      note:o.releasing?'Release':bonus(m,ability),wait:Math.max(0,(r.cooldowns[o.id]||0)-turn)};
  });
  const help=(actor,ability,key)=>{
    if(!ability?.healTarget||team.length<2)return '';
    const target=targets[key]??index;
    return `<label>${SPECIES[actor.species].name} helps
      <select id="practice-${key}-ally">${team.map((p,i)=>`<option value="${i}" ${Number(target)===i?'selected':''} ${p.hp<=0?'disabled':''}>${SPECIES[p.species].name} · ${p.hp} HP</option>`).join('')}</select>
    </label>`;
  };
  return pairedControls({h,r,m,move,list,round:turn+1,preferred,help,practice:true});
}

export function trainingHall(state,h){
  const list=choices(state),pick=list[h.crew],hero=pick.members[0],rider=hero?.rider;
  const locked=!hero?'disabled':'';
  const boss=guardian(h),level=h.boss+1,best=h.records[recordKey(h)];
  const foe={species:boss.id,level:level+2,stage:Math.min(3,Math.floor(h.boss/8)),types:boss.types};
  const [name,epithet]=boss.name.split(', ');
  return `<section class="pt-hall" aria-label="Practice battles">
    ${vignette('guardian-stirring','<span class="eyebrow">Practice · No stakes</span><h1>The training bell</h1>')}
    <p class="pt-hall-intro">The city is silent. One clockwork teacher still accepts challengers.</p>
    <div class="pt-hall-picks" aria-label="Choose your crew">
      ${list.map((entry,i)=>{
        const p=entry.members[0];
        return `<button type="button" data-hall="crew" data-index="${i}" aria-pressed="${i===h.crew}">
          <span class="pt-hall-hero">${p?duo(p,p.rider):enamel('tonic')}</span>${entry.label}
        </button>`;
      }).join('')}
    </div>
    <div class="pt-hall-selected" aria-live="polite">
      <strong>${h.crew?'Guest pair · ':''}${hero?SPECIES[hero.species].name:'My crew'}${rider?' + '+SPECIES[rider.species].name:''}${pick.members.length>1?' and '+(pick.members.length-1)+' more':''}</strong>
      <small>${pick.note}</small>
    </div>
    <section class="pt-hall-card">
      <div class="pt-hall-titles"><span>Guardian raid</span><small>${level} / ${bossCount}</small></div>
      <div class="pt-hall-boss">
        <button data-hall="prev" aria-label="Previous guardian">‹</button>
        <span class="pt-hall-foe">${portrait(foe)}</span>
        <span aria-live="polite"><b>${name}</b><small>${epithet||'Guardian'} · Lv ${foe.level}</small>
        <em>${boss.types.map(t=>ELEMENTS[t].name).join(' + ')}${level%3===0?' · Ward':''}</em></span>
        <button data-hall="next" aria-label="Next guardian">›</button>
      </div>
      <button class="pt-gold wide" data-hall="raid" ${locked}>${enamel('punch')} Start raid · 10 actions</button>
      <small>${best?'Best this session · '+best.toLocaleString()+' damage':level%3===0?'Watch for a ward every fourth turn.':'Try for high damage. The guardian never strikes back.'}</small>
    </section>
    <section class="pt-hall-card pt-hall-mirror">
      <div class="pt-hall-titles"><span>Mirror duel</span><small>${h.wins} / ${h.attempts} won</small></div>
      <p>Face a clockwork copy of your lineup. It reads your stance and fights back.</p>
      <button class="wide" data-hall="duel" ${locked}>${enamel('shield')} Start duel</button>
    </section>
    <p class="pt-hall-help">Practice uses copies. Health, items and scores stay untouched. Join a tribe on a regular trail to fight friends and earn shared rewards.</p>
  </section>`;
}
