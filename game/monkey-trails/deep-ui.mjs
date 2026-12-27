import { visits } from './deep-settlements.mjs';
import * as D from './deep-journal.mjs';
import { deepSpecies, hosts } from './deep-roster.mjs';
import { questArt, huntIllustration, emblem, motifs } from './deep-art.mjs';
import { portrait } from './art.mjs';
import { SPECIES } from './data.mjs';
import { LANDS } from './lands.mjs';
const esc = (s) =>
  String(s ?? '').replace(
    /[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c],
  );
const button = (act, text, id = '', disabled = false) =>
  `<button type="button" data-action="deep-${act}" data-id="${esc(id)}" ${disabled ? 'disabled' : ''}>${esc(text)}</button>`;
const landName = (id) => LANDS.find((l) => l.id === id)?.name || id;
export function deepPanel(s) {
  const j = D.journal(s),
    q = D.quests[j.pinned],
    x = D.activeQuest(s),
    story = D.quests.filter((q) => q.land === s.world.activeLand && D.done(s, q.id));
  return `<section class="panel deep-panel"><span class="eyebrow">FIELD JOURNAL</span><h3>Deep Expedition</h3>${q ? questArt(q.id, D.page(s, q.id).stage) : ''}${x ? `<h4>${q.name}</h4><p>${x.step.text}</p>${x.step.goal > 1 ? `<strong>${Math.floor(x.p.count)} / ${x.step.goal}</strong>` : ''}${x.step.kind === 'pace' ? (s.run.pace ? `<p>${Math.floor((Date.now() - s.run.pace.start) / 1000)} / 180 seconds · ${Math.round(s.run.pace.feet)} ft · ${(((s.run.pace.feet / Math.max(1, (Date.now() - s.run.pace.start) / 1000)) * 3600) / 5280).toFixed(1)} mph</p>` : button('pace', 'Start timed run')) : ''}${x.step.choices?.map((v, i) => button('choice', v, i, x.step.kind === 'camp' && s.run.phase !== 'camp')).join('') || ''}${['interrupt', 'block'].includes(x.step.kind) ? button('guardian', 'Challenge guardian', '', s.run.phase !== 'trail') : ''}` : q ? `<p>${q.name} · ${D.done(s, q.id) ? q.ending : 'Visit ' + landName(q.land)}</p>` : ''}${story.map((q) => `<p>${q.ending} ${esc(D.page(s, q.id).choice || '')}</p>`).join('')}${visits(
    s,
  )
    .map(
      (v) =>
        `<aside>${questArt(v.id, D.page(s, v.id).stage)}<p>${esc(v.scene)}</p>${button('visit', v.label, v.id, !v.ready)}</aside>`,
    )
    .join(
      '',
    )}${D.page(s, 7).recipe && s.run.phase === 'camp' ? button('drum', 'Craft shell drum') : ''}${button('journal', 'Open expedition journal')}${D.journal(s).target ? button('hunts', 'Investigate ' + SPECIES[j.target].name) : ''}${s.run.party.some((id) => hosts.includes(s.collection[id]?.species)) ? button('pairs', 'Manage sidekicks') : ''}</section>`;
}
export function mapLandmarks(s) {
  const places = D.quests.filter((q) => q.land === s.world.activeLand && D.done(s, q.id));
  if (!places.length) return '';
  return `<div class="deep-map-landmarks" aria-label="Restored landmarks">${places
    .map((q) => {
      const p = D.page(s, q.id);
      return `<span title="${esc(q.ending)}"><svg viewBox="-30 -30 60 60" aria-hidden="true">${emblem(q.id === 10 && p.choice === 'Nursery' ? 'nest' : q.id === 10 ? 'mail' : motifs[q.id])}</svg>${esc(p.choice || q.name)}</span>`;
    })
    .join('')}</div>`;
}
export function nestAtHome(s) {
  const p = D.page(s, 3);
  if (!D.done(s, 3) || p.choice !== 'Invite family home') return '';
  return `<section class="panel">${questArt(3, 4)}<h3>The youngster’s new home</h3><p>The youngster recognizes ${esc(s.collection[p.lead]?.nickname || SPECIES[s.collection[p.lead]?.species]?.name || 'its escort')} beside the nesting tree.</p></section>`;
}
export function book(s) {
  return `<h2>Deep Expedition journal</h2>${button('hunts', 'Mythic investigations')}${D.quests
    .map((q) => {
      const p = D.page(s, q.id);
      return `<details><summary>${D.done(s, q.id) ? '✓ ' : ''}${q.name} · ${p.stage}/${q.steps.length}</summary>${questArt(q.id, p.stage)}<p>${landName(q.land)} · ${q.steps[p.stage]?.text || q.ending}</p>${button('pin', 'Pin this chapter', q.id, !D.unlockedQuest(s, q) || D.done(s, q.id))}</details>`;
    })
    .join('')}`;
}
export function investigations(s) {
  return `<h2>Mythic investigations</h2>${deepSpecies
    .filter((p) => p.rarity === 'mythic')
    .map((p) => {
      const h = D.hunt(s, p.id),
        cue = D.trials[p.id][h.trial],
        ready = D.huntReady(s, p) && s.run.distance / 0.3048 >= p.minFeet,
        selected = D.journal(s).target === p.id;
      return `<article class="panel"><div class="deep-specimen">${portrait({ species: p.id })}</div><h3>${p.name}</h3>${huntIllustration(p, h.trial)}<p>${p.title} · ${landName(p.region)} · ${p.minFeet.toLocaleString()} actual ft</p><p>Earn the regional seal and two ordinary victories this expedition.${p.id === 'orrakai' ? ' Open the buried court first.' : ''}</p>${button('target', selected ? 'Investigation pinned' : 'Pin investigation', p.id, selected || !D.huntReady(s, p))}${selected ? `<p>${h.sign ? D.trailsigns[p.id] : h.checks + ' / 20 checks · ' + Math.floor(h.feet) + ' / 2,000 ft'}</p>${h.sign ? (cue ? `<p>${cue[0]}</p>${cue[1].map((v, i) => button('trial', v, i, !ready)).join('')}` : button('mythic', D.trialLessons[p.id] && !h.proven ? D.trialLessons[p.id] : 'Challenge ' + p.name, '', !ready || s.run.phase !== 'trail')) : ''}` : ''}</article>`;
    })
    .join('')}`;
}
