import {initializeForgeUnit} from './units.js';

// Use the same unranked starting stats as the simulator, on a disposable copy.
export function tierStats(key,troop,tier) {
  const base=troop.base||{};
  const unit=initializeForgeUnit({...troop,...base,type:key,maxhp:base.hp},
    {forgeTier:tier,role:troop.role});
  return [
    ['HP',unit.maxhp],['Attack delay',unit.cd,'ms'],['Heal delay',unit.healCd,'ms'],
    ['Ward delay',unit.wardCd,'ms'],['Ward heal',unit.wardHealCd,'ms'],['Brood delay',unit.broodCd,'ms'],
    ['Wound',unit.woundDur,'ms'],['Bind',unit.bindDur,'ms'],['Suppression',unit.suppressDur,'ms'],
    ['Shock',unit.shockDur,'ms']
  ].filter(([,value])=>Number.isFinite(value));
}

export function rewardStacks(cards) {
  const counts=new Map();
  for(const {troopKey,quantity} of cards)counts.set(troopKey,(counts.get(troopKey)||0)+quantity);
  return [...counts];
}

const seals={
  vanir:'M0-24 15-6 4-11 22 7 4 1 16 17 3 11 3 23H-3V11L-16 17-4 1-22 7-4-11-15-6Z',
  aesir:'M0-25 6-7 22-12 11 0 22 12 6 7 0 25-6 7-22 12-11 0-22-12-6-7ZM0-10-5 0 0 10 5 0Z',
  helions:'M-21-21-9-10 0-16 9-10 21-21 17-2 11 8 18 0 14 14 0 24-14 14-18 0-11 8-17-2ZM-13-5-6 5-2 5-5 0ZM13-5 6 5 2 5 5 0Z',
  epic:'M0-26 21-6 0 25-21-6ZM0-18-10-5 0 13 10-5ZM0-10 4-5 0 4-4-5Z',
  'war-chest':'M-22-14-9-3 0-21 9-3 22-14 16 11H-16ZM-15 15H15V20H-15Z',
  'random-reinforcements':'M-16-9C-16-28 16-28 16-10 16 1 4 1 4 9H-4C-4-4 7-4 7-11 7-18-7-18-7-9ZM0 13 6 19 0 25-6 19Z'
};

export function factionCrest(faction){
  const path=seals[String(faction).toLowerCase()];
  return path?`<svg aria-hidden="true" viewBox="-32 -32 64 64"><path d="${path}" fill-rule="evenodd" fill="currentColor"/></svg>`:"";
}

// All SVG paths and IDs are local constants. Player and receipt text use textContent.
export function packArt(id) {
  const chest=id==='war-chest', mystery=id==='random-reinforcements';
  const seal=seals[id];
  const gold='url(#brass-'+id+')', enamel='url(#enamel-'+id+')';
  const body=id==='epic'?`
    <g stroke="${gold}" stroke-width="2.5" fill="${enamel}">
      <path d="M105 4 171 49 156 112 105 146 54 112 39 49Z"/>
      <path d="M105 16 155 55 144 105 105 135 66 105 55 55Z"/>
      ${[1,-1].map(side=>`<g transform="translate(105 75) scale(${side} 1)">
        <path d="M30-17 97-57 84-24 41 3 82-11 68 11 32 20 63 21 51 34 25 28Z"/>
        <path fill="${gold}" d="M30-17 90-50 35-8ZM25 22 49 49 7 37Z"/>
        <path fill="#fff3c2" d="M47-39l3-12 3 12 8 3-8 3-3 12-3-12-8-3Z"/>
      </g>`).join('')}
    </g>
  `:chest?`
    <path fill="${enamel}" stroke="${gold}" stroke-width="4" d="M20 129V61Q20 25 54 25H156Q190 25 190 61V129Z"/>
    <path fill="#17141b" stroke="${gold}" stroke-width="3" d="M14 68H196V81H14ZM17 121H193V133H17Z"/>
    <path fill="${gold}" d="M34 128V61L41 26H57L52 61V128ZM176 128V61L169 26H153L158 61V128Z"/>
    <path stroke="#fff5b0" stroke-width="3" d="M14 74H196"/>
    ${[43,167].map(x=>[44,59,91,107,123].map(y=>`<circle cx="${x}" cy="${y}" r="3" fill="#492614"/>`).join('')).join('')}
  `:mystery?`
    <path fill="#161128" stroke="${gold}" stroke-width="3" d="M105 5 171 41 158 113 105 144 52 113 39 41Z"/>
    <path fill="${enamel}" stroke="currentColor" stroke-width="2" d="M105 12 163 44 152 109 105 137 58 109 47 44Z"/>
    <path stroke="${gold}" stroke-width="5" d="M105 9V142M45 44 154 109M165 44 56 109"/>
    <path fill="none" stroke="currentColor" stroke-width="2" d="M22 50v22m-9-11h18m158 21v26m-10-13h20"/>
  `:`
    <path fill="#0c141c" stroke="${gold}" stroke-width="3" d="M48 25 62 11H150L163 25V130L151 141H62L48 128Z"/>
    <path fill="${enamel}" stroke="currentColor" d="M54 28 66 17H146L157 28V126L146 135H66L54 126Z"/>
    <path fill="none" stroke="${gold}" stroke-width="2" d="M64 33 75 25H136L147 33V118L136 127H75L64 118Z"/>
    <path fill="${gold}" d="M45 18H79L59 39V60H45ZM165 18H131L151 39V60H165ZM45 133H79L59 112V91H45ZM165 133H131L151 112V91H165Z"/>
    <path stroke="#fee9b8" stroke-width="2" d="M51 23H70M140 23H159M51 128H70M140 128H159"/>
    <path fill="#171c25" stroke="${gold}" stroke-width="3" d="M43 65H167V87H43Z"/>
    <path stroke="currentColor" stroke-width="2" d="M49 75H161"/>
  `;
  return `<svg viewBox="0 0 210 150" class="ff-case" aria-hidden="true">
    <defs>
      <linearGradient id="brass-${id}" x2=".3" y2="1">
        <stop stop-color="#fff1b9"/><stop offset=".25" stop-color="#b66a35"/>
        <stop offset=".51" stop-color="#ffdf94"/><stop offset=".7" stop-color="#884520"/><stop offset="1" stop-color="#f6c66b"/>
      </linearGradient>
      <linearGradient id="enamel-${id}" x2=".7" y2="1">
        <stop stop-color="currentColor"/><stop offset=".48" stop-color="#14131d"/><stop offset=".72" stop-color="currentColor"/><stop offset="1" stop-color="#0b1021"/>
      </linearGradient>
    </defs>
    ${body}
    <g class="ff-seal">
      <path fill="#11151b" stroke="${gold}" stroke-width="4" d="M105 35 142 56V95L105 116 68 95V56Z"/>
      <circle cx="105" cy="75" r="31" fill="none" stroke="currentColor" stroke-width="2" stroke-dasharray="2 4"/>
      <path fill="currentColor" fill-rule="evenodd" transform="translate(105 75)" d="${seal}"/>
    </g>
  </svg>`;
}
