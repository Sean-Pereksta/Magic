import {paintIcon, getTalentPlan, setTalentPlan} from './icons.mjs';
import {chooseBotTalent} from './strategy.mjs';

const element=(tag,cls,label)=>{
  const node=document.createElement(tag);
  if(cls)node.className=cls;
  if(label!==undefined)node.textContent=label;
  return node;
};
const icon=(kind,obj)=>{
  const canvas=element('canvas');
  canvas.setAttribute('aria-hidden','true');
  return paintIcon(canvas,kind,obj);
};

// Preview only fields that the engine can evaluate exactly without casting.
// The hero and talents are copied so inspecting choices never spends a point.
export function talentDelta(game,hero,level,choice){
  const before={...hero,horde:hero.horde&&{...hero.horde},talents:{...hero.talents}};
  delete before.talents[level];
  const after={...hero,horde:hero.horde&&{...hero.horde},talents:{...before.talents,[level]:choice.id}};
  game.refreshStats(before);game.refreshStats(after);
  const stats=[
    ['Health',h=>h.maxHp],['Mana',h=>h.maxMana],['Attack',h=>h.damage],
    ['Reach',h=>h.range],['Move',h=>h.speed],['Hits/s',h=>1/h.attackRate],
    ['Spell power',h=>(1+game.bonus(h,'damage'))*(1+game.bonus(h,'spellDamage'))*100,'%'],
    ['Cooldown cut',h=>Math.min(.5,game.bonus(h,'cooldown'))*100,'%']
  ];
  if(hero.horde)stats.unshift(['Goblin limit',h=>h.horde.cap]);
  const result=[];
  for(const [label,value,unit=''] of stats){
    const format=h=>Number(value(h).toFixed(label==='Hits/s'?2:1))+unit;
    if(format(before)!==format(after))result.push(label+' '+format(before)+' → '+format(after));
  }
  return result.slice(0,2).join('   ·   ');
}

function focusLabel(choice,definition,idx){
  if(choice.evolution)return 'Evolve '+('QERF'[choice.evolution.slot]);
  if(definition.id==='grubnak')return ['Lord of Numbers','Iron Horde','Blood King'][idx];
  const flags=Object.keys(choice.bonuses||{}).join(' ');
  if(/summon|wolf|bear|treant|spirit|sentry/i.test(flags))return 'Companions';
  if(/heal|shield|ward|support/i.test(flags))return 'Support';
  if(/hp|armor|guard|resist/i.test(flags))return 'Defense';
  if(/range|dash|distance|speed/i.test(flags)&&!flags.includes('attackSpeed'))return 'Reach';
  if(/mana|cooldown|refund/i.test(flags))return 'Recovery';
  if(/damage|attack|crit|power/i.test(flags))return 'Offense';
  return 'Technique';
}

export function renderPaths(dialog,game,definition,live,state,learn){
  const hero=game.player,tiers=definition.talents,plan=getTalentPlan(hero.heroId);
  const completed=tiers.filter(t=>hero.talents[t.level]);
  const pending=tiers.filter(t=>hero.level>=t.level&&!hero.talents[t.level]);
  const current=tiers.find(t=>t.level===state.level)||pending[0]||tiers.find(t=>t.level>hero.level)||tiers.at(-1);
  state.level=current.level;
  const $=sel=>dialog.querySelector(sel);
  const redraw=()=>renderPaths(dialog,game,definition,live,state,learn);
  const scroll=$('#talent-tree');
  const previousFocus=document.activeElement?.dataset?.pathId;
  const previousScroll=scroll.scrollTop;
  dialog.style.setProperty('--hero',definition.color);
  dialog.classList.toggle('all-paths',state.all);
  $('#talent-label').textContent=definition.name+'   /   Level '+hero.level;
  $('#talent-progress').textContent=pending.length?pending.length+' ready':completed.length+' / '+tiers.length+' chosen';
  $('#talent-note').textContent=(live?'Live match continues':'Match paused')+'   ·   One choice per level for this match';
  $('#path-all').textContent=state.all?'Quick pick':'Full tree';
  $('#path-all').setAttribute('aria-expanded',String(state.all));
  $('#path-all').onclick=()=>{state.all=!state.all;redraw();reveal();};
  const sigil=$('#talent-emblem');
  paintIcon(sigil,'passive',{...definition.passive,color:definition.color});
  sigil.title=definition.passive?.name||definition.name;
  const reveal=()=>{
    if(state.all){
      const active=scroll.querySelector('[data-section="'+state.level+'"]');
      if(active)scroll.scrollTop=active.offsetTop;
    }else scroll.scrollTop=0;
  };
  const bar=$('#path-levels');bar.replaceChildren();scroll.replaceChildren();
  for(const tier of tiers){
    const {level}=tier;
    const chosen=tier.choices.find(c=>c.id===hero.talents[level]);
    const pinned=tier.choices.find(c=>c.id===plan[level]);
    const available=hero.level>=level&&!chosen;
    const active=level===current.level;
    const levelButton=element('button','path-step'+(chosen?' complete':available?' unlocked':''));
    levelButton.dataset.pathId='tier-'+level;
    levelButton.setAttribute('aria-pressed',String(active));
    levelButton.setAttribute('aria-label','Level '+level+', '+(chosen?chosen.name:available?'choose a talent':'locked'));
    levelButton.title=chosen?.name||(pinned?'Planned · '+pinned.name:available?'Ready to choose':'Reach level '+level);
    const disc=element('span','path-disc',available?'✦':'◇');
    if(chosen||pinned)disc.replaceChildren(icon('talent',chosen||pinned));
    levelButton.append(disc,element('span','path-number',level));bar.append(levelButton);
    levelButton.onclick=()=>{state.level=level;redraw();reveal();};


    const section=element('section','path-row'+(available?' open':''));
    section.dataset.section=level;section.hidden=!state.all&&!active;
    const heading=element('h3',null,'Level '+level);
    heading.append(element('span',null,chosen?'✓ '+chosen.name:available?'Choose a talent':'Reach level '+level));
    const choices=element('div','path-choices');
    choices.style.setProperty('--columns',tier.choices.length);
    const suggested=pinned||chooseBotTalent(hero,tier);
    for(const [index,choice] of tier.choices.entries()){
      const picked=choice===chosen,preferred=choice===pinned;
      const card=element('article','path-card'+(picked?' learned':'')+(preferred?' planned':''));
      card.style.setProperty('--tone',['#71dfff','#8fefbb','#ffae73','#d2acff'][index]);
      const learnButton=element('button','talent-option path-learn');
      learnButton.dataset.talentChoice=choice.id;learnButton.dataset.tier=level;
      learnButton.disabled=!available;
      const badge=element('span','path-badge',focusLabel(choice,definition,index));
      const label=element('strong',null,choice.name);
      const desc=element('span','path-details',choice.description);
      learnButton.append(badge,icon('talent',choice),label,desc);
      if(!chosen||picked){
        const delta=talentDelta(game,hero,level,choice);
        if(delta)learnButton.append(element('small','path-delta',delta));
      }
      const action=element('span','path-action',picked?'✓ Learned':chosen?'Skipped':available?'Learn  +':'Level '+level);
      const marker=element('span','path-marker',preferred?'★ Planned':!chosen&&choice===suggested?'Suggested':'');
      learnButton.append(action,marker);
      learnButton.onclick=()=>learn(level,choice.id);
      const pin=element('button','path-pin',preferred?'★':'☆');
      pin.dataset.pathId='plan-'+choice.id;
      pin.title=(preferred?'Remove ':'Plan ')+choice.name+(preferred?' from saved build':' for future matches');
      pin.setAttribute('aria-label',pin.title);
      pin.setAttribute('aria-pressed',String(preferred));
      pin.onclick=()=>{setTalentPlan(hero.heroId,level,preferred?null:choice.id);redraw();};
      card.append(learnButton,pin);
      choices.append(card);
    }
    section.append(heading,choices);scroll.append(section);
  }
  scroll.scrollTop=previousScroll;
  if(previousFocus)Array.from(dialog.querySelectorAll('[data-path-id]')).find(el=>el.dataset.pathId===previousFocus)?.focus({preventScroll:true});
}
