import {HEROES, DIFFICULTIES} from './data.mjs';
import {ITEMS, ITEM_BY_ID, equipped, describeBonuses} from './items.mjs';
import {recommendedItems, itemPlan, heroCosmetics} from './profile.mjs';
import {paintIcon,getTalentPlan,setTalentPlan} from './icons.mjs';
import {showcase,paintPortrait,previewCast} from './hall.mjs';

const $=id=>document.getElementById(id);
const byId=id=>Object.hasOwn(HEROES,id)?HEROES[id]:null;
const element=(tag,text,cls)=>{
  const node=document.createElement(tag);
  if(text!=null)node.textContent=text;
  if(cls)node.className=cls;
  return node;
};
function icon(kind,obj){
  const canvas=element('canvas');
  canvas.setAttribute('aria-hidden','true');paintIcon(canvas,kind,obj);
  return canvas;
}
function read(key,fallback){
  try{return JSON.parse(localStorage.getItem('mania.legends.'+key))??fallback;}catch{return fallback;}
}
function write(key,value){
  try{localStorage.setItem('mania.legends.'+key,JSON.stringify(value));}catch{}
}
const favorites=new Set(Object.keys(HEROES).filter(id=>read('favorite.'+id,false)));
const classes={
  arc:'Mage Beginner',dragon:'Fighter Beginner',druid:'Summoner Jungle Mage',angel:'Beginner',
  ranger:'Marksman Jungle Beginner',bulwark:'Fighter Beginner',ember:'Assassin Jungle',seraph:'Fighter',
  rivet:'Summoner Mage',brinehook:'Fighter',vela:'Marksman',solstice:'Mage',ferrite:'Fighter',
  cadence:'Mage',mirelle:'Mage Beginner',knell:'Fighter',zephyr:'Assassin Fighter',prism:'Mage',grubnak:'Summoner Fighter Jungle'
};
const hints={
  arc:'Fight from behind your wave. Save Rift Step for escaping a dive.',
  dragon:'Stay in close while your shield holds. Ranged heroes can kite you when it expires.',
  druid:'Draw enemies toward your creatures. Open ground leaves you exposed.',
  angel:'Group up for healing and keep an ally between you and enemy divers.',
  ranger:'Keep your distance and mark one target at a time. Avoid tight corners.',
  bulwark:'Stand between the enemy and your backline. Wait for allies before committing.',
  ember:'Flank isolated targets. Delay your entry until stuns have been spent.',
  seraph:'Use frost to hold enemies in place. Leave a route out before you dive.',
  rivet:'Prepare a position before the fight. Your sentries lose value on a long chase.',
  brinehook:'Pull a foe away from their team. A missed hook gives them time to engage.',
  vela:'Count your shots. Step into cover before reloading.',
  solstice:'Time protection just before impact. Early casts can leave allies exposed.',
  ferrite:'Watch your polarity. A push can save the enemy as easily as it can save you.',
  cadence:'Plan the notes of your next song before committing to a fight.',
  mirelle:'Let enemies come through your brambles. Protect the route back to your team.',
  knell:'Use the delay on your strike to cut off escape routes.',
  zephyr:'Line up the return flight of your quill before vaulting away.',
  prism:'Set up a crossfire at a narrow crossing. Reposition when enemies get too close.',
  grubnak:'Send goblins to flank, then leap in together. Recall the horde before an area spell lands.'
};
export function pinnedFor(id){
  const goal=read('goal.'+id,null);
  return ITEM_BY_ID[goal]?.tier>=3?goal:null;
}
export function placeTeam(game){
  const lane=Number($('hall-lane').value),p=game.player;
  const swap=game.units.find(u=>u.team===p.team&&u.kind==='hero'&&u.lane===lane&&!u.isPlayer);
  if(swap){swap.lane=p.lane;p.lane=lane;}
}
function filterHeroes(){
  const filter=$('hero-filter').value;
  let count=0;
  for(const card of $('hero-grid').children){
    const id=card.dataset.hero;
    card.hidden=filter==='Favorites'?!favorites.has(id):filter&&!([HEROES[id].specialty?.label,...(classes[id]||'').split(' ')].includes(filter));
    if(!card.hidden)count++;
  }
  $('hero-count').textContent=count+' HERO'+(count===1?'':'ES');
  $('empty-roster').hidden=!!count;
  $('hero-grid').hidden=!count;
}
let active;
function updateFavorite(){
  const starred=favorites.has(active.id);
  $('favorite-hero').textContent=starred?'★':'☆';
  $('favorite-hero').setAttribute('aria-pressed',String(starred));
  for(const card of $('hero-grid').children)card.classList.toggle('favorite',favorites.has(card.dataset.hero));
}
export function launchMenu(profile,select,legacyPortrait){
  const grid=$('hero-grid');
  for(const h of Object.values(HEROES)){
    const card=element('button',null,'hero-card'),face=element('canvas');
    card.dataset.hero=h.id;card.title=h.name+' · '+h.role;card.style.setProperty('--hero-color',h.color);
    face.width=face.height=128;face.setAttribute('aria-hidden','true');
    card.append(face,element('strong',h.name));grid.append(card);
    if(!paintPortrait(face,h.id))legacyPortrait(face,h.id,128,heroCosmetics(profile,h.id));
    card.onclick=()=>select(h.id);
  }
  $('hero-filter').onchange=()=>{filterHeroes();grid.scrollTop=0;};
  $('open-heroes').onclick=()=>{$('hero-filter').value='';filterHeroes();grid.querySelector('.selected')?.focus();};
  $('favorite-hero').onclick=()=>{
    if(favorites.has(active.id))favorites.delete(active.id);else favorites.add(active.id);
    write('favorite.'+active.id,favorites.has(active.id));updateFavorite();filterHeroes();
  };
  $('guidebook-close').onclick=()=>$('guidebook').close();
  const open=(title,populate)=>{
    $('guidebook-title').textContent=title;
    const body=$('guidebook-body');body.replaceChildren();populate(body);
    $('guidebook').showModal();body.scrollTop=0;
  };
  // Mirror the match hotkeys only while the gallery owns the screen.
  document.addEventListener('keydown',event=>{
    if(event.defaultPrevented||event.repeat||event.altKey||event.metaKey||event.ctrlKey||
       $('menu-screen').hidden||document.querySelector('dialog[open]')||
       event.target.closest?.('input,select,textarea,[contenteditable]'))return;
    const slot=['KeyP','KeyQ','KeyE','KeyR','KeyF'].indexOf(event.code);
    if(slot<0)return;
    event.preventDefault();
    $('hall-skills').children[slot]?.click();
  });
  $('open-draft').onclick=()=>open('Solo draft',draftRoom);
  $('difficulty').addEventListener('change',syncDraft);
  $('open-armory').onclick=()=>open('Grand Armory · '+active.name,armory);
  $('open-paths').onclick=()=>open('Paths of Power · '+active.name,talents);
  $('open-career').onclick=()=>open('Career',body=>career(body,profile));
  $('hall-lane').value=['0','1','2'].includes(read('lane','1'))?read('lane','1'):'1';
  $('hall-lane').onchange=()=>write('lane',$('hall-lane').value);
}
export function selectHero(id,profile,legacyPortrait){
  active=HEROES[id];syncDraft();
  const grid=$('hero-grid'),first=!grid.querySelector('.selected');
  for(const card of grid.children){
    const selected=card.dataset.hero===id;
    card.classList.toggle('selected',selected);
    card.setAttribute('aria-pressed',String(selected));
  }
  filterHeroes();updateFavorite();
  if(first)requestAnimationFrame(()=>grid.querySelector('.selected')?.scrollIntoView({block:'nearest'}));
  $('menu-screen').style.setProperty('--accent',active.color);
  $('hall-name').textContent=active.name;
  $('hall-role').textContent=active.role;
  $('hall-skills').replaceChildren();
  const info=$('hero-detail');info.replaceChildren();
  const skill=element('article',null,'hall-ability');
  const level=classes[id]?.includes('Beginner')?'Beginner': ['grubnak','cadence','ferrite','solstice','zephyr','prism'].includes(id)?'Advanced':'Intermediate';
  const stats=element('div',null,'hall-stats');
  for(const [name,value] of [['Health',active.hp],['Damage',active.damage],['Reach',active.range]]){
    const tag=element('div');tag.append(element('b',value),element('small',name));stats.append(tag);
  }
  info.append(skill,element('small',level,'hero-difficulty'),element('h3',active.title),element('p',active.description),stats,element('p',hints[id]));
  if(active.specialty)info.append(element('p','Online · '+active.specialty.description,'online-specialty'));
  const choices=[active.passive,...active.abilities];
  choices.forEach((obj,i)=>{
    if(!obj)return;
    const key='PQERF'[i],button=element('button');
    button.title=key+' · '+obj.name;
    button.setAttribute('aria-keyshortcuts',key);
    button.setAttribute('aria-label',i?'Demonstrate '+obj.name:'Inspect '+obj.name);button.style.setProperty('--tone',obj.color||active.color);
    button.append(icon(i?'ability':'passive',i?obj:{...obj,color:active.color}),element('kbd',key));
    $('hall-skills').append(button);
    const describe=()=>{
      for(const b of $('hall-skills').children)b.setAttribute('aria-pressed',String(button===b));
      skill.replaceChildren(element('small',i?'Level '+obj.unlock+'   /   '+obj.mana+' MP   /   '+obj.cooldown+'s':'Passive'),
        element('h3',obj.name),element('p',obj.description));
    };
    if(!i)describe();
    button.onclick=()=>{
      describe();previewCast(i?obj:null);
      // Scroll the independent info panel only, never the stage or page.
      const panel=info.closest('.hall-info');
      panel.scrollTop+=skill.getBoundingClientRect().top-panel.getBoundingClientRect().top-14;
    };
  });
  const cosmetics=heroCosmetics(profile,id);
  legacyPortrait($('hall-fallback'),id,192,cosmetics);
  showcase(id,cosmetics);
}
function armory(body){
  body.append(element('p','Pin a goal to start your next match with its recipe in the shop. Prices include the full recipe.'));
  const query=element('input');query.type='search';query.placeholder='Search by item, bonus or passive';query.setAttribute('aria-label',query.placeholder);
  const list=element('div',null,'guide-items');
  body.append(query,list);
  const names=['','Common','Rare','Epic','Legendary','Mythic'];
  const suggested=recommendedItems({heroId:active.id,items:[]}).map(item=>item.id);
  const sorted=[...ITEMS].sort((a,b)=>Number(suggested.includes(b.id))-Number(suggested.includes(a.id))||b.tier-a.tier);
  for(const item of sorted){
    const card=element('article'),plan=itemPlan(null,item.id);
    const title=element('h3',item.name);
    card.append(icon('item',item),element('small',names[item.tier]+' · '+plan.cost+' gold'+(suggested.includes(item.id)?' · Suggested':'')),title,element('p',describeBonuses(item)||item.description));
    if(item.passive)card.append(element('p',item.passive.name+' · '+item.passive.description));
    if(item.requires.length)card.append(element('p','Requires '+item.requires.map(id=>ITEM_BY_ID[id].name).join(' + ')));
    if(item.tier>=3){
      const pin=element('button');pin.dataset.goal=item.id;card.append(pin);
      pin.onclick=()=>{write('goal.'+active.id,pinnedFor(active.id)===item.id?null:item.id);mark();};
    }
    list.append(card);
  }
  function mark(){
    const goal=pinnedFor(active.id);
    for(const b of list.querySelectorAll('button')){
      const pinned=b.dataset.goal===goal;
      b.setAttribute('aria-pressed',String(pinned));b.textContent=pinned?'✓ Pinned · remove':'Pin build goal';
    }
  }
  mark();query.oninput=()=>{for(const card of list.children)card.hidden=!card.textContent.toLowerCase().includes(query.value.trim().toLowerCase());};
}
function talents(body){
  body.append(element('p','Plan one talent per level. Your selections are highlighted in battle. Select again to clear.'));
  for(const tier of active.talents){
    const row=element('div',null,'guide-tier');
    body.append(element('h3','Level '+tier.level),row);
    const mark=()=>{const choiceId=getTalentPlan(active.id)[tier.level];for(const b of row.children)b.setAttribute('aria-pressed',String(b.dataset.choice===choiceId));};
    for(const choice of tier.choices){
      const button=element('button');button.dataset.choice=choice.id;
      button.append(icon('talent',choice),element('h4',choice.name),element('p',choice.description));row.append(button);
      button.onclick=()=>{setTalentPlan(active.id,tier.level,button.getAttribute('aria-pressed')==='true'?null:choice.id);mark();};
    }
    mark();
  }
}
function history(){
  const past=read('matches',[]);
  return Array.isArray(past)?past.filter(row=>row&&byId(row.heroId)).slice(0,30):[];
}
function career(body,profile){
  const entries=Object.entries(profile.heroes).sort((a,b)=>b[1].xp-a[1].xp);
  const wins=entries.reduce((n,[,p])=>n+p.wins,0),games=entries.reduce((n,[,p])=>n+p.matches,0);
  body.append(element('h3',games+' matches  ·  '+wins+' wins  ·  '+(games?Math.round(100*wins/games):0)+'% win rate'));
  if(!games)body.append(element('p','Complete a match to earn mastery and see your first result here.'));
  for(const [id,p] of entries)if(p.matches)body.append(element('p',HEROES[id].name+' · '+p.xp+' XP · '+p.wins+' wins in '+p.matches+' games'));
  body.append(element('h3','Recent matches on this device'));
  for(const entry of history()){
    const row=element('article',null,'match-row');
    row.append(element('b',entry.won?'Victory':'Defeat'),element('span',HEROES[entry.heroId].name+'  ·  '+entry.kda),
      element('small',entry.elapsed+'  /  '+new Date(entry.date).toLocaleDateString()));
    body.append(row);
  }
}
export function summarize(game,elapsed){
  const hero=game.player;
  const kda=p=>[p.kills,p.deaths,p.assists].join(' / ');
  const rows=history().filter(row=>row.id!==game.matchId);
  rows.unshift({id:game.matchId,heroId:hero.heroId,won:game.winner===hero.team,date:Date.now(),elapsed,kda:kda(hero)});
  write('matches',rows.slice(0,30));
  $('end-record')?.remove();
  const record=element('details');record.id='end-record';
  const heroes=game.finalRoster||game.units.filter(u=>u.kind==='hero');
  const score=p=>{
    const m=p.metrics||{};
    return p.kills+0.65*p.assists+1.5*((m.beastsCaptured||0)+(m.towersDestroyed||0))
      +((m.damageToHeroes||0)+(m.healingDone||0)+(m.shieldingDone||0))/1200-0.4*p.deaths;
  };
  const mvp=heroes.filter(h=>h.team===game.winner).sort((a,b)=>score(b)-score(a))[0];
  record.append(element('summary','MVP · '+(HEROES[mvp?.heroId]?.name||'—')+'     /     View teams & builds'));
  for(const team of [game.winner,1-game.winner]){
    record.append(element('h3',team?'Rose':'Azure'));
    for(const p of heroes.filter(p=>p.team===team)){
      const hero=HEROES[p.heroId],build=element('p');
      const talents=hero.talents.map(t=>t.choices.find(c=>c.id===p.talents?.[t.level])?.name).filter(Boolean);
      const portrait=element('canvas');portrait.width=portrait.height=100;
      if(paintPortrait(portrait,p.heroId))build.append(portrait);
      build.append(element('b',hero.name+' · '+kda(p)+' · Level '+p.level));
      const m=p.metrics;
      if(m)build.append(element('span',Math.round(m.damageToHeroes||0)+' hero damage · '+Math.round((m.healingDone||0)+(m.shieldingDone||0))+' healing & shielding · '+((m.beastsCaptured||0)+(m.towersDestroyed||0))+' objectives'));
      if(p.items?.length)build.append(element('span',equipped(p).map(item=>item.name).filter(Boolean).join(', ')));
      if(talents.length)build.append(element('span',talents.join(', ')));
      record.append(build);
    }
  }
  const moments=game.events?.filter(e=>['tower','beast','kill','end'].includes(e.type)).slice(-12)||[];
  if(moments.length){
    record.append(element('h3','Closing moments'));
    for(const e of moments){
      const t=Math.max(0,Math.floor(e.time));
      record.append(element('p',Math.floor(t/60)+':'+String(t%60).padStart(2,'0')+'  ·  '+e.text));
    }
  }
  $('end-mastery').after(record);
}

// One local plan per player hero. It never overrides an online seat or save.
const customTeams=new Map();
export function soloDraft(id){
  const count=2+(DIFFICULTIES[$('difficulty').value]?.enemyHeroes||3);
  return customTeams.get(id)?.slice(0,count)??null;
}
function syncDraft(){
  if(!active)return;
  const custom=!!soloDraft(active.id)?.some(Boolean);
  $('open-draft').classList.toggle('has-draft',custom);
  $('start-match').querySelector('small').textContent=custom?'Custom solo':'Solo match';
}
function draftRoom(body){
  const count=DIFFICULTIES[$('difficulty').value]?.enemyHeroes||3;
  const plan=soloDraft(active.id)||[];
  const seats=[];
  body.append(element('h3',active.name+' · '+DIFFICULTIES[$('difficulty').value].name),
    element('p','Set the bots for your next solo match with this hero. Open seats use the normal draft. Picks apply until you reset them or leave the game.'));
  const groups=element('div',null,'draft-groups');body.append(groups);
  for(const team of [0,1]){
    const side=element('section');
    side.append(element('h3',team?'Rose · Rivals':'Azure · Allies'));
    for(let i=0;i<(team?count:2);i++){
      const label=element('label'),face=element('canvas'),select=element('select');
      const slot=seats.length;
      seats.push({select,face});
      face.width=face.height=120;
      select.setAttribute('aria-label',(team?'Rival ':'Ally ')+(i+1));
      select.append(new Option('Auto pick',''));
      for(const h of Object.values(HEROES))if(h.id!==active.id)select.append(new Option(h.name+' · '+h.specialty.label,h.id));
      select.value=plan[slot]||'';
      select.onchange=refresh;
      label.append(face,select);side.append(label);
    }
    groups.append(side);
  }
  function refresh(){
    const reserved=new Set(seats.map(s=>s.select.value).filter(Boolean));
    for(const {select,face} of seats){
      for(const opt of select.options)opt.disabled=opt.value!==select.value&&reserved.has(opt.value);
      const ctx=face.getContext('2d');ctx.clearRect(0,0,120,120);
      if(!select.value||!paintPortrait(face,select.value)){
        ctx.fillStyle=HEROES[select.value]?.color||'#ffdf94';
        ctx.font='bold 58px Georgia';ctx.textAlign='center';ctx.fillText((HEROES[select.value]?.name||'?')[0],60,82);
      }
    }
  }
  const reset=element('button','Reset draft'),apply=element('button','Use this draft');
  reset.onclick=()=>{for(const seat of seats)seat.select.value='';refresh();customTeams.delete(active.id);syncDraft();};
  apply.onclick=()=>{customTeams.set(active.id,seats.map(s=>s.select.value));syncDraft();$('guidebook').close();};
  body.append(reset,apply);
  refresh();
}
