import {troopGuide} from './strategy.js';
// Original engraved insignia and the ambient layer of the title screen.
const paths={
  Campaign:'M5 32V4m0 2c9-6 14 5 25 0l-4 7 4 7c-9 5-17-6-25 0M2 32h8M5 2v1m11 5-4 5 4 4 4-4Z',
  'Play Online':'m3 3 6 2 19 21-3 3L5 9ZM21 30l9-9M28 28l4 4M4 31l4-4M5 21l10 10M8 26l7-9m6-6 6-6 6-2-2 6-7 7m-6 5-7 8',
  'Your Decks':'m3 10 10-5 3 6 10-6 7 18-15 7-4-8-5 2Zm8 2 8 18m4-18 5 4-2 6-5-4Z',
  'The Forge':'M3 9h29l-2 6-8 4v5l5 4v2H9v-2l5-4v-5C8 18 4 15 3 9Zm6 5h20M18 2v3m-9-2 3 3m15-3-3 3',
  'How to Play':'M3 7q7-3 15 2 8-5 15-2v22q-7-3-15 2-8-5-15-2Zm15 2v21M7 13l7 1m-7 4 7 1m8-5 7-1m-7 6 7-1',
  'Practice against AI':'M18 4a14 14 0 1 1 0 28 14 14 0 1 1 0-28Zm0 7a7 7 0 1 0 0 14 7 7 0 1 0 0-14ZM18 1v7m0 20v7M1 18h7m20 0h7M16 18h4',
  gallery:'M3 10 18 2l15 8v16l-15 8-15-8zm0 0 15 9 15-9M18 19v15M10 6l16 8'
};
function emblem(label){
  const svg=document.createElementNS('http://www.w3.org/2000/svg','svg');
  svg.setAttribute('viewBox','0 0 36 36');svg.setAttribute('aria-hidden','true');
  const path=document.createElementNS(svg.namespaceURI,'path');path.setAttribute('d',paths[label]);
  svg.appendChild(path);return svg;
}
function embers(parent){
  const sheet=document.createElement('div');sheet.className='ff-coals';
  sheet.setAttribute('aria-hidden','true');
  for(let i=0;i<50;i++){
    const coal=document.createElement('i');
    // Keep menu decoration entirely independent of gameplay's random stream.
    coal.style.cssText='left:'+((i*71)%100)+'%;bottom:'+((i*37)%29-7)+'%;animation-delay:-'+(.73*i)+'s;animation-duration:'+(5+i%8)+'s';
    sheet.appendChild(coal);
  }
  parent.appendChild(sheet);
}
export function decorateMenu(panel,practice,explore){
  const el=name=>{const node=document.createElement('div');node.className=name;return node;};
  const find=selector=>panel.querySelector(selector);
  const sky=el('ff-horizon'),nav=el('ff-command'),footer=el('ff-loadout'),account=el('ff-account'),sign=el('ff-brand');
  try{if(JSON.parse(localStorage.getItem('ff.battleEffects'))?.reducedMotion)panel.classList.add('ff-quiet');}catch{}
  sky.setAttribute('aria-hidden','true');embers(sky);
  const title=find('.ff-title');title.replaceChildren();
  title.setAttribute('aria-label','FACTION FORGE');
  for(const word of ['Faction','Forge']){
    const line=document.createElement('span');line.textContent=word;title.appendChild(line);
  }
  const header=find('.ff-header');sign.append(title,find('.ff-subtitle'));
  const profile=find('.ff-player-summary');
  account.append(profile,...header.children);
  for(const child of [...panel.children]){
    if(child.matches('.ff-connection,.ff-button')&&child!==practice)account.append(child);
  }
  header.remove();
  nav.append(sign,find('.ff-status'));
  const live=find('.ff-active-match-actions');if(live)nav.appendChild(live);
  const actions=find('.ff-menu-actions'),more=find('.ff-menu-collection-actions');
  nav.append(actions,more);
  for(const action of nav.querySelectorAll('.ff-menu-action')){
    const name=action.querySelector('strong').textContent;
    action.prepend(emblem(name));
    if(!action.classList.contains('ff-menu-primary'))action.title=action.querySelector('span').textContent;
  }
  if(practice){practice.classList.add('ff-train');practice.prepend(emblem('Practice against AI'));actions.appendChild(practice);}
  const deck=find('.ff-menu-deck');if(deck)footer.append(deck);
  explore.prepend(emblem('gallery'));footer.append(explore);
  panel.prepend(sky,nav,account);panel.append(footer);
}

export function openGallery({panel,troops,initial,button,element,portrait}){
  const main=element('div','ff-gallery'),stage=element('div','ff-display'),side=element('div','ff-roster');
  const name=element('h2',''),info=element('p',''),choices=element('div','ff-species'),list=element('div','ff-model-list'),
    tools=element('div','ff-model-tools'),tiers=element('div','ff-model-tiers');
  const prompt=element('span','ff-rotate','Drag to rotate');
  const notes=element('div','ff-gallery-advice');
  name.setAttribute('aria-live','polite');
  const keys=Object.keys(troops);let key=initial||keys[0],tier=3,viewer,closed=false;
  const fallback=element('div','ff-model-fallback');
  const perform=button('Show action',()=>viewer?.perform(),'ff-button');
  perform.disabled=true;
  function refresh(){
    const troop=troops[key];
    name.textContent=troop.name;
    const guide=troopGuide(key,troop);
    info.textContent=(guide?.role||troop.faction)+'  /  '+(troop.role==='front'?'Front line':'Back line');
    notes.textContent=guide?[guide.strength,guide.weakness].join(' '):'';
    notes.hidden=!guide;
    if(viewer)viewer.choose(key,tier);
    else fallback.replaceChildren(portrait(key,tier));
    for(const child of choices.children)child.setAttribute('aria-pressed',String(troop.faction===child.textContent));
    for(const child of list.children)child.setAttribute('aria-pressed',String(key===child.dataset.key));
    [...tiers.children].forEach((child,i)=>child.setAttribute('aria-pressed',String(tier===i+1)));
  }
  function faction(value,first){
    list.replaceChildren();
    const group=keys.filter(k=>troops[k].faction===value);
    key=group.includes(first)?first:group[0];
    for(const id of group){
      const item=button(troops[id].name,()=>{key=id;refresh();},'ff-button');
      item.dataset.key=id;list.append(item);
    }
    refresh();
  }
  for(const f of new Set(keys.map(id=>troops[id].faction))){
    choices.append(button(f,()=>faction(f),'ff-button'));
  }
  ['I','II','III'].forEach((roman,i)=>{
    const tab=button(roman,()=>{tier=i+1;refresh();},'ff-button');
    tab.setAttribute('aria-label','Tier '+roman);tiers.appendChild(tab);
  });
  tools.append(tiers,perform);
  side.append(choices,notes,list);stage.append(fallback,info,name,prompt,tools);main.append(stage,side);panel.append(main);
  faction(troops[key].faction,key);
  import('./inspect.js').then(({inspect})=>{
    if(closed)return;
    viewer=inspect(stage,troops);viewer.choose(key,tier);
    fallback.hidden=true;perform.disabled=false;
  }).catch(()=>{
    prompt.textContent='Illustrated view';perform.hidden=true;
    viewer?.dispose();viewer=null;fallback.hidden=false;
  });
  return ()=>{closed=true;viewer?.dispose();};
}
