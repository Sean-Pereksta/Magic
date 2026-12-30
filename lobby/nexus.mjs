import { icon } from './nexus-icons.mjs';
const $=id=>document.getElementById(id);
const el=(tag,cls,html='')=>{const node=document.createElement(tag);node.className=cls;node.innerHTML=html;return node};
const action=(label,fn,cls='nx-plain')=>{const button=el('button',cls,label);button.type='button';button.addEventListener('click',fn);return button};
const art='./assets/nexus/';
const features=['bannerlands','falsewake','stonefall','triplefrontier','trashtactics'];
const scenes=[
  ['cat','Cat <em>&amp;</em> Mouse','Build a hideout with friends and outsmart the cat.<br>Or play the cat and bring it all down.'],
  ['theinstitute','The Institute','Lead your House through two castle gates and bring the standard home. Play together or face a rival online or on a split screen.'],
  ['bannerlands','Bannerlands','Raise a capital and lead a siege across nine landscapes.'],
  ['falsewake','False Wake','Hundreds of commuters. One hidden hunter.<br>Rewind your sensors and catch the shot before it reaches you.'],
  ['triplefrontier','Triple Frontier','Command three fronts in Jay Johnson’s tactical card game.'],
  ['crowncouncil','Faction Forge','Draft an army, conquer a campaign or face a rival online.']
];
const dismissKey='gh.nexus.hideOffer';
function live(game){
  const filter=document.querySelector('[data-live-filter="'+game+'"]');
  if(!filter)return false;
  document.querySelector('[data-view="livelobbies"]').click();
  filter.click();return true;
}
function setupNav(api){
  const top=document.querySelector('.topbar-inner'),actions=top.querySelector('.header-actions');
  const brand=action('<img alt="" src="'+art+'logo.svg">Catnmice',()=>api.showView('discover'),'nx-brand');
  brand.setAttribute('aria-label','Catnmice home');
  top.querySelector('.brand').replaceWith(brand);
  const extra=el('div','nx-more');
  const toggle=action(icon('Menu',23),()=>{extra.hidden=!extra.hidden;toggle.setAttribute('aria-expanded',String(!extra.hidden))},'nx-plain nx-menu');
  toggle.title='More options';toggle.setAttribute('aria-label',toggle.title);toggle.setAttribute('aria-expanded','false');extra.hidden=true;
  extra.insertAdjacentHTML('beforeend','<button class="nx-plain nx-members">Members</button>');extra.firstElementChild.onclick=event=>{event.stopPropagation();close();$('memberToggle').click()};
  const close=()=>{extra.hidden=true;toggle.setAttribute('aria-expanded','false')};
  const map=[['discover','Discover','Compass'],['singleplayer','Games','Gamepad2'],['livelobbies','Lobbies','Users'],['rankings','Rankings','Trophy'],['forum','Forum','MessagesSquare']];
  for(const nav of document.querySelectorAll('.main-nav,.mobile-nav')){
    const buttons=map.map(([view,title,symbol])=>{
      const btn=nav.querySelector('[data-view="'+view+'"]')||action('',()=>api.showView(view));
      btn.dataset.view=view;btn.className='nav-btn';btn.innerHTML=icon(symbol,22)+'<span>'+title+'</span>';
      return btn;
    });
    const others=[...nav.querySelectorAll('button')].filter(b=>!buttons.includes(b));
    if(nav.matches('.main-nav'))extra.append(...others);
    nav.replaceChildren(...buttons);
  }
  const search=$('cnmSearchForm'),submit=search.querySelector('button');
  $('cnmSearch').placeholder='Search games';submit.innerHTML=icon('Search',18);submit.setAttribute('aria-label','Search games');
  const searchBtn=action(icon('Search',21),()=>{top.classList.toggle('nx-searching');if(top.classList.contains('nx-searching'))$('cnmSearch').focus()},'nx-plain nx-search-btn');
  searchBtn.setAttribute('aria-label','Open search');top.insertBefore(search,actions);
  const hideSearch=()=>{top.classList.remove('nx-searching');if($('cnmSearchResults'))$('cnmSearchResults').hidden=true;$('cnmSearch').setAttribute('aria-expanded','false')};
  search.addEventListener('submit',hideSearch);
  const join=action('Create account',()=>api.openAccount('create'),'nx-primary nx-join');
  $('memberToggle').innerHTML=icon('Users');$('inviteToggle').querySelector('svg')?.replaceWith(el('span','nx-bell',icon('Bell',21)));
  const account=$('accountButton');account.replaceChildren(el('span','nx-face'),$('accountButtonText'));
  actions.prepend(searchBtn);actions.append(join,toggle,extra);
  extra.insertAdjacentHTML('beforeend','<a href="/hub/download.html" target="_top">'+icon('MonitorDown')+' Windows Game Hub</a>');
  document.addEventListener('click',event=>{if(!toggle.contains(event.target))close();if(!search.contains(event.target)&&!searchBtn.contains(event.target))hideSearch()});
  document.addEventListener('keydown',event=>{if(event.key==='Escape'){if(!extra.hidden){close();toggle.focus()}if(top.classList.contains('nx-searching')){hideSearch();searchBtn.focus()}}});
  const strip=el('div','nx-tabs');
  for(const [key,title,symbol] of [['livelobbies','Live servers','Radio'],['multiplayer','Waiting rooms','Users']]){
    const button=action(icon(symbol,18)+title,()=>document.querySelector('[data-view="'+key+'"]').click());
    button.dataset.lobbyTab=key;strip.append(button);
  }
  const download=document.querySelector('.desktop-hub-download');
  $('mainContent').prepend(strip);
  const mine=action(icon('Heart',18)+' My games',()=>api.showView('mygames'),'nx-outline');
  $('view-singleplayer').querySelector('.section-head')?.append(mine);
  return view=>{
    hideSearch();close();
    strip.hidden=!['livelobbies','multiplayer'].includes(view);
    if(download)download.hidden=view!=='discover'&&strip.hidden;
    strip.querySelectorAll('button').forEach(b=>b.classList.toggle('selected',view===b.dataset.lobbyTab));
    for(const btn of document.querySelectorAll('.main-nav button,.mobile-nav button')){
      const on=btn.dataset.view===({multiplayer:'livelobbies',mygames:'singleplayer'}[view]||view);
      btn.classList.toggle('active',on);if(on)btn.setAttribute('aria-current','page');else btn.removeAttribute('aria-current');
    }
  };
}
function setupHome(api){
  const home=$('view-discover'),offer=$('cnmProfileOffer');
  const hero=el('section','nx-hero');
  hero.setAttribute('aria-label','Game spotlight');
  const old=home.querySelector('.arcade-welcome');old.replaceWith(hero);
  const stage=el('div','nx-stage'),copy=el('div','nx-copy'),controls=el('div','nx-controls'),dots=el('div','nx-dots');
  const slides=scenes.filter(([k])=>api.games.some(g=>g.key===k));
  let current=0;
  function heart(game){
    const b=action(icon('Heart',20),async()=>{b.disabled=true;try{await api.toggleFavorite(game.key)}finally{b.disabled=false;sync()}},'nx-heart');
    b.dataset.favorite=game.key;b.setAttribute('aria-label','Favorite '+game.title);
    return b;
  }
  function sync(){for(const b of home.querySelectorAll('[data-favorite]'))b.setAttribute('aria-pressed',String(api.favorites().has(b.dataset.favorite)))}
  function slide(i){
    current=(i+slides.length)%slides.length;
    const [key,title,caption]=slides[current],g=api.getGame(key);
    const image=new Image();image.alt='';image.src=key==='cat'?art+'chase.webp':key==='theinstitute'?'./assets/game-heroes/the-institute.webp':key==='falsewake'?'./assets/game-heroes/false-wake.webp':g.imagePath;image.onerror=()=>image.remove();
    stage.replaceChildren(image);hero.dataset.scene=key;
    copy.innerHTML='<div class="nx-eyebrow">'+icon('Sparkle',17)+' Game spotlight</div><h1 id="cnmDiscoverTitle">'+title+'</h1><p>'+caption+'</p>';
    const bar=el('div','nx-play');
    if(g.modes.includes('multi')){
      bar.append(action(icon('Users')+(key==='theinstitute'?'Online lobbies':g.liveLobbyGame?'Find a lobby':'Play online'),()=>key==='theinstitute'?api.joinOnlineGame(g,true):api.findLobby(key),'nx-primary'));
    }
    if(g.modes.includes('single')){
      const online=g.modes.includes('multi');
      bar.append(action(icon('Play',18)+(key==='theinstitute'?'Solo / Split screen':online?'Play solo':'Play now'),()=>api.playSingle(g,true),online?'nx-outline':'nx-primary'));
    }
    bar.append(heart(g));
    copy.append(bar);sync();
    if(current||hero.isConnected)copy.animate?.([{opacity:.2,transform:'translateY(8px)'},{opacity:1,transform:'none'}],{duration:matchMedia('(prefers-reduced-motion:reduce)').matches?0:280});
    [...dots.children].forEach((d,n)=>d.setAttribute('aria-pressed',String(n===current)));
  }
  slides.forEach(([key],i)=>{const b=action('',()=>slide(i));b.setAttribute('aria-label','Show '+api.getGame(key).title);dots.append(b)});
  for(const [dir,iconName] of [[-1,'ChevronLeft'],[1,'ChevronRight']]){
    const b=action(icon(iconName),()=>slide(current+dir),'nx-outline');b.setAttribute('aria-label',dir===1?'Next game':'Previous game');controls.append(b);
  }
  let swipe;hero.addEventListener('touchstart',e=>{swipe=e.touches[0]},{passive:true});
  hero.addEventListener('touchend',e=>{const t=e.changedTouches[0];if(!swipe||!t)return;const dx=t.clientX-swipe.clientX;if(Math.abs(dx)>65&&Math.abs(dx)>2*Math.abs(t.clientY-swipe.clientY))slide(current-Math.sign(dx));swipe=null},{passive:true});
  const motes=el('span','nx-motes');motes.setAttribute('aria-hidden','true');
  for(let i=0;i<16;i++)motes.insertAdjacentHTML('beforeend','<i style="left:'+(38+i*37%60)+'%;top:'+(48+i*53%48)+'%;animation-delay:-'+(i*.47)+'s"></i>');
  hero.append(stage,motes,copy,dots,controls);slide(0);
  const join=$('cnmCreateProfile');join.className='nx-primary';join.textContent='Create account';
  let dismissed=false;try{dismissed=localStorage.getItem(dismissKey)==='1'}catch{}
  const dismiss=()=>{dismissed=true;try{localStorage.setItem(dismissKey,'1')}catch{}offer.classList.add('nx-dismissed');if(home.classList.contains('active'))hero.querySelector('.nx-primary').focus({preventScroll:true})};
  const close=action(icon('X',22),dismiss,'nx-plain nx-x');close.setAttribute('aria-label','Dismiss account invitation');
  offer.replaceChildren(el('div','nx-mouse',icon('Sparkles',20)),el('div','nx-pitch','<strong>Give your wins a home.</strong><p>Save favorites, track your Elo and earn portraits in ranked games.</p>'),join,action('Continue as guest',dismiss,'nx-outline'),close);
  offer.classList.toggle('nx-dismissed',dismissed);
  const featured=el('section','nx-featured','<div class="nx-heading"><h2>Multiplayer picks</h2></div>');
  featured.firstElementChild.append(action('Browse all games '+icon('ArrowRight',18),()=>api.browse('')));
  const tiles=el('div','nx-tiles');featured.append(tiles);
  for(const key of features){
    const g=api.games.find(game=>game.key===key);if(!g)continue;
    const tile=el('div','nx-tile');tile.dataset.gameKey=key;
    const btn=action('',()=>api.showGame(key),'nx-tile-action');
    btn.innerHTML='<span class="nx-cover"><img alt="" src="'+api.escapeHtml(g.imagePath)+'"></span><strong>'+api.escapeHtml(g.title.split(' · ')[0])+icon('ArrowUpRight')+'</strong><small>'+(key==='triplefrontier'?'Cards':api.escapeHtml(g.category))+' &nbsp; · &nbsp; Solo &amp; online</small>';
    btn.querySelector('img').onerror=e=>e.target.remove();
    tile.append(btn,heart(g));tiles.append(tile);
  }
  hero.after(offer,featured);
  $('cnmFlagshipTitle').textContent='Flagship games';
  const intro=$('accountModal').querySelector('.player-intro');
  intro.innerHTML='<div><strong>Choose your player name.</strong><p>After you verify your email, pick a permanent name for rankings and the forum. Your display name and portrait can change anytime.</p></div>';
  $('accountModal').prepend(intro);
  $('accountGuest').addEventListener('click',dismiss);
  function update(){
    const user=api.user(),signed=!!user.name;
    document.body.classList.toggle('nx-signed',signed);
    const face=document.querySelector('#accountButton .nx-face');
    face.innerHTML=signed?api.portrait(user.profile,36):'';
    $('accountButton').setAttribute('aria-label',signed?'Profile for '+user.name:'Sign in');
    $('accountButton').title=signed?user.name:'Sign in';
    sync();
  }
  return {update,sync};
}
function roomPanel(api){
  const panel=el('div','nx-room');$('currentLobbyState').after(panel);
  const update=()=>{
    const data=api.currentRoom();if(!data){panel.replaceChildren();return}
    const count=data.players?.length||0,limit=api.getMaxPlayers(data.gameType,data),finite=Number.isFinite(limit)&&limit>0;
    const created=data.createdAt?.toMillis?.()||Number(data.createdAt);
    const elapsed=Number.isFinite(created)&&created>0?Math.max(0,Math.floor((Date.now()-created)/60000)):null;
    panel.innerHTML='<div><span>'+icon('Users',16)+' Players</span><b>'+count+(finite?' / '+limit:'')+'</b></div><div><span>'+icon('Clock3',16)+' Open</span><b>'+(elapsed===null?'—':elapsed===0?'&lt; 1 min':elapsed+' min')+'</b></div><div><span>'+icon('Activity',16)+' Status</span><b>'+api.escapeHtml(data.status||'Waiting')+'</b></div>'+(finite?'<progress aria-label="Room occupancy" value="'+count+'" max="'+limit+'"></progress>':'');
  };
  setInterval(()=>{if(!document.hidden&&panel.offsetParent)update()},30000);return update;
}
export function mount(api){
  let identity,portraitHTML,forum,forumLoading,active='';
  function portrait(data,size=44){
    const legacy=data?.avatar?api.avatarMarkup(data.avatar):'';
    return '<span class="nx-portrait" style="width:'+Number(size)+'px;height:'+Number(size)+'px">'+(portraitHTML?.(data,legacy)||legacy||'<span class="nx-mouse"></span>')+'</span>';
  }
  function decorate(node,data){
    node.classList.remove('nx-equipped');
    if(!portraitHTML||!data?.nexus)return false;
    node.innerHTML=portraitHTML(data,api.avatarMarkup(data.avatar||'🎮'));node.classList.add('nx-equipped');return true;
  }
  Object.assign(api,{icon,portrait,showGame:key=>{
    const game=api.games.find(g=>g.key===key);if(!game)return;
    $('nxGame').querySelector('.modal-body').replaceChildren(api.gameCard(game));
    api.openModal('nxGame');
  },findLobby:key=>{
    const g=api.getGame(key);
    if(g.liveLobbyGame&&live(g.liveLobbyGame))return;
    if(g.multiplayerRoute||['realm','matchmaking'].includes(g.launchMode))return api.joinOnlineGame(g,true);
    $('lobbyGameFilter').value=key;$('lobbySearch').value='';$('lobbyVisibilityFilter').value='all';$('lobbySlotFilter').value='open';$('lobbyGameFilter').dispatchEvent(new Event('change'));api.showView('multiplayer');
  }});
  const nav=setupNav(api),home=setupHome(api),room=roomPanel(api);
  $('nxGame').addEventListener('click',event=>{
    if(event.target.closest('[data-live-game]'))api.closeModal();
  });
  const root=$('view-forum');
  function openForum(){
    if(forum)return forum.show();
    if(forumLoading)return;
    root.textContent='Opening community forum…';
    forumLoading=import('./nexus-forum.mjs?v=1').then(module=>module.mountForum({...api,root})).then(ctrl=>{
      forum=ctrl;if(active==='forum')forum.show();else forum.hide();
    }).catch(error=>{console.error(error);root.replaceChildren(action('Retry opening the forum',openForum,'nx-outline'))}).finally(()=>forumLoading=null);
  }
  // Keep a shareable filter through a reload. Leaving Waiting rooms or
  // selecting another game releases the filter without adding history.
  function syncFlightFilter(){
    const url=new URL(location.href);
    if(url.searchParams.has('lobby'))return;
    const selected=active==='multiplayer' && $('lobbyGameFilter').value==='falsewake';
    if(selected)url.searchParams.set('game','falsewake');
    else if(url.searchParams.get('game')==='falsewake')url.searchParams.delete('game');
    if(url.href!==location.href)history.replaceState(history.state,'',url);
  }
  $('lobbyGameFilter').addEventListener('change',syncFlightFilter);
  function navigate(view){
    if(active==='forum'&&view!=='forum')forum?.hide();
    const changing=!!active;
    active=view;nav(view);
    if(changing&&view!=='livelobbies'&&/^#(live-lobbies|rankings|profile|forum|discover|mygames|singleplayer|multiplayer)/.test(location.hash))history.replaceState(null,'',location.pathname+location.search);
    if(changing)syncFlightFilter();
    if(view==='forum')openForum();
    identity?.navigate(view);
  }
  function route(){
    const view=location.hash.slice(1);
    if((!view||view==='multiplayer') && new URLSearchParams(location.search).get('game')==='falsewake'){
      api.findLobby('falsewake');return;
    }
    if(['rankings','forum','profile','mygames','discover','singleplayer','multiplayer'].includes(view))api.showView(view);
  }
  function refresh(){home.update();identity?.refresh();if(active==='forum')forum?.refresh()}
  return {refresh,navigate,room,decorate,favorites:home.sync,start(invitation){
    document.body.classList.add('nx');room();home.update();
    navigate(document.querySelector('.view.active')?.id.slice(5)||'discover');
    if(!invitation)route();
    window.addEventListener('hashchange',route);
    $('view-rankings').textContent='Loading rankings…';
    import('./nexus-identity.mjs?v=2').then(async module=>{
      portraitHTML=module.portraitHTML;
      $('view-rankings').replaceChildren();
      identity=await module.mountIdentity(api);home.update();identity.navigate(active);
      if(active==='forum')forum?.refresh();
    }).catch(error=>{console.error(error);$('view-rankings').textContent='Rankings could not load. Please reload the lobby.'});
  }};
}
