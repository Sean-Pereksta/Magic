'use strict';

const $ = (selector) => document.querySelector(selector);
const host = window.hub;
const sections = {Library:'library','Live Lobbies':'lobbies','Server Manager':'server',Rankings:'rankings',Downloads:'downloads',Settings:'settings'};
const spotlights = ["cat","ironthrone","bannerlands","pirates","apestogetherstrong","stonefall"];
const highlights = spotlights;
let hideInvitation = false;
try { hideInvitation = window.localStorage.getItem('hub.invite.dismissed') === '1'; } catch {}
const shortTitles = {bannerlands:'Bannerlands'};
const filters = ['All games','Installed','Offline Ready','Multiplayer','Favorites'];
const rankingIds = ['trashtactics','bannerlands','cat'];
const localLobbyGames = ['trashtactics','bannerlands','cat','lastsignal'];
const lobbyRefreshMs = 30000;
const lobbyPhases = {waiting:'In lobby',playing:'In game',racing:'Racing',finished:'Match finished'};
const view = $('#view');
const dialog = $('#dialog');
let state = {catalog:{games:[]},settings:{}};
let page = 'Library', detailId = '', filter = 'All games', query = '', feature = 0, rankGame = 'trashtactics';
let sequence = 0, rankSequence = 0, statusTimeout, snapshotKey = '';
let stopServerDiagnostics = () => {};
let lobbyGame = '', lobbyQuery = '', lobbyGroups = [], lobbyLoaded = false, lobbyFailed = false, lobbyPending = false;
let lobbyRefreshTimer, lobbyExpiryTimer;
const inProgress = new Set();
const serverDrafts = new Map();
const serverStatusLabels = {offline:'Stopped',starting:'Starting',online:'Online','lan-only':'Local network only',stopping:'Stopping'};
const matches = (id) => games().find(game => game.id === id);
const games = () => Array.isArray(state.catalog?.games) ? state.catalog.games : [];
const esc = (value) => String(value ?? '').replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
const attr = esc;
const fmt = (value) => Number(value).toLocaleString();
const title = (game) => shortTitles[game.id] || game.title;
const ids = (list) => Array.isArray(list) ? list.map(item => typeof item === 'string' ? item : item.id || item.key || item.gameId) : [];
const installed = (id) => ids(state.installed).includes(id);
const favorite = (id) => ids(state.favorites).includes(id);
const guest = () => !state.profile || state.profile.guest === true || state.profile.isGuest === true || state.profile.id === 'guest' || String(state.profile.id || '').startsWith('guest:');
const multiplayer = (game) => (game.modes || []).includes('multi') || (game.actions || []).some(a => ['lobby','live','online'].includes(a.type));
const packs = () => games().filter(game => game.offline);
const supported = (g) => g.offline && (installed(g.id) || g.offline.available !== false);
const playsLocally = (game) => localLobbyGames.includes(game.id) || game.offline?.type === 'native-windows';
const usesSeparateOnlineEdition = (game) => ['mobamania','stonefall','pixelshooter'].includes(game.id) && Boolean(game.multiplayerRoute);
const normalize = (value) => String(value || '').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').toLowerCase();

function mediaPath(path) {
  if (typeof path !== 'string' || !/^[a-z0-9/_\-. %()]+$/i.test(path) || path.includes('..') || path.startsWith('/') || path.includes('%')) return '';
  return '../content/' + path;
}
function imageFor(game, size = 'card') {
  if (game.id === 'cat' && size === 'hero') return 'art/nexus/chase.webp';
  if (['cat','bannerlands','trashtactics'].includes(game.id)) return 'art/' + game.id + '-' + size + '.webp';
  return mediaPath(size === 'hero' ? game.hero || game.art : game.art || game.hero);
}
function accentFor(id) {
  const features = {bannerlands:0,trashtactics:2,cat:4};
  return features[id] ?? Array.from(id).reduce((n,c)=>(n*31+c.charCodeAt(0))%12,0);
}
function btn(label, action, data = {}, style = '', symbol = '') {
  const attrs = Object.entries(data).map(([name,value]) => 'data-' + name + '="' + attr(value) + '"').join(' ');
  return `<button type="button" class="button ${style}" data-action="${action}" ${attrs}>${symbol ? icon(symbol) : ''}${esc(label)}</button>`;
}
function titleLine(label, count) {
  return `<h2>${esc(label)}${count === undefined ? '' : '<span class="total-tag">' + fmt(count) + '</span>'}</h2>`;
}
function message(text) {
  const status = $('#status');
  status.textContent = text;
  status.classList.toggle('active', Boolean(text));
  clearTimeout(statusTimeout);
  if (text) statusTimeout = setTimeout(() => {status.classList.remove('active');},6500);
}
function safeAvatar(value) {
  if (!value || typeof value !== 'string') return '';
  try {
    const url = new URL(value);
    return url.protocol === 'https:' || /^data:image\/(?:png|jpeg|webp|gif);base64,/i.test(value) ? url.href : '';
  } catch {return '';}
}
function profileName(profile) {return profile?.name || profile?.displayName || profile?.username || 'Guest';}
function identityArt(profile) {
  const index = profile?.portrait;
  if (Number.isInteger(index) && index>=0 && index<15) {
    return '<span class="portrait portrait-'+index+'" aria-hidden="true"></span>';
  }
  const avatar=safeAvatar(profile?.avatar || profile?.photoURL);
  return avatar ? '<img alt="" src="'+attr(avatar)+'">' : guest() ? icon('user') : esc(profileName(profile).slice(0,1).toUpperCase());
}
function chrome() {
  const hosted = (state.servers || []).filter(s=>s.running).length;
  $('#navigation').innerHTML = Object.entries(sections).map(([name,symbol]) =>
    `<button class="nav-link" data-go="${name}" aria-label="${name}" title="${name}" ${name === page ? 'aria-current="page"' : ''}>${icon(symbol)}<span>${name==='Server Manager'?'Hosting':name}</span>${name==='Server Manager'&&hosted?'<b class="host-count">'+hosted+'</b>':''}</button>` +
    (name==='Rankings'?`<button class="nav-link" data-action="community" data-section="forum" title="Forum" aria-label="Forum">${icon('forum')}<span>Forum</span></button>`:'')).join('');
  $('#page-title').hidden = page==='Library';
  $('#page-title').textContent = page;
  document.title = (detailId && matches(detailId) ? title(matches(detailId)) : page) + ' · Catnmice Game Hub';
  const online = typeof state.online === 'boolean' ? state.online : navigator.onLine;
  const connection = $('#connection');
  connection.dataset.status = online ? 'online' : 'offline';
  connection.textContent = online ? 'Online' : 'Offline';
  $('#username').textContent = profileName(state.profile);
  $('#profile-type').textContent = guest() ? 'Guest profile' : 'Catnmice profile';
  $('#rail-login').hidden = !guest();
  $('#rail-avatar').innerHTML = identityArt(state.profile);
  $('#rail-avatar').dataset.frame = state.profile?.border ?? '';
  document.body.classList.toggle('reduced', Boolean(state.settings?.reducedMotion));
  $('#main').setAttribute('aria-label',page);
}
async function refresh(redraw = true) {
  const request = ++sequence;
  let next;
  if (host) next = await host.invoke('state',{});
  else {
    const response = await fetch('../content/catalog.json');
    if (!response.ok) throw new Error('The bundled catalog could not be loaded.');
    next = {catalog:await response.json(), settings:{}, online:navigator.onLine};
  }
  if (request !== sequence) return;
  const key = JSON.stringify(next);
  if (key === snapshotKey) return;
  snapshotKey = key;
  state = {...next,catalog:next.catalog || {games:[]},settings:next.settings || {}};
  if (redraw) render();
  else chrome();
}
function navigate(to,id = '') {
  if (!(to in sections)) return;
  page = to; detailId = id; query = ''; $('#search').value = '';
  if (dialog.open) dialog.close();
  render();
  if (!state.settings.reducedMotion && !window.matchMedia?.('(prefers-reduced-motion: reduce)').matches)
    view.animate?.([{opacity:0,transform:'translateY(9px)'},{opacity:1,transform:'translateY(0)'}],{duration:220,easing:'ease-out'});
  window.scrollTo(0,0);$('#main').focus({preventScroll:true});
}
function onlinePlay(game) {
  const actions = game.actions || [];
  return actions.find(a => ['lobby','online','live'].includes(a.type)) || actions.find(a => a.type === 'single') || actions[0] || {};
}
function hostLobby(game) {
  const managed = (state.servers || []).some(server => server.id === game.id);
  const local = playsLocally(game) || (!managed && game.hostRoute);
  return (local ? btn('Host Lobby','play',{id:game.id,mode:'host'},'glass','lobbies') : '') +
    (managed ? btn(local ? 'Manage server' : 'Host Lobby','server-manager',{id:game.id},'glass','server') : '');
}
function launchButton(game, compact = false) {
  if (playsLocally(game)) return btn('Play','play',{id:game.id,mode:'offline'},'gold','play');
  const offline = installed(game.id) && (state.online === false || game.hotseatRoute || usesSeparateOnlineEdition(game));
  const mode = offline ? 'offline' : 'online';
  const action = (game.actions || []).find(a => a.type === 'single') || onlinePlay(game);
  return btn(compact ? 'Play' : offline ? 'Play Offline' : 'Play', 'play', {id:game.id,mode,kind:action.type || ''}, 'gold','play');
}
function hero(game, isDetail = false) {
  const rendered = spotlights.filter(id => matches(id));
  const subtitle = game.id === 'bannerlands' ? '<p class="hero-subtitle">The War of Crowns</p>' : '';
  const name = title(game);
  const cat = game.id==='cat';
  const intro = cat && !isDetail ? 'Build a hideout with friends and outsmart the cat. Or play the cat and bring it all down.' : game.description;
  const actions = isDetail ? gameControls(game) :
    (cat ? btn('Find a lobby','game-lobbies',{id:'cat'},'gold','lobbies') +
       btn('Play solo','play',{id:'cat',mode:'offline'},'glass','play') :
       launchButton(game)) +
    btn('Game details','detail',{id:game.id},'glass','info');
  return `<article class="hero ${cat?'chase':''} tone-${accentFor(game.id)}">
    <img class="hero-art" src="${attr(imageFor(game,'hero'))}" alt="">
    <div class="hero-body"><p class="eyebrow">${icon(isDetail ? 'gamepad' : 'spark')}${isDetail ? esc(game.category || 'Game') : 'Game spotlight'}</p>
    <h2 class="hero-title">${cat?'Cat <em>&amp;</em> Mouse':esc(name)}</h2>${subtitle}<p class="hero-desc">${esc(intro)}</p>
    <div class="controls">${actions}</div></div>
    ${!isDetail && rendered.length > 1 ? `<div class="hero-nav" aria-label="Featured games"><div class="dots">${rendered.map((id,i) => `<button class="dot" data-action="slide" data-index="${i}" aria-label="Feature ${attr(title(matches(id)))}" aria-pressed="${id===game.id}"></button>`).join('')}</div><button class="icon-button" data-action="previous" aria-label="Previous featured game">${icon('left')}</button><button class="icon-button" data-action="next" aria-label="Next featured game">${icon('right')}</button></div>` : ''}
  </article>`;
}
function gameControls(game) {
  if (playsLocally(game)) {
    const main = installed(game.id) ? launchButton(game) : btn('Install game','install',{id:game.id},'gold','downloads');
    return main + btn('Multiplayer','play',{id:game.id,mode:'online'},'glass','play') + hostLobby(game);
  }
  const out = [];
  const actions = game.actions || [];
  if (supported(game)) out.push(installed(game.id) ? btn(game.hotseatRoute ? 'Solo' : 'Play Offline','play',{id:game.id,mode:'offline',kind:'single'},'gold','disc') : btn('Install offline pack','install',{id:game.id},'gold','downloads'));
  if (game.hotseatRoute && installed(game.id)) out.push(btn('Hot Seat','play',{id:game.id,mode:'offline',kind:'hotseat'},'glass','play'));
  const onlineAction = onlinePlay(game);
  if (onlineAction.type) {
    const label = usesSeparateOnlineEdition(game) ? game.joinLabel || 'Online Lobbies' : (game.offline || onlineAction.type !== 'single') ? 'Play Online' : 'Play';
    out.push(btn(label,'play',{id:game.id,mode:'online',kind:onlineAction.type},out.length ? 'glass':'gold','play'));
    for (const action of actions) {
      if (action.type === onlineAction.type || (game.hotseatRoute && installed(game.id) && ['single','hotseat'].includes(action.type))) continue;
      if (usesSeparateOnlineEdition(game) && (action.type === 'live' || installed(game.id) && action.type === 'single')) continue;
      const label = action.type === 'single' ? 'Play solo online' : action.label;
      out.push(btn(label,'play',{id:game.id,mode:'online',kind:action.type},'glass'));
    }
  } else out.push(launchButton(game));
  if (usesSeparateOnlineEdition(game) && game.liveLobbyGame) out.push(btn(game.liveJoinLabel || 'Live Join','game-lobbies',{id:game.liveLobbyGame},'glass','lobbies'));
  out.push(hostLobby(game));
  if (state.online && ids(state.saveSyncGames).includes(game.id)) out.push(btn('Sync game saves','play',{id:game.id,mode:'save-sync'},'glass','disc'));
  return out.join('');
}
function card(game) {
  const subtitle = game.creator ? 'By '+game.creator : game.category || 'Game';
  const mode = installed(game.id) ? 'Installed' : game.offline ? 'Offline Ready' : 'Online only';
  return `<article class="game-card tone-${accentFor(game.id)}"><button class="art-button" data-action="detail" data-id="${attr(game.id)}" aria-label="${attr(title(game))} details"><img loading="lazy" src="${attr(imageFor(game))}" alt=""><span class="card-body"><span class="card-title">${esc(title(game))}</span><span class="card-meta"><span class="category">${esc(subtitle)}</span><span class="separator">·</span>${mode}</span></span></button><button class="card-play" data-action="quickplay" data-id="${attr(game.id)}" title="Play ${attr(title(game))}" aria-label="Play ${attr(title(game))}">${icon('play')}</button></article>`;
}
function continueRow() {
  const recent = [...new Set(ids(state.recent))].map(matches).filter(Boolean).slice(0,4);
  if (!recent.length) return `<section class="continue-empty"><span class="clock-icon">${icon('clock')}</span><div><h2>Continue Playing</h2><p>Your recent games will appear here.</p></div><button class="text-button" data-action="browse">Browse games ${icon('arrow')}</button></section>`;
  return `<section class="section"><div class="section-title">${titleLine('Continue Playing')}</div><div class="recent-grid">${recent.map(g => `<button class="recent-item" data-action="replay" data-id="${attr(g.id)}"><img src="${attr(imageFor(g))}" alt=""><strong>${esc(title(g))}</strong>${icon('play')}</button>`).join('')}</div></section>`;
}
function filteredGames() {
  const index = (g) => {
    const featureIndex = spotlights.indexOf(g.id);
    return featureIndex >= 0 ? featureIndex : g.featured || ['flagship','showcase'].includes(g.tier) ? spotlights.length : spotlights.length + 1;
  };
  return games().filter(game => {
    const valid = filter === 'All games' || (filter === 'Installed' && installed(game.id)) || (filter === 'Offline Ready' && supported(game)) || (filter === 'Multiplayer' && multiplayer(game)) || (filter === 'Favorites' && favorite(game.id));
    return valid && normalize([game.title, game.creator,game.description,game.category,game.id,game.tier].join(' ')).includes(normalize(query.trim()));
  }).sort((a,b) => index(a)-index(b) || a.title.localeCompare(b.title));
}
function lifetime(record, asOf, scope) {
  const number = typeof record === 'number' ? record : record?.total;
  const available = number !== undefined && number !== null && Number.isFinite(Number(number));
  const synced = asOf || record?.asOf;
  const date = synced && new Date(synced);
  let meta = available ? `<strong>${fmt(number)}</strong> lifetime players${scope ? ' '+esc(scope) : ''}` : 'Lifetime players · Awaiting first sync';
  if (available && record && typeof record === 'object' && Number.isFinite(record.guests)) meta += ` · ${fmt(record.guests)} estimated guests`;
  if (available && date && !isNaN(date)) meta += ` · Synced ${esc(date.toLocaleDateString())}`;
  return `<p class="count-copy">${meta}</p>`;
}
function listing() {
  const list = filteredGames();
  return `<section class="section" id="library-list"><div class="section-title">${titleLine(query ? 'Search results' : 'All games',list.length)}
    <div class="tools" aria-label="Filter games">${filters.map(label => `<button class="chip" data-action="filter" data-value="${label}" aria-pressed="${filter === label}">${label}</button>`).join('')}</div></div>
    <div class="grid">${list.length ? list.map(card).join('') : `<div class="gallery-empty"><p>${query ? 'No games match your search.' : 'No games match this filter.'}</p><button class="text-button" data-action="reset">Show all games ${icon('arrow')}</button></div>`}</div>
    ${lifetime(state.counts?.hub,state.counts?.asOf,'across the hub')}</section>`;
}
function invitation() {
  if (!guest() || hideInvitation) return '';
  return `<aside class="account-invite"><span class="portrait portrait-0"></span>
    <div><h2>Give your wins a home.</h2><p>Save favorites, track your Elo and earn portraits in ranked games.</p></div>
    <div class="controls">${btn('Create account','account',{mode:'register'},'gold')}${btn('Continue as guest','close-invite',{},'glass')}
    <button type="button" class="icon-button" data-action="close-invite" aria-label="Dismiss account invitation">${icon('close')}</button></div></aside>`;
}
function showcase() {
  const picks = highlights.map(matches).filter(Boolean);
  if(!picks.length) return '';
  return `<section class="section"><div class="section-title"><h2>Flagship games</h2>
    <button class="text-button" data-action="browse">Browse all games ${icon('arrow')}</button></div>
    <div class="showcase">${picks.map(game=>`<article>
      <button class="show-detail" data-action="detail" data-id="${attr(game.id)}">
        <img src="${attr(mediaPath(game.art) || imageFor(game))}" alt="">
        <strong>${esc(title(game))}</strong>
        <small>${esc(game.category)} · ${installed(game.id)?'Installed':multiplayer(game)?'Multiplayer':'Single player'}</small>
      </button><button class="save-pick" data-action="favorite" data-id="${attr(game.id)}" aria-pressed="${favorite(game.id)}" aria-label="Favorite ${attr(title(game))}">${icon('heart')}</button>
    </article>`).join('')}</div></section>`;
}
function library() {
  if (!games().length) return `<div class="notice"><p>The game catalog is unavailable.</p>${btn('Try again','reload',{},'','refresh')}</div>`;
  const featured = spotlights.map(matches).filter(Boolean);
  const game = featured[feature % (featured.length || 1)] || games()[0];
  return (query ? '' : hero(game) + invitation() + showcase() + continueRow()) + listing();
}
function details(game) {
  const shots = (game.screenshots || []).map(item => typeof item === 'string' ? {path:item} : item).filter(item => mediaPath(item.path || item.src));
  const tags = [game.category, multiplayer(game) ? 'Multiplayer' : null, game.modes?.includes('single') ? 'Single player' : null, game.offline ? installed(game.id) ? 'Installed' : 'Offline Ready' : 'Online only', /prototype/i.test(game.tier) ? 'Prototype' : null].filter(Boolean);
  return `<button class="text-button back-line" data-go="Library">${icon('back')} Back to library</button>${hero(game,true)}
    <div class="detail-grid"><article class="detail-card"><div class="section-title"><h2>About the game</h2><button class="chip" data-action="favorite" data-id="${attr(game.id)}" aria-pressed="${favorite(game.id)}">${icon('star')} ${favorite(game.id)?'Favorited':'Favorite'}</button></div>
    <div class="tags">${tags.map(label => `<span class="tag">${esc(label)}</span>`).join('')}</div>${game.requiresUser || game.requiresAccount || game.accountRequired ? '<p>A Catnmice account is required to play.</p>':''}
    ${playsLocally(game) ? '<p>Play from the installed game. Choose Multiplayer to join, Host Lobby to play and host, or Manage server to monitor players and run a room in the background.</p>' : multiplayer(game) ? '<p>Join the official game or lobby to see available rooms and invites.</p>' : ''}
    ${game.offline && !playsLocally(game) ? '<p>Install the local game pack to play without a connection.</p>' : ''}</article>
    <article class="detail-card"><h2>Lifetime players</h2>${lifetime(state.counts?.games?.[game.id],state.counts?.asOf)}
    ${rankingIds.includes(game.id) ? btn('View rankings','show-rank',{id:game.id},'','rankings') : ''}</article></div>
    ${shots.length ? `<section class="section"><div class="section-title">${titleLine('Gameplay',shots.length)}</div><div class="gallery">${shots.map((item,i) => `<button class="shot" data-action="shot" data-src="${attr(mediaPath(item.path || item.src))}" data-title="${attr(title(game))} gameplay screenshot ${i+1}" aria-label="Enlarge gameplay screenshot ${i+1}"><img loading="lazy" src="${attr(mediaPath(item.path || item.src))}" alt="${attr(item.alt || title(game)+' gameplay, screenshot '+(i+1))}"></button>`).join('')}</div></section>` : ''}
  `;
}
function lobbyGames() {
  return [...new Set([...localLobbyGames,...(state.servers || []).map(server => server.id)])].map(matches).filter(Boolean);
}
function lobbyGameOptions() {
  const titles = new Map(lobbyGames().map(game => [game.id,title(game)]));
  for (const group of lobbyGroups) titles.set(group.id,group.title);
  const entries = [...titles].sort((a,b) => a[1].localeCompare(b[1]));
  return '<option value="">All games</option>' + entries.map(([id,name]) =>
    `<option value="${attr(id)}" ${id === lobbyGame ? 'selected' : ''}>${esc(name)}</option>`).join('');
}
function lobbies() {
  return `<section class="panel"><div class="section-title"><h2>Public servers</h2>${btn('Refresh','server-list-refresh',{},'','refresh')}</div>
    <div class="lobby-filters">
      <label for="lobby-game">Game<select id="lobby-game" class="field">${lobbyGameOptions()}</select></label>
      <label for="lobby-search">Search servers<input id="lobby-search" class="field" type="search" value="${attr(lobbyQuery)}" placeholder="Game or server name" autocomplete="off"></label>
    </div>
    <p id="public-servers-status" role="status"></p><div id="public-servers"></div></section>
    <section class="panel"><div class="section-title"><h2>Join with an invite</h2>${btn('Open website lobbies','community',{section:'lobbies'},'','external')}</div>
    <form id="invite-form" class="form-row"><input class="field" name="invite" type="url" required placeholder="Paste a Catnmice or game invite link" aria-label="Invite link"><button class="button" type="submit">${icon('link')} Open invite</button></form></section>
    <section class="panel"><h2>Game lobbies</h2><div class="line-list">${lobbyGames().map(g => `<div class="list-item"><img src="${attr(imageFor(g))}" alt=""><div class="item-main"><strong>${esc(title(g))}</strong><small>${installed(g.id) ? 'Installed' : 'Available to install'}</small></div><div class="controls">${btn('Multiplayer','play',{id:g.id,mode:'online'},'','arrow')}${hostLobby(g)}</div></div>`).join('')}</div></section>`;
}
function lobbyRow(group,room) {
  return `<li class="lobby-list-row"><div class="lobby-identity"><small>${esc(group.title)}</small><strong>${esc(room.name)}</strong></div>
    <span class="lobby-players">${fmt(room.players)} / ${fmt(room.capacity)} players</span>
    <span class="lobby-phase" data-phase="${attr(room.phase)}">${esc(lobbyPhases[room.phase] || 'Unknown status')}</span>
    ${btn(room.joinable ? 'Join' : 'Check for seat','server-list-join',{id:group.id,code:room.code,expires:room.expires},'glass','arrow')}</li>`;
}
function renderPublicServers() {
  const box = $('#public-servers');
  if (!box) return;
  clearTimeout(lobbyExpiryTimer);
  const now = Date.now(), search = normalize(lobbyQuery.trim());
  const groups = lobbyGroups.filter(group => !lobbyGame || group.id === lobbyGame);
  const rooms = groups.flatMap(group => group.rooms
    .filter(room => room.expires > now && normalize(`${group.title} ${room.name}`).includes(search))
    .map(room => ({group,room})));
  const failed = lobbyFailed || groups.some(group => group.failed);
  const status = $('#public-servers-status');
  const info = !host ? 'Open the Windows launcher to browse public servers.' : !lobbyLoaded ? 'Checking Magic Servers…'
    : rooms.length ? `${fmt(rooms.length)} ${rooms.length === 1 ? 'server' : 'servers'}${failed ? ' · Some listings could not be refreshed.' : ''}`
    : failed ? 'The server directory is unavailable. Try Refresh or use a host invitation.'
    : lobbyGame || search ? 'No public servers match these filters.' : 'No public servers are online.';
  if (status.textContent !== info) status.textContent = info;
  const focused = document.activeElement;
  const activeJoin = box.contains(focused) ? focused.dataset : null;
  box.innerHTML = rooms.length ? `<ul class="lobby-list">${rooms.map(({group,room}) => lobbyRow(group,room)).join('')}</ul>` : '';
  if (activeJoin) {
    const selector = `[data-id="${CSS.escape(activeJoin.id)}"][data-code="${CSS.escape(activeJoin.code)}"]`;
    (box.querySelector(selector) || $('#lobby-search'))?.focus({preventScroll:true});
  }
  const nextExpiry = rooms.reduce((earliest,{room}) => Math.min(earliest,room.expires),Infinity);
  if (Number.isFinite(nextExpiry)) lobbyExpiryTimer = setTimeout(renderPublicServers,Math.max(1,nextExpiry-Date.now()));
}
async function loadPublicServers() {
  if (!host || lobbyPending || !$('#public-servers')) return;
  clearTimeout(lobbyRefreshTimer);
  lobbyRefreshTimer = undefined;
  lobbyPending = true;
  try {
    lobbyGroups = await host.invoke('publicServers');
    lobbyFailed = false;
  } catch {
    lobbyFailed = true;
  } finally {
    lobbyLoaded = true;
    lobbyPending = false;
    const gameSelect = $('#lobby-game');
    if (gameSelect) {
      const options = lobbyGameOptions();
      if (gameSelect.dataset.options !== options) {
        gameSelect.innerHTML = options;
        gameSelect.dataset.options = options;
      }
      renderPublicServers();
      lobbyRefreshTimer = setTimeout(loadPublicServers,lobbyRefreshMs);
    }
  }
}
function stopPublicServers() {
  clearTimeout(lobbyRefreshTimer);
  clearTimeout(lobbyExpiryTimer);
  lobbyRefreshTimer = undefined;
}
function rankings() {
  return `<section class="panel"><div class="section-title"><div class="tools" aria-label="Select a ranked game">${rankingIds.filter(matches).map(id => `<button class="chip" data-action="rank" data-id="${id}" aria-pressed="${rankGame===id}">${esc(title(matches(id)))}</button>`).join('')}</div>${btn('All game rankings','community',{section:'rankings'},'glass','external')}</div><div id="rank-result" role="status" aria-busy="true"><p>Loading leaderboard…</p></div></section>`;
}
async function loadRankings() {
  const number = ++rankSequence, id = rankGame, box = $('#rank-result');
  if (!box) return;
  try {
    if (!host) throw new Error('Open the desktop app to load rankings.');
    const result = await host.invoke('rankings',{id});
    if (number !== rankSequence || !box.isConnected) return;
    if (!result || result.available === false || !Array.isArray(result.players)) throw new Error(result?.message || 'The official leaderboard is unavailable.');
    const leaders = result.players.slice(0,3);
    const podium = leaders.length===3?`<div class="podium">${[1,0,2].map(i=>{
      const row = leaders[i];
      return `<div data-place="${i+1}"><span>${icon('rankings')} #${i+1}</span>
        <strong>${esc(row.displayName || row.username)}</strong><b>${esc(row.rating)} Elo</b></div>`;
    }).join('')}</div>`:'';
    const table = result.players.length ? `<table class="ranking-table"><thead><tr><th scope="col">Rank</th><th scope="col">Player</th><th scope="col">Elo</th><th scope="col">Matches</th>${id !== 'trashtactics' ? '<th scope="col">Tier</th>':''}</tr></thead><tbody>${result.players.map((p,i) => `<tr><td>${i+1}</td><td>${esc(p.displayName || p.username)}</td><td>${esc(p.rating)}${Number.isFinite(p.change) ? ` (${p.change>0?'+':''}${p.change})`:''}</td><td>${esc(p.games ?? '—')}</td>${id==='trashtactics'?'':`<td>${p.placementsRemaining>0?esc(p.placementsRemaining)+' placements left':esc(p.tier || '—')}</td>`}</tr>`).join('')}</tbody></table>` : '<p>No ranked matches have been recorded for this leaderboard.</p>';
    box.innerHTML = `<div class="controls"><h2>${id==='cat'?'Ranked Survival Challenge':id==='bannerlands'?'1v1 ranked ladder':'1v1 leaderboard'}</h2></div>${result.season?'<p>Season '+esc(result.season)+'</p>':''}${podium}${table}<div class="controls">${btn('Open ranked play','community',{section:'ranked',id},'gold','rankings')}</div>`;
  } catch(error) {
    if (number === rankSequence && box.isConnected) box.innerHTML = `<p>${esc(cleanError(error))}</p><div class="controls">${btn('Refresh leaderboard','refresh-rank',{},'','refresh')}</div>`;
  } finally {box.setAttribute('aria-busy','false');}
}
function downloads() {
  const downloadState = Array.isArray(state.downloads) ? state.downloads : [];
  const buildInfo = state.hubBuild > 0 ? 'Running build '+esc(state.hubBuild)+'. ' :
    state.version ? 'Installed version '+esc(state.version)+'. ' : '';
  const updateInfo = state.publisherUpdates === false
    ? 'Install the latest Windows launcher from catnmice.com/hub/download.html to enable updates.'
    : 'Check for published updates from Magic and Truth for the launcher, game catalog and your installed games.';
  const updateControls = state.publisherUpdates === false ? '' :
    btn('Check for updates','update',{},state.restartPending?'glass':'gold','refresh');
  const restart = state.restartPending ? btn('Restart launcher','restart',{},'gold','refresh') : '';
  return `<section class="intro-art"><img src="art/bannerlands-hero.webp" alt=""><h2>Launcher updates</h2><p>${buildInfo}${state.restartPending ? 'The update is ready to apply.' : updateInfo}</p>${restart || updateControls ? `<div class="controls">${restart}${updateControls}</div>` : ''}</section>
    ${downloadState.length ? `<section class="panel"><h2>Download activity</h2><div class="line-list">${downloadState.map(d=>`<div class="list-item"><div class="item-main"><strong>${esc(d.title || (d.id==='hub'?'Game Hub':d.id==='catalog'?'Game catalog':title(matches(d.id) || {id:d.id,title:d.id})) || 'Update')}</strong><small>${esc([d.status,d.message].filter(Boolean).join(' · ') || 'In progress')}${Number.isFinite(d.progress)?' · '+Math.round(d.progress)+'%':''}</small></div></div>`).join('')}</div></section>` : ''}
    <section class="panel"><div class="section-title">${titleLine('Game packs',packs().length)}</div><div class="line-list">${packs().length ? packs().map(g=>`<div class="list-item"><img src="${attr(imageFor(g))}" alt=""><div class="item-main"><strong>${esc(title(g))}</strong><small>${installed(g.id)?'Installed':'Available to install'}${g.offline.bytes ? ' · '+fmt(Math.ceil(g.offline.bytes/1048576))+' MB':''}</small></div>${installed(g.id)?btn(playsLocally(g) ? 'Play' : 'Play Offline','play',{id:g.id,mode:'offline'},'','play'):btn('Install','install',{id:g.id},'','downloads')}${ids(state.rollbackAvailable).includes(g.id) ? btn('Restore previous version','rollback',{id:g.id}) : ''}</div>`).join(''):'<p>No game packs are available in this catalog.</p>'}</div></section>`;
}
function serverManager() {
  const servers = (state.servers || []).filter(server => matches(server.id)).sort((a,b)=>Number(b.running)-Number(a.running));
  const active=servers.filter(s=>s.running).length;
  if (!servers.length) return '<section class="panel"><p>No game in this catalog has a server edition.</p></section>';
  return `<div class="fleet-header"><div><h2>Your lobbies</h2><p>Start a server here to track players. Keep the launcher open and this PC awake.</p></div>
    ${btn('View live lobbies','game-lobbies',{id:''},'glass','lobbies')}</div>
    <div id="fleet">${fleetSummary(active,servers.length)}</div>
    <div class="tools server-index">${servers.map(s=>btn(title(matches(s.id)),'host-jump',{id:s.id},s.running?'current':'')).join('')}</div>
    <div class="host-grid">` + servers.map(server => {
    const game = matches(server.id);
    const id = attr(server.id);
    const draft = server.running ? server : serverDrafts.get(server.id) || server;
    const ready = ['online','lan-only'].includes(server.status);
    const invitation = server.code
      ? `<div class="server-invite"><span>Join code <strong class="server-code">${esc(server.code)}</strong></span>${btn('Copy code','server-copy',{id:server.id,kind:'code'},'','link')}</div>`
      : server.link ? `<div class="server-invite"><label>Join link<input class="field" readonly value="${attr(server.link)}"></label>${btn('Copy link','server-copy',{id:server.id,kind:'link'},'','link')}</div>` : '';
    const setup = server.installed ? `<form class="server-form" data-server-form="${id}">
      <fieldset ${server.running ? 'disabled' : ''}><legend class="server-form-legend">Server settings</legend>
        <label>Server name<input class="field" name="serverName" maxlength="40" value="${attr(draft.name)}" required></label>
        <label>Visibility<select class="field" name="visibility">
          <option value="public" ${draft.visibility==='public'?'selected':''}>Public listing</option>
          <option value="code" ${draft.visibility==='code'?'selected':''}>Four-digit join code</option>
        </select></label>
      </fieldset>
      ${server.running ? `<div class="controls">${btn('Stop server','server-stop',{id:server.id},'','close')}${ready ? btn('Open local lobby','server-open',{id:server.id},'','external') : ''}</div>` : `<button class="button gold" type="submit">${icon('play')}Start server</button>`}
    </form>` : server.available
      ? `<div class="controls">${btn('Install hosting pack','server-install',{id:server.id},'gold','downloads')}</div>`
      : '<p>The hosting pack is not included in this catalog version.</p>';
    const diagnostics = server.running
      ? `<div class="controls">${btn('Server diagnostics','server-diagnostics',{id:server.id},'','server')}</div>` : '';
    return `<section class="panel server-panel" id="server-${id}" tabindex="-1" data-running="${server.running}">
      <div class="host-title"><img src="${attr(imageFor(game))}" alt="">
        <div><h2>${esc(title(game))}</h2>
          <small>${server.running?esc(server.name)+' · '+(server.visibility==='code'?'Private code':'Public listing'):server.installed?'Hosting pack installed':'Hosting pack required'}</small></div>
        <span class="server-status" data-server-status="${attr(server.status)}" role="status">${esc(serverStatusLabels[server.status] || 'Stopped')}</span></div>
      ${server.running?`<div id="metrics-${id}" class="room-report"><p>Reading host activity…</p></div>`:''}
      ${server.message ? `<p class="server-message" role="status">${esc(server.message)}</p>` : ''}${invitation}
      ${server.id==='stonefall' && ready ? '<p class="server-message">Open the local lobby to play. The first player to join picks the map and starts the match.</p>' : ''}
      ${server.id==='pixelshooter' && ready ? '<p class="server-message">Open the local lobby to join and vote for a map. The first player picks Free-for-all, Team Deathmatch or One Shot and selects <strong>Start match</strong> with 2–8 players. If the leader leaves, the next player takes over.</p>' : ''}
      <div class="host-actions">${setup}${diagnostics}</div></section>`;
  }).join('')+'</div>';
}
// Only retain anonymous samples during this visit to Hosting. Never persist
// a player's name, or carry measurements over a restart or a missing sample.
const hostHistory = new Map();
let monitorTimer, monitorEpoch = 0;
function stopMonitor() {
  ++monitorEpoch;
  clearTimeout(monitorTimer);
  if (page !== 'Server Manager') hostHistory.clear();
}
function rememberSample(id, report) {
  const {metrics, uptimeSeconds} = report;
  if (!metrics || report.diagnosticsState !== 'live') {hostHistory.delete(id);return [];}
  let rows = hostHistory.get(id) || [];
  const last = rows.at(-1);
  const uptime = metrics.uptimeSeconds ?? uptimeSeconds;
  if (last && (last.uptime > uptime || last.t > metrics.sampledAt ||
      metrics.sampledAt-last.t > 12000)) rows=[];
  if (Number.isFinite(metrics.sampledAt) && rows.at(-1)?.t !== metrics.sampledAt)
    rows.push({t:metrics.sampledAt, uptime, players:metrics.playerCount});
  rows=rows.filter(r=>r.t>=metrics.sampledAt-60000).slice(-21);
  hostHistory.set(id,rows);
  return rows;
}
function occupancyChart(rows) {
  const good=rows.filter(row=>Number.isFinite(row.players));
  if (good.length<2) return '';
  const peak=Math.max(...good.map(row=>row.players)), first=good[0].t, span=good.at(-1).t-first;
  if (!span) return '';
  const points=good.map(row=>[(2+196*(row.t-first)/span).toFixed(2),(37-34*row.players/Math.max(1,peak)).toFixed(2)].join(',')).join(' ');
  return `<div class="occupancy-graph"><svg role="img" aria-label="Occupancy trend" viewBox="0 0 200 40" preserveAspectRatio="none">
    <polygon points="2,40 ${points} 198,40" fill="currentColor" opacity=".12"/>
    <polyline points="${points}" stroke="currentColor" stroke-width="2" fill="none" vector-effect="non-scaling-stroke"/>
    </svg><small>Peak ${fmt(peak)} · last ${Math.round(span/1000)}s</small></div>`;
}
function playerList(metrics,id) {
  if (metrics.playerCount===0 && !metrics.players?.length) return '<p class="empty-roster">No players connected yet.</p>';
  if (!metrics.players?.length) return '<p class="empty-roster">This host hasn’t reported player names. Check for a newer hosting pack in Downloads.</p>';
  return `<ul class="host-roster">${metrics.players.map((p,i)=>{
    const initial = Array.from(p.name || '?').find(ch=>/[\p{L}\p{N}]/u.test(ch))?.toUpperCase() || '?';
    const line = [
      p.host?(id==='pixelshooter'?'Lobby leader':'Host'):'',
      p.connected===false?'Reconnecting':p.connected===true?'Connected':'',
      p.ready===true?'Ready':p.ready===false?'Not ready':'',
      transportLabels[p.transport]||'',
      Number.isFinite(p.fps)?fmt(p.fps)+' FPS':''
    ].filter(Boolean).join(' · ');
    return `<li data-presence="${p.connected===true?'on':p.connected===false?'off':'unknown'}">
      <span aria-hidden="true">${esc(initial)}</span>
      <div><strong>${esc(p.name || 'Player '+(i+1))}</strong><small>${esc(line)}</small></div>
      ${Number.isFinite(p.rttMs)?`<b title="Player ping">${fmt(p.rttMs)} ms</b>`:''}</li>`;
  }).join('')}</ul>`;
}
function roomReport(id,report) {
  const rows=rememberSample(id,report);
  const {diagnosticsState,metrics:m}=report;
  if(diagnosticsState==='delayed') return '<p class="diagnostic-warning">Player updates delayed. Open diagnostics for the last sample.</p>';
  if(!m || diagnosticsState!=='live') return '<p class="empty-roster">'+
    (diagnosticsState==='offline'?'Host stopped.':diagnosticsState==='unavailable'?'No report from this host. Check its pack in Downloads.':'Waiting for the first host sample…')+'</p>';
  const count=diagnosticValue(m.playerCount)+(m.maxPlayers?' / '+fmt(m.maxPlayers):'');
  const phase=diagnosticLabel(m.phase)+(m.joinable===false?' · Closed':m.joinable===true?' · Joinable':'');
  const sampleAge=Math.max(0,Math.round((report.sampleAgeMs || 0)/1000));
  const ready=Number.isFinite(m.readyPlayers)?fmt(m.readyPlayers)+' ready':'';
  const seats=Number.isFinite(m.maxPlayers)&&m.maxPlayers>0&&Number.isFinite(m.playerCount)
    ? `<progress aria-label="Occupied seats" max="${m.maxPlayers}" value="${m.playerCount}"></progress>` : '';
  return `<div class="room-body"><div class="room-metrics">
    <div class="room-phase"><strong>${esc(phase)}</strong><small>Updated ${sampleAge ? sampleAge+'s ago' : 'just now'}</small></div>
    ${diagnosticRows([['Occupied',count],['Queue',diagnosticValue(m.queuedPlayers)],['Uptime',diagnosticUptime(m.uptimeSeconds??report.uptimeSeconds)],['Tunnel RTT',diagnosticValue(m.tunnelRttMs,' ms')]])}
    ${seats}${occupancyChart(rows)}
    <div class="room-health">${[['PC',m.localStatus],['Tunnel',m.tunnelStatus],['Directory',m.directoryStatus]].map(([label,value])=>
      `<span data-value="${attr(value)}">${label} · ${esc(diagnosticLabel(value))}</span>`).join('')}</div></div>
    <div class="room-members"><div class="section-title"><h3>Players</h3><small>${ready}</small></div>${playerList(m,id)}</div></div>`;
}
function fleetSummary(active, total, reports = []) {
  const live=reports.filter(r=>r.diagnosticsState==='live' && r.metrics);
  function sum(key) {
    if(!active) return '0';
    if(live.length!==active || live.some(r=>!Number.isFinite(r.metrics[key])))return '—';
    return fmt(live.reduce((n,r)=>n+r.metrics[key],0));
  }
  return diagnosticRows([['Running',active+' / '+total],['Occupied seats',sum('playerCount')],['In queues',sum('queuedPlayers')],['Live reports',live.length+' / '+active]],true);
}
function monitorServers() {
  const epoch=monitorEpoch, servers=(state.servers || []).filter(s=>matches(s.id)), active=servers.filter(s=>s.running);
  for(const id of hostHistory.keys()) if(!active.some(s=>s.id===id)) hostHistory.delete(id);
  if(!host || !active.length) return;
  async function update() {
    if(page!=='Server Manager'||epoch!==monitorEpoch) return;
    const reports=await Promise.all(active.map(async ({id})=>{
      try{return await host.invoke('serverDiagnostics',{id}) || {diagnosticsState:'unavailable'};}
      catch{return {diagnosticsState:'unavailable'};}
    }));
    if(page!=='Server Manager'||epoch!==monitorEpoch) return;
    reports.forEach((report,i)=>{
      const id=active[i].id, slot=document.getElementById('metrics-'+id);
      if(!slot) return;
      const scroll=slot.querySelector('.host-roster')?.scrollTop;
      slot.innerHTML=roomReport(id,report);
      const roster=slot.querySelector('.host-roster');
      if(roster&&scroll) roster.scrollTop=scroll;
    });
    const summary=$('#fleet');
    if(summary) summary.innerHTML=fleetSummary(active.length, servers.length, reports);
    monitorTimer=setTimeout(update,3000);
  }
  void update();
}

const diagnosticValue = (value, unit = '') => Number.isFinite(value) ? fmt(value) + unit : '—';
const diagnosticLabel = value => value ? value[0].toUpperCase() + value.slice(1) : '—';
const transportLabels = {websocket:'WebSocket',poll:'Polling',events:'Event stream'};
function diagnosticRows(rows, prominent = false) {
  return `<dl class="diagnostic-metrics${prominent ? ' diagnostic-highlights' : ''}">` + rows.map(([label, value]) =>
    `<div><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`).join('') + '</dl>';
}
function diagnosticUptime(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return '—';
  const total = Math.floor(seconds);
  const hours = Math.floor(total / 3600), minutes = Math.floor(total % 3600 / 60);
  return [hours ? `${fmt(hours)}h` : '', minutes ? `${minutes}m` : '', `${total % 60}s`].filter(Boolean).join(' ');
}
function serverDiagnosticContent(report = {}, id = 'acornrally') {
  const rally = id === 'acornrally';
  const shooter = id === 'pixelshooter';
  const { status, message: detail, metrics } = report;
  const summary = `<p class="dialog-copy"><strong>${esc(serverStatusLabels[status] || 'Stopped')}</strong>${detail ? ` · ${esc(detail)}` : ''}</p>`;
  if (status === 'offline' || status === 'stopping') {
    return summary + `<p class="dialog-copy">${status === 'stopping' ? 'The server is stopping. Live updates have ended.' : 'Start this server to view its statistics.'}</p>`;
  }
  const ageMs = Number.isFinite(report.sampleAgeMs) ? report.sampleAgeMs
    : Number.isFinite(metrics?.sampledAt) ? Date.now() - metrics.sampledAt : undefined;
  const age = Number.isFinite(ageMs) ? Math.max(0, Math.floor(ageMs / 1000)) : undefined;
  const diagnosticState = report.diagnosticsState || (metrics ? ageMs > 12_000 ? 'delayed' : 'live' : 'starting');
  const stateLabels = {starting:'Connecting to host statistics',live:'Live statistics',delayed:'Updates delayed',unavailable:'Statistics unavailable'};
  const freshness = `<p class="diagnostic-freshness" data-diagnostics-state="${attr(diagnosticState)}"><strong>${esc(stateLabels[diagnosticState] || 'Statistics unavailable')}</strong>${age === undefined ? '' : ` · Last sample ${age === 0 ? 'just now' : `${age}s ago`}`}</p>`;
  const players = Array.isArray(metrics?.players) ? metrics.players : [];
  const pings = players.filter(player => player.connected !== false).map(player => player.rttMs).filter(value => Number.isFinite(value) && value >= 0);
  const averagePing = pings.length ? Math.round(pings.reduce((sum, value) => sum + value, 0) / pings.length * 10) / 10 : undefined;
  const playerCount = Number.isFinite(metrics?.playerCount) ? fmt(metrics.playerCount) : '—';
  const capacity = Number.isFinite(metrics?.maxPlayers) ? ` / ${fmt(metrics.maxPlayers)}` : '';
  const highlights = diagnosticRows([
    ['Players on server', playerCount + capacity],
    ...(rally || shooter ? [['Average player ping', diagnosticValue(averagePing, ' ms')]] : []),
    ['Public tunnel latency', diagnosticValue(metrics?.tunnelRttMs, ' ms')],
    ['Host uptime', diagnosticUptime(metrics?.uptimeSeconds ?? report.uptimeSeconds)],
  ], true);
  if (!metrics) {
    const guidance = diagnosticState === 'unavailable'
      ? `The hosting pack has not sent any statistics. Update the ${rally ? 'Acorn Rally' : 'game'} hosting pack in Downloads, then stop and restart its server. This panel will keep checking.`
      : 'Connecting to the host’s live statistics. Player counts and latency will appear as measurements arrive.';
    return summary + freshness + highlights + `<p class="dialog-copy">${guidance}</p>`;
  }
  const delayed = diagnosticState === 'delayed'
    ? '<p class="dialog-copy diagnostic-warning">These are the last reported values. If updates do not resume, stop and restart the server.</p>' : '';
  const probes = Number.isFinite(metrics.tunnelProbeSamples) && Number.isFinite(metrics.tunnelProbeFailures)
    ? `${fmt(metrics.tunnelProbeFailures)} of ${fmt(metrics.tunnelProbeSamples)}` : '—';
  const readiness = Number.isFinite(metrics.expectedPlayers) && Number.isFinite(metrics.readyPlayers)
    ? `${fmt(metrics.readyPlayers)} of ${fmt(metrics.expectedPlayers)}` : '—';
  let table = '';
  if (rally) table = players.length ? `<div class="diagnostic-table"><table>
    <caption>Player connections and track loading</caption>
    <thead><tr><th scope="col">Player</th><th scope="col">Connection</th><th scope="col">Ping</th><th scope="col">Jitter</th>
      <th scope="col">Snapshot age</th><th scope="col" title="Percentage of expected server updates the client missed">Snapshot gaps</th>
      <th scope="col">Backlog</th><th scope="col">FPS</th><th scope="col">Track load</th></tr></thead>
    <tbody>${players.map((player, index) => `<tr>
      <th scope="row">${esc(player.name || `Player ${index + 1}`)}</th>
      <td>${player.connected === false ? 'Reconnecting' : transportLabels[player.transport] || '—'}</td>
      <td${Number.isFinite(player.latencyAgeMs) ? ` title="Latency measured ${attr(diagnosticValue(Math.round(player.latencyAgeMs / 100) / 10, ' s'))} ago"` : ''}>${diagnosticValue(player.rttMs, ' ms')}</td><td>${diagnosticValue(player.jitterMs, ' ms')}</td>
      <td>${diagnosticValue(player.snapshotAgeMs, ' ms')}</td><td>${diagnosticValue(player.snapshotGapPct, '%')}</td>
      <td>${diagnosticValue(player.snapshotBacklog)}</td>
      <td>${diagnosticValue(player.fps)}</td>
      <td>${esc(diagnosticLabel(player.loadState))}${Number.isFinite(player.loadMs) ? ` · ${diagnosticValue(player.loadMs, ' ms')}` : ''}</td>
    </tr>`).join('')}</tbody></table></div>` : `<p class="dialog-copy">${metrics.playerCount === 0 ? 'No players connected. Player ping appears after someone joins.' : 'Player connection details have not arrived yet.'}</p>`;
  if(!rally && players.length) table = '<h3>Reported players</h3>'+playerList(metrics,id);
  const pingHelp = shooter ? 'Player ping measures each open game connection. Use Open local lobby on the host PC to skip the public tunnel. '
    : rally ? 'Player ping is the average of measured player connections. ' : '';
  return summary + freshness + delayed + highlights + `<p class="dialog-copy diagnostic-help">${pingHelp}Public tunnel latency is the host’s round trip through its public URL. A dash means no measurement is available yet.</p>
    ${diagnosticRows([
      ['Local host', diagnosticLabel(metrics.localStatus)],
      ['Public tunnel', diagnosticLabel(metrics.tunnelStatus)],
      ['Lobby directory', diagnosticLabel(metrics.directoryStatus)],
      ['Tunnel jitter', diagnosticValue(metrics.tunnelJitterMs, ' ms')],
      ['Failed tunnel probes', probes],
      ['Host event-loop delay', diagnosticValue(metrics.eventLoopLagMs, ' ms')],
      [rally ? 'Race phase' : 'Match phase', diagnosticLabel(metrics.phase)],
      ['Players queued', diagnosticValue(metrics.queuedPlayers)],
      ...(rally ? [
        ['Connected now', diagnosticValue(metrics.connectedPlayers)],
        ['Players ready', readiness],
        ['Snapshot rate', diagnosticValue(metrics.snapshotRateHz, ' Hz')],
        ['Snapshot size', diagnosticValue(metrics.snapshotBytes, ' bytes')],
        ['Skipped sends', diagnosticValue(metrics.skippedSnapshots)],
      ] : []),
    ])}${table}`;
}
function settings() {
  return `<section class="panel"><h2>Player profile</h2><p>Playing as <strong>${esc(profileName(state.profile))}</strong>.</p><div class="controls">${btn('Manage profiles','accounts',{},'gold','user')}${guest()?'':btn('View website profile','community',{section:'profile'},'','external')+btn('Link guest activity','ask-link',{},'','link')}</div></section>
    <section class="panel"><h2>Launcher preferences</h2><label class="preference"><span><strong>Automatic updates</strong><small>${state.publisherUpdates === false ? 'Install the latest Windows launcher to enable updates.' : 'Check GitHub for launcher and installed-game updates when connected.'}</small></span><input type="checkbox" data-setting="autoUpdate" ${state.publisherUpdates === false ? 'disabled' : state.settings.autoUpdate !== false ? 'checked' : ''}></label>
    <label class="preference"><span><strong>Reduce motion</strong><small>Use static transitions throughout the launcher.</small></span><input type="checkbox" data-setting="reducedMotion" ${state.settings.reducedMotion?'checked':''}></label></section>`;
}
function render() {
  const inviteValue = $('#invite-form input')?.value || '';
  const editingInvite = document.activeElement?.matches('#invite-form input');
  const lobbyField = document.activeElement?.matches('#lobby-game, #lobby-search') ? document.activeElement : null;
  const editingServer = document.activeElement?.closest('[data-server-form]');
  const serverFocus = editingServer ? {id:editingServer.dataset.serverForm,name:document.activeElement.name,
    start:document.activeElement.selectionStart,end:document.activeElement.selectionEnd} : null;
  chrome();
  const active = document.activeElement;
  let key = '';
  if (active && view.contains(active)) {
    key = active.dataset.action ? Object.keys(active.dataset).map(k => '[data-'+k.replace(/[A-Z]/g,m=>'-'+m.toLowerCase())+'="'+CSS.escape(active.dataset[k])+'"]').join('') : '';
  }
  stopMonitor();
  if (page !== 'Live Lobbies') stopPublicServers();
  if (detailId && matches(detailId)) view.innerHTML = details(matches(detailId));
  else if (page === 'Library') view.innerHTML = library();
  else if (page === 'Live Lobbies') {
    view.innerHTML = lobbies();
    renderPublicServers();
    if (!lobbyRefreshTimer) void loadPublicServers();
  }
  else if (page === 'Server Manager') {view.innerHTML=serverManager();monitorServers();}
  else if (page === 'Rankings') {view.innerHTML=rankings();loadRankings();}
  else if (page === 'Downloads') view.innerHTML=downloads();
  else if (page === 'Settings') view.innerHTML=settings();
  view.setAttribute('aria-busy','false');
  const invite = $('#invite-form input');
  if(invite && inviteValue) invite.value=inviteValue;
  if(invite && editingInvite) invite.focus({preventScroll:true});
  if (lobbyField) {
    const field = document.getElementById(lobbyField.id);
    field?.focus({preventScroll:true});
    if (lobbyField.id === 'lobby-search') field?.setSelectionRange(lobbyField.selectionStart,lobbyField.selectionEnd);
  }
  if (key) view.querySelector(key)?.focus({preventScroll:true});
  if (serverFocus?.name) {
    const field = view.querySelector('[data-server-form="'+CSS.escape(serverFocus.id)+'"]')?.elements.namedItem(serverFocus.name);
    field?.focus({preventScroll:true});
    if (serverFocus.start !== null && serverFocus.start !== undefined) field?.setSelectionRange(serverFocus.start,serverFocus.end);
  }
}
function cleanError(error) {
  return String(error?.message || error || 'The action could not be completed.').replace(/^Error invoking remote method ['"][^'"]+['"]:\s*(Error:\s*)?/, '').slice(0,500);
}
function updateSummary(result) {
  if (result?.restartPending) return 'The launcher update is ready. Select Restart launcher to apply it.';
  if (result?.changed === 0) return 'No new updates to apply.';
  if (Number.isInteger(result?.changed) && result.changed > 0) {
    return result.changed + (result.changed === 1 ? ' update found.' : ' updates found.') + ' See Download activity for details.';
  }
  return 'Update check completed.';
}
async function dispatch(action, payload, success) {
  if (!host) {message('Open the Windows launcher to use this action.');return;}
  const key = JSON.stringify([action,payload]);
  if (inProgress.has(key)) {message('This action is already in progress.');return;}
  inProgress.add(key);
  try {
    const result = await host.invoke(action,payload);
    if (result && (result.ok === false || result.error)) throw new Error(result.error || result.message || 'The action could not be completed.');
    if (success || result?.message) message(result?.message || (typeof success === 'function' ? success(result) : success));
    await refresh();
  } catch(error) {message(cleanError(error));}
  finally {inProgress.delete(key);}
}
function showDialog(label,content) {
  stopServerDiagnostics();
  $('#dialog-body').innerHTML = `<div class="dialog-top"><h2>${esc(label)}</h2><button class="icon-button" aria-label="Close dialog" data-action="dismiss">${icon('close')}</button></div>${content}`;
  if (!dialog.open) dialog.showModal();
}
function showServerDiagnostics(id) {
  const game = matches(id);
  const heading = game ? title(game) : id === 'acornrally' ? 'Acorn Rally' : 'Game';
  showDialog(heading + ' server diagnostics', '<div class="server-diagnostics" data-server-diagnostics><p class="dialog-copy">Reading server diagnostics…</p></div>');
  const panel = dialog.querySelector('[data-server-diagnostics]');
  let active = true, timer;
  const isActive = () => active && dialog.open && panel.isConnected;
  const stop = () => {
    active = false;
    clearTimeout(timer);
    dialog.removeEventListener('close', onClose);
    if (stopServerDiagnostics === stop) stopServerDiagnostics = () => {};
  };
  const onClose = () => { if (!dialog.open) stop(); };
  stopServerDiagnostics = stop;
  dialog.addEventListener('close', onClose);
  async function update() {
    if (!isActive()) { stop(); return; }
    try {
      const report = await host.invoke('serverDiagnostics', {id});
      if (isActive()) panel.innerHTML = serverDiagnosticContent(report, id);
    } catch (error) {
      if (isActive()) panel.innerHTML = `<p class="dialog-copy diagnostic-warning">Could not read server statistics: ${esc(cleanError(error))}</p><p class="dialog-copy">This panel will retry automatically.</p>`;
    }
    if (isActive()) timer = setTimeout(update, 3000);
    else stop();
  }
  update();
}
function accounts() {
  const profiles = Array.isArray(state.profiles) ? state.profiles : [];
  const profilesList = profiles.length ? `<div class="profile-choices"><h3>Local profiles</h3><div class="choice-list">${profiles.map(p=>btn(profileName(p),'account',{mode:'switch',id:p.id},'',p.id===state.profile?.id ? 'check' : 'user')).join('')}</div></div>` : '';
  showDialog('Player profiles',`<div class="profile-banner"><span class="avatar" data-frame="${attr(state.profile?.border??'')}">${identityArt(state.profile)}</span><strong>${esc(profileName(state.profile))}</strong></div>
    ${guest()?'':btn('Profile & rewards','community',{section:'profile'},'gold','user')}
    <p class="dialog-copy">Use your Catnmice account to bring your profile and rankings into the hub.</p><div class="choice-list">${btn('Log In','account',{mode:'login'},'gold','user')}${btn('Create Profile','account',{mode:'register'},'','external')}${btn('Continue as Guest','account',{mode:'guest'},'','gamepad')}</div>${profilesList}
    <div class="profile-choices"><h3>Verified rankings</h3><p class="dialog-copy" id="verified-profile-note">Open the official Catnmice site in your default browser to authorize sharing your existing verified ranking identity with the launcher.</p><div class="choice-list"><button class="button" data-action="account" data-mode="verified" aria-describedby="verified-profile-note">${icon('external')} Use verified browser profile</button></div></div>`);
}
function browse() {
  if (detailId || page !== 'Library') navigate('Library');
  const target = $('#library-list');
  target?.scrollIntoView({block:'start'});
  target?.querySelector('.chip')?.focus({preventScroll:true});
}
function onAction(el) {
  const {action,id,mode,kind,section} = el.dataset;
  switch(action) {
    case 'server-list-refresh':loadPublicServers();break;
    case 'server-list-join':
      if(Number(el.dataset.expires)<=Date.now()){loadPublicServers();message('This listing expired. Choose an open server.');}
      else dispatch('joinPublicServer',{id,code:el.dataset.code});
      break;
    case 'game-lobbies':lobbyGame=id;lobbyQuery='';navigate('Live Lobbies');break;
    case 'detail': navigate('Library',id);break;
    case 'quickplay': case 'replay': {
      const game = matches(id);
      if (!game) break;
      if (playsLocally(game)) {
        dispatch('play',{id,mode:'offline'});
        break;
      }
      const last = action==='replay' && state.recent?.find?.(e=>typeof e==='object' && (e.id || e.key)===id);
      if (last?.mode==='offline' && installed(id)) dispatch('play',{id,mode:'offline'});
      else if (installed(id) && (state.online===false || game.hotseatRoute || usesSeparateOnlineEdition(game))) dispatch('play',{id,mode:'offline',action:'single'});
      else dispatch('play',{id,mode:'online',action:(game.actions || [])[0]?.type || ''});
      break;
    }
    case 'play': dispatch('play',{id,mode,action:kind});break;
    case 'host-jump': {
      const target=document.getElementById('server-'+id);
      target?.scrollIntoView({block:'start'});target?.focus({preventScroll:true});break;
    }
    case 'server-manager':
      navigate('Server Manager');
      if(id)document.getElementById('server-'+id)?.scrollIntoView({block:'start'});
      break;
    case 'server-install': dispatch('install',{id,managed:true},'Hosting pack installation completed.');break;
    case 'server-stop':
      showDialog('Stop '+title(matches(id))+'?',`<p class="dialog-copy">Everyone in this lobby will disconnect.</p><div class="controls">${btn('Cancel','dismiss')}${btn('Stop server','confirm-stop',{id},'danger')}</div>`);break;
    case 'confirm-stop': dialog.close();dispatch('serverStop',{id});break;
    case 'server-open': dispatch('serverOpen',{id});break;
    case 'server-diagnostics': showServerDiagnostics(id);break;
    case 'server-copy': dispatch('serverCopy',{id,kind},kind==='code'?'Join code copied.':'Join link copied.');break;
    case 'install': dispatch('install',{id},'Game pack installation completed.');break;
    case 'update': dispatch('update',id ? {id} : {},updateSummary);break;
    case 'restart': dispatch('restart',{});break;
    case 'rollback': dispatch('rollback',{id},'Previous game version restored.');break;
    case 'previous': case 'next': case 'slide': {
      const total = spotlights.filter(matches).length;
      feature = action==='slide' ? Number(el.dataset.index) : (feature+total+(action==='next'?1:-1))%total;
      render();break;
    }
    case 'close-invite':
      hideInvitation=true;
      try {window.localStorage.setItem('hub.invite.dismissed','1');} catch {}
      $('.account-invite')?.remove(); $('.hero .controls button')?.focus({preventScroll:true});break;
    case 'browse': browse();break;
    case 'filter': filter = el.dataset.value;render();break;
    case 'reset': filter='All games';query='';$('#search').value='';render();break;
    case 'reload': refresh().catch(e=>message(cleanError(e)));break;
    case 'favorite': if(guest()) accounts();else dispatch('favorite',{id});break;
    case 'accounts': accounts();break;
    case 'ask-link': showDialog('Link guest activity',`<p class="dialog-copy">Count this device’s guest play under ${esc(profileName(state.profile))} when lifetime player totals sync.</p><div class="controls">${btn('Link activity','link',{},'gold','link')}${btn('Cancel','dismiss')}</div>`);break;
    case 'link': dialog.close();dispatch('linkGuest',{},'Guest activity linked.');break;
    case 'account': dialog.close();dispatch('account',id ? {mode,id} : {mode});break;
    case 'community': if(dialog.open)dialog.close();dispatch('community',{section,id});break;
    case 'rank': rankGame=id;render();break;
    case 'show-rank': rankGame=id;navigate('Rankings');break;
    case 'refresh-rank': loadRankings();break;
    case 'dismiss': dialog.close();break;
    case 'shot': showDialog(el.dataset.title,`<figure class="dialog-figure"><img src="${attr(el.dataset.src)}" alt="${attr(el.dataset.title)}"></figure>`);break;
  }
}
document.addEventListener('click',event => {
  const el = event.target.closest('button');
  if (!el) {if(event.target===dialog) dialog.close();return;}
  if (el.dataset.go) {filter='All games';navigate(el.dataset.go);}
  else if(el.dataset.action) onAction(el);
});
document.addEventListener('submit',event => {
  const form=event.target;
  if(form.matches('[data-server-form]')){
    event.preventDefault();
    const id=form.dataset.serverForm;
    const draft=readServerDraft(form);
    dispatch('serverStart',{id,...draft});
    return;
  }
  if(form.id!=='invite-form') return;
  event.preventDefault();dispatch('invite',{url:event.target.elements.invite.value.trim()});
});
function readServerDraft(form){
  return {name:form.elements.serverName.value,visibility:form.elements.visibility.value};
}
document.addEventListener('input',event => {
  if (event.target.id === 'lobby-search') {
    lobbyQuery = event.target.value;
    renderPublicServers();
  }
  const form=event.target.closest('[data-server-form]');
  if(form && ['serverName','visibility'].includes(event.target.name)) serverDrafts.set(form.dataset.serverForm,readServerDraft(form));
});
document.addEventListener('change',event => {
  if (event.target.id === 'lobby-game') {
    lobbyGame = event.target.value;
    renderPublicServers();
  }
  const name = event.target.dataset.setting;
  if(name) dispatch('settings',{[name]:event.target.checked},'Preference saved.');
});
$('#search').addEventListener('input',event => {
  if(page!=='Library' || detailId) filter='All games';
  page='Library';detailId='';query=event.target.value;render();window.scrollTo(0,0);
});
document.addEventListener('keydown',event => {
  if(dialog.open || event.ctrlKey || event.metaKey || event.altKey) return;
  if(event.key==='/' && !event.target.matches('input,textarea,select')) {event.preventDefault();$('#search').focus();}
  if(event.key==='Escape' && document.activeElement===$('#search')) {$('#search').value='';query='';render();$('#main').focus();}
});
document.querySelectorAll('[data-icon]').forEach(el => {el.innerHTML=icon(el.dataset.icon);});
const updateChrome = () => refresh().catch(e=>message(cleanError(e)));
window.addEventListener('offline',updateChrome);
window.addEventListener('online',updateChrome);
window.addEventListener('focus',() => {if(host && !dialog.open) refresh().catch(e=>message(cleanError(e)));});
if(typeof host?.onChange === 'function') host.onChange(() => refresh().catch(e=>message(cleanError(e))));
refresh().catch(error => {view.innerHTML=`<div class="notice"><p>${esc(cleanError(error))}</p>${btn('Try again','reload')}</div>`;view.removeAttribute('aria-busy');});

