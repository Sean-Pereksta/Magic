import { createSimulation, getPlacementError } from './simulation.mjs';
import { DIFFICULTIES, isCompleteLoadout, hasEightBuildings, normalizeLoadout, equipSlot, MAPS, STARTER_LOADOUT, STARTING_WAVES, STEP_MS, TOWERS } from './battlefield.mjs';
import { CAT_DIRECTORY_URL, PROTOCOL_VERSION } from './directory-config.mjs';
import { Battlefield, loadPaintings, prepareBattlefield } from './board.mjs';
import * as menuUI from './menu.mjs';
import { generateWorld, WORLD_VERSION } from './worlds.mjs';
import { createSight } from './sight.mjs';
import { controls } from './hunt-controls.mjs';
import { FieldMap } from './fallback.mjs';
import { HuntBoard } from './renderer.mjs';
let fog, huntControls;

const $ = id => document.getElementById(id);
const screen = $('screen');
const overlay = $('overlay');
const canvas = $('field');
let board = new Battlefield(canvas, $('minimap'));
const mobileLayout = matchMedia('(pointer: coarse), (max-width: 570px), (max-height: 570px)');
const mill = MAPS['flour-mill'];
const arcade = 'https://www.catnmice.com/lobby/lobby.html#live-lobbies';
const escape = value => String(value ?? '').replace(/[&<>"']/g, character => (
  { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[character]
));
const controlParams = new URLSearchParams(location.hash.slice(1));
const localHost = ['127.0.0.1', 'localhost'].includes(location.hostname);
const controlPort = Number(controlParams.get('control'));
const desktop = localHost && controlPort > 0 && controlPort < 65536 && controlParams.get('desktop');
const wantsToHost = new URLSearchParams(location.search).get('host') === '1';
const wantsMultiplayer = new URLSearchParams(location.search).get('online') === '1';
const hostConnectionError = 'Could not connect to the lobby host service. Open Cat & Mouse Local Edition from the Windows Start menu and choose Multiplayer → Host Lobby.';
const expectedRoom = controlParams.get('room');
const inviteCode = controlParams.get('invite');
const managedServer = controlParams.get('managed') === '1';
const managedMenu = new URLSearchParams(location.search).get('servers');
const browserName = 'Mouse';
let view = '';
let network, lobby, host, hostTimer, solo, state, playerId, previousFrame, battleTime, selected, cursor, audio;
let touchAim = false;
let aimTile = null;
let pendingBuild = null;
let placementMessage = '';
let placementMessageUntil = 0;
let fieldTouch = null;
let hostPolling = false;
let lastHud = 0;
let paused = false;
let resultsOpen = false;
let preserveStatus = false;
let directoryPoll;
let managerScript;
let profile = read('cat-mouse-profile-v1', { matches: {} });
let settings = { volume: .4, quality: 'high', reduced: matchMedia('(prefers-reduced-motion: reduce)').matches, follow: true, touch: true, ...read('cat-mouse-settings-v1', {}) };
let soloDraft = { mapId:'grand-mill', difficulty: 'normal', startingWave: 1, kit: [...STARTER_LOADOUT] };
let lobbyKit = [...STARTER_LOADOUT];
let draftRoom = { map:'grand-mill', roomName: 'The Great Hunt', hostName: read('cat-mouse-name-v1', browserName), difficulty: 'normal', startingWave: 1, capacity: 3, visibility: 'public' };
const keys = new Set();

function read(key, fallback, storage = localStorage) {
  try { return JSON.parse(storage.getItem(key)) ?? fallback; } catch { return fallback; }
}

function write(key, value, storage = localStorage) {
  try { storage.setItem(key, JSON.stringify(value)); } catch { /* Storage can be disabled. */ }
}

function returnToArcade() {
  const value = controlParams.get('returnUrl');
  if (!value) return arcade;
  try {
    const url = new URL(value);
    const allowed = new Map([
      ['https://www.catnmice.com', '/lobby/lobby.html'],
      ['https://catnmice.com', '/lobby/lobby.html'],
      ['https://sean-pereksta.github.io', '/Magic/lobby/lobby.html'],
    ]);
    if (allowed.get(url.origin) === url.pathname || (localHost && ['localhost', '127.0.0.1'].includes(url.hostname)
      && url.protocol === 'http:' && url.pathname.endsWith('/lobby/lobby.html'))) {
      url.hash = 'live-lobbies';
      return url.href;
    }
  } catch { /* Use the canonical Arcade. */ }
  return arcade;
}

$('arcade-link').href = returnToArcade();
if (desktop) $('edition-label').textContent = 'LOCAL EDITION';

const button = (label, action, kind = 'secondary', disabled = false) => `<button type="button" data-action="${action}" class="${kind}" ${disabled ? 'disabled' : ''}>${label}</button>`;
const link = (label, url, kind = 'secondary') => `<a class="button ${kind}" href="${escape(url)}">${label}</a>`;
const panel = (title, content, back = 'title') => `<section class="panel">${back ? button('← Back', back, 'quiet') : ''}<h1>${title}</h1>${content}</section>`;
const options = (entries, value) => entries.map(([key, label]) => `<option value="${escape(key)}" ${String(value) === key ? 'selected' : ''}>${escape(label)}</option>`).join('');
const difficultyOptions = (value,classic=false) => options(Object.entries(DIFFICULTIES).filter(([id])=>!classic||id!=='apocalypse').map(([id, difficulty]) => [id, difficulty.name]), value);
const startingWaveOptions = value => options(STARTING_WAVES.map(wave => [String(wave), `Wave ${wave}`]), value);
const difficultyNote = {
  easy: 'Lighter enemy damage and the Cat’s lowest starting health.',
  normal: 'Build before the search parties close in. Menders can heal the Cat.',
  hard: 'The Cat remembers longer and learns a tail sweep. Keep a second route open.',
  nightmare: 'Expect a charging Cat and coordinated assaults from several directions.',
  apocalypse: 'The most relentless hunt. Prepare a fallback room before the first breach.',
};
const mapOptions = value => options(Object.entries(MAPS).map(([id, map]) => [id, menuUI.mapLabel(map)]), value);
let releaseScene;
const savedKits = read('cat-mouse-loadouts-v1',[]);
const kits = Array.isArray(savedKits)?savedKits.filter(k=>k&&typeof k.name==='string'&&hasEightBuildings(k.kit)).slice(0,24):[];
const mount = (id, html) => {
  if (view === 'browse' && id !== 'browse') clearTimeout(directoryPoll);
  releaseScene?.();
  releaseScene = null;
  if (view !== id) window.scrollTo(0,0);
  view = id;
  $('menu').dataset.view = id;
  $('menu').classList.toggle('still',settings.reduced);
  screen.innerHTML = html;
};

function recordSummary() {
  const matches = Object.values(profile.matches || {});
  $('record').textContent = matches.length ? `${matches.filter(match => match.result === 'won').length} WINS · ${matches.length} PLAYED` : '';
}

function title() {
  recordSummary();
  mount('title',menuUI.home());
  const el = $('title-scene');
  import('./renderer.mjs').then(({titleScene})=>{
    if (!el.isConnected) return;
    el.hidden = false;
    releaseScene = titleScene(el,settings);
  }).catch(()=>{ el.hidden = true; });
}

async function managedServers(live) {
  if (!window.CatnmiceServers) {
    managerScript ??= new Promise((resolve, reject) => {
      const script = document.createElement('script');
      script.src = 'https://catnmice.com/shared/managed-servers.js?v=magic-servers-1';
      script.onload = resolve;
      script.onerror = () => {
        managerScript = undefined;
        script.remove();
        reject(new Error('Server discovery could not load. Check your connection and try again.'));
      };
      document.head.append(script);
    });
    await managerScript;
  }
  return window.CatnmiceServers.open('cat', { live });
}

const cardIcon = menuUI.buildingIcon;
function kitForm(kit, disable = false, classic = false) {
  const catalog = Object.entries(TOWERS).filter(([,item])=>!(classic&&item.hunt));
  return menuUI.wallSummary(kit) + `<div class="kit">${kit.map((type,index)=> {
    const available=catalog.filter(([id])=>equipSlot(kit,index,id))
      .map(([id,item])=>[id,item.name+' · '+item.cost]);
    return `<label title="${escape(TOWERS[type].description)}">
      ${cardIcon(type)} <span>Slot ${index+1}</span>
      <select aria-label="Slot ${index+1}" data-slot="${index}" ${disable?'disabled':''}>${options(available,type)}</select>
    </label>`;
  }).join('')}</div>`;
}

function soloSetup() {
  const map = MAPS[soloDraft.mapId], classic = !map.theme;
  const kitOpen = $('loadout-detail')?.open ?? (!mobileLayout.matches && window.innerHeight>830);
  mount('solo-setup', panel('Play Survival', `<div class="realm-grid">${menuUI.regionCards(map)}</div>
    <p class="region-note"><b>${map.roomCount?map.roomCount+' rooms':'4 entrances'}</b> · ${menuUI.regionNote(map)}</p>
    <div class="form-grid setup-line">
    <label>Map &amp; size<select id="solo-map">${mapOptions(map.id)}</select></label>
    <label>Difficulty<select id="solo-difficulty">${difficultyOptions(soloDraft.difficulty,classic)}</select></label>
    <label>Starting wave<select id="solo-starting-wave" aria-describedby="start-wave-note">${startingWaveOptions(soloDraft.startingWave)}</select></label>
    </div><p class="difficulty-note" id="solo-difficulty-note">${difficultyNote[soloDraft.difficulty]}</p>
    <p class="difficulty-note" id="start-wave-note">Defeat the Cat to win. Higher starting waves give it more health.</p>
    <div class="kit-heading"><h2>Eight-slot loadout</h2>${menuUI.presetMenu(kits,classic)}</div>
    <details id="loadout-detail" ${kitOpen?'open':''}><summary>Edit slots <span class="kit-strip">${soloDraft.kit.map(cardIcon).join('')}</span></summary>${kitForm(soloDraft.kit,false,classic)}</details>
    <div class="actions">${button('Start Game', 'start-solo', '', !isCompleteLoadout(soloDraft.kit))}
      ${button('Use Starter Kit', 'starter')}${button('Armory','armory')}</div><p id="view-status" role="status"></p>`));
}

function selectRealm(id) {
  const map = MAPS[id];
  if (!map) return;
  soloDraft.mapId = id;
  if (!map.theme) {
    if (soloDraft.difficulty==='apocalypse') soloDraft.difficulty='nightmare';
    if (soloDraft.kit.some(type=>TOWERS[type]?.hunt)) soloDraft.kit=[...STARTER_LOADOUT];
  }
  soloSetup();
}

let bookModel;
let inspected;
function openBook(building) {
  const category = building?'building':'enemy';
  inspected = building?'turret':'cat';
  const edit = building?`<div class="kit-heading"><h2>Your kit</h2>${menuUI.presetMenu(kits,false)}</div>
    <div id="kit-editor"></div>
    <div class="save-line"><input id="preset-name" aria-label="Preset name" placeholder="Name your kit" maxlength="28">${button('Save kit','save-kit')}${button('Rename','rename-kit')}${button('Delete','delete-kit')}</div>
    <p id="view-status" role="status"></p><div class="actions">${button('Use in Survival','solo-setup','')}</div>`:'';
  mount(building?'armory':'bestiary', panel(building?'Armory':'Bestiary',menuUI.cabinet(category,inspected)+edit));
  if (building) showSlots();
  const el=$('specimen');
  import('./menu-model.mjs').then(({exhibit})=>{
    if (!el.isConnected) return;
    bookModel=exhibit(el,settings);
    releaseScene=()=>{ bookModel.dispose(); bookModel=null; };
    bookModel.select(category,inspected);
    el.nextElementSibling.hidden=true;
  }).catch(()=>{ el.hidden=true; });
}

function showSlots() {
  const kit=soloDraft.kit;
  $('kit-editor').innerHTML=menuUI.wallSummary(kit)+`<p>Choose a building above, then tap a slot to equip it. Tap another slot to swap buildings already in your kit.</p>
    <div class="slot-row">${kit.map((id,i)=>{
      const locked=!equipSlot(kit,i,inspected);
      return `<button type="button" class="secondary" data-equip="${i}" aria-pressed="${inspected===id}" ${locked?'disabled title="Choose a different wall to replace this one."':''}>
        ${cardIcon(id)}<small>${escape(TOWERS[id].name)}</small></button>`;
    }).join('')}</div>`;
}

function saveKit(id) {
  const name=$('preset-name').value.trim();
  const index=$('kit-preset').value?kits.findIndex(k=>k.name===$('kit-preset').selectedOptions[0]?.textContent):-1;
  const existing=menuUI.choices(kits,false).find(([key])=>key.toLowerCase()===name.toLowerCase());
  if (id!=='save-kit'&&index<0) return message('Select one of your saved kits first.',true);
  if (id!=='delete-kit'&&!name) return message('Enter a name for the kit.',true);
  if (id!=='delete-kit'&&existing&&existing[0]!==kits[index]?.name) return message('That name is in use. Select the matching kit to edit it.',true);
  if (id==='delete-kit') {
    if (!confirm('Delete the saved kit “'+kits[index].name+'”?')) return;
    kits.splice(index,1);
  }
  else if(id==='rename-kit') kits[index].name=name;
  else {
    if(!isCompleteLoadout(soloDraft.kit)) return message('Choose eight buildings with at least two different wall types.',true);
    if(index<0&&kits.length>=24) return message('Delete a preset before saving another.',true);
    kits[index<0?kits.length:index]={name,kit:[...soloDraft.kit]};
  }
  write('cat-mouse-loadouts-v1',kits);
  $('kit-preset').closest('label').outerHTML=menuUI.presetMenu(kits,false);
  if (id!=='delete-kit') $('kit-preset').value=String(menuUI.choices(kits,false).findIndex(([key])=>key===name));
  else $('preset-name').value='';
  const persisted=JSON.stringify(read('cat-mouse-loadouts-v1',null))===JSON.stringify(kits);
  if (!persisted) return message('Storage is unavailable. Kit changes apply until you close this page.',true);
  message(id==='delete-kit'?'Kit removed.':'Kit saved on this device.');
}

screen.addEventListener('change',event=>{
  const el=event.target;
  if(el.id==='solo-map') selectRealm(el.value);
  if(el.id==='room-map') {
    const select=$('room-difficulty');
    select.innerHTML=difficultyOptions(el.value===mill.id&&select.value==='apocalypse'?'nightmare':select.value,el.value===mill.id);
    $('room-difficulty-note').textContent=difficultyNote[select.value];
  }
  if(el.id!=='kit-preset'||!el.value) return;
  const [name,kit]=menuUI.choices(kits,view==='waiting'?lobby.map===mill.id:view==='solo-setup'&&soloDraft.mapId===mill.id)[Number(el.value)];
  const original=kits.find(k=>k.name===name)?.kit;
  if (view==='waiting') {
    lobbyKit=[...kit];
    transmit({type:'ready',ready:false,loadout:lobbyKit});
    updateLobby();
  } else {
    soloDraft.kit=[...kit];
    if (view==='armory') {
      $('preset-name').value=kits.some(k=>k.name===name)?name:'';
      showSlots();
    } else soloSetup();
  }
  if (original && !isCompleteLoadout(original)) {
    const changes=original.flatMap((id,i)=>kit[i]===id?[]:[`${TOWERS[id].name} → ${TOWERS[kit[i]].name}`]);
    message(`Updated for two wall types. ${changes.join(', ')}. Your saved kit is unchanged.`);
  }
});

screen.addEventListener('click',event=>{
  const button=event.target.closest('button');
  if (!button||button.disabled) return;
  const {action:id,realm,spec,equip}=button.dataset;
  if(button.dataset.lesson!==undefined) $('lesson-note').textContent=menuUI.lessons[Number(button.dataset.lesson)];
  if(realm) {
    const size=MAPS[soloDraft.mapId].size;
    selectRealm(MAPS[realm+'-'+size]?.id||realm);
  }
  if(spec) {
    inspected=spec;
    const category=view==='armory'?'building':'enemy';
    for(const b of screen.querySelectorAll('[data-spec]')) b.setAttribute('aria-pressed',b===button?'true':'false');
    const details=document.createElement('div');
    details.innerHTML=menuUI.displayCase(category,spec);
    $('specimen-wrap').querySelector('.specimen').lastElementChild.replaceWith(details.querySelector('.specimen').lastElementChild);
    $('specimen-wrap').querySelector('.static-model').replaceChildren(...details.querySelector('.static-model').childNodes);
    bookModel?.select(category,spec);
    if(view==='armory') showSlots();
  }
  if(equip!==undefined) {
    const next=equipSlot(soloDraft.kit,Number(equip),inspected);
    if(!next) return message('Your kit needs two wall types. Choose another slot.',true);
    soloDraft.kit=next;
    showSlots();
  }
  if(id==='armory'||id==='bestiary') openBook(id==='armory');
  if(id==='records') mount('records',panel('Records',menuUI.history(profile.matches)));
  if(id==='guide') mount('guide',panel('How to play',menuUI.guide));
  if(id==='save-kit'||id==='rename-kit'||id==='delete-kit') saveKit(id);
  if(id==='solo-setup'&&soloDraft.mapId===mill.id&&soloDraft.kit.some(k=>TOWERS[k]?.hunt)) soloDraft.mapId='grand-mill';
});

function finishHunt(next) {
  if (resultsOpen) return;
  resultsOpen=true;
  huntControls?.close();
  resetPlacement();
  const record=menuUI.huntRecord(next);
  profile.matches={...profile.matches,...read('cat-mouse-profile-v1',{matches:{}}).matches};
  if (!Object.hasOwn(profile.matches,next.matchId)) {
    profile.matches[next.matchId]=record;
    write('cat-mouse-profile-v1',profile);
  }
  const showReport=()=>{
  if(state?.matchId!==next.matchId || !resultsOpen)return;
  $('battle').classList.remove('final-moment');
  showOverlay(record.result==='won'?'The Cat is defeated!':'The mice were caught',
    `<div class="actions">${button('Main Menu','exit-battle','')}${solo?'<button type="button" class="secondary" id="try-again">Play again</button>':''}</div>${menuUI.recap(record)}`);
  if ($('try-again')) $('try-again').onclick=()=>{
    overlay.close();
    leaveBattle();
    soloSetup();
    void startSolo();
  };
  };
  if(settings.reduced || !board.ending)return showReport();
  board.ending(next.status);
  $('battle').classList.add('final-moment');
  setTimeout(showReport,1550);
}

function multiplayer() {
  mount('multiplayer', panel('Multiplayer', `<div class="stack">
    ${button('Live Join <span>→</span>', 'live-join', '')}
    ${button('Browse Servers <span>→</span>', 'managed-list')}
    ${button('Browse Lobbies <span>→</span>', 'browse')}
    ${button('Join by Invite <span>→</span>', 'invite')}
    ${button('Host Lobby <span>→</span>', 'host')}
    </div><p id="view-status" role="status"></p>
    <div id="host-download" class="actions" hidden><a class="button" href="https://www.catnmice.com/game/catandmouse/edition/download.html" target="_blank" rel="noopener">Get Cat &amp; Mouse Local Edition</a></div>`));
}

function joinByInvite() {
  mount('invite', panel('Join by Invite', `<label>Guest invitation link<input id="invite-link" placeholder="Paste the link from your host" enterkeyhint="go"></label>
    <div class="actions">${button('Open Waiting Room', 'open-invite', '')}</div><p id="view-status" role="status"></p>`, 'multiplayer'));
}

function allowedJoin(url) {
  const info = new URLSearchParams(url.hash.slice(1));
  const room = info.get('room');
  return !url.username && !url.password && url.pathname === '/' && /^[a-zA-Z0-9_-]{8,100}$/.test(room || '')
    && (url.protocol === 'https:' || (localHost && url.protocol === 'http:' && ['127.0.0.1', 'localhost'].includes(url.hostname)));
}

function message(text, isError = false) {
  const status = $('view-status');
  if (status) {
    status.hidden = false;
    status.textContent = text;
    status.classList.toggle('error', isError);
  }
}

async function browse() {
  mount('browse', panel('Live Lobbies', `<p id="view-status" role="status">Looking for rooms…</p><ul class="room-list" id="room-list"></ul>
    <div class="actions">${button('Refresh', 'browse')}${link('All Arcade Lobbies', returnToArcade())}</div>`, 'multiplayer'));
  if (!CAT_DIRECTORY_URL) return message('Cat & Mouse discovery is unavailable. You can still join with an invitation.', true);
  const list = $('room-list');
  const refresh = async () => {
    if (view !== 'browse' || list !== $('room-list')) return;
    clearTimeout(directoryPoll);
    if (document.hidden) {
      directoryPoll = setTimeout(refresh, 4000);
      return;
    }
    try {
      const response = await fetch(new URL('/rooms', CAT_DIRECTORY_URL), { cache: 'no-store', signal: AbortSignal.timeout(6000) });
      if (!response.ok) throw new Error('Directory unavailable');
      const { rooms } = await response.json();
      if (list !== $('room-list')) return;
      const items = [];
      for (const room of rooms) {
        if (String(room.version) !== String(PROTOCOL_VERSION) || !(room.openSeats > 0) || !(Date.parse(room.expiresAt) > Date.now())) continue;
        try {
          const url = new URL('/#room=' + encodeURIComponent(room.id), room.serverUrl);
          if (!allowedJoin(url)) continue;
          items.push(`<li><div><b>${escape(room.roomName)}</b><span>${escape(room.hostName)} · ${escape(MAPS[room.map]?.name || room.map)} · ${escape(DIFFICULTIES[room.difficulty]?.name || room.difficulty)} · ${escape(room.openSeats)} open</span></div>${link('Join', url.href, '')}</li>`);
        } catch { /* Skip corrupt origins. */ }
      }
      list.innerHTML = items.join('');
      message(items.length ? '' : 'No public rooms are open.');
    } catch {
      if (list !== $('room-list')) return;
      list.replaceChildren();
      message('Cat & Mouse discovery is unavailable. You can still join with an invitation.', true);
    }
    directoryPoll = setTimeout(refresh, 10000);
  };
  await refresh();
}

function settingsMarkup() {
  return `<label>Sound volume <input id="volume" type="range" min="0" max="1" step="0.05" value="${settings.volume}"></label>
    <label>Graphics quality<select id="quality">${options([['high', 'High'], ['low', 'Low']], settings.quality)}</select></label>
    <label class="check"><input type="checkbox" id="reduced" ${settings.reduced ? 'checked' : ''}> Reduced motion</label>
    <label class="check"><input type="checkbox" id="follow" ${settings.follow ? 'checked' : ''}> Follow my mouse with the camera</label>
    <label class="check"><input type="checkbox" id="touch" ${settings.touch ? 'checked' : ''}> Touch controls</label>
    <p>Move with WASD, the arrow keys or a tap on the floor. On Great Hunt maps, run into a friendly wall or building to climb over it. Tap a building and choose Climb to stay on top. Gates let you through without slowing down.</p>
    <p>On Great Hunt maps, walk close to walls or across carpet for quieter steps. Stop in cover to hide. If a rat saw you enter, break sight first. Water clears fresh tracks. Hold Shift to sneak over creaky boards or through mouse holes. Hold Space to sprint, then walk to recover. On touchscreens, tap Sneak or Run to change pace.</p>
    <p>In Great Hunt, Rabbit Dens, Flea Nests and Barracks share the troop count shown on your Troops button. They recruit at most one unit every four seconds per player. Spread your troops out to avoid the Cat’s tail sweep.</p>
    <p>A question mark means you still have time to slip away. A squeak brings nearby hunters to the sound. Stop scouts, runners and captains from carrying news of your buildings back to a nest. Building a wall two to three tiles from a nest seals it for 16 seconds.</p>
    <p>Choose a structure with 1–8 or the build menu, then click a tile or use the arrow keys to build on one of the four adjacent tiles. Press Esc to clear the selection. On touch, tap a tile and press Place.</p>
    <p>Defeat the Cat to win. His maximum health grows over time, and Menders or a break in combat can restore some of his health.</p>`;
}

function renderSettings() {
  mount('settings', panel('Settings', settingsMarkup() + `<p><a href="https://www.catnmice.com/game/catandmouse.html">Classic edition and account history</a></p>`));
}

function showHostConnectionError() {
  message(hostConnectionError, true);
  const download = $('host-download');
  if (download) download.hidden = false;
}

async function openHost() {
  if (!desktop) return showHostConnectionError();
  const hostButton = screen.querySelector('[data-action="host"]');
  hostButton.disabled = true;
  message('Connecting to the lobby host service…');
  try {
    const status = await control();
    if (!hostButton.isConnected) return;
    if (!resumeHosting(status)) hostSetup();
  } catch {
    if (hostButton.isConnected) showHostConnectionError();
  } finally {
    hostButton.disabled = false;
  }
}

function hostSetup() {
  mount('host', panel('Host Lobby', `<div class="form-grid">
    <label>Room name<input id="room-name" maxlength="60" value="${escape(draftRoom.roomName)}"></label>
    <label>Host name<input id="host-name" maxlength="30" value="${escape(draftRoom.hostName)}"></label>
    <label>Map<select id="room-map">${mapOptions(draftRoom.map)}</select></label>
    <label>Difficulty<select id="room-difficulty">${difficultyOptions(draftRoom.difficulty,draftRoom.map===mill.id)}</select></label>
    <label>Starting wave<select id="room-starting-wave">${startingWaveOptions(draftRoom.startingWave)}</select></label>
    <label>Seats<select id="capacity">${options([['1', '1 seat'], ['2', '2 seats'], ['3', '3 seats'], ['4', '4 seats']], draftRoom.capacity)}</select></label>
    <label>Visibility<select id="visibility">${options([['public', 'Public'], ['invite', 'Invite only']], draftRoom.visibility)}</select></label>
    </div><p class="difficulty-note" id="room-difficulty-note">${difficultyNote[draftRoom.difficulty]}</p>
    <div class="actions">${button('Start Server', 'host-start', '')}</div><p id="view-status" role="status"></p>`, 'multiplayer'));
}

async function control(method = 'GET', body, suffix = '') {
  let response, result;
  try {
    response = await fetch(`http://127.0.0.1:${controlPort}/host${suffix}`, {
      method, headers: { Authorization: 'Bearer ' + desktop, ...(body ? { 'Content-Type': 'application/json' } : {}) },
      ...(body ? { body: JSON.stringify(body) } : {}), signal: AbortSignal.timeout(4500),
    });
    result = await response.json();
  } catch { throw new Error(hostConnectionError); }
  if (response.status === 401 || response.status === 403) throw new Error(hostConnectionError);
  if (!response.ok) {
    const detail = result.message || result.error;
    throw new Error(response.status >= 500 ? [detail,hostConnectionError].filter(Boolean).join(' ') : detail || 'The host controls are unavailable.');
  }
  return result;
}

function resumeHosting(status) {
  if (!status.serverUrl || !status.lobbyId) return false;
  host = status;
  hostPolling = true;
  hostingStatus();
  void refreshHost();
  return true;
}

async function refreshHost() {
  clearTimeout(hostTimer);
  if (!hostPolling) return;
  try {
    const status = await control();
    if (!hostPolling) return;
    host = status;
    if (host.serverUrl && host.hostToken && host.lobbyId && !network) {
      connect(host.serverUrl, host.lobbyId, { name: draftRoom.hostName, hostToken: host.hostToken });
    }
    showHostStatus();
  } catch (error) {
    const line = $('host-status');
    if (hostPolling && line) {
      line.textContent = error.message;
      line.classList.add('error');
    }
  }
  if (hostPolling) hostTimer = setTimeout(refreshHost, 1500);
}

function showHostStatus() {
  const line = $('host-status');
  if (!line || !host) return;
  const failed = host.stage === 'failed';
  const details = failed ? 'Check the connection and retry from Cat & Mouse Local Edition.' : host.directoryStatus;
  line.textContent = [host.message, details].filter(Boolean).join(' · ');
  line.classList.toggle('error', failed);
  $('copy-invite').disabled = !host.inviteUrl;
  $('retry-tunnel').hidden = host.stage !== 'failed';
}

function hostingStatus(starting = false) {
  mount('hosting', panel('Opening the lobby', `<p id="host-status" role="status">Starting the match server…</p><p id="view-status" role="status"></p>
    <div class="actions">${button('Cancel', 'host-stop', 'secondary', starting)}${button('Retry Tunnel', 'host-retry', 'secondary', starting)}${button('Copy Invitation', 'copy-invite', 'secondary', true)}</div>`, null));
  screen.querySelector('[data-action="host-retry"]').id = 'retry-tunnel';
  $('retry-tunnel').hidden = true;
  screen.querySelector('[data-action="copy-invite"]').id = 'copy-invite';
  showHostStatus();
}

function joinPrompt() {
  const supplied = managedServer ? new URLSearchParams(location.search).get('name') : null;
  const name = supplied?.slice(0, 28).trim() || read('cat-mouse-name-v1', browserName);
  mount('join', panel('Enter the waiting room', `<label>Display name<input id="guest-name" value="${escape(name)}" maxlength="30" enterkeyhint="go"></label>
    <div class="actions">${button('Join Room', 'join-room', '')}${link('Return to Live Lobbies', returnToArcade())}</div><p id="view-status" role="status"></p>`, null));
}

function updateLobby() {
  const self = lobby?.players.find(entry => entry.id === playerId);
  if (!self || !$('battle').hidden) return;
  const inWaiting = lobby.phase === 'waiting';
  const controlsHost = self.isHost && !lobby.managed;
  const invite = controlsHost ? `<p id="host-status" role="status"></p><div class="actions">${button('Copy Invitation', 'copy-invite', 'secondary', !host?.inviteUrl)}
    ${button('Retry Tunnel', 'host-retry')}${button('Stop Hosting', 'host-stop')}</div>` : '';
  const start = self.isHost ? `${button('Start', 'normal-start', '', !lobby.canStart)}
    ${button('Force Start', 'force-start', 'secondary', !inWaiting)}` : '';
  if (view !== 'waiting') {
    mount('waiting', panel(escape(lobby.roomName), `<p id="room-summary"></p><ul class="roster" id="roster"></ul>
      <h2>Your loadout</h2><div id="lobby-kit"></div><div class="actions" id="ready-actions"></div>
      ${invite}<p id="view-status" role="status"></p>`, null));
    if (controlsHost) {
      screen.querySelector('[data-action="host-retry"]').id = 'retry-tunnel';
      screen.querySelector('[data-action="copy-invite"]').id = 'copy-invite';
    }
  }
  $('room-summary').textContent = `${MAPS[lobby.map]?.name || lobby.map} · ${DIFFICULTIES[lobby.difficulty]?.name || lobby.difficulty} · Starts at wave ${lobby.startingWave ?? 1} · ${lobby.players.length}/${lobby.capacity} seats`;
  $('roster').innerHTML = lobby.players.map(entry => `<li><b>${escape(entry.name)}${entry.isHost ? ' · Host' : ''}</b>
    <span>${entry.connected ? 'Connected' : 'Disconnected'} · ${entry.ready ? 'Ready' : 'Choosing loadout'}${entry.loaded ? ' · Battlefield loaded' : ''}
    · ${escape((entry.loadout || []).filter(type => TOWERS[type]).map(type => TOWERS[type].name).join(', '))}</span></li>`).join('');
  const key = JSON.stringify([lobbyKit, self.ready, inWaiting]);
  if ($('lobby-kit').dataset.key !== key) {
    $('lobby-kit').dataset.key = key;
    $('lobby-kit').innerHTML = (self.ready||!inWaiting?'':menuUI.presetMenu(kits,lobby.map===mill.id))+kitForm(lobbyKit, self.ready || !inWaiting,lobby.map===mill.id);
  }
  const buttons = `${button(self.ready ? 'Unready' : 'Ready', 'ready', self.ready ? 'secondary' : '', !inWaiting || !isCompleteLoadout(lobbyKit))}
    ${start}${controlsHost ? '' : button('Leave Room', 'leave-room')}`;
  if ($('ready-actions').dataset.key !== buttons) {
    $('ready-actions').dataset.key = buttons;
    $('ready-actions').innerHTML = buttons;
  }
  showHostStatus();
  if (lobby.phase === 'loading') message('Loading the battlefield for everyone…');
  else if (lobby.phase === 'countdown') message('Battle starts in a few seconds.');
  else if (lobby.phase === 'waiting' && !preserveStatus) message('');
}

function transmit(payload) {
  if (network?.socket?.readyState !== WebSocket.OPEN) return false;
  network.socket.send(JSON.stringify(payload));
  return true;
}

function connect(origin, room, identity) {
  disconnect();
  const tokenKey = 'cat-mouse-seat:' + new URL(origin).origin + ':' + room;
  const connection = { origin, room, identity, tokenKey, token: read(tokenKey, null, sessionStorage), attempt: 0, stopped: false };
  network = connection;
  openSocket(connection);
}

function openSocket(connection) {
  const url = new URL('/socket', connection.origin);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  const socket = new WebSocket(url);
  connection.socket = socket;
  const watchdog = setTimeout(() => socket.close(), 9000);
  socket.addEventListener('open', () => {
    if (network !== connection) return socket.close();
    transmit({ type: 'join', roomId: connection.room, version: PROTOCOL_VERSION, ...connection.identity, token: connection.token });
  });
  socket.addEventListener('message', async event => {
    if (network !== connection || connection.socket !== socket) return;
    let data;
    try { data = JSON.parse(event.data); } catch { return; }
    if (data.type === 'joined') {
      clearTimeout(watchdog);
      connection.token = data.token;
      connection.joinedSocket = socket;
      connection.attempt = 0;
      playerId = data.playerId;
      write(connection.tokenKey, data.token, sessionStorage);
      connection.priorKit = true;
      networkNotice('');
    } else if (data.type === 'lobby') {
      lobby = data.lobby;
      if (connection.priorKit) {
        const self = lobby.players.find(entry => entry.id === playerId);
        if (self?.loadout?.length === STARTER_LOADOUT.length) lobbyKit = normalizeLoadout(self.loadout);
        connection.priorKit = false;
      }
      updateLobby();
    } else if (data.type === 'prepare') {
      try {
        if (data.map === mill.id) await loadPaintings();
        if (network === connection && connection.socket === socket && MAPS[data.map]) {
          if (data.map === mill.id) prepareBattlefield(data.map);
          transmit({ type: 'loaded', matchId: data.matchId });
        }
      } catch { message('The battlefield did not load. Try rejoining the room.', true); }
    } else if (data.type === 'snapshot') {
      try {
        if (data.state.mapId === mill.id) await loadPaintings();
        if (network === connection && connection.socket === socket) receiveState(data.state, data.events);
      } catch (error) { terminal(error.message || 'The battlefield could not load.'); }
    } else if (data.type === 'delta') {
      if (state?.tick !== data.baseTick) transmit({ type: 'resync' });
      else receiveState({ ...state, ...data.changes }, data.events);
    } else if (data.type === 'action-result' && !data.ok) {
      reportCommandError(data.code);
    } else if (data.type === 'round-ended') {
      clearSeat(connection);
      if (resultsOpen) disconnect();
      else terminal('This match ended. Choose Live Join for the next game.');
    } else if (data.type === 'error') {
      if (!socketHasSeat(connection, socket) || ['room-changed', 'started', 'load-timeout', 'seat-expired'].includes(data.code)) {
        if (data.code === 'seat-expired') clearSeat(connection);
        connection.stopped = true;
        clearTimeout(watchdog);
        terminal(data.message || 'This room is unavailable.');
      } else if (lobby?.phase === 'running' || !$('battle').hidden) {
        reportCommandError(data.code, data.message);
      } else {
        preserveStatus = true;
        message(data.message || 'The room declined that request.', true);
      }
    }
  });
  socket.addEventListener('close', () => {
    clearTimeout(watchdog);
    if (network !== connection || connection.stopped) return;
    if (!connection.token || connection.attempt >= 12) {
      terminal(connection.token ? 'Your connection to the host ended.' : 'The host could not be reached. The room may have closed.');
      return;
    }
    connection.attempt++;
    if (pendingBuild) reportCommandError('connection-lost');
    networkNotice('Reconnecting to the host…');
    message('Reconnecting to the host…');
    connection.retry = setTimeout(() => openSocket(connection), Math.min(5000, 400 + connection.attempt * 460));
  });
}

function socketHasSeat(connection, socket) {
  return playerId && connection.joinedSocket === socket;
}

function clearSeat(connection) {
  try { sessionStorage.removeItem(connection.tokenKey); } catch { /* Storage can be disabled. */ }
}

function disconnect() {
  if (network) {
    network.stopped = true;
    clearTimeout(network.retry);
    network.socket?.close();
  }
  network = null;
  lobby = null;
  playerId = null;
  preserveStatus = false;
  lobbyKit = [...STARTER_LOADOUT];
}

function terminal(reason) {
  if (overlay.open) overlay.close();
  leaveBattle();
  disconnect();
  mount('unavailable', panel('Room unavailable', `<p class="error" role="status">${escape(reason)}</p>
    <div class="actions">${managedServer ? button('Live Join', 'live-join', '') : link('Return to Live Lobbies', returnToArcade(), '')}${button('Main Menu', 'title')}</div>
    <p id="view-status" role="status"></p>`, null));
}

function networkNotice(text) {
  $('network-status').hidden = !text;
  $('network-status').textContent = text;
}

function sound(kind) {
  if (!audio || settings.volume <= 0) return;
  const oscillator = audio.createOscillator();
  const gain = audio.createGain();
  const time = audio.currentTime;
  oscillator.type = kind === 'impact' ? 'triangle' : 'sine';
  oscillator.frequency.setValueAtTime(kind === 'impact' ? 140 : 530, time);
  oscillator.frequency.exponentialRampToValueAtTime(kind === 'impact' ? 65 : 770, time + .09);
  gain.gain.setValueAtTime(Math.max(.0002, settings.volume * .065), time);
  gain.gain.exponentialRampToValueAtTime(.0001, time + .13);
  oscillator.connect(gain).connect(audio.destination);
  oscillator.start();
  oscillator.stop(time + .14);
}

function unlockAudio() {
  if (typeof AudioContext !== 'function' || settings.volume <= 0) return;
  audio ||= new AudioContext();
  if (audio.state === 'suspended') audio.resume().catch(() => {});
}

async function startSolo() {
  if (!isCompleteLoadout(soloDraft.kit)) return;
  const mapId=soloDraft.mapId;
  message('Preparing the battlefield…');
  const screenId = view;
  try {
    if(mapId===mill.id)await loadPaintings();
    if (view !== screenId || solo) return;
    if(mapId===mill.id)prepareBattlefield(mill.id);
    playerId = 'solo-mouse';
    solo = createSimulation({
      matchId: crypto.randomUUID(), mapId, difficulty: soloDraft.difficulty,
      startingWave: soloDraft.startingWave,
      players: [{ id: playerId, name: 'Mouse', loadout: soloDraft.kit }],
    });
    battleTime = 0;
    receiveState(solo.snapshot({filtered:true}));
  } catch (error) { leaveBattle(); console.error(error); message(`The battlefield could not start. ${error.message}`, true); }
}

function receiveState(next, effects = next.events) {
  if (!state || state.matchId !== next.matchId) {
    document.documentElement.dataset.catnmicePlaying='true';window.dispatchEvent(new Event('catnmice-game-started'));if(location.protocol==='https:'&&location.hostname.endsWith('.trycloudflare.com')){void import('https://www.catnmice.com/hub/community-activity.mjs').then(m=>m.recordCommunity('cat')).catch(()=>{});}
    releaseScene?.(); releaseScene=null;
    huntControls?.dispose(); board.dispose?.(); huntControls=null;fog=null;
    if(MAPS[next.mapId]?.theme){
      if(next.worldVersion!==WORLD_VERSION)throw new Error('This world needs an updated game client.');
      const map=generateWorld(next.mapId,next.seed);
      fog=createSight(map);
      try{
        board=new HuntBoard(canvas,$('minimap'));
        board.reset(next.mapId,next.seed,map);
      } catch(error) {
        console.warn('WebGL unavailable, switching to tactical view.',error);
        board.dispose?.();
        board=new FieldMap(canvas,$('minimap'));
        board.reset(next.mapId,next.seed,map);
      }
      huntControls=controls({canvas,map,id:playerId,board,send:sendCommand,clearBuild:resetPlacement,settings,getAudio:()=>audio});
    }else{
      board=new Battlefield(canvas,$('minimap'));
      board.reset(next.mapId);
    }
    board.camera.follow = settings.follow;
    resetPlacement();
    syncBattleLayout();
    resultsOpen = false;
    $('menu').hidden = true;
    $('battle').hidden = false;
    renderBuild(next.players.find(entry => entry.id === playerId)?.loadout || STARTER_LOADOUT);
    canvas.focus({ preventScroll: true });
  }
  state = next;
  fog?.show(next);
  const recent = board.push(next, effects, playerId);
  if (pendingBuild) {
    const matchesBuild = entry => entry.ownerId === playerId && entry.x === pendingBuild.x && entry.y === pendingBuild.y;
    if (next.structures.some(entry => entry.type === pendingBuild.type && matchesBuild(entry))
      || recent.some(event => event.type === 'build' && event.kind === pendingBuild.type && matchesBuild(event))) {
      pendingBuild = null;
      updatePlacement();
    }
  }
  const active = recent.filter(event => event.time >= next.time - 300);
  if(huntControls)huntControls.update(next,active);
  else{
    if (active.some(event => event.type === 'impact')) sound('impact');
    if (active.some(event => event.type === 'collect' && event.entityId === playerId)) sound('pickup');
  }
  if (next.status === 'won' || next.status === 'lost') finish(next);
}

function finish(next) {
  if(next.mapId!==mill.id)return finishHunt(next);
  if (resultsOpen) return;
  resultsOpen = true;
  profile.matches = { ...profile.matches, ...read('cat-mouse-profile-v1', { matches: {} }).matches };
  if (!Object.hasOwn(profile.matches, next.matchId)) {
    profile.matches[next.matchId] = { result: next.status, map: next.mapId, date: new Date().toISOString(), wave: next.wave, startingWave: next.startingWave ?? 1 };
    write('cat-mouse-profile-v1', profile);
  }
  resetPlacement();
  const wave = Math.max(next.startingWave ?? 1, next.wave);
  showOverlay(next.status === 'won' ? 'The Cat is defeated!' : 'The mice were caught',
    `<p>${next.status === 'won' ? `You defeated the Cat on wave ${wave}.` : `The Cat and his swarm caught every mouse on wave ${wave}.`}</p>
    <div class="actions">${button('Main Menu', 'exit-battle', '')}</div>`);
}

function leaveBattle() {
  $('battle').classList.remove('final-moment');
  huntControls?.dispose();huntControls=null;fog=null;
  board.dispose?.();board=new Battlefield(canvas,$('minimap'));
  solo = null;
  state = null;
  paused = false;
  resultsOpen = false;
  resetPlacement();
  keys.clear();
  networkNotice('');
  $('battle').hidden = true;
  $('menu').hidden = false;
}

function renderBuild(kit) {
  $('build-bar').innerHTML = kit.map((type, index) => {
    const item = TOWERS[type];
    return `<button type="button" data-build="${index}" aria-pressed="false" title="${escape(item.description)}"><span class="hotkey">${index + 1}</span>
      ${cardIcon(type)}<b>${escape(item.name)}</b><small>${item.cost} cheese</small></button>`;
  }).join('');
  updateSelected();
}

function setBuildTray(open) {
  $('build-toggle').setAttribute('aria-expanded', String(open));
}

function syncBattleLayout() {
  $('battle-overview').open = !mobileLayout.matches;
  setBuildTray(false);
}

function resetPlacement() {
  selected = null;
  cursor = null;
  aimTile = null;
  touchAim = false;
  pendingBuild = null;
  placementMessage = '';
  placementMessageUntil = 0;
  fieldTouch = null;
  setBuildTray(false);
  updateSelected();
}

function finishPlacement() {
  resetPlacement();
  if (mobileLayout.matches) $('build-toggle').focus({ preventScroll: true });
  else canvas.focus({ preventScroll: true });
}

function selectSlot(slot, useTouch) {
  huntControls?.close();
  if (pendingBuild) return;
  if (slot === selected && touchAim === useTouch) return resetPlacement();
  const movingKeys = keys.size;
  for (const key of Object.keys(arrowDirections)) keys.delete(key);
  if (keys.size !== movingKeys) walk();
  selected = slot;
  touchAim = useTouch;
  aimTile = null;
  placementMessage = '';
  setBuildTray(false);
  updateSelected();
  if (touchAim) $('build-cancel').focus({ preventScroll: true });
  else canvas.focus({ preventScroll: true });
}

function updateSelected() {
  $('build-bar').querySelectorAll('[data-build]').forEach(button => button.setAttribute('aria-pressed', String(Number(button.dataset.build) === selected)));
  $('battle').classList.toggle('touch-aim', touchAim);
  updatePlacement();
}

function updatePlacement() {
  const type = selectedTower();
  const error = type && aimTile && getPlacementError(state, playerId, type, aimTile.x, aimTile.y);
  const prompt = !type ? 'WASD or arrows to move · 1–8 to select a build'
    : `${TOWERS[type].name} · Click a tile or use an arrow key to build beside you · Esc to clear`;
  let status = placementMessage || prompt;
  if (pendingBuild) status = 'Placing…';
  else if (touchAim && type) {
    if (!aimTile) status = `Tap a tile for ${TOWERS[type].name}.`;
    else status = placementMessage || (error ? commandErrors[error] || 'Choose another tile.' : `${TOWERS[type].name} · ${TOWERS[type].cost} cheese`);
  }
  if ($('build-info').textContent !== status) $('build-info').textContent = status;
  $('battle').classList.toggle('action-status', !touchAim && Boolean(placementMessage || pendingBuild));
  $('build-toggle').disabled = Boolean(pendingBuild);
  $('build-place').disabled = !touchAim || !aimTile || Boolean(error || pendingBuild);
}

function selectedTower() {
  const player = state?.players.find(entry => entry.id === playerId);
  return selected === null ? null : (player?.loadout || STARTER_LOADOUT)[selected];
}

const commandErrors = {
  'no-troops':'Train troops at a den, nest or barracks.', 'invalid-order':'Select an order and a walkable tile.',
  'no-tunnel':'Build a second tunnel entrance.', 'too-far':'Move closer to that building.', 'full-health':'Already at full health.',
  cooldown:'Wait for the entrance to recover.', 'not-your-structure':'Choose one of your own buildings.',
  occupied: 'This tile is occupied.', 'out-of-reach': 'Move closer to build here.', 'not-enough-cheese': 'You need more cheese.',
  blocked: 'This terrain cannot be built on.', 'spawn-protected': 'Keep the entrance clear.', 'invalid-cell': 'Choose a tile inside the map.',
  'structure-limit': 'The battlefield is at its building limit.', 'economy-limit': 'You’ve reached the limit for this building.',
  'mouse-caught': 'Your mouse has been caught.', 'match-ended': 'The match has ended.', 'under-construction': 'Wait for this building to finish.',
  'connection-lost': 'Connection lost. Try again when you reconnect.',
};

function reportCommandError(code, detail) {
  pendingBuild = null;
  placementMessage = detail || commandErrors[code] || 'That action could not be completed.';
  placementMessageUntil = performance.now() + 3200;
  updatePlacement();
}

function sendCommand(command) {
  if (!state || paused || state.status !== 'active') return false;
  if (!solo) {
    const sent = transmit({ type: 'input', command });
    if (!sent && command.type !== 'move') reportCommandError('connection-lost');
    return sent;
  }
  const response = solo.command(playerId, command);
  if (response && !response.ok && command.type !== 'move') {
    reportCommandError(response.code);
  }
  return Boolean(response?.ok);
}

function updateHud() {
  const player = state.players.find(entry => entry.id === playerId);
  if (!player) return;
  $('cheese').textContent = player.cheese;
  $('health').textContent = `${Math.ceil(player.hp)}/${player.maxHp}`;
  const cat = state.enemies.find(entry => entry.type === 'cat');
  const warning = cat?.windupUntil > state.time ? {
    pounce: 'Pounce incoming', 'tail-sweep': 'Tail sweep incoming', 'cat-charge': 'Charge incoming',
  }[cat.attackKind] : null;
  const startingWave = state.startingWave ?? 1;
  $('wave-title').textContent = state.wave < startingWave ? `Wave ${startingWave} ahead` : `Wave ${state.wave}`;
  const until = Math.max(0, Math.ceil((state.nextWaveAt - state.time) / 1000));
  $('wave-clock').textContent = !player.hp ? 'Mouse caught' : warning || (Number.isFinite(until) && state.nextWaveAt
    ? until ? `Next wave in ${until}s` : 'Wave incoming'
    : '');
  $('objective').textContent = cat ? `Cat ${Math.ceil(cat.hp)}/${cat.maxHp} HP` : state.status === 'won' ? 'Cat defeated' : '';
  if(state.catHp)$('objective').textContent='Cat  '+Math.ceil(state.catHp.hp).toLocaleString()+' / '+state.catHp.maxHp.toLocaleString();
  const activeEnemies = state.enemies;
  const hint = activeEnemies.some(enemy => enemy.type === 'sapper' && enemy.windupUntil > state.time)
    ? 'Sapper blast · spread out' : activeEnemies.some(enemy => enemy.type === 'mender')
      ? 'Menders can heal the Cat' : activeEnemies.some(enemy => enemy.type === 'sapper')
        ? 'Sappers attack clustered towers' : '';
  $('threat-hint').hidden = !hint;
  $('threat-hint').textContent = hint;
  $('teammates').innerHTML = state.players.filter(entry => entry.id !== playerId).map(entry => {
    const connection = lobby?.players.find(player => player.id === entry.id);
    return `<div>${escape(entry.name)} · ${connection?.connected === false ? 'Offline' : entry.hp > 0 ? Math.ceil(entry.hp) + ' HP' : 'Caught'}</div>`;
  }).join('');
  $('build-bar').querySelectorAll('[data-build]').forEach(button => {
    const item = TOWERS[player.loadout[Number(button.dataset.build)]];
    button.classList.toggle('unaffordable', player.cheese < item.cost);
  });
  updatePlacement();
}

function frame(now) {
  if (state) {
    if (solo && !paused && state.status === 'active') {
      battleTime += Math.min(now - (previousFrame || now), 180);
      while (battleTime >= STEP_MS && state.status === 'active') {
        solo.step();
        receiveState(solo.snapshot({filtered:true}));
        battleTime -= STEP_MS;
      }
    }
    if (now - lastHud >= 125) {
      if (pendingBuild && now > pendingBuild.deadline) reportCommandError(null, 'Placement wasn’t confirmed. Check the tile and try again.');
      if (!touchAim && now > placementMessageUntil) placementMessage = '';
      updateHud();
      lastHud = now;
    }
    const type = selectedTower();
    const tile = touchAim ? aimTile : cursor;
    const target = type && tile ? { ...tile, type, fixed: touchAim, available: !getPlacementError(state, playerId, type, tile.x, tile.y) } : null;
    board.draw(now, settings, target);
  } else if (view === 'waiting' && lobby?.phase === 'countdown') {
    const seconds = Math.max(1, Math.ceil((lobby.countdownUntil - Date.now()) / 1000));
    const label = `Battle starts in ${seconds}…`;
    if ($('view-status').textContent !== label) message(label);
  }
  previousFrame = now;
  requestAnimationFrame(frame);
}

function showOverlay(title, content) {
  $('overlay-content').innerHTML = `<h2>${title}</h2>${content}`;
  if (!overlay.open) overlay.showModal();
}

function battleMenu() {
  if (resultsOpen) return;
  huntControls?.close();
  if(solo)huntControls?.pause();
  stopWalking();
  paused = Boolean(solo);
  showOverlay(solo ? 'Paused' : 'Match Menu', `${settingsMarkup()}
    <div class="actions">${button('Resume', 'close-overlay', '')}${button('Leave Match', 'exit-battle')}</div>`);
}

async function action(id) {
  unlockAudio();
  if (id === 'title') title();
  if (id === 'solo-setup') soloSetup();
  if (id === 'multiplayer') multiplayer();
  if (id === 'invite') joinByInvite();
  if (id === 'browse') await browse();
  if (id === 'live-join' || id === 'managed-list') await managedServers(id === 'live-join');
  if (id === 'settings') renderSettings();
  if (id === 'host') {
    if (view === 'title') multiplayer();
    await openHost();
  }
  if (id === 'starter') { soloDraft.kit = [...STARTER_LOADOUT]; soloSetup(); }
  if (id === 'start-solo') await startSolo();
  if (id === 'open-invite') {
    try {
      const url = new URL($('invite-link').value.trim());
      if (!allowedJoin(url)) throw new Error();
      location.assign(url.href);
    } catch { message('Use the complete guest invitation from your host.', true); }
  }
  if (id === 'join-room') {
    const name = $('guest-name').value.trim() || browserName;
    write('cat-mouse-name-v1', name);
    $('guest-name').disabled = true;
    message('Contacting the match server…');
    if (!network) connect(location.origin, expectedRoom, { name, invite: inviteCode || undefined });
  }
  if (id === 'host-start') {
    draftRoom = { roomName: $('room-name').value.trim(), hostName: $('host-name').value.trim(), map: $('room-map').value,
      difficulty: $('room-difficulty').value, startingWave: Number($('room-starting-wave').value),
      capacity: Number($('capacity').value), visibility: $('visibility').value };
    if (!draftRoom.roomName || !draftRoom.hostName) return message('Enter a room name and host name.', true);
    write('cat-mouse-name-v1', draftRoom.hostName);
    host = null;
    hostingStatus(true);
    try {
      host = await control('POST', draftRoom);
      hostPolling = true;
      screen.querySelector('[data-action="host-stop"]').disabled = false;
      $('retry-tunnel').disabled = false;
      showHostStatus();
      await refreshHost();
    } catch (error) {
      hostSetup();
      message(error.message, true);
    }
  }
  if (id === 'host-retry') {
    try { host = await control('POST', null, '/retry'); showHostStatus(); } catch (error) { message(error.message, true); }
  }
  if (id === 'host-stop') {
    try {
      hostPolling = false;
      clearTimeout(hostTimer);
      if (network) clearSeat(network);
      disconnect();
      host = await control('DELETE');
      multiplayer();
    } catch (error) { message(error.message, true); }
  }
  if (id === 'copy-invite' && host?.inviteUrl) {
    try { await navigator.clipboard.writeText(host.inviteUrl); message('Invitation copied.'); }
    catch { showOverlay('Guest Invitation', `<label>Copy this link<input value="${escape(host.inviteUrl)}" readonly></label><div class="actions">${button('Done', 'close-overlay', '')}</div>`); }
  }
  if (id === 'ready') {
    preserveStatus = false;
    const ready = lobby.players.find(entry => entry.id === playerId)?.ready;
    transmit({ type: 'ready', ready: !ready, loadout: lobbyKit });
  }
  if (id === 'normal-start') {
    preserveStatus = false;
    transmit({ type: 'start', force: false });
  }
  if (id === 'force-start') {
    const entrants = lobby.players.filter(entry => entry.connected).map(entry => `<li>${escape(entry.name)} · ${entry.ready ? 'Ready' : 'Joining with current choices and starter slots'}</li>`).join('');
    showOverlay('Force Start', `<p>These connected players will enter if they load the battlefield in time.</p><ul>${entrants}</ul>
      <div class="actions">${button('Confirm Force Start', 'confirm-force', '')}${button('Cancel', 'close-overlay')}</div>`);
  }
  if (id === 'confirm-force') {
    overlay.close();
    preserveStatus = false;
    transmit({ type: 'start', force: true });
  }
  if (id === 'leave-room' || id === 'exit-battle') {
    if (overlay.open) overlay.close();
    transmit({ type: 'leave' });
    if (network) clearSeat(network);
    disconnect();
    leaveBattle();
    if (desktop && host?.serverUrl) {
      hostPolling = false;
      try { host = await control('DELETE'); } catch { /* The launcher reports shutdown state on next open. */ }
      clearTimeout(hostTimer);
    }
    if (id === 'leave-room' && expectedRoom && !managedServer) joinPrompt(); else title();
  }
  if (id === 'close-overlay') overlay.close();
}

document.addEventListener('click', event => {
  const target = event.target.closest('button');
  if (!target || target.disabled) return;
  if (target.dataset.action) action(target.dataset.action).catch(error => message(error.message, true));
  if (target.dataset.build !== undefined) {
    selectSlot(Number(target.dataset.build), mobileLayout.matches || event.pointerType === 'touch');
  }
});

$('build-toggle').onclick = () => {
  if (!state || overlay.open) return;
  const open = $('build-toggle').getAttribute('aria-expanded') !== 'true';
  resetPlacement();
  setBuildTray(open);
};
$('build-cancel').onclick = finishPlacement;
$('build-place').onclick = () => {
  if (!touchAim || !aimTile || pendingBuild || overlay.open) return;
  const type = selectedTower();
  const { x, y } = aimTile;
  const error = getPlacementError(state, playerId, type, x, y);
  if (error) return reportCommandError(error);
  const command = { type: 'build', slot: selected, x, y };
  if (sendCommand(command)) {
    finishPlacement();
    if (!solo) pendingBuild = { x, y, type, deadline: performance.now() + 5000 };
    updatePlacement();
  }
};
mobileLayout.addEventListener('change', syncBattleLayout);

document.addEventListener('change', event => {
  const element = event.target;
  if (element.id === 'solo-difficulty') {
    soloDraft.difficulty = element.value;
    $('solo-difficulty-note').textContent = difficultyNote[element.value];
  }
  if (element.id === 'room-difficulty') $('room-difficulty-note').textContent = difficultyNote[element.value];
  if (element.id === 'solo-starting-wave') soloDraft.startingWave = Number(element.value);
  if (element.dataset.slot !== undefined) {
    const kit = view === 'waiting' ? lobbyKit : soloDraft.kit;
    const updated = Number(element.dataset.slot);
    const next = equipSlot(kit, updated, element.value);
    if (!next) {
      element.value=kit[updated];
      return message('Choose a different wall or use another slot.',true);
    }
    if (view === 'waiting') {
      lobbyKit=next;
      transmit({ type:'ready', ready:false, loadout:lobbyKit });
      updateLobby();
    } else {
      soloDraft.kit=next;
      soloSetup();
    }
    document.querySelector(`[data-slot="${updated}"]`)?.focus({ preventScroll: true });
  }
  if (!['volume', 'quality', 'reduced', 'follow', 'touch'].includes(element.id)) return;
  settings[element.id] = element.type === 'checkbox' ? element.checked : element.id === 'volume' ? Number(element.value) : element.value;
  if (element.id === 'follow') board.camera.follow = settings.follow;
  write('cat-mouse-settings-v1', settings);
});

const arrowDirections = { arrowup: [0, -1], arrowright: [1, 0], arrowdown: [0, 1], arrowleft: [-1, 0] };
const directionKeys = {
  ...arrowDirections, w: arrowDirections.arrowup, a: arrowDirections.arrowleft,
  s: arrowDirections.arrowdown, d: arrowDirections.arrowright,
};

function placeSelected(x, y) {
  placementMessage = '';
  sendCommand({ type: 'build', x, y, slot: selected });
}

function walk() {
  const vectors = [...new Set([...keys].map(key => directionKeys[key]))];
  const right = Math.sign(vectors.reduce((sum, vector) => sum + vector[0], 0));
  const down = Math.sign(vectors.reduce((sum, vector) => sum + vector[1], 0));
  const vector=[Math.sign(right+down),Math.sign(down-right)];
  const [dx,dy]=board.toWorld?.(...vector)||vector;
  sendCommand({type:'move',dx,dy});
}

function stopWalking() {
  if (!keys.size) return;
  keys.clear();
  walk();
}

window.addEventListener('keydown', event => {
  if (!state || overlay.open || event.target.matches?.('input,select,textarea,[contenteditable="true"]')) return;
  const key = event.key.toLowerCase();
  if (selected !== null && Object.hasOwn(arrowDirections, key)) {
    event.preventDefault();
    if (event.repeat || pendingBuild) return;
    const player = state.players.find(entry => entry.id === playerId);
    if (!player) return;
    const [dx, dy] = board.toWorld?.(...arrowDirections[key])||arrowDirections[key];
    if (touchAim) {
      touchAim = false;
      aimTile = null;
      updateSelected();
      canvas.focus({ preventScroll: true });
    }
    placeSelected(Math.round(player.x) + dx, Math.round(player.y) + dy);
    return;
  }
  if (Object.hasOwn(directionKeys, key)) {
    event.preventDefault();
    if (!keys.has(key)) { keys.add(key); walk(); }
  } else if (/^[1-8]$/.test(key)) {
    const slot = Number(key) - 1;
    if (slot !== selected || touchAim) selectSlot(slot, false);
  } else if (key === 'escape') {
    if (selected !== null || $('build-toggle').getAttribute('aria-expanded') === 'true') finishPlacement();
    else battleMenu();
  }
});
window.addEventListener('keyup', event => { if (keys.delete(event.key.toLowerCase())) walk(); });
window.addEventListener('blur', stopWalking);
canvas.addEventListener('pointermove', event => {
  if (event.pointerType === 'touch') {
    if (fieldTouch?.id === event.pointerId && Math.hypot(event.clientX - fieldTouch.x, event.clientY - fieldTouch.y) > 12) fieldTouch = null;
    return;
  }
  if (!state || !board.tileX) return;
  const point = board.coordinates(event.offsetX, event.offsetY);
  cursor = { x: Math.round(point.x), y: Math.round(point.y) };
});
canvas.addEventListener('pointerleave', () => { cursor = null; });

function useBattlefield(event) {
  if (!state || !board.tileX || overlay.open) return;
  unlockAudio();
  if ($('build-toggle').getAttribute('aria-expanded') === 'true') {
    setBuildTray(false);
    return;
  }
  const point = board.coordinates(event.offsetX, event.offsetY);
  const x = Math.round(point.x);
  const y = Math.round(point.y);
  placementMessage = '';
  if (selected !== null) {
    if (touchAim || event.pointerType === 'touch') {
      touchAim = true;
      aimTile = { x, y };
      updateSelected();
      return;
    }
    return placeSelected(x, y);
  }
  if(huntControls?.choose(x,y,event))return;
  const tower = !pendingBuild && state.structures.find(entry => entry.x === x && entry.y === y && entry.ownerId === playerId && !entry.branch && TOWERS[entry.type]?.upgrades);
  if (tower) {
    stopWalking();
    const choices = Object.entries(TOWERS[tower.type].upgrades).map(([branch, details]) => `<p>${escape(details.description)}</p>${button(`${escape(details.name)} · ${details.cost} cheese`, `upgrade/${x}/${y}/${branch}`, '')}`).join('');
    showOverlay('Upgrade ' + escape(TOWERS[tower.type].name), `${choices}<div class="actions">${button('Cancel', 'close-overlay')}</div>`);
  } else {
    keys.clear();
    sendCommand({ type: 'move', x, y });
  }
}

canvas.addEventListener('pointerdown', event => {
  if (event.button !== 0) return;
  if (event.pointerType !== 'touch') return useBattlefield(event);
  if (!settings.touch) return;
  fieldTouch = event.isPrimary ? { id: event.pointerId, x: event.clientX, y: event.clientY } : null;
});
canvas.addEventListener('pointerup', event => {
  if (event.pointerType !== 'touch' || fieldTouch?.id !== event.pointerId) return;
  const { x, y } = fieldTouch;
  fieldTouch = null;
  if (Math.hypot(event.clientX - x, event.clientY - y) <= 12) useBattlefield(event);
});
canvas.addEventListener('pointercancel', () => { fieldTouch = null; });
document.addEventListener('click', event => {
  const value = event.target.closest('button')?.dataset.action;
  if (!value?.startsWith('upgrade/')) return;
  const [, x, y, branch] = value.split('/');
  sendCommand({ type: 'upgrade', x: Number(x), y: Number(y), branch });
  overlay.close();
});
canvas.addEventListener('wheel', event => {
  event.preventDefault();
  board.scale(event.deltaY < 0 ? 1 : -1);
}, { passive: false });
$('zoom-in').onclick = () => board.scale(1);
$('zoom-out').onclick = () => board.scale(-1);
$('camera').onclick = () => { board.camera.follow = !board.camera.follow; };
$('minimap').onclick = event => {
  if (!state) return;
  board.pan(event.offsetX / $('minimap').clientWidth * state.size, event.offsetY / $('minimap').clientHeight * state.size);
};
$('battle-menu').onclick = battleMenu;
overlay.addEventListener('close', () => { paused = false; });
overlay.addEventListener('cancel', event => { if (resultsOpen) event.preventDefault(); });
window.addEventListener('pointerdown', unlockAudio, { once: true });

requestAnimationFrame(frame);
if (expectedRoom) {
  joinPrompt();
  if (managedServer || read('cat-mouse-seat:' + location.origin + ':' + expectedRoom, null, sessionStorage)) {
    action('join-room').catch(error => message(error.message, true));
  }
} else if (managedMenu === 'live' || managedMenu === 'browse') {
  multiplayer();
  managedServers(managedMenu === 'live').catch(error => message(error.message, true));
} else if (wantsToHost) {
  multiplayer();
  void openHost();
} else if (wantsMultiplayer) {
  multiplayer();
} else {
  title();
  if (desktop) control().then(status => {
    if (view === 'title') resumeHosting(status);
  }).catch(() => {});
}
