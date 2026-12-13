import {college, isTop25, SCOREBOARD_URL} from './league.mjs';
import {parseSchedule, team} from './core.mjs';
import {button, el as element, icon} from './dial-ui.mjs';

const filters = [
  ['all','All games'], ['live','Live'], ['my','My games'], ['upcoming','Upcoming'],
  ['completed','Completed'], ['redzone','Red zone'], ['close','Close games']
];
const competition = event => event?.competitions?.[0];
const number = v => v != null && String(v).trim() !== '' && Number.isFinite(Number(v));
const stateOf = e => competition(e)?.status?.type?.state || e?.status?.type?.state;
const kickoff = new Intl.DateTimeFormat(undefined,{weekday:'short', month:'short', day:'numeric', hour:'numeric', minute:'2-digit'});
const teamCode = (g,side) => team(g[side])?.abbreviation || g[side+'Team']?.abbreviation || g[side];
const matchup = g => teamCode(g,'away')+' at '+teamCode(g,'home');
const hasFavorite = (g,ids) => ids.includes(g.home) || ids.includes(g.away);

export function inRedZone(event) {
  const c = competition(event), s = c?.situation;
  if (!s || stateOf(event) !== 'in') return false;
  if (typeof s.isRedZone === 'boolean') return s.isRedZone;
  if (number(s.yardsToEndzone)) return +s.yardsToEndzone > 0 && +s.yardsToEndzone <= 20;
  const match = String(s.possessionText || s.downDistanceText || '').match(/([a-z0-9&]+)\s+(\d+)\s*$/i);
  if (!match || +match[2] < 1 || +match[2] > 20 || s.possession == null) return false;
  const defense = c.competitors?.find(t => String(t.team?.id ?? t.id) !== String(s.possession));
  return !!defense && defense.team?.abbreviation?.toUpperCase() === match[1].toUpperCase()
    && c.competitors.some(t => String(t.team?.id ?? t.id) === String(s.possession));
}

export function isClose(g) {
  return g.state === 'in' && number(g.awayScore) && number(g.homeScore) && Math.abs(g.awayScore-g.homeScore) <= 8;
}

export function matchesFilter(name,g,event,ids) {
  switch (name) {
    case 'live': return g.state === 'in';
    case 'my': return ids.includes(g.id);
    case 'upcoming': return g.state === 'pre';
    case 'completed': return g.state === 'post';
    case 'redzone': return inRedZone(event);
    case 'close': return isClose(g);
    default: return true;
  }
}

export function teamColor(g,side) {
  const value = String(g?.[side+'Team']?.color || '').replace(/^#/,'');
  return /^[0-9a-f]{6}$/i.test(value) ? '#'+value : side === 'home' ? '#24a09d' : '#4174ae';
}

export function logoUrl(g,side) {
  const t = g?.[side+'Team'];
  const src = t?.logo || t?.logos?.[0]?.href || '';
  if (/^https:\/\/(?:[a-z0-9-]+\.)*espncdn\.com\//i.test(src)) return src;
  const id = college ? t?.id : t?.abbreviation || g?.[side];
  if (!id || !/^[a-z0-9]+$/i.test(id)) return '';
  const sport = college ? 'ncaa' : 'nfl';
  return 'https://a.espncdn.com/i/teamlogos/'+sport+'/500/'+String(id).toLowerCase()+'.png';
}

export function weekURL(year,seasonType,week) {
  const url = new URL(SCOREBOARD_URL);
  url.searchParams.set('dates',year);
  url.searchParams.set('seasontype',seasonType);
  url.searchParams.set('week',week);
  return url.toString();
}

// Work on a draft until Save. Bulk actions append new games and keep the chosen order.
export function editRotation(ids, games, action, favorites = [], id) {
  const result = [...new Set(ids)];
  if (action === 'clear') return [];
  if (action === 'finished') return result.filter(key => !games.some(g => g.id === key && g.state === 'post'));
  if (action === 'live' || action === 'favorites') {
    const additions = games.filter(g => action === 'live' ? g.state === 'in' : hasFavorite(g,favorites));
    return [...new Set([...result,...additions.map(g => g.id)])];
  }
  const index = result.indexOf(id);
  if (action === 'toggle') return index < 0 ? [...result,id] : result.filter(key => key !== id);
  const target = action === 'up' ? index - 1 : action === 'down' ? index + 1 : index;
  if (index >= 0 && target >= 0 && target < result.length) [result[target],result[index]] = [result[index],result[target]];
  return result;
}

const el = (tag,cls,text) => element(tag,text,cls);
function setText(node,value) {
  if (node.textContent !== value) node.textContent = value;
}
function teamRow(g,side) {
  const row = el('div','gd-team gd-'+side);
  const logo = el('span','gd-logo',teamCode(g, side));
  const url = logoUrl(g,side);
  if (url) {
    const image = el('img');
    image.alt = '';
    image.loading = 'lazy';
    image.width = image.height = 40;
    image.onerror = () => { logo.textContent = teamCode(g,side); };
    image.src = url;
    logo.replaceChildren(image);
  }
  const identity = el('div','gd-name');
  const t = team(g[side]), rank = g[side+'Rank'];
  const prefix = rank >= 1 && rank <= 25 ? '#'+rank+' ' : '';
  identity.append(el('small',null,prefix+(college ? teamCode(g,side) : t?.city ?? '')),
    el('strong',null,college ? g[side+'Team']?.shortDisplayName || t?.city || t?.name : t?.nickname || teamCode(g,side)));
  const possession = el('span','gd-ball');
  possession.append(icon('ball'));
  possession.setAttribute('aria-label','Possession');
  possession.setAttribute('role','img');
  const score = el('strong','gd-score');
  row.append(logo,identity,possession,score);
  return row;
}

function situationOf(event,g) {
  const s = competition(event)?.situation;
  if (g.state !== 'in' || !s) return '';
  const possessor = ['away','home'].find(side => s.possession != null && String(g[side+'Team']?.id) === String(s.possession));
  const down = s.downDistanceText || [s.shortDownDistanceText,s.possessionText].filter(Boolean).join(' at ');
  return [possessor ? teamCode(g,possessor) : '',down].filter(Boolean).join(' · ');
}

function createManager({games,rotation,setRotation,read}) {
  const sheet = el('dialog','gd-manager');
  sheet.id = 'manageGames';
  sheet.setAttribute('aria-labelledby','gd-manager-title');
  const title = el('h2',null,'Manage games');
  title.id = 'gd-manager-title';
  const close = button('×',() => sheet.close());
  close.setAttribute('aria-label','Cancel game changes');
  const top = el('div','gd-manager-top');
  top.append(title,close);
  const tools = el('div','gd-manager-actions'), list = el('div','gd-selection');
  const hint = el('p','gd-hint','Choose games and set the order for Next and Previous. Your station keeps playing.');
  let draft = [];
  const status = el('span','gd-count');
  status.setAttribute('role','status');
  const save = button('Save games',() => { setRotation(draft); sheet.close(); },'gd-primary');
  const bottom = el('div','gd-manager-bottom');
  bottom.append(status,save);
  sheet.append(top,hint,tools,list,bottom);
  document.body.append(sheet);

  function change(action,id) {
    draft = editRotation(draft,games(),action,read('favorites',[]),id);
    paint();
    if (id) {
      const row = [...list.children].find(item => item.dataset.gameId === id);
      const target = row?.querySelector('[data-move="'+action+'"]:enabled') || row?.querySelector('input');
      target?.focus({preventScroll:true});
      if (action !== 'toggle') row?.scrollIntoView({block:'nearest'});
    }
  }
  function paint() {
    const all = games();
    const selected = draft.map(id => all.find(g => g.id === id)).filter(Boolean);
    const rest = all.filter(g => !draft.includes(g.id));
    status.textContent = selected.length+' following';
    for (const control of tools.children) {
      const action = control.dataset.bulk;
      control.disabled = editRotation(draft,all,action,read('favorites',[])).length === draft.length;
    }
    const fragment = document.createDocumentFragment();
    for (const [index,g] of [...selected,...rest].entries()) {
      const picked = index < selected.length;
      const row = el('div','gd-select-row');
      row.dataset.gameId = g.id;
      const label = el('label');
      const check = el('input');
      check.type = 'checkbox';
      check.checked = picked;
      check.onchange = () => change('toggle',g.id);
      const words = el('span');
      words.append(el('strong',null,matchup(g)),el('small',null,g.state === 'in' ? 'Live · '+g.status : g.state === 'pre' ? kickoff.format(new Date(g.date)) : 'Final'));
      label.append(check,words);
      row.append(label);
      if (picked) {
        for (const direction of ['up','down']) {
          const move = button(null,() => change(direction,g.id),null,direction);
          move.dataset.move = direction;
          move.disabled = direction === 'up' ? index === 0 : index === selected.length - 1;
          move.setAttribute('aria-label','Move '+matchup(g)+' '+direction);
          row.append(move);
        }
      }
      fragment.append(row);
    }
    if (!all.length) fragment.append(el('p','gd-hint','Waiting for this week’s games.'));
    list.replaceChildren(fragment);
  }
  for (const [action,label] of [['live','Follow all live'],['favorites','Follow favorites'],['finished','Remove finals'],['clear','Clear all']]) {
    const control = button(label,() => change(action));
    control.dataset.bulk = action;
    tools.append(control);
  }
  return () => {
    draft = [...rotation()];
    paint();
    sheet.showModal();
    list.scrollTop = 0;
  };
}

export function installGames(api) {
  const {games,rotation,setRotation,read,events,view,listen,availability,week,season=()=>null} = api;
  const root = document.getElementById('gameTools'), grid = document.getElementById('games');
  const openManager = createManager(api);
  const bar = el('div','gd-heading');
  const select = el('select');
  select.id = 'gamesWeek';
  select.setAttribute('aria-label','Schedule week');
  const manage = button('Manage games',openManager,'gd-manage');
  manage.setAttribute('aria-haspopup','dialog');
  bar.append(select,manage);
  const chips = el('div','gd-filters');
  chips.setAttribute('role','group');
  chips.setAttribute('aria-label','Filter games');
  const details = el('div','gd-summary');
  const count = el('span');
  count.setAttribute('role','status');
  const back = button('This week',() => filter('all'));
  details.append(count,back);
  root.replaceChildren(bar,chips,details);
  let currentFilter = 'all', board = null, remoteGames = [], request = null, failed = false, weeksKey = '';
  for (const [key,label] of filters) {
    const chip = button(label,() => { currentFilter = key; render(); revealFilter(); });
    chip.dataset.filter = key;
    chips.append(chip);
  }
  function revealFilter() {
    const chip = chips.querySelector('[aria-pressed="true"]');
    if (chip) chips.scrollLeft = chip.offsetLeft - (chips.clientWidth-chip.offsetWidth)/2;
  }
  function filter(key) {
    request?.abort();
    request = board = null;
    failed = false;
    select.value = '';
    currentFilter = filters.some(([name]) => name === key) ? key : 'all';
    render();
    revealFilter();
  }

  function setWeeks() {
    const calendar = season() || {};
    const firstDate = new Date(games()[0]?.date || Date.now());
    const year = Number(calendar.year) || firstDate.getFullYear() - (firstDate.getMonth() < 4 ? 1 : 0);
    const type = Number(calendar.type?.id ?? calendar.type) || 2;
    const number = Number(week());
    const key = [year,type,number].join(':');
    if (key === weeksKey) return;
    weeksKey = key;
    const previous = select.value;
    const label = type === 1 ? 'Preseason' : type === 3 ? 'Postseason' : 'Week';
    select.replaceChildren(new Option(number ? label+' '+number+' · Now' : 'This week',''));
    for (const [stage,name,total] of [[1,'Preseason',college?0:4],[2,'Week',college?16:18],[3,'Postseason',college?1:5]]) {
      if (!total) continue;
      const group = el('optgroup');
      group.label = year+' '+(stage === 2 ? 'regular season' : name.toLowerCase());
      for (let i=1; i<=total; i++) {
        if (i === number && stage === type) continue;
        group.append(new Option(name+' '+i,[year,stage,i].join(':')));
      }
      select.append(group);
    }
    if (previous && [...select.options].some(o => o.value === previous)) select.value = previous;
    else if (previous) { request?.abort(); request = board = null; failed = false; }
  }

  // A browsed week is a separate read-only snapshot. It never replaces the live scoreboard.
  async function loadWeek() {
    request?.abort();
    if (!select.value) return filter('all');
    const token = request = new AbortController();
    failed = false;
    currentFilter = 'all';
    board = null;
    remoteGames = [];
    render();
    revealFilter();
    const timeout = setTimeout(() => token.abort(),12000);
    try {
      const response = await fetch(weekURL(...select.value.split(':')),{signal:token.signal});
      if (!response.ok) throw new Error('Week unavailable');
      const next = await response.json();
      if (request !== token) return;
      remoteGames = parseSchedule(next);
      board = next;
    } catch {
      if (request === token) failed = true;
    } finally {
      clearTimeout(timeout);
      if (request === token) { request = null; render(); }
    }
  }
  select.onchange = loadWeek;

  function card(g, event = events().find(e => String(e.id) === g.id), otherWeek = false) {
    const item = el('article','card gd-card');
    item.dataset.gameId = g.id;
    item.setAttribute('aria-label',matchup(g));
    const header = el('div','gd-status');
    const state = el('span'), clock = el('span','gd-clock');
    header.append(state,clock);
    const away = teamRow(g,'away'), home = teamRow(g,'home');
    const situation = el('div','gd-situation');
    const latest = el('p','gd-play');
    const source = el('p','gd-source');
    const actions = el('div','gd-actions');
    const follow = button('Follow',() => setRotation(editRotation(rotation(),games(),'toggle',[],g.id)));
    follow.dataset.action = 'follow';
    const play = button('Listen',() => listen(g),'gd-primary','radio');
    play.dataset.action = 'listen';
    const inspect = button('View',() => otherWeek ? view(g,event) : view(g));
    inspect.dataset.action = 'view';
    if (!otherWeek) actions.append(play,follow);
    actions.append(inspect);
    item.append(header,away,home,situation,latest,source,actions);

    // Keep controls and logos mounted when clock, station availability or scores change.
    item.paint = (game,raw,ids,favorites) => {
      g = game;
      event = raw;
      const picked = !otherWeek && ids.includes(g.id);
      const live = g.state === 'in', red = inRedZone(event);
      const s = competition(event)?.situation;
      item.classList.toggle('selected',picked);
      item.dataset.state = g.state;
      item.classList.toggle('gd-redzone',red);
      setText(state,red ? 'Red zone' : live ? 'Live' : g.state === 'post' ? 'Final' : 'Kickoff');
      const when = g.state === 'pre' ? kickoff.format(new Date(g.date)) : g.status;
      setText(clock,g.state === 'post' && /^final$/i.test(when) ? '' : when || '');
      for (const [side,row] of [['away',away],['home',home]]) {
        const possession = live && s?.possession != null && String(g[side+'Team']?.id) === String(s.possession);
        row.querySelector('.gd-ball').hidden = !possession;
        row.classList.toggle('gd-favorite',favorites.includes(g[side]));
        setText(row.querySelector('.gd-score'),g.state === 'pre' ? '' : String(g[side+'Score'] ?? '–'));
      }
      const detail = situationOf(event,g);
      situation.hidden = !detail;
      setText(situation,detail);
      const last = g.state === 'pre' ? '' : s?.lastPlay?.text || '';
      setText(latest,last);
      latest.hidden = !last;
      source.hidden = otherWeek;
      if (!otherWeek) {
        setText(source,availability(g));
        setText(follow,picked ? 'Following' : 'Follow');
        follow.setAttribute('aria-pressed',String(picked));
      }
    };
    for (const side of ['away','home']) item.style.setProperty('--gd-'+side,teamColor(g,side));
    item.paint(g,event,rotation(),read('favorites',[]));
    return item;
  }

  function render() {
    setWeeks();
    const otherWeek = !!select.value;
    const slate = otherWeek ? remoteGames : games();
    const byId = new Map((otherWeek ? board?.events || [] : events()).map(e => [String(e.id),e]));
    const ids = rotation(), favorites = read('favorites',[]);
    const rankedOnly = college && read('gameFilter','all') === 'ranked';
    const shown = slate.filter(g => (!rankedOnly || isTop25(g)) && matchesFilter(currentFilter,g,byId.get(g.id),ids));
    if (currentFilter === 'my') shown.sort((a,b) => ids.indexOf(a.id) - ids.indexOf(b.id));
    for (const chip of chips.children) {
      chip.setAttribute('aria-pressed',String(currentFilter === chip.dataset.filter));
      chip.hidden = otherWeek && chip.dataset.filter === 'my';
    }
    manage.hidden = otherWeek;
    setText(manage,'Manage games'+(ids.length ? ' · '+ids.length : ''));
    back.hidden = !otherWeek;
    const subtitle = otherWeek ? ' · Schedule only' : currentFilter === 'close' ? ' · Within 8 points' : '';
    setText(count,request ? 'Loading schedule…' : failed ? 'Schedule unavailable' : shown.length+' '+(shown.length === 1 ? 'game' : 'games')+subtitle);
    if (!shown.length) {
      const message = request ? 'Looking up this week’s games…' : failed ? 'Check your connection and try again.'
        : currentFilter === 'my' ? 'Tap Follow on a game or choose several in Manage games.'
        : currentFilter === 'redzone' ? 'No live teams inside the opponent’s 20 right now.'
        : currentFilter === 'close' ? 'No games within one score right now.'
        : rankedOnly ? 'No Top 25 matchups here. Try all teams.' : 'No games here right now.';
      if (grid.dataset.empty !== message || grid.dataset.emptyFilter !== currentFilter) {
        const empty = el('div','gd-empty');
        empty.append(el('p',null,message));
        if (failed) empty.append(button('Retry week',loadWeek));
        else if (currentFilter !== 'all') empty.append(button('All games',() => {currentFilter='all';render();revealFilter();}));
        grid.replaceChildren(empty);
        grid.dataset.empty = message;
        grid.dataset.emptyFilter = currentFilter;
      }
      return;
    }
    if (grid.dataset.empty) { grid.replaceChildren(); delete grid.dataset.empty; }
    const previous = new Map([...grid.children].map(node => [node.dataset.gameId,node]));
    let next = grid.firstElementChild;
    for (const g of shown) {
      const raw = byId.get(g.id);
      const key = [select.value,g.home,g.away,g.homeRank,g.awayRank].join(':');
      let item = previous.get(g.id);
      if (item?.dataset.slate === key) { item.paint(g,raw,ids,favorites); previous.delete(g.id); }
      else { item = card(g,raw,otherWeek); item.dataset.slate = key; }
      if (item !== next) grid.insertBefore(item,next);
      next = item.nextElementSibling;
    }
    for (const old of previous.values()) old.remove();
  }

  return {render, card:g => card(g), filter, openManager};
}
