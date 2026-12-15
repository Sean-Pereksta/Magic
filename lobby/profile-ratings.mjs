import {trashTacticsRank} from '../game/trash-tactics/rank-tiers.mjs';
import {ratingMode} from './rating-modes.mjs';

const seasons = new Map([['cat','catandmouse'], ['bannerlands','bannerlands']]);
const isCount = n => Number.isSafeInteger(n) && n >= 0;
const isKey = key => typeof key === 'string' && /^[a-z][a-z0-9_-]{0,63}$/.test(key);
const isName = name => typeof name === 'string' && name.length > 0 && name.length <= 80 && name === name.trim() && !/[\/\x00-\x1f]/.test(name);
const hasUid = profile => typeof profile?.chatAuthUid === 'string' && profile.chatAuthUid.length > 0;
const time = value => {
  const ms = typeof value?.toMillis === 'function' ? value.toMillis() : value;
  return isCount(ms) && ms <= 8640000000000000 ? ms : 0;
};
const tier = (value, list) => list.find(([min]) => value >= min)?.[1] || '';
const forgeTier = rating => tier(rating,[[3000,'Grandmaster'],[2500,'Masters'],[2000,'Diamond'],[1600,'Gold'],[1300,'Silver'],[0,'Bronze']]);

// The wrapper injects games before the registry is evaluated. Derive both the
// standings picker and profile list from that same final catalog.
export function onlineCatalog(games) {
  const byKey = new Map();
  for (const game of games) {
    if (!isKey(game.key) || (!game.modes?.includes('multi') && !game.liveLobbyGame)) continue;
    const title = (game.multiTitle || game.title || game.key).replace(/\s*\uFFFD\s*/g, ' · ');
    byKey.set(game.key, {key:game.key, title, seasonal:seasons.has(game.key)});
  }
  return [...byKey.values()].sort((a,b) => a.title.localeCompare(b.title));
}

export function ladderField(key) {
  if (!isKey(key) || seasons.has(key)) throw Error('Unknown Firestore board');
  if (key === 'crowncouncil') return 'crowncouncilElo';
  if (key === 'trashtactics') return 'gameStats.trashTactics.rating';
  if (key === 'wins') return 'wins';
  return 'ranked.' + key + '.rating';
}

function hasResults(record) {
  return isCount(record?.rating) && isCount(record.games) && record.games > 0 &&
    [record.wins,record.losses,record.draws].every(isCount) &&
    record.wins + record.losses + record.draws === record.games;
}

// Do not promote an older, writable game record to a verified rating.
function ratingFor(key,profile,season) {
  if (!hasUid(profile)) return null;
  if (seasons.has(key)) {
    const result = season?.ratings?.[seasons.get(key)];
    if (!hasResults(result) || season.verified !== true || season.username !== profile.username || !season.season || result.season !== season.season) return null;
    return {...result,source:'Season',title:result.placementsRemaining > 0 ? 'Placements' : result.tier};
  }
  if (key === 'crowncouncil') {
    const rating = profile.crowncouncilElo, lastPlayedAt = time(profile.crowncouncilLastMatchAt);
    return isCount(rating) && lastPlayedAt ? {rating,lastPlayedAt,lastDelta:profile.crowncouncilLastDelta,
      title:forgeTier(rating),source:'Server-rated'} : null;
  }
  if (key === 'trashtactics') {
    const result = profile.gameStats?.trashTactics;
    return hasResults(result) && result.lastMatchId && time(result.lastPlayedAt)
      ? {...result,title:trashTacticsRank(result).title,source:'Server-rated'} : null;
  }
  const result = profile.ranked?.[key];
  if (!hasResults(result) || result.version !== 1 || result.uid !== profile.chatAuthUid ||
      !['confirmed','server'].includes(result.source)) return null;
  return {...result,source:result.source === 'confirmed' ? 'Player-confirmed' : 'Server-rated'};
}

function gameRecord(key,{base,bible,chess}) {
  if (key === 'chesswarlord') {
    const data = chess?.chessWarlord || chess?.chessWarlordEloProfile || chess;
    const score = data?.elo ?? data?.rating ?? chess?.chessWarlordElo;
    if (isCount(score)) return score + ' Elo · ' + tier(score,[[500,'Diamond'],[400,'Emerald'],[300,'Gold'],[200,'Silver'],[0,'Bronze']]);
  }
  if (key === 'biblegame') {
    const score = bible?.bibleGame?.elo ?? bible?.bibleGameElo;
    if (isCount(score)) return score + ' Elo · ' + tier(score,[[1000,'Crown of Life'],[800,'Crown Bearer'],[625,'Kingdom Champion'],[475,'Watchman'],[350,'Disciple'],[250,'Armor Bearer'],[175,'Scripture Scribe'],[100,'Lamp Bearer'],[50,'Faithful Flock'],[0,'Mustard Seed']]);
  }
  if (key === 'turncraft') {
    const stats = base?.gameStats?.turncraft;
    if (isCount(stats?.mmr) && isCount(stats.rankedMatches) && stats.rankedMatches > 0) {
      const record = [stats.rankedWins,stats.rankedLosses,stats.rankedDraws];
      return stats.mmr + ' MMR' + (record.every(isCount) ? ' · ' + record.join(' / ') + ' W/L/D' : '');
    }
  }
  if (key === 'crowncouncil' && isCount(base?.crowncouncilElo)) return base.crowncouncilElo + ' Elo · ' + forgeTier(base.crowncouncilElo);
  if (key === 'trashtactics' && hasResults(base?.gameStats?.trashTactics)) return base.gameStats.trashTactics.rating + ' Elo';
  return '';
}

export function ratingRows(catalog, bundle, season) {
  const {base, name, links} = bundle;
  const owner = isName(name) && base?.username === name && hasUid(base);
  const verifiedLinks = new Map();
  if (owner) for (const doc of links?.docs || []) {
    const link = doc.data();
    if (link.uid === base.chatAuthUid && link.username === name && link.game === doc.id &&
        ['lobby','online','external'].includes(link.kind)) verifiedLinks.set(doc.id, link);
  }
  return catalog.map(game => {
    const rating = owner ? ratingFor(game.key,base,season) : null;
    const link = verifiedLinks.get(game.key);
    const joinedAt = time(link?.joinedAt);
    const record = rating && ['crowncouncil','trashtactics'].includes(game.key) ? '' : gameRecord(game.key,bundle);
    const state = rating ? 'Rated' : link?.kind === 'external' ? 'Launched' : link ? 'Linked' : 'Unranked';
    const activity = time(rating?.lastPlayedAt) || joinedAt;
    const priority = rating ? 0 : link ? 1 : record ? 2 : 3;
    return {...game,state,rating,record,activity,priority,link:link?.kind};
  }).sort((a,b) => a.priority-b.priority || b.activity-a.activity || a.title.localeCompare(b.title));
}

export function leaderboardRow(key,name,data) {
  if (!isName(name) || data?.username !== name) return null;
  if (key === 'wins') return isCount(data.wins) ? {name,avatar:data.avatar,score:data.wins,title:'Recorded wins'} : null;
  const result = ratingFor(key,data);
  if (!result) return null;
  return {name,avatar:data.avatar,score:result.rating,title:[result.title,result.source].filter(Boolean).join(' · ')};
}

async function seasonRequest(path,params) {
  const response = await fetch('https://hub.catnmice.com/v1/' + path + '?' + new URLSearchParams(params), {
    credentials:'omit',cache:'no-store',redirect:'error',referrerPolicy:'no-referrer',signal:AbortSignal.timeout(7000)
  });
  if (!response.ok) throw Error('Season service unavailable');
  return response.json();
}

export async function seasonProfile(name,base) {
  if (!isName(name) || name !== base?.username || !hasUid(base)) return null;
  const reply = await seasonRequest('ratings',{username:name});
  if (reply.verified !== true || reply.username !== name || !reply.season || !reply.ratings) throw Error('Invalid season profile');
  return reply;
}

export async function seasonBoard(key) {
  const game = seasons.get(key);
  if (!game) throw Error('Unknown season');
  const board = await seasonRequest('leaderboard',{game});
  if (board.verified !== true || board.game !== game || !board.season || !Array.isArray(board.players)) throw Error('Invalid season board');
  const rows = board.players.filter(r=>isName(r.username) && isCount(r.rating) && isCount(r.games) && r.games > 0)
    .map(r=>({name:r.username,score:r.rating,title:r.placementsRemaining > 0 ? 'Placements' : r.tier}));
  return {rows,season:board.season};
}

// Escape every value supplied by a profile or the season service before painting a card.
const escape = text => String(text ?? '').replace(/[&<>"']/g, char =>
  ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));

function ratingCard(row, seasonStatus) {
  const {key,title,rating,state,record,link,activity} = row;
  const info = [];
  if (rating?.title) info.push(rating.title);
  if (rating?.games) info.push(rating.games + (rating.games === 1 ? ' match' : ' matches'));
  if (isCount(rating?.bestRating) && rating.bestRating >= rating.rating) info.push('Peak ' + rating.bestRating);
  if (rating?.placementsRemaining > 0) info.push(rating.placementsRemaining + ' placements left');
  if (activity) info.push(new Date(activity).toLocaleDateString(undefined,{month:'short',day:'numeric',year:'numeric'}));
  const delta = rating?.lastDelta;
  const change = Number.isSafeInteger(delta)
    ? `<span class="elo-change ${delta < 0 ? 'elo-down' : delta > 0 ? 'elo-up' : ''}" title="Last match">${delta > 0 ? '+' : ''}${delta}</span>` : '';
  const source = rating?.season ? 'Season ' + rating.season : rating?.source;
  const mode=ratingMode(key);
  const explanation = row.seasonal && seasonStatus ? seasonStatus :
    mode==='activity' ? (link ? 'Online activity saved. No competitive ladder.' : 'Activity only. No competitive ladder.') :
    mode==='code' ? 'Use a match code and confirm the result together.' :
    mode==='lobby' ? 'Everyone in the lobby confirms the result after play.' :
    link === 'external' ? 'Opened from the hub. No confirmed result.' :
    link ? 'Account linked. No rated match yet.' : 'No rated match yet.';
  return `<article class="elo-card" data-status="${state}">
    <div class="elo-heading"><strong>${escape(title)}</strong><span>${escape(source || state)}</span></div>
    ${rating ? `<div class="elo-score"><b>${rating.rating}</b> Elo ${change}</div>` : `<p>${escape(explanation)}</p>`}
    ${rating?.games ? `<div class="elo-record"><span>${rating.wins} wins</span><span>${rating.losses} losses</span><span>${rating.draws} draws</span></div>` : ''}
    ${info.length ? `<p>${info.map(escape).join(' · ')}</p>` : ''}
    ${record ? `<p class="elo-legacy">Game record · ${escape(record)}</p>` : ''}
    ${mode==='activity'&&!rating?'':'<button type="button" data-board="'+escape(key)+'" aria-label="Standings for '+escape(title)+'">Standings <span aria-hidden="true">↗</span></button>'}
  </article>`;
}

export function renderRatings(target,catalog,bundle,openBoard) {
  const perPage = 6;
  const canLoadSeason = catalog.some(g=>g.seasonal) && hasUid(bundle.base) && bundle.name === bundle.base.username;
  let seasonStatus = canLoadSeason ? 'Loading season…' : '';
  let rows = ratingRows(catalog,bundle), shown = perPage;
  target.innerHTML = `
    <div class="elo-totals"></div>
    <div class="elo-tools">
      <input class="field" type="search" placeholder="Find a game" aria-label="Find game ratings">
      <select class="select" aria-label="Filter game ratings">
        <option value="all">All online games</option><option value="rated">Rated</option>
        <option value="linked">Linked</option><option value="unrated">Unranked</option>
      </select>
    </div>
    <small class="elo-status" role="status"></small>
    <div class="elo-list"></div>
    <button type="button" class="btn secondary elo-more">Show more games</button>`;
  const find = query => target.querySelector(query);
  const totals = find('.elo-totals'), search = find('input'), select = find('select');
  const list = find('.elo-list'), status = find('.elo-status'), more = find('.elo-more');
  const repaint = () => {
    const rated = rows.filter(r=>r.rating).length;
    const linked = rows.filter(r=>r.rating || (r.link && r.link !== 'external')).length;
    totals.textContent = rated + ' rated · ' + linked + ' linked · ' + catalog.length + ' online games';
    const term = search.value.trim().toLowerCase();
    const matches = rows.filter(row => {
      if (!row.title.toLowerCase().includes(term)) return false;
      if (select.value === 'rated') return !!row.rating;
      if (select.value === 'linked') return !!row.rating || (row.link && row.link !== 'external');
      if (select.value === 'unrated') return !row.rating;
      return true;
    });
    const warning = [bundle.links === null ? 'Game links unavailable.' : '', seasonStatus].filter(Boolean);
    const count = Math.min(matches.length,shown);
    status.textContent = [matches.length ? 'Showing ' + count + ' of ' + matches.length : 'No games match these filters.',...warning].join(' ');
    list.innerHTML = matches.slice(0,shown).map(row=>ratingCard(row,seasonStatus)).join('');
    more.hidden = count >= matches.length;
    more.textContent = 'Show ' + Math.min(matches.length-count,perPage) + ' more';
  };
  list.onclick = event => {
    const key = event.target.closest('button[data-board]')?.dataset.board;
    if (key && catalog.some(g=>g.key===key)) openBoard(key);
  };
  search.oninput = select.onchange = () => { shown=perPage; repaint(); };
  more.onclick = () => {
    const index = shown;
    shown += perPage;
    repaint();
    list.querySelectorAll('button')[index]?.focus();
  };
  repaint();
  // A slow or unavailable season service must never delay other game records.
  if (canLoadSeason) seasonProfile(bundle.name,bundle.base).then(data=>{
    rows = ratingRows(catalog,bundle,data);
    seasonStatus = '';
  }).catch(()=>{seasonStatus='Season ratings unavailable.';}).finally(()=>{
    if (target.contains(list)) repaint();
  });
}

