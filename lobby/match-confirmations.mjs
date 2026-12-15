// Private profile panel. All changes go to the authenticated match service.
// Names, room codes and proposed finishes are display data, never credentials.
const panels = new WeakMap();
const validCode = code => typeof code === 'string' && /^[A-F0-9]{10}$/.test(code);

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function action(label, listener, style = 'secondary') {
  const button = element('button', label, 'btn small ' + style);
  button.type = 'button';
  button.addEventListener('click', listener);
  return button;
}

function choices(label, options) {
  const select = element('select', undefined, 'select');
  select.setAttribute('aria-label', label);
  for (const [value, text] of options) {
    const option = element('option', text);
    option.value = value;
    select.append(option);
  }
  return select;
}

function disclosure(label) {
  const details = element('details');
  details.append(element('summary', label));
  return details;
}

// Keep proposal arrays in seat order. A tie is the same place, while a team
// also needs a shared team number. Never infer or silently change a placement.
function outcomeProblem(count, places, teams) {
  if (!Array.isArray(places) || places.length !== count || !places.includes(1) ||
      places.some(n => !Number.isInteger(n) || n < 1 || n > count)) {
    return 'Choose a place for every player, including at least one first place.';
  }
  let finishes = [...places];
  if (teams !== null) {
    if (!Array.isArray(teams) || teams.length !== count || teams.some(t => typeof t !== 'string' || !t.trim()) ||
        new Set(teams).size < 2) return 'Choose a team for each player. You need at least two teams.';
    if (teams.some((team, i) => places[teams.indexOf(team)] !== places[i])) return 'Give teammates the same place.';
    finishes = [...new Set(teams)].map(team => places[teams.indexOf(team)]);
  }
  if (finishes.sort((a,b) => a-b).some((place,i) => place > i+1)) return 'Check the order of the finishing places.';
  return '';
}

function reportControls(match, send) {
  const box = element('div', undefined, 'mc-group');
  const {id} = match;
  const players = [...match.players];
  const positions = [], squads = [];
  const numbers = players.map((_, i) => [String(i + 1), String(i + 1)]);
  const teamMode = element('input');
  teamMode.type = 'checkbox';
  if (players.length > 2) {
    const option = element('label', undefined, 'mc-check');
    option.append(teamMode, element('span', 'Team match'));
    box.append(option);
  } else {
    const quick = element('div', undefined, 'mc-actions');
    for (const [label, ranks] of [[players[0] + ' won', [1, 2]], [players[1] + ' won', [2, 1]], ['Draw', [1, 1]]]) {
      quick.append(action(label, () => positions.forEach((select, i) => { select.value = String(ranks[i]); })));
    }
    box.append(quick);
  }
  box.append(element('p', 'Choose each finishing place. Use the same place for a tie.'));
  for (const name of players) {
    const row = element('div', undefined, 'mc-player');
    const place = choices('Place for ' + name, [['', 'Place'], ...numbers]);
    const team = choices('Team for ' + name, [['', 'Team'], ...numbers.map(([n]) => [n, 'Team ' + n])]);
    team.hidden = true;
    positions.push(place);
    squads.push(team);
    row.append(element('strong', name), team, place);
    box.append(row);
  }
  teamMode.addEventListener('change', () => {
    for (const field of squads) field.hidden = !teamMode.checked;
  });
  const notice = element('p', '', 'mc-error');
  notice.setAttribute('role', 'alert');
  box.append(notice, action('Send result for approval', () => {
    const places = positions.map(select => Number(select.value));
    const teams = teamMode.checked ? squads.map(select => select.value) : null;
    notice.textContent = outcomeProblem(players.length, places, teams);
    if (!notice.textContent) send({action:'propose', id, players, places, teams});
  }, ''));
  return box;
}

function reviewControls(match, username, send) {
  const {id, proposedBy, approvals} = match;
  const players = [...match.players];
  // Snapshot exactly what this player saw, even if a refreshed list arrives.
  const places = [...match.places], teams = match.teams && [...match.teams];
  const box = element('div', undefined, 'mc-group');
  box.append(element('p', proposedBy + ' reported this result. ' + approvals.length + ' of ' + players.length + ' approved.'));
  players.forEach((name, i) => {
    const row = element('div', undefined, 'mc-player');
    row.append(element('strong', name), element('span', teams ? 'Team ' + teams[i] : ''),
      element('b', 'Place ' + places[i]));
    box.append(row);
  });
  if (approvals.includes(username) || proposedBy === username) {
    box.append(element('p', 'Waiting for the other players to confirm.'));
  } else {
    box.append(action('Approve these places', () => send({action:'approve', id, players, places, teams}), ''));
  }
  return box;
}

function matchCard(match, title, username, send) {
  const pending = match.state === 'pending';
  const waiting = pending && (match.proposedBy === username || match.approvals.includes(username));
  const card = disclosure(title);
  card.className = 'mc-match';
  const label = pending ? (waiting ? 'Awaiting others' : 'Review result') : match.players.length < 2 ? 'Waiting for players' : 'Report result';
  card.firstChild.append(element('span', label, 'mc-badge'));
  const body = element('div', undefined, 'mc-group');
  const time = new Date(match.createdAt).toLocaleString(undefined, {month:'short',day:'numeric',hour:'numeric',minute:'2-digit'});
  card.firstChild.append(element('small', time + ' · ' + match.players.length + (match.players.length === 1 ? ' player' : ' players')));
  const deadline = new Date(match.expiresAt).toLocaleString(undefined, {month:'short',day:'numeric',hour:'numeric',minute:'2-digit'});
  body.append(element('p', 'Confirm by ' + deadline + ' to count toward ratings.'));
  if (pending) {
    body.append(reviewControls(match, username, send));
  } else {
    if (validCode(match.code)) {
      const code = element('p', 'Share with the players in this match ');
      code.append(element('code', match.code));
      body.append(code);
    } else {
      body.append(element('p', 'Everyone must join and the lobby must start before you can report a result.'));
    }
    if (match.players.length >= 2) body.append(reportControls(match, send));
    else body.append(element('p', 'Refresh when your opponents have joined.'));
  }
  const cancel = disclosure(pending ? 'Reject this result' : 'Cancel this match');
  cancel.className = 'mc-cancel';
  cancel.append(element('p', 'This closes the match for everyone. No ratings will change.'),
    action('Void match for everyone', () => send({action:'void', id:match.id}), 'danger'));
  body.append(cancel);
  card.append(body);
  return card;
}

function codePanel(eligible, send) {
  const panel = disclosure('Start or join with a match code');
  const box = element('div', undefined, 'mc-group');
  box.append(element('p', 'Playing outside the lobby? Share one code before the game so everyone can confirm the result afterward.'));
  const game = choices('Choose an online game', eligible);
  box.append(game, action('Create match code', () => send({action:'create',game:game.value})));
  const input = element('input', undefined, 'field');
  input.type = 'text';
  input.placeholder = 'Enter a match code';
  input.setAttribute('aria-label', 'Match code');
  input.autocomplete = 'off';
  input.autocapitalize = 'characters';
  input.spellcheck = false;
  const notice = element('p', '', 'mc-error');
  notice.setAttribute('role', 'alert');
  const join = () => {
    const code = input.value.trim().toUpperCase();
    if (!validCode(code)) {
      notice.textContent = 'Enter the 10 characters from the host, using 0–9 and A–F.';
      input.focus();
      return;
    }
    notice.textContent = '';
    send({action:'join', code});
  };
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter') { event.preventDefault(); join(); }
  });
  box.append(input, notice, action('Join match', join));
  panel.append(box);
  return panel;
}

function visibleMatch(match, username, titles) {
  return match && titles.has(match.game) && typeof match.id === 'string' && match.id &&
    ['open','pending'].includes(match.state) && match.expiresAt > Date.now() &&
    Array.isArray(match.players) && match.players.length <= 20 && match.players.includes(username) &&
    match.players.every(name => typeof name === 'string' && name.length) &&
    new Set(match.players).size === match.players.length &&
    (match.state === 'open' || (match.players.length >= 2 && match.players.includes(match.proposedBy) &&
      Array.isArray(match.approvals) && !outcomeProblem(match.players.length, match.places, match.teams)));
}

// Repeated profile renders must not replace an in-progress report or start
// parallel requests. A different account (including signed out) discards it.
export function showMatches({root, username, games, request, onSettled}) {
  if (!root) return;
  const old = panels.get(root);
  if (old && username === old.username && root.firstChild === old.panel) {
    old.request = request;
    old.onSettled = onSettled;
    old.refreshIfStale();
    return old.dispose;
  }
  old?.dispose();
  if (!username) { root.replaceChildren(); return; }
  const titles = new Map(games.map(game => [game.key, game.multiTitle || game.title]));
  const panel = disclosure('Match confirmations');
  const badge = element('span', 'Checking…', 'mc-badge');
  panel.firstChild.append(badge);
  const controls = element('fieldset', undefined, 'mc-group');
  const status = element('p');
  status.setAttribute('role', 'status');
  status.tabIndex = -1;
  const list = element('div', undefined, 'mc-group');
  const refresh = action('Refresh', () => send({action:'list'}));
  controls.append(element('p', 'Report results after playing. Player-confirmed ratings change only when every verified player agrees. Leave games with bots unranked.'), refresh, status, list);
  panel.append(controls);
  root.replaceChildren(panel);
  let busy = false, updated = 0, active = new Set();
  const current = () => panels.get(root) === entry && root.firstChild === panel;
  const entry = {
    panel, username, request, onSettled,
    refreshIfStale() {
      if (!panel.open && Date.now() - updated > 30000) void send({action:'list'});
    },
    dispose() {
      if (panels.get(root) !== entry) return;
      panels.delete(root);
      if (root.firstChild === panel) root.replaceChildren();
    }
  };
  panels.set(root, entry);

  async function send(payload) {
    if (!current() || busy) return;
    busy = controls.disabled = true;
    controls.setAttribute('aria-busy', 'true');
    status.className = '';
    status.textContent = payload.action === 'list' ? 'Checking matches…' : 'Saving…';
    let settled = false;
    try {
      const result = await entry.request(payload);
      if (!current()) return;
      const {matches, eligible} = result;
      const visible = matches.filter(match => visibleMatch(match, username, titles));
      const available = [...titles].filter(([key]) => eligible.includes(key)).sort((a,b) => a[1].localeCompare(b[1]));
      const nodes = visible.map(match => matchCard(match, titles.get(match.game), username, send));
      if (available.length) nodes.push(codePanel(available, send));
      settled = Boolean(result.settled) || matches.some(m => m?.state === 'settled' && active.has(m.id));
      active = new Set(visible.map(m => m.id));
      list.replaceChildren(...nodes);
      badge.textContent = visible.length ? visible.length + ' active' : 'Up to date';
      status.textContent = settled ? 'Everyone agreed. Ratings updated.' :
        payload.action === 'create' && validCode(result.code) ? 'Share this match code · ' + result.code :
        payload.action === 'void' ? 'Match voided. No ratings changed.' :
        !visible.length ? 'No results to review.' :
        payload.action === 'list' ? '' : 'Saved. Refresh to see any new responses.';
    } catch {
      if (!current()) return;
      badge.textContent = 'Refresh needed';
      status.className = 'mc-error';
      status.textContent = payload.action === 'list' ? 'Could not load confirmations. Try refreshing.' :
        'Could not confirm this change. Refresh to check the latest roster and result.';
    } finally {
      updated = Date.now();
      busy = controls.disabled = false;
      controls.setAttribute('aria-busy', 'false');
    }
    if (current() && payload.action !== 'list') status.focus();
    if (settled && current()) entry.onSettled?.();
  }
  void send({action:'list'});
  return entry.dispose;
}
